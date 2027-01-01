// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build e2e && gateway

package e2e

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/distribution/reference"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"
	kindcluster "sigs.k8s.io/kind/pkg/cluster"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

const (
	envoyAdminPort = 19000
	ldsRejected    = "envoy_listener_manager_lds_update_rejected"
	ldsSuccess     = "envoy_listener_manager_lds_update_success"
)

var ownRoutes = []string{controlPlane + "-konnectivity", controlPlane + "-kube-apiserver", controlPlane + "-tunnel"}

func TestGatewayGate(t *testing.T) {
	var (
		k8s      client.WithWatch
		access   *tenantAccess
		node     string
		loop     reference.NamedTagged
		loops    []apiLoopRun
		operator []string
		envoy    envoyStats
	)
	a := client.ObjectKey{Namespace: "team-gw-a", Name: controlPlane}
	b := client.ObjectKey{Namespace: "team-gw-b", Name: controlPlane}
	c := client.ObjectKey{Namespace: "team-gw-c", Name: controlPlane}
	classes := map[client.ObjectKey]string{a: "e2e-gateway-a", b: "e2e-gateway-b", c: "e2e-gateway-c"}
	gateway := tenantsGateway(a.Namespace, b.Namespace, c.Namespace)
	f := features.New("the gateway gate on kind: tenants behind Envoy Gateway by SNI, a node joined by hostname, pods reaching their API through apiserver-proxy and the tunnel").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			k8s = newClient(t, cfg)
			operator = operatorPods(ctx, t, k8s)
			createTenant(ctx, t, k8s, a, classes[a], behindTheGateway(a.Namespace))
			image, err := build(ctx, cfg.KubeconfigFile(), "./test/"+apiLoop)
			if err != nil {
				t.Fatal(err)
			}
			loop = image
			return ctx
		}).
		Assess("without its Gateway a ControlPlane reports RoutesReady False, GatewayNotFound, and publishes no endpoint", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			until(ctx, t, 2*time.Minute, "RoutesReady=False, GatewayNotFound, with APIServerReady waiting for the endpoint", func(ctx context.Context) error {
				cp, err := conditionAt(ctx, k8s, a, lodiav1alpha1.ConditionRoutesReady, metav1.ConditionFalse, lodiav1alpha1.ReasonGatewayNotFound)
				if err != nil {
					return err
				}
				if cp.Status.Endpoint != (lodiav1alpha1.EndpointStatus{}) {
					return fmt.Errorf("status.endpoint is %+v", cp.Status.Endpoint)
				}
				_, err = conditionAt(ctx, k8s, a, lodiav1alpha1.ConditionAPIServerReady, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForEndpoint)
				return err
			})
			return ctx
		}).
		Assess("the Gateway, once created, brings the ControlPlane to Ready with RoutesReady True, without an operator restart", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			createGateway(ctx, t, k8s, gateway)
			cp := &lodiav1alpha1.ControlPlane{}
			until(ctx, t, 5*time.Minute, "Ready=True", func(ctx context.Context) error {
				return controlPlaneReady(ctx, k8s, a, cp)
			})
			if _, err := conditionAt(ctx, k8s, a, lodiav1alpha1.ConditionRoutesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonAccepted); err != nil {
				t.Error(err)
			}
			reachable := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionReachable)
			for _, path := range []string{cp.Status.Endpoint.APIServer.Host, cp.Status.Endpoint.Tunnel.Host, cp.Status.Endpoint.Konnectivity.Host} {
				if reachable == nil || !strings.Contains(reachable.Message, path) {
					t.Errorf("Reachable does not name %s: %+v", path, reachable)
				}
			}
			if ready := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionReady); ready != nil {
				e := cp.Status.Endpoint
				t.Logf("Ready %s after the ControlPlane's creation, at %s:%d, %s:%d and %s:%d, in the cluster at %s:%d",
					ready.LastTransitionTime.Sub(cp.CreationTimestamp.Time), e.APIServer.Host, e.APIServer.Port, e.Konnectivity.Host, e.Konnectivity.Port, e.Tunnel.Host, e.Tunnel.Port, e.InCluster.Host, e.InCluster.Port)
			}
			if names := routesIn(ctx, t, k8s, a.Namespace); !slices.Equal(names, ownRoutes) {
				t.Errorf("namespace %s holds the TLSRoutes [%s], want [%s]", a.Namespace, strings.Join(names, ", "), strings.Join(ownRoutes, ", "))
			}
			if after := operatorPods(ctx, t, k8s); !slices.Equal(after, operator) {
				t.Errorf("the operator's pods were [%s] before the Gateway and are [%s]", strings.Join(operator, ", "), strings.Join(after, ", "))
			}
			return ctx
		}).
		Assess("a node joins by hostname, default/kubernetes is 240.0.0.1:6443, and the address sits on the node's lo under its label", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			kubeconfig := requestKubeconfig(ctx, t, k8s, a)
			throughTheGateway(kubeconfig)
			access = connect(t, kubeconfig)
			t.Logf("the tenant's API server is reached at %s with the server name %s", access.cfg.Host, access.cfg.ServerName)
			cp := &lodiav1alpha1.ControlPlane{}
			if err := k8s.Get(ctx, a, cp); err != nil {
				t.Fatal(err)
			}
			if host := cp.Status.Endpoint.APIServer.Host; net.ParseIP(host) != nil {
				t.Fatalf("status.endpoint.apiServer is the address %s, not a hostname", host)
			}
			nodeImages = []reference.NamedTagged{execImage(ctx, t, access)}
			node = joinOneNode(ctx, t, cfg, k8s, a, access)
			slice := &discoveryv1.EndpointSlice{}
			if err := access.client.Get(ctx, client.ObjectKey{Namespace: metav1.NamespaceDefault, Name: "kubernetes"}, slice); err != nil {
				t.Fatal(err)
			}
			want := net.JoinHostPort(lodiav1alpha1.DefaultAdvertiseAddress, "6443")
			if got := sliceAddresses(slice); !slices.Equal(got, []string{want}) {
				t.Errorf("the EndpointSlice default/kubernetes holds [%s], want [%s]", strings.Join(got, ", "), want)
			}
			until(ctx, t, 2*time.Minute, lodiav1alpha1.DefaultAdvertiseAddress+"/32 is on "+node+"'s lo, labelled lo:lodia", func(ctx context.Context) error {
				return onLoopback(ctx, node)
			})
			return ctx
		}).
		Assess("from a pod, kubernetes.default answers through apiserver-proxy, and logs, exec and port-forward reach the pod over konnectivity", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			throughKonnectivity(ctx, t, cfg, k8s, a, access, node)
			until(ctx, t, 3*time.Minute, "CoreDNS is available", func(ctx context.Context) error {
				return coreDNSAvailable(ctx, access.client)
			})
			loops = startLoops(ctx, t, cfg, k8s, access, a, node, loop)
			readLoops(ctx, t, "every loop answers on new and reused connections", loops)
			listening, err := docker(ctx, "exec", node, "ss", "-Hltnp", "src", net.JoinHostPort(lodiav1alpha1.DefaultAdvertiseAddress, "6443"))
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(listening, `"lodia-exec"`) {
				t.Errorf("on node %s, %s:6443 is not lodia-exec's: %q", node, lodiav1alpha1.DefaultAdvertiseAddress, listening)
			}
			t.Logf("on node %s: %s", node, strings.TrimSpace(listening))
			return ctx
		}).
		Assess("an API server rollout loses no request from outside through the Gateway or from inside through the tunnel", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			rollUnderLoops(ctx, t, cfg, k8s, a, loops)
			return ctx
		}).
		Assess("a rollout of apiserver-proxy under the in-cluster loop: the surge pod schedules, the address stays, and the loop's clients reconnect", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			inside := loopsOf(loops, readsInside)
			ds := &appsv1.DaemonSet{}
			if err := access.client.Get(ctx, client.ObjectKey{Namespace: metav1.NamespaceSystem, Name: apiserverProxy}, ds); err != nil {
				t.Fatal(err)
			}
			old := proxyPods(ctx, t, access.client)
			if len(old) != 1 || running(&old[0]) != nil {
				t.Fatalf("%d apiserver-proxy pods before the rollout, want one running", len(old))
			}
			before := readLoops(ctx, t, "the in-cluster loop's counts are read before the rollout", inside)
			patch := client.MergeFrom(ds.DeepCopy())
			ds.Spec.Template.Annotations = map[string]string{"lodia.io/e2e-rollout": time.Now().UTC().Format(time.RFC3339)}
			if err := access.client.Patch(ctx, ds, patch); err != nil {
				t.Fatal(err)
			}
			t.Logf("DaemonSet %s rolls out at generation %d, from pod %s", apiserverProxy, ds.Generation, old[0].Name)
			var surge string
			var samples int
			var lost []string
			err := wait.PollUntilContextTimeout(ctx, 500*time.Millisecond, 3*time.Minute, true, func(ctx context.Context) (bool, error) {
				samples++
				if err := onLoopback(ctx, node); err != nil {
					lost = append(lost, time.Now().UTC().Format(time.RFC3339Nano)+": "+err.Error())
				}
				pods := proxyPods(ctx, t, access.client)
				oldThere := slices.ContainsFunc(pods, func(p corev1.Pod) bool { return p.UID == old[0].UID })
				for i := range pods {
					if p := &pods[i]; oldThere && p.UID != old[0].UID && p.Spec.NodeName == node && running(p) == nil {
						surge = p.Name
					}
				}
				if err := access.client.Get(ctx, client.ObjectKeyFromObject(ds), ds); err != nil {
					return false, err
				}
				s := ds.Status
				return !oldThere && s.ObservedGeneration == ds.Generation && s.UpdatedNumberScheduled == s.DesiredNumberScheduled && s.NumberAvailable == s.DesiredNumberScheduled, nil
			})
			if err != nil {
				t.Fatalf("the rollout of %s: %v", apiserverProxy, err)
			}
			gone := readLoops(ctx, t, "the in-cluster loop's counts are read once pod "+old[0].Name+" is gone", inside)
			t.Logf("the rollout finished; the address was on lo in %d of %d samples", samples-len(lost), samples)
			if surge == "" {
				t.Error("no new pod ran on the node beside the old one")
			} else {
				t.Logf("the surge pod %s ran beside %s", surge, old[0].Name)
			}
			if len(lost) > 0 {
				t.Errorf("the address left lo during the rollout:\n%s", strings.Join(lost, "\n"))
			}
			t.Logf("over the rollout the in-cluster loop had %d of %d requests fail on new connections and %d of %d on reused ones",
				gone[0].Fresh.Failed-before[0].Fresh.Failed, gone[0].Fresh.OK+gone[0].Fresh.Failed-before[0].Fresh.OK-before[0].Fresh.Failed,
				gone[0].Reused.Failed-before[0].Reused.Failed, gone[0].Reused.OK+gone[0].Reused.Failed-before[0].Reused.OK-before[0].Reused.Failed)
			until(ctx, t, 30*time.Second, "both of the in-cluster loop's clients get answers again once pod "+old[0].Name+" is gone", func(ctx context.Context) error {
				after, _, err := readLoop(ctx, inside[0].api, inside[0].pod)
				if err != nil {
					return err
				}
				if after.Fresh.OK <= gone[0].Fresh.OK || after.Reused.OK <= gone[0].Reused.OK {
					return fmt.Errorf("%d more answers on new connections and %d more on reused ones", after.Fresh.OK-gone[0].Fresh.OK, after.Reused.OK-gone[0].Reused.OK)
				}
				return nil
			})
			return ctx
		}).
		Assess("a stranger's session through the tunnel leads to the API server alone, which refuses them as it does at its own name, while the pods' requests go on", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			inside := loopsOf(loops, readsInside)
			cp := &lodiav1alpha1.ControlPlane{}
			if err := k8s.Get(ctx, a, cp); err != nil {
				t.Fatal(err)
			}
			before := readLoops(ctx, t, "the in-cluster loop's counts are read before the stranger's session", inside)
			api, tunnel, cas := cp.Status.Endpoint.APIServer, cp.Status.Endpoint.Tunnel, trusting(t, access.cfg.CAData)
			for name, dial := range map[string]func(context.Context, string, string) (net.Conn, error){
				api.Host: func(ctx context.Context, _, _ string) (net.Conn, error) {
					return (&net.Dialer{Timeout: 10 * time.Second}).DialContext(ctx, "tcp", atTheGateway(api))
				},
				tunnel.Host: func(ctx context.Context, _, _ string) (net.Conn, error) {
					return intoTheTunnel(ctx, tunnel, cas)
				},
			} {
				transport := &http.Transport{DialContext: dial, TLSClientConfig: &tls.Config{ServerName: api.Host, RootCAs: cas, MinVersion: tls.VersionTLS13}}
				status, body := httpGet(ctx, t, &http.Client{Transport: transport, Timeout: 30 * time.Second}, apiServerURL(cp)+"/api/v1/namespaces")
				transport.CloseIdleConnections()
				if status != http.StatusUnauthorized {
					t.Errorf("without a credential, by %s, the API server answers %d, want %d:\n%s", name, status, http.StatusUnauthorized, body)
				}
			}
			after, logs := readLoopsPast(ctx, t, time.Now().Add(apiLoopTimeout+time.Second), inside)
			checkLoops(t, inside, before, after, logs)
			stopLoops(ctx, t, loops)
			return ctx
		}).
		Assess("Health: the tunnel's and konnectivity's paths, failing alone, turn Reachable False and name themselves", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			node := managementNode(t, cfg)
			for _, path := range []struct {
				name string
				port string
			}{{"tunnel", "6444"}, {"konnectivity", "8132"}} {
				refusing(ctx, t, node, path.port, func() {
					until(ctx, t, 3*time.Minute, "Reachable=False, naming the "+path.name+" path", func(ctx context.Context) error {
						cp, err := conditionAt(ctx, k8s, a, lodiav1alpha1.ConditionReachable, metav1.ConditionFalse, lodiav1alpha1.ReasonExternalProbeFailed)
						if err != nil {
							return err
						}
						if m := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionReachable).Message; !strings.HasPrefix(m, path.name+": ") {
							return fmt.Errorf("the message does not start with %q: %s", path.name+": ", m)
						}
						return nil
					})
				})
				until(ctx, t, 3*time.Minute, "Reachable=True once port "+path.port+" takes connections again", func(ctx context.Context) error {
					_, err := conditionAt(ctx, k8s, a, lodiav1alpha1.ConditionReachable, metav1.ConditionTrue, lodiav1alpha1.ReasonReachable)
					return err
				})
			}
			until(ctx, t, 3*time.Minute, "Ready=True again", func(ctx context.Context) error {
				return controlPlaneReady(ctx, k8s, a, &lodiav1alpha1.ControlPlane{})
			})
			return ctx
		}).
		Assess("a second ControlPlane naming the first's hostnames gets HostnameConflict and no route", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			envoy = readEnvoy(ctx, t, cfg, k8s)
			owner := &lodiav1alpha1.ControlPlane{}
			if err := k8s.Get(ctx, a, owner); err != nil {
				t.Fatal(err)
			}
			named := fmt.Sprintf("by ControlPlane %s/%s (UID %s)", a.Namespace, a.Name, owner.UID)
			createTenant(ctx, t, k8s, b, classes[b], behindTheGateway(a.Namespace))
			until(ctx, t, 2*time.Minute, b.Namespace+"'s RoutesReady=False, HostnameConflict, naming the ControlPlane "+a.Namespace+"/"+a.Name+" as the owner", func(ctx context.Context) error {
				cp, err := conditionAt(ctx, k8s, b, lodiav1alpha1.ConditionRoutesReady, metav1.ConditionFalse, lodiav1alpha1.ReasonHostnameConflict)
				if err != nil {
					return err
				}
				if m := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionRoutesReady).Message; !strings.Contains(m, named) {
					return fmt.Errorf("the message does not say %q: %s", named, m)
				}
				return nil
			})
			if names := routesIn(ctx, t, k8s, b.Namespace); len(names) > 0 {
				t.Errorf("namespace %s holds the TLSRoutes [%s], want none", b.Namespace, strings.Join(names, ", "))
			}
			for _, hostname := range listed(hostnamesOf(a.Namespace)) {
				if holders := routesHolding(ctx, t, k8s, hostname); len(holders) != 1 {
					t.Errorf("hostname %s is held by the TLSRoutes [%s], want one", hostname, strings.Join(holders, ", "))
				}
			}
			return ctx
		}).
		Assess("Envoy rejects no listener update and takes a third tenant's new routes", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			createTenant(ctx, t, k8s, c, classes[c], behindTheGateway(c.Namespace))
			until(ctx, t, 5*time.Minute, c.Namespace+" is Ready, reached by Health through the Gateway", func(ctx context.Context) error {
				return controlPlaneReady(ctx, k8s, c, &lodiav1alpha1.ControlPlane{})
			})
			now := readEnvoy(ctx, t, cfg, k8s)
			t.Logf("Envoy pod %s: lds.update_rejected %v and update_success %v before the third tenant, %v and %v after", now.pod, envoy.rejected, envoy.success, now.rejected, now.success)
			if now.pod != envoy.pod || now.rejected != 0 || envoy.rejected != 0 || now.success <= envoy.success {
				t.Errorf("Envoy %s then %s: lds.update_rejected went from %v to %v and update_success from %v to %v; want 0, 0 and a rise", envoy.pod, now.pod, envoy.rejected, now.rejected, envoy.success, now.success)
			}
			envoy = now
			return ctx
		}).
		Assess("deleting the first ControlPlane hands the routes to the second", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			if err := deleteControlPlane(ctx, k8s, a); err != nil {
				t.Fatal(err)
			}
			until(ctx, t, 3*time.Minute, a.Namespace+" is gone", func(ctx context.Context) error {
				return gone(k8s.Get(ctx, a, &lodiav1alpha1.ControlPlane{}))
			})
			until(ctx, t, 3*time.Minute, b.Namespace+"'s RoutesReady=True with its three routes", func(ctx context.Context) error {
				if _, err := conditionAt(ctx, k8s, b, lodiav1alpha1.ConditionRoutesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonAccepted); err != nil {
					return err
				}
				if names := routesIn(ctx, t, k8s, b.Namespace); !slices.Equal(names, ownRoutes) {
					return fmt.Errorf("namespace %s holds the TLSRoutes [%s], want [%s]", b.Namespace, strings.Join(names, ", "), strings.Join(ownRoutes, ", "))
				}
				return nil
			})
			until(ctx, t, 3*time.Minute, b.Namespace+" is Ready, reached by Health through the Gateway", func(ctx context.Context) error {
				return controlPlaneReady(ctx, k8s, b, &lodiav1alpha1.ControlPlane{})
			})
			if now := readEnvoy(ctx, t, cfg, k8s); now.pod != envoy.pod || now.rejected != 0 {
				t.Errorf("Envoy %s then %s: lds.update_rejected is %v after the handover", envoy.pod, now.pod, now.rejected)
			}
			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			if k8s == nil {
				return ctx
			}
			if err := client.IgnoreNotFound(k8s.Delete(ctx, gateway)); err != nil {
				t.Error(err)
			}
			for _, key := range []client.ObjectKey{a, b, c} {
				closeTenant(ctx, t, k8s, key, classes[key])
			}
			return ctx
		}).
		Feature()
	testenv.Test(t, f)
}

func managementNode(t *testing.T, cfg *envconf.Config) string {
	t.Helper()
	cluster, err := kindCluster(cfg.KubeconfigFile())
	if err != nil {
		t.Fatal(err)
	}
	nodes, err := kindcluster.NewProvider().ListNodes(cluster)
	if err != nil || len(nodes) == 0 {
		t.Fatalf("the nodes of kind cluster %s: %d, %v", cluster, len(nodes), err)
	}
	return nodes[0].String()
}

func refusing(ctx context.Context, t *testing.T, node, port string, during func()) {
	t.Helper()
	rule := []string{"FORWARD", "-p", "tcp", "--syn", "--dport", port, "-j", "REJECT", "--reject-with", "tcp-reset"}
	if _, err := docker(ctx, append([]string{"exec", node, "iptables", "-I"}, rule...)...); err != nil {
		t.Fatal(err)
	}
	defer func() {
		removal, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
		defer cancel()
		if _, err := docker(removal, append([]string{"exec", node, "iptables", "-D"}, rule...)...); err != nil {
			t.Errorf("the rule refusing port %s stays on the management node: %v", port, err)
		}
	}()
	t.Logf("new connections to port %s are refused on the management node", port)
	during()
}

func atTheGateway(name lodiav1alpha1.HostPort) string {
	return net.JoinHostPort(gatewayAddress, strconv.Itoa(int(name.Port)))
}

func intoTheTunnel(ctx context.Context, tunnel lodiav1alpha1.HostPort, cas *x509.CertPool) (net.Conn, error) {
	dialer := &tls.Dialer{NetDialer: &net.Dialer{Timeout: 10 * time.Second}, Config: &tls.Config{ServerName: tunnel.Host, RootCAs: cas, MinVersion: tls.VersionTLS13}}
	return dialer.DialContext(ctx, "tcp", atTheGateway(tunnel))
}

func trusting(t *testing.T, ca []byte) *x509.CertPool {
	t.Helper()
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca) {
		t.Fatal("the kubeconfig holds no CA")
	}
	return pool
}

func flood(ctx context.Context, target int, open func(context.Context) (net.Conn, error)) []net.Conn {
	var mu sync.Mutex
	var held []net.Conn
	sem := make(chan struct{}, 128)
	var wg sync.WaitGroup
	for range target {
		sem <- struct{}{}
		wg.Go(func() {
			defer func() { <-sem }()
			c, err := open(ctx)
			if err != nil {
				return
			}
			mu.Lock()
			held = append(held, c)
			mu.Unlock()
		})
	}
	wg.Wait()
	return held
}

func pipelineHeld(base net.Conn, serverName string, cas *x509.CertPool) (net.Conn, error) {
	c := tls.Client(base, &tls.Config{ServerName: serverName, RootCAs: cas, MinVersion: tls.VersionTLS13})
	if err := c.SetDeadline(time.Now().Add(15 * time.Second)); err != nil {
		_ = base.Close()
		return nil, err
	}
	if err := c.Handshake(); err != nil {
		_ = base.Close()
		return nil, err
	}
	pipelineRequests(c, serverName)
	return c, nil
}

func pipelineRequests(c net.Conn, serverName string) {
	request := []byte("GET /livez?verbose HTTP/1.1\r\nHost: " + serverName + "\r\n\r\n")
	for range 4096 {
		if c.SetWriteDeadline(time.Now().Add(2*time.Second)) != nil {
			return
		}
		if _, err := c.Write(request); err != nil {
			return
		}
	}
}

func tunnelRestarts(ctx context.Context, t *testing.T, k8s client.Client, key client.ObjectKey) (int32, string) {
	t.Helper()
	pods := &corev1.PodList{}
	if err := k8s.List(ctx, pods, client.InNamespace(key.Namespace), client.MatchingLabels{
		lodiav1alpha1.ControlPlaneLabel: key.Name, lodiav1alpha1.ComponentLabel: lodiav1alpha1.APIServerComponent,
	}); err != nil {
		t.Fatal(err)
	}
	var restarts int32
	var uid string
	for i := range pods.Items {
		pod := &pods.Items[i]
		uid = string(pod.UID)
		for _, s := range pod.Status.ContainerStatuses {
			if s.Name == "tunnel" {
				restarts += s.RestartCount
			}
		}
	}
	return restarts, uid
}

func tunnelContainerMemory(ctx context.Context, t *testing.T, node, podUID string) {
	t.Helper()
	script := "set -e; " +
		"cid=$(crictl ps -q --label io.kubernetes.container.name=tunnel --label io.kubernetes.pod.uid=" + podUID + " 2>/dev/null | head -1); " +
		"[ -n \"$cid\" ] || { echo 'no tunnel container'; exit 0; }; " +
		"pid=$(crictl inspect \"$cid\" 2>/dev/null | grep -m1 '\"pid\"' | grep -o '[0-9]\\{1,\\}'); " +
		"cg=$(head -1 /proc/$pid/cgroup | sed 's/^0:://'); base=/sys/fs/cgroup$cg; " +
		"echo peak=$(cat $base/memory.peak 2>/dev/null) current=$(cat $base/memory.current 2>/dev/null) max=$(cat $base/memory.max 2>/dev/null) sock=$(awk '/^sock /{print $2}' $base/memory.stat 2>/dev/null)"
	out, err := dockerStdout(ctx, "exec", node, "sh", "-c", script)
	if err != nil {
		t.Logf("the tunnel container's cgroup on %s could not be read, best effort: %v", node, err)
		return
	}
	t.Logf("the tunnel container's cgroup on %s: %s", node, strings.TrimSpace(out))
}

func tunnelAnswersUnauthorized(ctx context.Context, tunnel, api lodiav1alpha1.HostPort, cas *x509.CertPool, cp *lodiav1alpha1.ControlPlane) error {
	transport := &http.Transport{
		DialContext:     func(ctx context.Context, _, _ string) (net.Conn, error) { return intoTheTunnel(ctx, tunnel, cas) },
		TLSClientConfig: &tls.Config{ServerName: api.Host, RootCAs: cas, MinVersion: tls.VersionTLS13},
	}
	defer transport.CloseIdleConnections()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, apiServerURL(cp)+"/api/v1/namespaces", nil)
	if err != nil {
		return err
	}
	resp, err := (&http.Client{Transport: transport, Timeout: 20 * time.Second}).Do(req)
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		return fmt.Errorf("the API server answers %d through the tunnel, want %d", resp.StatusCode, http.StatusUnauthorized)
	}
	return nil
}

func listed(h lodiav1alpha1.GatewayHostnames) []string {
	return []string{string(h.APIServer), string(h.Konnectivity), string(h.Tunnel)}
}

func loopsOf(loops []apiLoopRun, role loopRole) []apiLoopRun {
	return slices.DeleteFunc(slices.Clone(loops), func(l apiLoopRun) bool { return l.role != role })
}

func routesIn(ctx context.Context, t *testing.T, k8s client.Client, namespace string) []string {
	t.Helper()
	routes := &gatewayv1.TLSRouteList{}
	if err := k8s.List(ctx, routes, client.InNamespace(namespace)); err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, route := range routes.Items {
		if owner := metav1.GetControllerOf(&route); owner == nil || owner.Kind != "ControlPlane" || owner.Name != controlPlane {
			names = append(names, route.Name+" (not controlled by ControlPlane "+controlPlane+")")
			continue
		}
		names = append(names, route.Name)
	}
	slices.Sort(names)
	return names
}

func routesHolding(ctx context.Context, t *testing.T, k8s client.Client, hostname string) []string {
	t.Helper()
	routes := &gatewayv1.TLSRouteList{}
	if err := k8s.List(ctx, routes); err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, route := range routes.Items {
		if slices.Contains(route.Spec.Hostnames, gatewayv1.Hostname(hostname)) {
			names = append(names, route.Namespace+"/"+route.Name)
		}
	}
	return names
}

func proxyPods(ctx context.Context, t *testing.T, c client.Client) []corev1.Pod {
	t.Helper()
	pods := &corev1.PodList{}
	if err := c.List(ctx, pods, client.InNamespace(metav1.NamespaceSystem), client.MatchingLabels{"k8s-app": apiserverProxy}); err != nil {
		t.Fatal(err)
	}
	return pods.Items
}

type envoyStats struct {
	pod               string
	rejected, success float64
}

func readEnvoy(ctx context.Context, t *testing.T, cfg *envconf.Config, k8s client.Client) envoyStats {
	t.Helper()
	pods := &corev1.PodList{}
	if err := k8s.List(ctx, pods, client.InNamespace(envoyGatewayNamespace), client.MatchingLabels{
		"gateway.envoyproxy.io/owning-gateway-namespace": gatewayNamespace, "gateway.envoyproxy.io/owning-gateway-name": gatewayName,
	}); err != nil {
		t.Fatal(err)
	}
	if len(pods.Items) != 1 || running(&pods.Items[0]) != nil {
		t.Fatalf("%d Envoy pods of Gateway %s/%s, want one running", len(pods.Items), gatewayNamespace, gatewayName)
	}
	pod := &pods.Items[0]
	address, stop := forward(t, cfg.Client().RESTConfig(), pod, envoyAdminPort)
	defer stop()
	status, body := httpGet(ctx, t, http.DefaultClient, "http://"+address+"/stats/prometheus")
	if status != http.StatusOK {
		t.Fatalf("Envoy's stats answer %d:\n%s", status, body)
	}
	parser := expfmt.NewTextParser(model.UTF8Validation)
	families, err := parser.TextToMetricFamilies(strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	value := func(name string) float64 {
		family, ok := families[name]
		if !ok {
			t.Fatalf("Envoy's stats have no %s", name)
		}
		var sum float64
		for _, m := range family.GetMetric() {
			sum += m.GetCounter().GetValue()
		}
		return sum
	}
	return envoyStats{pod: pod.Name + " (UID " + string(pod.UID) + ")", rejected: value(ldsRejected), success: value(ldsSuccess)}
}
