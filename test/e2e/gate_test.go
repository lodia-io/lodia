// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build e2e

package e2e

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"text/template"
	"time"

	"github.com/distribution/reference"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/metadata"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	"k8s.io/client-go/tools/portforward"
	"k8s.io/client-go/tools/remotecommand"
	"k8s.io/client-go/transport/spdy"
	certutil "k8s.io/client-go/util/cert"
	bootstrapapi "k8s.io/cluster-bootstrap/token/api"
	bootstraputil "k8s.io/cluster-bootstrap/token/util"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/e2e-framework/klient/decoder"
	"sigs.k8s.io/e2e-framework/klient/k8s/resources"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"
	"sigs.k8s.io/kind/pkg/apis/config/defaults"
	kindcluster "sigs.k8s.io/kind/pkg/cluster"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/etcd"
)

const (
	gateTenant              = "team-gate"
	gateClass               = "e2e-gate"
	gatePodCIDR             = "10.200.0.0/16"
	nodePatches             = "/etc/kubernetes/patches"
	agnhost                 = "registry.k8s.io/e2e-test-images/agnhost:2.66.1@sha256:6e2eef87d0dc77e070a7549bc5fdfa290c0fefe3359eb33c2ad1eda692fe66a4"
	konnectivityMetricsPort = 8134
	dialDuration            = "konnectivity_network_proxy_server_dial_duration_seconds"
	heldAgentsMetric        = `konnectivity_network_proxy_server_ready_backends{proxy_strategy="destHost"} `
	apiLoop                 = "apiloop"
	writeLoop               = apiLoop + "-write"
	readyWithin             = 90 * time.Second
	repairedWithin          = 90 * time.Second
)

var (
	booted     = regexp.MustCompile("Reached target .*Multi-User System.*|detected cgroup v1")
	heldAgents = regexp.MustCompile(regexp.QuoteMeta(heldAgentsMetric) + `\d+`)
)

var coreDNSObjects = map[string]client.Object{
	"ClusterRole system:coredns":         &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "system:coredns"}},
	"ClusterRoleBinding system:coredns":  &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "system:coredns"}},
	"ConfigMap kube-system/coredns":      &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceSystem, Name: "coredns"}},
	"Deployment kube-system/coredns":     &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceSystem, Name: "coredns"}},
	"Service kube-system/kube-dns":       &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceSystem, Name: "kube-dns"}},
	"ServiceAccount kube-system/coredns": &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceSystem, Name: "coredns"}},
}

var everyNamespaceHolds = []string{"ConfigMap kube-root-ca.crt", "ServiceAccount default"}

func TestPhase1Gate(t *testing.T) {
	var (
		k8s        client.WithWatch
		access     *tenantAccess
		node       string
		loop       reference.NamedTagged
		coreDNS    = &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceSystem, Name: "coredns"}}
		deletedAt  time.Time
		generation int64
	)
	key := client.ObjectKey{Namespace: gateTenant, Name: controlPlane}
	f := features.New("the phase 1 gate on kind").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			k8s = newClient(t, cfg)
			createTenant(ctx, t, k8s, key, gateClass)
			image, err := build(ctx, cfg.KubeconfigFile(), "./test/"+apiLoop)
			if err != nil {
				t.Fatal(err)
			}
			loop = image
			return ctx
		}).
		Assess("Ready within "+readyWithin.String()+" of the ControlPlane's creation, each stage on the way logged", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			cp := &lodiav1alpha1.ControlPlane{}
			until(ctx, t, 3*time.Minute, "Ready=True", func(ctx context.Context) error {
				return controlPlaneReady(ctx, k8s, key, cp)
			})
			ready := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionReady)
			took := ready.LastTransitionTime.Sub(cp.CreationTimestamp.Time)
			logStages(ctx, t, k8s, cp)
			t.Logf("the ControlPlane turned Ready %s after its creation", took)
			if took >= readyWithin {
				t.Errorf("Ready took %s; the gate wants under %s", took, readyWithin)
			}
			version, err := buildVersion()
			if err != nil {
				t.Fatal(err)
			}
			if target := cp.Status.Target; target == nil || !strings.HasPrefix(target.OperatorRevision, version+"+") {
				t.Errorf("status.target.operatorRevision is %+v at Ready, want the build version %s and a digest", target, version)
			}
			until(ctx, t, time.Minute, "status.kubernetes.version is spec.version", func(ctx context.Context) error {
				if err := k8s.Get(ctx, key, cp); err != nil {
					return err
				}
				if k := cp.Status.Kubernetes; k == nil || k.Version != cp.Spec.Version {
					return fmt.Errorf("status.kubernetes is %+v, want version %s", k, cp.Spec.Version)
				}
				return nil
			})
			return ctx
		}).
		Assess("G7: behind the metrics filter, the leader serves the tenant's Ready and its etcd's leader and size, and the standby no lodia_ series", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			leaderServesMetrics(ctx, t, cfg, k8s, key)
			return ctx
		}).
		Assess("G7: an event regarding the tenant records its Ready, Normal, from lodia.io/controlplane", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			readyRecorded(ctx, t, k8s, key)
			return ctx
		}).
		Assess("anonymous requests reach the tenant's health paths and cluster-info, nothing else", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			access = openTenant(ctx, t, k8s, key)
			anonymous, err := rest.HTTPClientFor(rest.AnonymousClientConfig(access.cfg))
			if err != nil {
				t.Fatal(err)
			}
			for path, want := range map[string]int{
				"/healthz": http.StatusOK, "/livez": http.StatusOK, "/readyz": http.StatusOK,
				"/api/v1/namespaces/kube-public/configmaps/cluster-info": http.StatusOK,
				"/version": http.StatusUnauthorized, "/api/v1/namespaces/kube-public/configmaps": http.StatusUnauthorized,
			} {
				if status, _ := httpGet(ctx, t, anonymous, access.cfg.Host+path); status != want {
					t.Errorf("an anonymous GET %s answers %d, want %d", path, status, want)
				}
			}
			return ctx
		}).
		Assess("kube-apiserver serves neither /debug/flags/v nor /debug/pprof to an administrator of the tenant", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			admin, err := rest.HTTPClientFor(access.cfg)
			if err != nil {
				t.Fatal(err)
			}
			for _, c := range []struct{ method, path string }{{http.MethodPut, "/debug/flags/v"}, {http.MethodGet, "/debug/pprof/"}} {
				if status := httpStatus(ctx, t, admin, c.method, access.cfg.Host+c.path); status != http.StatusNotFound {
					t.Errorf("an administrator's %s %s answers %d, want %d", c.method, c.path, status, http.StatusNotFound)
				}
			}
			return ctx
		}).
		Assess("the running konnectivity-server serves a renewed certificate, and the API server neither rolls nor restarts for it", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			konnectivityServesARenewedCertificate(ctx, t, cfg, k8s, key, access)
			return ctx
		}).
		Assess("a container of kind's node image joins with kubeadm join --token and its node turns Ready", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			node = joinOneNode(ctx, t, cfg, k8s, key, access)
			return ctx
		}).
		Assess("a ServiceAccount gets kubeconfigs for a key of its own, in lodia:cluster-admins or lodia:viewers only with each one's permission, and in another user's name only with controlplanes/userkubeconfig", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			requestKubeconfigs(ctx, t, cfg, k8s, key, node)
			return ctx
		}).
		Assess("a pod that mounts a ComponentCredential's kubeconfig reads the tenant through its Service, and gets 401 within 15 s of the credential's deletion", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			credentialEndsAtItsDeletion(ctx, t, kubernetes.NewForConfigOrDie(cfg.Client().RESTConfig()), k8s, key, loop)
			return ctx
		}).
		Assess("with every addon available, somebody deletes the tenant's Deployment coredns", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			until(ctx, t, 3*time.Minute, "AddonsAvailable=True", func(ctx context.Context) error {
				cp := &lodiav1alpha1.ControlPlane{}
				if err := k8s.Get(ctx, key, cp); err != nil {
					return err
				}
				if c := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionAddonsAvailable); c == nil || c.Status != metav1.ConditionTrue || c.ObservedGeneration != cp.Generation {
					return fmt.Errorf("AddonsAvailable is %+v at generation %d", c, cp.Generation)
				}
				generation = cp.Generation
				return nil
			})
			if err := access.client.Get(ctx, client.ObjectKeyFromObject(coreDNS), coreDNS); err != nil {
				t.Fatal(err)
			}
			deletedAt = time.Now()
			if err := access.client.Delete(ctx, coreDNS); err != nil {
				t.Fatal(err)
			}
			return ctx
		}).
		Assess("a pod runs on the node, and logs, exec and port-forward reach it through the konnectivity tunnel", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			throughKonnectivity(ctx, t, cfg, k8s, key, access, node)
			return ctx
		}).
		Assess("the control plane's pods reach what their NetworkPolicies admit and nothing else", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			egressHolds(ctx, t, cfg, k8s, key, access, node)
			return ctx
		}).
		Assess("the Deployment coredns is back by itself within "+repairedWithin.String()+" of its deletion, with no change of the ControlPlane", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			back := &appsv1.Deployment{}
			until(ctx, t, repairedWithin, "Deployment coredns is back", func(ctx context.Context) error {
				if err := access.client.Get(ctx, client.ObjectKeyFromObject(coreDNS), back); err != nil {
					return err
				}
				if back.UID == coreDNS.UID {
					return errors.New("it is still the one that was deleted")
				}
				return nil
			})
			took := back.CreationTimestamp.Sub(deletedAt)
			t.Logf("Deployment coredns came back %s after its deletion", took)
			if took > repairedWithin {
				t.Errorf("Deployment coredns came back %s after its deletion, want within %s", took, repairedWithin)
			}
			cp := &lodiav1alpha1.ControlPlane{}
			if err := k8s.Get(ctx, key, cp); err != nil {
				t.Fatal(err)
			}
			if cp.Generation != generation {
				t.Errorf("the ControlPlane went from generation %d to %d, which has Tenant look by itself", generation, cp.Generation)
			}
			return ctx
		}).
		Assess("an API server rollout loses no request from outside or inside the tenant, whose kubernetes endpoints never go empty", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			until(ctx, t, 3*time.Minute, "CoreDNS is available", func(ctx context.Context) error {
				return coreDNSAvailable(ctx, access.client)
			})
			loops := startLoops(ctx, t, cfg, k8s, access, key, node, loop)
			rollUnderLoops(ctx, t, cfg, k8s, key, loops)
			stopLoops(ctx, t, loops)
			return ctx
		}).
		Assess("CoreDNS forwards zones that hold the cluster's own names and addresses, which the cluster still answers, and follows an edit of their upstreams without a restart", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			coreDNSForwardsZones(ctx, t, k8s, key, access, node)
			return ctx
		}).
		Assess("disabling and re-enabling CoreDNS removes and restores its objects through the inventory", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			until(ctx, t, time.Minute, "CoreDNS's objects are in the tenant and its inventory", func(ctx context.Context) error {
				return coreDNSApplied(ctx, access.client, true)
			})
			setCoreDNS(ctx, t, k8s, key, false)
			until(ctx, t, 2*time.Minute, "CoreDNS's objects are gone from the tenant and its inventory", func(ctx context.Context) error {
				return coreDNSApplied(ctx, access.client, false)
			})
			setCoreDNS(ctx, t, k8s, key, true)
			until(ctx, t, 2*time.Minute, "CoreDNS's objects are back in the tenant and its inventory", func(ctx context.Context) error {
				return coreDNSApplied(ctx, access.client, true)
			})
			return ctx
		}).
		Assess("deleting the ControlPlane without its confirmation is refused and the tenant stays Ready", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			until(ctx, t, 3*time.Minute, "Ready=True at the current generation", func(ctx context.Context) error {
				return controlPlaneReady(ctx, k8s, key, &lodiav1alpha1.ControlPlane{})
			})
			err := k8s.Delete(ctx, &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: controlPlane, Namespace: gateTenant}})
			want := "kubectl annotate controlplane " + controlPlane + " --namespace " + gateTenant + " --overwrite " + lodiav1alpha1.DeletionConfirmedAnnotation + "=true"
			if !apierrors.IsForbidden(err) || !strings.Contains(err.Error(), want) {
				t.Fatalf("the delete answered %v, want Forbidden with %q", err, want)
			}
			cp := &lodiav1alpha1.ControlPlane{}
			if err := controlPlaneReady(ctx, k8s, key, cp); err != nil || !cp.DeletionTimestamp.IsZero() {
				t.Fatalf("the refused ControlPlane: %v", err)
			}
			return ctx
		}).
		Assess("deleting the ControlPlane, its API server ends by itself within "+apiServerEndsWithin.String()+" and before etcd's StatefulSet is deleted, and nothing stays in the namespace but the claim the class retains", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			deleteInOrder(ctx, t, cfg, k8s, key, 1)
			until(ctx, t, controlPlaneGoneIn, "the ControlPlane is gone", func(ctx context.Context) error {
				return gone(k8s.Get(ctx, key, &lodiav1alpha1.ControlPlane{}))
			})
			kept := []string{"PersistentVolumeClaim " + contract.EtcdClaimName(controlPlane, 0)}
			unthrottled := rest.CopyConfig(cfg.Client().RESTConfig())
			unthrottled.QPS = -1
			served, err := discovery.NewDiscoveryClientForConfig(unthrottled)
			if err != nil {
				t.Fatal(err)
			}
			objects, err := metadata.NewForConfig(unthrottled)
			if err != nil {
				t.Fatal(err)
			}
			until(ctx, t, 3*time.Minute, "the namespace holds only what the class's reclaim policy keeps", func(ctx context.Context) error {
				left, err := leftovers(ctx, served, objects)
				if err != nil {
					return err
				}
				if !slices.Equal(left, kept) {
					return fmt.Errorf("the namespace holds [%s]; the class keeps [%s]", strings.Join(left, ", "), strings.Join(kept, ", "))
				}
				return nil
			})
			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			closeTenant(ctx, t, k8s, key, gateClass)
			return ctx
		}).
		Feature()
	testenv.Test(t, f)
}

func logStages(ctx context.Context, t *testing.T, k8s client.Client, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	stages := []stage{{cp.CreationTimestamp.Time, "ControlPlane " + cp.Name + " created"}}
	pods := &corev1.PodList{}
	if err := k8s.List(ctx, pods, client.InNamespace(cp.Namespace), client.MatchingLabels{lodiav1alpha1.ControlPlaneLabel: cp.Name}); err != nil {
		t.Fatal(err)
	}
	for _, pod := range pods.Items {
		stages = append(stages, stage{pod.CreationTimestamp.Time, "pod " + pod.Name + " created"})
		for _, c := range pod.Status.ContainerStatuses {
			if c.Name == etcd.ContainerName && c.State.Running != nil {
				stages = append(stages, stage{c.State.Running.StartedAt.Time, "pod " + pod.Name + ": container etcd started"})
			}
		}
		for _, c := range pod.Status.Conditions {
			if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
				stages = append(stages, stage{c.LastTransitionTime.Time, "pod " + pod.Name + " Ready"})
			}
		}
	}
	set := &appsv1.StatefulSet{}
	if err := k8s.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: contract.EtcdName(cp.Name)}, set); err != nil {
		t.Fatal(err)
	}
	records, err := etcd.RecordsOf(set)
	if err != nil || records.Formed == nil {
		t.Fatalf("StatefulSet %s has no cluster on record at Ready: %v", set.Name, err)
	}
	for _, m := range set.ManagedFields {
		if m.FieldsV1 != nil && strings.Contains(m.FieldsV1.GetRawString(), `"f:`+lodiav1alpha1.EtcdFormedAnnotation+`"`) {
			stages = append(stages, stage{m.Time.Time, fmt.Sprintf("StatefulSet %s has the cluster %s on record, by the last write of its records", set.Name, records.Formed.Cluster)})
		}
	}
	for _, c := range cp.Status.Conditions {
		stages = append(stages, stage{c.LastTransitionTime.Time, fmt.Sprintf("%s=%s %s", c.Type, c.Status, c.Reason)})
	}
	t.Logf("the stages of ControlPlane %s/%s from its creation at %s, each at the time its object records:", cp.Namespace, cp.Name, cp.CreationTimestamp.UTC().Format(time.RFC3339))
	for _, line := range timeline(cp.CreationTimestamp.Time, stages) {
		t.Log(line)
	}
}

func konnectivityServesARenewedCertificate(ctx context.Context, t *testing.T, cfg *envconf.Config, k8s client.Client, key client.ObjectKey, access *tenantAccess) {
	t.Helper()
	name := lodiav1alpha1.KonnectivityServerSecret.Name(key.Name)
	stored := func(ctx context.Context) (*x509.Certificate, error) {
		secret := &corev1.Secret{}
		if err := k8s.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: name}, secret); err != nil {
			return nil, err
		}
		chain, err := certs.ParseCerts(secret.Data[lodiav1alpha1.TLSCertKey])
		if err != nil {
			return nil, err
		}
		return chain[0], nil
	}
	pod := apiServerPod(ctx, t, k8s, key)
	address, stop := forward(t, cfg.Client().RESTConfig(), pod.DeepCopy(), 8132)
	defer stop()
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(access.cfg.CAData) {
		t.Fatal("the tenant's kubeconfig holds no CA")
	}
	dialer := &tls.Dialer{Config: &tls.Config{RootCAs: roots, ServerName: "localhost", NextProtos: []string{"h2"}, MinVersion: tls.VersionTLS12}}
	serves := func(ctx context.Context, want *x509.Certificate) error {
		conn, err := dialer.DialContext(ctx, "tcp", address)
		if err != nil {
			return err
		}
		defer func() { _ = conn.Close() }()
		if got := conn.(*tls.Conn).ConnectionState().PeerCertificates[0]; !got.Equal(want) {
			return fmt.Errorf("konnectivity-server serves the certificate %x, want %x", got.SerialNumber, want.SerialNumber)
		}
		return nil
	}
	generation := func() int64 {
		deployment := &appsv1.Deployment{}
		if err := k8s.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: key.Name + "-" + lodiav1alpha1.APIServerComponent}, deployment); err != nil {
			t.Fatal(err)
		}
		return deployment.Generation
	}

	first, err := stored(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := serves(ctx, first); err != nil {
		t.Fatal(err)
	}
	rendered, pods := generation(), apiServers(ctx, t, k8s, key)
	if err := k8s.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: name}}); err != nil {
		t.Fatal(err)
	}
	var renewed *x509.Certificate
	until(ctx, t, time.Minute, "Secret "+name+" holds a new certificate", func(ctx context.Context) error {
		if renewed, err = stored(ctx); err == nil && renewed.Equal(first) {
			return errors.New("it holds the one of before")
		}
		return err
	})
	until(ctx, t, 2*time.Minute, "the running konnectivity-server serves the new certificate", func(ctx context.Context) error {
		refresh := fmt.Appendf(nil, `{"metadata":{"annotations":{"e2e.lodia.io/refresh":%q}}}`, time.Now().Format(time.RFC3339Nano))
		if err := k8s.Patch(ctx, pod, client.RawPatch(types.MergePatchType, refresh)); err != nil {
			return err
		}
		return serves(ctx, renewed)
	})
	if after := apiServers(ctx, t, k8s, key); !maps.Equal(after, pods) {
		t.Errorf("the API server's pods are %v, then %v", pods, after)
	}
	if after := generation(); after != rendered {
		t.Errorf("the API server's Deployment went from generation %d to %d", rendered, after)
	}
}

func throughKonnectivity(ctx context.Context, t *testing.T, cfg *envconf.Config, k8s client.Client, key client.ObjectKey, access *tenantAccess, node string) {
	t.Helper()
	leases := &coordinationv1.LeaseList{}
	if err := access.client.List(ctx, leases, client.InNamespace(metav1.NamespacePublic), client.MatchingLabels{"k8s-app": "konnectivity-server"}); err != nil {
		t.Fatal(err)
	}
	if len(leases.Items) == 0 {
		t.Fatal("the tenant's kube-public holds no konnectivity server lease for the agents to count")
	}
	t.Logf("the agents count the server lease %s", leases.Items[0].Name)
	web := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceDefault, Name: "web"},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{
			Name:  "web",
			Image: agnhost,
			Args:  []string{"netexec", "--http-port=8080"},
			Ports: []corev1.ContainerPort{{ContainerPort: 8080}},
		}}},
	}
	create(ctx, t, access.client, web)
	until(ctx, t, 3*time.Minute, "pod web runs on node "+node, func(ctx context.Context) error {
		if err := access.client.Get(ctx, client.ObjectKeyFromObject(web), web); err != nil {
			return err
		}
		if web.Spec.NodeName != node {
			return fmt.Errorf("pod web is scheduled to %q", web.Spec.NodeName)
		}
		return running(web)
	})

	metrics, stopMetrics := forward(t, cfg.Client().RESTConfig(), apiServerPod(ctx, t, k8s, key), konnectivityMetricsPort)
	defer stopMetrics()
	count := dials(ctx, t, metrics)
	oneDial := func(call string) {
		t.Helper()
		after := dials(ctx, t, metrics)
		t.Logf("konnectivity-server's dials: %d before %s, %d after", count, call, after)
		if after != count+1 {
			t.Errorf("%s took konnectivity-server's dials from %d to %d; want one dial", call, count, after)
		}
		count = after
	}

	logs, err := kubernetes.NewForConfigOrDie(access.cfg).CoreV1().Pods(web.Namespace).GetLogs(web.Name, &corev1.PodLogOptions{}).DoRaw(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(logs), "Started HTTP server on port 8080") {
		t.Errorf("the logs of pod web lack agnhost's start line:\n%s", logs)
	}
	oneDial("logs")
	var stdout, stderr bytes.Buffer
	if err := access.resources.ExecInPod(ctx, web.Namespace, web.Name, "web", []string{"hostname"}, &stdout, &stderr); err != nil {
		t.Fatalf("exec hostname in pod web: %v\n%s", err, stderr.String())
	}
	if hostname := strings.TrimSpace(stdout.String()); hostname != web.Name {
		t.Errorf("exec hostname in pod web printed %q", hostname)
	}
	oneDial("exec")
	stdout.Reset()
	stderr.Reset()
	execURL := kubernetes.NewForConfigOrDie(access.cfg).CoreV1().RESTClient().Post().Resource("pods").Namespace(web.Namespace).Name(web.Name).SubResource("exec").
		VersionedParams(&corev1.PodExecOptions{Container: "web", Command: []string{"hostname"}, Stdout: true, Stderr: true}, scheme.ParameterCodec).URL()
	webSocket, err := remotecommand.NewWebSocketExecutor(access.cfg, http.MethodGet, execURL.String())
	if err != nil {
		t.Fatal(err)
	}
	if err := webSocket.StreamWithContext(ctx, remotecommand.StreamOptions{Stdout: &stdout, Stderr: &stderr}); err != nil {
		t.Fatalf("exec hostname in pod web over WebSocket: %v\n%s", err, stderr.String())
	}
	if hostname := strings.TrimSpace(stdout.String()); hostname != web.Name {
		t.Errorf("exec hostname in pod web over WebSocket printed %q", hostname)
	}
	oneDial("exec over WebSocket")
	local, stopWeb := forward(t, access.cfg, web, 8080)
	defer stopWeb()
	if status, echo := httpGet(ctx, t, http.DefaultClient, "http://"+local+"/echo?msg=through-the-tunnel"); status != http.StatusOK || echo != "through-the-tunnel" {
		t.Errorf("port-forward to pod web answered %d %q", status, echo)
	}
	oneDial("port-forward")
}

func rollAPIServer(ctx context.Context, t *testing.T, cfg *envconf.Config, k8s client.Client, key client.ObjectKey) time.Time {
	t.Helper()
	cp := &lodiav1alpha1.ControlPlane{}
	if err := k8s.Get(ctx, key, cp); err != nil {
		t.Fatal(err)
	}
	before := apiServerPods(ctx, t, k8s, key)
	old := apiServerPod(ctx, t, k8s, key)
	patch := client.MergeFrom(cp.DeepCopy())
	cp.Spec.APIServer = &lodiav1alpha1.APIServer{ExtraArgs: []lodiav1alpha1.Arg{{Name: "event-ttl", Value: new(lodiav1alpha1.FlagValue("1h0m0s"))}}}
	if err := k8s.Patch(ctx, cp, patch); err != nil {
		t.Fatal(err)
	}
	t.Logf("apiServer.extraArgs takes --event-ttl at generation %d, and pod %s rolls", cp.Generation, old.Name)
	until(ctx, t, 4*time.Minute, "the API server rolled out and pod "+old.Name+" is gone", func(ctx context.Context) error {
		if err := gone(k8s.Get(ctx, client.ObjectKeyFromObject(old), &corev1.Pod{})); err != nil {
			return fmt.Errorf("pod %s: %w", old.Name, err)
		}
		fresh := &lodiav1alpha1.ControlPlane{}
		if err := k8s.Get(ctx, key, fresh); err != nil {
			return err
		}
		if c := meta.FindStatusCondition(fresh.Status.Conditions, lodiav1alpha1.ConditionAPIServerReady); c == nil || c.Status != metav1.ConditionTrue || c.ObservedGeneration != fresh.Generation {
			return fmt.Errorf("APIServerReady is %+v at generation %d", c, fresh.Generation)
		}
		return nil
	})
	rolled := time.Now()
	gatesExited(ctx, t, cfg, k8s, key, before)
	return rolled
}

func rollUnderLoops(ctx context.Context, t *testing.T, cfg *envconf.Config, k8s client.Client, key client.ObjectKey, loops []apiLoopRun) {
	t.Helper()
	before := readLoops(ctx, t, "every loop's counts are read before the rollout", loops)
	rolled := rollAPIServer(ctx, t, cfg, k8s, key)
	after, logs := readLoopsPast(ctx, t, rolled.Add(apiLoopTimeout+time.Second), loops)
	checkLoops(t, loops, before, after, logs)
}

func listAPIServerPods(ctx context.Context, k8s client.Client, key client.ObjectKey) ([]corev1.Pod, error) {
	pods := &corev1.PodList{}
	err := k8s.List(ctx, pods, client.InNamespace(key.Namespace), client.MatchingLabels{
		lodiav1alpha1.ControlPlaneLabel: key.Name, lodiav1alpha1.ComponentLabel: lodiav1alpha1.APIServerComponent,
	})
	return pods.Items, err
}

func apiServerPods(ctx context.Context, t *testing.T, k8s client.Client, key client.ObjectKey) map[types.UID]bool {
	t.Helper()
	pods, err := listAPIServerPods(ctx, k8s, key)
	if err != nil {
		t.Fatal(err)
	}
	uids := map[types.UID]bool{}
	for _, pod := range pods {
		uids[pod.UID] = true
	}
	return uids
}

type gateExit struct {
	Reason     string  `json:"reason"`
	DestHost   int     `json:"destHost"`
	Default    int     `json:"default"`
	DaemonSet  int     `json:"daemonSetReady"`
	Deployment int     `json:"deploymentReady"`
	Seconds    float64 `json:"seconds"`
}

func gatesExited(ctx context.Context, t *testing.T, cfg *envconf.Config, k8s client.Client, key client.ObjectKey, before map[types.UID]bool) {
	t.Helper()
	logs := kubernetes.NewForConfigOrDie(cfg.Client().RESTConfig()).CoreV1().Pods(key.Namespace)
	exits := map[string]gateExit{}
	until(ctx, t, 4*time.Minute, "every new API server pod's konnectivity-gate logged its exit", func(ctx context.Context) error {
		pods, err := listAPIServerPods(ctx, k8s, key)
		if err != nil {
			return err
		}
		clear(exits)
		for i := range pods {
			pod := &pods[i]
			if !pod.DeletionTimestamp.IsZero() || before[pod.UID] {
				continue
			}
			raw, err := logs.GetLogs(pod.Name, &corev1.PodLogOptions{Container: "konnectivity-gate"}).DoRaw(ctx)
			if err != nil {
				return fmt.Errorf("the log of pod %s's konnectivity-gate: %w", pod.Name, err)
			}
			for line := range strings.Lines(string(raw)) {
				var entry struct {
					Msg string `json:"msg"`
					gateExit
				}
				if json.Unmarshal([]byte(line), &entry) == nil && entry.Msg == "done waiting for the agents" {
					exits[pod.Name] = entry.gateExit
				}
			}
			if _, ok := exits[pod.Name]; !ok {
				return fmt.Errorf("pod %s's konnectivity-gate has logged no exit: %q", pod.Name, raw)
			}
		}
		if len(exits) == 0 {
			return errors.New("no new API server pod")
		}
		return nil
	})
	for _, name := range slices.Sorted(maps.Keys(exits)) {
		e := exits[name]
		t.Logf("pod %s's konnectivity-gate held kube-apiserver %gs and exited on %s: konnectivity-server held %d agents by destHost and %d by default; the tenant ran %d ready in its DaemonSet and %d in its Deployment",
			name, e.Seconds, e.Reason, e.DestHost, e.Default, e.DaemonSet, e.Deployment)
		if e.Reason != "agents" {
			t.Errorf("pod %s's konnectivity-gate exited on %s, want the agents", name, e.Reason)
		}
	}
}

func createTenant(ctx context.Context, t *testing.T, k8s client.Client, key client.ObjectKey, class string, change ...func(*lodiav1alpha1.ControlPlaneSpec)) {
	t.Helper()
	create(ctx, t, k8s, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: key.Namespace}})
	create(ctx, t, k8s, &lodiav1alpha1.DatastoreClass{
		ObjectMeta: metav1.ObjectMeta{Name: class},
		Spec:       lodiav1alpha1.DatastoreClassSpec{Storage: lodiav1alpha1.EtcdStorage{Size: resource.MustParse("16Gi"), ReclaimPolicy: "Retain"}},
	})
	cp := &lodiav1alpha1.ControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace},
		Spec: lodiav1alpha1.ControlPlaneSpec{
			Version:            kindNodeVersion(t),
			DatastoreClassName: class,
			Endpoint:           lodiav1alpha1.Endpoint{NodePort: &lodiav1alpha1.NodePortEndpoint{}},
			Networking:         lodiav1alpha1.Networking{ServiceCIDRs: []lodiav1alpha1.CIDR{"10.32.0.0/16"}, PodCIDRs: []lodiav1alpha1.CIDR{gatePodCIDR}},
			Addons:             &lodiav1alpha1.Addons{KubeProxy: &lodiav1alpha1.KubeProxy{Conntrack: &lodiav1alpha1.KubeProxyConntrack{MaxPerCore: new(int32(0))}}},
		},
	}
	for _, c := range change {
		c(&cp.Spec)
	}
	create(ctx, t, k8s, cp)
	t.Logf("ControlPlane %s created at %s", key, cp.Spec.Version)
}

func kindNodeVersion(t *testing.T) string {
	t.Helper()
	return nodeVersion(t, newestNode)
}

func nodeVersion(t *testing.T, node string) string {
	t.Helper()
	image, err := reference.ParseNormalizedNamed(node)
	tagged, ok := image.(reference.Tagged)
	if err != nil || !ok {
		t.Fatalf("the node image %s has no version: %v", node, err)
	}
	return tagged.Tag()
}

func closeTenant(ctx context.Context, t *testing.T, k8s client.Client, key client.ObjectKey, class string) {
	t.Helper()
	if k8s == nil {
		return
	}
	for _, obj := range []client.Object{
		&lodiav1alpha1.DatastoreClass{ObjectMeta: metav1.ObjectMeta{Name: class}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: key.Namespace}},
	} {
		if err := client.IgnoreNotFound(k8s.Delete(ctx, obj)); err != nil {
			t.Error(err)
		}
	}
}

func controlPlaneReady(ctx context.Context, k8s client.Client, key client.ObjectKey, cp *lodiav1alpha1.ControlPlane) error {
	if err := k8s.Get(ctx, key, cp); err != nil {
		return err
	}
	if c := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionReady); c == nil || c.Status != metav1.ConditionTrue || c.ObservedGeneration != cp.Generation {
		return fmt.Errorf("Ready is %+v at generation %d", c, cp.Generation)
	}
	return nil
}

type tenantAccess struct {
	cfg        *rest.Config
	kubeconfig clientcmdapi.Config
	client     client.Client
	resources  *resources.Resources
}

func openTenant(ctx context.Context, t *testing.T, k8s client.Client, key client.ObjectKey) *tenantAccess {
	t.Helper()
	return connect(t, requestKubeconfig(ctx, t, k8s, key))
}

func connect(t *testing.T, kubeconfig *clientcmdapi.Config) *tenantAccess {
	t.Helper()
	cfg, err := clientcmd.NewNonInteractiveClientConfig(*kubeconfig, kubeconfig.CurrentContext, nil, nil).ClientConfig()
	if err != nil {
		t.Fatal(err)
	}
	c, err := client.New(cfg, client.Options{})
	if err != nil {
		t.Fatal(err)
	}
	r, err := resources.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return &tenantAccess{cfg: cfg, kubeconfig: *kubeconfig, client: c, resources: r}
}

func apiServerPod(ctx context.Context, t *testing.T, k8s client.Client, key client.ObjectKey) *corev1.Pod {
	t.Helper()
	pods, err := listAPIServerPods(ctx, k8s, key)
	if err != nil {
		t.Fatal(err)
	}
	for i := range pods {
		if pod := &pods[i]; pod.DeletionTimestamp.IsZero() && running(pod) == nil {
			return pod
		}
	}
	t.Fatalf("no running API server pod among %d", len(pods))
	return nil
}

func forward(t *testing.T, cfg *rest.Config, pod *corev1.Pod, port int32) (string, func()) {
	t.Helper()
	transport, upgrader, err := spdy.RoundTripperFor(cfg)
	if err != nil {
		t.Fatal(err)
	}
	clientset, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	url := clientset.CoreV1().RESTClient().Post().Resource("pods").Namespace(pod.Namespace).Name(pod.Name).SubResource("portforward").URL()
	dialer := spdy.NewDialer(upgrader, &http.Client{Transport: transport}, http.MethodPost, url)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				stop := make(chan struct{})
				defer close(stop)
				forwarder, err := portforward.NewOnAddresses(dialer, []string{"127.0.0.1"}, []string{fmt.Sprintf(":%d", port)}, stop, make(chan struct{}), io.Discard, os.Stderr)
				if err == nil {
					err = relay(conn, forwarder)
				}
				if err != nil {
					fmt.Fprintf(os.Stderr, "port-forward to %s/%s:%d: %v\n", pod.Namespace, pod.Name, port, err)
				}
			}()
		}
	}()
	return listener.Addr().String(), sync.OnceFunc(func() { _ = listener.Close() })
}

func relay(conn net.Conn, forwarder *portforward.PortForwarder) error {
	defer func() { _ = conn.Close() }()
	failed := make(chan error, 1)
	go func() { failed <- forwarder.ForwardPorts() }()
	select {
	case <-forwarder.Ready:
	case err := <-failed:
		return err
	}
	ports, err := forwarder.GetPorts()
	if err != nil {
		return err
	}
	remote, err := net.Dial("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(int(ports[0].Local))))
	if err != nil {
		return err
	}
	go func() {
		_, _ = io.Copy(remote, conn)
		_ = remote.Close()
	}()
	_, _ = io.Copy(conn, remote)
	return nil
}

func bootstrapToken(ctx context.Context, t *testing.T, c client.Client) string {
	t.Helper()
	token := createBootstrapToken(ctx, t, c)
	id, _, _ := strings.Cut(token, ".")
	until(ctx, t, time.Minute, "the bootstrap signer signed cluster-info for token "+id, func(ctx context.Context) error {
		return clusterInfoSigned(ctx, c, token)
	})
	return token
}

func clusterInfoSigned(ctx context.Context, c client.Client, token string) error {
	id, _, _ := strings.Cut(token, ".")
	info := &corev1.ConfigMap{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: metav1.NamespacePublic, Name: bootstrapapi.ConfigMapClusterInfo}, info); err != nil {
		return err
	}
	if _, signed := info.Data[bootstrapapi.JWSSignatureKeyPrefix+id]; !signed {
		return fmt.Errorf("cluster-info has no %s%s", bootstrapapi.JWSSignatureKeyPrefix, id)
	}
	return nil
}

func createBootstrapToken(ctx context.Context, t *testing.T, c client.Client) string {
	t.Helper()
	token, err := bootstraputil.GenerateBootstrapToken()
	if err != nil {
		t.Fatal(err)
	}
	id, secret, _ := strings.Cut(token, ".")
	create(ctx, t, c, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceSystem, Name: bootstraputil.BootstrapTokenSecretName(id)},
		Type:       bootstrapapi.SecretTypeBootstrapToken,
		StringData: map[string]string{
			bootstrapapi.BootstrapTokenIDKey:               id,
			bootstrapapi.BootstrapTokenSecretKey:           secret,
			bootstrapapi.BootstrapTokenExpirationKey:       time.Now().Add(time.Hour).UTC().Format(time.RFC3339),
			bootstrapapi.BootstrapTokenUsageAuthentication: "true",
			bootstrapapi.BootstrapTokenUsageSigningKey:     "true",
			bootstrapapi.BootstrapTokenExtraGroupsKey:      "system:bootstrappers:kubeadm:default-node-token",
		},
	})
	return token
}

func joinOneNode(ctx context.Context, t *testing.T, cfg *envconf.Config, k8s client.Client, key client.ObjectKey, access *tenantAccess) string {
	t.Helper()
	return joinNodes(ctx, t, cfg, k8s, key, access, 1)[0]
}

func joinNodes(ctx context.Context, t *testing.T, cfg *envconf.Config, k8s client.Client, key client.ObjectKey, access *tenantAccess, count int) []string {
	t.Helper()
	token := bootstrapToken(ctx, t, access.client)
	nodes := make([]string, 0, count)
	for i := 1; i <= count; i++ {
		nodes = append(nodes, joinNode(ctx, t, cfg, k8s, key, access, token, i))
	}
	installCNI(ctx, t, access, nodes[0])
	for _, node := range nodes {
		waitForNode(ctx, t, access, node)
	}
	waitForAgents(ctx, t, access, count)
	waitForTunnels(ctx, t, cfg, k8s, key, count)
	return nodes
}

func joinNode(ctx context.Context, t *testing.T, cfg *envconf.Config, k8s client.Client, key client.ObjectKey, access *tenantAccess, token string, i int) string {
	t.Helper()
	node := startNode(ctx, t, cfg.KubeconfigFile(), i)
	kubeadmJoin(ctx, t, k8s, key, access, token, node)
	return node
}

func kubeadmJoin(ctx context.Context, t *testing.T, k8s client.Client, key client.ObjectKey, access *tenantAccess, token, node string) {
	t.Helper()
	cp := &lodiav1alpha1.ControlPlane{}
	if err := k8s.Get(ctx, key, cp); err != nil {
		t.Fatal(err)
	}
	endpoint := net.JoinHostPort(cp.Status.Endpoint.APIServer.Host, strconv.Itoa(int(cp.Status.Endpoint.APIServer.Port)))
	cas, err := certutil.ParseCertsPEM(access.cfg.CAData)
	if err != nil {
		t.Fatal(err)
	}
	join := []string{"exec", node, "kubeadm", "join", endpoint, "--token", token, "--patches", nodePatches, "--ignore-preflight-errors=SystemVerification"}
	for _, ca := range cas {
		hash := sha256.Sum256(ca.RawSubjectPublicKeyInfo)
		join = append(join, "--discovery-token-ca-cert-hash", "sha256:"+hex.EncodeToString(hash[:]))
	}
	out, err := docker(ctx, join...)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("kubeadm join %s:\n%s", endpoint, out)
	until(ctx, t, time.Minute, "node "+node+" is registered", func(ctx context.Context) error {
		return access.client.Get(ctx, client.ObjectKey{Name: node}, &corev1.Node{})
	})
}

func waitForNode(ctx context.Context, t *testing.T, access *tenantAccess, node string) {
	t.Helper()
	until(ctx, t, 3*time.Minute, "node "+node+" is Ready", func(ctx context.Context) error {
		joined := &corev1.Node{}
		if err := access.client.Get(ctx, client.ObjectKey{Name: node}, joined); err != nil {
			return err
		}
		for _, c := range joined.Status.Conditions {
			if c.Type == corev1.NodeReady && c.Status == corev1.ConditionTrue {
				return nil
			}
		}
		return fmt.Errorf("node %s is not Ready: %+v", node, joined.Status.Conditions)
	})
}

func waitForAgents(ctx context.Context, t *testing.T, access *tenantAccess, count int) {
	t.Helper()
	until(ctx, t, 3*time.Minute, fmt.Sprintf("the konnectivity agents on the %d nodes are ready", count), func(ctx context.Context) error {
		agents := &appsv1.DaemonSet{}
		if err := access.client.Get(ctx, client.ObjectKey{Namespace: metav1.NamespaceSystem, Name: "konnectivity-agent"}, agents); err != nil {
			return err
		}
		if s := agents.Status; s.DesiredNumberScheduled != int32(count) || s.NumberReady != int32(count) {
			return fmt.Errorf("%d of %d agents ready", s.NumberReady, s.DesiredNumberScheduled)
		}
		return nil
	})
}

func waitForTunnels(ctx context.Context, t *testing.T, cfg *envconf.Config, k8s client.Client, key client.ObjectKey, nodes int) {
	t.Helper()
	pods, err := listAPIServerPods(ctx, k8s, key)
	if err != nil {
		t.Fatal(err)
	}
	for i := range pods {
		metrics, stop := forward(t, cfg.Client().RESTConfig(), &pods[i], konnectivityMetricsPort)
		until(ctx, t, time.Minute, fmt.Sprintf("konnectivity-server in pod %s holds the agents of %d nodes", pods[i].Name, nodes), func(ctx context.Context) error {
			_, body := httpGet(ctx, t, http.DefaultClient, "http://"+metrics+"/metrics")
			if held, want := heldAgents.FindString(body), heldAgentsMetric+strconv.Itoa(nodes); held != want {
				return fmt.Errorf("its metrics say %q, want %q", held, want)
			}
			return nil
		})
		stop()
	}
}

var (
	nodeDNS    string
	newestNode = cmp.Or(os.Getenv("E2E_NODE_IMAGE"), defaults.Image)
	nodeImage  = newestNode
	nodeImages []reference.NamedTagged
)

func startNode(ctx context.Context, t *testing.T, kubeconfig string, i int) string {
	t.Helper()
	cluster, err := kindCluster(kubeconfig)
	if err != nil {
		t.Fatal(err)
	}
	name := cluster + "-tenant-node-" + strconv.Itoa(i)
	if _, err := docker(ctx, "rm", "--force", "--volumes", name); err != nil {
		t.Fatal(err)
	}
	if _, err := docker(ctx, nodeRunArgs(cluster, name, nodeDNS, nodeImage)...); err != nil {
		t.Fatal(err)
	}
	until(ctx, t, time.Minute, "container "+name+" booted", func(ctx context.Context) error {
		logs, err := docker(ctx, "logs", name)
		if err != nil {
			return err
		}
		if !booted.MatchString(logs) {
			return errors.New("its entrypoint has not reported the boot")
		}
		return nil
	})
	if _, err := docker(ctx, "cp", filepath.Join("testdata", "kubeadm-patches"), name+":"+nodePatches); err != nil {
		t.Fatal(err)
	}
	for _, image := range nodeImages {
		loadImage(ctx, t, kubeconfig, name, image)
	}
	return name
}

func removeContainers(ctx context.Context, cfg *envconf.Config) (context.Context, error) {
	cluster, err := kindCluster(cfg.KubeconfigFile())
	if err != nil {
		return ctx, err
	}
	if err := removeSuiteContainers(ctx, cluster); err != nil {
		fmt.Fprintln(os.Stderr, "remove the containers the suite started:", err)
		return ctx, err
	}
	return ctx, nil
}

func installCNI(ctx context.Context, t *testing.T, access *tenantAccess, node string) {
	t.Helper()
	manifest, err := docker(ctx, "exec", node, "cat", "/kind/manifests/default-cni.yaml")
	if err != nil {
		t.Fatal(err)
	}
	cni, err := template.New("cni").Parse(manifest)
	if err != nil {
		t.Fatal(err)
	}
	var rendered bytes.Buffer
	if err := cni.Execute(&rendered, struct{ PodSubnet string }{gatePodCIDR}); err != nil {
		t.Fatal(err)
	}
	if err := decoder.DecodeEach(ctx, &rendered, decoder.CreateHandler(access.resources)); err != nil {
		t.Fatal(err)
	}
}

func dials(ctx context.Context, t *testing.T, address string) uint64 {
	t.Helper()
	status, metrics := httpGet(ctx, t, http.DefaultClient, "http://"+address+"/metrics")
	if status != http.StatusOK {
		t.Fatalf("konnectivity-server's metrics answer %d:\n%s", status, metrics)
	}
	parser := expfmt.NewTextParser(model.UTF8Validation)
	families, err := parser.TextToMetricFamilies(strings.NewReader(metrics))
	if err != nil {
		t.Fatal(err)
	}
	var count uint64
	for _, m := range families[dialDuration].GetMetric() {
		count += m.GetHistogram().GetSampleCount()
	}
	return count
}

func httpStatus(ctx context.Context, t *testing.T, c *http.Client, method, url string) int {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, method, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	return resp.StatusCode
}

func httpGet(ctx context.Context, t *testing.T, c *http.Client, url string) (int, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, string(body)
}

func setCoreDNS(ctx context.Context, t *testing.T, k8s client.Client, key client.ObjectKey, enabled bool) {
	t.Helper()
	cp := &lodiav1alpha1.ControlPlane{}
	if err := k8s.Get(ctx, key, cp); err != nil {
		t.Fatal(err)
	}
	patch := client.MergeFrom(cp.DeepCopy())
	if cp.Spec.Addons.CoreDNS == nil {
		cp.Spec.Addons.CoreDNS = &lodiav1alpha1.CoreDNS{}
	}
	cp.Spec.Addons.CoreDNS.Enabled = new(enabled)
	if err := k8s.Patch(ctx, cp, patch); err != nil {
		t.Fatal(err)
	}
	t.Logf("addons.coreDNS.enabled is %t at generation %d", enabled, cp.Generation)
}

func coreDNSApplied(ctx context.Context, c client.Client, enabled bool) error {
	inventory := &corev1.ConfigMap{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: metav1.NamespaceSystem, Name: "lodia-inventory"}, inventory); err != nil {
		return err
	}
	var entries []struct{ Kind, Namespace, Name string }
	if err := json.Unmarshal([]byte(inventory.Data["objects"]), &entries); err != nil {
		return err
	}
	listed := make([]string, 0, len(entries))
	for _, e := range entries {
		listed = append(listed, e.Kind+" "+strings.TrimPrefix(e.Namespace+"/"+e.Name, "/"))
	}
	for entry, obj := range coreDNSObjects {
		err := c.Get(ctx, client.ObjectKeyFromObject(obj), obj.DeepCopyObject().(client.Object))
		if err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		if exists, inInventory := err == nil, slices.Contains(listed, entry); exists != enabled || inInventory != enabled {
			return fmt.Errorf("%s: in the tenant %t, in the inventory %t", entry, exists, inInventory)
		}
	}
	return nil
}

func leftovers(ctx context.Context, served *discovery.DiscoveryClient, objects metadata.Interface) ([]string, error) {
	namespaced, err := served.ServerPreferredNamespacedResourcesWithContext(ctx)
	if err != nil {
		return nil, err
	}
	var left []string
	for _, resources := range discovery.FilteredBy(discovery.SupportsAllVerbs{Verbs: []string{"list"}}, namespaced) {
		gv, err := schema.ParseGroupVersion(resources.GroupVersion)
		if err != nil {
			return nil, err
		}
		for _, r := range resources.APIResources {
			if r.Name == "events" {
				continue
			}
			list, err := objects.Resource(gv.WithResource(r.Name)).Namespace(gateTenant).List(ctx, metav1.ListOptions{})
			if err != nil {
				return nil, err
			}
			for _, item := range list.Items {
				if entry := r.Kind + " " + item.Name; !slices.Contains(everyNamespaceHolds, entry) {
					left = append(left, entry)
				}
			}
		}
	}
	slices.Sort(left)
	return left, nil
}

func coreDNSAvailable(ctx context.Context, c client.Client) error {
	coreDNS := &appsv1.Deployment{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: metav1.NamespaceSystem, Name: "coredns"}, coreDNS); err != nil {
		return err
	}
	if s, want := coreDNS.Status, ptr.Deref(coreDNS.Spec.Replicas, 1); s.ObservedGeneration != coreDNS.Generation || s.UpdatedReplicas != want || s.AvailableReplicas != want {
		return fmt.Errorf("%d of %d replicas available", s.AvailableReplicas, want)
	}
	return nil
}

func loadImage(ctx context.Context, t *testing.T, kubeconfig, node string, image reference.NamedTagged) {
	t.Helper()
	cluster, err := kindCluster(kubeconfig)
	if err != nil {
		t.Fatal(err)
	}
	nodes, err := kindcluster.NewProvider().ListNodes(cluster)
	if err != nil || len(nodes) == 0 {
		t.Fatalf("the nodes of kind cluster %s: %d, %v", cluster, len(nodes), err)
	}
	const (
		waitsForTheWholeArchive = "--local"
		dirThatDockerCpReaches  = "/root/"
	)
	archive, local := dirThatDockerCpReaches+apiLoop+".tar", filepath.Join(t.TempDir(), apiLoop+".tar")
	for _, args := range [][]string{
		{"exec", nodes[0].String(), "ctr", "--namespace=k8s.io", "images", "export", waitsForTheWholeArchive, archive, image.String()},
		{"cp", nodes[0].String() + ":" + archive, local},
		{"cp", local, node + ":" + archive},
		{"exec", node, "ctr", "--namespace=k8s.io", "images", "import", "--digests", archive},
	} {
		if _, err := docker(ctx, args...); err != nil {
			t.Fatalf("copy %s from %s into %s: %v", image, nodes[0], node, err)
		}
	}
}

type loopRole int

const (
	readsOutside loopRole = iota
	readsInside
	writesThroughTheTunnel
	writesIntoEtcd
)

type apiLoopRun struct {
	role  loopRole
	where string
	pod   *corev1.Pod
	api   kubernetes.Interface
}

func apiServerURL(cp *lodiav1alpha1.ControlPlane) string {
	return "https://" + net.JoinHostPort(cp.Status.Endpoint.APIServer.Host, strconv.Itoa(int(cp.Status.Endpoint.APIServer.Port)))
}

func startLoops(ctx context.Context, t *testing.T, cfg *envconf.Config, k8s client.Client, access *tenantAccess, key client.ObjectKey, node string, image reference.NamedTagged) []apiLoopRun {
	t.Helper()
	cp := &lodiav1alpha1.ControlPlane{}
	if err := k8s.Get(ctx, key, cp); err != nil {
		t.Fatal(err)
	}
	kubeconfig, err := clientcmd.Write(*requestKubeconfig(ctx, t, k8s, key))
	if err != nil {
		t.Fatal(err)
	}
	for namespace, api := range map[string]client.Client{key.Namespace: k8s, metav1.NamespaceDefault: access.client} {
		create(ctx, t, api, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: apiLoop},
			Data:       map[string][]byte{lodiav1alpha1.KubeconfigKey: kubeconfig},
		})
	}
	loadImage(ctx, t, cfg.KubeconfigFile(), node, image)
	endpoint := apiServerURL(cp)
	outside := loopPod(key.Namespace, apiLoop, apiLoop, image, endpoint)
	inside := loopPod(metav1.NamespaceDefault, apiLoop, apiLoop, image, "https://kubernetes.default")
	inside.Spec.NodeName = node
	create(ctx, t, k8s, outside)
	create(ctx, t, access.client, inside)
	serveWebhookBehindTheTunnel(ctx, t, access, node)
	writer := loopPod(key.Namespace, writeLoop, apiLoop, image, endpoint, "--write="+writeLoop+"/"+apiLoop)
	create(ctx, t, k8s, writer)
	management := kubernetes.NewForConfigOrDie(cfg.Client().RESTConfig())
	return []apiLoopRun{
		{readsOutside, "outside the tenant, to " + endpoint, outside, management},
		{readsInside, "inside the tenant, to https://kubernetes.default", inside, kubernetes.NewForConfigOrDie(access.cfg)},
		{writesThroughTheTunnel, "outside the tenant, writing through a webhook on node " + node + ", to " + endpoint, writer, management},
	}
}

func serveWebhookBehindTheTunnel(ctx context.Context, t *testing.T, access *tenantAccess, node string) {
	t.Helper()
	host := writeLoop + "." + writeLoop + ".svc"
	ca, err := certs.NewCA(writeLoop, time.Now(), 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	serving, err := ca.Issue(certs.Profile{CommonName: host, DNSNames: []string{host}, Usages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}, time.Now(), 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	caPEM, err := certs.CertPEM(ca.Cert)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := certs.CertPEM(serving.Cert)
	if err != nil {
		t.Fatal(err)
	}
	key, err := certs.KeyPEM(serving.Key)
	if err != nil {
		t.Fatal(err)
	}
	labels := map[string]string{"app": writeLoop}
	create(ctx, t, access.client, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: writeLoop}})
	create(ctx, t, access.client, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: writeLoop, Name: "tls"},
		Type:       corev1.SecretTypeTLS,
		Data:       map[string][]byte{corev1.TLSCertKey: cert, corev1.TLSPrivateKeyKey: key},
	})
	create(ctx, t, access.client, &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Namespace: writeLoop, Name: writeLoop},
		Spec:       corev1.ServiceSpec{Selector: labels, Ports: []corev1.ServicePort{{Name: "https", Port: 443, TargetPort: intstr.FromInt32(8443)}}},
	})
	webhook := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: writeLoop, Name: "webhook", Labels: labels},
		Spec: corev1.PodSpec{
			NodeName: node,
			Containers: []corev1.Container{{
				Name:           "webhook",
				Image:          agnhost,
				Args:           []string{"webhook", "--port=8443", "--tls-cert-file=/etc/webhook/" + corev1.TLSCertKey, "--tls-private-key-file=/etc/webhook/" + corev1.TLSPrivateKeyKey},
				Ports:          []corev1.ContainerPort{{Name: "https", ContainerPort: 8443}},
				ReadinessProbe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/readyz", Port: intstr.FromInt32(8443), Scheme: corev1.URISchemeHTTPS}}},
				VolumeMounts:   []corev1.VolumeMount{{Name: "tls", MountPath: "/etc/webhook", ReadOnly: true}},
			}},
			Volumes: []corev1.Volume{{Name: "tls", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "tls"}}}},
		},
	}
	create(ctx, t, access.client, webhook)
	until(ctx, t, 3*time.Minute, "the webhook's pod is ready on node "+node, func(ctx context.Context) error {
		if err := access.client.Get(ctx, client.ObjectKeyFromObject(webhook), webhook); err != nil {
			return err
		}
		if !slices.ContainsFunc(webhook.Status.Conditions, func(c corev1.PodCondition) bool { return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue }) {
			return fmt.Errorf("pod %s/%s is not ready: %+v", webhook.Namespace, webhook.Name, webhook.Status.Conditions)
		}
		return nil
	})
	create(ctx, t, access.client, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: writeLoop, Name: apiLoop}, Data: map[string]string{"apiloop": "unchanged"}})
	path := "/configmaps"
	create(ctx, t, access.client, &admissionregistrationv1.ValidatingWebhookConfiguration{
		ObjectMeta: metav1.ObjectMeta{Name: writeLoop},
		Webhooks: []admissionregistrationv1.ValidatingWebhook{{
			Name:                    "configmaps.e2e.lodia.io",
			ClientConfig:            admissionregistrationv1.WebhookClientConfig{Service: &admissionregistrationv1.ServiceReference{Namespace: writeLoop, Name: writeLoop, Path: &path}, CABundle: caPEM},
			Rules:                   []admissionregistrationv1.RuleWithOperations{{Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Create, admissionregistrationv1.Update}, Rule: admissionregistrationv1.Rule{APIGroups: []string{""}, APIVersions: []string{"v1"}, Resources: []string{"configmaps"}}}},
			FailurePolicy:           ptr.To(admissionregistrationv1.Fail),
			NamespaceSelector:       &metav1.LabelSelector{MatchLabels: map[string]string{corev1.LabelMetadataName: writeLoop}},
			SideEffects:             ptr.To(admissionregistrationv1.SideEffectClassNone),
			AdmissionReviewVersions: []string{"v1"},
		}},
	})
}

func readLoops(ctx context.Context, t *testing.T, what string, loops []apiLoopRun) []loopCounts {
	t.Helper()
	counts := make([]loopCounts, len(loops))
	until(ctx, t, 2*time.Minute, what, func(ctx context.Context) error {
		for i, l := range loops {
			var err error
			if counts[i], _, err = readLoop(ctx, l.api, l.pod); err != nil {
				return err
			}
		}
		return nil
	})
	return counts
}

func readLoopsPast(ctx context.Context, t *testing.T, end time.Time, loops []apiLoopRun) ([]loopCounts, []string) {
	t.Helper()
	counts, logs := make([]loopCounts, len(loops)), make([]string, len(loops))
	until(ctx, t, 2*time.Minute, "each loop reports counts later than "+end.Format(time.RFC3339Nano), func(ctx context.Context) error {
		for i, l := range loops {
			var err error
			if counts[i], logs[i], err = readLoop(ctx, l.api, l.pod); err != nil {
				return err
			}
			if !counts[i].Time.After(end) {
				return fmt.Errorf("pod %s/%s last reported its counts at %s, not later than the end at %s", l.pod.Namespace, l.pod.Name, counts[i].Time, end)
			}
		}
		return nil
	})
	return counts, logs
}

func stopLoops(ctx context.Context, t *testing.T, loops []apiLoopRun) {
	t.Helper()
	for _, l := range loops {
		if err := l.api.CoreV1().Pods(l.pod.Namespace).Delete(ctx, l.pod.Name, metav1.DeleteOptions{}); err != nil {
			t.Error(err)
		}
		if err := client.IgnoreNotFound(l.api.CoreV1().Secrets(l.pod.Namespace).Delete(ctx, apiLoop, metav1.DeleteOptions{})); err != nil {
			t.Error(err)
		}
	}
}

func loopPod(namespace, name, kubeconfig string, image reference.NamedTagged, server string, args ...string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			Containers: []corev1.Container{{
				Name:            apiLoop,
				Image:           image.String(),
				ImagePullPolicy: corev1.PullNever,
				Args:            append([]string{"--kubeconfig=/etc/apiloop/" + lodiav1alpha1.KubeconfigKey, "--server=" + server, "--rate=" + strconv.Itoa(apiLoopRate), "--timeout=" + apiLoopTimeout.String()}, args...),
				VolumeMounts:    []corev1.VolumeMount{{Name: "kubeconfig", MountPath: "/etc/apiloop", ReadOnly: true}},
			}},
			Volumes: []corev1.Volume{{Name: "kubeconfig", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: kubeconfig}}}},
		},
	}
}

func readLoop(ctx context.Context, c kubernetes.Interface, pod *corev1.Pod) (loopCounts, string, error) {
	raw, err := c.CoreV1().Pods(pod.Namespace).GetLogs(pod.Name, &corev1.PodLogOptions{}).DoRaw(ctx)
	if err != nil {
		return loopCounts{}, "", err
	}
	var last loopCounts
	for line := range strings.Lines(string(raw)) {
		if counts, ok := strings.CutPrefix(line, "counts "); ok {
			if err := json.Unmarshal([]byte(counts), &last); err != nil {
				return loopCounts{}, "", err
			}
		}
	}
	if last.Fresh.OK == 0 || last.Reused.OK == 0 {
		return loopCounts{}, "", fmt.Errorf("pod %s/%s has had no answer on new and on reused connections: %+v", pod.Namespace, pod.Name, last)
	}
	return last, string(raw), nil
}

func checkLoops(t *testing.T, loops []apiLoopRun, before, after []loopCounts, logs []string) {
	t.Helper()
	checkLoopsTolerating(t, loops, before, after, logs, nil)
}

func checkLoopsTolerating(t *testing.T, loops []apiLoopRun, before, after []loopCounts, logs, tolerated []string) {
	t.Helper()
	reads := make([]loopRead, len(loops))
	for i, l := range loops {
		reads[i] = loopRead{where: l.where, before: before[i], after: after[i], log: logs[i]}
	}
	report, faults := judgeLoops(reads, tolerated)
	for _, line := range report {
		t.Log(line)
	}
	for _, fault := range faults {
		t.Error(fault)
	}
	if len(faults) == 0 {
		return
	}
	for _, r := range reads {
		for line := range strings.Lines(r.log) {
			fields := strings.Fields(line)
			if len(fields) < 2 || fields[0] != "failed" && fields[0] != "empty" && fields[0] != "retried" {
				continue
			}
			if at, err := time.Parse(time.RFC3339Nano, fields[1]); err == nil && !at.Before(r.before.Time) {
				t.Log(r.where + ": " + strings.TrimSpace(line))
			}
		}
	}
}
