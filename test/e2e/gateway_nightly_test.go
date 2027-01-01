// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build e2e && gateway

package e2e

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"text/tabwriter"
	"time"

	"github.com/distribution/reference"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

const (
	g6Client        = "g6client"
	g6Bound         = 5.0
	g6TunnelFactor  = 2.2
	g6ServiceSuffix = "-g6-direct"

	floodSessions  = 1500
	floodInSockets = 100 << 20
	floodBesideAPI = 1 << 30
	floodStandsFor = 20 * time.Second
)

type g6Path struct {
	Name       string  `json:"name"`
	P50Ms      float64 `json:"p50Ms"`
	P99Ms      float64 `json:"p99Ms"`
	DeltaP99Ms float64 `json:"deltaP99Ms"`
	CILowMs    float64 `json:"ciLowMs"`
	CIHighMs   float64 `json:"ciHighMs"`
	Errors     int64   `json:"errors"`
	Dials      int64   `json:"dials"`
}

type g6Mix struct {
	Name  string   `json:"name"`
	N     int      `json:"n"`
	Paths []g6Path `json:"paths"`
}

func TestGatewayOverhead(t *testing.T) {
	var (
		k8s    client.WithWatch
		access *tenantAccess
		node   string
		image  reference.NamedTagged
	)
	artifacts := t.ArtifactDir()
	key := client.ObjectKey{Namespace: "team-g6", Name: controlPlane}
	const class = "e2e-gateway-g6"
	gateway := tenantsGateway(key.Namespace)
	f := features.New("G6: the Gateway's and the tunnel's latency over a direct path to one API server replica").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			k8s = newClient(t, cfg)
			createTenant(ctx, t, k8s, key, class, behindTheGateway(key.Namespace))
			createGateway(ctx, t, k8s, gateway)
			built, err := build(ctx, cfg.KubeconfigFile(), "./test/"+g6Client)
			if err != nil {
				t.Fatal(err)
			}
			image = built
			return ctx
		}).
		Assess("the tenant is Ready with AddonsAvailable, one replica and one joined node", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			until(ctx, t, 5*time.Minute, "Ready=True", func(ctx context.Context) error {
				return controlPlaneReady(ctx, k8s, key, &lodiav1alpha1.ControlPlane{})
			})
			kubeconfig := requestKubeconfig(ctx, t, k8s, key)
			throughTheGateway(kubeconfig)
			access = connect(t, kubeconfig)
			nodeImages = []reference.NamedTagged{execImage(ctx, t, access)}
			node = joinOneNode(ctx, t, cfg, k8s, key, access)
			loadImage(ctx, t, cfg.KubeconfigFile(), node, image)
			until(ctx, t, 3*time.Minute, "CoreDNS is available", func(ctx context.Context) error {
				return coreDNSAvailable(ctx, access.client)
			})
			until(ctx, t, 3*time.Minute, "AddonsAvailable=True", func(ctx context.Context) error {
				_, err := conditionAt(ctx, k8s, key, lodiav1alpha1.ConditionAddonsAvailable, metav1.ConditionTrue, lodiav1alpha1.ReasonAvailable)
				return err
			})
			create(ctx, t, k8s, g6DirectService(key))
			t.Log("the tenant idles for 30 seconds")
			time.Sleep(30 * time.Second)
			return ctx
		}).
		Assess("Δp99 is under 5 ms, and on new connections through the tunnel under 2.2 times the p50 of the direct ones, with no error", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			cp := &lodiav1alpha1.ControlPlane{}
			if err := k8s.Get(ctx, key, cp); err != nil {
				t.Fatal(err)
			}
			host := cp.Status.Endpoint.APIServer.Host
			service := &corev1.Service{}
			if err := k8s.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: key.Name + g6ServiceSuffix}, service); err != nil {
				t.Fatal(err)
			}
			direct := fmt.Sprintf("https://%s:%d", gatewayAddress, service.Spec.Ports[0].NodePort)
			through := "https://" + gatewayAddress + ":443"
			kubernetesService := &corev1.Service{}
			if err := access.client.Get(ctx, client.ObjectKey{Namespace: metav1.NamespaceDefault, Name: "kubernetes"}, kubernetesService); err != nil {
				t.Fatal(err)
			}
			tunnel := "https://" + net.JoinHostPort(kubernetesService.Spec.ClusterIP, "443")
			pod := g6Pod(image, host, direct, through, tunnel, node)
			create(ctx, t, access.client, pod)
			clientset := kubernetes.NewForConfigOrDie(access.cfg)
			until(ctx, t, 15*time.Minute, "pod "+g6Client+" completes", func(ctx context.Context) error {
				p, err := clientset.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
				if err != nil {
					return err
				}
				if p.Status.Phase == corev1.PodFailed {
					log, err := clientset.CoreV1().Pods(pod.Namespace).GetLogs(pod.Name, &corev1.PodLogOptions{TailLines: new(int64(20))}).DoRaw(ctx)
					t.Fatalf("pod %s failed (%v):\n%s", g6Client, err, log)
				}
				if p.Status.Phase != corev1.PodSucceeded {
					return fmt.Errorf("the pod is %s", p.Status.Phase)
				}
				return nil
			})
			raw, err := clientset.CoreV1().Pods(pod.Namespace).GetLogs(pod.Name, &corev1.PodLogOptions{}).DoRaw(ctx)
			if err != nil {
				t.Fatal(err)
			}
			result, ok := g6Result(string(raw))
			if !ok {
				t.Fatalf("the pod's log has no result:\n%s", raw)
			}
			table := g6Table(ctx, t, access.client, node, result)
			t.Logf("G6:\n%s", table)
			if err := os.WriteFile(filepath.Join(artifacts, "g6-results.txt"), table, 0o644); err != nil {
				t.Fatal(err)
			}
			for _, m := range result {
				direct := m.Paths[0]
				for _, p := range m.Paths {
					if p.Errors != 0 {
						t.Errorf("%s, %s: %d requests failed", m.Name, p.Name, p.Errors)
					}
					if strings.HasPrefix(m.Name, "M1") && p.Dials != 1 {
						t.Errorf("%s, %s: %d dials on a reused connection, want one", m.Name, p.Name, p.Dials)
					}
					bound := g6Bound
					if strings.HasPrefix(m.Name, "M2") && p.Name == "tunnel" {
						bound = g6TunnelFactor * direct.P50Ms
					}
					if p.Name != direct.Name && p.DeltaP99Ms >= bound {
						t.Errorf("%s, %s: Δp99 %.2f ms, want under %.2f ms, where a direct request has a p50 of %.2f ms", m.Name, p.Name, p.DeltaP99Ms, bound, direct.P50Ms)
					}
				}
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
			closeTenant(ctx, t, k8s, key, class)
			return ctx
		}).
		Feature()
	testenv.Test(t, f)
}

func TestGatewayClusterCARotation(t *testing.T) {
	var (
		k8s    client.WithWatch
		access *tenantAccess
		node   string
		loops  []apiLoopRun
	)
	key := client.ObjectKey{Namespace: "team-gw-rotation", Name: controlPlane}
	const class = "e2e-gateway-rotation"
	gateway := tenantsGateway(key.Namespace)
	f := features.New("a rotation of the cluster CA of a tenant behind the Gateway, under a loop outside and one in a pod").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			k8s = newClient(t, cfg)
			createTenant(ctx, t, k8s, key, class, behindTheGateway(key.Namespace))
			createGateway(ctx, t, k8s, gateway)
			return ctx
		}).
		Assess("the tenant is Ready, a node joins, and a loop outside and one in a pod get answers", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			until(ctx, t, 5*time.Minute, "Ready=True", func(ctx context.Context) error {
				return controlPlaneReady(ctx, k8s, key, &lodiav1alpha1.ControlPlane{})
			})
			kubeconfig := requestKubeconfig(ctx, t, k8s, key)
			throughTheGateway(kubeconfig)
			access = connect(t, kubeconfig)
			nodeImages = []reference.NamedTagged{execImage(ctx, t, access)}
			node = joinOneNode(ctx, t, cfg, k8s, key, access)
			until(ctx, t, 3*time.Minute, "CoreDNS is available", func(ctx context.Context) error {
				return coreDNSAvailable(ctx, access.client)
			})
			image, err := build(ctx, cfg.KubeconfigFile(), "./test/"+apiLoop)
			if err != nil {
				t.Fatal(err)
			}
			started := startLoops(ctx, t, cfg, k8s, access, key, node, image)
			loops = append(loopsOf(started, readsOutside), loopsOf(started, readsInside)...)
			return ctx
		}).
		Assess("the CredentialRotation is Completed with the node Ready all the while and no request lost, from outside through the Gateway or from inside through the tunnel, which ends at a certificate of the new CA", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			before := readLoops(ctx, t, "every loop's counts are read before the rotation", loops)
			rotationPolicyInForce(ctx, t, k8s)
			rotation := createRotation(ctx, t, k8s, key, "cluster-ca", lodiav1alpha1.CredentialRotationSpec{Credential: lodiav1alpha1.RotationCredentialClusterCA})
			rotationReads(ctx, t, k8s, rotation, lodiav1alpha1.ReasonCompleted, 40*time.Minute)
			completed := time.Now()
			t.Logf("the rotation took %s from the object's creation to Completed", completed.Sub(rotation.CreationTimestamp.Time).Round(time.Second))
			stayedReady(ctx, t, access, []string{node}, rotation.CreationTimestamp.Time)
			after, logs := readLoopsPast(ctx, t, completed.Add(apiLoopTimeout+time.Second), loops)
			checkLoops(t, loops, before, after, logs)
			cp := &lodiav1alpha1.ControlPlane{}
			if err := k8s.Get(ctx, key, cp); err != nil {
				t.Fatal(err)
			}
			kubeconfig := requestKubeconfig(ctx, t, k8s, key)
			throughTheGateway(kubeconfig)
			renewed := connect(t, kubeconfig)
			if bytes.Equal(renewed.cfg.CAData, access.cfg.CAData) {
				t.Error("a kubeconfig from after the rotation trusts what one from before it does")
			}
			session, err := intoTheTunnel(ctx, cp.Status.Endpoint.Tunnel, trusting(t, renewed.cfg.CAData))
			if err != nil {
				t.Fatalf("who trusts the new CA alone refuses the tunnel's certificate: %v", err)
			}
			_ = session.Close()
			access = renewed
			return ctx
		}).
		Assess("clients without a credential that ask through the tunnel and read nothing leave serve running under its memory limit and the API server with little in its sockets, and a pod's requests go through once they are gone", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			cp := &lodiav1alpha1.ControlPlane{}
			if err := k8s.Get(ctx, key, cp); err != nil {
				t.Fatal(err)
			}
			pod := apiServerPod(ctx, t, k8s, key)
			serve, apiServer := containerNamed(t, pod, "tunnel"), containerNamed(t, pod, "kube-apiserver")
			leave := flood(ctx, t, cp.Status.Endpoint.Tunnel, cp.Status.Endpoint.APIServer, trusting(t, access.cfg.CAData))
			leftWithTheAPIServer(ctx, t, pod.Spec.NodeName, apiServer.ContainerID)
			if err := k8s.Get(ctx, client.ObjectKeyFromObject(pod), pod); err != nil {
				t.Fatal(err)
			}
			survived(t, apiServer, containerNamed(t, pod, "kube-apiserver"))
			if survived(t, serve, containerNamed(t, pod, "tunnel")) {
				memory, err := readMemory(ctx, pod.Spec.NodeName, serve.ContainerID)
				if err != nil {
					t.Fatal(err)
				}
				t.Logf("serve took %d MiB at most, under a limit of %d MiB, and its sockets hold %d MiB", memory.peak>>20, memory.limit>>20, memory.sockets>>20)
				if memory.peak >= memory.limit {
					t.Errorf("serve took %d bytes at most, want less than its limit of %d", memory.peak, memory.limit)
				}
				if memory.sockets < floodInSockets {
					t.Errorf("the flood left %d MiB in serve's sockets, want at least %d: fewer say nothing about its limit", memory.sockets>>20, floodInSockets>>20)
				}
			}
			leave()
			left := time.Now()
			inside := loopsOf(loops, readsInside)[0]
			var first loopCounts
			until(ctx, t, 30*time.Second, "a pod's requests go through the tunnel, on new connections and on reused ones", func(ctx context.Context) error {
				counts, _, err := readLoop(ctx, inside.api, inside.pod)
				if err != nil {
					return err
				}
				if first.Time.IsZero() && counts.Time.After(left) {
					first = counts
				}
				if first.Time.IsZero() || counts.Fresh.OK == first.Fresh.OK || counts.Reused.OK == first.Reused.OK {
					return fmt.Errorf("the flood left at %s, and the loop's counts were %+v and are %+v", left.Format(time.RFC3339Nano), first, counts)
				}
				return nil
			})
			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			if k8s == nil {
				return ctx
			}
			if err := client.IgnoreNotFound(k8s.Delete(ctx, gateway)); err != nil {
				t.Error(err)
			}
			closeTenant(ctx, t, k8s, key, class)
			return ctx
		}).
		Feature()
	testenv.Test(t, f)
}

func flood(ctx context.Context, t *testing.T, tunnel, api lodiav1alpha1.HostPort, cas *x509.CertPool) (leave func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(ctx)
	t.Cleanup(cancel)
	dialer := &net.Dialer{Timeout: 10 * time.Second, Control: smallReceiveBuffer}
	requests := []byte(strings.Repeat("GET /livez?verbose HTTP/1.1\r\nHost: "+api.Host+"\r\n\r\n", 8))
	var opened, held, asked atomic.Int64
	ask := func(dialed func()) {
		defer dialed()
		raw, err := dialer.DialContext(ctx, "tcp", atTheGateway(tunnel))
		if err != nil {
			return
		}
		defer func() { _ = raw.Close() }()
		defer context.AfterFunc(ctx, func() { _ = raw.Close() })()
		session := raw
		for _, host := range []string{tunnel.Host, api.Host} {
			session = tls.Client(session, &tls.Config{ServerName: host, RootCAs: cas, MinVersion: tls.VersionTLS13})
		}
		handshake, done := context.WithTimeout(ctx, 20*time.Second)
		defer done()
		if err := session.(*tls.Conn).HandshakeContext(handshake); err != nil {
			return
		}
		dialed()
		opened.Add(1)
		held.Add(1)
		defer held.Add(-1)
		for {
			if _, err := session.Write(requests); err != nil {
				return
			}
			asked.Add(1)
		}
	}
	var clients sync.WaitGroup
	dialing := make(chan struct{}, 64)
	clients.Go(func() {
		for range floodSessions {
			dialing <- struct{}{}
			clients.Go(func() { ask(sync.OnceFunc(func() { <-dialing })) })
		}
	})
	var last int64
	moved := time.Now()
	until(ctx, t, 5*time.Minute, "no session of the flood takes another request", func(context.Context) error {
		if n := asked.Load(); n != last {
			last, moved = n, time.Now()
		}
		if still := time.Since(moved); last == 0 || still < 10*time.Second {
			return fmt.Errorf("%d sessions were opened, and %d writes of requests went through, the last %s ago", opened.Load(), last, still.Round(time.Second))
		}
		return nil
	})
	t.Logf("of %d sessions %d were opened and %d are held, after %d writes of requests", floodSessions, opened.Load(), held.Load(), last)
	return func() {
		cancel()
		clients.Wait()
	}
}

func smallReceiveBuffer(_, _ string, c syscall.RawConn) error {
	var setErr error
	err := c.Control(func(fd uintptr) {
		setErr = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF, 4096)
	})
	return errors.Join(err, setErr)
}

func leftWithTheAPIServer(ctx context.Context, t *testing.T, node, containerID string) {
	t.Helper()
	const grows = 1 << 20
	var left cgroupMemory
	var stood int64
	moved := time.Now()
	until(ctx, t, 10*time.Minute, "the flood leaves no more with the API server", func(ctx context.Context) error {
		var err error
		if left, err = readMemory(ctx, node, containerID); err != nil {
			return err
		}
		if left.sockets > stood+grows {
			stood, moved = left.sockets, time.Now()
		}
		if still := time.Since(moved); left.sockets <= floodBesideAPI && still < floodStandsFor {
			return fmt.Errorf("its sockets hold %d MiB, and grew last %s ago", left.sockets>>20, still.Round(time.Second))
		}
		return nil
	})
	machine, err := dockerStdout(ctx, "exec", node, "grep", "^TCP:", "/proc/net/sockstat")
	if err != nil {
		t.Error(err)
	}
	t.Logf("the API server's sockets hold %d MiB, and it took %d MiB at most, under a limit of %d MiB; the machine's sockets, their memory in pages: %s", left.sockets>>20, left.peak>>20, left.limit>>20, machine)
	if left.sockets > floodBesideAPI {
		t.Errorf("the flood left %d MiB in the API server's sockets, want at most %d: does serve announce the segment of a network on its dial?", left.sockets>>20, floodBesideAPI>>20)
	}
}

func survived(t *testing.T, before, after corev1.ContainerStatus) bool {
	t.Helper()
	if after.ContainerID == before.ContainerID && after.State.Running != nil {
		return true
	}
	t.Errorf("the flood ended %s: after %d restarts, %d before, its container is %+v, and the last one %+v", before.Name, after.RestartCount, before.RestartCount, after.State, after.LastTerminationState)
	return false
}

func containerNamed(t *testing.T, pod *corev1.Pod, name string) corev1.ContainerStatus {
	t.Helper()
	statuses := slices.Concat(pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses)
	i := slices.IndexFunc(statuses, func(s corev1.ContainerStatus) bool { return s.Name == name })
	if i < 0 {
		t.Fatalf("pod %s/%s reports no container %s: %+v", pod.Namespace, pod.Name, name, statuses)
	}
	return statuses[i]
}

type cgroupMemory struct {
	peak, limit, sockets int64
}

const readCgroupMemory = `
pid=$(crictl inspect --output go-template --template '{{.info.pid}}' "$1")
cgroup=/sys/fs/cgroup$(sed -n 's/^0:://p' "/proc/$pid/cgroup")
cat "$cgroup/memory.peak" "$cgroup/memory.max"
awk '$1 == "sock" {print $2}' "$cgroup/memory.stat"
`

func readMemory(ctx context.Context, node, containerID string) (cgroupMemory, error) {
	_, id, _ := strings.Cut(containerID, "://")
	out, err := dockerStdout(ctx, "exec", node, "sh", "-euc", readCgroupMemory, "sh", id)
	if err != nil {
		return cgroupMemory{}, fmt.Errorf("read the memory of container %s on %s: %w", id, node, err)
	}
	var m cgroupMemory
	if _, err := fmt.Sscan(out, &m.peak, &m.limit, &m.sockets); err != nil {
		return cgroupMemory{}, fmt.Errorf("the peak, the limit and the sockets of container %s on %s read %q: %w", id, node, out, err)
	}
	return m, nil
}

func g6DirectService(key client.ObjectKey) *corev1.Service {
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name + g6ServiceSuffix},
		Spec: corev1.ServiceSpec{
			Type:     corev1.ServiceTypeNodePort,
			Selector: map[string]string{lodiav1alpha1.ControlPlaneLabel: key.Name, lodiav1alpha1.ComponentLabel: lodiav1alpha1.APIServerComponent},
			Ports:    []corev1.ServicePort{{Name: "https", Port: 6443, TargetPort: intstr.FromInt32(6443), Protocol: corev1.ProtocolTCP}},
		},
	}
}

func g6Pod(image reference.NamedTagged, host, direct, through, tunnel, node string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceDefault, Name: g6Client},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			NodeName:      node,
			Containers: []corev1.Container{{
				Name:            g6Client,
				Image:           image.String(),
				ImagePullPolicy: corev1.PullNever,
				Args:            []string{"--direct=" + direct, "--gateway=" + through, "--tunnel=" + tunnel, "--server-name=" + host},
			}},
		},
	}
}

func g6Result(log string) ([]g6Mix, bool) {
	var result []g6Mix
	for line := range strings.Lines(log) {
		if body, ok := strings.CutPrefix(strings.TrimSpace(line), "g6result "); ok {
			if err := json.Unmarshal([]byte(body), &result); err != nil {
				return nil, false
			}
			return result, true
		}
	}
	return nil, false
}

func g6Table(ctx context.Context, t *testing.T, c client.Client, nodeName string, result []g6Mix) []byte {
	t.Helper()
	node := &corev1.Node{}
	if err := c.Get(ctx, client.ObjectKey{Name: nodeName}, node); err != nil {
		t.Fatal(err)
	}
	info, capacity := node.Status.NodeInfo, node.Status.Capacity
	var out bytes.Buffer
	fmt.Fprintf(&out, "G6 at %s, from a pod on %s (kubelet %s, %s, kernel %s, %s CPUs); one API server replica, one node\n", time.Now().UTC().Format(time.RFC3339), nodeName, info.KubeletVersion, info.ContainerRuntimeVersion, info.KernelVersion, capacity.Cpu())
	fmt.Fprintf(&out, "p99 by nearest rank; Δ against the direct path, with a 95%% bootstrap interval from 1000 resamples of the pairs, fixed seed\n\n")
	var rows bytes.Buffer
	fmt.Fprintln(&rows, "mix\tpath\tn\tp50 (ms)\tp99 (ms)\tΔp99 (ms)\t95% interval (ms)\terrors\tdials")
	for _, m := range result {
		for _, p := range m.Paths {
			delta, interval := "—", "—"
			if p.Name != "direct" {
				delta = strconv.FormatFloat(p.DeltaP99Ms, 'f', 2, 64)
				interval = fmt.Sprintf("[%.2f, %.2f]", p.CILowMs, p.CIHighMs)
			}
			fmt.Fprintf(&rows, "%s\t%s\t%d\t%.2f\t%.2f\t%s\t%s\t%d\t%d\n", m.Name, p.Name, m.N, p.P50Ms, p.P99Ms, delta, interval, p.Errors, p.Dials)
		}
	}
	w := tabwriter.NewWriter(&out, 0, 0, 2, ' ', 0)
	if _, err := w.Write(rows.Bytes()); err != nil {
		t.Fatal(err)
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}

func TestGatewayConformance(t *testing.T) {
	var (
		k8s    client.WithWatch
		access *tenantAccess
	)
	artifacts := t.ArtifactDir()
	key := client.ObjectKey{Namespace: "team-gw-conformance", Name: controlPlane}
	const class = "e2e-gateway-conformance"
	gateway := tenantsGateway(key.Namespace)
	f := features.New("the Kubernetes conformance suite against a tenant behind the Gateway").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			k8s = newClient(t, cfg)
			createTenant(ctx, t, k8s, key, class, behindTheGateway(key.Namespace))
			createGateway(ctx, t, k8s, gateway)
			return ctx
		}).
		Assess("the ControlPlane is Ready behind the Gateway, two nodes join and turn Ready, and CoreDNS is available", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			until(ctx, t, 5*time.Minute, "Ready=True", func(ctx context.Context) error {
				return controlPlaneReady(ctx, k8s, key, &lodiav1alpha1.ControlPlane{})
			})
			kubeconfig := requestKubeconfig(ctx, t, k8s, key)
			throughTheGateway(kubeconfig)
			access = connect(t, kubeconfig)
			nodeImages = []reference.NamedTagged{execImage(ctx, t, access)}
			joinNodes(ctx, t, cfg, k8s, key, access, 2)
			until(ctx, t, 3*time.Minute, "CoreDNS is available", func(ctx context.Context) error {
				return coreDNSAvailable(ctx, access.client)
			})
			return ctx
		}).
		Assess("hydrophone runs the conformance suite in the tenant, and every test on its list passes", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			runConformance(ctx, t, access, artifacts, kindNodeVersion(t))
			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			if k8s == nil {
				return ctx
			}
			if err := client.IgnoreNotFound(k8s.Delete(ctx, gateway)); err != nil {
				t.Error(err)
			}
			closeTenant(ctx, t, k8s, key, class)
			return ctx
		}).
		Feature()
	testenv.Test(t, f)
}
