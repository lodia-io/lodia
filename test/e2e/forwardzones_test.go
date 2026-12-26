// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"maps"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/versions"
)

const (
	zoneServer         = "zone-server"
	zoneServerCorefile = `.:5301 {
    errors
    health
    ready
    hosts {
        10.99.0.1 printer.local
    }
}
.:5302 {
    errors
    hosts {
        10.99.0.2 printer.local
    }
}
`
	zonesFollowWithin = 5 * time.Minute
)

func coreDNSForwardsZones(ctx context.Context, t *testing.T, k8s client.Client, key client.ObjectKey, access *tenantAccess, node string) {
	t.Helper()
	until(ctx, t, 3*time.Minute, "CoreDNS is available", func(ctx context.Context) error {
		return coreDNSAvailable(ctx, access.client)
	})
	coreDNS, api, cp := &appsv1.Deployment{}, &corev1.Service{}, &lodiav1alpha1.ControlPlane{}
	if err := access.client.Get(ctx, client.ObjectKey{Namespace: metav1.NamespaceSystem, Name: "coredns"}, coreDNS); err != nil {
		t.Fatal(err)
	}
	if err := access.client.Get(ctx, client.ObjectKey{Namespace: metav1.NamespaceDefault, Name: "kubernetes"}, api); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Get(ctx, key, cp); err != nil {
		t.Fatal(err)
	}

	corefile := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceSystem, Name: zoneServer}, Data: map[string]string{"Corefile": zoneServerCorefile}}
	created := []client.Object{corefile}
	defer func() {
		if err := replaceCoreDNS(context.Background(), k8s, key, cp.Spec.Addons.CoreDNS); err != nil {
			t.Error(err)
		}
		for _, obj := range created {
			if err := client.IgnoreNotFound(access.client.Delete(context.Background(), obj)); err != nil {
				t.Error(err)
			}
		}
	}()
	defer func() {
		if t.Failed() {
			logCoreDNS(context.Background(), t, access)
		}
	}()
	runCoreDNS := func(name, image, config string) *corev1.Pod {
		t.Helper()
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceSystem, Name: name}, Spec: *coreDNS.Spec.Template.Spec.DeepCopy()}
		pod.Spec.Containers[0].Image = image
		pod.Spec.Volumes[0].ConfigMap.Name = config
		create(ctx, t, access.client, pod)
		created = append(created, pod)
		return pod
	}
	ready := func(what string, pods ...*corev1.Pod) {
		t.Helper()
		until(ctx, t, 3*time.Minute, what, func(ctx context.Context) error {
			for _, pod := range pods {
				if err := access.client.Get(ctx, client.ObjectKeyFromObject(pod), pod); err != nil {
					return err
				}
				if err := running(pod); err != nil {
					return err
				}
			}
			return nil
		})
	}

	create(ctx, t, access.client, corefile)
	server := runCoreDNS(zoneServer, coreDNS.Spec.Template.Spec.Containers[0].Image, corefile.Name)
	ready("the DNS server of the zones is ready", server)
	forwardTo := func(port string) {
		t.Helper()
		upstreams := []lodiav1alpha1.DNSUpstream{lodiav1alpha1.DNSUpstream(net.JoinHostPort(server.Status.PodIP, port))}
		if err := replaceCoreDNS(ctx, k8s, key, &lodiav1alpha1.CoreDNS{ForwardZones: []lodiav1alpha1.ForwardZone{
			{Zone: "local", Upstreams: upstreams}, {Zone: "10.in-addr.arpa", Upstreams: upstreams},
		}}); err != nil {
			t.Fatal(err)
		}
	}
	forwardTo("5301")
	until(ctx, t, time.Minute, "the tenant's Corefile forwards the zones", func(ctx context.Context) error {
		config := &corev1.ConfigMap{}
		if err := access.client.Get(ctx, client.ObjectKeyFromObject(coreDNS), config); err != nil {
			return err
		}
		if !strings.Contains(config.Data["Corefile"], "forward local "+server.Status.PodIP+":5301 {") {
			return fmt.Errorf("the Corefile is\n%s", config.Data["Corefile"])
		}
		return nil
	})
	var minors []*corev1.Pod
	for _, minor := range versions.Minors() {
		latest, _ := versions.Latest(minor)
		images, _ := versions.For(latest)
		minors = append(minors, runCoreDNS("coredns-of-"+strings.ReplaceAll(minor, ".", "-"), images.CoreDNS, coreDNS.Name))
	}
	ready("the CoreDNS of every minor is ready with the tenant's Corefile", minors...)

	asked := slices.DeleteFunc(coreDNSPods(ctx, t, access.client), func(pod corev1.Pod) bool { return pod.Name == zoneServer })
	if len(asked) <= len(minors) {
		t.Fatalf("%d CoreDNS pods, want those of the %d minors and the tenant's own", len(asked), len(minors))
	}
	answered := func(what, printer string) {
		t.Helper()
		answers := map[string]string{
			"printer.local.":                        printer,
			printer:                                 "printer.local.",
			"kubernetes.default.svc.cluster.local.": api.Spec.ClusterIP,
			api.Spec.ClusterIP:                      "kubernetes.default.svc.cluster.local.",
			node + ".":                              internalIP(ctx, t, access.client, node),
		}
		until(ctx, t, zonesFollowWithin, what, func(ctx context.Context) error {
			for _, pod := range asked {
				if err := coreDNSAnswers(ctx, t, access, &pod, answers); err != nil {
					return fmt.Errorf("pod %s of %s: %w", pod.Name, pod.Spec.Containers[0].Image, err)
				}
			}
			return nil
		})
	}
	answered("every CoreDNS answers from the zones' DNS server, the cluster and the node's resolver", "10.99.0.1")
	before := restartsOf(coreDNSPods(ctx, t, access.client))
	forwardTo("5302")
	answered("every CoreDNS answers from the edited upstreams", "10.99.0.2")
	if after := restartsOf(coreDNSPods(ctx, t, access.client)); !maps.Equal(after, before) {
		t.Errorf("the CoreDNS pods and their restarts were %v before the upstreams were edited and are %v, want the same", before, after)
	}
}

func coreDNSAnswers(ctx context.Context, t *testing.T, access *tenantAccess, pod *corev1.Pod, answers map[string]string) error {
	t.Helper()
	address, stop := forward(t, access.cfg, pod, 53)
	defer stop()
	dns := &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", address)
	}}
	for question, want := range answers {
		var got []string
		var err error
		if net.ParseIP(question) != nil {
			got, err = dns.LookupAddr(ctx, question)
		} else {
			var addresses []net.IP
			addresses, err = dns.LookupIP(ctx, "ip4", question)
			for _, a := range addresses {
				got = append(got, a.String())
			}
		}
		if err != nil {
			return err
		}
		if !slices.Equal(got, []string{want}) {
			return fmt.Errorf("the answer for %s is %v, want %s", question, got, want)
		}
	}
	return nil
}

func replaceCoreDNS(ctx context.Context, k8s client.Client, key client.ObjectKey, coreDNS *lodiav1alpha1.CoreDNS) error {
	cp := &lodiav1alpha1.ControlPlane{}
	if err := k8s.Get(ctx, key, cp); err != nil {
		return err
	}
	patch := client.MergeFrom(cp.DeepCopy())
	cp.Spec.Addons.CoreDNS = coreDNS
	return k8s.Patch(ctx, cp, patch)
}

func coreDNSPods(ctx context.Context, t *testing.T, c client.Client) []corev1.Pod {
	t.Helper()
	pods := &corev1.PodList{}
	if err := c.List(ctx, pods, client.InNamespace(metav1.NamespaceSystem)); err != nil {
		t.Fatal(err)
	}
	return slices.DeleteFunc(pods.Items, func(pod corev1.Pod) bool {
		return !pod.DeletionTimestamp.IsZero() || pod.Spec.Containers[0].Name != "coredns"
	})
}

func restartsOf(pods []corev1.Pod) map[string]int32 {
	restarts := map[string]int32{}
	for _, pod := range pods {
		for _, s := range pod.Status.ContainerStatuses {
			restarts[pod.Name+"/"+string(pod.UID)] = s.RestartCount
		}
	}
	return restarts
}

func logCoreDNS(ctx context.Context, t *testing.T, access *tenantAccess) {
	t.Helper()
	logs := kubernetes.NewForConfigOrDie(access.cfg).CoreV1().Pods(metav1.NamespaceSystem)
	for _, pod := range coreDNSPods(ctx, t, access.client) {
		log, err := logs.GetLogs(pod.Name, &corev1.PodLogOptions{TailLines: new(int64(20))}).DoRaw(ctx)
		t.Logf("the end of the log of pod %s of %s: %v\n%s", pod.Name, pod.Spec.Containers[0].Image, err, log)
	}
}
