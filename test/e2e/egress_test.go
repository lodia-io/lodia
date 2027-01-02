// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/e2e-framework/pkg/envconf"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
)

const egressProbe = "egress-probe"

type prober struct {
	cfg *envconf.Config
	pod *corev1.Pod
}

func egressHolds(ctx context.Context, t *testing.T, cfg *envconf.Config, k8s client.Client, key client.ObjectKey, access *tenantAccess, node string) {
	t.Helper()
	management := internalIP(ctx, t, k8s, "")
	kubelet := net.JoinHostPort(internalIP(ctx, t, access.client, node), "10250")
	gateway := net.JoinHostPort(kindGateway(ctx, t), "6443")
	coreDNS := &corev1.PodList{}
	if err := k8s.List(ctx, coreDNS, client.InNamespace(metav1.NamespaceSystem), client.MatchingLabels{"k8s-app": "kube-dns"}); err != nil || len(coreDNS.Items) == 0 {
		t.Fatalf("the management cluster's DNS pods: %d, %v", len(coreDNS.Items), err)
	}
	dnsMetrics := net.JoinHostPort(coreDNS.Items[0].Status.PodIP, "9153")
	apiService := lodiav1alpha1.APIServerServiceName(key.Name) + "." + key.Namespace + ".svc:" + strconv.Itoa(lodiav1alpha1.APIServerServicePort)

	controllerManagers := &corev1.PodList{}
	if err := k8s.List(ctx, controllerManagers, client.InNamespace(key.Namespace), client.MatchingLabels{
		lodiav1alpha1.ControlPlaneLabel: key.Name, lodiav1alpha1.ComponentLabel: "kube-controller-manager",
	}); err != nil || len(controllerManagers.Items) == 0 {
		t.Fatalf("the controller manager's pods: %d, %v", len(controllerManagers.Items), err)
	}
	member := &corev1.Pod{}
	if err := k8s.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: contract.EtcdPodName(key.Name, 0)}, member); err != nil {
		t.Fatal(err)
	}
	apiServer := probe(ctx, t, cfg, k8s, apiServerPod(ctx, t, k8s, key))
	etcd := probe(ctx, t, cfg, k8s, member)
	controllerManager := probe(ctx, t, cfg, k8s, &controllerManagers.Items[0])
	unrestricted := probe(ctx, t, cfg, k8s, &coreDNS.Items[0])

	for _, c := range []struct {
		from     *prober
		to       string
		admitted bool
	}{
		{unrestricted, net.JoinHostPort(management, "6443"), true},
		{unrestricted, kubelet, true},
		{unrestricted, gateway, true},
		{unrestricted, dnsMetrics, true},
		{apiServer, net.JoinHostPort(management, "6443"), false},
		{etcd, net.JoinHostPort(management, "6443"), false},
		{apiServer, kubelet, false},
		{etcd, kubelet, false},
		{apiServer, gateway, false},
		{etcd, gateway, false},
		{apiServer, "1.1.1.1:443", true},
		{controllerManager, "1.1.1.1:443", false},
		{etcd, "1.1.1.1:443", false},
		{apiServer, "kube-dns.kube-system.svc.cluster.local:53", true},
		{etcd, "kube-dns.kube-system.svc.cluster.local:53", true},
		{apiServer, dnsMetrics, false},
		{controllerManager, apiService, true},
		{etcd, apiService, false},
	} {
		what := fmt.Sprintf("pod %s reaches %s", c.from.pod.Name, c.to)
		if !c.admitted {
			if answer := c.from.connect(ctx, t, c.to); answer != "TIMEOUT" {
				t.Errorf("%s: the connection answered %q, want TIMEOUT, a drop by the pod's NetworkPolicy", what, answer)
			}
			continue
		}
		until(ctx, t, time.Minute, what, func(ctx context.Context) error {
			if answer := c.from.connect(ctx, t, c.to); answer != "" && answer != "REFUSED" {
				return fmt.Errorf("the connection answered %q, want a connection or REFUSED from the destination", answer)
			}
			return nil
		})
	}
}

func probe(ctx context.Context, t *testing.T, cfg *envconf.Config, k8s client.Client, pod *corev1.Pod) *prober {
	t.Helper()
	pod.Spec.EphemeralContainers = append(pod.Spec.EphemeralContainers, corev1.EphemeralContainer{EphemeralContainerCommon: corev1.EphemeralContainerCommon{
		Name:  egressProbe,
		Image: agnhost,
		Args:  []string{"pause"},
		SecurityContext: &corev1.SecurityContext{
			RunAsUser: new(int64(65532)), RunAsNonRoot: new(true), AllowPrivilegeEscalation: new(false), ReadOnlyRootFilesystem: new(true),
			Capabilities: &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}}, SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
		},
	}})
	if err := k8s.SubResource("ephemeralcontainers").Update(ctx, pod); err != nil {
		t.Fatalf("add the egress probe to pod %s: %v", pod.Name, err)
	}
	until(ctx, t, 3*time.Minute, "the egress probe runs in pod "+pod.Name, func(ctx context.Context) error {
		if err := k8s.Get(ctx, client.ObjectKeyFromObject(pod), pod); err != nil {
			return err
		}
		for _, s := range pod.Status.EphemeralContainerStatuses {
			if s.Name == egressProbe && s.State.Running != nil {
				return nil
			}
		}
		return fmt.Errorf("container %s is not running: %+v", egressProbe, pod.Status.EphemeralContainerStatuses)
	})
	return &prober{cfg: cfg, pod: pod}
}

func (p *prober) connect(ctx context.Context, t *testing.T, address string) string {
	t.Helper()
	var stdout, stderr bytes.Buffer
	err := p.cfg.Client().Resources().ExecInPod(ctx, p.pod.Namespace, p.pod.Name, egressProbe, []string{"/agnhost", "connect", address, "--timeout=5s"}, &stdout, &stderr)
	if err == nil {
		return ""
	}
	answer, _, _ := strings.Cut(strings.TrimSpace(stderr.String()), ":")
	if answer == "" {
		t.Fatalf("exec in pod %s: %v", p.pod.Name, err)
	}
	return answer
}

func internalIP(ctx context.Context, t *testing.T, c client.Client, name string) string {
	t.Helper()
	nodes := &corev1.NodeList{}
	if err := c.List(ctx, nodes); err != nil {
		t.Fatal(err)
	}
	for _, node := range nodes.Items {
		if name != "" && node.Name != name {
			continue
		}
		for _, address := range node.Status.Addresses {
			if address.Type == corev1.NodeInternalIP && net.ParseIP(address.Address).To4() != nil {
				return address.Address
			}
		}
	}
	t.Fatalf("no node %q with an IPv4 InternalIP among %d", name, len(nodes.Items))
	return ""
}

func kindGateway(ctx context.Context, t *testing.T) string {
	t.Helper()
	out, err := docker(ctx, "network", "inspect", "kind", "--format", "{{range .IPAM.Config}}{{.Gateway}} {{end}}")
	if err != nil {
		t.Fatal(err)
	}
	for gateway := range strings.FieldsSeq(out) {
		if net.ParseIP(gateway).To4() != nil {
			return gateway
		}
	}
	t.Fatalf("the kind network has no IPv4 gateway: %s", out)
	return ""
}
