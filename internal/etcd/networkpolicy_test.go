// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcd_test

import (
	"net/netip"
	"testing"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/intstr"

	"go.lodia.io/lodia/internal/egress"
	"go.lodia.io/lodia/internal/etcd"
)

func ports(protocol corev1.Protocol, numbers ...int32) []networkingv1.NetworkPolicyPort {
	var out []networkingv1.NetworkPolicyPort
	for _, number := range numbers {
		out = append(out, networkingv1.NetworkPolicyPort{Protocol: new(protocol), Port: new(intstr.FromInt32(number))})
	}
	return out
}

func TestThePolicyHoldsTheMembersWholeTraffic(t *testing.T) {
	pods := func(component string) []networkingv1.NetworkPolicyPeer {
		return []networkingv1.NetworkPolicyPeer{{PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"lodia.io/control-plane": "dev", "app.kubernetes.io/name": component}}}}
	}
	operator := []networkingv1.NetworkPolicyPeer{{
		NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"kubernetes.io/metadata.name": "lodia-system"}},
		PodSelector:       &metav1.LabelSelector{MatchLabels: map[string]string{"app.kubernetes.io/name": "lodia"}},
	}}
	anywhere := []networkingv1.NetworkPolicyEgressRule{{To: []networkingv1.NetworkPolicyPeer{{IPBlock: &networkingv1.IPBlock{CIDR: "10.30.0.0/16"}}}}}
	want := networkingv1.NetworkPolicySpec{
		PodSelector: *pods("etcd")[0].PodSelector,
		PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress},
		Ingress: []networkingv1.NetworkPolicyIngressRule{
			{From: pods("kube-apiserver"), Ports: ports(corev1.ProtocolTCP, 2379)},
			{From: pods("rehearsal"), Ports: ports(corev1.ProtocolTCP, 2379)},
			{From: pods("etcd"), Ports: ports(corev1.ProtocolTCP, 2379, 2380)},
			{From: operator, Ports: ports(corev1.ProtocolTCP, 2379, 2381)},
		},
	}
	members := networkingv1.NetworkPolicyEgressRule{To: pods("etcd"), Ports: ports(corev1.ProtocolTCP, 2379, 2380)}
	dns := networkingv1.NetworkPolicyEgressRule{Ports: append(ports(corev1.ProtocolUDP, 5353), ports(corev1.ProtocolTCP, 5353)...)}
	for name, c := range map[string]struct {
		dnsPorts []int32
		egress   []networkingv1.NetworkPolicyEgressRule
	}{
		"a DNS": {[]int32{5353}, []networkingv1.NetworkPolicyEgressRule{members, dns}},
		"none":  {nil, []networkingv1.NetworkPolicyEgressRule{members}},
	} {
		want.Egress = c.egress
		network := egress.Network{DNSPorts: c.dnsPorts, BlockCIDRs: []netip.Prefix{netip.MustParsePrefix("203.0.113.0/24")}, APIServerEgress: anywhere, StoreEgress: anywhere, ManagementAPIPorts: []int32{443}}
		if diff := cmp.Diff(want, etcd.NetworkPolicy(controlPlane(1), "lodia-system", network).Spec); diff != "" {
			t.Errorf("with %s the policy of the members is another (-want +got):\n%s", name, diff)
		}
	}
}

func TestTheAPIServersPolicyAdmitsTheAddressOfTheClientsService(t *testing.T) {
	cp := controlPlane(1)
	rule := etcd.ClientEgress(cp)
	if want := ports(corev1.ProtocolTCP, 2379); !cmp.Equal(rule.Ports, want) || len(rule.To) != 1 {
		t.Fatalf("the rule is %+v, want one peer on port 2379", rule)
	}
	peer, err := metav1.LabelSelectorAsSelector(rule.To[0].PodSelector)
	if err != nil {
		t.Fatal(err)
	}
	for _, service := range etcd.Services(cp) {
		if !peer.Matches(labels.Set(service.Spec.Selector)) {
			t.Errorf("%s selects by %v, which the peer %s does not match, so an engine that reads Services by their selector refuses its address", service.Name, service.Spec.Selector, peer)
		}
	}
	if !peer.Matches(labels.Set(rendered(t, inputs(1)).Spec.Template.Labels)) {
		t.Errorf("the peer %s matches no member", peer)
	}
}
