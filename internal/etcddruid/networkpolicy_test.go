// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcddruid

import (
	"net/netip"
	"slices"
	"testing"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	networkingv1ac "k8s.io/client-go/applyconfigurations/networking/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/egress"
)

func storeNetwork(blocked ...string) egress.Network {
	n := egress.Default()
	for _, cidr := range blocked {
		n.BlockCIDRs = append(n.BlockCIDRs, netip.MustParsePrefix(cidr))
	}
	n.StoreEgress = []networkingv1.NetworkPolicyEgressRule{{
		To:    []networkingv1.NetworkPolicyPeer{{NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{corev1.LabelMetadataName: "store"}}, PodSelector: &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "app", Operator: metav1.LabelSelectorOpIn, Values: []string{"s3"}}}}}},
		Ports: []networkingv1.NetworkPolicyPort{{Protocol: new(corev1.ProtocolTCP), Port: new(intstr.FromInt32(7070)), EndPort: new(int32(7071))}},
	}}
	n.APIServerEgress = []networkingv1.NetworkPolicyEgressRule{{To: []networkingv1.NetworkPolicyPeer{{IPBlock: &networkingv1.IPBlock{CIDR: "10.30.0.0/16"}}}}}
	return n
}

func typed(t *testing.T, p *networkingv1ac.NetworkPolicyApplyConfiguration) *networkingv1.NetworkPolicy {
	t.Helper()
	fields, err := runtime.DefaultUnstructuredConverter.ToUnstructured(p)
	if err != nil {
		t.Fatal(err)
	}
	out := &networkingv1.NetworkPolicy{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(fields, out); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestTheMembersPolicyHoldsTheirWholeEgress(t *testing.T) {
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a", UID: "u"}}
	etcd := &druidv1alpha1.Etcd{ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd", Namespace: "team-a"}}
	peers := networkingv1.NetworkPolicyEgressRule{
		To: []networkingv1.NetworkPolicyPeer{{PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{
			"app.kubernetes.io/managed-by": "etcd-druid", "app.kubernetes.io/part-of": "dev-etcd", "app.kubernetes.io/component": "etcd-statefulset",
		}}}},
		Ports: []networkingv1.NetworkPolicyPort{{Protocol: new(corev1.ProtocolTCP), Port: new(intstr.FromInt32(2379))}, {Protocol: new(corev1.ProtocolTCP), Port: new(intstr.FromInt32(2380))}},
	}
	for _, blocked := range [][]string{nil, {"203.0.113.0/24", "2001:db8::/32"}, {"::/0"}, {"0.0.0.0/0", "::/0"}} {
		network := storeNetwork(blocked...)
		applied, err := networkPolicy(cp, etcd, "druid-system", "lodia-system", network)
		if err != nil {
			t.Fatal(err)
		}
		p := typed(t, applied)
		if want := slices.Concat([]networkingv1.NetworkPolicyEgressRule{peers}, network.DNS(), network.ManagementAPI(), network.Public(), network.StoreEgress); !equality.Semantic.DeepEqual(p.Spec.Egress, want) {
			t.Errorf("with %v blocked the egress is %+v, want %+v", blocked, p.Spec.Egress, want)
		}
		if want := []networkingv1.PolicyType{networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress}; !slices.Equal(p.Spec.PolicyTypes, want) {
			t.Errorf("the policy has the types %v, want %v", p.Spec.PolicyTypes, want)
		}
		if p.Labels[lodiav1alpha1.ControlPlaneLabel] != "dev" || len(p.OwnerReferences) != 1 || p.OwnerReferences[0].UID != "u" || !*p.OwnerReferences[0].Controller {
			t.Errorf("the policy is labelled %v and owned by %+v, want the ControlPlane's label and the ControlPlane as its controller", p.Labels, p.OwnerReferences)
		}
		for _, rule := range p.Spec.Egress {
			if len(rule.To) == 0 && len(rule.Ports) == 0 {
				t.Error("the policy holds a rule with neither a peer nor a port")
			}
			for _, peer := range rule.To {
				if peer.IPBlock != nil && (netip.MustParsePrefix(peer.IPBlock.CIDR).Bits() == 0 || len(peer.IPBlock.Except) > 0) {
					t.Errorf("the policy admits %+v", peer.IPBlock)
				}
			}
		}
		if want := []string{p.Name}; !slices.Equal(PolicyNames("dev"), want) {
			t.Errorf("PolicyNames gives %v, want %v", PolicyNames("dev"), want)
		}
	}
}
