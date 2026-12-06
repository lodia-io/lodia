// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcddruid

import (
	"maps"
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

func membersPolicy(t *testing.T, cp *lodiav1alpha1.ControlPlane, etcd *druidv1alpha1.Etcd, operator string) *networkingv1ac.NetworkPolicyApplyConfiguration {
	t.Helper()
	p, err := networkPolicy(cp, etcd, "druid-system", operator, egress.Default())
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestTheOperatorAndEtcdDruidAreAdmittedByTheirPodsInEveryLayout(t *testing.T) {
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a"}}
	for _, store := range []bool{false, true} {
		etcd := &druidv1alpha1.Etcd{ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd", Namespace: "team-a"}}
		druidPorts := []int{2379}
		if store {
			etcd.Spec.Backup.Store = &druidv1alpha1.StoreSpec{}
			druidPorts = append(druidPorts, 8080)
		}
		for _, operator := range []string{"lodia-system", "druid-system"} {
			type admitted struct {
				namespace, pods string
				ports           []int
			}
			var got []admitted
			for _, rule := range membersPolicy(t, cp, etcd, operator).Spec.Ingress {
				for _, peer := range rule.From {
					if peer.NamespaceSelector == nil {
						continue
					}
					a := admitted{namespace: peer.NamespaceSelector.MatchLabels[corev1.LabelMetadataName]}
					if len(peer.NamespaceSelector.MatchLabels) != 1 || peer.NamespaceSelector.MatchExpressions != nil || peer.PodSelector == nil || peer.PodSelector.MatchExpressions != nil || len(rule.From) != 1 {
						t.Errorf("with the operator in %s a rule admits %+v", operator, rule.From)
						continue
					}
					for key, value := range peer.PodSelector.MatchLabels {
						a.pods += key + "=" + value + " "
					}
					for _, port := range rule.Ports {
						a.ports = append(a.ports, port.Port.IntValue())
					}
					got = append(got, a)
				}
			}
			want := []admitted{
				{"druid-system", "gardener.cloud/role=etcd-druid ", druidPorts},
				{operator, "app.kubernetes.io/name=lodia ", []int{2379}},
			}
			if !slices.EqualFunc(got, want, func(a, b admitted) bool {
				return a.namespace == b.namespace && a.pods == b.pods && slices.Equal(a.ports, b.ports)
			}) {
				t.Errorf("with the operator in %s and a store %t the policy admits %+v, want %+v", operator, store, got, want)
			}
		}
	}
}

func TestTheRehearsalsCopyReachesTheClientPortAlone(t *testing.T) {
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a"}}
	etcd := &druidv1alpha1.Etcd{
		ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd", Namespace: "team-a"},
		Spec:       druidv1alpha1.EtcdSpec{Backup: druidv1alpha1.BackupSpec{Store: &druidv1alpha1.StoreSpec{}}},
	}
	copyPods := map[string]string{lodiav1alpha1.ControlPlaneLabel: "dev", lodiav1alpha1.ComponentLabel: lodiav1alpha1.RehearsalComponent}
	var rules int
	for _, rule := range membersPolicy(t, cp, etcd, "lodia-system").Spec.Ingress {
		for _, peer := range rule.From {
			if peer.PodSelector == nil || !maps.Equal(peer.PodSelector.MatchLabels, copyPods) {
				continue
			}
			rules++
			if len(rule.From) != 1 || len(rule.Ports) != 1 || rule.Ports[0].Port.IntValue() != 2379 || *rule.Ports[0].Protocol != corev1.ProtocolTCP {
				t.Errorf("the copy's rule admits %d peers to %+v, want it alone to the client port", len(rule.From), rule.Ports)
			}
		}
	}
	if rules != 1 {
		t.Errorf("%d rules admit the copy's pods, want 1", rules)
	}
}

func storeNetwork(blocked ...string) egress.Network {
	n := egress.Default()
	for _, cidr := range blocked {
		n.BlockedCIDRs = append(n.BlockedCIDRs, netip.MustParsePrefix(cidr))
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

func TestEachEtcdPolicyHoldsItsPodsWholeEgress(t *testing.T) {
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a", UID: "u"}}
	for _, blocked := range [][]string{nil, {"203.0.113.0/24", "2001:db8::/32"}, {"::/0"}, {"0.0.0.0/0", "::/0"}} {
		for _, store := range []bool{false, true} {
			network := storeNetwork(blocked...)
			etcd := &druidv1alpha1.Etcd{ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd", Namespace: "team-a"}}
			memberPorts := []networkingv1.NetworkPolicyPort{{Protocol: new(corev1.ProtocolTCP), Port: new(intstr.FromInt32(2379))}, {Protocol: new(corev1.ProtocolTCP), Port: new(intstr.FromInt32(2380))}}
			if store {
				etcd.Spec.Backup.Store = &druidv1alpha1.StoreSpec{}
				memberPorts = append(memberPorts, networkingv1.NetworkPolicyPort{Protocol: new(corev1.ProtocolTCP), Port: new(intstr.FromInt32(8080))})
			}
			members, err := networkPolicy(cp, etcd, "druid-system", "lodia-system", network)
			if err != nil {
				t.Fatal(err)
			}
			jobs, err := (&Engine{}).JobPolicies(cp, network)
			if err != nil {
				t.Fatal(err)
			}
			peers := networkingv1.NetworkPolicyEgressRule{
				To: []networkingv1.NetworkPolicyPeer{{PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{
					"app.kubernetes.io/managed-by": "etcd-druid", "app.kubernetes.io/part-of": "dev-etcd", "app.kubernetes.io/component": "etcd-statefulset",
				}}}},
				Ports: memberPorts,
			}
			want := map[string]struct {
				types  []networkingv1.PolicyType
				egress [][]networkingv1.NetworkPolicyEgressRule
			}{
				"dev-etcd":            {[]networkingv1.PolicyType{networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress}, [][]networkingv1.NetworkPolicyEgressRule{{peers}, network.DNS(), network.ManagementAPI(), network.Public(), network.StoreEgress}},
				"dev-etcd-compaction": {[]networkingv1.PolicyType{networkingv1.PolicyTypeEgress}, [][]networkingv1.NetworkPolicyEgressRule{network.DNS(), network.ManagementAPI(), network.Public(), network.StoreEgress}},
				"dev-etcd-copy":       {[]networkingv1.PolicyType{networkingv1.PolicyTypeEgress}, [][]networkingv1.NetworkPolicyEgressRule{network.DNS(), network.Public(), network.StoreEgress}},
			}
			var names []string
			for _, applied := range append([]*networkingv1ac.NetworkPolicyApplyConfiguration{members}, jobs...) {
				p := typed(t, applied)
				names = append(names, p.Name)
				w := want[p.Name]
				if egress := slices.Concat(w.egress...); !equality.Semantic.DeepEqual(p.Spec.Egress, egress) {
					t.Errorf("with %v blocked and a store %t %s's egress is %+v, want %+v", blocked, store, p.Name, p.Spec.Egress, egress)
				}
				if !slices.Equal(p.Spec.PolicyTypes, w.types) {
					t.Errorf("%s has the types %v, want %v", p.Name, p.Spec.PolicyTypes, w.types)
				}
				if p.Labels[lodiav1alpha1.ControlPlaneLabel] != "dev" || len(p.OwnerReferences) != 1 || p.OwnerReferences[0].UID != "u" || !*p.OwnerReferences[0].Controller {
					t.Errorf("%s is labelled %v and owned by %+v, want the ControlPlane's label and the ControlPlane as its controller", p.Name, p.Labels, p.OwnerReferences)
				}
				for _, rule := range p.Spec.Egress {
					if len(rule.To) == 0 && len(rule.Ports) == 0 {
						t.Errorf("%s holds a rule with neither a peer nor a port", p.Name)
					}
					for _, peer := range rule.To {
						if peer.IPBlock != nil && (netip.MustParsePrefix(peer.IPBlock.CIDR).Bits() == 0 || len(peer.IPBlock.Except) > 0) {
							t.Errorf("%s admits %+v", p.Name, peer.IPBlock)
						}
					}
				}
			}
			if !slices.Equal(names, PolicyNames("dev")) {
				t.Errorf("the policies are %v, want %v", names, PolicyNames("dev"))
			}
		}
	}
}
