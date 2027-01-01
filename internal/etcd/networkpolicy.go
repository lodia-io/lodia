// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcd

import (
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/egress"
	"go.lodia.io/lodia/internal/etcdpage"
)

// ClientEgress is the rule by which the API servers' policy reaches the members.
// An engine that checks a rule before a Service's address is rewritten admits the address where the Service's selector holds these labels
// (https://github.com/aws/amazon-network-policy-controller-k8s/blob/v1.1.13/pkg/resolvers/endpoints.go#L570-L571).
func ClientEgress(cp *lodiav1alpha1.ControlPlane) networkingv1.NetworkPolicyEgressRule {
	return networkingv1.NetworkPolicyEgressRule{
		To:    []networkingv1.NetworkPolicyPeer{{PodSelector: &metav1.LabelSelector{MatchLabels: PodLabels(cp.Name)}}},
		Ports: tcp(etcdpage.PortClients),
	}
}

// NetworkPolicy holds all that the members may dial, and who may dial them.
func NetworkPolicy(cp *lodiav1alpha1.ControlPlane, operatorNamespace string, network egress.Network) *networkingv1.NetworkPolicy {
	component := func(name string) networkingv1.NetworkPolicyPeer {
		return networkingv1.NetworkPolicyPeer{PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name, lodiav1alpha1.ComponentLabel: name}}}
	}
	members := component(lodiav1alpha1.EtcdComponent)
	operator := networkingv1.NetworkPolicyPeer{
		NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{corev1.LabelMetadataName: operatorNamespace}},
		PodSelector:       &metav1.LabelSelector{MatchLabels: contract.OperatorPods()},
	}
	return &networkingv1.NetworkPolicy{
		TypeMeta:   metav1.TypeMeta{APIVersion: networkingv1.SchemeGroupVersion.String(), Kind: "NetworkPolicy"},
		ObjectMeta: objectMeta(cp, contract.EtcdName(cp.Name)),
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: *members.PodSelector,
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress},
			Ingress: []networkingv1.NetworkPolicyIngressRule{
				{From: []networkingv1.NetworkPolicyPeer{component(lodiav1alpha1.APIServerComponent)}, Ports: tcp(etcdpage.PortClients)},
				{From: []networkingv1.NetworkPolicyPeer{component(lodiav1alpha1.RehearsalComponent)}, Ports: tcp(etcdpage.PortClients)},
				{From: []networkingv1.NetworkPolicyPeer{members}, Ports: tcp(etcdpage.PortClients, etcdpage.PortPeers)},
				{From: []networkingv1.NetworkPolicyPeer{operator}, Ports: tcp(etcdpage.PortClients, etcdpage.PortHelper)},
			},
			Egress: append([]networkingv1.NetworkPolicyEgressRule{
				{To: []networkingv1.NetworkPolicyPeer{members}, Ports: tcp(etcdpage.PortClients, etcdpage.PortPeers)},
			}, network.DNS()...),
		},
	}
}

func tcp(numbers ...int32) []networkingv1.NetworkPolicyPort {
	ports := make([]networkingv1.NetworkPolicyPort, 0, len(numbers))
	for _, number := range numbers {
		ports = append(ports, networkingv1.NetworkPolicyPort{Protocol: new(corev1.ProtocolTCP), Port: new(intstr.FromInt32(number))})
	}
	return ports
}
