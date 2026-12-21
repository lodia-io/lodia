// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcddruid

import (
	"fmt"

	druidapicommon "github.com/gardener/etcd-druid/api/common"
	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	networkingv1ac "k8s.io/client-go/applyconfigurations/networking/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/egress"
)

// etcd-druid's defaults for the ports that Lodia leaves unset in the Etcd
// (etcd-druid@v0.40.1 internal/common/constants.go#L55-L60).
// The policy names them by number, since the peer port and the sidecar's have one name, "server" (internal/component/statefulset/constants.go#L12-L15).
const (
	etcdPeerPort          int32 = 2380
	etcdBackupRestorePort int32 = 8080
)

const copyComponent = "etcd-copy"

// The selector of etcd-druid's chart, and the one label that Gardener's own install gives etcd-druid's pods
// (etcd-druid@v0.40.1 charts/templates/deployment.yaml#L12-L19, gardener@v1.155.2 pkg/component/etcd/etcd/bootstrap.go#L261-L263).
const (
	druidRoleLabel = "gardener.cloud/role"
	druidRole      = "etcd-druid"
)

func PolicyNames(cp string) []string {
	etcd := contract.EtcdName(cp)
	return []string{etcd, etcd + "-compaction", etcd + "-copy", etcd + "-rehearsal"}
}

// ClientEgress names the members by the selector of their client Service.
// An engine that checks a rule before the Service's address is rewritten, as the AWS network policy controller does, then admits that address, too.
func ClientEgress(cp *lodiav1alpha1.ControlPlane) networkingv1.NetworkPolicyEgressRule {
	return networkingv1.NetworkPolicyEgressRule{
		To: []networkingv1.NetworkPolicyPeer{{PodSelector: &metav1.LabelSelector{MatchLabels: clientSelector(contract.EtcdName(cp.Name))}}},
		// Lodia sets no other client port in an Etcd.
		Ports: []networkingv1.NetworkPolicyPort{{Protocol: new(corev1.ProtocolTCP), Port: new(intstr.FromInt32(druidapicommon.DefaultPortEtcdClient))}},
	}
}

// clientSelector is the selector of the client Service
// (etcd-druid@v0.40.1 internal/component/clientservice/clientservice.go#L117).
func clientSelector(etcd string) map[string]string {
	labels := druidv1alpha1.GetDefaultLabels(metav1.ObjectMeta{Name: etcd})
	labels[druidv1alpha1.LabelComponentKey] = "etcd-statefulset"
	return labels
}

func (e *Engine) NetworkPolicy(cp *lodiav1alpha1.ControlPlane, s *Store, operatorNamespace string, network egress.Network) (*networkingv1ac.NetworkPolicyApplyConfiguration, error) {
	return networkPolicy(cp, s.etcd, e.Namespace, operatorNamespace, network)
}

// JobPolicies leave the ingress open, since nothing dials the pods of these Jobs.
// A rehearsal of a restore reads the store as a copy Job does, and may compare what it restored with the tenant's etcd.
func (e *Engine) JobPolicies(cp *lodiav1alpha1.ControlPlane, network egress.Network) ([]*networkingv1ac.NetworkPolicyApplyConfiguration, error) {
	etcd := metav1.ObjectMeta{Name: contract.EtcdName(cp.Name)}
	compaction := druidv1alpha1.GetDefaultLabels(etcd)
	compaction[druidv1alpha1.LabelAppNameKey] = druidv1alpha1.GetCompactionJobName(etcd)
	names := PolicyNames(cp.Name)
	var out []*networkingv1ac.NetworkPolicyApplyConfiguration
	for _, job := range []struct {
		name   string
		pods   map[string]string
		egress [][]networkingv1.NetworkPolicyEgressRule
	}{
		{names[1], compaction, [][]networkingv1.NetworkPolicyEgressRule{network.DNS(), network.ManagementAPI(), network.Public(), network.StoreEgress}},
		{names[2], copyPodLabels(cp.Name), [][]networkingv1.NetworkPolicyEgressRule{network.DNS(), network.Public(), network.StoreEgress}},
		{names[3], map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name, contract.RehearsalLabel: contract.RestoreRehearsal}, [][]networkingv1.NetworkPolicyEgressRule{network.DNS(), network.Public(), network.StoreEgress, {ClientEgress(cp)}}},
	} {
		rules, err := egressRules(job.egress...)
		if err != nil {
			return nil, err
		}
		out = append(out, policy(cp, job.name).
			WithSpec(networkingv1ac.NetworkPolicySpec().
				WithPodSelector(metav1ac.LabelSelector().WithMatchLabels(job.pods)).
				WithPolicyTypes(networkingv1.PolicyTypeEgress).
				WithEgress(rules...)))
	}
	return out, nil
}

// copyPodLabels reach a copy Job's pods as the task's podLabels
// (etcd-druid@v0.40.1 api/core/v1alpha1/etcdcopybackupstask.go#L40-L42),
// so that the policy of the copy Jobs selects them.
func copyPodLabels(cp string) map[string]string {
	return map[string]string{lodiav1alpha1.ControlPlaneLabel: cp, lodiav1alpha1.ComponentLabel: copyComponent}
}

func egressRules(lists ...[]networkingv1.NetworkPolicyEgressRule) ([]*networkingv1ac.NetworkPolicyEgressRuleApplyConfiguration, error) {
	var out []*networkingv1ac.NetworkPolicyEgressRuleApplyConfiguration
	for _, rules := range lists {
		for i := range rules {
			fields, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&rules[i])
			if err != nil {
				return nil, fmt.Errorf("convert an egress rule: %w", err)
			}
			rule := networkingv1ac.NetworkPolicyEgressRule()
			if err := runtime.DefaultUnstructuredConverter.FromUnstructured(fields, rule); err != nil {
				return nil, fmt.Errorf("convert an egress rule: %w", err)
			}
			out = append(out, rule)
		}
	}
	return out, nil
}

func policy(cp *lodiav1alpha1.ControlPlane, name string) *networkingv1ac.NetworkPolicyApplyConfiguration {
	return networkingv1ac.NetworkPolicy(name, cp.Namespace).
		WithLabels(map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name}).
		WithOwnerReferences(metav1ac.OwnerReference().
			WithAPIVersion(lodiav1alpha1.GroupVersion.String()).
			WithKind("ControlPlane").
			WithName(cp.Name).
			WithUID(cp.UID).
			WithController(true).
			WithBlockOwnerDeletion(true))
}

func networkPolicy(cp *lodiav1alpha1.ControlPlane, etcd *druidv1alpha1.Etcd, druidNamespace, operatorNamespace string, network egress.Network) (*networkingv1ac.NetworkPolicyApplyConfiguration, error) {
	members := metav1ac.LabelSelector().WithMatchLabels(memberLabels(etcd))
	component := func(name string) *metav1ac.LabelSelectorApplyConfiguration {
		return metav1ac.LabelSelector().WithMatchLabels(map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name, lodiav1alpha1.ComponentLabel: name})
	}
	tcp := func(port int32) *networkingv1ac.NetworkPolicyPortApplyConfiguration {
		return networkingv1ac.NetworkPolicyPort().WithProtocol(corev1.ProtocolTCP).WithPort(intstr.FromInt32(port))
	}
	clientPort := druidv1alpha1.GetClientPort(etcd)
	memberPorts := []*networkingv1ac.NetworkPolicyPortApplyConfiguration{tcp(clientPort), tcp(etcdPeerPort)}
	druidPorts := []*networkingv1ac.NetworkPolicyPortApplyConfiguration{tcp(clientPort)}
	if etcd.IsBackupStoreEnabled() {
		memberPorts = append(memberPorts, tcp(etcdBackupRestorePort))
		druidPorts = append(druidPorts, tcp(etcdBackupRestorePort))
	}
	pods := func(namespace string, labels map[string]string) *networkingv1ac.NetworkPolicyPeerApplyConfiguration {
		return networkingv1ac.NetworkPolicyPeer().
			WithNamespaceSelector(metav1ac.LabelSelector().WithMatchLabels(map[string]string{corev1.LabelMetadataName: namespace})).
			WithPodSelector(metav1ac.LabelSelector().WithMatchLabels(labels))
	}
	rules := []*networkingv1ac.NetworkPolicyIngressRuleApplyConfiguration{
		networkingv1ac.NetworkPolicyIngressRule().WithFrom(networkingv1ac.NetworkPolicyPeer().WithPodSelector(component(lodiav1alpha1.APIServerComponent))).WithPorts(tcp(clientPort)),
		networkingv1ac.NetworkPolicyIngressRule().WithFrom(networkingv1ac.NetworkPolicyPeer().WithPodSelector(component(lodiav1alpha1.RehearsalComponent))).WithPorts(tcp(clientPort)),
		networkingv1ac.NetworkPolicyIngressRule().WithFrom(networkingv1ac.NetworkPolicyPeer().WithPodSelector(members)).WithPorts(memberPorts...),
		networkingv1ac.NetworkPolicyIngressRule().WithFrom(pods(druidNamespace, map[string]string{druidRoleLabel: druidRole})).WithPorts(druidPorts...),
		networkingv1ac.NetworkPolicyIngressRule().WithFrom(pods(operatorNamespace, contract.OperatorPods())).WithPorts(tcp(clientPort)),
	}
	egressRules, err := egressRules(network.DNS(), network.ManagementAPI(), network.Public(), network.StoreEgress)
	if err != nil {
		return nil, err
	}
	peers := networkingv1ac.NetworkPolicyEgressRule().
		WithTo(networkingv1ac.NetworkPolicyPeer().WithPodSelector(metav1ac.LabelSelector().WithMatchLabels(clientSelector(etcd.Name)))).
		WithPorts(memberPorts...)
	return policy(cp, contract.EtcdName(cp.Name)).
		WithSpec(networkingv1ac.NetworkPolicySpec().
			WithPodSelector(members).
			WithPolicyTypes(networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress).
			WithIngress(rules...).
			WithEgress(append([]*networkingv1ac.NetworkPolicyEgressRuleApplyConfiguration{peers}, egressRules...)...)), nil
}
