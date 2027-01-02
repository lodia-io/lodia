// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcd

import (
	"net"
	"strconv"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/etcdpage"
)

const (
	clientPort  = "client"
	peerPort    = "peer"
	metricsPort = "metrics"
)

// Services are the headless one, under which each member has its name, and that of a single member.
func Services(cp *lodiav1alpha1.ControlPlane) []*corev1.Service {
	members := service(cp, contract.EtcdName(cp.Name),
		port(clientPort, etcdpage.PortClients), port(peerPort, etcdpage.PortPeers), port(metricsPort, etcdpage.PortHelper))
	members.Spec.ClusterIP = corev1.ClusterIPNone
	// The members have to find each other before one of them can be ready.
	members.Spec.PublishNotReadyAddresses = true
	single := service(cp, contract.EtcdClientServiceName(cp.Name), port(clientPort, etcdpage.PortClients))
	single.Spec.Selector[appsv1.StatefulSetPodNameLabel] = contract.EtcdPodName(cp.Name, 0)
	return []*corev1.Service{members, single}
}

func service(cp *lodiav1alpha1.ControlPlane, name string, ports ...corev1.ServicePort) *corev1.Service {
	return &corev1.Service{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Service"},
		ObjectMeta: objectMeta(cp, name),
		Spec:       corev1.ServiceSpec{Selector: PodLabels(cp.Name), Ports: ports},
	}
}

func port(name string, number int32) corev1.ServicePort {
	// By a name, an engine that admits a Service's address for the pods behind it finds the port only while one of them exists
	// (https://github.com/aws/amazon-network-policy-controller-k8s/blob/v1.1.13/pkg/resolvers/endpoints.go#L788-L817).
	return corev1.ServicePort{Name: name, Protocol: corev1.ProtocolTCP, Port: number, TargetPort: intstr.FromInt32(number)}
}

// Servers is the value of kube-apiserver's --etcd-servers.
// The name is bare, since one that ends in .svc goes through the search list first, and behind a dead nameserver that takes most of the startup probe.
func Servers(cp *lodiav1alpha1.ControlPlane) string {
	return "https://" + net.JoinHostPort(contract.EtcdClientServiceName(cp.Name), strconv.Itoa(etcdpage.PortClients))
}

// MostMembers is how many pods the StatefulSet can have.
const MostMembers = 3

// clients are the client addresses of all the pods that there can be, whatever number is wanted.
func clients(cp *lodiav1alpha1.ControlPlane) []string {
	var addresses []string
	for ordinal := range MostMembers {
		addresses = append(addresses, clientOf(cp, contract.EtcdPodName(cp.Name, ordinal)))
	}
	return addresses
}

func clientOf(cp *lodiav1alpha1.ControlPlane, pod string) string {
	return "https://" + net.JoinHostPort(contract.EtcdMemberHost(cp.Namespace, cp.Name, pod), strconv.Itoa(etcdpage.PortClients))
}
