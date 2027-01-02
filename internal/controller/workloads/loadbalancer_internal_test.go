// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/objectwrite"
)

func balancerPlane(host lodiav1alpha1.EndpointHost, published string, serviceCIDR lodiav1alpha1.CIDR) *lodiav1alpha1.ControlPlane {
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev"}, Spec: lodiav1alpha1.ControlPlaneSpec{
		Endpoint:   lodiav1alpha1.Endpoint{LoadBalancer: &lodiav1alpha1.LoadBalancerEndpoint{Host: host}},
		Networking: lodiav1alpha1.Networking{ServiceCIDRs: []lodiav1alpha1.CIDR{serviceCIDR}, PodCIDRs: []lodiav1alpha1.CIDR{"10.244.0.0/16"}},
	}}
	if published != "" {
		cp.Status.Endpoint = *atHosts(cp, published, published)
	}
	return cp
}

func withKonnectivityHost(cp *lodiav1alpha1.ControlPlane, host lodiav1alpha1.EndpointHost) *lodiav1alpha1.ControlPlane {
	cp.Spec.Endpoint.LoadBalancer.Konnectivity = &lodiav1alpha1.KonnectivityLoadBalancer{Host: host}
	return cp
}

func balancedOf(cp *lodiav1alpha1.ControlPlane, api, konnectivity *corev1.Service) []part {
	balanced := parts(cp)
	balanced[0].svc, balanced[1].svc = api, konnectivity
	return balanced
}

func ingresses(entries ...string) *corev1.Service {
	return ingressesOf("dev-kube-apiserver", entries...)
}

func konnectivityIngresses(entries ...string) *corev1.Service {
	return ingressesOf("dev-konnectivity", entries...)
}

func ingressesOf(name string, entries ...string) *corev1.Service {
	svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: name}}
	for _, e := range entries {
		var in corev1.LoadBalancerIngress
		for part := range strings.SplitSeq(e, "+") {
			switch {
			case part == "":
			case strings.ContainsAny(part, ":") || strings.Trim(part, "0123456789.") == "":
				in.IP = part
			default:
				in.Hostname = part
			}
		}
		svc.Status.LoadBalancer.Ingress = append(svc.Status.LoadBalancer.Ingress, in)
	}
	return svc
}

func TestADiscoveredHostIsKeptWhileTheLoadBalancerReportsIt(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name, published string
		ingress         []string
		want            string
	}{
		{"none published, none reported", "", nil, ""},
		{"none published, an empty entry", "", []string{""}, ""},
		{"an IP", "", []string{"203.0.113.10"}, "203.0.113.10"},
		{"a host name before its IP", "", []string{"lb.example.com+203.0.113.10"}, "lb.example.com"},
		{"the first entry that reports one", "", []string{"", "203.0.113.11", "lb.example.com"}, "203.0.113.11"},
		{"an added entry before it", "203.0.113.10", []string{"203.0.113.11", "203.0.113.10"}, "203.0.113.10"},
		{"reordered", "203.0.113.10", []string{"203.0.113.10", "203.0.113.11"}, "203.0.113.10"},
		{"behind a host name", "203.0.113.10", []string{"lb.example.com", "203.0.113.10"}, "203.0.113.10"},
		{"its IP replaced beside the name", "lb.example.com", []string{"lb.example.com+198.51.100.7"}, "lb.example.com"},
		{"a host name behind an IP", "lb.example.com", []string{"198.51.100.7", "lb.example.com"}, "lb.example.com"},
		{"an IP spelled another way", "2001:db8::10", []string{"2001:DB8:0::10"}, "2001:db8::10"},
		{"an ingress that empties", "203.0.113.10", nil, "203.0.113.10"},
		{"entries that report nothing", "203.0.113.10", []string{""}, "203.0.113.10"},
		{"replaced by another address", "203.0.113.10", []string{"198.51.100.7"}, "198.51.100.7"},
		{"a name replaced by an IP", "lb.example.com", []string{"198.51.100.7"}, "198.51.100.7"},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := discovered("", c.published, ingresses(c.ingress...).Status.LoadBalancer.Ingress); got != c.want {
				t.Errorf("the host is %q, want %q", got, c.want)
			}
		})
	}
	t.Run("the API server's discovered address kept while an entry still reports it", func(t *testing.T) {
		cp := withKonnectivityHost(balancerPlane("", "", "10.96.0.0/16"), "198.51.100.200")
		cp.Status.Endpoint = *atHosts(cp, "203.0.113.10", "198.51.100.200")
		endpoint, _, awaited := loadBalancer(cp, balancedOf(cp, ingresses("203.0.113.11", "203.0.113.10"), konnectivityIngresses()))
		if want := atHosts(cp, "203.0.113.10", "198.51.100.200"); endpoint == nil || *endpoint != *want || awaited != nil {
			t.Errorf("the endpoint is %+v and the Deployments wait for %+v, want %+v", endpoint, awaited, *want)
		}
	})
	t.Run("konnectivity's discovered address kept while an entry still reports it", func(t *testing.T) {
		cp := balancerPlane("198.51.100.100", "", "10.96.0.0/16")
		cp.Status.Endpoint = *atHosts(cp, "198.51.100.100", "203.0.113.10")
		endpoint, _, awaited := loadBalancer(cp, balancedOf(cp, ingresses("198.51.100.100"), konnectivityIngresses("203.0.113.11", "203.0.113.10")))
		if want := atHosts(cp, "198.51.100.100", "203.0.113.10"); endpoint == nil || *endpoint != *want || awaited != nil {
			t.Errorf("the endpoint is %+v and the Deployments wait for %+v, want %+v", endpoint, awaited, *want)
		}
	})
	cp := balancerPlane("", "", "10.96.0.0/16")
	if endpoint, _, awaited := loadBalancer(cp, balancedOf(cp, ingresses(), konnectivityIngresses())); endpoint != nil || awaited == nil || awaited.Message != "waiting for addresses of the load balancers of Services dev-kube-apiserver, dev-konnectivity, which LoadBalancerReady says" {
		t.Errorf("neither load balancer with an address gives the endpoint %+v and the Deployments wait for %+v", endpoint, awaited)
	}
	if endpoint, _, _ := loadBalancer(cp, balancedOf(cp, ingresses("203.0.113.10"), konnectivityIngresses("203.0.113.11"))); endpoint == nil || endpoint.Konnectivity != (lodiav1alpha1.HostPort{Host: "203.0.113.11", Port: 8132}) {
		t.Errorf("konnectivity's own load balancer at another address gives the endpoint %+v", endpoint)
	}
}

func TestTheEndpointAtAHostIsTheSpecsWhateverTheLoadBalancerReports(t *testing.T) {
	t.Parallel()
	for host, inCluster := range map[lodiav1alpha1.EndpointHost]lodiav1alpha1.HostPort{
		"203.0.113.10":        {Host: "203.0.113.10", Port: 443},
		"api.dev.example.com": {Host: "240.0.0.1", Port: 6443},
	} {
		for _, konnectivity := range []lodiav1alpha1.EndpointHost{host, "203.0.113.11", "konnectivity.dev.example.com"} {
			for _, ingress := range [][]string{nil, {"198.51.100.7"}, {"lb.example.com"}} {
				cp := withKonnectivityHost(balancerPlane(host, "198.51.100.7", "10.96.0.0/16"), konnectivity)
				endpoint, _, awaited := loadBalancer(cp, balancedOf(cp, ingresses(ingress...), konnectivityIngresses(ingress...)))
				want := lodiav1alpha1.EndpointStatus{
					APIServer:    lodiav1alpha1.HostPort{Host: string(host), Port: 443},
					Konnectivity: lodiav1alpha1.HostPort{Host: string(konnectivity), Port: 8132},
					InCluster:    inCluster,
				}
				if endpoint == nil || *endpoint != want || awaited != nil {
					t.Errorf("host %s, konnectivity.host %s, ingress %v: the endpoint is %+v and the Deployments wait for %+v, want %+v", host, konnectivity, ingress, endpoint, awaited, want)
				}
			}
		}
		cp := balancerPlane(host, "", "10.96.0.0/16")
		if endpoint, _, awaited := loadBalancer(cp, balancedOf(cp, ingresses("198.51.100.7"), konnectivityIngresses())); endpoint != nil || awaited == nil || awaited.Message != "waiting for an address of the load balancer of Service dev-konnectivity, which LoadBalancerReady says" {
			t.Errorf("host %s without konnectivity.host, and konnectivity's load balancer without an address: the endpoint is %+v and the Deployments wait for %+v", host, endpoint, awaited)
		}
	}
	cp := withKonnectivityHost(balancerPlane("api.dev.example.com", "", "fd00:10:96::/108"), "2001:db8::11")
	cp.Spec.APIServer = &lodiav1alpha1.APIServer{AdvertiseAddress: "fd12:3456:789a::1"}
	if endpoint, _, _ := loadBalancer(cp, balancedOf(cp, ingresses(), konnectivityIngresses())); endpoint == nil || endpoint.InCluster != (lodiav1alpha1.HostPort{Host: "fd12:3456:789a::1", Port: 6443}) {
		t.Errorf("a name with an advertise address gives the endpoint %+v", endpoint)
	}
}

func TestLoadBalancerReadyFromWhatTheLoadBalancerReports(t *testing.T) {
	t.Parallel()
	const of, ofKonnectivity = "the load balancer of Service dev-kube-apiserver", "the load balancer of Service dev-konnectivity"
	const repair = "the annotation of endpoint.loadBalancer.annotations that asks the load balancer for it is missing or was ignored"
	const repairKonnectivity = "the annotation of endpoint.loadBalancer.konnectivity.annotations that asks the load balancer for it is missing or was ignored"
	many := make([]string, 12)
	for i := range many {
		many[i] = fmt.Sprintf("198.51.100.%d", i+1)
	}
	for _, c := range []struct {
		name, service      string
		host, konnectivity lodiav1alpha1.EndpointHost
		ingress            []string
		want               string
	}{
		{"no host, no ingress", "dev-kube-apiserver", "", "", nil, "False WaitingForLoadBalancer " + of + " reports no address yet"},
		{"no host, an entry with nothing", "dev-kube-apiserver", "", "", []string{""}, "False WaitingForLoadBalancer " + of + " reports no address yet"},
		{"no host, an IP", "dev-kube-apiserver", "", "", []string{"198.51.100.7"}, "True Ready " + of + " reports 198.51.100.7"},
		{"no host, a host name and its IP", "dev-kube-apiserver", "", "", []string{"lb.example.com+198.51.100.7"}, "True Ready " + of + " reports lb.example.com, 198.51.100.7"},
		{"a name, no ingress", "dev-kube-apiserver", "api.dev.example.com", "", nil, "False WaitingForLoadBalancer " + of + " reports no address yet"},
		{"a name, an IP of no relation", "dev-kube-apiserver", "api.dev.example.com", "", []string{"198.51.100.7"}, "True Ready " + of + " reports 198.51.100.7"},
		{"an IP, no ingress", "dev-kube-apiserver", "203.0.113.10", "", nil, "False WaitingForLoadBalancer " + of + " reports no address yet"},
		{"an IP, the IP", "dev-kube-apiserver", "203.0.113.10", "", []string{"203.0.113.10"}, "True Ready " + of + " reports endpoint.loadBalancer.host 203.0.113.10"},
		{"an IP, among others", "dev-kube-apiserver", "203.0.113.10", "", []string{"198.51.100.7", "lb.example.com+203.0.113.10"}, "True Ready " + of + " reports endpoint.loadBalancer.host 203.0.113.10"},
		{"an IPv6 address spelled another way", "dev-kube-apiserver", "2001:db8::10", "", []string{"2001:DB8:0::10"}, "True Ready " + of + " reports endpoint.loadBalancer.host 2001:db8::10"},
		{"an IP, host names alone", "dev-kube-apiserver", "203.0.113.10", "", []string{"a.elb.example.com", "b.elb.example.com"},
			"True Unverified " + of + " reports the host names a.elb.example.com, b.elb.example.com and no IP address, so endpoint.loadBalancer.host 203.0.113.10 cannot be compared with them"},
		{"an IP, another", "dev-kube-apiserver", "203.0.113.10", "", []string{"198.51.100.7"},
			"False AddressMismatch " + of + " reports 198.51.100.7, not endpoint.loadBalancer.host 203.0.113.10: " + repair},
		{"an IP, others beside host names", "dev-kube-apiserver", "203.0.113.10", "", []string{"lb.example.com", "198.51.100.7+b.example.com", "198.51.100.8"},
			"False AddressMismatch " + of + " reports 198.51.100.7, 198.51.100.8, not endpoint.loadBalancer.host 203.0.113.10: " + repair},
		{"an IP, more others than a message names", "dev-kube-apiserver", "203.0.113.10", "", many,
			"False AddressMismatch " + of + " reports " + strings.Join(many[:10], ", ") + " and 2 more, not endpoint.loadBalancer.host 203.0.113.10: " + repair},
		{"konnectivity.host none, no ingress", "dev-konnectivity", "203.0.113.10", "", nil, "False WaitingForLoadBalancer " + ofKonnectivity + " reports no address yet"},
		{"konnectivity.host none, beside an IP host, another address", "dev-konnectivity", "203.0.113.10", "", []string{"198.51.100.7"}, "True Ready " + ofKonnectivity + " reports 198.51.100.7"},
		{"konnectivity.host a name, beside an IP host, an IP of no relation", "dev-konnectivity", "203.0.113.10", "konnectivity.dev.example.com", []string{"198.51.100.7"}, "True Ready " + ofKonnectivity + " reports 198.51.100.7"},
		{"konnectivity.host an IP, the IP", "dev-konnectivity", "203.0.113.10", "203.0.113.11", []string{"203.0.113.11"}, "True Ready " + ofKonnectivity + " reports endpoint.loadBalancer.konnectivity.host 203.0.113.11"},
		{"konnectivity.host an IP, the API server's host", "dev-konnectivity", "203.0.113.10", "203.0.113.11", []string{"203.0.113.10"},
			"False AddressMismatch " + ofKonnectivity + " reports 203.0.113.10, not endpoint.loadBalancer.konnectivity.host 203.0.113.11: " + repairKonnectivity},
		{"konnectivity.host an IP beside a name host, another", "dev-konnectivity", "api.dev.example.com", "203.0.113.11", []string{"198.51.100.7"},
			"False AddressMismatch " + ofKonnectivity + " reports 198.51.100.7, not endpoint.loadBalancer.konnectivity.host 203.0.113.11: " + repairKonnectivity},
		{"konnectivity.host an IP beside a name host, host names alone", "dev-konnectivity", "api.dev.example.com", "203.0.113.11", []string{"a.elb.example.com"},
			"True Unverified " + ofKonnectivity + " reports the host names a.elb.example.com and no IP address, so endpoint.loadBalancer.konnectivity.host 203.0.113.11 cannot be compared with them"},
	} {
		t.Run(c.name, func(t *testing.T) {
			balanced := parts(withKonnectivityHost(balancerPlane(c.host, "", "10.96.0.0/16"), c.konnectivity))
			p := balanced[slices.IndexFunc(balanced, func(p part) bool { return p.svc.Name == c.service })]
			ready := balancerReady(ingressesOf(c.service, c.ingress...), p.named, p.field)
			if ready.Type != lodiav1alpha1.ConditionLoadBalancerReady {
				t.Errorf("the condition is of type %s", ready.Type)
			}
			if got := fmt.Sprintf("%s %s %s", ready.Status, ready.Reason, ready.Message); got != c.want {
				t.Errorf("LoadBalancerReady is %q, want %q", got, c.want)
			}
		})
	}
}

func TestLoadBalancerReadyIsTheFirstOfBothServicesByRank(t *testing.T) {
	t.Parallel()
	const api, konnectivity = "the load balancer of Service dev-kube-apiserver", "the load balancer of Service dev-konnectivity"
	for _, c := range []struct {
		name                            string
		host, konnectivityHost          lodiav1alpha1.EndpointHost
		apiIngress, konnectivityIngress []string
		want                            string
	}{
		{"both Ready", "203.0.113.10", "203.0.113.11", []string{"203.0.113.10"}, []string{"203.0.113.11"},
			"True Ready " + api + " reports endpoint.loadBalancer.host 203.0.113.10; " + konnectivity + " reports endpoint.loadBalancer.konnectivity.host 203.0.113.11"},
		{"the API server's Ready beside konnectivity's Unverified", "203.0.113.10", "203.0.113.11", []string{"203.0.113.10"}, []string{"k.elb.example.com"},
			"True Unverified " + konnectivity + " reports the host names k.elb.example.com and no IP address, so endpoint.loadBalancer.konnectivity.host 203.0.113.11 cannot be compared with them; " + api + " reports endpoint.loadBalancer.host 203.0.113.10"},
		{"the API server's AddressMismatch beside konnectivity's WaitingForLoadBalancer", "203.0.113.10", "203.0.113.11", []string{"198.51.100.7"}, nil,
			"False WaitingForLoadBalancer " + konnectivity + " reports no address yet; " + api + " reports 198.51.100.7, not endpoint.loadBalancer.host 203.0.113.10: the annotation of endpoint.loadBalancer.annotations that asks the load balancer for it is missing or was ignored"},
		{"the API server's Ready beside konnectivity's AddressMismatch", "203.0.113.10", "203.0.113.11", []string{"203.0.113.10"}, []string{"198.51.100.7"},
			"False AddressMismatch " + konnectivity + " reports 198.51.100.7, not endpoint.loadBalancer.konnectivity.host 203.0.113.11: the annotation of endpoint.loadBalancer.konnectivity.annotations that asks the load balancer for it is missing or was ignored"},
		{"the API server's Unverified beside konnectivity's AddressMismatch", "203.0.113.10", "203.0.113.11", []string{"a.elb.example.com"}, []string{"198.51.100.7"},
			"False AddressMismatch " + konnectivity + " reports 198.51.100.7, not endpoint.loadBalancer.konnectivity.host 203.0.113.11: the annotation of endpoint.loadBalancer.konnectivity.annotations that asks the load balancer for it is missing or was ignored"},
		{"both WaitingForLoadBalancer", "", "", nil, nil,
			"False WaitingForLoadBalancer " + api + " reports no address yet; " + konnectivity + " reports no address yet"},
		{"the API server's WaitingForLoadBalancer beside konnectivity's Ready", "", "", nil, []string{"198.51.100.7"},
			"False WaitingForLoadBalancer " + api + " reports no address yet"},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp := withKonnectivityHost(balancerPlane(c.host, "", "10.96.0.0/16"), c.konnectivityHost)
			_, ready, _ := loadBalancer(cp, balancedOf(cp, ingresses(c.apiIngress...), konnectivityIngresses(c.konnectivityIngress...)))
			if ready.Type != lodiav1alpha1.ConditionLoadBalancerReady {
				t.Errorf("the condition is of type %s", ready.Type)
			}
			if got := fmt.Sprintf("%s %s %s", ready.Status, ready.Reason, ready.Message); got != c.want {
				t.Errorf("LoadBalancerReady is\n%q, want\n%q", got, c.want)
			}
		})
	}
}

func TestANodePortHostIsOfTheFamilyOfTheFirstServiceRange(t *testing.T) {
	t.Parallel()
	node := func(name string, ready bool, addresses ...corev1.NodeAddress) *corev1.Node {
		n := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}, Status: corev1.NodeStatus{Addresses: addresses}}
		if ready {
			n.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
		}
		return n
	}
	internal := func(address string) corev1.NodeAddress {
		return corev1.NodeAddress{Type: corev1.NodeInternalIP, Address: address}
	}
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	nodes := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		node("a", true, internal("2001:db8::a"), internal("192.0.2.10"), corev1.NodeAddress{Type: corev1.NodeExternalIP, Address: "198.51.100.10"}),
		node("b", false, internal("192.0.2.11"), internal("2001:db8::b")),
		node("c", true, internal("2001:db8::c")),
	).Build()
	p := &Parts{Reader: nodes}
	for _, c := range []struct {
		name, published string
		ipv6            bool
		want            string
	}{
		{"IPv4, none published", "", false, "192.0.2.10"},
		{"IPv6, none published", "", true, "2001:db8::a"},
		{"IPv4, a NotReady node's kept", "192.0.2.11", false, "192.0.2.11"},
		{"IPv6, a NotReady node's kept", "2001:db8::b", true, "2001:db8::b"},
		{"IPv6, an IPv4 address published", "192.0.2.11", true, "2001:db8::a"},
		{"IPv4, an address no node reports", "192.0.2.99", false, "192.0.2.10"},
		{"IPv4, an external address", "198.51.100.10", false, "192.0.2.10"},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := p.nodeAddress(context.Background(), c.published, c.ipv6)
			if err != nil {
				t.Fatal(err)
			}
			if got != c.want {
				t.Errorf("the node address is %q, want %q", got, c.want)
			}
		})
	}
	only6 := &Parts{Reader: fake.NewClientBuilder().WithScheme(scheme).WithObjects(node("c", true, internal("2001:db8::c"))).Build()}
	if got, err := only6.nodeAddress(context.Background(), "", false); err != nil || got != "" {
		t.Errorf("an IPv4 tenant beside IPv6 nodes alone gets %q, %v", got, err)
	}
}

func TestAServiceOfNobodysWhoseAdoptionIsRefusedIsNotThere(t *testing.T) {
	t.Parallel()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	cp := balancerPlane("", "", "10.96.0.0/16")
	cp.Namespace, cp.UID = "team-a", "dev-uid"
	api, konnectivity := ingresses("203.0.113.10"), konnectivityIngresses("203.0.113.11")
	api.Namespace, konnectivity.Namespace = cp.Namespace, cp.Namespace
	c := interceptor.NewClient(fake.NewClientBuilder().WithScheme(scheme).WithObjects(api, konnectivity).Build(), interceptor.Funcs{
		Apply: func(context.Context, client.WithWatch, runtime.ApplyConfiguration, ...client.ApplyOption) error {
			return apierrors.NewForbidden(corev1.Resource("services"), "", errors.New("denied by a policy"))
		},
	})
	writes := (objectwrite.Writer{Client: c, Memory: &objectwrite.Memory{}}).Pass(cp, false)
	next := cp.DeepCopy()
	(&Parts{Client: c}).Expose(t.Context(), cp, writes, &Memory{}).Lay(next, writes)
	if next.Status.Endpoint != (lodiav1alpha1.EndpointStatus{}) {
		t.Errorf("status.endpoint is %+v by the address of a Service that is not this ControlPlane's", next.Status.Endpoint)
	}
	const refused = "the API server refuses Service dev-konnectivity, Service dev-kube-apiserver: services is forbidden: denied by a policy"
	if ready := meta.FindStatusCondition(next.Status.Conditions, lodiav1alpha1.ConditionLoadBalancerReady); ready == nil || ready.Status != metav1.ConditionFalse || ready.Reason != lodiav1alpha1.ReasonRefused || ready.Message != refused {
		t.Errorf("LoadBalancerReady is %+v, want False Refused %q", ready, refused)
	}
}
