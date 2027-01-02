// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads_test

import (
	"context"
	"fmt"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/testenv"
)

const (
	of     = "the load balancer of Service dev-kube-apiserver"
	other  = "198.51.100.7"
	repair = "the annotation of endpoint.loadBalancer.annotations that asks the load balancer for it is missing or was ignored"
)

const bothReport = of + " reports " + lbAddress + "; " + ofKonnectivity + " reports " + lbAddress

const atHostReady = of + " reports endpoint.loadBalancer.host " + lbAddress + "; " + ofKonnectivity + " reports " + lbAddress

func atLBAddress(spec *lodiav1alpha1.ControlPlaneSpec) {
	spec.Endpoint.LoadBalancer.Host = lbAddress
	spec.Endpoint.LoadBalancer.Annotations = map[string]string{"example.com/ip": other}
}

func TestAnAddressMismatchBuildsTheTenantMovesNothingAndIsRepairedInPlace(t *testing.T) {
	t.Parallel()
	cp := controlPlane(t, loadBalancer(), atLBAddress, konnectivityAt(lbAddress))
	want := lodiav1alpha1.EndpointStatus{
		APIServer:    lodiav1alpha1.HostPort{Host: lbAddress, Port: 443},
		Konnectivity: lodiav1alpha1.HostPort{Host: lbAddress, Port: 8132},
		InCluster:    lodiav1alpha1.HostPort{Host: lbAddress, Port: 443},
	}
	konnectivityReady := "; " + ofKonnectivity + " reports endpoint.loadBalancer.konnectivity.host " + lbAddress
	setServiceIngresses(t, cp, "dev-konnectivity", corev1.LoadBalancerIngress{IP: lbAddress})
	setServiceIngresses(t, cp, "dev-kube-apiserver", corev1.LoadBalancerIngress{IP: other})
	testenv.Eventually(t, func() error {
		return expectBalancer(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonAddressMismatch, of+" reports "+other+", not endpoint.loadBalancer.host "+lbAddress+": "+repair)
	})
	inputsReady(t, cp)
	for _, component := range []string{"kube-apiserver", "kube-controller-manager", "kube-scheduler"} {
		markAvailable(t, eventuallyDeployment(t, cp, component))
	}
	testenv.Eventually(t, func() error { return expectCondition(cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady) })
	if e := get(t, cp).Status.Endpoint; e == (lodiav1alpha1.EndpointStatus{}) || e != want {
		t.Errorf("status.endpoint is %+v while the load balancer is elsewhere, want %+v", e, want)
	}
	expectFlags(t, deployment(t, cp, "kube-apiserver").Spec.Template.Spec.Containers[0].Command,
		"--advertise-address="+lbAddress, "--service-account-issuer="+defaultIssuer)

	update(t, cp, func(spec *lodiav1alpha1.ControlPlaneSpec) {
		spec.Endpoint.LoadBalancer.Annotations = map[string]string{"example.com/ip": lbAddress}
		spec.Endpoint.LoadBalancer.LoadBalancerSourceRanges = []lodiav1alpha1.CIDR{"198.51.100.0/24"}
	})
	testenv.Eventually(t, func() error {
		if svc := getService(t, cp); svc.Annotations["example.com/ip"] != lbAddress || !slices.Equal(svc.Spec.LoadBalancerSourceRanges, []string{"198.51.100.0/24"}) {
			return fmt.Errorf("the Service has the annotations %v and the source ranges %v", svc.Annotations, svc.Spec.LoadBalancerSourceRanges)
		}
		return expectBalancer(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonAddressMismatch, of+" reports "+other+", not endpoint.loadBalancer.host "+lbAddress+": "+repair)
	})
	setServiceIngresses(t, cp, "dev-kube-apiserver", corev1.LoadBalancerIngress{IP: lbAddress})
	testenv.Eventually(t, func() error {
		return expectBalancer(cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, of+" reports endpoint.loadBalancer.host "+lbAddress+konnectivityReady)
	})
	setServiceIngresses(t, cp, "dev-kube-apiserver", corev1.LoadBalancerIngress{Hostname: "a.elb.example.com"})
	testenv.Eventually(t, func() error {
		return expectBalancer(cp, metav1.ConditionTrue, lodiav1alpha1.ReasonUnverified,
			of+" reports the host names a.elb.example.com and no IP address, so endpoint.loadBalancer.host "+lbAddress+" cannot be compared with them"+konnectivityReady)
	})
	setServiceIngresses(t, cp, "dev-kube-apiserver", corev1.LoadBalancerIngress{IP: other})
	testenv.Eventually(t, func() error {
		list := &eventsv1.EventList{}
		if err := k8s.List(t.Context(), list, client.InNamespace(cp.Namespace)); err != nil {
			return err
		}
		if !slices.ContainsFunc(list.Items, func(e eventsv1.Event) bool {
			return e.ReportingController == "lodia.io/controlplane" && e.Reason == lodiav1alpha1.ReasonAddressMismatch && e.Type == corev1.EventTypeWarning && e.Action == lodiav1alpha1.ConditionLoadBalancerReady
		}) {
			return fmt.Errorf("no Warning event of lodia.io/controlplane says AddressMismatch: %d events", len(list.Items))
		}
		return nil
	})
	if e := get(t, cp).Status.Endpoint; e == (lodiav1alpha1.EndpointStatus{}) || e != want {
		t.Errorf("status.endpoint is %+v after the load balancer moved, want %+v", e, want)
	}
	if err := expectCondition(cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady); err != nil {
		t.Error(err)
	}
}

func TestALivingTenantTakesTheTrafficPolicyLocalAndLetsGoOfItsHealthCheckPortAfterwards(t *testing.T) {
	t.Parallel()
	cp := running(t)
	for _, step := range []struct {
		set, want corev1.ServiceExternalTrafficPolicy
		checked   bool
	}{
		{corev1.ServiceExternalTrafficPolicyLocal, corev1.ServiceExternalTrafficPolicyLocal, true},
		{"", corev1.ServiceExternalTrafficPolicyCluster, false},
	} {
		update(t, cp, func(spec *lodiav1alpha1.ControlPlaneSpec) {
			spec.Endpoint.LoadBalancer.ExternalTrafficPolicy = step.set
		})
		testenv.Eventually(t, func() error {
			if svc := getService(t, cp); svc.Spec.ExternalTrafficPolicy != step.want || (svc.Spec.HealthCheckNodePort != 0) != step.checked {
				return fmt.Errorf("under externalTrafficPolicy %q the Service has %s and the healthCheckNodePort %d", step.set, svc.Spec.ExternalTrafficPolicy, svc.Spec.HealthCheckNodePort)
			}
			return nil
		})
	}
}

func TestADiscoveredAddressStaysThroughWhatTheLoadBalancerReportsUntilAnotherReplacesIt(t *testing.T) {
	t.Parallel()
	cp := running(t)
	discovered := func(host string) lodiav1alpha1.EndpointStatus {
		return lodiav1alpha1.EndpointStatus{
			APIServer:    lodiav1alpha1.HostPort{Host: host, Port: 443},
			Konnectivity: lodiav1alpha1.HostPort{Host: host, Port: 8132},
			InCluster:    lodiav1alpha1.HostPort{Host: "240.0.0.1", Port: 6443},
		}
	}
	for _, step := range []struct {
		name    string
		ingress []corev1.LoadBalancerIngress
		want    string
		ready   metav1.ConditionStatus
	}{
		{"an entry added before it", []corev1.LoadBalancerIngress{{IP: other}, {IP: lbAddress}}, lbAddress, metav1.ConditionTrue},
		{"the entries reordered", []corev1.LoadBalancerIngress{{IP: lbAddress}, {IP: other}}, lbAddress, metav1.ConditionTrue},
		{"behind a host name", []corev1.LoadBalancerIngress{{Hostname: "lb.example.com"}, {IP: lbAddress}}, lbAddress, metav1.ConditionTrue},
		{"an ingress that empties", nil, lbAddress, metav1.ConditionFalse},
		{"an ingress that comes back", []corev1.LoadBalancerIngress{{IP: lbAddress}}, lbAddress, metav1.ConditionTrue},
		{"another address", []corev1.LoadBalancerIngress{{Hostname: "lb.example.com", IP: other}}, "lb.example.com", metav1.ConditionTrue},
		{"its IP replaced beside the name", []corev1.LoadBalancerIngress{{Hostname: "lb.example.com", IP: "198.51.100.8"}}, "lb.example.com", metav1.ConditionTrue},
	} {
		setIngresses(t, cp, step.ingress...)
		testenv.Eventually(t, func() error {
			fresh := get(t, cp)
			if c := meta.FindStatusCondition(fresh.Status.Conditions, lodiav1alpha1.ConditionLoadBalancerReady); c == nil || c.Status != step.ready {
				return fmt.Errorf("%s: LoadBalancerReady is %+v, want %s", step.name, c, step.ready)
			}
			if e := fresh.Status.Endpoint; e == (lodiav1alpha1.EndpointStatus{}) || e != discovered(step.want) {
				return fmt.Errorf("%s: status.endpoint is %+v, want %+v", step.name, e, discovered(step.want))
			}
			return nil
		})
	}
}

func TestAHeldPassTriesARefusedServiceItLeavesAsStored(t *testing.T) {
	t.Parallel()
	cp := running(t, atLBAddress)
	testenv.Eventually(t, func() error {
		return expectBalancer(cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, atHostReady)
	})
	taken := meta.FindStatusCondition(get(t, cp).Status.Conditions, lodiav1alpha1.ConditionLoadBalancerReady).ObservedGeneration
	pause(t, cp)
	update(t, cp, func(spec *lodiav1alpha1.ControlPlaneSpec) {
		spec.Endpoint.LoadBalancer.LoadBalancerSourceRanges = []lodiav1alpha1.CIDR{"198.51.100.0/24"}
	})
	refusing := refusingApplies(t, unpaused(), "Service", corev1.Resource("services"), "dev-kube-apiserver")
	if err := heldPass(t, operatorAt(refusing, revision), cp); !apistatus.Refused(err) {
		t.Fatalf("the refused pass returned %v", err)
	}
	refused := meta.FindStatusCondition(get(t, cp).Status.Conditions, lodiav1alpha1.ConditionLoadBalancerReady)
	if refused.Status != metav1.ConditionTrue || refused.Reason != lodiav1alpha1.ReasonRefused || refused.ObservedGeneration != taken ||
		refused.Message != atHostReady+"; "+refusedAs("Service", "dev-kube-apiserver", "services") {
		t.Fatalf("after the refused pass LoadBalancerReady is %+v, want True Refused over the stored Service's load balancer at generation %d", refused, taken)
	}
	if err := heldPass(t, operatorAt(refusing, next), cp); !apistatus.Refused(err) {
		t.Fatalf("a held pass whose dry run is refused returned %v", err)
	}
	if svc := getService(t, cp); len(svc.Spec.LoadBalancerSourceRanges) != 0 {
		t.Fatalf("a held pass applied %v", svc.Spec.LoadBalancerSourceRanges)
	}
	held := meta.FindStatusCondition(get(t, cp).Status.Conditions, lodiav1alpha1.ConditionLoadBalancerReady)
	if want := atHostReady + "; " + triedAs("Service", "dev-kube-apiserver", "services"); held.Status != metav1.ConditionTrue || held.Reason != lodiav1alpha1.ReasonRefused || held.Message != want || held.ObservedGeneration != taken {
		t.Errorf("a held pass that left the Service as stored wrote LoadBalancerReady %+v, want True Refused %q at generation %d", held, want, taken)
	}
	passOf(t, operatorAt(unpaused(), next), cp)
	if ended := meta.FindStatusCondition(get(t, cp).Status.Conditions, lodiav1alpha1.ConditionLoadBalancerReady); ended.Reason != lodiav1alpha1.ReasonReady || ended.ObservedGeneration != taken {
		t.Errorf("a held pass whose dry run is accepted wrote LoadBalancerReady %+v, want Ready at generation %d", ended, taken)
	}
}

func TestAHeldPassAfterTheServiceIsReleasedReportsItsLoadBalancer(t *testing.T) {
	t.Parallel()
	cp := running(t, atLBAddress)
	testenv.Eventually(t, func() error {
		return expectBalancer(cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, atHostReady)
	})
	pause(t, cp)
	setOwners := func(refs []metav1.OwnerReference) {
		testenv.Eventually(t, func() error {
			svc := getService(t, cp)
			svc.OwnerReferences = refs
			return k8s.Update(t.Context(), svc)
		})
	}
	setOwners([]metav1.OwnerReference{{APIVersion: "v1", Kind: "ConfigMap", Name: "someone", UID: types.UID("0f1e2d3c-4b5a-4968-8776-5a4b3c2d1e0f"), Controller: new(true)}})
	passOf(t, operatorAt(unpaused(), revision), cp)
	elsewhere := meta.FindStatusCondition(get(t, cp).Status.Conditions, lodiav1alpha1.ConditionLoadBalancerReady)
	if elsewhere == nil || elsewhere.Reason != lodiav1alpha1.ReasonObjectsControlledElsewhere {
		t.Fatalf("LoadBalancerReady is %+v, want ObjectsControlledElsewhere", elsewhere)
	}
	setOwners(nil)
	update(t, cp, func(spec *lodiav1alpha1.ControlPlaneSpec) {
		spec.Endpoint.LoadBalancer.LoadBalancerSourceRanges = []lodiav1alpha1.CIDR{"198.51.100.0/24"}
	})
	passOf(t, operatorAt(unpaused(), next), cp)
	if svc := getService(t, cp); len(svc.OwnerReferences) != 0 {
		t.Fatalf("the held pass wrote the Service: owners %v", svc.OwnerReferences)
	}
	held := meta.FindStatusCondition(get(t, cp).Status.Conditions, lodiav1alpha1.ConditionLoadBalancerReady)
	if held.Status != metav1.ConditionTrue || held.Reason != lodiav1alpha1.ReasonReady || held.ObservedGeneration != elsewhere.ObservedGeneration {
		t.Errorf("a held pass after the Service was released wrote LoadBalancerReady %+v, want the stored Service's Ready at generation %d", held, elsewhere.ObservedGeneration)
	}
}

func TestAHeldPassLeavesLoadBalancerReadyAtTheGenerationItDescribes(t *testing.T) {
	t.Parallel()
	cp := running(t, atLBAddress)
	testenv.Eventually(t, func() error {
		return expectBalancer(cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, atHostReady)
	})
	described := meta.FindStatusCondition(get(t, cp).Status.Conditions, lodiav1alpha1.ConditionLoadBalancerReady).ObservedGeneration
	pause(t, cp)
	update(t, cp, func(spec *lodiav1alpha1.ControlPlaneSpec) {
		spec.Endpoint.LoadBalancer.LoadBalancerSourceRanges = []lodiav1alpha1.CIDR{"198.51.100.0/24"}
	})
	passOf(t, operatorAt(unpaused(), next), cp)
	if svc := getService(t, cp); len(svc.Spec.LoadBalancerSourceRanges) != 0 {
		t.Fatalf("a held pass applied the source ranges %v", svc.Spec.LoadBalancerSourceRanges)
	}
	fresh := get(t, cp)
	if b := meta.FindStatusCondition(fresh.Status.Conditions, lodiav1alpha1.ConditionLoadBalancerReady); b == nil || b.Reason != lodiav1alpha1.ReasonReady || b.ObservedGeneration != described {
		t.Errorf("a held pass at generation %d that left the Service as stored wrote LoadBalancerReady %+v, want Ready at generation %d", fresh.Generation, b, described)
	}

	if err := k8s.Delete(t.Context(), getService(t, cp)); err != nil {
		t.Fatal(err)
	}
	passOf(t, operatorAt(unpaused(), next), cp)
	if svc := getService(t, cp); !slices.Equal(svc.Spec.LoadBalancerSourceRanges, []string{"198.51.100.0/24"}) {
		t.Fatalf("a held pass wrote the missing Service with the source ranges %v", svc.Spec.LoadBalancerSourceRanges)
	}
	if err := expectConditionAt(cp, lodiav1alpha1.ConditionLoadBalancerReady, described, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForLoadBalancer, of+" reports no address yet"); err != nil {
		t.Errorf("a held pass that wrote the missing Service: %v", err)
	}
}

func TestANodePortEndpointIsOfTheFamilyOfTheFirstServiceRange(t *testing.T) {
	t.Parallel()
	cp := controlPlane(t, lodiav1alpha1.Endpoint{NodePort: &lodiav1alpha1.NodePortEndpoint{}}, func(spec *lodiav1alpha1.ControlPlaneSpec) {
		spec.Networking = lodiav1alpha1.Networking{ServiceCIDRs: []lodiav1alpha1.CIDR{"fd00:10:96::/108"}, PodCIDRs: []lodiav1alpha1.CIDR{"fd00:10:244::/56"}}
	})
	testenv.Eventually(t, func() error {
		if err := expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForEndpoint); err != nil {
			return err
		}
		if c := condition(t, cp); c.Message != "no Ready node of the management cluster has an IPv6 InternalIP, the family of networking.serviceCIDRs[0]" {
			return fmt.Errorf("APIServerReady says %q", c.Message)
		}
		return nil
	})
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "zz-dual-stack"}}
	if err := k8s.Create(t.Context(), node); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := client.IgnoreNotFound(k8s.Delete(context.Background(), node)); err != nil {
			t.Error(err)
		}
	})
	node.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
	node.Status.Addresses = []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: "192.0.2.200"}, {Type: corev1.NodeInternalIP, Address: "2001:db8::200"}}
	if err := k8s.Status().Update(t.Context(), node); err != nil {
		t.Fatal(err)
	}
	reconcileNow(t, cp)
	svc, konnectivity := getService(t, cp), getNamedService(t, cp, "dev-konnectivity")
	want := lodiav1alpha1.EndpointStatus{
		APIServer:    lodiav1alpha1.HostPort{Host: "2001:db8::200", Port: nodePort(svc, 443)},
		Konnectivity: lodiav1alpha1.HostPort{Host: "2001:db8::200", Port: nodePort(konnectivity, 8132)},
		InCluster:    lodiav1alpha1.HostPort{Host: "2001:db8::200", Port: nodePort(svc, 443)},
	}
	if e := get(t, cp).Status.Endpoint; e == (lodiav1alpha1.EndpointStatus{}) || e != want {
		t.Errorf("status.endpoint is %+v, want %+v", e, want)
	}
}
