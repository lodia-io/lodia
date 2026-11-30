// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/testenv"
)

const ofKonnectivity = "the load balancer of Service dev-konnectivity"

func pausedFromTheStart(spec *lodiav1alpha1.ControlPlaneSpec) { spec.Paused = new(true) }

func konnectivityAt(host lodiav1alpha1.EndpointHost) func(*lodiav1alpha1.ControlPlaneSpec) {
	return func(spec *lodiav1alpha1.ControlPlaneSpec) {
		spec.Endpoint.LoadBalancer.Konnectivity = &lodiav1alpha1.KonnectivityLoadBalancer{Host: host}
	}
}

func nameOf(t *testing.T, obj runtime.ApplyConfiguration) string {
	t.Helper()
	raw, err := json.Marshal(obj)
	if err != nil {
		t.Fatal(err)
	}
	var named struct {
		Metadata metav1.ObjectMeta `json:"metadata"`
	}
	if err := json.Unmarshal(raw, &named); err != nil {
		t.Fatal(err)
	}
	return named.Metadata.Name
}

func getKonnectivityService(t *testing.T, cp *lodiav1alpha1.ControlPlane) *corev1.Service {
	t.Helper()
	svc := getNamedServiceOrNil(t, cp, lodiav1alpha1.KonnectivityServiceName(cp.Name))
	if svc == nil {
		t.Fatal("no Service dev-konnectivity")
	}
	return svc
}

func refusingServices(t *testing.T, c client.WithWatch, names ...string) client.WithWatch {
	return interceptor.NewClient(c, interceptor.Funcs{Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
		if name := nameOf(t, obj); kindOf(t, obj) == "Service" && slices.Contains(names, name) {
			return apierrors.NewForbidden(corev1.Resource("services"), name, errors.New("denied by a policy"))
		}
		return c.Apply(ctx, obj, opts...)
	}})
}

func TestANodePortEndpointTakesKonnectivitysNodePortFromItsOwnService(t *testing.T) {
	cp := runningOnNodePort(t)
	api, konnectivity := getService(t, cp), getKonnectivityService(t, cp)
	if konnectivity.Spec.Type != corev1.ServiceTypeNodePort || !konnectivity.Spec.PublishNotReadyAddresses {
		t.Fatalf("konnectivity's Service is of type %s with publishNotReadyAddresses %t", konnectivity.Spec.Type, konnectivity.Spec.PublishNotReadyAddresses)
	}
	if got := servicePorts(api); got != "https 443 https" {
		t.Errorf("the API server's Service has the ports %s, want https alone", got)
	}
	e := get(t, cp).Status.Endpoint
	if e.Konnectivity.Port == 0 || e.Konnectivity.Port != nodePort(konnectivity, 8132) || e.Konnectivity.Host != e.APIServer.Host || e.APIServer.Port != nodePort(api, 443) {
		t.Errorf("status.endpoint is %+v; the API server's node port is %d and konnectivity's %d", e, nodePort(api, 443), nodePort(konnectivity, 8132))
	}
}

func TestTheEndpointWaitsForKonnectivitysLoadBalancerUnlessTheSpecNamesItsHost(t *testing.T) {
	waitingFor := func(services string) string {
		return "waiting for an address of the load balancer of Service " + services + ", which LoadBalancerReady says"
	}
	t.Run("neither host", func(t *testing.T) {
		cp := controlPlane(t, loadBalancer())
		setTarget(t, cp)
		testenv.Eventually(t, func() error {
			if err := expectAt(cp, get(t, cp).Generation, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForEndpoint,
				"waiting for addresses of the load balancers of Services dev-kube-apiserver, dev-konnectivity, which LoadBalancerReady says"); err != nil {
				return err
			}
			return expectBalancer(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForLoadBalancer, of+" reports no address yet; "+ofKonnectivity+" reports no address yet")
		})
		setServiceIngresses(t, cp, "dev-kube-apiserver", corev1.LoadBalancerIngress{IP: lbAddress})
		testenv.Eventually(t, func() error {
			if e := get(t, cp).Status.Endpoint; e != (lodiav1alpha1.EndpointStatus{}) {
				return fmt.Errorf("status.endpoint is %+v while konnectivity's load balancer has no address", e)
			}
			return expectAt(cp, get(t, cp).Generation, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForEndpoint, waitingFor("dev-konnectivity"))
		})
		setServiceIngresses(t, cp, "dev-konnectivity", corev1.LoadBalancerIngress{IP: other})
		want := lodiav1alpha1.EndpointStatus{
			APIServer:    lodiav1alpha1.HostPort{Host: lbAddress, Port: 443},
			Konnectivity: lodiav1alpha1.HostPort{Host: other, Port: 8132},
			InCluster:    lodiav1alpha1.HostPort{Host: "240.0.0.1", Port: 6443},
		}
		testenv.Eventually(t, func() error {
			if e := get(t, cp).Status.Endpoint; e != want {
				return fmt.Errorf("status.endpoint is %+v, want %+v", e, want)
			}
			return nil
		})
	})
	t.Run("host alone", func(t *testing.T) {
		cp := controlPlane(t, loadBalancer(), atLBAddress)
		setTarget(t, cp)
		testenv.Eventually(t, func() error {
			if e := get(t, cp).Status.Endpoint; e != (lodiav1alpha1.EndpointStatus{}) {
				return fmt.Errorf("status.endpoint is %+v before konnectivity's load balancer has an address", e)
			}
			return expectAt(cp, get(t, cp).Generation, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForEndpoint, waitingFor("dev-konnectivity"))
		})
	})
	t.Run("both hosts", func(t *testing.T) {
		cp := controlPlane(t, loadBalancer(), atLBAddress, konnectivityAt(other))
		setTarget(t, cp)
		want := lodiav1alpha1.EndpointStatus{
			APIServer:    lodiav1alpha1.HostPort{Host: lbAddress, Port: 443},
			Konnectivity: lodiav1alpha1.HostPort{Host: other, Port: 8132},
			InCluster:    lodiav1alpha1.HostPort{Host: lbAddress, Port: 443},
		}
		testenv.Eventually(t, func() error {
			if e := get(t, cp).Status.Endpoint; e != want {
				return fmt.Errorf("status.endpoint is %+v before any load balancer has an address, want %+v", e, want)
			}
			return nil
		})
	})
}

func TestKonnectivitysServiceIsRefusedAndHeldAsTheAPIServersIs(t *testing.T) {
	t.Run("konnectivity's refused", func(t *testing.T) {
		cp := controlPlane(t, loadBalancer(), atLBAddress, konnectivityAt(lbAddress), pausedFromTheStart)
		setTarget(t, cp)
		r := operatorAt(refusingServices(t, unpaused(), "dev-konnectivity"), revision)
		if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); !apistatus.Refused(err) {
			t.Fatalf("a pass whose konnectivity Service is refused returned %v", err)
		}
		const refused = "the API server refuses Service dev-konnectivity; the reason is in Lodia's log"
		if err := expectAt(cp, get(t, cp).Generation, metav1.ConditionFalse, lodiav1alpha1.ReasonRefused, refused); err != nil {
			t.Error(err)
		}
		if err := expectBalancer(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForLoadBalancer, of+" reports no address yet; "+refused); err != nil {
			t.Errorf("with the API server's Service stored alone: %v", err)
		}
	})
	t.Run("both refused", func(t *testing.T) {
		cp := controlPlane(t, loadBalancer(), atLBAddress, konnectivityAt(lbAddress), pausedFromTheStart)
		setTarget(t, cp)
		r := operatorAt(refusingServices(t, unpaused(), "dev-kube-apiserver", "dev-konnectivity"), revision)
		if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); !apistatus.Refused(err) {
			t.Fatalf("a pass whose Services are refused returned %v", err)
		}
		const refused = "the API server refuses Service dev-kube-apiserver, Service dev-konnectivity; the reason is in Lodia's log"
		if err := expectAt(cp, get(t, cp).Generation, metav1.ConditionFalse, lodiav1alpha1.ReasonRefused, refused); err != nil {
			t.Error(err)
		}
		if err := expectBalancer(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonRefused, refused); err != nil {
			t.Errorf("with neither Service stored: %v", err)
		}
	})
	t.Run("konnectivity's kept by another owner", func(t *testing.T) {
		cp := controlPlane(t, loadBalancer(), atLBAddress, konnectivityAt(lbAddress))
		held := &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "dev-konnectivity", Namespace: cp.Namespace, OwnerReferences: []metav1.OwnerReference{foreignController()}},
			Spec:       corev1.ServiceSpec{Ports: []corev1.ServicePort{{Name: "other", Port: 80}}},
		}
		if err := k8s.Create(t.Context(), held); err != nil {
			t.Fatal(err)
		}
		setTarget(t, cp)
		const keeps = "another owner keeps Service dev-konnectivity by Example held (UID 7a3c5e1f-2b4d-4c6e-8f0a-1b2c3d4e5f60); Workloads writes none of them until they are gone: the garbage collector deletes a previous ControlPlane's, any other owner's need a person"
		testenv.Eventually(t, func() error {
			if err := expectAt(cp, get(t, cp).Generation, metav1.ConditionFalse, lodiav1alpha1.ReasonObjectsControlledElsewhere, keeps); err != nil {
				return err
			}
			return expectBalancer(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonObjectsControlledElsewhere, keeps)
		})
		if svc := getServiceOrNil(t, cp); svc != nil {
			t.Errorf("Workloads wrote the API server's Service %s beside konnectivity's of another owner", svc.Name)
		}
	})
}

// A held pass sends a missing Service whole and writes nothing to a stored one, konnectivity's as the API server's, tries both by dry run, and keeps LoadBalancerReady at the generation it describes only while it sent neither.
func TestAHeldPassCreatesKonnectivitysServiceOnlyWhenMissingAndTriesIt(t *testing.T) {
	cp := running(t, atLBAddress, konnectivityAt(lbAddress))
	both := of + " reports endpoint.loadBalancer.host " + lbAddress + "; " + ofKonnectivity + " reports endpoint.loadBalancer.konnectivity.host " + lbAddress
	testenv.Eventually(t, func() error {
		return expectBalancer(cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, both)
	})
	taken := meta.FindStatusCondition(get(t, cp).Status.Conditions, lodiav1alpha1.ConditionLoadBalancerReady).ObservedGeneration
	pause(t, cp)
	changeSpec(t, cp, func(spec *lodiav1alpha1.ControlPlaneSpec) {
		spec.Endpoint.LoadBalancer.SourceRanges = []lodiav1alpha1.CIDR{"198.51.100.0/24"}
	})
	refusing := refusingServices(t, unpaused(), "dev-konnectivity")
	if _, err := operatorAt(refusing, revision).Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); !apistatus.Refused(err) {
		t.Fatalf("the refused pass returned %v", err)
	}
	if refused := meta.FindStatusCondition(get(t, cp).Status.Conditions, lodiav1alpha1.ConditionLoadBalancerReady); refused.Status != metav1.ConditionTrue || refused.Reason != lodiav1alpha1.ReasonRefused || refused.ObservedGeneration != taken ||
		refused.Message != both+"; the API server refuses Service dev-konnectivity; the reason is in Lodia's log" {
		t.Fatalf("after the refused pass LoadBalancerReady is %+v, want True Refused over both stored Services' load balancers at generation %d", refused, taken)
	}
	if _, err := operatorAt(refusing, next).Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); !apistatus.Refused(err) {
		t.Fatalf("a held pass whose dry run of konnectivity's Service is refused returned %v", err)
	}
	if svc := getKonnectivityService(t, cp); len(svc.Spec.LoadBalancerSourceRanges) != 0 {
		t.Fatalf("a held pass applied the source ranges %v to konnectivity's Service", svc.Spec.LoadBalancerSourceRanges)
	}
	held := meta.FindStatusCondition(get(t, cp).Status.Conditions, lodiav1alpha1.ConditionLoadBalancerReady)
	if want := both + "; the grant's write of Service dev-konnectivity would be refused: the API server refuses the dry run; the reason is in Lodia's log"; held.Status != metav1.ConditionTrue || held.Reason != lodiav1alpha1.ReasonRefused || held.Message != want || held.ObservedGeneration != taken {
		t.Errorf("a held pass that left both Services as stored wrote LoadBalancerReady %+v, want True Refused %q at generation %d", held, want, taken)
	}

	if err := k8s.Delete(t.Context(), getKonnectivityService(t, cp)); err != nil {
		t.Fatal(err)
	}
	passOf(t, operatorAt(unpaused(), next), cp)
	if svc := getKonnectivityService(t, cp); !slices.Equal(svc.Spec.LoadBalancerSourceRanges, []string{"198.51.100.0/24"}) || !svc.Spec.PublishNotReadyAddresses {
		t.Fatalf("a held pass wrote the missing konnectivity Service with the source ranges %v and publishNotReadyAddresses %t", svc.Spec.LoadBalancerSourceRanges, svc.Spec.PublishNotReadyAddresses)
	}
	if err := expectBalancer(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForLoadBalancer, ofKonnectivity+" reports no address yet"); err != nil {
		t.Errorf("a held pass that wrote the missing konnectivity Service: %v", err)
	}
}

// A load balancer made again with another address moves konnectivity's part of the endpoint alone; a held tenant is granted its release at once, and the granted pass reports the endpoint rendered.
func TestAHeldTenantWhoseKonnectivityAloneMovesIsGrantedAtOnceAndRendered(t *testing.T) {
	cp := running(t, closedWindow)
	before := reportsItsEndpoint(t, cp)
	pause(t, cp)
	setServiceIngresses(t, cp, "dev-konnectivity", corev1.LoadBalancerIngress{IP: "203.0.113.21"})
	held := operatorAt(unpaused(), next)
	passOf(t, held, cp)
	moved := get(t, cp).Status.Endpoint
	if want := (lodiav1alpha1.EndpointStatus{APIServer: before.APIServer, Konnectivity: lodiav1alpha1.HostPort{Host: "203.0.113.21", Port: 8132}, InCluster: before.InCluster}); moved != want {
		t.Fatalf("status.endpoint is %+v after konnectivity's load balancer moved, want %+v", moved, want)
	}
	if got := renderedEndpoint(get(t, cp)); got != before {
		t.Fatalf("a held pass reported the endpoint rendered as %+v, want %+v", got, before)
	}
	if after := lifecyclePassThrough(t, unpaused(), cp, next); after.Status.Target.OperatorRevision != next || after.Status.Target.ScheduledFor != nil {
		t.Fatalf("Lifecycle left status.target at %+v outside the window, want %s at once", after.Status.Target, next)
	}
	passOf(t, operatorAt(unpaused(), next), cp)
	if got := renderedEndpoint(get(t, cp)); got != moved {
		t.Errorf("status.components.apiServer.endpoint is %+v after the granted pass, want %+v", got, moved)
	}
}
