// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/controller/workloads"
	"go.lodia.io/lodia/internal/envoygateway"
	"go.lodia.io/lodia/internal/testenv"
)

func policyOrNil(t *testing.T, cp *lodiav1alpha1.ControlPlane) *envoygateway.BackendTrafficPolicy {
	t.Helper()
	policy := &envoygateway.BackendTrafficPolicy{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: cp.Name + "-konnectivity"}, policy); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		t.Fatal(err)
	}
	return policy
}

func eventuallyPolicy(t *testing.T, cp *lodiav1alpha1.ControlPlane) *envoygateway.BackendTrafficPolicy {
	t.Helper()
	var policy *envoygateway.BackendTrafficPolicy
	testenv.Eventually(t, func() error {
		if policy = policyOrNil(t, cp); policy == nil {
			return fmt.Errorf("no BackendTrafficPolicy %s-konnectivity yet", cp.Name)
		}
		return nil
	})
	return policy
}

func deletePolicy(t *testing.T, cp *lodiav1alpha1.ControlPlane) *envoygateway.BackendTrafficPolicy {
	t.Helper()
	policy := eventuallyPolicy(t, cp)
	if err := k8s.Delete(t.Context(), policy); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		if p := policyOrNil(t, cp); p != nil && p.UID == policy.UID {
			return errors.New("the deleted policy is still there")
		}
		return nil
	})
	return policy
}

func refusingPolicies(t *testing.T, c client.WithWatch) client.WithWatch {
	return interceptor.NewClient(c, interceptor.Funcs{Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
		if kindOf(t, obj) == "BackendTrafficPolicy" {
			return apierrors.NewForbidden(schema.GroupResource{Group: envoygateway.GroupVersion.Group, Resource: "backendtrafficpolicies"}, keyOf(t, obj).Name, errors.New("denied by a policy"))
		}
		return c.Apply(ctx, obj, opts...)
	}})
}

func TestTheKonnectivityRoutesPolicySendsItsConnectionsToItsServicesClusterIP(t *testing.T) {
	cp := gatewayRunning(t)
	policy := eventuallyPolicy(t, cp)
	want := envoygateway.BackendTrafficPolicySpec{
		TargetRefs:  []gatewayv1.LocalPolicyTargetReference{{Group: gatewayv1.GroupName, Kind: "TLSRoute", Name: "dev-konnectivity"}},
		RoutingType: "Service",
		MergeType:   "StrategicMerge",
	}
	if !equality.Semantic.DeepEqual(policy.Spec, want) {
		t.Errorf("the policy's spec is %+v, want %+v", policy.Spec, want)
	}
	if !metav1.IsControlledBy(policy, get(t, cp)) || policy.Labels[lodiav1alpha1.ControlPlaneLabel] != cp.Name {
		t.Errorf("the policy is owned by %+v and labelled %v, want its ControlPlane's", policy.OwnerReferences, policy.Labels)
	}
}

func TestADeletedPolicyIsWrittenAgainOnThePassItsDeletionBrings(t *testing.T) {
	cp := gatewayRunning(t)
	quiet(t, cp)
	deleted := deletePolicy(t, cp)
	testenv.Eventually(t, func() error {
		if p := policyOrNil(t, cp); p == nil || p.UID == deleted.UID {
			return errors.New("the policy is not written again yet")
		}
		return nil
	})
}

func TestAHeldPassCreatesAMissingPolicyThroughTheCache(t *testing.T) {
	cp := gatewayRunning(t)
	grant(t, cp, previous)
	settle(t, cp)
	deleted := deletePolicy(t, cp)
	testenv.Eventually(t, func() error {
		if p := policyOrNil(t, cp); p == nil || p.UID == deleted.UID {
			return errors.New("the suite's held pass has not created the policy again yet")
		}
		return nil
	})
}

func TestWhereThePolicyIsNotServedAPassNeverTouchesIt(t *testing.T) {
	cp := gatewayRunning(t)
	pause(t, cp)
	notServed := errors.New("BackendTrafficPolicy is not served")
	blind := interceptor.NewClient(unpaused(), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*envoygateway.BackendTrafficPolicy); ok {
				return notServed
			}
			return c.Get(ctx, key, obj, opts...)
		},
		Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
			if kindOf(t, obj) == "BackendTrafficPolicy" {
				return notServed
			}
			return c.Apply(ctx, obj, opts...)
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if _, ok := obj.(*envoygateway.BackendTrafficPolicy); ok {
				return notServed
			}
			return c.Delete(ctx, obj, opts...)
		},
	})
	deletePolicy(t, cp)
	r := &workloads.Reconciler{Client: blind, Reader: blind, SignerImage: signerImage, TunnelImage: tunnelImage, GatewayAPI: true, Revision: revision}
	if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err != nil {
		t.Fatal(err)
	}
	if err := expectRoutes(cp, metav1.ConditionTrue, lodiav1alpha1.ReasonAccepted); err != nil {
		t.Error(err)
	}
	if p := policyOrNil(t, cp); p != nil {
		t.Errorf("a pass without the kind served wrote BackendTrafficPolicy %s", p.Name)
	}
}

func TestAPolicyAnotherOwnerKeepsIsReportedInRoutesReadyAndLeftAlone(t *testing.T) {
	cp := gatewayRunning(t)
	pause(t, cp)
	deletePolicy(t, cp)
	foreign := &envoygateway.BackendTrafficPolicy{
		ObjectMeta: metav1.ObjectMeta{Namespace: cp.Namespace, Name: "dev-konnectivity", OwnerReferences: []metav1.OwnerReference{foreignController()}},
		Spec:       envoygateway.BackendTrafficPolicySpec{TargetRefs: []gatewayv1.LocalPolicyTargetReference{{Group: gatewayv1.GroupName, Kind: "TLSRoute", Name: "elsewhere"}}},
	}
	if err := k8s.Create(t.Context(), foreign); err != nil {
		t.Fatal(err)
	}
	if _, err := operatorAt(unpaused(), revision).Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err != nil {
		t.Fatal(err)
	}
	owner := foreignController()
	want := fmt.Sprintf("another owner keeps BackendTrafficPolicy dev-konnectivity by %s %s (UID %s); Workloads writes no policy over it", owner.Kind, owner.Name, owner.UID)
	if c := routesReady(t, cp); c.Status != metav1.ConditionFalse || c.Reason != lodiav1alpha1.ReasonObjectsControlledElsewhere || c.Message != want {
		t.Errorf("RoutesReady is %+v, want False ObjectsControlledElsewhere %q", c, want)
	}
	if p := policyOrNil(t, cp); p == nil || p.ResourceVersion != foreign.ResourceVersion {
		t.Errorf("the policy another owner keeps was written: %+v", p)
	}
}

func TestARefusedPolicyIsReportedInRoutesReady(t *testing.T) {
	refused := "the API server refuses BackendTrafficPolicy dev-konnectivity; the reason is in Lodia's log"
	t.Run("its creation", func(t *testing.T) {
		cp := gatewayRunning(t)
		pause(t, cp)
		deletePolicy(t, cp)
		if _, err := operatorAt(refusingPolicies(t, unpaused()), revision).Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); !apistatus.Refused(err) {
			t.Fatalf("a pass whose policy is refused returned %v", err)
		}
		if c := routesReady(t, cp); c.Status != metav1.ConditionFalse || c.Reason != lodiav1alpha1.ReasonRefused || c.Message != refused {
			t.Errorf("RoutesReady is %+v, want False Refused %q", c, refused)
		}
	})
	t.Run("its repair", func(t *testing.T) {
		cp := gatewayRunning(t)
		taken := routesReady(t, cp).ObservedGeneration
		pause(t, cp)
		policy := &envoygateway.BackendTrafficPolicy{ObjectMeta: metav1.ObjectMeta{Namespace: cp.Namespace, Name: "dev-konnectivity"}}
		byHand(t, policy, func() { policy.Spec.RoutingType = "Endpoint" })
		if _, err := operatorAt(refusingPolicies(t, unpaused()), revision).Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); !apistatus.Refused(err) {
			t.Fatalf("a pass whose policy is refused returned %v", err)
		}
		want := "every route is Accepted by Gateway " + cp.Namespace + "/shared; " + refused
		if c := routesReady(t, cp); c.Status != metav1.ConditionTrue || c.Reason != lodiav1alpha1.ReasonRefused || c.ObservedGeneration != taken || c.Message != want {
			t.Errorf("RoutesReady is %+v, want True Refused %q at generation %d", c, want, taken)
		}
	})
}

func TestAHeldPassTriesAnEditedPolicyByDryRunAndLeavesItAsItIs(t *testing.T) {
	cp := gatewayRunning(t)
	pause(t, cp)
	refuseScheduler(t, cp.Namespace)
	if err := heldPass(t, operatorAt(unpaused(), revision), cp); !apistatus.Refused(err) {
		t.Fatalf("a pass whose Deployment is refused returned %v", err)
	}
	policy := &envoygateway.BackendTrafficPolicy{ObjectMeta: metav1.ObjectMeta{Namespace: cp.Namespace, Name: "dev-konnectivity"}}
	byHand(t, policy, func() { policy.Spec.RoutingType = "Endpoint" })
	var tried atomic.Int32
	counting := interceptor.NewClient(unpaused(), interceptor.Funcs{Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
		if kindOf(t, obj) == "BackendTrafficPolicy" && dryRun(opts) {
			tried.Add(1)
		}
		return c.Apply(ctx, obj, opts...)
	}})
	if err := heldPass(t, operatorAt(counting, next), cp); !apistatus.Refused(err) {
		t.Fatalf("a held pass under the refusal returned %v", err)
	}
	if n := tried.Load(); n != 1 {
		t.Errorf("the held pass tried the edited policy %d times by dry run, want once", n)
	}
	if p := policyOrNil(t, cp); p == nil || p.ResourceVersion != policy.ResourceVersion {
		t.Errorf("the held pass wrote the edited policy: %+v", p)
	}
}

func TestAPolicysWriteLeavesTheRouteChecksOnTheAPIServer(t *testing.T) {
	cp := gatewayRunning(t)
	pause(t, cp)
	deletePolicy(t, cp)
	var lists atomic.Int32
	reader := interceptor.NewClient(k8s, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*gatewayv1.TLSRouteList); ok {
				lists.Add(1)
			}
			return c.List(ctx, list, opts...)
		},
	})
	r := &workloads.Reconciler{Client: lackingRoutes(t, unpaused()), Reader: reader, SignerImage: signerImage, TunnelImage: tunnelImage, GatewayAPI: true, BackendTrafficPolicy: true, Revision: revision}
	if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err != nil {
		t.Fatal(err)
	}
	if policyOrNil(t, cp) == nil {
		t.Error("the pass did not write the policy again")
	}
	if n := lists.Load(); n != 3 {
		t.Errorf("the pass read the routes without the cache %d times, want once per route: the policy's write is not a write of the Gateway's fence", n)
	}
}

func TestNoPolicyIsWrittenWhileAnotherOwnerKeepsTheKonnectivityRoute(t *testing.T) {
	cp := gatewayRunning(t)
	pause(t, cp)
	deletePolicy(t, cp)
	route := tlsRoute(t, cp.Namespace, "dev-konnectivity")
	route.OwnerReferences = []metav1.OwnerReference{foreignController()}
	if err := k8s.Update(t.Context(), route); err != nil {
		t.Fatal(err)
	}
	passOf(t, operatorAt(unpaused(), revision), cp)
	if c := routesReady(t, cp); c == nil || c.Status != metav1.ConditionFalse || c.Reason != lodiav1alpha1.ReasonObjectsControlledElsewhere {
		t.Errorf("RoutesReady is %+v, want False ObjectsControlledElsewhere", c)
	}
	if p := policyOrNil(t, cp); p != nil {
		t.Errorf("the pass wrote the policy of a konnectivity route another owner keeps: %+v", p.ObjectMeta)
	}
}

func TestAnUnchangedPolicyIsAppliedOnAPassNotHeldAndItsRefusalIsReportedInRoutesReady(t *testing.T) {
	cp := gatewayRunning(t)
	pause(t, cp)
	eventuallyPolicy(t, cp)
	if err := heldPass(t, operatorAt(refusingPolicies(t, unpaused()), revision), cp); !apistatus.Refused(err) {
		t.Fatalf("a pass whose unchanged policy is refused returned %v", err)
	}
	want := "every route is Accepted by Gateway " + cp.Namespace + "/shared; the API server refuses BackendTrafficPolicy dev-konnectivity; the reason is in Lodia's log"
	if c := routesReady(t, cp); c.Status != metav1.ConditionTrue || c.Reason != lodiav1alpha1.ReasonRefused || c.Message != want {
		t.Errorf("RoutesReady is %+v, want True Refused %q", c, want)
	}
}

func TestAHeldPassTriesAnUnchangedPolicyByDryRun(t *testing.T) {
	cp := gatewayRunning(t)
	pause(t, cp)
	refuseScheduler(t, cp.Namespace)
	if err := heldPass(t, operatorAt(unpaused(), revision), cp); !apistatus.Refused(err) {
		t.Fatalf("a pass whose Deployment is refused returned %v", err)
	}
	var tried atomic.Int32
	counting := interceptor.NewClient(unpaused(), interceptor.Funcs{Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
		if kindOf(t, obj) == "BackendTrafficPolicy" && dryRun(opts) {
			tried.Add(1)
		}
		return c.Apply(ctx, obj, opts...)
	}})
	if err := heldPass(t, operatorAt(counting, next), cp); !apistatus.Refused(err) {
		t.Fatalf("a held pass under the refusal returned %v", err)
	}
	if n := tried.Load(); n != 1 {
		t.Errorf("the held pass tried the unchanged policy %d times by dry run, want once", n)
	}
}
