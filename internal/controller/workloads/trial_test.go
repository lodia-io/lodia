// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/buildertest"
	"go.lodia.io/lodia/internal/controller/controlplane"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/testenv"
)

func dryRun(opts []client.ApplyOption) bool {
	return len((&client.ApplyOptions{}).ApplyOptions(opts).DryRun) > 0
}

func unlabelledTunnel(_ client.ObjectKey, obj client.Object) {
	if route, ok := obj.(*gatewayv1.TLSRoute); ok && route.Name == "dev-tunnel" {
		delete(route.Labels, lodiav1alpha1.ControlPlaneLabel)
	}
}

func TestAHeldDryRunWithoutAnAnswerKeepsTheRefusalOnRecordUntilTheCountTurns(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name, kind, object, conditionType string
		resource                          schema.GroupResource
		start                             func(*testing.T, ...func(*lodiav1alpha1.ControlPlaneSpec)) *lodiav1alpha1.ControlPlane
	}{
		{"the Service", "Service", "dev-kube-apiserver", lodiav1alpha1.ConditionAPIServerReady, corev1.Resource("services"), runningOnNodePort},
		{"a ConfigMap", "ConfigMap", "dev-egress-selector", lodiav1alpha1.ConditionAPIServerReady, corev1.Resource("configmaps"), running},
		{"a route", "TLSRoute", "dev-tunnel", lodiav1alpha1.ConditionRoutesReady, gatewayv1.Resource("tlsroutes"), gatewayRunning},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp := c.start(t)
			pause(t, cp)
			if err := heldPass(t, operatorAt(refusingApplies(t, unpaused(unlabelledTunnel), c.kind, c.resource, c.object), revision), cp); !apistatus.Refused(err) {
				t.Fatalf("a pass whose %s is refused returned %v", c.kind, err)
			}
			refused := meta.FindStatusCondition(get(t, cp).Status.Conditions, c.conditionType)
			if refused.Status != metav1.ConditionTrue || refused.Reason != lodiav1alpha1.ReasonRefused {
				t.Fatalf("%s is %+v, want True Refused", c.conditionType, refused)
			}
			taken := condition(t, cp).ObservedGeneration
			held := operatorAt(interceptor.NewClient(unpaused(unlabelledTunnel), interceptor.Funcs{Apply: func(ctx context.Context, cl client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
				if dryRun(opts) && kindOf(t, obj) == c.kind {
					return apierrors.NewServiceUnavailable("the API server is starting")
				}
				return cl.Apply(ctx, obj, opts...)
			}}), next)
			unanswered := func() {
				t.Helper()
				if err := heldPass(t, held, cp); err == nil || apistatus.Refused(err) {
					t.Fatalf("a held pass whose dry run gets no answer returned %v", err)
				}
			}
			unanswered()
			if err := expectConditionAt(cp, c.conditionType, refused.ObservedGeneration, refused.Status, refused.Reason, refused.Message); err != nil {
				t.Error(err)
			}
			setDeploymentStatus(t, cp, "kube-apiserver", func(s *appsv1.DeploymentStatus) { s.ReadyReplicas, s.AvailableReplicas = 0, 0 })
			unanswered()
			if err := expectAt(cp, taken, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable, "kube-apiserver has 0 of 1 replicas ready"); err != nil {
				t.Error(err)
			}
		})
	}
}

func TestAHeldPassTriesTheGrantOnlyUnderARefusal(t *testing.T) {
	t.Parallel()
	cp := running(t)
	pause(t, cp)
	var dryRuns atomic.Int32
	counting := interceptor.NewClient(unpaused(), interceptor.Funcs{Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
		if dryRun(opts) {
			dryRuns.Add(1)
		} else if n := dryRuns.Load(); n > 0 {
			t.Errorf("%s %s was written after %d dry runs", kindOf(t, obj), keyOf(t, obj).Name, n)
		}
		return c.Apply(ctx, obj, opts...)
	}})
	if err := heldPass(t, operatorAt(counting, next), cp); err != nil {
		t.Fatal(err)
	}
	if n := dryRuns.Load(); n != 0 {
		t.Errorf("a held pass without a refusal sent %d dry runs", n)
	}
	refuseScheduler(t, cp.Namespace)
	for range 2 {
		if err := heldPass(t, operatorAt(counting, revision), cp); !apistatus.Refused(err) {
			t.Fatalf("a pass whose Deployment is refused returned %v", err)
		}
	}
	if n := dryRuns.Load(); n != 0 {
		t.Errorf("a pass at the granted revision sent %d dry runs", n)
	}
	if err := heldPass(t, operatorAt(counting, next), cp); !apistatus.Refused(err) {
		t.Fatalf("a held pass under the refusal returned %v", err)
	}
	if n, want := dryRuns.Load(), int32(len(objectsOf(t, cp))-2-len(etcddruid.PolicyNames(cp.Name))); n != want {
		t.Errorf("a held pass under a refusal sent %d dry runs, want %d, one of each object but the two Services, which LoadBalancerReady reports, and etcd's policies, which DatastoreReady does", n, want)
	}
}

func TestAHeldPassNamesARefusedRouteBesideARouteNotAccepted(t *testing.T) {
	t.Parallel()
	cp := gatewayRunning(t)
	pause(t, cp)
	refusing := interceptor.NewClient(unpaused(unlabelledTunnel), interceptor.Funcs{Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
		if kindOf(t, obj) == "TLSRoute" && keyOf(t, obj).Name == "dev-tunnel" {
			return apierrors.NewForbidden(gatewayv1.Resource("tlsroutes"), "dev-tunnel", errors.New("denied by a policy"))
		}
		return c.Apply(ctx, obj, opts...)
	}})
	if err := heldPass(t, operatorAt(refusing, revision), cp); !apistatus.Refused(err) {
		t.Fatalf("a pass whose route is refused returned %v", err)
	}
	route := tlsRoute(t, cp.Namespace, "dev-konnectivity")
	setRouteStatus(t, route, metav1.ConditionTrue, metav1.ConditionFalse, "BackendNotFound", route.Generation)
	testenv.Eventually(t, func() error {
		_ = heldPass(t, operatorAt(refusing, next), cp)
		want := "TLSRoute dev-konnectivity is not ResolvedRefs by Gateway " + cp.Namespace + "/shared: BackendNotFound; " + triedAs("TLSRoute", "dev-tunnel", "tlsroutes.gateway.networking.k8s.io")
		if c := routesReady(t, cp); c.Status != metav1.ConditionFalse || c.Reason != lodiav1alpha1.ReasonRouteNotAccepted || c.Message != want {
			return fmt.Errorf("RoutesReady is %+v, want False RouteNotAccepted %q", c, want)
		}
		return nil
	})
}

func TestAHeldWaitTriesTheGrantThroughADipOfItsCount(t *testing.T) {
	t.Parallel()
	cp := running(t, atAnyTime)
	taken := get(t, cp).Generation
	pause(t, cp)
	refuseScheduler(t, cp.Namespace)
	if err := heldPass(t, operatorAt(unpaused(), revision), cp); !apistatus.Refused(err) {
		t.Fatalf("a pass whose Deployment is refused returned %v", err)
	}
	held := operatorAt(unpaused(), next)
	if err := heldPass(t, held, cp); !apistatus.Refused(err) {
		t.Fatalf("a held pass whose dry run is refused returned %v", err)
	}
	putBack := takeSecrets(t, cp, frontProxyKey)
	for _, step := range []struct {
		ready   int32
		status  metav1.ConditionStatus
		reason  string
		message string
	}{
		{1, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, allReady + triedScheduler(cp.Namespace)},
		{0, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable, "kube-apiserver has 0 of 1 replicas ready; " + triedScheduler(cp.Namespace)},
		{1, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, allReady + triedScheduler(cp.Namespace)},
	} {
		setDeploymentStatus(t, cp, "kube-apiserver", func(s *appsv1.DeploymentStatus) { s.ReadyReplicas, s.AvailableReplicas = step.ready, step.ready })
		before := objectsOf(t, cp)
		testenv.Eventually(t, func() error {
			if err := heldPass(t, held, cp); !apistatus.Refused(err) {
				return fmt.Errorf("a held wait returned %w, want the refusal of its dry run", err)
			}
			return expectAt(cp, taken, step.status, step.reason, step.message)
		})
		expectNoWrites(t, cp, before, "a held wait")
	}
	putBack()
	if err := heldPass(t, held, cp); !apistatus.Refused(err) {
		t.Fatalf("the held pass past the wait returned %v, want the refusal of its dry run", err)
	}
	if err := expectAt(cp, taken, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, allReady+triedScheduler(cp.Namespace)); err != nil {
		t.Error(err)
	}
	if got := get(t, cp).Status.Target.OperatorRevision; got != revision {
		t.Errorf("%s was granted over the refusal", got)
	}
}

func TestAHeldWaitEndsARefusalWhoseCauseIsGone(t *testing.T) {
	t.Parallel()
	cp := running(t, atAnyTime)
	taken := get(t, cp).Generation
	pause(t, cp)
	binding := refuseScheduler(t, cp.Namespace)
	if err := heldPass(t, operatorAt(unpaused(), revision), cp); !apistatus.Refused(err) {
		t.Fatalf("a pass whose Deployment is refused returned %v", err)
	}
	held := operatorAt(unpaused(), next)
	if err := heldPass(t, held, cp); !apistatus.Refused(err) {
		t.Fatalf("a held pass whose dry run is refused returned %v", err)
	}
	putBack := takeSecrets(t, cp, frontProxyKey)
	if err := heldPass(t, held, cp); !apistatus.Refused(err) {
		t.Fatalf("a held wait whose dry run is refused returned %v", err)
	}
	if err := expectAt(cp, taken, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, allReady+triedScheduler(cp.Namespace)); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Delete(t.Context(), binding); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		if err := heldPass(t, held, cp); err != nil {
			return err
		}
		return expectAt(cp, taken, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, strings.TrimSuffix(allReady, "; "))
	})
	if got := get(t, cp).Status.Target.OperatorRevision; got != revision {
		t.Fatalf("%s was granted while CertificatesReady is not True", got)
	}
	putBack()
	passOf(t, held, cp)
	if got := buildertest.Decide(t, held, cp).Status.Target.OperatorRevision; got != next {
		t.Errorf("status.target.operatorRevision is %s once the wait found the refusal gone, want %s", got, next)
	}
}

func TestAHeldWaitTriesTheGrantOnlyUnderARefusal(t *testing.T) {
	t.Parallel()
	cp := running(t)
	pause(t, cp)
	var dryRuns, writes atomic.Int32
	write := func() { writes.Add(1) }
	counting := interceptor.NewClient(unpaused(), interceptor.Funcs{
		Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
			switch {
			case dryRun(opts):
				dryRuns.Add(1)
			case kindOf(t, obj) != "Etcd":
				write()
			}
			return c.Apply(ctx, obj, opts...)
		},
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			write()
			return c.Create(ctx, obj, opts...)
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			write()
			return c.Update(ctx, obj, opts...)
		},
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			write()
			return c.Patch(ctx, obj, patch, opts...)
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			write()
			return c.Delete(ctx, obj, opts...)
		},
	})
	putBack := takeSecrets(t, cp, frontProxyKey)
	if err := heldPass(t, operatorAt(counting, next), cp); err != nil {
		t.Fatal(err)
	}
	if d, w := dryRuns.Load(), writes.Load(); d != 0 || w != 0 {
		t.Errorf("a held wait without a refusal sent %d dry runs and %d writes", d, w)
	}
	putBack()
	refuseScheduler(t, cp.Namespace)
	if err := heldPass(t, operatorAt(unpaused(), revision), cp); !apistatus.Refused(err) {
		t.Fatalf("a pass whose Deployment is refused returned %v", err)
	}
	if err := heldPass(t, operatorAt(unpaused(), next), cp); !apistatus.Refused(err) {
		t.Fatalf("a held pass whose dry run is refused returned %v", err)
	}
	const servicesAndThePolicy = 3
	want := int32(len(objectsOf(t, cp)) - servicesAndThePolicy - len(etcddruid.PolicyNames(cp.Name)))
	policy := &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Namespace: cp.Namespace, Name: "dev-kube-controller-manager"}}
	file := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: cp.Namespace, Name: "dev-egress-selector"}}
	for _, missing := range []client.Object{policy, file} {
		if err := k8s.Delete(t.Context(), missing); err != nil {
			t.Fatal(err)
		}
	}
	budget := &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{
			Name: "dev-kube-scheduler", Namespace: cp.Namespace,
			OwnerReferences: []metav1.OwnerReference{{APIVersion: lodiav1alpha1.GroupVersion.String(), Kind: "ControlPlane", Name: cp.Name, UID: get(t, cp).UID, Controller: new(true)}},
		},
		Spec: policyv1.PodDisruptionBudgetSpec{MaxUnavailable: new(intstr.FromInt32(1)), Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "left"}}},
	}
	if err := k8s.Create(t.Context(), budget); err != nil {
		t.Fatal(err)
	}
	takeSecrets(t, cp, frontProxyKey)
	if err := heldPass(t, operatorAt(counting, next), cp); !apistatus.Refused(err) {
		t.Fatalf("a held wait under the refusal returned %v", err)
	}
	if d, w := dryRuns.Load(), writes.Load(); d != want || w != 1 {
		t.Errorf("a held wait under a refusal sent %d dry runs and %d writes, want %d dry runs and the missing NetworkPolicy's creation", d, w, want)
	}
	if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(policy), &networkingv1.NetworkPolicy{}); err != nil {
		t.Errorf("after a held wait NetworkPolicy %s, which was missing: %v", policy.Name, err)
	}
	if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(file), &corev1.ConfigMap{}); !apierrors.IsNotFound(err) {
		t.Errorf("after a held wait ConfigMap %s, which was missing, is there: %v", file.Name, err)
	}
	if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(budget), &policyv1.PodDisruptionBudget{}); err != nil {
		t.Errorf("after a held wait PodDisruptionBudget %s: %v", budget.Name, err)
	}
}

func TestAHeldWaitForTheCertificatesCountsWhatRunsUnderTheRefusalThatStands(t *testing.T) {
	t.Parallel()
	cp := running(t)
	taken := get(t, cp).Generation
	pause(t, cp)
	refuseScheduler(t, cp.Namespace)
	if err := heldPass(t, operatorAt(unpaused(), revision), cp); !apistatus.Refused(err) {
		t.Fatalf("a pass whose Deployment is refused returned %v", err)
	}
	held := operatorAt(unpaused(), next)
	setDeploymentStatus(t, cp, "kube-apiserver", func(s *appsv1.DeploymentStatus) { s.ReadyReplicas, s.AvailableReplicas = 0, 0 })
	testenv.Eventually(t, func() error {
		if err := heldPass(t, held, cp); !apistatus.Refused(err) {
			return fmt.Errorf("a held pass whose dry run is refused returned %w", err)
		}
		return expectAt(cp, taken, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable, "kube-apiserver has 0 of 1 replicas ready; "+triedScheduler(cp.Namespace))
	})
	putBack := takeSecrets(t, cp, clusterCASecrets...)
	setDeploymentStatus(t, cp, "kube-apiserver", func(s *appsv1.DeploymentStatus) { s.ReadyReplicas, s.AvailableReplicas = 1, 1 })
	for range 2 {
		if err := heldPass(t, held, cp); !apistatus.Refused(err) {
			t.Fatalf("a held wait whose dry run is refused returned %v", err)
		}
		if err := expectAt(cp, taken, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, allReady+triedScheduler(cp.Namespace)); err != nil {
			t.Fatalf("a held wait for the certificates: %v", err)
		}
	}
	putBack()
	if err := heldPass(t, held, cp); !apistatus.Refused(err) {
		t.Fatalf("the held pass past the wait returned %v, want the refusal of its dry run", err)
	}
	if err := expectAt(cp, taken, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, allReady+triedScheduler(cp.Namespace)); err != nil {
		t.Error(err)
	}
}

type nodeless struct{ client.Reader }

func operatorReading(reader client.Reader, rev string) *controlplane.Reconciler {
	b := operatorAt(unpaused(), rev)
	b.Reader = reader
	return buildertest.Drive(b)
}

func (r nodeless) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, nodes := list.(*corev1.NodeList); nodes {
		return nil
	}
	return r.Reader.List(ctx, list, opts...)
}

func TestAHeldWaitOnATargetTheTableDoesNotHoldCountsWhatRuns(t *testing.T) {
	t.Parallel()
	cp := running(t, atAnyTime)
	taken := get(t, cp).Generation
	pause(t, cp)
	setTargetVersion(t, cp, "v1.34.1")
	held := operatorAt(unpaused(), next)
	for _, step := range []struct {
		ready           int32
		status          metav1.ConditionStatus
		reason, message string
	}{
		{0, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable, "kube-apiserver has 0 of 1 replicas ready"},
		{1, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, strings.TrimSuffix(allReady, "; ")},
	} {
		setDeploymentStatus(t, cp, "kube-apiserver", func(s *appsv1.DeploymentStatus) { s.ReadyReplicas, s.AvailableReplicas = step.ready, step.ready })
		passOf(t, held, cp)
		if err := expectAt(cp, taken, step.status, step.reason, step.message); err != nil {
			t.Fatalf("a held wait on a target outside the table: %v", err)
		}
	}
	after := get(t, cp)
	if p := meta.FindStatusCondition(after.Status.Conditions, lodiav1alpha1.ConditionProgressing); after.Status.Target.OperatorRevision != revision || p == nil || p.Reason != lodiav1alpha1.ReasonUnsupported {
		t.Errorf("status.target.operatorRevision is %s with Progressing %+v, want %s and Unsupported", after.Status.Target.OperatorRevision, p, revision)
	}
	if ready := meta.FindStatusCondition(after.Status.Conditions, lodiav1alpha1.ConditionReady); ready == nil || ready.Status != metav1.ConditionTrue {
		t.Errorf("Ready is %+v over a tenant that serves", ready)
	}
}

func TestAHeldGatewayWaitWithoutARenderNamesARefusedService(t *testing.T) {
	t.Parallel()
	cp := gatewayRunning(t, atAnyTime)
	taken := get(t, cp).Generation
	pause(t, cp)
	refusing := refusingApplies(t, unpaused(), "Service", corev1.Resource("services"), lodiav1alpha1.APIServerServiceName(cp.Name))
	if err := heldPass(t, operatorAt(refusing, revision), cp); !apistatus.Refused(err) {
		t.Fatalf("a pass whose Service is refused returned %v", err)
	}
	held := operatorAt(refusing, next)
	putBack := takeSecrets(t, cp, clusterCASecrets...)
	for _, pass := range []struct {
		name   string
		before func()
	}{{"a held wait without a render", func() {}}, {"the next one", func() {}}, {"the held pass past the wait", putBack}} {
		pass.before()
		if err := heldPass(t, held, cp); !apistatus.Refused(err) {
			t.Fatalf("%s, whose Service's dry run is refused, returned %v", pass.name, err)
		}
		if err := expectAt(cp, taken, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, allReady+triedAs("Service", "dev-kube-apiserver", "services")); err != nil {
			t.Fatalf("%s: %v", pass.name, err)
		}
	}
	if got := get(t, cp).Status.Target.OperatorRevision; got != revision {
		t.Errorf("%s was granted over the Service's refusal", got)
	}
}

func TestAHeldWaitTriesTheServiceWhileLoadBalancerReadyIsNotTrue(t *testing.T) {
	t.Parallel()
	cp := running(t, atLBAddress, atAnyTime)
	pause(t, cp)
	setIngress(t, cp, corev1.LoadBalancerIngress{IP: "203.0.113.99"})
	passOf(t, operatorAt(unpaused(), revision), cp)
	held := operatorAt(refusingApplies(t, unpaused(), "Service", corev1.Resource("services"), lodiav1alpha1.APIServerServiceName(cp.Name)), next)
	putBack := takeSecrets(t, cp, clusterCASecrets...)
	for _, step := range []struct {
		name, ingress string
		before        func()
	}{
		{"a held wait behind another address", "203.0.113.99", func() {}},
		{"a held wait behind its address", lbAddress, func() {}},
		{"the held pass past the wait", lbAddress, putBack},
	} {
		setIngress(t, cp, corev1.LoadBalancerIngress{IP: step.ingress})
		step.before()
		if err := heldPass(t, held, cp); !apistatus.Refused(err) {
			t.Errorf("%s returned %v, want the Service's refusal", step.name, err)
		}
	}
	after := get(t, cp)
	if c := meta.FindStatusCondition(after.Status.Conditions, lodiav1alpha1.ConditionLoadBalancerReady); c == nil || c.Reason != lodiav1alpha1.ReasonRefused {
		t.Errorf("LoadBalancerReady is %+v past the wait, want the Service's refusal", c)
	}
	if after.Status.Target.OperatorRevision != revision {
		t.Errorf("%s was granted over the Service's refusal", after.Status.Target.OperatorRevision)
	}
}

func TestAHeldNodePortPassWithoutANodeAtItsEndpointKeepsWhatServes(t *testing.T) {
	t.Parallel()
	for _, refused := range []bool{false, true} {
		t.Run(fmt.Sprintf("refused %t", refused), func(t *testing.T) {
			cp := runningOnNodePort(t)
			taken := get(t, cp).Generation
			pause(t, cp)
			reason, message := lodiav1alpha1.ReasonReady, strings.TrimSuffix(allReady, "; ")
			if refused {
				refuseScheduler(t, cp.Namespace)
				if err := heldPass(t, operatorAt(unpaused(), revision), cp); !apistatus.Refused(err) {
					t.Fatalf("a pass whose Deployment is refused returned %v", err)
				}
				reason, message = lodiav1alpha1.ReasonRefused, allReady+triedScheduler(cp.Namespace)
			}
			held := operatorAt(unpaused(), next)
			lost := operatorReading(nodeless{apiReader}, next)
			for _, step := range []struct {
				name string
				r    *controlplane.Reconciler
			}{{"a held pass", held}, {"a held pass without a Ready node", lost}, {"a held pass with the node back", held}} {
				if err := heldPass(t, step.r, cp); refused && !apistatus.Refused(err) || !refused && err != nil {
					t.Fatalf("%s returned %v", step.name, err)
				}
				if err := expectAt(cp, taken, metav1.ConditionTrue, reason, message); err != nil {
					t.Fatalf("%s: %v", step.name, err)
				}
			}
			after := get(t, cp)
			p := meta.FindStatusCondition(after.Status.Conditions, lodiav1alpha1.ConditionProgressing)
			if after.Status.Target.OperatorRevision != revision || refused != (p.Reason == lodiav1alpha1.ReasonFailed) || refused == (after.Status.Target.ScheduleTime != nil) {
				t.Errorf("status.target.operatorRevision is %s, scheduleTime %v, with Progressing %+v, want %s, scheduled for the window unless refused", after.Status.Target.OperatorRevision, after.Status.Target.ScheduleTime, p, revision)
			}
		})
	}
}

type sortsFirst struct{ client.Reader }

func (r sortsFirst) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if err := r.Reader.List(ctx, list, opts...); err != nil {
		return err
	}
	if nodes, ok := list.(*corev1.NodeList); ok {
		nodes.Items = append(nodes.Items, corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "0-sorts-first"},
			Status: corev1.NodeStatus{
				Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
				Addresses:  []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: "192.0.2.66"}},
			},
		})
	}
	return nil
}

func TestANodePortPassWithoutAReadyNodeKeepsTheEndpointForItsNodeToComeBack(t *testing.T) {
	t.Parallel()
	for name, rev := range map[string]string{"granted": revision, "held": next} {
		t.Run(name, func(t *testing.T) {
			cp := runningOnNodePort(t)
			published := get(t, cp).Status.Endpoint
			pause(t, cp)
			lost, back := operatorReading(nodeless{apiReader}, rev), operatorReading(sortsFirst{apiReader}, rev)
			for _, step := range []struct {
				name string
				r    *controlplane.Reconciler
			}{{"a pass without a Ready node", lost}, {"a pass with the node back and another Ready node sorting first", back}} {
				passOf(t, step.r, cp)
				if e := get(t, cp).Status.Endpoint; e != published {
					t.Fatalf("%s: status.endpoint is %+v, want %+v", step.name, e, published)
				}
			}
		})
	}
}

func TestAGrantedNodePortPassWithoutAReadyNodeCountsWhatRuns(t *testing.T) {
	t.Parallel()
	cp := runningOnNodePort(t)
	pause(t, cp)
	taken := get(t, cp).Generation
	granted := operatorAt(unpaused(), revision)
	setDeploymentStatus(t, cp, "kube-apiserver", func(s *appsv1.DeploymentStatus) { s.ReadyReplicas, s.AvailableReplicas = 0, 0 })
	passOf(t, granted, cp)
	if err := expectAt(cp, taken, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable, "kube-apiserver has 0 of 1 replicas ready"); err != nil {
		t.Fatal(err)
	}
	setDeploymentStatus(t, cp, "kube-apiserver", func(s *appsv1.DeploymentStatus) { s.ReadyReplicas, s.AvailableReplicas = 1, 1 })
	passOf(t, operatorReading(nodeless{apiReader}, revision), cp)
	if err := expectAt(cp, taken, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, strings.TrimSuffix(allReady, "; ")); err != nil {
		t.Error(err)
	}
}

func public(s *lodiav1alpha1.ControlPlaneSpec) {
	s.ServiceAccount = &lodiav1alpha1.ServiceAccount{Discovery: lodiav1alpha1.ServiceAccountDiscoveryPublic}
}
