// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads_test

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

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

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/testenv"
)

func labelledOnly() client.WithWatch {
	return interceptor.NewClient(unpaused(), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if err := c.Get(ctx, key, obj, opts...); err != nil {
				return err
			}
			if _, ok := obj.(*lodiav1alpha1.ControlPlane); !ok && obj.GetLabels()[lodiav1alpha1.ControlPlaneLabel] == "" {
				return apierrors.NewNotFound(schema.GroupResource{Resource: "unlabelled"}, key.Name)
			}
			return nil
		},
	})
}

func foreignObject(kind, ns string, owner *metav1.OwnerReference) client.Object {
	meta := metav1.ObjectMeta{Namespace: ns}
	if owner != nil {
		meta.OwnerReferences = []metav1.OwnerReference{*owner}
	}
	pod := map[string]string{"app": "foreign"}
	switch kind {
	case "Service":
		meta.Name = lodiav1alpha1.APIServerServiceName("dev")
		return &corev1.Service{ObjectMeta: meta, Spec: corev1.ServiceSpec{Type: corev1.ServiceTypeLoadBalancer, Ports: []corev1.ServicePort{{Name: "https", Port: 443, TargetPort: intstr.FromInt32(8443)}}}}
	case "ConfigMap":
		meta.Name = "dev-egress-selector"
		return &corev1.ConfigMap{ObjectMeta: meta, Data: map[string]string{"foreign": "yes"}}
	case "NetworkPolicy":
		meta.Name = "dev-kube-scheduler"
		return &networkingv1.NetworkPolicy{ObjectMeta: meta, Spec: networkingv1.NetworkPolicySpec{PodSelector: metav1.LabelSelector{MatchLabels: pod}}}
	case "Deployment":
		meta.Name = "dev-kube-scheduler"
		return &appsv1.Deployment{ObjectMeta: meta, Spec: appsv1.DeploymentSpec{
			Selector: &metav1.LabelSelector{MatchLabels: pod},
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: pod}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "foreign", Image: "registry.example/foreign"}}}},
		}}
	case "PodDisruptionBudget":
		meta.Name = "dev-kube-apiserver"
		return &policyv1.PodDisruptionBudget{ObjectMeta: meta, Spec: policyv1.PodDisruptionBudgetSpec{MaxUnavailable: new(intstr.FromInt32(1)), Selector: &metav1.LabelSelector{MatchLabels: pod}}}
	}
	panic(kind)
}

const untilItIsGone = "; Lodia writes it once it is gone: the garbage collector deletes a previous ControlPlane's, any other owner's needs a person"

func deleteObjects(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	for _, list := range []client.ObjectList{
		&corev1.ServiceList{}, &corev1.ConfigMapList{}, &networkingv1.NetworkPolicyList{}, &appsv1.DeploymentList{}, &policyv1.PodDisruptionBudgetList{},
	} {
		if err := k8s.List(t.Context(), list, client.InNamespace(cp.Namespace), client.MatchingLabels{lodiav1alpha1.ControlPlaneLabel: cp.Name}); err != nil {
			t.Fatal(err)
		}
		if err := meta.EachListItem(list, func(obj runtime.Object) error { return k8s.Delete(t.Context(), obj.(client.Object)) }); err != nil {
			t.Fatal(err)
		}
	}
}

func TestAnObjectAnotherOwnerKeepsOutsideTheCacheIsLeftAloneAndEveryOtherIsWritten(t *testing.T) {
	const address = "198.51.100.7"
	owner := metav1.OwnerReference{APIVersion: "apps/v1", Kind: "Deployment", Name: "someone", UID: "22222222-2222-4222-8222-222222222222", Controller: new(true)}
	every := slices.Sorted(maps.Keys(objectsOf(t, running(t, highAvailability))))
	nothing := func(string) bool { return false }
	apiServer := func(object string) bool { return object == "*v1.Deployment dev-kube-apiserver" }
	waiting := func(object string) bool {
		return !strings.HasPrefix(object, "*v1.Service ") && !strings.HasPrefix(object, "*v1.NetworkPolicy ")
	}
	for kind, c := range map[string]struct {
		conditionType, reason string
		lacks, lacksHeld      func(object string) bool
	}{
		"Service":             {lodiav1alpha1.ConditionLoadBalancerReady, lodiav1alpha1.ReasonObjectsControlledElsewhere, waiting, nothing},
		"ConfigMap":           {lodiav1alpha1.ConditionAPIServerReady, lodiav1alpha1.ReasonObjectsControlledElsewhere, apiServer, apiServer},
		"NetworkPolicy":       {lodiav1alpha1.ConditionAPIServerReady, lodiav1alpha1.ReasonUnavailable, nothing, nothing},
		"Deployment":          {lodiav1alpha1.ConditionAPIServerReady, lodiav1alpha1.ReasonObjectsControlledElsewhere, nothing, nothing},
		"PodDisruptionBudget": {lodiav1alpha1.ConditionAPIServerReady, lodiav1alpha1.ReasonUnavailable, nothing, nothing},
	} {
		keep := func(t *testing.T, ns string) client.Object {
			t.Helper()
			foreign := foreignObject(kind, ns, &owner)
			if err := k8s.Create(t.Context(), foreign); err != nil {
				t.Fatal(err)
			}
			if svc, ok := foreign.(*corev1.Service); ok {
				svc.Status.LoadBalancer.Ingress = []corev1.LoadBalancerIngress{{IP: address, IPMode: new(corev1.LoadBalancerIPModeVIP)}}
				if err := k8s.Status().Update(t.Context(), svc); err != nil {
					t.Fatal(err)
				}
			}
			return foreign
		}
		left := func(cp *lodiav1alpha1.ControlPlane, lacks func(string) bool) error {
			want := slices.DeleteFunc(slices.Clone(every), lacks)
			if got := slices.Sorted(maps.Keys(objectsOf(t, cp))); !slices.Equal(got, want) {
				return fmt.Errorf("the namespace holds %v, want %v", got, want)
			}
			return nil
		}
		expect := func(t *testing.T, cp *lodiav1alpha1.ControlPlane, foreign client.Object) {
			t.Helper()
			kept := fmt.Sprintf("another owner keeps %s %s by %s %s (UID %s)%s", kind, foreign.GetName(), owner.Kind, owner.Name, owner.UID, untilItIsGone)
			if got := meta.FindStatusCondition(get(t, cp).Status.Conditions, c.conditionType); got == nil || got.Status != metav1.ConditionFalse || got.Reason != c.reason || !strings.HasSuffix(got.Message, kept) {
				t.Errorf("%s is %+v, want False %s with %q", c.conditionType, got, c.reason, kept)
			}
			fresh := foreign.DeepCopyObject().(client.Object)
			if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(foreign), fresh); err != nil {
				t.Fatal(err)
			}
			if fresh.GetResourceVersion() != foreign.GetResourceVersion() {
				t.Errorf("the foreign %s was written: %s then %s, labels %v, refs %v", kind, foreign.GetResourceVersion(), fresh.GetResourceVersion(), fresh.GetLabels(), fresh.GetOwnerReferences())
			}
			if e := get(t, cp).Status.Endpoint; e.APIServer.Host == address {
				t.Errorf("endpoint %+v from the foreign Service", e)
			}
		}
		t.Run(kind+"/unheld", func(t *testing.T) {
			ns := namespace(t)
			foreign := keep(t, ns)
			cp := create(t, ns, loadBalancer(), highAvailability)
			if kind != "Service" {
				setIngress(t, cp, corev1.LoadBalancerIngress{IP: lbAddress})
			}
			inputsReady(t, cp)
			testenv.Eventually(t, func() error { return left(cp, c.lacks) })
			settle(t, cp)
			expect(t, cp, foreign)
			res, err := reconcile(t, operatorAt(labelledOnly(), revision), cp)
			if err != nil {
				t.Fatal(err)
			}
			if res.RequeueAfter != time.Minute {
				t.Errorf("requeue after %s, want %s", res.RequeueAfter, time.Minute)
			}
		})
		t.Run(kind+"/held", func(t *testing.T) {
			cp := running(t, highAvailability)
			pause(t, cp)
			deleteObjects(t, cp)
			foreign := keep(t, cp.Namespace)
			res, err := reconcile(t, operatorAt(labelledOnly(), next), cp)
			if err != nil {
				t.Fatal(err)
			}
			if err := left(cp, c.lacksHeld); err != nil {
				t.Error(err)
			}
			expect(t, cp, foreign)
			if granted := get(t, cp).Status.Target.OperatorRevision; granted != revision {
				t.Errorf("%s is granted", granted)
			}
			if res.RequeueAfter != time.Minute {
				t.Errorf("requeue after %s, want %s", res.RequeueAfter, time.Minute)
			}
		})
	}
}
