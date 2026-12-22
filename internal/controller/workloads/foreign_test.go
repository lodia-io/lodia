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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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

func TestAnObjectAnotherOwnerKeepsOutsideTheCacheIsLeftAloneAndEveryOtherIsWritten(t *testing.T) {
	owner := metav1.OwnerReference{APIVersion: "apps/v1", Kind: "Deployment", Name: "someone", UID: "22222222-2222-4222-8222-222222222222", Controller: new(true)}
	every := slices.Sorted(maps.Keys(objectsOf(t, running(t, highAvailability))))
	for kind, c := range map[string]struct {
		reason string
		lacks  func(object string) bool
	}{
		"Service":             {lodiav1alpha1.ReasonObjectsControlledElsewhere, func(object string) bool { return !strings.HasPrefix(object, "*v1.Service ") }},
		"ConfigMap":           {lodiav1alpha1.ReasonObjectsControlledElsewhere, func(object string) bool { return object == "*v1.Deployment dev-kube-apiserver" }},
		"NetworkPolicy":       {lodiav1alpha1.ReasonUnavailable, func(string) bool { return false }},
		"Deployment":          {lodiav1alpha1.ReasonObjectsControlledElsewhere, func(string) bool { return false }},
		"PodDisruptionBudget": {lodiav1alpha1.ReasonUnavailable, func(string) bool { return false }},
	} {
		for mode, rev := range map[string]string{"held": previous, "unheld": revision} {
			t.Run(kind+"/"+mode, func(t *testing.T) {
				ns := namespace(t)
				foreign := foreignObject(kind, ns, &owner)
				if err := k8s.Create(t.Context(), foreign); err != nil {
					t.Fatal(err)
				}
				if svc, ok := foreign.(*corev1.Service); ok {
					svc.Status.LoadBalancer.Ingress = []corev1.LoadBalancerIngress{{IP: "198.51.100.7", IPMode: new(corev1.LoadBalancerIPModeVIP)}}
					if err := k8s.Status().Update(t.Context(), svc); err != nil {
						t.Fatal(err)
					}
				}
				rv := foreign.GetResourceVersion()
				cp := create(t, ns, loadBalancer(), highAvailability)
				setTargetAt(t, cp, version, rev)
				if kind != "Service" {
					setIngress(t, cp, corev1.LoadBalancerIngress{IP: lbAddress})
					inputsReadyBesidesTheTarget(t, cp)
				}
				want := slices.DeleteFunc(slices.Clone(every), c.lacks)
				testenv.Eventually(t, func() error {
					if got := slices.Sorted(maps.Keys(objectsOf(t, cp))); !slices.Equal(got, want) {
						return fmt.Errorf("the namespace holds %v, want %v", got, want)
					}
					return expectCondition(cp, metav1.ConditionFalse, c.reason)
				})
				settle(t, cp)
				kept := fmt.Sprintf("another owner keeps %s %s by %s %s (UID %s); Workloads writes it once it is gone", kind, foreign.GetName(), owner.Kind, owner.Name, owner.UID)
				if got := condition(t, cp); got.Status != metav1.ConditionFalse || got.Reason != c.reason || !strings.Contains(got.Message, kept) {
					t.Errorf("APIServerReady is %s %s %q, want False %s with %q", got.Status, got.Reason, got.Message, c.reason, kept)
				}
				fresh := foreign.DeepCopyObject().(client.Object)
				if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(foreign), fresh); err != nil {
					t.Fatal(err)
				}
				if fresh.GetResourceVersion() != rv {
					t.Errorf("the foreign %s was written: %s then %s, labels %v, refs %v", kind, rv, fresh.GetResourceVersion(), fresh.GetLabels(), fresh.GetOwnerReferences())
				}
				if kind == "Service" {
					if e := get(t, cp).Status.Endpoint; e != (lodiav1alpha1.EndpointStatus{}) {
						t.Errorf("endpoint %+v from the foreign Service", e)
					}
				}
				res, err := decide(t, operatorAt(labelledOnly(), revision), cp)
				if err != nil {
					t.Fatal(err)
				}
				if res.RequeueAfter != time.Minute {
					t.Errorf("requeue after %s, want %s", res.RequeueAfter, time.Minute)
				}
			})
		}
	}
}
