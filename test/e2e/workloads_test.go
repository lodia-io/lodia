// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
)

const (
	apiTenant     = "team-api"
	apiRestricted = "team-api-restricted"
)

func TestAPIServerOnKind(t *testing.T) {
	var k8s client.Client
	key := client.ObjectKey{Namespace: apiTenant, Name: controlPlane}
	f := features.New("the builder runs a tenant API server on a node port").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			k8s = newClient(t, cfg)
			create(ctx, t, k8s, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: apiTenant}})
			create(ctx, t, k8s, &lodiav1alpha1.DatastoreClass{
				ObjectMeta: metav1.ObjectMeta{Name: "e2e-api"},
				Spec:       lodiav1alpha1.DatastoreClassSpec{Storage: lodiav1alpha1.EtcdStorage{Size: resource.MustParse("16Gi"), ReclaimPolicy: "Delete"}},
			})
			create(ctx, t, k8s, &lodiav1alpha1.ControlPlane{
				ObjectMeta: metav1.ObjectMeta{Name: controlPlane, Namespace: apiTenant},
				Spec: lodiav1alpha1.ControlPlaneSpec{
					Version:            "v1.38.0",
					DatastoreClassName: "e2e-api",
					Endpoint:           lodiav1alpha1.Endpoint{NodePort: &lodiav1alpha1.NodePortEndpoint{}},
					Networking:         lodiav1alpha1.Networking{ServiceCIDRs: []lodiav1alpha1.CIDR{"10.96.0.0/16"}, PodCIDRs: []lodiav1alpha1.CIDR{"10.244.0.0/16"}},
				},
			})
			return ctx
		}).
		Assess("APIServerReady=True: the API server answers /readyz, the controller manager and the scheduler run", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			until(ctx, t, 8*time.Minute, "APIServerReady=True", func(ctx context.Context) error {
				cp := &lodiav1alpha1.ControlPlane{}
				if err := k8s.Get(ctx, key, cp); err != nil {
					return err
				}
				c := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionAPIServerReady)
				if c == nil || c.Status != metav1.ConditionTrue || c.ObservedGeneration != cp.Generation {
					return fmt.Errorf("APIServerReady is %+v; DatastoreReady %+v", c, meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionDatastoreReady))
				}
				return nil
			})
			cp := &lodiav1alpha1.ControlPlane{}
			if err := k8s.Get(ctx, key, cp); err != nil {
				t.Fatal(err)
			}
			e := cp.Status.Endpoint
			t.Logf("status.endpoint: API server %s:%d, konnectivity %s:%d", e.APIServer.Host, e.APIServer.Port, e.Konnectivity.Host, e.Konnectivity.Port)
			pods := &corev1.PodList{}
			if err := k8s.List(ctx, pods, client.InNamespace(apiTenant)); err != nil {
				t.Fatal(err)
			}
			for _, pod := range pods.Items {
				t.Logf("pod %s is %s", pod.Name, pod.Status.Phase)
			}
			return ctx
		}).
		Assess("every control plane pod, etcd's too, passes Pod Security restricted", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			create(ctx, t, k8s, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: apiRestricted, Labels: map[string]string{"pod-security.kubernetes.io/enforce": "restricted"}}})
			until(ctx, t, time.Minute, "the ServiceAccount default of "+apiRestricted, func(ctx context.Context) error {
				return k8s.Get(ctx, client.ObjectKey{Namespace: apiRestricted, Name: "default"}, &corev1.ServiceAccount{})
			})
			member := &corev1.Pod{}
			if err := k8s.Get(ctx, client.ObjectKey{Namespace: apiTenant, Name: contract.EtcdPodName(controlPlane, 0)}, member); err != nil {
				t.Fatal(err)
			}
			specs := map[string]corev1.PodSpec{lodiav1alpha1.EtcdComponent: member.Spec}
			for _, component := range []string{"kube-apiserver", "kube-controller-manager", "kube-scheduler"} {
				d := &appsv1.Deployment{}
				if err := k8s.Get(ctx, client.ObjectKey{Namespace: apiTenant, Name: controlPlane + "-" + component}, d); err != nil {
					t.Fatal(err)
				}
				specs[component] = d.Spec.Template.Spec
			}
			for component, spec := range specs {
				pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: apiRestricted, Name: component}, Spec: spec}
				if err := k8s.Create(ctx, pod, client.DryRunAll); err != nil {
					t.Errorf("a namespace that enforces Pod Security restricted refuses the pod of %s: %v", component, err)
				}
			}
			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			if k8s != nil {
				if err := client.IgnoreNotFound(deleteControlPlane(ctx, k8s, key)); err != nil {
					t.Error(err)
				}
				until(ctx, t, 3*time.Minute, "the ControlPlane is gone", func(ctx context.Context) error {
					return gone(k8s.Get(ctx, key, &lodiav1alpha1.ControlPlane{}))
				})
				for _, obj := range []client.Object{
					&lodiav1alpha1.DatastoreClass{ObjectMeta: metav1.ObjectMeta{Name: "e2e-api"}},
					&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: apiTenant}},
					&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: apiRestricted}},
				} {
					if err := client.IgnoreNotFound(k8s.Delete(ctx, obj)); err != nil {
						t.Error(err)
					}
				}
			}
			return ctx
		}).
		Feature()
	testenv.Test(t, f)
}
