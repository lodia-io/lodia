// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build e2e && restore

package e2e

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

func TestAFullEtcdTakesWritesAgain(t *testing.T) {
	const class = "e2e-space"
	var (
		k8s    client.Client
		tenant client.Client
	)
	key := client.ObjectKey{Namespace: "team-space", Name: controlPlane}
	flood := client.MatchingLabels{"e2e.lodia.io/flood": "true"}
	write := func(ctx context.Context, size int) error {
		return tenant.Create(ctx, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceDefault, GenerateName: "e2e-flood-", Labels: flood},
			Data:       map[string]string{"flood": strings.Repeat("x", size)},
		})
	}
	f := features.New("nightly on kind: an etcd at its quota takes writes again once its objects are deleted").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			k8s = newClient(t, cfg)
			create(ctx, t, k8s, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: key.Namespace}})
			create(ctx, t, k8s, &lodiav1alpha1.DatastoreClass{
				ObjectMeta: metav1.ObjectMeta{Name: class},
				Spec: lodiav1alpha1.DatastoreClassSpec{
					Storage: lodiav1alpha1.EtcdStorage{Size: resource.MustParse("8Gi")},
					Etcd:    &lodiav1alpha1.EtcdSettings{QuotaBackendBytes: new(resource.MustParse("64Mi"))},
				},
			})
			create(ctx, t, k8s, &lodiav1alpha1.ControlPlane{
				ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace},
				Spec: lodiav1alpha1.ControlPlaneSpec{
					Version:            kindNodeVersion(t),
					DatastoreClassName: class,
					Endpoint:           lodiav1alpha1.Endpoint{NodePort: &lodiav1alpha1.NodePortEndpoint{}},
					Networking:         lodiav1alpha1.Networking{ServiceCIDRs: []lodiav1alpha1.CIDR{"10.32.0.0/16"}, PodCIDRs: []lodiav1alpha1.CIDR{gatePodCIDR}},
				},
			})
			return ctx
		}).
		Assess("ConfigMaps fill etcd until the API server refuses more, and DatastoreReady and Ready say SpaceExceeded", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			until(ctx, t, 8*time.Minute, "Ready=True", func(ctx context.Context) error {
				return controlPlaneReady(ctx, k8s, key, &lodiav1alpha1.ControlPlane{})
			})
			unthrottled := rest.CopyConfig(openTenant(ctx, t, k8s, key).cfg)
			unthrottled.QPS = -1
			var err error
			if tenant, err = client.New(unthrottled, client.Options{}); err != nil {
				t.Fatal(err)
			}
			until(ctx, t, 5*time.Minute, "a full etcd in both conditions", func(ctx context.Context) error {
				for range 1000 {
					if err := write(ctx, 256<<10); err != nil {
						if !strings.Contains(err.Error(), "database space exceeded") {
							return fmt.Errorf("a create that a full etcd did not refuse: %w", err)
						}
						return namesFullEtcd(ctx, k8s, key)
					}
				}
				return errors.New("a quota of 64 MiB took a thousand ConfigMaps of 256 KiB")
			})
			return ctx
		}).
		Assess("once the ConfigMaps are deleted Ready is True again by itself, and the next write passes", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			if err := tenant.DeleteAllOf(ctx, &corev1.ConfigMap{}, client.InNamespace(metav1.NamespaceDefault), flood); err != nil {
				t.Fatal(err)
			}
			until(ctx, t, 5*time.Minute, "Ready=True", func(ctx context.Context) error {
				return controlPlaneReady(ctx, k8s, key, &lodiav1alpha1.ControlPlane{})
			})
			if err := write(ctx, 1); err != nil {
				t.Errorf("a create under Ready=True: %v", err)
			}
			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			closeTenant(ctx, t, k8s, key, class)
			return ctx
		}).
		Feature()
	testenv.Test(t, f)
}

func namesFullEtcd(ctx context.Context, k8s client.Client, key client.ObjectKey) error {
	cp := &lodiav1alpha1.ControlPlane{}
	if err := k8s.Get(ctx, key, cp); err != nil {
		return err
	}
	for _, typ := range []string{lodiav1alpha1.ConditionDatastoreReady, lodiav1alpha1.ConditionReady} {
		if c := meta.FindStatusCondition(cp.Status.Conditions, typ); c == nil || c.Status != metav1.ConditionFalse || c.Reason != lodiav1alpha1.ReasonSpaceExceeded {
			return fmt.Errorf("%s is %+v", typ, c)
		}
	}
	return nil
}
