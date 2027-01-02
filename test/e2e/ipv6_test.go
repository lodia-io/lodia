// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build e2e && ipv6

package e2e

import (
	"context"
	"fmt"
	"net/netip"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
)

func TestTenantOnIPv6Alone(t *testing.T) {
	const class = "e2e-ipv6"
	var k8s client.Client
	key := client.ObjectKey{Namespace: "team-ipv6", Name: controlPlane}
	f := features.New("a tenant of one etcd member on a management cluster of IPv6 alone").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			k8s = newClient(t, cfg)
			createTenant(ctx, t, k8s, key, class, func(s *lodiav1alpha1.ControlPlaneSpec) {
				s.Networking = lodiav1alpha1.Networking{ServiceCIDRs: []lodiav1alpha1.CIDR{"fd00:32::/112"}, PodCIDRs: []lodiav1alpha1.CIDR{"fd00:33::/56"}}
			})
			return ctx
		}).
		Assess("the member serves the cluster on record from a pod that has an IPv6 address alone, and DatastoreReady is True", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			until(ctx, t, 5*time.Minute, "DatastoreReady=True over a cluster on record", func(ctx context.Context) error {
				if _, err := conditionAt(ctx, k8s, key, lodiav1alpha1.ConditionDatastoreReady, metav1.ConditionTrue, lodiav1alpha1.ReasonReady); err != nil {
					return err
				}
				set := &appsv1.StatefulSet{}
				if err := k8s.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: contract.EtcdName(key.Name)}, set); err != nil {
					return err
				}
				_, err := etcdAtRest(set, 1)
				return err
			})
			member := &corev1.Pod{}
			if err := k8s.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: contract.EtcdPodName(key.Name, 0)}, member); err != nil {
				t.Fatal(err)
			}
			for _, ip := range member.Status.PodIPs {
				if address, err := netip.ParseAddr(ip.IP); err != nil || !address.Is6() {
					t.Errorf("pod %s has the address %s, so the management cluster is not of IPv6 alone", member.Name, ip.IP)
				}
			}
			return ctx
		}).
		Assess("kube-apiserver starts once its etcd has answered, and serves", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			until(ctx, t, 5*time.Minute, "the API server's pod runs and is ready", func(ctx context.Context) error {
				pods, err := listAPIServerPods(ctx, k8s, key)
				if err != nil {
					return err
				}
				if len(pods) != 1 {
					return fmt.Errorf("%d API server pods, want 1", len(pods))
				}
				return running(&pods[0])
			})
			return ctx
		}).
		Assess("the tenant is Ready", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			until(ctx, t, 5*time.Minute, "Ready=True", func(ctx context.Context) error {
				return controlPlaneReady(ctx, k8s, key, &lodiav1alpha1.ControlPlane{})
			})
			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			closeTenant(ctx, t, k8s, key, class)
			return ctx
		}).
		Feature()
	testenv.Test(t, f)
}
