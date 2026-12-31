// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build e2e && restore

package e2e

import (
	"context"
	"fmt"
	"strconv"
	"testing"
	"time"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
)

const (
	compactionClass      = "e2e-compaction"
	compactionTenant     = "team-compaction"
	compactionFieldOwner = "lodia-e2e-compaction"
	compactionThreshold  = 100
)

func TestSnapshotCompaction(t *testing.T) {
	var k8s client.WithWatch
	key := client.ObjectKey{Namespace: compactionTenant, Name: "compacted"}
	etcd := metav1.ObjectMeta{Namespace: key.Namespace, Name: contract.EtcdName(key.Name)}
	f := features.New("a snapshot compaction Job reaches the store and the management API through its NetworkPolicy").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			k8s = newClient(t, cfg)
			plainStore.start(ctx, t, k8s)
			full := time.Now().UTC().Add(12 * time.Hour)
			create(ctx, t, k8s, &lodiav1alpha1.DatastoreClass{
				ObjectMeta: metav1.ObjectMeta{Name: compactionClass},
				Spec: lodiav1alpha1.DatastoreClassSpec{
					Storage: lodiav1alpha1.EtcdStorage{Size: resource.MustParse("16Gi"), ReclaimPolicy: "Delete"},
					Backup: lodiav1alpha1.EtcdBackup{
						Store: lodiav1alpha1.BackupStore{
							Provider: "S3", Bucket: s3Bucket, Prefix: "compaction", Endpoint: plainStore.endpoint(),
							SecretRef: lodiav1alpha1.SecretReference{Name: plainStore.secret, Namespace: operatorNamespace},
						},
						FullSnapshotSchedule:       lodiav1alpha1.CronSchedule(fmt.Sprintf("%d %d * * *", full.Minute(), full.Hour())),
						DeltaSnapshotPeriodSeconds: new(int32(10)),
					},
				},
			})
			create(ctx, t, k8s, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: key.Namespace}})
			spec := restoreSpec(t, lodiav1alpha1.RestoreFrom{})
			spec.DatastoreClassName = compactionClass
			create(ctx, t, k8s, &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace}, Spec: spec})
			until(ctx, t, 5*time.Minute, "Ready=True", func(ctx context.Context) error {
				return controlPlaneReady(ctx, k8s, key, &lodiav1alpha1.ControlPlane{})
			})
			return ctx
		}).
		Assess("the compaction Job's pod is the one its NetworkPolicy selects, it succeeds, and the full snapshot reaches the last delta's revision", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			policy := &networkingv1.NetworkPolicy{}
			if err := k8s.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: key.Name + "-etcd-compaction"}, policy); err != nil {
				t.Fatal(err)
			}
			selector, err := metav1.LabelSelectorAsSelector(&policy.Spec.PodSelector)
			if err != nil {
				t.Fatal(err)
			}
			job := druidv1alpha1.GetCompactionJobName(etcd)
			pods, err := k8s.Watch(ctx, &corev1.PodList{}, client.InNamespace(key.Namespace), client.MatchingLabels{batchv1.JobNameLabel: job})
			if err != nil {
				t.Fatal(err)
			}
			defer pods.Stop()

			var delta int64
			until(ctx, t, time.Minute, "the delta snapshot Lease holds a revision", func(ctx context.Context) error {
				var err error
				delta, err = snapshotLease(ctx, k8s, key.Namespace, druidv1alpha1.GetDeltaSnapshotLeaseName(etcd))
				return err
			})
			threshold := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": druidv1alpha1.SchemeGroupVersion.String(), "kind": "Etcd",
				"metadata": map[string]any{"name": etcd.Name, "namespace": etcd.Namespace},
				"spec":     map[string]any{"backup": map[string]any{"snapshotCompaction": map[string]any{"eventsThreshold": int64(compactionThreshold)}}},
			}}
			if err := k8s.Apply(ctx, client.ApplyConfigurationFromUnstructured(threshold), client.FieldOwner(compactionFieldOwner)); err != nil {
				t.Fatal(err)
			}
			access := openTenant(ctx, t, k8s, key)
			for i := range 2 * compactionThreshold {
				create(ctx, t, access.client, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceDefault, Name: "compacted-" + strconv.Itoa(i)}})
			}

			tick := time.NewTicker(2 * time.Second)
			defer tick.Stop()
			deadline := time.After(5 * time.Minute)
		watching:
			for {
				select {
				case event, ok := <-pods.ResultChan():
					if !ok {
						t.Fatal("the watch of the compaction Job's pods ended")
					}
					pod, isPod := event.Object.(*corev1.Pod)
					if !isPod || event.Type == watch.Deleted {
						continue
					}
					if !selector.Matches(labels.Set(pod.Labels)) {
						t.Errorf("NetworkPolicy %s selects %s, which does not match pod %s of the compaction Job: %v", policy.Name, selector, pod.Name, pod.Labels)
					}
					t.Logf("pod %s of the compaction Job, labelled %v, is %s", pod.Name, pod.Labels, pod.Status.Phase)
					break watching
				case <-tick.C:
					if err := gone(k8s.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: job}, &batchv1.Job{})); err != nil {
						continue
					}
					revision, err := snapshotLease(ctx, k8s, key.Namespace, druidv1alpha1.GetDeltaSnapshotLeaseName(etcd))
					if err != nil {
						continue
					}
					if err := gone(k8s.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: job}, &batchv1.Job{})); err == nil {
						delta = revision
					}
				case <-deadline:
					t.Fatalf("no pod of the compaction Job %s within 5m; the delta snapshot Lease last named revision %d", job, delta)
				}
			}

			until(ctx, t, 5*time.Minute, "the Etcd's LastSnapshotCompactionSucceeded is True", func(ctx context.Context) error {
				current := &druidv1alpha1.Etcd{}
				if err := k8s.Get(ctx, client.ObjectKey{Namespace: etcd.Namespace, Name: etcd.Name}, current); err != nil {
					return err
				}
				for _, c := range current.Status.Conditions {
					if c.Type == druidv1alpha1.ConditionTypeLastSnapshotCompactionSucceeded && c.Status == druidv1alpha1.ConditionTrue {
						return nil
					}
				}
				return fmt.Errorf("conditions %+v", current.Status.Conditions)
			})
			until(ctx, t, 2*time.Minute, fmt.Sprintf("the full snapshot Lease reaches revision %d", delta), func(ctx context.Context) error {
				full, err := snapshotLease(ctx, k8s, key.Namespace, druidv1alpha1.GetFullSnapshotLeaseName(etcd))
				if err != nil {
					return err
				}
				if full < delta {
					return fmt.Errorf("the full snapshot Lease names revision %d", full)
				}
				return nil
			})
			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			if k8s != nil {
				if err := client.IgnoreNotFound(deleteControlPlane(ctx, k8s, key)); err != nil {
					t.Error(err)
				}
			}
			closeStoreTenant(ctx, t, k8s, key, compactionClass)
			return ctx
		}).
		Feature()
	testenv.Test(t, f)
}
