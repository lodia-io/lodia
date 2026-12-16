// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package rehearsal

import (
	"bytes"
	"errors"
	"flag"
	"os"
	"path/filepath"
	"testing"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/yaml"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/etcddruid/druidtest"
)

var updateGolden = flag.Bool("update", false, "rewrite the golden files in testdata")

func TestTheJobIsPinned(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := errors.Join(clientgoscheme.AddToScheme(scheme), druidv1alpha1.AddToScheme(scheme)); err != nil {
		t.Fatal(err)
	}
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a", UID: "5e1f7c3a-0000-4000-8000-000000000001"}}
	backup := &lodiav1alpha1.Backup{ObjectMeta: metav1.ObjectMeta{Name: "dev-1", Namespace: "team-a", UID: "5e1f7c3a-0000-4000-8000-0000000000b1"}}
	for name, c := range map[string]struct {
		provider, endpoint string
		database           *int64
		limitsOnly, live   bool
	}{
		"s3":     {provider: "S3", endpoint: "https://s3.example.test", database: new(int64(734003200))},
		"gcs":    {provider: "GCS"},
		"limits": {provider: "GCS", database: new(int64(734003200)), limitsOnly: true},
		"live":   {provider: "GCS", database: new(int64(734003200)), live: true},
	} {
		etcd := &druidv1alpha1.Etcd{
			ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd", Namespace: "team-a"},
			Spec: druidv1alpha1.EtcdSpec{
				Etcd: druidv1alpha1.EtcdConfig{ClientUrlTLS: &druidv1alpha1.TLSConfig{
					TLSCASecretRef:     druidv1alpha1.SecretReference{SecretReference: corev1.SecretReference{Name: "dev-etcd-ca-2"}, DataKey: new("bundle.crt")},
					ServerTLSSecretRef: corev1.SecretReference{Name: "dev-etcd-server-2"},
					ClientTLSSecretRef: corev1.SecretReference{Name: "dev-etcd-client-2"},
				}, Quota: new(resource.MustParse("4Gi")), Resources: &corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("50m"), corev1.ResourceMemory: resource.MustParse("128Mi")},
					Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("8Gi"), corev1.ResourceEphemeralStorage: resource.MustParse("20Gi")},
				}},
				Backup: druidv1alpha1.BackupSpec{
					Store: &druidv1alpha1.StoreSpec{
						Provider: new(druidv1alpha1.StorageProvider(c.provider)), Container: new("backups"), Prefix: "lodia/ns-uid/controlplanes/" + string(cp.UID),
						SecretRef: &corev1.SecretReference{Name: "dev-etcd-backup"},
					},
					Resources: &corev1.ResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("50m"), corev1.ResourceMemory: resource.MustParse("128Mi"), corev1.ResourceEphemeralStorage: resource.MustParse("1Gi")},
						Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("8Gi")},
					},
				},
				SchedulingConstraints: druidv1alpha1.SchedulingConstraints{
					Tolerations: []corev1.Toleration{{Key: "lodia.io/control-planes", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule}},
					Affinity: &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
						NodeSelectorTerms: []corev1.NodeSelectorTerm{{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "pool", Operator: corev1.NodeSelectorOpIn, Values: []string{"control-planes"}}}}},
					}}},
				},
			},
		}
		if c.endpoint != "" {
			etcd.Spec.Backup.Store.EndpointOverride = new(c.endpoint)
		}
		if c.limitsOnly {
			etcd.Spec.Etcd.Resources.Requests = nil
		}
		reader := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&corev1.Pod{}).WithObjects(etcd).Build()
		if err := druidtest.RunMembers(t.Context(), reader, etcd, true); err != nil {
			t.Fatal(err)
		}
		sidecar, err := (&etcddruid.Engine{}).Sidecar(t.Context(), reader, cp)
		if err != nil || sidecar == nil {
			t.Fatalf("%s: the sidecar is %+v, %v", name, sidecar, err)
		}
		restore := Restore{
			Name: "backup-" + string(backup.UID), Namespace: "team-a", ControlPlane: cp.Name,
			Owner:         *metav1.NewControllerRef(backup, lodiav1alpha1.GroupVersion.WithKind("Backup")),
			OperatorImage: "ghcr.io/lodia-io/lodia:test",
			Sidecar:       sidecar,
			Place:         lodiav1alpha1.SnapshotLocation{Provider: lodiav1alpha1.StoreProvider(c.provider), Endpoint: c.endpoint, Bucket: "backups", Prefix: "lodia/ns-uid/backups/" + string(backup.UID)},
			MarkKey:       contract.BackupSealKey(backup.UID), MarkValue: string(backup.UID),
			Database: c.database,
		}
		if c.live {
			store, err := (&etcddruid.Engine{}).Get(t.Context(), reader, cp)
			if err != nil {
				t.Fatal(err)
			}
			if restore.Live, err = store.Client(); err != nil {
				t.Fatal(err)
			}
			restore.Name, restore.Owner = "dev-rehearsal-29706480", *metav1.NewControllerRef(cp, lodiav1alpha1.GroupVersion.WithKind("ControlPlane"))
			restore.Place.Prefix = etcd.Spec.Backup.Store.Prefix
			restore.MarkKey, restore.MarkValue = contract.RehearsalMarkKey, ""
		}
		job := restore.Job()
		rendered, err := yaml.Marshal(job)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join("testdata", "job-"+name+".yaml")
		if *updateGolden {
			if err := os.WriteFile(path, rendered, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		want, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(rendered, want) {
			t.Errorf("the Job of %s differs from %s; run with -update and read the diff:\n%s", name, path, rendered)
		}
	}
}
