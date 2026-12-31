// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build e2e && restore

package e2e

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
)

const (
	snapshotsClass          = "e2e-snapshots"
	snapshotsVersionedClass = "e2e-snapshots-versioned"
	snapshotsTenant         = "team-snapshots"
	snapshotsNamespaced     = "team-snapshots-namespace"
	snapshotsVersioned      = "team-snapshots-versioned"
)

var versionedStore = s3Store{namespace: "lodia-e2e-s3-versioned", secret: "e2e-s3-versioned", versioned: true}

type doomedTenant struct {
	key    client.ObjectKey
	prefix string
}

func TestDeletedTenantSnapshots(t *testing.T) {
	var (
		k8s     client.Client
		logs    kubernetes.Interface
		tenants []*doomedTenant
		backup  *lodiav1alpha1.Backup
	)
	background := client.ObjectKey{Namespace: snapshotsTenant, Name: "background"}
	foreground := client.ObjectKey{Namespace: snapshotsTenant, Name: "foreground"}
	namespaced := client.ObjectKey{Namespace: snapshotsNamespaced, Name: "namespaced"}
	versioned := client.ObjectKey{Namespace: snapshotsVersioned, Name: "versioned"}
	f := features.New("a deleted tenant's snapshots and a deleted Backup's copy are gone from the store").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			k8s = newClient(t, cfg)
			logs = kubernetes.NewForConfigOrDie(cfg.Client().RESTConfig())
			plainStore.start(ctx, t, k8s)
			versionedStore.start(ctx, t, k8s)
			for class, store := range map[string]lodiav1alpha1.BackupStore{
				snapshotsClass:          {Provider: "S3", Bucket: s3Bucket, Prefix: "snapshots", Endpoint: plainStore.endpoint(), SecretRef: lodiav1alpha1.SecretReference{Name: plainStore.secret, Namespace: operatorNamespace}},
				snapshotsVersionedClass: {Provider: "S3", Bucket: s3Bucket, Prefix: "versioned", Endpoint: versionedStore.endpoint(), SecretRef: lodiav1alpha1.SecretReference{Name: versionedStore.secret, Namespace: operatorNamespace}},
			} {
				create(ctx, t, k8s, &lodiav1alpha1.DatastoreClass{
					ObjectMeta: metav1.ObjectMeta{Name: class},
					Spec: lodiav1alpha1.DatastoreClassSpec{
						Storage: lodiav1alpha1.EtcdStorage{Size: resource.MustParse("16Gi"), ReclaimPolicy: "Delete"},
						Backup:  lodiav1alpha1.EtcdBackup{Store: store, DeltaSnapshotPeriodSeconds: new(int32(10))},
					},
				})
			}
			for _, ns := range []string{snapshotsTenant, snapshotsNamespaced, snapshotsVersioned} {
				create(ctx, t, k8s, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}})
			}
			for key, class := range map[client.ObjectKey]string{background: snapshotsClass, foreground: snapshotsClass, namespaced: snapshotsClass, versioned: snapshotsVersionedClass} {
				spec := restoreSpec(t, lodiav1alpha1.RestoreFrom{})
				spec.DatastoreClassName = class
				create(ctx, t, k8s, &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace}, Spec: spec})
			}
			return ctx
		}).
		Assess("1. each tenant's snapshots are in its prefix", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			for _, key := range []client.ObjectKey{background, foreground, namespaced, versioned} {
				prefix := snapshotsOf(ctx, t, k8s, key)
				tenants = append(tenants, &doomedTenant{key: key, prefix: prefix})
			}
			for _, tenant := range tenants[:3] {
				if keys := listed(ctx, t, k8s, logs, plainStore, "list-objects-v2", tenant.prefix, "Contents[].Key"); len(keys) == 0 {
					t.Fatalf("nothing is under %s before %s is deleted", tenant.prefix, tenant.key)
				}
			}
			return ctx
		}).
		Assess("2. a Backup deleted with its confirmation takes its copy with it", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			backup = &lodiav1alpha1.Backup{
				ObjectMeta: metav1.ObjectMeta{Name: background.Name + "-1", Namespace: background.Namespace},
				Spec:       lodiav1alpha1.BackupSpec{ControlPlaneRef: lodiav1alpha1.LocalReference{Name: background.Name}},
			}
			create(ctx, t, k8s, backup)
			until(ctx, t, 5*time.Minute, "the Backup is Ready, Completed", func(ctx context.Context) error {
				if err := k8s.Get(ctx, client.ObjectKeyFromObject(backup), backup); err != nil {
					return err
				}
				if c := meta.FindStatusCondition(backup.Status.Conditions, lodiav1alpha1.ConditionReady); c == nil || c.Status != metav1.ConditionTrue || c.Reason != lodiav1alpha1.ReasonCompleted {
					return fmt.Errorf("Ready is %+v", c)
				}
				return nil
			})
			prefix := backup.Status.Snapshots.Prefix
			if keys := listed(ctx, t, k8s, logs, plainStore, "list-objects-v2", prefix, "Contents[].Key"); len(keys) == 0 {
				t.Fatalf("nothing is under %s, the Backup's copy", prefix)
			}
			deleteBackup(ctx, t, k8s, client.ObjectKeyFromObject(backup))
			until(ctx, t, 3*time.Minute, "Backup "+backup.Name+" is gone", func(ctx context.Context) error {
				return gone(k8s.Get(ctx, client.ObjectKeyFromObject(backup), &lodiav1alpha1.Backup{}))
			})
			emptied(ctx, t, k8s, logs, plainStore, prefix)
			return ctx
		}).
		Assess("3. a tenant deleted in the background, one in the foreground and one through its namespace leave their prefixes empty", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			confirmed := func(ctx context.Context, t *testing.T, key client.ObjectKey, opts ...client.DeleteOption) {
				t.Helper()
				cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name}}
				confirm := client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"annotations":{"`+lodiav1alpha1.DeletionConfirmedAnnotation+`":"true"}}}`))
				if err := k8s.Patch(ctx, cp, confirm); err != nil {
					t.Fatal(err)
				}
				if err := k8s.Delete(ctx, cp, opts...); err != nil {
					t.Fatal(err)
				}
			}
			confirmed(ctx, t, background)
			confirmed(ctx, t, foreground, client.PropagationPolicy(metav1.DeletePropagationForeground))
			if err := k8s.Delete(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: snapshotsNamespaced}}); err != nil {
				t.Fatal(err)
			}
			for _, key := range []client.ObjectKey{background, foreground, namespaced} {
				until(ctx, t, 5*time.Minute, "ControlPlane "+key.String()+" is gone", func(ctx context.Context) error {
					return gone(k8s.Get(ctx, key, &lodiav1alpha1.ControlPlane{}))
				})
			}
			for _, tenant := range tenants[:3] {
				emptied(ctx, t, k8s, logs, plainStore, tenant.prefix)
			}
			return ctx
		}).
		Assess("4. on a versioned bucket every version, delete marker and upload under the prefix goes", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			tenant := tenants[3]
			planted := tenant.prefix + "/planted"
			for _, args := range [][]string{
				{"put-object", "--bucket", s3Bucket, "--key", planted + "/twice"},
				{"put-object", "--bucket", s3Bucket, "--key", planted + "/twice"},
				{"put-object", "--bucket", s3Bucket, "--key", planted + "/marked"},
				{"delete-object", "--bucket", s3Bucket, "--key", planted + "/marked"},
				{"create-multipart-upload", "--bucket", s3Bucket, "--key", planted + "/upload"},
			} {
				versionedStore.awsOutput(ctx, t, k8s, logs, "plant-"+random(t, 4), append([]string{"s3api"}, args...)...)
			}
			versions := listed(ctx, t, k8s, logs, versionedStore, "list-object-versions", tenant.prefix, "Versions[].Key")
			markers := listed(ctx, t, k8s, logs, versionedStore, "list-object-versions", tenant.prefix, "DeleteMarkers[].Key")
			uploads := listed(ctx, t, k8s, logs, versionedStore, "list-multipart-uploads", tenant.prefix, "Uploads[].Key")
			if count(versions, planted+"/twice") != 2 || count(markers, planted+"/marked") != 1 || count(uploads, planted+"/upload") != 1 {
				t.Fatalf("the planted versions are %v, the markers %v and the uploads %v under %s", versions, markers, uploads, tenant.prefix)
			}
			cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: versioned.Namespace, Name: versioned.Name}}
			if err := k8s.Patch(ctx, cp, client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"annotations":{"`+lodiav1alpha1.DeletionConfirmedAnnotation+`":"true"}}}`))); err != nil {
				t.Fatal(err)
			}
			if err := k8s.Delete(ctx, cp); err != nil {
				t.Fatal(err)
			}
			until(ctx, t, 5*time.Minute, "ControlPlane "+versioned.String()+" is gone", func(ctx context.Context) error {
				return gone(k8s.Get(ctx, versioned, &lodiav1alpha1.ControlPlane{}))
			})
			emptied(ctx, t, k8s, logs, versionedStore, tenant.prefix)
			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			if k8s == nil {
				return ctx
			}
			namespacesGone(ctx, t, k8s, snapshotsTenant, snapshotsNamespaced, snapshotsVersioned)
			for _, obj := range []client.Object{
				&lodiav1alpha1.DatastoreClass{ObjectMeta: metav1.ObjectMeta{Name: snapshotsClass}},
				&lodiav1alpha1.DatastoreClass{ObjectMeta: metav1.ObjectMeta{Name: snapshotsVersionedClass}},
			} {
				if err := client.IgnoreNotFound(k8s.Delete(ctx, obj)); err != nil {
					t.Error(err)
				}
			}
			plainStore.stop(ctx, t, k8s)
			versionedStore.stop(ctx, t, k8s)
			return ctx
		}).
		Feature()
	testenv.Test(t, f)
}

func snapshotsOf(ctx context.Context, t *testing.T, k8s client.Client, key client.ObjectKey) string {
	t.Helper()
	var prefix string
	until(ctx, t, 6*time.Minute, "ControlPlane "+key.String()+" has status.snapshots and a full snapshot", func(ctx context.Context) error {
		cp := &lodiav1alpha1.ControlPlane{}
		if err := k8s.Get(ctx, key, cp); err != nil {
			return err
		}
		if prefix = cp.Status.Snapshots.Prefix; prefix == "" {
			return fmt.Errorf("no status.snapshots")
		}
		_, err := snapshotLease(ctx, k8s, key.Namespace, druidv1alpha1.GetFullSnapshotLeaseName(metav1.ObjectMeta{Name: contract.EtcdName(key.Name)}))
		return err
	})
	return prefix
}

func listed(ctx context.Context, t *testing.T, k8s client.Client, logs kubernetes.Interface, store s3Store, operation, prefix, query string) []string {
	t.Helper()
	out := store.awsOutput(ctx, t, k8s, logs, "list-"+random(t, 4), "s3api", operation, "--bucket", s3Bucket, "--prefix", prefix+"/", "--query", query, "--output", "text")
	var keys []string
	for key := range strings.FieldsSeq(string(out)) {
		if key != "None" {
			keys = append(keys, key)
		}
	}
	return keys
}

func emptied(ctx context.Context, t *testing.T, k8s client.Client, logs kubernetes.Interface, store s3Store, prefix string) {
	t.Helper()
	lists := [][2]string{{"list-objects-v2", "Contents[].Key"}, {"list-multipart-uploads", "Uploads[].Key"}}
	if store.versioned {
		lists = [][2]string{{"list-object-versions", "Versions[].Key"}, {"list-object-versions", "DeleteMarkers[].Key"}, {"list-multipart-uploads", "Uploads[].Key"}}
	}
	for _, list := range lists {
		if keys := listed(ctx, t, k8s, logs, store, list[0], prefix, list[1]); len(keys) > 0 {
			t.Errorf("%s %s finds %v under %s/", list[0], list[1], keys, prefix)
		}
	}
}

func count(keys []string, key string) int {
	n := 0
	for _, k := range keys {
		if k == key {
			n++
		}
	}
	return n
}
