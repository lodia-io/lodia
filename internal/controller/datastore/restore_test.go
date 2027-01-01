// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/controller/controlplane"
)

var errUnanswered = errors.New("injected: the etcd did not answer")

func operatorBy(c client.Client, clk clock.PassiveClock) *controlplane.Reconciler {
	r := builder(c, apiReader, revision)
	r.Datastore.Clock = clk
	return r
}

const (
	restoredCP = "b"
	backupName = "a-1"
)

type restore struct {
	ns     string
	backup *lodiav1alpha1.Backup
}

type restoreSetup struct {
	class        func(*lodiav1alpha1.DatastoreClass)
	backup       func(*lodiav1alpha1.Backup)
	noBackup     bool
	controlPlane func(*lodiav1alpha1.ControlPlane)
}

func newRestore(t *testing.T, setup restoreSetup) *restore {
	t.Helper()
	r := &restore{ns: namespace(t)}
	create(t, credentials(r.ns))
	class := fullClass(r.ns, r.ns)
	if setup.class != nil {
		setup.class(class)
	}
	createClass(t, class)
	if !setup.noBackup {
		r.backup = sealedBackup(t, r.ns, backupName, lodiav1alpha1.UIDReference{Name: "src", UID: "5e1f7c3a-0000-4000-8000-000000000001"}, setup.backup)
	}
	cp := controlPlane(r.ns, restoredCP, r.ns)
	cp.Spec.RestoreFrom = lodiav1alpha1.RestoreFrom{BackupRef: lodiav1alpha1.LocalReference{Name: backupName}}
	if setup.controlPlane != nil {
		setup.controlPlane(cp)
	}
	create(t, cp)
	plantGeneration(t, r.ns, restoredCP)
	return r
}

func sealedBackup(t *testing.T, ns, name string, source lodiav1alpha1.UIDReference, edit func(*lodiav1alpha1.Backup)) *lodiav1alpha1.Backup {
	t.Helper()
	backup := &lodiav1alpha1.Backup{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec:       lodiav1alpha1.BackupSpec{ControlPlaneRef: lodiav1alpha1.LocalReference{Name: source.Name}},
	}
	create(t, backup)
	now := metav1.Now()
	prefix := "prod/" + string(namespaceUID(t, ns)) + "/backups/" + string(backup.UID)
	status := lodiav1alpha1.BackupStatus{
		Conditions: []metav1.Condition{{
			Type: lodiav1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonCompleted,
			Message: "sealed at revision 5 and copied to lodia-backups/" + prefix, LastTransitionTime: now, ObservedGeneration: backup.Generation,
		}},
		SourceRef:         source,
		KubernetesVersion: "v1.38.1",
		Networking:        lodiav1alpha1.Networking{ServiceCIDRs: []lodiav1alpha1.CIDR{"10.96.0.0/16"}, PodCIDRs: []lodiav1alpha1.CIDR{"10.244.0.0/16"}, ClusterDomain: "cluster.local"},
		Snapshots: lodiav1alpha1.BackupSnapshotLocation{
			SnapshotLocation: lodiav1alpha1.SnapshotLocation{Provider: "S3", Endpoint: "https://s3.example.test", Bucket: "lodia-backups", Prefix: prefix, DatastoreClassName: ns},
			FromSecret:       &lodiav1alpha1.StoreSecretFields{Region: new("eu-central-1")},
		},
		QuotaBackendBytes: new(resource.MustParse("2Gi")),
		StartTime:         &now,
		CompletionTime:    &now,
	}
	backup.Annotations = map[string]string{lodiav1alpha1.SealedUIDAnnotation: string(backup.UID)}
	backup.Status = status
	if edit != nil {
		edit(backup)
	}
	status = backup.Status
	if err := k8s.Update(t.Context(), backup); err != nil {
		t.Fatal(err)
	}
	backup.Status = status
	if err := k8s.Status().Update(t.Context(), backup); err != nil {
		t.Fatal(err)
	}
	return backup
}

func readyAs(status metav1.ConditionStatus, reason, message string) func(*lodiav1alpha1.Backup) {
	return func(b *lodiav1alpha1.Backup) {
		b.Status.Conditions[0].Status, b.Status.Conditions[0].Reason, b.Status.Conditions[0].Message = status, reason, message
	}
}

func (r *restore) controlPlane(t *testing.T) *lodiav1alpha1.ControlPlane {
	t.Helper()
	return getControlPlane(t, r.ns, restoredCP)
}

func (r *restore) noEtcd(t *testing.T) {
	t.Helper()
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: r.ns, Name: restoredCP + "-etcd"}, &druidv1alpha1.Etcd{}); !apierrors.IsNotFound(err) {
		t.Errorf("want no Etcd, got %v", err)
	}
}

type replacing struct {
	client.WithWatch
	t        *testing.T
	kind     client.Object
	replaced types.UID
}

func (r *replacing) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	if reflect.TypeOf(obj) == reflect.TypeOf(r.kind) && r.replaced == "" {
		fresh := obj.DeepCopyObject().(client.Object)
		fresh.SetResourceVersion("")
		fresh.SetUID("")
		fresh.SetManagedFields(nil)
		if err := k8s.Delete(ctx, obj); err != nil {
			r.t.Fatal(err)
		}
		if err := k8s.Create(ctx, fresh); err != nil {
			r.t.Fatal(err)
		}
		r.replaced = fresh.GetUID()
	}
	return r.WithWatch.Delete(ctx, obj, opts...)
}

func owned(t *testing.T, obj client.Object, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	want := []metav1.OwnerReference{{APIVersion: "lodia.io/v1alpha1", Kind: "ControlPlane", Name: cp.Name, UID: cp.UID, Controller: new(true), BlockOwnerDeletion: new(true)}}
	if !reflect.DeepEqual(obj.GetOwnerReferences(), want) {
		t.Errorf("%s has ownerReferences %+v, want %+v", obj.GetName(), obj.GetOwnerReferences(), want)
	}
	if want := map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name}; !reflect.DeepEqual(obj.GetLabels(), want) {
		t.Errorf("%s has labels %v, want %v", obj.GetName(), obj.GetLabels(), want)
	}
}

func TestNoBackupStartsAnEtcd(t *testing.T) {
	t.Parallel()
	const noStore = "has no backup store, while Backup a-1 was sealed in S3 https://s3.example.test lodia-backups/prod/"
	for _, c := range []struct {
		name            string
		setup           restoreSetup
		reason, message string
	}{
		{"absent", restoreSetup{noBackup: true}, lodiav1alpha1.ReasonBackupNotFound, "no Backup a-1"},
		{"no Ready", restoreSetup{backup: func(b *lodiav1alpha1.Backup) { b.Status.Conditions = nil }}, lodiav1alpha1.ReasonWaitingForBackup, "Backup a-1 has no Ready yet"},
		{"in progress", restoreSetup{backup: readyAs(metav1.ConditionUnknown, lodiav1alpha1.ReasonCopying, "EtcdCopyBackupsTask backup-x copies")},
			lodiav1alpha1.ReasonWaitingForBackup, "Backup a-1 is Copying: EtcdCopyBackupsTask backup-x copies"},
		{"waiting for its source", restoreSetup{backup: readyAs(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore, "DatastoreReady of src is False")},
			lodiav1alpha1.ReasonWaitingForBackup, "Backup a-1 is WaitingForDatastore: DatastoreReady of src is False"},
		{"its source not created yet", restoreSetup{backup: func(b *lodiav1alpha1.Backup) {
			readyAs(metav1.ConditionFalse, lodiav1alpha1.ReasonControlPlaneNotFound, "no ControlPlane src")(b)
			b.Status.StartTime = nil
		}}, lodiav1alpha1.ReasonWaitingForBackup, "Backup a-1 is ControlPlaneNotFound: no ControlPlane src"},
		{"its source gone", restoreSetup{backup: readyAs(metav1.ConditionFalse, lodiav1alpha1.ReasonControlPlaneNotFound, "no ControlPlane src")},
			lodiav1alpha1.ReasonRestoreFailed, "Backup a-1 is ControlPlaneNotFound: no ControlPlane src; create the ControlPlane again from another Backup"},
		{"failed", restoreSetup{backup: readyAs(metav1.ConditionFalse, lodiav1alpha1.ReasonFailed, "the copy failed: denied; create another Backup")},
			lodiav1alpha1.ReasonRestoreFailed, "Backup a-1 is Failed: the copy failed: denied; create the ControlPlane again from another Backup"},
		{"no store", restoreSetup{backup: readyAs(metav1.ConditionFalse, lodiav1alpha1.ReasonNoBackupStore, "no store")},
			lodiav1alpha1.ReasonRestoreFailed, "Backup a-1 is NoBackupStore: no store; create the ControlPlane again from another Backup"},
		{"seal lost", restoreSetup{backup: readyAs(metav1.ConditionFalse, lodiav1alpha1.ReasonSealLost, "sealed as x")},
			lodiav1alpha1.ReasonRestoreFailed, "Backup a-1 is SealLost: sealed as x; create the ControlPlane again from another Backup"},
		{"keys controlled elsewhere", restoreSetup{backup: readyAs(metav1.ConditionFalse, lodiav1alpha1.ReasonObjectsControlledElsewhere, "Secret a-1.encryption-config is another's: delete it if nobody needs it")},
			lodiav1alpha1.ReasonRestoreFailed, "Backup a-1 is ObjectsControlledElsewhere: Secret a-1.encryption-config is another's: delete it if nobody needs it"},
		{"completed, not marked", restoreSetup{backup: func(b *lodiav1alpha1.Backup) { b.Annotations = nil }},
			lodiav1alpha1.ReasonWaitingForBackup, "Backup a-1 is Completed, and its lodia.io/sealed-uid does not name its UID yet"},
		{"completed, marked with another UID", restoreSetup{backup: func(b *lodiav1alpha1.Backup) {
			b.Annotations[lodiav1alpha1.SealedUIDAnnotation] = "5e1f7c3a-0000-4000-8000-0000000000ff"
		}}, lodiav1alpha1.ReasonWaitingForBackup, "Backup a-1 is Completed, and its lodia.io/sealed-uid does not name its UID yet"},
		{"another minor", restoreSetup{controlPlane: func(cp *lodiav1alpha1.ControlPlane) { cp.Spec.Version = "v1.37.4" }},
			lodiav1alpha1.ReasonBackupIncompatible, `Backup a-1 was taken at Kubernetes "v1.38.1", and spec.version v1.37.4 is of another minor: create the ControlPlane again at the Backup's`},
		{"service ranges", restoreSetup{controlPlane: func(cp *lodiav1alpha1.ControlPlane) {
			cp.Spec.Networking.ServiceCIDRs = []lodiav1alpha1.CIDR{"10.97.0.0/16"}
		}},
			lodiav1alpha1.ReasonBackupIncompatible, "spec.networking.serviceCIDRs is [10.97.0.0/16], and Backup a-1 was taken of a network with [10.96.0.0/16]: create the ControlPlane again with that"},
		{"pod ranges", restoreSetup{controlPlane: func(cp *lodiav1alpha1.ControlPlane) {
			cp.Spec.Networking.PodCIDRs = []lodiav1alpha1.CIDR{"10.245.0.0/16"}
		}},
			lodiav1alpha1.ReasonBackupIncompatible, "spec.networking.podCIDRs is [10.245.0.0/16], and Backup a-1 was taken of a network with [10.244.0.0/16]: create the ControlPlane again with that"},
		{"cluster domain", restoreSetup{controlPlane: func(cp *lodiav1alpha1.ControlPlane) { cp.Spec.Networking.ClusterDomain = "tenant.local" }},
			lodiav1alpha1.ReasonBackupIncompatible, "spec.networking.clusterDomain is tenant.local, and Backup a-1 was taken of a network with cluster.local: create the ControlPlane again with that"},
		{"a smaller quota", restoreSetup{backup: func(b *lodiav1alpha1.Backup) { b.Status.QuotaBackendBytes = new(resource.MustParse("4Gi")) }},
			lodiav1alpha1.ReasonBackupIncompatible, "Backup a-1 comes from an etcd with quota 4Gi; this ControlPlane's class gives 2Gi: create the ControlPlane again with a DatastoreClass of at least 4Gi"},
		{"another patch of the minor", restoreSetup{controlPlane: func(cp *lodiav1alpha1.ControlPlane) { cp.Spec.Version = "v1.38.2" }},
			lodiav1alpha1.ReasonRestoreFailed, noStore},
		{"sealed and compatible, a store in the class", restoreSetup{}, lodiav1alpha1.ReasonRestoreFailed, noStore},
		{"sealed and compatible, no store in the class", restoreSetup{class: func(c *lodiav1alpha1.DatastoreClass) { c.Spec.Backup = lodiav1alpha1.EtcdBackup{} }},
			lodiav1alpha1.ReasonRestoreFailed, noStore},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newRestore(t, c.setup)
			waitCondition(t, r.ns, restoredCP, metav1.ConditionFalse, c.reason, c.message)
			r.noEtcd(t)
		})
	}

	t.Run("sealed later", func(t *testing.T) {
		r := newRestore(t, restoreSetup{backup: readyAs(metav1.ConditionUnknown, lodiav1alpha1.ReasonCopying, "copying")})
		waitCondition(t, r.ns, restoredCP, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForBackup, "Backup a-1 is Copying: copying")
		b := getBackup(t, r.ns, backupName)
		readyAs(metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted, "sealed")(b)
		if err := k8s.Status().Update(t.Context(), b); err != nil {
			t.Fatal(err)
		}
		waitCondition(t, r.ns, restoredCP, metav1.ConditionFalse, lodiav1alpha1.ReasonRestoreFailed, noStore)
		r.noEtcd(t)
	})
}

func TestNoEtcdStartsWhileItsBackupCannotBeRead(t *testing.T) {
	t.Parallel()
	r := newRestore(t, restoreSetup{})
	waitCondition(t, r.ns, restoredCP, metav1.ConditionFalse, lodiav1alpha1.ReasonRestoreFailed, "has no backup store")
	takeAway(t, r.ns, restoredCP)
	injected := errors.New("injected: the API server did not answer")
	failing := interceptor.NewClient(k8s, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*lodiav1alpha1.Backup); ok {
				return injected
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	if _, err := decide(t, builder(k8s, failing, revision), r.ns, restoredCP); !errors.Is(err, injected) {
		t.Errorf("a pass that cannot read its Backup returned %v, want the read's error", err)
	}
	r.noEtcd(t)
}

func hold(t *testing.T, obj client.Object) {
	t.Helper()
	patch := client.MergeFrom(obj.DeepCopyObject().(client.Object))
	controllerutil.AddFinalizer(obj, "test.lodia.io/hold")
	if err := k8s.Patch(t.Context(), obj, patch); err != nil {
		t.Fatal(err)
	}
}

func release(t *testing.T, obj client.Object) {
	t.Helper()
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(obj), obj); err != nil {
			return client.IgnoreNotFound(err)
		}
		controllerutil.RemoveFinalizer(obj, "test.lodia.io/hold")
		return k8s.Update(t.Context(), obj)
	}); err != nil {
		t.Fatal(err)
	}
}

func caKey(t *testing.T, ns, cp string, issued time.Time) *corev1.Secret {
	t.Helper()
	ca, err := certs.NewCA("cluster-ca@"+ns, issued, 10*365*24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := certs.CertPEM(ca.Cert)
	if err != nil {
		t.Fatal(err)
	}
	key, err := certs.KeyPEM(ca.Key)
	if err != nil {
		t.Fatal(err)
	}
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: cp + "-cakey-cluster", Namespace: ns, Labels: map[string]string{lodiav1alpha1.ControlPlaneLabel: cp}},
		Type:       corev1.SecretTypeTLS,
		Data:       map[string][]byte{lodiav1alpha1.TLSCertKey: cert, lodiav1alpha1.TLSPrivateKeyKey: key},
	}
}

func TestACAOlderThanItsControlPlaneStartsNoEmptyEtcd(t *testing.T) {
	t.Parallel()
	const old = "old"
	adopted := func(t *testing.T, issuedBefore time.Duration) (string, time.Time) {
		t.Helper()
		ns, issued := namespace(t), time.Now().Add(-issuedBefore)
		createClass(t, newClass(ns, "Retain"))
		create(t, caKey(t, ns, old, issued))
		create(t, controlPlane(ns, old, ns))
		return ns, issued
	}
	predates := func(t *testing.T, ns string, issued time.Time) {
		t.Helper()
		waitCondition(t, ns, old, metav1.ConditionFalse, lodiav1alpha1.ReasonCAPredatesControlPlane, fmt.Sprintf(
			"the cluster CA in Secret old-cakey-cluster is of %s, older than this ControlPlane (%s): its Secrets came back without its data, and its nodes would join an empty cluster; if the management cluster was lost, restore its etcd; else create the ControlPlane again from a Backup, or, to start empty, create a CredentialRotation with credential ClusterCA",
			issued.UTC().Format(time.RFC3339), getControlPlane(t, ns, old).CreationTimestamp.UTC().Format(time.RFC3339)))
	}
	noEtcd := func(t *testing.T, ns string) {
		t.Helper()
		consistently(t, func() error {
			if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "old-etcd"}, &druidv1alpha1.Etcd{}); !apierrors.IsNotFound(err) {
				return fmt.Errorf("want no Etcd, got %w", err)
			}
			return nil
		})
	}
	rewrite := func(t *testing.T, ns string, data map[string][]byte) {
		t.Helper()
		if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			key := &corev1.Secret{}
			if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "old-cakey-cluster"}, key); err != nil {
				return err
			}
			key.Data = data
			return k8s.Update(t.Context(), key)
		}); err != nil {
			t.Fatal(err)
		}
	}
	t.Run("issued before", func(t *testing.T) {
		ns, issued := adopted(t, 2*time.Minute)
		predates(t, ns, issued)
		noEtcd(t, ns)
		rewrite(t, ns, caKey(t, ns, old, time.Now()).Data)
		waitEtcd(t, ns, old, nil)
	})
	t.Run("its key lost since", func(t *testing.T) {
		ns, issued := adopted(t, 2*time.Minute)
		predates(t, ns, issued)
		const lost = "the first Etcd waits for the cluster CA: CertificatesReady says what is missing"
		rewrite(t, ns, map[string][]byte{lodiav1alpha1.TLSCertKey: []byte("unreadable"), lodiav1alpha1.TLSPrivateKeyKey: []byte("unreadable")})
		waitCondition(t, ns, old, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates, lost)
		noEtcd(t, ns)
		putBack := takeSecret(t, ns, "old-cakey-cluster")
		settle(t, ns, old)
		waitCondition(t, ns, old, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates, lost)
		noEtcd(t, ns)
		putBack()
		rewrite(t, ns, caKey(t, ns, old, time.Now()).Data)
		waitEtcd(t, ns, old, nil)
	})
	t.Run("issued by a clock that is behind the API server's", func(t *testing.T) {
		ns, _ := adopted(t, 30*time.Second)
		waitEtcd(t, ns, old, nil)
	})
	t.Run("over the ControlPlane's claims", func(t *testing.T) {
		ns, issued := adopted(t, 2*time.Minute)
		predates(t, ns, issued)
		setPaused(t, ns, old, true)
		create(t, classed(claim(ns, "old-etcd-old-etcd-0", map[string]string{lodiav1alpha1.ControlPlaneUIDLabel: string(getControlPlane(t, ns, old).UID)}), ns))
		setPaused(t, ns, old, false)
		waitEtcd(t, ns, old, nil)
	})
	t.Run("restoreFrom", func(t *testing.T) {
		r := newRestore(t, restoreSetup{controlPlane: func(cp *lodiav1alpha1.ControlPlane) { cp.Spec.Paused = new(true) }})
		key := caKey(t, r.ns, restoredCP, time.Now().Add(-time.Hour))
		key.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(r.controlPlane(t), lodiav1alpha1.GroupVersion.WithKind("ControlPlane"))}
		create(t, key)
		setPaused(t, r.ns, restoredCP, false)
		waitCondition(t, r.ns, restoredCP, metav1.ConditionFalse, lodiav1alpha1.ReasonRestoreFailed, "has no backup store")
	})
}
