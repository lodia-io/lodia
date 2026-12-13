// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	certutil "k8s.io/client-go/util/cert"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/restore"
	"go.lodia.io/lodia/internal/versions"
)

// restoreTaskPrefix stands before a UID, as backupTaskPrefix does.
const restoreTaskPrefix = "restore-"

// cleanupBound is the most operations that the sidecar replays of one revision,
// in one transaction (etcd-backup-restore@v0.45.3 pkg/types/restorer.go#L27).
// The cleanup and its marker have to fit, or no delta that holds them can be
// restored.
const cleanupBound = 10240

// What the cleanup deletes (docs/decisions/restore-replaces-the-source.md),
// under the API server's default prefix, which Workloads keeps.
// VolumeAttachments stay: by them the restored cluster detaches the source's
// disks, which the cloud would keep attached otherwise.
var cleanupRanges = []string{
	"/registry/minions/",
	"/registry/leases/kube-system/",
	"/registry/leases/kube-node-lease/",
	"/registry/certificatesigningrequests/",
	"/registry/podcertificaterequests/",
	"/registry/secrets/kube-system/bootstrap-token-",
}

const cleanupKey = "/registry/configmaps/kube-system/extension-apiserver-authentication"

// RestoreMarkerKey says that the cleanup was done. It holds the UID because a
// Backup of this ControlPlane carries the key, and a restore from that Backup
// has to clean up again.
func RestoreMarkerKey(controlPlane types.UID) string {
	return "/lodia.io/restores/" + string(controlPlane)
}

// Cleanup returns how many keys it found to delete, and the revision of the
// marker. Once the marker exists it deletes nothing. With cleanupBound keys or
// more it sends nothing, and the revision is 0.
func Cleanup(ctx context.Context, kv clientv3.KV, controlPlane types.UID, value []byte) (int64, int64, error) {
	counts := make([]clientv3.Op, 0, len(cleanupRanges)+1)
	deletes := make([]clientv3.Op, 0, len(cleanupRanges)+2)
	for _, prefix := range cleanupRanges {
		counts = append(counts, clientv3.OpGet(prefix, clientv3.WithPrefix(), clientv3.WithCountOnly()))
		deletes = append(deletes, clientv3.OpDelete(prefix, clientv3.WithPrefix()))
	}
	counts = append(counts, clientv3.OpGet(cleanupKey, clientv3.WithCountOnly()))
	counted, err := kv.Txn(ctx).Then(counts...).Commit()
	if err != nil {
		return 0, 0, err
	}
	var keys int64
	for _, response := range counted.Responses {
		keys += response.GetResponseRange().GetCount()
	}
	if keys >= cleanupBound {
		return keys, 0, nil
	}
	marker := RestoreMarkerKey(controlPlane)
	deletes = append(deletes, clientv3.OpDelete(cleanupKey), clientv3.OpPut(marker, string(value)))
	response, err := kv.Txn(ctx).
		If(clientv3.Compare(clientv3.CreateRevision(marker), "=", 0)).
		Then(deletes...).
		Else(clientv3.OpGet(marker)).
		Commit()
	switch {
	case err != nil:
		return 0, 0, err
	case response.Succeeded:
		return keys, response.Header.GetRevision(), nil
	}
	kvs := response.Responses[0].GetResponseRange().GetKvs()
	if len(kvs) == 0 {
		return 0, 0, fmt.Errorf("the marker %s is neither absent nor present", marker)
	}
	return keys, kvs[0].GetCreateRevision(), nil
}

// restoreMarker is the marker's value, from which a lost status.restore comes
// back.
type restoreMarker struct {
	Backup lodiav1alpha1.UIDReference `json:"backup"`
	Source lodiav1alpha1.UIDReference `json:"source"`
}

func restoring(message string) *metav1.Condition {
	condition := notReady(lodiav1alpha1.ReasonRestoring, message)
	return &condition
}

func restoreTaskMeta(cp *lodiav1alpha1.ControlPlane) metav1.ObjectMeta {
	return metav1.ObjectMeta{
		Name:            restoreTaskPrefix + string(cp.UID),
		Namespace:       cp.Namespace,
		Labels:          map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name},
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(cp, lodiav1alpha1.GroupVersion.WithKind("ControlPlane"))},
	}
}

// restoreFirst returns no condition once the copy is in the ControlPlane's
// prefix: an Etcd that starts before would start empty. A location is what
// status.snapshots has to record first. A Backup that is being deleted still
// serves those that registered on it before its mark.
func (r *Reconciler) restoreFirst(ctx context.Context, cp *lodiav1alpha1.ControlPlane, class *lodiav1alpha1.DatastoreClass, rendered *etcddruid.Store) (*metav1.Condition, time.Duration, *lodiav1alpha1.SnapshotLocation, error) {
	name := cp.Spec.RestoreFrom.BackupRef.Name
	backup := &lodiav1alpha1.Backup{}
	if err := r.Reader.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: name}, backup); err != nil {
		if apierrors.IsNotFound(err) {
			condition := notReady(lodiav1alpha1.ReasonBackupNotFound, "no Backup "+name)
			return &condition, 0, nil, nil
		}
		return nil, 0, nil, fmt.Errorf("read Backup %s: %w", name, err)
	}
	if reason, message := unsealed(backup); reason != "" {
		condition := notReady(reason, message)
		return &condition, 0, nil, nil
	}
	if message := incompatible(cp, backup, rendered); message != "" {
		condition := notReady(lodiav1alpha1.ReasonBackupIncompatible, message)
		return &condition, 0, nil, nil
	}
	recorded := backup.Status.Snapshots
	if message, err := r.storeDiffers(ctx, cp, class, backup, recorded, rendered); message != "" || err != nil {
		if err != nil {
			return nil, 0, nil, err
		}
		condition := notReady(lodiav1alpha1.ReasonRestoreFailed, message)
		return &condition, 0, nil, nil
	}

	// Before the task exists, and locked on the read. A registration lands
	// before the mark of a deletion, which then waits for this restore, or it
	// conflicts with the mark, and the next pass is refused.
	if registered := restoresOf(backup); !slices.Contains(registered, cp.UID) {
		if copyMarked(backup) {
			condition := notReady(lodiav1alpha1.ReasonRestoreFailed, fmt.Sprintf("Backup %s is being deleted, and this ControlPlane was not registered on it when its copy was marked as going; restore another Backup", name))
			return &condition, 0, nil, nil
		}
		if err := patchRestores(ctx, r.Client, FieldManager, backup, append(registered, cp.UID)); err != nil {
			return nil, 0, nil, fmt.Errorf("register on Backup %s: %w", name, err)
		}
	}
	key := client.ObjectKey{Namespace: cp.Namespace, Name: restoreTaskPrefix + string(cp.UID)}
	task, err := r.Druid.CopyOf(ctx, r.Client, key)
	copying := fmt.Sprintf("copying Backup %s into this ControlPlane's prefix: EtcdCopyBackupsTask %s", name, key.Name)
	switch {
	case apierrors.IsNotFound(err):
		// Recorded in a pass of its own, so that a conflict or a crash leaves a
		// location without a task, and never a task without a location.
		if target := *rendered.Snapshots(); cp.Status.Snapshots != target {
			return restoring(fmt.Sprintf("recording status.snapshots, where the copy of Backup %s goes, before the copy", name)), 0, &target, nil
		}
		if err := r.Druid.CopyFrom(ctx, r.Client, FieldManager, restoreTaskMeta(cp), recorded.SnapshotLocation, lodiav1alpha1.EtcdBackupSecret.Name(cp.Name), rendered); err != nil {
			return nil, 0, nil, err
		}
		return restoring(copying), 0, nil, nil
	case err != nil:
		return nil, 0, nil, err
	}
	// Another task completes what a failed one left, since the copier copies
	// only what the target lacks
	// (etcd-backup-restore@v0.45.3 pkg/snapshot/copier/copier.go#L127-L151).
	// The failed one stays for a minute, for a person to read its Job and its
	// lastError.
	if why, at, failed := task.Failed(); failed {
		condition := restoring(fmt.Sprintf("the copy of Backup %s failed: %s; copying again", name, why))
		if wait := at.Add(time.Minute).Sub(r.Clock.Now()); wait > 0 {
			return condition, wait, nil, nil
		}
		if err := client.IgnoreNotFound(r.Druid.DeleteCopy(ctx, r.Client, task)); err != nil {
			return nil, 0, nil, fmt.Errorf("delete EtcdCopyBackupsTask %s: %w", key.Name, err)
		}
		return condition, 0, nil, nil
	}
	if !task.Succeeded() {
		return restoring(copying), 0, nil, nil
	}
	return nil, 0, nil, nil
}

// unsealed is the reason and the message of a Backup that cannot be restored
// yet, or ever.
func unsealed(backup *lodiav1alpha1.Backup) (string, string) {
	ready := meta.FindStatusCondition(backup.Status.Conditions, lodiav1alpha1.ConditionReady)
	switch {
	case ready == nil:
		return lodiav1alpha1.ReasonWaitingForBackup, "Backup " + backup.Name + " has no Ready yet"
	case ready.Status == metav1.ConditionTrue && ready.Reason == lodiav1alpha1.ReasonCompleted:
		if backup.Annotations[lodiav1alpha1.SealedUIDAnnotation] == string(backup.UID) {
			return "", ""
		}
		return lodiav1alpha1.ReasonWaitingForBackup, fmt.Sprintf("Backup %s is Completed, and its %s does not name its UID yet", backup.Name, lodiav1alpha1.SealedUIDAnnotation)
	case restore.Failed(backup, ready):
		return lodiav1alpha1.ReasonRestoreFailed, fmt.Sprintf("Backup %s is %s: %s; restore another Backup", backup.Name, ready.Reason, ready.Message)
	}
	return lodiav1alpha1.ReasonWaitingForBackup, fmt.Sprintf("Backup %s is %s: %s", backup.Name, ready.Reason, ready.Message)
}

func incompatible(cp *lodiav1alpha1.ControlPlane, backup *lodiav1alpha1.Backup, rendered *etcddruid.Store) string {
	recorded, _ := versions.Minor(backup.Status.KubernetesVersion)
	minor, _ := versions.Minor(cp.Spec.Version)
	network := backup.Status.Networking
	differs := func(field string, spec, recorded any) string {
		return fmt.Sprintf("spec.networking.%s is %v, and Backup %s was taken of a network with %v: use that", field, spec, backup.Name, recorded)
	}
	seal := backup.Status.Seal
	switch {
	case minor != recorded:
		return fmt.Sprintf("Backup %s was taken at Kubernetes %q, and spec.version %s is of another minor: use the Backup's", backup.Name, backup.Status.KubernetesVersion, cp.Spec.Version)
	case !slices.Equal(cp.Spec.Networking.ServiceCIDRs, network.ServiceCIDRs):
		return differs("serviceCIDRs", cp.Spec.Networking.ServiceCIDRs, network.ServiceCIDRs)
	case !slices.Equal(cp.Spec.Networking.PodCIDRs, network.PodCIDRs):
		return differs("podCIDRs", cp.Spec.Networking.PodCIDRs, network.PodCIDRs)
	case cp.Spec.Networking.ClusterDomain != network.ClusterDomain:
		return differs("clusterDomain", cp.Spec.Networking.ClusterDomain, network.ClusterDomain)
	case seal.QuotaBackendBytes != nil && rendered.Quota().Cmp(*seal.QuotaBackendBytes) < 0:
		return fmt.Sprintf("Backup %s comes from an etcd with quota %s; this ControlPlane's class gives %s: use a class with at least %s",
			backup.Name, seal.QuotaBackendBytes.String(), rendered.Quota().String(), seal.QuotaBackendBytes.String())
	}
	return ""
}

func (r *Reconciler) storeDiffers(ctx context.Context, cp *lodiav1alpha1.ControlPlane, class *lodiav1alpha1.DatastoreClass, backup *lodiav1alpha1.Backup, recorded lodiav1alpha1.BackupSnapshotLocation, rendered *etcddruid.Store) (string, error) {
	store := rendered.Snapshots()
	if store == nil {
		return fmt.Sprintf("DatastoreClass %s has no backup store, while Backup %s was sealed in %s: point the class back at that store, or restore another Backup", class.Name, backup.Name, storeOf(recorded.SnapshotLocation)), nil
	}
	credentials := lodiav1alpha1.EtcdBackupSecret.Name(cp.Name)
	fromSecret, err := storeSecretFields(ctx, r.Reader, rendered.Namespace(), store.Provider, credentials)
	if err != nil {
		return "", fmt.Errorf("read Secret %s: %w", credentials, err)
	}
	key, was, is := storeMoved(recorded, snapshotLocation(*store, fromSecret, backup.UID))
	switch {
	case was == "":
		return "", nil
	case key == "":
		return fmt.Sprintf("DatastoreClass %s names %s, while Backup %s was sealed in %s: point the class back at that store, or restore another Backup", class.Name, is, backup.Name, was), nil
	}
	return fmt.Sprintf("Secret %s's %s is %s, while Backup %s was sealed with %s: point DatastoreClass %s back at that store, or restore another Backup", credentials, key, is, backup.Name, was, class.Name), nil
}

type restoreCheck struct {
	// restored is set once the restore is complete.
	restored lodiav1alpha1.RestoreStatus
	// condition is DatastoreReady until then.
	condition    *metav1.Condition
	requeueAfter time.Duration
}

func (c restoreCheck) reported(cp *lodiav1alpha1.ControlPlane, readiness metav1.Condition) metav1.Condition {
	switch {
	case c.condition != nil:
		return *c.condition
	case cp.Spec.RestoreFrom == (lodiav1alpha1.RestoreFrom{}) || c.restored != (lodiav1alpha1.RestoreStatus{}) || cp.Status.Restore != (lodiav1alpha1.RestoreStatus{}):
		return readiness
	}
	return *restoring(readiness.Message)
}

// restoreMembers asks for one member until the restore is complete. The sidecar
// restores that one, and the others then join it as learners and restore
// nothing
// (etcd-backup-restore@v0.45.3 pkg/initializer/initializer.go#L56-L105).
func (r *Reconciler) restoreMembers(ctx context.Context, p *pass) error {
	cp := p.cp
	if cp.Spec.RestoreFrom != (lodiav1alpha1.RestoreFrom{}) && p.current != nil {
		var err error
		if p.check, err = r.checkRestore(ctx, cp, p.current); err != nil {
			return err
		}
	}
	p.members = memberCount(cp)
	switch {
	case cp.Spec.RestoreFrom == (lodiav1alpha1.RestoreFrom{}) || p.check.restored != (lodiav1alpha1.RestoreStatus{}) || p.members == 1:
	case p.current == nil:
		// Over claims that are left, each member restarts with the members that
		// its data names.
		p.members = r.claimedMembers(cp.Name, p.claims, p.members)
	default:
		// An Etcd that was raised stays so, also when the check could not run.
		raised, err := r.Druid.Raised(ctx, r.Reader, p.current)
		if err != nil {
			return err
		}
		if !raised {
			p.members = 1
		}
	}
	return nil
}

func (r *Reconciler) gateFirstEtcd(ctx context.Context, p *pass) (*outcome, error) {
	// Claims of this ControlPlane's hold the data of an Etcd that it had.
	if p.current != nil || len(p.claims) > 0 {
		return nil, nil
	}
	var first *metav1.Condition
	var requeueAfter time.Duration
	var snapshots *lodiav1alpha1.SnapshotLocation
	var err error
	// Nothing to check for a restore that is recorded: its data, cleaned up, is
	// in this ControlPlane's prefix.
	switch {
	case p.cp.Spec.RestoreFrom == (lodiav1alpha1.RestoreFrom{}):
		first, err = r.caPredates(ctx, p.cp)
	case p.cp.Status.Restore == (lodiav1alpha1.RestoreStatus{}):
		first, requeueAfter, snapshots, err = r.restoreFirst(ctx, p.cp, p.class, p.rendered)
	}
	if first == nil {
		return nil, err
	}
	return &outcome{condition: *first, requeueAfter: requeueAfter, snapshots: snapshots}, err
}

// checkRestore goes by the marker in the etcd and by a full snapshot that holds
// it, and never by a status. A check that cannot run changes nothing.
func (r *Reconciler) checkRestore(ctx context.Context, cp *lodiav1alpha1.ControlPlane, etcd *etcddruid.Store) (restoreCheck, error) {
	if etcd.ReadyMembers() == 0 {
		return restoreCheck{}, nil
	}
	c, err := r.EtcdClient(ctx, etcd)
	if err != nil {
		return unanswered(ctx, cp, etcd, fmt.Errorf("connect to the etcd of Etcd %s: %w", etcd.Name(), err)), nil
	}
	defer func() { _ = c.Close() }()
	// Read before the cleanup is sent: at its quota etcd refuses a transaction that
	// holds a Put whichever branch it takes (etcd@v3.5.27 server/etcdserver/quota.go#L160-L173).
	var marker *clientv3.GetResponse
	if err := request(ctx, func(ctx context.Context) (err error) {
		marker, err = c.Get(ctx, RestoreMarkerKey(cp.UID))
		return err
	}); err != nil {
		return unanswered(ctx, cp, etcd, err), nil
	}
	var value restoreMarker
	var revision int64
	if len(marker.Kvs) > 0 {
		if err := json.Unmarshal(marker.Kvs[0].GetValue(), &value); err != nil {
			return restoreCheck{}, fmt.Errorf("read the marker %s in the etcd of Etcd %s: %w", RestoreMarkerKey(cp.UID), etcd.Name(), err)
		}
		revision = marker.Kvs[0].GetCreateRevision()
	} else {
		var stop *restoreCheck
		if value, revision, stop, err = r.cleanUp(ctx, cp, etcd, c); stop != nil || err != nil {
			return ptr.Deref(stop, restoreCheck{}), err
		}
	}

	held, ignored, err := r.Druid.FullSnapshotRevision(ctx, r.Reader, etcd)
	if err != nil {
		return restoreCheck{}, err
	}
	if held >= revision {
		return restoreCheck{restored: restored(cp, value)}, r.tidyRestore(ctx, cp)
	}
	state, wait, err := r.Druid.RestoredSnapshot(ctx, r.Client, r.Clock, FieldManager, restoreTaskMeta(cp), etcd)
	if err != nil {
		return restoreCheck{}, err
	}
	message := fmt.Sprintf("cleaned up; waiting for a full snapshot of revision %d: the store holds %d; EtcdOpsTask %s is %s",
		revision, held, restoreTaskPrefix+string(cp.UID), state)
	if ignored {
		message += fmt.Sprintf("; ignored Lease %s, created before Etcd %s", etcd.FullSnapshotLease(), etcd.Name())
	}
	return restoreCheck{condition: restoring(message), requeueAfter: sooner(10*time.Second, wait)}, nil
}

func request(ctx context.Context, call func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, etcdRequestTimeout)
	defer cancel()
	return call(ctx)
}

// unanswered changes nothing of a recorded restore: its Etcd's readiness
// stands.
func unanswered(ctx context.Context, cp *lodiav1alpha1.ControlPlane, etcd *etcddruid.Store, err error) restoreCheck {
	logf.FromContext(ctx).Error(err, "check the restore in the etcd", "etcd", etcd.Name())
	check := restoreCheck{requeueAfter: 10 * time.Second}
	if cp.Status.Restore == (lodiav1alpha1.RestoreStatus{}) {
		check.condition = restoring("waiting for etcd of " + cp.Name + " to answer")
	}
	return check
}

// cleanUp returns the marker's value and revision, or the check that stops the
// restore here.
func (r *Reconciler) cleanUp(ctx context.Context, cp *lodiav1alpha1.ControlPlane, etcd *etcddruid.Store, c *clientv3.Client) (restoreMarker, int64, *restoreCheck, error) {
	var value restoreMarker
	// The Backup of a recorded restore may be gone.
	if recorded := cp.Status.Restore; recorded != (lodiav1alpha1.RestoreStatus{}) {
		value = restoreMarker{Backup: recorded.BackupRef, Source: recorded.SourceRef}
	} else {
		name := cp.Spec.RestoreFrom.BackupRef.Name
		backup := &lodiav1alpha1.Backup{}
		if err := r.Reader.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: name}, backup); err != nil {
			if apierrors.IsNotFound(err) {
				condition := notReady(lodiav1alpha1.ReasonBackupNotFound, "no Backup "+name)
				return restoreMarker{}, 0, &restoreCheck{condition: &condition}, nil
			}
			return restoreMarker{}, 0, nil, fmt.Errorf("read Backup %s: %w", name, err)
		}
		value = restoreMarker{Backup: lodiav1alpha1.UIDReference{Name: backup.Name, UID: backup.UID}, Source: backup.Status.SourceRef}
	}
	var seal *clientv3.GetResponse
	if err := request(ctx, func(ctx context.Context) (err error) {
		seal, err = c.Get(ctx, contract.BackupSealKey(value.Backup.UID))
		return err
	}); err != nil {
		return restoreMarker{}, 0, new(unanswered(ctx, cp, etcd, err)), nil
	}
	if len(seal.Kvs) == 0 || string(seal.Kvs[0].GetValue()) != string(value.Backup.UID) {
		condition := notReady(lodiav1alpha1.ReasonRestoreFailed, fmt.Sprintf(
			"the restored etcd lacks %s, the seal of Backup %s: the copy is not that Backup's; nothing was cleaned up and no API server starts; delete this ControlPlane and restore another Backup",
			contract.BackupSealKey(value.Backup.UID), value.Backup.Name))
		return restoreMarker{}, 0, &restoreCheck{condition: &condition}, nil
	}
	content, err := json.Marshal(value)
	if err != nil {
		return restoreMarker{}, 0, nil, err
	}
	var keys, revision int64
	err = request(ctx, func(ctx context.Context) (err error) {
		keys, revision, err = Cleanup(ctx, c, cp.UID, content)
		return err
	})
	switch {
	case errors.Is(err, rpctypes.ErrNoSpace):
		return restoreMarker{}, 0, &restoreCheck{condition: restoring(fmt.Sprintf(`etcd refuses the cleanup: %v; see https://docs.lodia.io/runbooks/etcd-full/`, err)), requeueAfter: time.Minute}, nil
	case err != nil:
		return restoreMarker{}, 0, new(unanswered(ctx, cp, etcd, err)), nil
	case revision == 0:
		condition := notReady(lodiav1alpha1.ReasonRestoreFailed, fmt.Sprintf(
			"the cleanup would delete %d keys; etcd-backup-restore replays a revision as one transaction of at most %d operations (pkg/types/restorer.go:27)", keys, cleanupBound))
		return restoreMarker{}, 0, &restoreCheck{condition: &condition}, nil
	}
	return value, revision, nil, nil
}

func restored(cp *lodiav1alpha1.ControlPlane, value restoreMarker) lodiav1alpha1.RestoreStatus {
	status := lodiav1alpha1.RestoreStatus{BackupRef: value.Backup, SourceRef: value.Source, CompletionTime: metav1.Now()}
	if recorded := cp.Status.Restore; recorded != (lodiav1alpha1.RestoreStatus{}) && recorded.BackupRef.UID == value.Backup.UID {
		status.CompletionTime = recorded.CompletionTime
	}
	return status
}

func (r *Reconciler) tidyRestore(ctx context.Context, cp *lodiav1alpha1.ControlPlane) error {
	key := client.ObjectKey{Namespace: cp.Namespace, Name: restoreTaskPrefix + string(cp.UID)}
	var errs []error
	for _, task := range []client.Object{r.Druid.CopyTaskObject(), r.Druid.SnapshotTaskObject()} {
		if err := r.Get(ctx, key, task); err != nil {
			errs = append(errs, client.IgnoreNotFound(err))
			continue
		}
		if err := client.IgnoreNotFound(r.Delete(ctx, task, client.Preconditions{UID: new(task.GetUID())})); err != nil {
			errs = append(errs, fmt.Errorf("delete %T %s: %w", task, key.Name, err))
		}
	}
	return errors.Join(errs...)
}

// caPredates refuses an empty etcd under a cluster CA that is older than the
// ControlPlane (docs/decisions/etcd-data-belongs-to-a-uid.md).
func (r *Reconciler) caPredates(ctx context.Context, cp *lodiav1alpha1.ControlPlane) (*metav1.Condition, error) {
	name := lodiav1alpha1.CABundleSecret.Name(cp.Name)
	bundle := &corev1.Secret{}
	err := r.Reader.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: name}, bundle)
	if client.IgnoreNotFound(err) != nil {
		return nil, err
	}
	if len(bundle.Data[lodiav1alpha1.CACertKey]) == 0 {
		condition := notReady(lodiav1alpha1.ReasonWaitingForCertificates,
			name+" does not exist or holds no ca.crt: PKI writes it before every etcd generation, so it is lost, and the first Etcd waits for it, since the age of the cluster CA it holds decides whether an empty etcd may start; CertificatesReady says what PKI needs")
		return &condition, nil
	}
	cas, err := certutil.ParseCertsPEM(bundle.Data[lodiav1alpha1.CACertKey])
	if err != nil {
		return nil, fmt.Errorf("read the CAs in Secret %s: %w", name, err)
	}
	for _, ca := range cas {
		// PKI backdates each certificate by this much. Both times are whole
		// seconds, so a CA that was issued for this ControlPlane is not before it,
		// unless the operator's clock is behind the API server's.
		if issued := ca.NotBefore.Add(certs.Backdate); issued.Before(cp.CreationTimestamp.Time) {
			condition := notReady(lodiav1alpha1.ReasonCAPredatesControlPlane, fmt.Sprintf(
				"the cluster CA %s in %s was issued at %s, before this ControlPlane was created at %s: its Secrets came back and its data did not, and nodes that trust it would join an empty cluster. Restore the management cluster from a backup that keeps UIDs, or, for a new identity, write a new CA into %s, which PKI then writes into %s",
				ca.Subject.String(), name, issued.UTC().Format(time.RFC3339), cp.CreationTimestamp.UTC().Format(time.RFC3339), cp.Name+"-cakey-cluster", name))
			return &condition, nil
		}
	}
	return nil, nil
}
