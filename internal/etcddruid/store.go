// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcddruid

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
)

// The MaxLength of status.datastore.classRef's name and uid, which the API
// server counts in characters.
const maxClassName, maxClassUID = 253, 36

// Store is an Etcd, as it was read or rendered.
type Store struct {
	etcd *druidv1alpha1.Etcd
}

type Rollout struct {
	sts *appsv1.StatefulSet
}

func (s *Store) object() *druidv1alpha1.Etcd {
	if s == nil {
		return nil
	}
	return s.etcd
}

func (r *Rollout) statefulSet() *appsv1.StatefulSet {
	if r == nil {
		return nil
	}
	return r.sts
}

func etcdKey(cp *lodiav1alpha1.ControlPlane) client.ObjectKey {
	return client.ObjectKey{Namespace: cp.Namespace, Name: contract.EtcdName(cp.Name)}
}

func (e *Engine) Current(ctx context.Context, cache, live client.Reader, cp *lodiav1alpha1.ControlPlane) (*Store, error) {
	etcd := &druidv1alpha1.Etcd{}
	key := etcdKey(cp)
	err := cache.Get(ctx, key, etcd)
	if apierrors.IsNotFound(err) {
		// An Etcd that lost its label is outside the cache, and still runs.
		err = live.Get(ctx, key, etcd)
	}
	switch {
	case apierrors.IsNotFound(err):
		return nil, nil
	case err != nil:
		return nil, err
	}
	return &Store{etcd: etcd}, nil
}

func (e *Engine) Get(ctx context.Context, reader client.Reader, cp *lodiav1alpha1.ControlPlane) (*Store, error) {
	etcd := &druidv1alpha1.Etcd{}
	if err := reader.Get(ctx, etcdKey(cp), etcd); err != nil {
		return nil, client.IgnoreNotFound(err)
	}
	return &Store{etcd: etcd}, nil
}

func (e *Engine) Reread(ctx context.Context, reader client.Reader, s *Store) (*Store, error) {
	etcd := &druidv1alpha1.Etcd{}
	if err := reader.Get(ctx, client.ObjectKeyFromObject(s.etcd), etcd); err != nil {
		return nil, fmt.Errorf("read Etcd %s: %w", s.etcd.Name, err)
	}
	return &Store{etcd: etcd}, nil
}

func (e *Engine) Raised(ctx context.Context, reader client.Reader, current *Store) (bool, error) {
	if current.etcd.Spec.Replicas > 1 {
		return true, nil
	}
	// The cache can be behind Datastore's own scale-up.
	etcd := &druidv1alpha1.Etcd{}
	if err := reader.Get(ctx, client.ObjectKeyFromObject(current.etcd), etcd); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("read Etcd %s: %w", current.etcd.Name, err)
	}
	return etcd.Spec.Replicas > 1, nil
}

func (e *Engine) List(ctx context.Context, reader client.Reader) (map[types.NamespacedName]*Store, error) {
	var etcds druidv1alpha1.EtcdList
	if err := reader.List(ctx, &etcds); err != nil {
		return nil, err
	}
	byName := make(map[types.NamespacedName]*Store, len(etcds.Items))
	for i := range etcds.Items {
		byName[client.ObjectKeyFromObject(&etcds.Items[i])] = &Store{etcd: &etcds.Items[i]}
	}
	return byName, nil
}

// Rollout has to be read after the Etcd that shows a request as served. The
// StatefulSet is synced before etcd-druid removes its annotation
// (etcd-druid@v0.39.2 internal/controller/etcd/reconciler.go#L119-L142), so one
// that was read earlier can be older than the request.
func (e *Engine) Rollout(ctx context.Context, reader client.Reader, cp *lodiav1alpha1.ControlPlane) (*Rollout, error) {
	sts := &appsv1.StatefulSet{}
	if err := reader.Get(ctx, etcdKey(cp), sts); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return &Rollout{sts: sts}, nil
}

// NamedGeneration is the certificate generation that the Etcd names, and never
// goes below. While a Secret of it is being deleted the newest complete one is
// older, and can have expired.
func (e *Engine) NamedGeneration(cp string, s *Store) (int, bool) {
	etcd := s.object()
	if etcd == nil || etcd.Spec.Etcd.ClientUrlTLS == nil {
		return 0, false
	}
	role, generation, ok := contract.ParseEtcdCertificateSecretName(cp, etcd.Spec.Etcd.ClientUrlTLS.ServerTLSSecretRef.Name)
	return generation, ok && role == contract.EtcdServerRole
}

// BackupReady passes on etcd-druid's condition, which goes by the renewals of
// the snapshot Leases
// (etcd-druid@v0.39.2 internal/health/condition/check_backup_ready.go#L34-L125).
func (e *Engine) BackupReady(s *Store) metav1.Condition {
	etcd := s.object()
	condition := func(status metav1.ConditionStatus, reason, message string) metav1.Condition {
		return metav1.Condition{Type: lodiav1alpha1.ConditionBackupReady, Status: status, Reason: reason, Message: message}
	}
	if etcd == nil {
		return condition(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForDatastore, "this ControlPlane has no Etcd yet")
	}
	if etcd.Spec.Backup.Store == nil {
		return condition(metav1.ConditionFalse, lodiav1alpha1.ReasonNoBackupStore, fmt.Sprintf("Etcd %s has no backup store: its class has none", etcd.Name))
	}
	druid := druidv1alpha1.GetCondition(etcd, druidv1alpha1.ConditionTypeBackupReady)
	switch {
	case druid == nil:
		return condition(metav1.ConditionUnknown, lodiav1alpha1.ReasonSnapshotsPending, fmt.Sprintf("etcd-druid reports no BackupReady of Etcd %s yet", etcd.Name))
	case druid.Status == druidv1alpha1.ConditionTrue:
		return condition(metav1.ConditionTrue, lodiav1alpha1.ReasonBackupSucceeded, fmt.Sprintf("etcd-druid reports of Etcd %s: %s", etcd.Name, druid.Message))
	case druid.Status == druidv1alpha1.ConditionFalse:
		return condition(metav1.ConditionFalse, lodiav1alpha1.ReasonBackupFailed, fmt.Sprintf("etcd-druid reports of Etcd %s: %s", etcd.Name, druid.Message))
	}
	return condition(metav1.ConditionUnknown, lodiav1alpha1.ReasonSnapshotsPending, fmt.Sprintf("etcd-druid reports BackupReady %s (%s) of Etcd %s: %s", druid.Status, druid.Reason, etcd.Name, druid.Message))
}

func (s *Store) Name() string { return s.etcd.Name }

func (s *Store) Namespace() string { return s.etcd.Namespace }

func (s *Store) ControlledBy(owner metav1.Object) bool { return metav1.IsControlledBy(s.etcd, owner) }

func (s *Store) Foreign() string {
	owner := "it has no controller"
	if ref := metav1.GetControllerOfNoCopy(s.etcd); ref != nil {
		owner = fmt.Sprintf("its controller is %s %s with UID %s", ref.Kind, ref.Name, ref.UID)
	}
	return fmt.Sprintf("Etcd %s is not this ControlPlane's, %s: delete it and its claims to start empty, or keep them, and this ControlPlane waits",
		s.etcd.Name, owner)
}

func (s *Store) Deleting() bool { return !s.etcd.DeletionTimestamp.IsZero() }

func (s *Store) Class() (string, bool) {
	name, ok := s.etcd.Annotations[lodiav1alpha1.DatastoreClassAnnotation]
	return name, ok
}

func (s *Store) ClassGeneration() string {
	return s.etcd.Annotations[lodiav1alpha1.DatastoreClassGenerationAnnotation]
}

func (s *Store) RecordedClass() (lodiav1alpha1.DatastoreClassStatus, bool) {
	return recordedClass(s.etcd)
}

// recordedClass is false for a record that status.datastore.classRef cannot
// hold, since a person can edit the annotations to any value.
func recordedClass(etcd *druidv1alpha1.Etcd) (lodiav1alpha1.DatastoreClassStatus, bool) {
	generation, err := strconv.ParseInt(etcd.Annotations[lodiav1alpha1.DatastoreClassGenerationAnnotation], 10, 64)
	class := lodiav1alpha1.DatastoreClassStatus{
		Name:                     etcd.Annotations[lodiav1alpha1.DatastoreClassAnnotation],
		DatastoreClassGeneration: lodiav1alpha1.DatastoreClassGeneration{UID: types.UID(etcd.Annotations[lodiav1alpha1.DatastoreClassUIDAnnotation]), Generation: generation},
	}
	return class, class.Name != "" && utf8.RuneCountInString(class.Name) <= maxClassName &&
		class.UID != "" && utf8.RuneCountInString(string(class.UID)) <= maxClassUID &&
		err == nil && generation >= 1
}

func (s *Store) ClassStatus() *lodiav1alpha1.DatastoreClassStatus {
	if recorded, ok := recordedClass(s.etcd); ok {
		return &recorded
	}
	return nil
}

func (s *Store) Revision() string {
	return s.etcd.Annotations[lodiav1alpha1.OperatorRevisionAnnotation]
}

func (s *Store) Stamp(revision string) {
	metav1.SetMetaDataAnnotation(&s.etcd.ObjectMeta, lodiav1alpha1.OperatorRevisionAnnotation, revision)
}

func (s *Store) Members() int32 { return s.etcd.Spec.Replicas }

func (s *Store) ReadyMembers() int32 { return min(s.etcd.Status.ReadyReplicas, s.etcd.Spec.Replicas) }

func (s *Store) UpdatedMembers(rollout *Rollout) *int32 {
	return updatedMembers(s.etcd, rollout.statefulSet())
}

func updatedMembers(etcd *druidv1alpha1.Etcd, sts *appsv1.StatefulSet) *int32 {
	if sts == nil || ptr.Deref(etcd.Status.ObservedGeneration, 0) != etcd.Generation || sts.Status.ObservedGeneration != sts.Generation {
		return nil
	}
	s := sts.Status
	// A StatefulSet has no count of the members that are both updated and
	// available, so each one of an older revision is taken for available.
	return new(max(0, min(s.UpdatedReplicas, s.AvailableReplicas-(s.Replicas-s.UpdatedReplicas))))
}

func (s *Store) RolledOut(rollout *Rollout) bool {
	// The observed generation does not tell. A new operator revision can roll
	// the members at the same one, and etcd-druid can mark one as observed that
	// it did not reconcile
	// (etcd-druid@v0.39.2 internal/controller/etcd/reconcile_complete.go#L33-L36).
	// A class edit judged by it would free its slot before any member rolls.
	updated := updatedMembers(s.etcd, rollout.statefulSet())
	return served(s.etcd) && updated != nil && *updated == s.etcd.Spec.Replicas
}

func (s *Store) Served() bool { return served(s.etcd) }

func (s *Store) Formed() bool { return formed(s.etcd) }

func formed(etcd *druidv1alpha1.Etcd) bool {
	mark, ok := etcd.Annotations[lodiav1alpha1.EtcdFormedAnnotation]
	return ok && mark == string(etcd.UID)
}

func (s *Store) Readiness(missing []string) metav1.Condition { return readiness(s.etcd, missing) }

func readiness(etcd *druidv1alpha1.Etcd, missing []string) metav1.Condition {
	not := func(message string) metav1.Condition {
		return newCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonProvisioning, message)
	}
	if !etcd.DeletionTimestamp.IsZero() {
		return not(fmt.Sprintf("Etcd %s is being deleted", etcd.Name))
	}
	if len(missing) > 0 {
		return not(fmt.Sprintf("Secrets Etcd %s mounts do not exist: %s", etcd.Name, strings.Join(missing, ", ")))
	}
	observed := ptr.Deref(etcd.Status.ObservedGeneration, 0)
	ready := min(etcd.Status.ReadyReplicas, etcd.Spec.Replicas)
	// One ready member shows a quorum: it is ready only while it answers a
	// linearizable read.
	switch {
	case ready > 0 && !druidv1alpha1.HasScaleOperationCompleted(etcd):
		return newCondition(metav1.ConditionTrue, lodiav1alpha1.ReasonReady,
			fmt.Sprintf("Etcd %s has quorum, %d of %d members ready, while etcd-druid scales it", etcd.Name, ready, etcd.Spec.Replicas))
	case ready > 0:
		return newCondition(metav1.ConditionTrue, lodiav1alpha1.ReasonReady, fmt.Sprintf("Etcd %s has quorum, %d of %d members ready", etcd.Name, ready, etcd.Spec.Replicas))
	case formed(etcd):
		return newCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonQuorumLost, fmt.Sprintf("Etcd %s has %d of %d members ready", etcd.Name, ready, etcd.Spec.Replicas))
	case observed != etcd.Generation:
		return not(fmt.Sprintf("etcd-druid has not observed generation %d of Etcd %s, observedGeneration %d", etcd.Generation, etcd.Name, observed))
	}
	return not(fmt.Sprintf("Etcd %s has %d of %d members ready", etcd.Name, ready, etcd.Spec.Replicas))
}

func newCondition(status metav1.ConditionStatus, reason, message string) metav1.Condition {
	return metav1.Condition{Type: lodiav1alpha1.ConditionDatastoreReady, Status: status, Reason: reason, Message: message}
}

func (s *Store) MemberNote(members int32) string {
	etcd := s.etcd
	if etcd.Spec.Replicas < members {
		return fmt.Sprintf("highAvailability waits for Etcd %s to settle: every member on its current spec and available, etcd-druid's last scale completed", etcd.Name)
	}
	// The status that the apply returned can be newer than what membersHeld
	// read.
	if kept, ready := keptMember(etcd); etcd.Spec.Replicas > members && !ready {
		return fmt.Sprintf("removing highAvailability waits for etcd-druid to list member %s, the one it keeps, as ready", kept)
	}
	return ""
}

// keptMember is the one that stays when highAvailability is removed.
func keptMember(etcd *druidv1alpha1.Etcd) (string, bool) {
	name := druidv1alpha1.GetOrdinalPodName(etcd.ObjectMeta, 0)
	return name, slices.ContainsFunc(etcd.Status.Members, func(member druidv1alpha1.EtcdMemberStatus) bool {
		return member.Name == name && member.Status == druidv1alpha1.EtcdMemberStatusReady
	})
}

func (s *Store) RequestRefused() string {
	return fmt.Sprintf("the API server refuses the request that etcd-druid reconcile Etcd %s, the annotations %s and %s; the reason is in Lodia's log",
		s.etcd.Name, druidv1alpha1.DruidOperationAnnotation, lodiav1alpha1.EtcdReconcileRequestedAnnotation)
}

// Secrets are those that the Etcd mounts. One that is being deleted still
// counts, since etcd-druid holds a finalizer on it while an Etcd names it
// (etcd-druid@v0.39.2 internal/controller/secret/reconciler.go#L44-L101).
func (s *Store) Secrets() []string {
	etcd := s.etcd
	configs := []*druidv1alpha1.TLSConfig{etcd.Spec.Etcd.ClientUrlTLS, etcd.Spec.Backup.TLS}
	if peer := etcd.Spec.Etcd.PeerUrlTLS; peer != nil {
		configs = append(configs, &peer.TLSConfig)
	}
	var names []string
	for _, tls := range configs {
		if tls != nil {
			names = append(names, tls.TLSCASecretRef.Name, tls.ServerTLSSecretRef.Name, tls.ClientTLSSecretRef.Name)
		}
	}
	if store := etcd.Spec.Backup.Store; store != nil && store.SecretRef != nil {
		names = append(names, store.SecretRef.Name)
	}
	slices.Sort(names)
	var mounted []string
	for _, name := range slices.Compact(names) {
		if name != "" {
			mounted = append(mounted, name)
		}
	}
	return mounted
}

// KeptCap is Render's note on a capped quota, for an Etcd that keeps its own.
func (s *Store) KeptCap(class *lodiav1alpha1.DatastoreClass) string {
	etcd := s.etcd
	quota := etcd.Spec.Etcd.Quota
	if class == nil || quota == nil {
		return ""
	}
	capped, note := cappedQuota(class, ptr.Deref(etcd.Spec.StorageCapacity, class.Spec.Storage.Size), etcd.Name)
	if capped.Cmp(*quota) != 0 {
		return ""
	}
	return note
}

func (s *Store) OnStore(cp *lodiav1alpha1.ControlPlane, backup lodiav1alpha1.EtcdBackup, namespaceUID types.UID) bool {
	return equality.Semantic.DeepEqual(store(cp, backup, namespaceUID), s.etcd.Spec.Backup.Store)
}

// Endpoint is etcd-druid's client Service
// (etcd-druid@v0.39.2 api/core/v1alpha1/helper.go#L27-L30). A member without a
// leader leaves it about 30 s later, by the readiness probe that etcd-druid
// gives it
// (etcd-druid@v0.39.2 internal/component/statefulset/builder.go#L603-L610).
func (s *Store) Endpoint() (string, int32) { return clientEndpoint(s.etcd) }

func clientEndpoint(etcd *druidv1alpha1.Etcd) (string, int32) {
	return druidv1alpha1.GetClientServiceName(etcd.ObjectMeta) + "." + etcd.Namespace + ".svc", druidv1alpha1.GetClientPort(etcd)
}

// Snapshots can be a location that no status can hold: etcd-druid's schema
// takes any provider or none, no container, and a prefix and an endpoint of any
// length (etcd-druid@v0.39.2 api/core/v1alpha1/store.go#L13-L35).
func (s *Store) Snapshots() *lodiav1alpha1.SnapshotLocation {
	store := s.etcd.Spec.Backup.Store
	if store == nil {
		return nil
	}
	location := &lodiav1alpha1.SnapshotLocation{
		Provider: lodiav1alpha1.StoreProvider(ptr.Deref(store.Provider, "")),
		Endpoint: ptr.Deref(store.EndpointOverride, ""),
		Bucket:   ptr.Deref(store.Container, ""),
		Prefix:   store.Prefix,
	}
	if class, ok := recordedClass(s.etcd); ok {
		location.DatastoreClassName = class.Name
	}
	return location
}

func (s *Store) Quota() *resource.Quantity { return s.etcd.Spec.Etcd.Quota }

func (s *Store) Resources() corev1.ResourceRequirements {
	if s.etcd.Spec.Etcd.Resources == nil {
		return corev1.ResourceRequirements{}
	}
	return *s.etcd.Spec.Etcd.Resources.DeepCopy()
}

func (s *Store) DeltaSnapshotPeriod() (time.Duration, bool) {
	period := s.etcd.Spec.Backup.DeltaSnapshotPeriod
	if s.etcd.Spec.Backup.Store == nil || period == nil {
		return 0, false
	}
	return period.Duration, true
}

// etcdChanged keeps out the new timestamps that etcd-druid writes into every
// Etcd's status every StatusSync, 15 seconds by default
// (etcd-druid@v0.39.2 api/config/v1alpha1/defaults.go#L104,
// charts/values.yaml#L63).
func etcdChanged() predicate.Funcs {
	return predicate.Funcs{UpdateFunc: func(e event.UpdateEvent) bool {
		before, ok := e.ObjectOld.(*druidv1alpha1.Etcd)
		after, ok2 := e.ObjectNew.(*druidv1alpha1.Etcd)
		return !ok || !ok2 || readinessInput(before) != readinessInput(after)
	}}
}

// readinessInput has to hold what readiness, status.datastore, membersHeld and
// a request read of an Etcd's status, since a change of anything else brings no
// pass.
func readinessInput(etcd *druidv1alpha1.Etcd) string {
	var b strings.Builder
	_, kept := keptMember(etcd)
	fmt.Fprintf(&b, "%d %t %d %t %d/%d %d %t %q %t;", etcd.Generation, !etcd.DeletionTimestamp.IsZero(), ptr.Deref(etcd.Status.ObservedGeneration, 0),
		ptr.Deref(etcd.Status.Ready, false), etcd.Status.ReadyReplicas, etcd.Spec.Replicas, len(etcd.Status.Members), kept,
		etcd.Annotations[lodiav1alpha1.EtcdReconcileRequestedAnnotation], druidv1alpha1.HasReconcileOperationAnnotation(etcd.ObjectMeta))
	if last := etcd.Status.LastOperation; last != nil {
		fmt.Fprintf(&b, "%s %s/%s;", last.RunID, last.Type, last.State)
	}
	for _, c := range etcd.Status.Conditions {
		fmt.Fprintf(&b, "%s=%s/%s;", c.Type, c.Status, c.Reason)
	}
	return b.String()
}
