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

	druidapicommon "github.com/gardener/etcd-druid/api/common"
	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/podstatus"
)

// The MaxLength of status.datastore.classRef's name and uid, which the API server counts in characters.
const maxClassName, maxClassUID = 253, 36

// Store is an Etcd, as it was read or rendered.
type Store struct {
	etcd *druidv1alpha1.Etcd
}

type Rollout struct {
	sts  *appsv1.StatefulSet
	look look
	// older says that etcd-druid has served a request since the StatefulSet was read.
	older bool
}

// Older is r for an Etcd whose request etcd-druid has served since.
// It tells which members are ready, and no longer how many are updated.
func (r *Rollout) Older() *Rollout {
	if r == nil {
		return nil
	}
	return &Rollout{sts: r.sts, look: r.look, older: true}
}

// Version changes with every write to the StatefulSet, and is empty without one.
func (r *Rollout) Version() string {
	if sts := r.statefulSet(); sts != nil {
		return sts.ResourceVersion
	}
	return ""
}

func (s *Store) object() *druidv1alpha1.Etcd {
	if s == nil {
		return nil
	}
	return s.etcd
}

// Created is when the StatefulSet was, and zero without one.
func (r *Rollout) Created() time.Time {
	if sts := r.statefulSet(); sts != nil {
		return sts.CreationTimestamp.Time
	}
	return time.Time{}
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

func (e *Engine) Get(ctx context.Context, reader client.Reader, cp *lodiav1alpha1.ControlPlane) (*Store, error) {
	etcd := &druidv1alpha1.Etcd{}
	if err := reader.Get(ctx, etcdKey(cp), etcd); err != nil {
		return nil, client.IgnoreNotFound(err)
	}
	return &Store{etcd: etcd}, nil
}

// StoreOf takes back the Etcd that the cache holds, or that an apply gives.
func (e *Engine) StoreOf(etcd client.Object) *Store { return &Store{etcd: etcd.(*druidv1alpha1.Etcd)} }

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

// Rollout is nil without an Etcd, or a StatefulSet of it.
func (e *Engine) Rollout(ctx context.Context, cache, live client.Reader, memory *Memory, s *Store) (*Rollout, error) {
	if s == nil {
		return nil, nil
	}
	reader, due := cache, e.RolloutDue(memory, s)
	if due {
		reader = live
	}
	sts := &appsv1.StatefulSet{}
	err := reader.Get(ctx, client.ObjectKeyFromObject(s.etcd), sts)
	if client.IgnoreNotFound(err) != nil {
		return nil, fmt.Errorf("read StatefulSet %s: %w", s.etcd.Name, err)
	}
	if due {
		memory.look = lookFor(s.etcd)
	}
	// None, or one of a deleted Etcd of the same name, which can still count its members as ready.
	if !metav1.IsControlledBy(sts, s.etcd) {
		return nil, nil
	}
	return &Rollout{sts: sts, look: memory.look}, nil
}

// NamedGeneration is the certificate generation that the Etcd names, and never goes below.
// While a Secret of it is being deleted the newest complete one is older, and can have expired.
func (e *Engine) NamedGeneration(cp string, s *Store) (int, bool) {
	etcd := s.object()
	if etcd == nil || etcd.Spec.Etcd.ClientUrlTLS == nil {
		return 0, false
	}
	role, generation, ok := contract.ParseEtcdCertificateSecretName(cp, etcd.Spec.Etcd.ClientUrlTLS.ServerTLSSecretRef.Name)
	return generation, ok && role == contract.EtcdServerRole
}

// aheadOfTheEnd is when the certificates of several members no longer wait for one that is away.
// Two short losses of the quorum are better than one that does not end by itself.
const aheadOfTheEnd = 14 * 24 * time.Hour

// Members answers for the certificates of cp's etcd.
// A StatefulSet that begins a roll beside a member that is away can take the quorum, and one member alone starts only while its bucket answers
// (docs/decisions/etcd-druid-assumptions.md).
func (e *Engine) Members(cp *lodiav1alpha1.ControlPlane, s *Store, rollout *Rollout) contract.EtcdMembers {
	if s == nil {
		return contract.EtcdMembers{}
	}
	named, _ := e.NamedGeneration(cp.Name, s)
	out := contract.EtcdMembers{Generation: named, Ready: s.RolledOut(rollout)}
	if s.Members() > 1 {
		out.Ahead = aheadOfTheEnd
	} else {
		out.Stranded = contract.BucketFails(cp)
	}
	return out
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

// recordedClass is false for a record that status.datastore.classRef cannot hold, since a person can edit the annotations to any value.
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

func (s *Store) ReadyMembers(rollout *Rollout) int32 {
	return readyMembers(s.etcd, rollout.statefulSet())
}

// readyMembers goes by the StatefulSet, since etcd-druid copies its count into the Etcd only on a timer.
// It is 10 seconds while a reconcile waits for the members, and etcdStatusSyncPeriod otherwise
// (etcd-druid@v0.40.1 internal/controller/etcd/reconcile_spec.go#L27, internal/controller/etcd/reconciler.go#L147).
func readyMembers(etcd *druidv1alpha1.Etcd, sts *appsv1.StatefulSet) int32 {
	if sts == nil {
		return 0
	}
	return min(sts.Status.ReadyReplicas, etcd.Spec.Replicas)
}

func (s *Store) UpdatedMembers(rollout *Rollout) *int32 {
	return updatedMembers(s.etcd, rollout)
}

// rolls says that the StatefulSet has begun to bring its members to what the last request asked for, which the observed generation does not tell.
// A new operator revision can roll the members at the same one, and etcd-druid can mark one as observed that it did not reconcile
// (etcd-druid@v0.40.1 internal/controller/etcd/reconcile_complete.go#L33-L36).
// Judged by it, a class edit would free its slot and a scale-out would start before any member rolls.
func rolls(etcd *druidv1alpha1.Etcd, rollout *Rollout) bool {
	return rollout != nil && !rollout.older && (served(etcd) || rollout.look.settled(etcd)) && rollout.sts.Status.ObservedGeneration == rollout.sts.Generation
}

func updatedMembers(etcd *druidv1alpha1.Etcd, rollout *Rollout) *int32 {
	if !rolls(etcd, rollout) {
		return nil
	}
	s := rollout.sts.Status
	// A StatefulSet has no count of the members that are both updated and available, so each one of an older revision is taken for available.
	return new(max(0, min(s.UpdatedReplicas, s.AvailableReplicas-(s.Replicas-s.UpdatedReplicas))))
}

func (s *Store) RolledOut(rollout *Rollout) bool {
	updated := updatedMembers(s.etcd, rollout)
	return updated != nil && *updated == s.etcd.Spec.Replicas
}

func (s *Store) Served() bool { return served(s.etcd) }

func (s *Store) Formed() bool { return formed(s.etcd) }

func formed(etcd *druidv1alpha1.Etcd) bool {
	mark, ok := etcd.Annotations[lodiav1alpha1.EtcdFormedAnnotation]
	return ok && mark == string(etcd.UID)
}

// EverReady goes by the mark, or by a member that is ready in this look, for which the next apply sets it.
func (s *Store) EverReady(rollout *Rollout) bool { return everReady(s.etcd, rollout.statefulSet()) }

func everReady(etcd *druidv1alpha1.Etcd, sts *appsv1.StatefulSet) bool {
	return formed(etcd) || readyMembers(etcd, sts) > 0
}

// members reads live, since the cache does not hold them: reader must not be it.
func members(ctx context.Context, reader client.Reader, etcd *druidv1alpha1.Etcd) ([]corev1.Pod, error) {
	pods := &corev1.PodList{}
	if err := reader.List(ctx, pods, client.InNamespace(etcd.Namespace), client.MatchingLabels(memberLabels(etcd))); err != nil {
		return nil, fmt.Errorf("list the members of Etcd %s: %w", etcd.Name, err)
	}
	return pods.Items, nil
}

// Unstarted names a member that does not start, and why.
func (e *Engine) Unstarted(ctx context.Context, reader client.Reader, s *Store, rollout *Rollout) (string, error) {
	pods, err := members(ctx, reader, s.etcd)
	if err != nil {
		return "", err
	}
	for i := range pods {
		if why := podstatus.Unstarted(&pods[i]); why != "" && pods[i].DeletionTimestamp.IsZero() {
			return "pod " + pods[i].Name + " " + why, nil
		}
	}
	// Of the StatefulSet and not of the Etcd, which asks for its members before etcd-druid has scaled the other.
	// No condition of a StatefulSet quotes why a pod of it is refused.
	if sts := rollout.statefulSet(); sts != nil {
		if want := int(ptr.Deref(sts.Spec.Replicas, 1)); len(pods) < want {
			return fmt.Sprintf("StatefulSet %s has %d of %d pods: see its events", sts.Name, len(pods), want), nil
		}
	}
	return "", nil
}

// Readiness ends with what Unstarted found, where it counts too few members.
func (s *Store) Readiness(rollout *Rollout, missing []string, unstarted string) metav1.Condition {
	if unstarted != "" {
		unstarted = "; " + unstarted
	}
	return readiness(s.etcd, rollout.statefulSet(), missing, unstarted)
}

func readiness(etcd *druidv1alpha1.Etcd, sts *appsv1.StatefulSet, missing []string, unstarted string) metav1.Condition {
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
	ready := readyMembers(etcd, sts)
	// One ready member shows a quorum: it is ready only while it answers a linearizable read.
	switch {
	case ready > 0 && !druidv1alpha1.HasScaleOperationCompleted(etcd):
		return newCondition(metav1.ConditionTrue, lodiav1alpha1.ReasonReady,
			fmt.Sprintf("Etcd %s has quorum, %d of %d members ready, while etcd-druid scales it%s", etcd.Name, ready, etcd.Spec.Replicas, unstarted))
	case ready > 0:
		return newCondition(metav1.ConditionTrue, lodiav1alpha1.ReasonReady, fmt.Sprintf("Etcd %s has quorum, %d of %d members ready%s", etcd.Name, ready, etcd.Spec.Replicas, unstarted))
	case formed(etcd):
		return newCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonQuorumLost, fmt.Sprintf("Etcd %s has %d of %d members ready%s", etcd.Name, ready, etcd.Spec.Replicas, unstarted))
	case observed != etcd.Generation:
		return not(fmt.Sprintf("etcd-druid has not taken up generation %d of Etcd %s yet", etcd.Generation, etcd.Name))
	}
	return not(fmt.Sprintf("Etcd %s has %d of %d members ready%s", etcd.Name, ready, etcd.Spec.Replicas, unstarted))
}

// SpaceExceeded is DatastoreReady while the etcd refuses writes at its quota.
func (s *Store) SpaceExceeded() metav1.Condition {
	return newCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonSpaceExceeded, fmt.Sprintf(
		"Etcd %s is at its quota of %s and takes only reads and deletes: Lodia frees what is no longer in use; if this stays, make room or raise the quota: https://docs.lodia.io/runbooks/etcd-full/",
		s.etcd.Name, s.Quota()))
}

func newCondition(status metav1.ConditionStatus, reason, message string) metav1.Condition {
	return metav1.Condition{Type: lodiav1alpha1.ConditionDatastoreReady, Status: status, Reason: reason, Message: message}
}

func (s *Store) MemberNote(members int32) string {
	etcd := s.etcd
	if etcd.Spec.Replicas < members {
		return fmt.Sprintf("highAvailability waits for Etcd %s to settle: every member on its current spec and available, etcd-druid's last scale completed", etcd.Name)
	}
	// The status that the apply returned can be newer than what membersHeld read.
	if kept, ready := keptMember(etcd); etcd.Spec.Replicas > members && !ready {
		return fmt.Sprintf("removing highAvailability waits for etcd-druid to list member %s, the one it keeps, as ready", kept)
	}
	return ""
}

// ApartNote is for a roll that cannot end by itself, since a member that has restarted and one that has not refuse each other.
// A StatefulSet makes a pod that is deleted alone again from the old revision (docs/decisions/etcd-druid-assumptions.md).
func (s *Store) ApartNote(rollout *Rollout) string {
	if s.Members() == 1 || !rolls(s.etcd, rollout) || rollout.sts.Status.UpdatedReplicas >= s.Members() {
		return ""
	}
	return fmt.Sprintf("the members of Etcd %s refuse each other's certificates until all have restarted: delete its pods, all at once, since one that is deleted alone starts with its old certificates again", s.etcd.Name)
}

// keptMember is the one that stays when highAvailability is removed.
func keptMember(etcd *druidv1alpha1.Etcd) (string, bool) {
	name := druidv1alpha1.GetOrdinalPodName(etcd.ObjectMeta, 0)
	return name, slices.ContainsFunc(etcd.Status.Members, func(member druidv1alpha1.EtcdMemberStatus) bool {
		return member.Name == name && member.Status == druidv1alpha1.EtcdMemberStatusReady
	})
}

// RequestName is what a refusal calls the request of RequestReconcile.
func (s *Store) RequestName() string {
	return fmt.Sprintf("the request that etcd-druid reconcile Etcd %s, the annotations %s and %s",
		s.etcd.Name, druidv1alpha1.DruidOperationAnnotation, lodiav1alpha1.EtcdReconcileRequestedAnnotation)
}

// Secrets are those that the Etcd mounts.
// One that is being deleted still counts, since etcd-druid holds a finalizer on it while an Etcd names it
// (etcd-druid@v0.40.1 internal/controller/secret/reconciler.go#L44-L101).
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

// Endpoint is etcd-druid's client Service of the Etcd of that name, at its default port, since Lodia renders none
// (etcd-druid@v0.40.1 api/core/v1alpha1/helper.go#L27-L30, #L249-L252).
// A member without a leader leaves it about 30 s later, by its readiness probe
// (etcd-druid@v0.40.1 internal/component/statefulset/builder.go#L620-L627).
//
// The name is for pods of the Etcd's own namespace, which resolve it with one query.
// kube-apiserver resolves it for each of its many clients, and each query waits a second for a first nameserver that is dead.
func Endpoint(etcd string) (string, int32) {
	return druidv1alpha1.GetClientServiceName(metav1.ObjectMeta{Name: etcd}), druidapicommon.DefaultPortEtcdClient
}

// Snapshots can be a location that no status can hold: etcd-druid's schema takes any provider or none, no container, and a prefix and an endpoint of any length
// (etcd-druid@v0.40.1 api/core/v1alpha1/store.go#L13-L35).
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

// etcdChanged keeps out the new timestamps that etcd-druid writes into every Etcd's status every 15 seconds by default
// (etcd-druid@v0.40.1 api/config/v1alpha1/defaults.go#L104, charts/values.yaml#L63).
func etcdChanged() predicate.Funcs {
	return predicate.Funcs{UpdateFunc: func(e event.UpdateEvent) bool {
		before, ok := e.ObjectOld.(*druidv1alpha1.Etcd)
		after, ok2 := e.ObjectNew.(*druidv1alpha1.Etcd)
		return !ok || !ok2 || readinessInput(before) != readinessInput(after)
	}}
}

// rolloutChanged keeps out what no pass reads of the StatefulSet, the revisions and the conditions among it.
func rolloutChanged() predicate.Funcs {
	return predicate.Funcs{UpdateFunc: func(e event.UpdateEvent) bool {
		before, ok := e.ObjectOld.(*appsv1.StatefulSet)
		after, ok2 := e.ObjectNew.(*appsv1.StatefulSet)
		return !ok || !ok2 || rolloutInput(before) != rolloutInput(after)
	}}
}

type rolloutInputs struct {
	generation, observed                int64
	owner                               types.UID
	replicas, ready, updated, available int32
}

func rolloutInput(sts *appsv1.StatefulSet) rolloutInputs {
	input := rolloutInputs{
		generation: sts.Generation, observed: sts.Status.ObservedGeneration,
		replicas: sts.Status.Replicas, ready: sts.Status.ReadyReplicas, updated: sts.Status.UpdatedReplicas, available: sts.Status.AvailableReplicas,
	}
	if owner := metav1.GetControllerOfNoCopy(sts); owner != nil {
		input.owner = owner.UID
	}
	return input
}

// readinessInput has to hold what readiness, status.datastore, membersHeld, a restore's snapshot and a request read of an Etcd's status, since a change of anything else brings no pass.
func readinessInput(etcd *druidv1alpha1.Etcd) string {
	var b strings.Builder
	_, kept := keptMember(etcd)
	fmt.Fprintf(&b, "%d %t %d %t %t %t %q %t;", etcd.Generation, !etcd.DeletionTimestamp.IsZero(), ptr.Deref(etcd.Status.ObservedGeneration, 0),
		kept, etcd.IsReady(), druidv1alpha1.HasScaleOperationCompleted(etcd),
		etcd.Annotations[lodiav1alpha1.EtcdReconcileRequestedAnnotation], druidv1alpha1.HasReconcileOperationAnnotation(etcd.ObjectMeta))
	if last := etcd.Status.LastOperation; last != nil {
		fmt.Fprintf(&b, "%s %s/%s;", last.RunID, last.Type, last.State)
	}
	return b.String()
}
