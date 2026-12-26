// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package datastore runs a ControlPlane's etcd: it is a part of the builder's pass, and the backup reconciler, the daily rehearsal of backups and the sampler of etcd.
package datastore

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	clientv3 "go.etcd.io/etcd/client/v3"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	corev1ac "k8s.io/client-go/applyconfigurations/core/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"k8s.io/utils/clock"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/controller/pki"
	"go.lodia.io/lodia/internal/egress"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/faillog"
	"go.lodia.io/lodia/internal/objectstore"
	"go.lodia.io/lodia/internal/objectwrite"
	"go.lodia.io/lodia/internal/ownership"
	"go.lodia.io/lodia/internal/podstatus"
	"go.lodia.io/lodia/internal/statuswrite"
)

// Part is the part of the builder's pass that runs a ControlPlane's etcd, and its steps of a deletion.
// It writes no status, and answers what the pass found.
type Part struct {
	client.Client
	// Reader must not be a cache.
	Reader client.Reader
	Druid  *etcddruid.Engine
	// Revision is the running operator's, granted or not.
	Revision          string
	OperatorNamespace string
	Network           egress.Network
	// Resources are the operator configuration's defaults.resources.
	Resources  map[string]lodiav1alpha1.Resources
	EtcdClient func(ctx context.Context, etcd *etcddruid.Store) (*clientv3.Client, error)
	Clock      clock.PassiveClock
	Latches    *Latches
	Store      Store
	// RestoreLooks is how many etcds are looked into at once for a restore.
	RestoreLooks int32

	looks atomic.Int32
}

type Store interface {
	Delete(ctx context.Context, location objectstore.Location, credentials objectstore.Credentials) (objectstore.Progress, error)
}

// Memory is what the passes over one ControlPlane, of which there is one at a time, leave the next.
// Nothing in it is needed to go on.
type Memory struct {
	engine       etcddruid.Memory
	namespaceUID types.UID
	credentials  credentials
	// labelledAt is the version of the StatefulSet that the claim of every member was labelled at.
	labelledAt string
	members    membersLook
	// deletedSince is since when this process has acted on the deletion.
	deletedSince time.Time
	log          faillog.Log
}

// credentials is what a look at a class's credentials found, but never what they hold.
type credentials struct {
	class lodiav1alpha1.DatastoreClassGeneration
	at    time.Time
	found bool
	// moved says that a copy stayed as it was, since the Etcd is on another store than the class names, and waits that the class had no grant.
	moved, waits bool
}

// membersLook is the last look at the pods of an etcd that is short of a ready member.
type membersLook struct {
	ready, members int32
	// since is from when that many of them have been ready, and zero before this process has counted them.
	since, at time.Time
	unstarted string
}

// credentialsPeriod bounds how long an edit of a class's credentials goes unnoticed, since it brings no event.
const credentialsPeriod = time.Hour

// stands is how much longer the answer does.
func (c credentials) stands(now time.Time) time.Duration {
	period := time.Minute
	if c.found {
		period = credentialsPeriod
	}
	return c.at.Add(period).Sub(now)
}

// Look is the Etcd as a pass starts from it.
type Look struct {
	// etcd is this ControlPlane's, and foreign one that it does not control under the same name.
	etcd, foreign *etcddruid.Store
	rollout       *etcddruid.Rollout
	// live says that the API server was asked, and not the cache alone.
	live bool
}

// Rollout is what the Etcd says of itself.
type Rollout struct {
	// Revision is the operator revision that rendered it.
	Revision string
	Count    lodiav1alpha1.RolloutCount
}

func rolloutOf(etcd *etcddruid.Store, rollout *etcddruid.Rollout) *Rollout {
	if etcd == nil {
		return nil
	}
	return &Rollout{
		Revision: etcd.Revision(),
		Count:    lodiav1alpha1.RolloutCount{DesiredReplicas: new(etcd.Members()), ReadyReplicas: new(etcd.ReadyMembers(rollout)), UpdatedReplicas: etcd.UpdatedMembers(rollout)},
	}
}

// Rollout is nil without an Etcd of this ControlPlane's.
func (l *Look) Rollout() *Rollout { return rolloutOf(l.etcd, l.rollout) }

// Look goes by the cache, but for an Etcd that the record counts and the cache does not show.
// One that lost its label is outside the cache, and still runs.
func (r *Part) Look(ctx context.Context, cp *lodiav1alpha1.ControlPlane, memory *Memory) (*Look, error) {
	look, err := r.look(ctx, r.Client, cp, memory)
	if err == nil && look.etcd == nil && look.foreign == nil && cp.Status.Datastore.DesiredReplicas != nil {
		return r.lookLive(ctx, cp, memory)
	}
	return look, err
}

func (r *Part) lookLive(ctx context.Context, cp *lodiav1alpha1.ControlPlane, memory *Memory) (*Look, error) {
	look, err := r.look(ctx, r.Reader, cp, memory)
	if err != nil {
		return nil, err
	}
	look.live = true
	return look, nil
}

func (r *Part) look(ctx context.Context, reader client.Reader, cp *lodiav1alpha1.ControlPlane, memory *Memory) (*Look, error) {
	etcd, err := r.Druid.Get(ctx, reader, cp)
	if err != nil {
		return nil, err
	}
	// The apply would take over an Etcd of another ControlPlane's or of nobody's, and this one would start on another tenant's data.
	if etcd != nil && !etcd.ControlledBy(cp) {
		return &Look{foreign: etcd}, nil
	}
	rollout, err := r.Druid.Rollout(ctx, r.Client, r.Reader, &memory.engine, etcd)
	if err != nil {
		return nil, err
	}
	return &Look{etcd: etcd, rollout: rollout}, nil
}

// Hold puts the part's finalizer on cp, and returns the copy that the pass goes on with.
// One that is paused or being deleted by now gets none, and the pass goes by that.
func (r *Part) Hold(ctx context.Context, cp *lodiav1alpha1.ControlPlane) (*lodiav1alpha1.ControlPlane, error) {
	if controllerutil.ContainsFinalizer(cp, lodiav1alpha1.DatastoreFinalizer) {
		return cp, nil
	}
	return r.setFinalizer(ctx, cp, func(next *lodiav1alpha1.ControlPlane) {
		if !ptr.Deref(next.Spec.Paused, false) && next.DeletionTimestamp.IsZero() {
			controllerutil.AddFinalizer(next, lodiav1alpha1.DatastoreFinalizer)
		}
	})
}

// setFinalizer patches and never applies: an apply would create a ControlPlane that the cache still shows after its deletion.
func (r *Part) setFinalizer(ctx context.Context, cp *lodiav1alpha1.ControlPlane, set func(*lodiav1alpha1.ControlPlane)) (*lodiav1alpha1.ControlPlane, error) {
	return statuswrite.Finalizers(ctx, statuswrite.Writer{Client: r.Client, Manager: contract.BuilderFieldManager}, cp, set)
}

// Built is what the part leaves.
type Built struct {
	// Err holds the refusals, too, and Again is when the part wants to come back.
	Err   error
	Again time.Duration
	// Tries are what a held pass has yet to try.
	Tries []objectwrite.Object
	// Rollout is of the last Etcd that the part had an answer about, and nil without one of this ControlPlane's.
	Rollout *Rollout
	// Released says that the deletion has let the ControlPlane go, whose status nobody writes any more.
	Released bool

	generation int64
	// known says that the part could look, and found is what DatastoreReady is made of then.
	known     bool
	found     statuswrite.Found
	datastore lodiav1alpha1.DatastoreStatus
	// snapshots and restore are nil where the record stands.
	snapshots *lodiav1alpha1.SnapshotLocation
	restore   *lodiav1alpha1.RestoreStatus
}

// Serves says whether etcd serves.
func (b *Built) Serves() bool {
	return b.found.Counted != nil && b.found.Counted.Status == metav1.ConditionTrue
}

// Lay puts what was found over next, a copy of the ControlPlane, and nothing where the part could not look.
// It comes after what completes status.memberRestore.
func (b *Built) Lay(next *lodiav1alpha1.ControlPlane, writes *objectwrite.Pass) {
	if !b.known {
		return
	}
	next.Status.Datastore = b.datastore
	if b.snapshots != nil {
		next.Status.Snapshots = *b.snapshots
	}
	if b.restore != nil {
		next.Status.Restore = *b.restore
	}
	found := b.found
	if record := next.Status.MemberRestore; found.Counted != nil && record != (lodiav1alpha1.MemberRestoreStatus{}) && record.CompletionTime == nil {
		found.Notes = append(slices.Clone(found.Notes), metav1.Condition{Reason: lodiav1alpha1.ReasonMemberRestored, Message: restoredMessage(record)})
	}
	standing, untold := writes.Refusals(lodiav1alpha1.ConditionDatastoreReady)
	found.Refused, found.Untold = standing, slices.Concat(untold, found.Untold)
	if c := statuswrite.Report(meta.FindStatusCondition(next.Status.Conditions, lodiav1alpha1.ConditionDatastoreReady), b.generation, found); c != nil {
		c.Type = lodiav1alpha1.ConditionDatastoreReady
		meta.SetStatusCondition(&next.Status.Conditions, *c)
	}
}

func restoredMessage(record lodiav1alpha1.MemberRestoreStatus) string {
	at := record.DetectionTime.UTC().Format(time.RFC3339)
	const roll = "Lodia rolls the API server, then the controller manager and the scheduler"
	if record.From == lodiav1alpha1.MemberRestoreFromEmpty {
		return fmt.Sprintf("member %s was found started empty at %s: every write is lost and the tenant's cluster starts again from nothing; %s", record.Member, at, roll)
	}
	return fmt.Sprintf("member %s was found restored from the store's snapshots at %s: the writes etcd acknowledged after the last delta snapshot are lost; %s", record.Member, at, roll)
}

// held says whether cp waits for the grant of the running operator revision (docs/decisions/release-by-grant.md).
func (r *Part) held(cp *lodiav1alpha1.ControlPlane) bool {
	return cp.Status.Target == nil || cp.Status.Target.OperatorRevision != r.Revision
}

// pass is what one pass over a ControlPlane has found and decided so far.
type pass struct {
	cp     *lodiav1alpha1.ControlPlane
	writes *objectwrite.Pass
	memory *Memory
	// current is the Etcd that the pass started from, and etcd the last one that it had an answer about.
	current, etcd *etcddruid.Store
	rollout       *etcddruid.Rollout
	claims        []corev1.PersistentVolumeClaim
	class         *lodiav1alpha1.DatastoreClass
	secrets       []metav1.PartialObjectMetadata
	// certificates is nil where this process has no answer yet.
	certificates *pki.Answer
	generation   int
	namespaceUID types.UID
	check        restoreCheck
	members      int32
	rendered     *etcddruid.Store
	// looked says that the pass knows whether the credentials of the class are there.
	looked bool
	// copied says that rendered is the stored Etcd, which a held pass applies, and keep that the Etcd keeps what its class gave it.
	copied, keep bool
	tries        []objectwrite.Object
	// refused is for the log, and failed is a call that got no answer, which stops what goes by it alone.
	refused, failed error
	// awaited is what keeps the first Etcd from being written.
	awaited *metav1.Condition
	notes   []metav1.Condition
	again   time.Duration
	// snapshots is where a restore's copy goes, which status.snapshots has to record first.
	snapshots *lodiav1alpha1.SnapshotLocation
}

// waits ends the steps, since there is no Etcd to go on with.
func (p *pass) waits(reason, message string, again time.Duration) {
	p.awaited, p.again = new(notReady(reason, message)), again
}

func (p *pass) note(reason, message string) {
	if message != "" {
		p.notes = append(p.notes, metav1.Condition{Reason: reason, Message: message})
	}
}

// apply returns the calls that got no answer.
func (p *pass) apply(ctx context.Context, objects ...objectwrite.Object) ([]objectwrite.Result, error) {
	results := p.writes.Apply(ctx, objects...)
	refused, failed := objectwrite.Errors(results)
	p.refused = errors.Join(p.refused, refused)
	return results, failed
}

// Build runs the etcd: it creates or applies the Etcd with all that it needs, and asks etcd-druid to reconcile it.
// What fails or is refused leaves what the look found, so that what serves goes on.
func (r *Part) Build(ctx context.Context, cp *lodiav1alpha1.ControlPlane, writes *objectwrite.Pass, memory *Memory, look *Look, secrets []metav1.PartialObjectMetadata, certificates *pki.Answered) *Built {
	p := &pass{cp: cp, writes: writes, memory: memory, secrets: secrets, certificates: certificates.Answer}
	if certificates.Fresh {
		p.knowGeneration(certificates.Answer.EtcdGeneration)
	}
	if err := r.start(ctx, p, look); err != nil {
		return &Built{Err: err}
	}
	failed := r.takeSteps(ctx, p)
	if p.etcd != nil {
		failed = errors.Join(failed, r.applyEtcdPolicies(ctx, p))
	}
	failed = errors.Join(p.failed, failed)
	if failed == nil {
		writes.Whole(lodiav1alpha1.ConditionDatastoreReady)
	}
	unstarted := r.unstarted(ctx, p)
	out := &Built{
		Err: errors.Join(p.refused, failed), Again: p.again, Tries: p.tries, Rollout: rolloutOf(p.etcd, p.rollout),
		generation: cp.Generation, known: true, snapshots: p.snapshots, datastore: datastoreStatus(cp, p.etcd, p.rollout),
		found: statuswrite.Found{Awaited: p.awaited, Behind: r.held(cp) || failed != nil, Notes: p.notes},
	}
	if p.etcd != nil {
		out.found.Counted = new(p.check.reported(cp, p.etcd.Readiness(p.rollout, missingSecrets(p.etcd, p.secrets), unstarted)))
		out.snapshots = new(snapshotsStatus(p.etcd))
		// A record under one of the first two reasons can name the missing credentials in its message alone.
		if !p.looked {
			out.found.Untold = []string{lodiav1alpha1.ReasonRefused, lodiav1alpha1.ReasonObjectsControlledElsewhere, lodiav1alpha1.ReasonSecretNotFound}
		}
	}
	if p.check.restored != (lodiav1alpha1.RestoreStatus{}) {
		out.restore = &p.check.restored
	}
	return out
}

// unstarted is why a member does not start, as the last look found it, and empty once every member is ready.
// It has the pass come back for the next look, since no watch brings the members' pods.
func (r *Part) unstarted(ctx context.Context, p *pass) string {
	created, look := p.rollout.Created(), &p.memory.members
	if p.etcd == nil || created.IsZero() {
		return ""
	}
	now, ready, members := r.Clock.Now(), p.etcd.ReadyMembers(p.rollout), p.etcd.Members()
	switch {
	case look.since.IsZero():
		// A new process looks at once at what may have stood still.
		*look = membersLook{ready: ready, members: members, since: now.Add(-podstatus.First)}
	// The member that the last look named may be the one that is ready now.
	case look.ready != ready || look.members != members:
		*look = membersLook{ready: ready, members: members, since: now}
	}
	if created.After(look.since) {
		*look = membersLook{ready: ready, members: members, since: created}
	}
	if ready == members {
		return ""
	}
	due := look.since.Add(podstatus.First)
	if !look.at.IsZero() {
		due = look.at.Add(podstatus.Again(look.at.Sub(look.since)))
	}
	if !now.Before(due) {
		found, err := r.Druid.Unstarted(ctx, r.Reader, p.etcd, p.rollout)
		p.memory.log.Info(ctx, now, "could not list the members of etcd", err)
		if err == nil {
			look.unstarted = found
		}
		look.at, due = now, now.Add(podstatus.Again(now.Sub(look.since)))
	}
	p.again = consistency.Soonest(p.again, due.Sub(now))
	return look.unstarted
}

// start reads what the part reports even where it then fails.
func (r *Part) start(ctx context.Context, p *pass, look *Look) error {
	if look.etcd == nil && look.foreign == nil && !look.live {
		var err error
		if look, err = r.lookLive(ctx, p.cp, p.memory); err != nil {
			return err
		}
	}
	p.current, p.etcd, p.rollout = look.etcd, look.etcd, look.rollout
	if look.foreign != nil {
		p.waits(lodiav1alpha1.ReasonVolumesExist, look.foreign.Foreign(), time.Minute)
	}
	return nil
}

func (r *Part) takeSteps(ctx context.Context, p *pass) error {
	for _, step := range []func(context.Context, *pass) error{r.readInputs, r.applyJobPolicies, r.holdClass, r.renderEtcd, r.gateFirstEtcd, r.applyEtcd} {
		if p.awaited != nil {
			return nil
		}
		if err := step(ctx, p); err != nil {
			return err
		}
	}
	return nil
}

func (r *Part) readInputs(ctx context.Context, p *pass) error {
	cp, current := p.cp, p.current
	if current == nil {
		var err error
		if p.claims, err = r.claims(ctx, cp); err != nil {
			return err
		}
	}
	name, byClaims := className(cp, current, p.claims)
	class, unresolved, err := r.class(ctx, name, byClaims)
	if err != nil {
		return err
	}
	// An Etcd whose class is gone keeps what that and the defaults gave it, and still takes new certificates.
	if class == nil && current == nil {
		p.awaited = &unresolved
		// Claims are outside the cache, so deleting them brings no event.
		if byClaims {
			p.again = time.Minute
		}
		return nil
	}
	p.class = class
	if p.certificates != nil {
		p.generation = p.certificates.EtcdGeneration
	}
	if named, ok := r.Druid.NamedGeneration(cp.Name, current); ok && named > p.generation {
		p.generation = named
	}
	if p.generation == 0 {
		var roles []string
		for _, role := range contract.EtcdCertificateRoles() {
			roles = append(roles, string(role))
		}
		p.waits(lodiav1alpha1.ReasonWaitingForCertificates, fmt.Sprintf("waiting for a complete generation of the etcd certificates that this ControlPlane controls: the Secrets %s-etcd-{%s}-<g> labelled %s=%s",
			cp.Name, strings.Join(roles, ","), lodiav1alpha1.ControlPlaneLabel, cp.Name), 0)
		return nil
	}
	if current == nil {
		if foreign := foreignClaims(cp, p.claims); len(foreign) > 0 {
			p.waits(lodiav1alpha1.ReasonVolumesExist, fmt.Sprintf("the claims %s of another ControlPlane stand where the etcd of %s would be created: delete them to start empty, or keep them, and this ControlPlane waits",
				strings.Join(foreign, ", "), cp.Name), time.Minute)
		}
	}
	return nil
}

func (r *Part) holdClass(ctx context.Context, p *pass) error {
	class := p.class
	if class == nil {
		p.looked = true
		return nil
	}
	// An edit of the class waits for its grant, and so does a class created again under the name
	// (docs/decisions/upgrades-and-maintenance-windows.md).
	// A new Etcd takes the class as it is.
	waits := p.current != nil && generationOf(class) != grantedClass(p.cp)
	if waits {
		p.keep = true
		if recorded, _ := p.current.RecordedClass(); recorded.DatastoreClassGeneration != generationOf(class) {
			generation := strconv.FormatInt(class.Generation, 10)
			if recorded.UID != class.UID {
				generation += " of UID " + string(class.UID)
			}
			p.note("", fmt.Sprintf("DatastoreClass %s generation %s waits for status.target.datastoreClass", class.Name, generation))
		}
	}
	if class.Spec.Backup == (lodiav1alpha1.EtcdBackup{}) {
		p.looked = true
		return nil
	}
	var err error
	if p.namespaceUID, err = r.rememberedNamespaceUID(ctx, p); err != nil {
		return err
	}
	look := credentials{
		class: generationOf(class), at: r.Clock.Now(), waits: waits,
		// The sidecar mounts <cp>-etcd-backup, so the keys of a store must not come before the Etcd names it.
		// While a granted move waits for etcd-druid, the sidecar does have the new keys and still the old store.
		moved: p.current != nil && (r.held(p.cp) || waits) && !p.current.OnStore(p.cp, class.Spec.Backup, p.namespaceUID),
	}
	stopped, err := r.copyCredentials(ctx, p, class, look)
	if err != nil {
		return err
	}
	again := p.memory.credentials.stands(look.at)
	if stopped == nil {
		p.again = consistency.Soonest(p.again, again)
		return nil
	}
	again = consistency.Soonest(again, time.Minute)
	if p.current == nil {
		p.waits(lodiav1alpha1.ReasonProvisioning, fmt.Sprintf("DatastoreClass %s cannot be applied yet: %s", class.Name, stopped.cause), again)
		return nil
	}
	// The class is held whole: the rest of an edit could add a store whose credentials cannot be copied.
	p.keep, p.again = true, again
	p.note(stopped.reason, fmt.Sprintf("DatastoreClass %s is held: %s", class.Name, stopped.cause))
	return nil
}

func grantedClass(cp *lodiav1alpha1.ControlPlane) lodiav1alpha1.DatastoreClassGeneration {
	if cp.Status.Target == nil {
		return lodiav1alpha1.DatastoreClassGeneration{}
	}
	return cp.Status.Target.DatastoreClass
}

func generationOf(class *lodiav1alpha1.DatastoreClass) lodiav1alpha1.DatastoreClassGeneration {
	return lodiav1alpha1.DatastoreClassGeneration{UID: class.UID, Generation: class.Generation}
}

// rememberedNamespaceUID is read once, since a ControlPlane does not outlive its Namespace.
func (r *Part) rememberedNamespaceUID(ctx context.Context, p *pass) (types.UID, error) {
	if p.memory.namespaceUID == "" {
		uid, err := r.namespaceUID(ctx, p.cp)
		if err != nil {
			return "", err
		}
		p.memory.namespaceUID = uid
	}
	return p.memory.namespaceUID, nil
}

func (r *Part) namespaceUID(ctx context.Context, cp *lodiav1alpha1.ControlPlane) (types.UID, error) {
	namespace := &corev1.Namespace{}
	if err := r.Reader.Get(ctx, client.ObjectKey{Name: cp.Namespace}, namespace); err != nil {
		return "", fmt.Errorf("read Namespace %s: %w", cp.Namespace, err)
	}
	return namespace.UID, nil
}

func (r *Part) renderEtcd(ctx context.Context, p *pass) error {
	if err := r.restoreMembers(ctx, p); err != nil {
		return err
	}
	if p.copied = p.current != nil && r.held(p.cp); p.copied {
		p.rendered = r.Druid.Copy(p.cp, p.current, p.rollout, p.generation)
		p.note("", p.current.KeptCap(p.class))
		return nil
	}
	var capped string
	p.rendered, capped = r.render(p)
	if p.keep {
		capped = p.current.KeptCap(p.class)
	}
	p.note("", capped)
	return nil
}

// render is what the running revision makes of the Etcd.
func (r *Part) render(p *pass) (*etcddruid.Store, string) {
	class := p.class
	if p.keep {
		class = nil
	}
	rendered, capped := r.Druid.Render(p.cp, class, p.namespaceUID, p.generation, p.current, p.claims, p.rollout, p.members, r.Resources)
	rendered.Stamp(r.Revision)
	return rendered, capped
}

func (r *Part) applyEtcd(ctx context.Context, p *pass) error {
	applied, err := r.object(p, p.rendered)
	if err != nil {
		return err
	}
	applied.Always = true
	if p.copied {
		granted, _ := r.render(p)
		grant, err := r.object(p, granted)
		if err != nil {
			return err
		}
		// The cache can lack the Etcd, whose apply then reads as its creation, and the grant's write is still another.
		grant.Grant, applied.Grant = grant.Render, grant.Render
		p.tries = append(p.tries, grant)
	}
	results, err := p.apply(ctx, applied)
	if err != nil || results[0].Refused != nil || results[0].Owner != nil {
		return err
	}
	p.etcd = r.Druid.StoreOf(results[0].Stored)
	if !p.copied {
		p.note("", p.etcd.MemberNote(p.members))
	}
	p.failed = errors.Join(p.failed, r.labelMembersClaims(ctx, p))

	requested, waiting, err := r.Druid.RequestReconcile(ctx, r.Client, r.Reader, r.Clock, &p.memory.engine, p.etcd)
	p.note("", waiting)
	if requested == nil {
		return err
	}
	applied.Named, applied.Apart = p.etcd.RequestName(), true
	switch {
	case apistatus.Refused(err):
		p.refused = errors.Join(p.refused, err)
		p.writes.Judge(applied, objectwrite.Result{Refused: err})
	case err != nil:
		// It conflicted: the next pass asks again, and a refusal stands until that has its answer.
		p.writes.Judge(applied, objectwrite.Result{Failed: err})
	}
	p.etcd = requested
	if !requested.Served() {
		p.again = consistency.Soonest(p.again, r.Druid.Poll)
	}
	// The answer can show a request as served that the cached Etcd did not.
	// Otherwise the first look stands, since the cache can be behind it.
	if !r.Druid.RolloutDue(&p.memory.engine, requested) {
		return nil
	}
	rollout, err := r.Druid.Rollout(ctx, r.Client, r.Reader, &p.memory.engine, requested)
	if err != nil {
		p.rollout = p.rollout.Older()
		return err
	}
	p.rollout = rollout
	return nil
}

// object is an Etcd with the words for its refusal.
func (r *Part) object(p *pass, etcd *etcddruid.Store) (objectwrite.Object, error) {
	content, err := etcd.Content()
	return objectwrite.Object{
		Render: content, Condition: lodiav1alpha1.ConditionDatastoreReady, Named: sent(p, etcd),
		Explain: func(ctx context.Context, refused error) (string, error) { return r.whyRefused(ctx, etcd, refused) },
	}, err
}

func sent(p *pass, rendered *etcddruid.Store) string {
	if p.copied && rendered == p.rendered {
		return fmt.Sprintf("Etcd %s on certificate generation %d, the rest of its spec as stored", rendered.Name(), p.generation)
	}
	class, _ := rendered.Class()
	return fmt.Sprintf("Etcd %s on certificate generation %d with the fields of DatastoreClass %s generation %s", rendered.Name(), p.generation, class, rendered.ClassGeneration())
}

func (r *Part) whyRefused(ctx context.Context, rendered *etcddruid.Store, refused error) (string, error) {
	held, explained, err := r.Druid.HeldEmpty(ctx, r.Reader, rendered, refused)
	var why string
	if len(held) > 0 {
		why = "the apply empties " + strings.Join(held, ", and ") + "; the API server leaves an object emptied while another manager holds it null, or empty without the fields it requires, and the Etcd's schema refuses either"
	}
	switch {
	case len(held) == 0:
		why = apistatus.Why(refused)
	case !explained:
		why += "; its whole answer: " + apistatus.Why(refused)
	}
	return why, err
}

// className is the class that the Etcd records, or else this ControlPlane's claims, so that an Etcd created again over them keeps it.
func className(cp *lodiav1alpha1.ControlPlane, current *etcddruid.Store, claims []corev1.PersistentVolumeClaim) (string, bool) {
	if current != nil {
		if recorded, ok := current.Class(); ok {
			return recorded, false
		}
	} else if i := slices.IndexFunc(claims, func(claim corev1.PersistentVolumeClaim) bool {
		return claim.Labels[lodiav1alpha1.ControlPlaneUIDLabel] == string(cp.UID) && claim.Annotations[lodiav1alpha1.DatastoreClassAnnotation] != ""
	}); i >= 0 {
		return claims[i].Annotations[lodiav1alpha1.DatastoreClassAnnotation], true
	}
	return cp.Spec.DatastoreClassName, false
}

func (r *Part) class(ctx context.Context, name string, byClaims bool) (*lodiav1alpha1.DatastoreClass, metav1.Condition, error) {
	if name != "" {
		class := &lodiav1alpha1.DatastoreClass{}
		if err := r.Get(ctx, client.ObjectKey{Name: name}, class); err != nil {
			if apierrors.IsNotFound(err) && byClaims {
				return nil, notReady(lodiav1alpha1.ReasonDatastoreClassNotFound, "DatastoreClass "+name+", which the claims of this ControlPlane record, does not exist"), nil
			}
			if apierrors.IsNotFound(err) {
				return nil, notReady(lodiav1alpha1.ReasonDatastoreClassNotFound, "DatastoreClass "+name+" does not exist"), nil
			}
			return nil, metav1.Condition{}, err
		}
		return class, metav1.Condition{}, nil
	}
	classes := &lodiav1alpha1.DatastoreClassList{}
	if err := r.List(ctx, classes); err != nil {
		return nil, metav1.Condition{}, err
	}
	var defaults []*lodiav1alpha1.DatastoreClass
	for i := range classes.Items {
		if classes.Items[i].Annotations[lodiav1alpha1.DefaultClassAnnotation] == "true" {
			defaults = append(defaults, &classes.Items[i])
		}
	}
	switch len(defaults) {
	case 1:
		return defaults[0], metav1.Condition{}, nil
	case 0:
		return nil, notReady(lodiav1alpha1.ReasonDatastoreClassNotFound, "no DatastoreClass is annotated "+lodiav1alpha1.DefaultClassAnnotation+`: "true"`), nil
	default:
		names := make([]string, 0, len(defaults))
		for _, class := range defaults {
			names = append(names, class.Name)
		}
		slices.Sort(names)
		return nil, notReady(lodiav1alpha1.ReasonDatastoreClassAmbiguous, fmt.Sprintf("%d DatastoreClasses are annotated %s: %q, exactly one may be: %s",
			len(defaults), lodiav1alpha1.DefaultClassAnnotation, "true", strings.Join(names, ", "))), nil
	}
}

func (r *Part) secret(ctx context.Context, cp *lodiav1alpha1.ControlPlane, name string, secrets []metav1.PartialObjectMetadata) (*metav1.PartialObjectMetadata, error) {
	if i := slices.IndexFunc(secrets, func(s metav1.PartialObjectMetadata) bool { return s.Name == name }); i >= 0 {
		return &secrets[i], nil
	}
	secret := &metav1.PartialObjectMetadata{}
	secret.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Secret"))
	if err := r.Reader.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: name}, secret); err != nil {
		return nil, client.IgnoreNotFound(err)
	}
	return secret, nil
}

func missingSecrets(etcd *etcddruid.Store, secrets []metav1.PartialObjectMetadata) []string {
	return slices.DeleteFunc(etcd.Secrets(), func(name string) bool {
		return slices.ContainsFunc(secrets, func(s metav1.PartialObjectMetadata) bool { return s.Name == name })
	})
}

// claims goes by the name, as the StatefulSet does when it attaches one, and not by a label, which a claim made by hand lacks.
func (r *Part) claims(ctx context.Context, cp *lodiav1alpha1.ControlPlane) ([]corev1.PersistentVolumeClaim, error) {
	list := &corev1.PersistentVolumeClaimList{}
	if err := r.Reader.List(ctx, list, client.InNamespace(cp.Namespace)); err != nil {
		return nil, err
	}
	var claims []corev1.PersistentVolumeClaim
	for _, claim := range list.Items {
		if _, ok := r.Druid.ClaimOrdinal(cp.Name, claim.Name); ok {
			claims = append(claims, claim)
		}
	}
	return claims, nil
}

func memberCount(cp *lodiav1alpha1.ControlPlane) int32 {
	if cp.Spec.HighAvailability != (lodiav1alpha1.HighAvailability{}) {
		return 3
	}
	return 1
}

// claimedMembers counts up to the highest ordinal, so that a member whose claim is gone counts, too.
func (r *Part) claimedMembers(cp string, claims []corev1.PersistentVolumeClaim, limit int32) int32 {
	held := 1
	for _, claim := range claims {
		if ordinal, ok := r.Druid.ClaimOrdinal(cp, claim.Name); ok {
			held = max(held, min(ordinal, int(limit)-1)+1)
		}
	}
	return int32(held)
}

// foreignClaims are those without this ControlPlane's UID (docs/decisions/etcd-data-belongs-to-a-uid.md).
func foreignClaims(cp *lodiav1alpha1.ControlPlane, claims []corev1.PersistentVolumeClaim) []string {
	var foreign []string
	for _, claim := range claims {
		if claim.Labels[lodiav1alpha1.ControlPlaneUIDLabel] != string(cp.UID) {
			foreign = append(foreign, claim.Name)
		}
	}
	slices.Sort(foreign)
	return foreign
}

// labelMembersClaims lists the claims, which are outside the cache, until each member's is labelled, and again once the StatefulSet has changed.
func (r *Part) labelMembersClaims(ctx context.Context, p *pass) error {
	version := p.rollout.Version()
	if version != "" && version == p.memory.labelledAt {
		return nil
	}
	class, _ := p.etcd.Class()
	labelled, err := r.labelClaims(ctx, p.cp, class)
	if err != nil {
		return err
	}
	members, of := 0, int(p.etcd.Members())
	for _, claim := range labelled {
		if ordinal, ok := r.Druid.ClaimOrdinal(p.cp.Name, claim); ok && ordinal < of {
			members++
		}
	}
	if members == of {
		p.memory.labelledAt = version
	}
	return nil
}

// labelClaims has the claims carry what their reclaim goes by, the UID and the class, since they outlive the Etcd.
// It returns the names of those that do.
func (r *Part) labelClaims(ctx context.Context, cp *lodiav1alpha1.ControlPlane, class string) ([]string, error) {
	claims, err := r.claims(ctx, cp)
	if err != nil {
		return nil, err
	}
	var labelled []string
	var failed error
	for i := range claims {
		claim := &claims[i]
		if _, ok := claim.Labels[lodiav1alpha1.ControlPlaneUIDLabel]; !ok {
			patch := client.MergeFrom(claim.DeepCopy())
			metav1.SetMetaDataLabel(&claim.ObjectMeta, lodiav1alpha1.ControlPlaneUIDLabel, string(cp.UID))
			metav1.SetMetaDataAnnotation(&claim.ObjectMeta, lodiav1alpha1.DatastoreClassAnnotation, class)
			if err := r.Patch(ctx, claim, patch, client.FieldOwner(contract.BuilderFieldManager)); err != nil {
				failed = errors.Join(failed, writeOf("PersistentVolumeClaim "+claim.Name, client.IgnoreNotFound(err)))
				continue
			}
		}
		labelled = append(labelled, claim.Name)
	}
	return labelled, failed
}

// blocked is why a class's credentials cannot be copied, with a reason where no refusal gives one.
type blocked struct {
	reason, cause string
}

// credentialsDue says whether look has to be made, or the last one's answer stands.
func (r *Part) credentialsDue(ctx context.Context, p *pass, look credentials) bool {
	last, name := p.memory.credentials, lodiav1alpha1.EtcdBackupSecret.Name(p.cp.Name)
	// Its content is not known before the look.
	copied := objectwrite.Object{
		Render:    &corev1.Secret{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Secret"}, ObjectMeta: metav1.ObjectMeta{Namespace: p.cp.Namespace, Name: name}},
		Condition: lodiav1alpha1.ConditionDatastoreReady,
	}
	switch {
	case last.class != look.class || last.stands(look.at) <= 0:
		return true
	case !last.found:
		return false
	case p.writes.Tries(copied):
		return true
	case !last.moved:
		return !p.writes.Unchanged(ctx, copied)
	case !look.moved || last.waits != look.waits:
		return true
	}
	return !slices.ContainsFunc(p.secrets, func(s metav1.PartialObjectMetadata) bool { return s.Name == name })
}

// copyCredentials puts the class's Secret where etcd-druid mounts it from, the Etcd's namespace.
// A copy that exists stays as it is where look is of an Etcd on another store.
func (r *Part) copyCredentials(ctx context.Context, p *pass, class *lodiav1alpha1.DatastoreClass, look credentials) (*blocked, error) {
	cp, store := p.cp, class.Spec.Backup.Store
	missing := &blocked{lodiav1alpha1.ReasonSecretNotFound, fmt.Sprintf("its credentials Secret %s/%s is missing", store.SecretRef.Namespace, store.SecretRef.Name)}
	if !r.credentialsDue(ctx, p, look) {
		p.looked = true
		if !p.memory.credentials.found {
			return missing, nil
		}
		return nil, nil
	}
	// A look that ends without an answer is made again.
	p.memory.credentials = credentials{}
	source := &corev1.Secret{}
	err := r.Reader.Get(ctx, client.ObjectKey{Namespace: store.SecretRef.Namespace, Name: store.SecretRef.Name}, source)
	p.looked = client.IgnoreNotFound(err) == nil
	if err != nil {
		if apierrors.IsNotFound(err) {
			p.memory.credentials = look
			return missing, nil
		}
		return nil, fmt.Errorf("read the credentials Secret %s/%s of DatastoreClass %s: %w", store.SecretRef.Namespace, store.SecretRef.Name, class.Name, err)
	}
	look.found = true
	name := lodiav1alpha1.EtcdBackupSecret.Name(cp.Name)
	existing, err := r.secret(ctx, cp, name, p.secrets)
	if err != nil {
		return nil, err
	}
	p.know(existing)
	secret, err := copyContent(cp, credentialsData(source, store.Region), existing == nil || held(existing))
	if err != nil {
		return nil, err
	}
	copied := objectwrite.Object{Render: secret, Condition: lodiav1alpha1.ConditionDatastoreReady, Always: true}
	unwritten := &blocked{cause: "Secret " + name + " cannot be written"}
	if existing != nil {
		if ref := ownership.ControlledElsewhere(existing, cp); ref != nil {
			// The predecessor that this copy was kept for is gone, so nothing needs it any more.
			if !existing.DeletionTimestamp.IsZero() && controllerutil.ContainsFinalizer(existing, lodiav1alpha1.DatastoreFinalizer) {
				if err := r.ReleaseCopy(ctx, existing); err != nil {
					return nil, err
				}
			}
			p.writes.Judge(copied, objectwrite.Result{Name: "Secret " + name, Owner: ref})
			return unwritten, nil
		}
		if look.moved {
			// The grant's first pass would copy nothing for a class that still waits.
			if !look.waits {
				p.writes.Look(ctx, copied)
				p.tries = append(p.tries, copied)
			}
			p.memory.credentials = look
			return nil, nil
		}
	}
	results, failed := p.apply(ctx, copied)
	if failed != nil {
		return nil, failed
	}
	if !results[0].Applied {
		return unwritten, nil
	}
	if written, ok := results[0].Stored.(*metav1.PartialObjectMetadata); ok {
		p.know(written)
	}
	look.moved = false
	p.memory.credentials = look
	return nil, nil
}

// know adds what the cache does not list to the Secrets that missingSecrets goes by.
func (p *pass) know(secret *metav1.PartialObjectMetadata) {
	if secret != nil && !slices.ContainsFunc(p.secrets, func(s metav1.PartialObjectMetadata) bool { return s.Name == secret.Name }) {
		p.secrets = append(p.secrets, *secret)
	}
}

// knowGeneration is for the etcd certificates that this pass has read or written itself, some of them maybe too late for the cache.
func (p *pass) knowGeneration(generation int) {
	for _, role := range contract.EtcdCertificateRoles() {
		p.know(&metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{Name: contract.EtcdCertificateSecretName(p.cp.Name, role, generation)}})
	}
}

func credentialsData(source *corev1.Secret, region string) map[string][]byte {
	data := maps.Clone(source.Data)
	// The sidecar reads the region from the Secret.
	if region != "" {
		if data == nil {
			data = map[string][]byte{}
		}
		data["region"] = []byte(region)
	}
	return data
}

func copyContent(cp *lodiav1alpha1.ControlPlane, data map[string][]byte, held bool) (*unstructured.Unstructured, error) {
	secret := corev1ac.Secret(lodiav1alpha1.EtcdBackupSecret.Name(cp.Name), cp.Namespace).
		WithLabels(map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name}).
		WithOwnerReferences(metav1ac.OwnerReference().
			WithAPIVersion(lodiav1alpha1.GroupVersion.String()).
			WithKind("ControlPlane").
			WithName(cp.Name).
			WithUID(cp.UID).
			WithController(true).
			WithBlockOwnerDeletion(true)).
		WithData(data)
	if held {
		secret.WithFinalizers(lodiav1alpha1.DatastoreFinalizer)
	}
	return consistency.Content(secret)
}

// held is false for a copy that is being deleted without the finalizer: the API server refuses to add one then
// (k8s.io/apimachinery@v0.37.3 pkg/api/validation/objectmeta.go#L126-L134).
func held(copied client.Object) bool {
	return copied.GetDeletionTimestamp().IsZero() || controllerutil.ContainsFinalizer(copied, lodiav1alpha1.DatastoreFinalizer)
}

func (r *Part) reclaimClaims(ctx context.Context, cp *lodiav1alpha1.ControlPlane, memory *Memory) error {
	keeping := func(claim, why string) {
		memory.log.Info(ctx, r.Clock.Now(), "keeping the claim", errors.New(why), "claim", claim)
	}
	claims, err := r.claims(ctx, cp)
	if err != nil {
		return err
	}
	for i := range claims {
		claim := &claims[i]
		if claim.Labels[lodiav1alpha1.ControlPlaneUIDLabel] != string(cp.UID) || !claim.DeletionTimestamp.IsZero() {
			continue
		}
		class := &lodiav1alpha1.DatastoreClass{}
		name := claim.Annotations[lodiav1alpha1.DatastoreClassAnnotation]
		if name == "" {
			keeping(claim.Name, "it records no class")
			continue
		}
		// Live: the last edit of the class may be the one that keeps the claim.
		err := r.Reader.Get(ctx, client.ObjectKey{Name: name}, class)
		switch {
		case apierrors.IsNotFound(err):
			keeping(claim.Name, "its class "+name+" is gone")
			continue
		case err != nil:
			return err
		case class.Spec.Storage.ReclaimPolicy != "Delete":
			continue
		}
		if err := client.IgnoreNotFound(r.Delete(ctx, claim, client.Preconditions{UID: &claim.UID})); err != nil {
			return writeOf("PersistentVolumeClaim "+claim.Name, err)
		}
		logf.FromContext(ctx).Info("deleting the claim", "claim", claim.Name, "class", name)
	}
	return nil
}

func datastoreStatus(cp *lodiav1alpha1.ControlPlane, etcd *etcddruid.Store, rollout *etcddruid.Rollout) lodiav1alpha1.DatastoreStatus {
	if etcd == nil {
		return lodiav1alpha1.DatastoreStatus{}
	}
	status := lodiav1alpha1.DatastoreStatus{ClassRef: cp.Status.Datastore.ClassRef, RolloutCount: rolloutOf(etcd, rollout).Count}
	// A first class, or one of another name, is on record before the etcd has rolled out.
	// The edits of a class are found by this record, and none would be granted otherwise, not even one that lets the etcd roll.
	class := ptr.Deref(etcd.ClassStatus(), lodiav1alpha1.DatastoreClassStatus{})
	if etcd.RolledOut(rollout) || class != (lodiav1alpha1.DatastoreClassStatus{}) && status.ClassRef.Name != class.Name {
		status.ClassRef = class
	}
	return status
}

func snapshotsStatus(etcd *etcddruid.Store) lodiav1alpha1.SnapshotLocation {
	if location, _ := snapshots(etcd); location != nil {
		return *location
	}
	return lodiav1alpha1.SnapshotLocation{}
}

func snapshots(etcd *etcddruid.Store) (*lodiav1alpha1.SnapshotLocation, string) {
	location := etcd.Snapshots()
	if location == nil {
		return nil, ""
	}
	if why := unrecordable(*location); why != "" {
		return nil, fmt.Sprintf("Etcd %s names a backup store that status.snapshots cannot hold, and it is left out: %s", etcd.Name(), why)
	}
	return location, ""
}

// undeletable is what the class's rule refuses in a prefix, too.
// Lodia deletes nothing under one with such a character (objectstore.CleanPrefix), so the snapshots there would outlive their ControlPlane.
var undeletable = regexp.MustCompile(`[\p{Cc}\x{FFFE}\x{FFFF}]`)

// unrecordable says why a status cannot hold location, as an edit of the Etcd by hand can bring it.
func unrecordable(location lodiav1alpha1.SnapshotLocation) string {
	var why []string
	if !slices.Contains([]lodiav1alpha1.StoreProvider{"S3", "GCS", "ABS", "Swift"}, location.Provider) {
		why = append(why, "its provider is none of S3, GCS, ABS and Swift")
	}
	if n := utf8.RuneCountInString(location.Bucket); n < 1 || n > 63 {
		why = append(why, "its bucket is not 1 to 63 characters long")
	}
	if n := utf8.RuneCountInString(location.Prefix); n < 1 || n > 512 {
		why = append(why, "its prefix is not 1 to 512 characters long")
	}
	if undeletable.MatchString(location.Prefix) {
		why = append(why, "its prefix holds a control character, U+FFFE or U+FFFF")
	}
	if utf8.RuneCountInString(location.Endpoint) > 512 {
		why = append(why, "its endpoint is longer than 512 characters")
	}
	return strings.Join(why, ", ")
}

func notReady(reason, message string) metav1.Condition {
	return metav1.Condition{Type: lodiav1alpha1.ConditionDatastoreReady, Status: metav1.ConditionFalse, Reason: reason, Message: message}
}
