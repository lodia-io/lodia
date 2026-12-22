// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore_test

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
	"google.golang.org/grpc/connectivity"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/controller/datastore"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/etcddruid/druidtest"
	"go.lodia.io/lodia/internal/rehearsal"
	"go.lodia.io/lodia/internal/testenv"
	"go.lodia.io/lodia/internal/testetcd"
)

const (
	expected = 15 * time.Minute
	day      = 24 * time.Hour
)

type daily struct {
	*source
	r        *datastore.BackupRehearsalReconciler
	now      *clocktesting.FakePassiveClock
	rendered *batchv1.Job
}

func newDaily(t *testing.T, etcd *testetcd.Config) *daily {
	t.Helper()
	d := &daily{source: newSource(t, etcd, nil), now: clocktesting.NewFakePassiveClock(time.Now().Truncate(time.Second))}
	pause(t, d.ns, sourceName)
	d.r = &datastore.BackupRehearsalReconciler{
		Client: d.client(interceptor.Funcs{}), Reader: readsJobsIn{Reader: k8s, ns: d.ns}, Druid: newDruid(), EtcdClient: d.dial, Clock: d.now,
		Places: &rehearsal.Places{Max: 4}, OperatorImage: operatorImage, Sample: d.sampled,
	}
	return d
}

func (d *daily) client(funcs interceptor.Funcs) client.WithWatch {
	return interceptor.NewClient(interceptor.NewClient(unpaused(k8s), interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			return jobsIn{Client: c, ns: d.ns}.List(ctx, list, opts...)
		},
	}), funcs)
}

func (d *daily) with(funcs interceptor.Funcs) *datastore.BackupRehearsalReconciler {
	r := like(d.r)
	r.Client = d.client(funcs)
	return r
}

func like[R any](r *R) *R {
	copied := new(R)
	from, to := reflect.ValueOf(r).Elem(), reflect.ValueOf(copied).Elem()
	for i := range from.NumField() {
		if from.Type().Field(i).IsExported() {
			to.Field(i).Set(from.Field(i))
		}
	}
	return copied
}

func (d *daily) pass(t *testing.T) ctrl.Result {
	t.Helper()
	known := map[types.UID]bool{}
	for _, job := range d.jobs(t) {
		known[job.UID] = true
	}
	result := mustPass(t, d.r, d.ns, sourceName)
	for _, job := range d.jobs(t) {
		if !known[job.UID] {
			return mustPass(t, d.r, d.ns, sourceName)
		}
	}
	return result
}

func (d *daily) save(t *testing.T) {
	t.Helper()
	response, err := d.etcd.Client.Get(t.Context(), "/", clientv3.WithCountOnly())
	if err != nil {
		t.Fatal(err)
	}
	d.lease(t, &druidtest.Saved{At: d.now.Now(), Revision: response.Header.GetRevision()})
}

func (d *daily) lease(t *testing.T, delta *druidtest.Saved) {
	t.Helper()
	if err := druidtest.SnapshotLeases(t.Context(), k8s, d.ns, sourceName, nil, delta); err != nil {
		t.Fatal(err)
	}
}

func (d *daily) after(t *testing.T, by time.Duration) ctrl.Result {
	t.Helper()
	d.now.SetTime(d.now.Now().Add(by))
	d.save(t)
	return d.pass(t)
}

func (d *daily) jobs(t *testing.T) []batchv1.Job {
	t.Helper()
	jobs := &batchv1.JobList{}
	if err := k8s.List(t.Context(), jobs, client.InNamespace(d.ns)); err != nil {
		t.Fatal(err)
	}
	jobs.Items = slices.DeleteFunc(jobs.Items, func(j batchv1.Job) bool { return !j.DeletionTimestamp.IsZero() })
	slices.SortFunc(jobs.Items, func(a, b batchv1.Job) int { return strings.Compare(b.Name, a.Name) })
	return jobs.Items
}

func (d *daily) only(t *testing.T) *batchv1.Job {
	t.Helper()
	jobs := d.jobs(t)
	if len(jobs) != 1 {
		t.Fatalf("%d Jobs, want one: %v", len(jobs), names(jobs))
	}
	return &jobs[0]
}

func names(jobs []batchv1.Job) []string {
	var out []string
	for _, job := range jobs {
		out = append(out, job.Name)
	}
	return out
}

func (d *daily) backupReady(t *testing.T) metav1.Condition {
	t.Helper()
	c := meta.FindStatusCondition(getControlPlane(t, d.ns, sourceName).Status.Conditions, lodiav1alpha1.ConditionBackupReady)
	if c == nil {
		t.Fatal("no BackupReady")
	}
	return *c
}

func (d *daily) says(t *testing.T, status metav1.ConditionStatus, reason string, parts ...string) {
	t.Helper()
	c := d.backupReady(t)
	missing := slices.DeleteFunc(slices.Clone(parts), func(part string) bool { return strings.Contains(c.Message, part) })
	if c.Status != status || c.Reason != reason || len(missing) > 0 {
		t.Fatalf("BackupReady is %s/%s %q, want %s/%s with %q", c.Status, c.Reason, c.Message, status, reason, missing)
	}
}

func (d *daily) place() string {
	return "S3 https://s3.example.test lodia-backups/prod/"
}

func (d *daily) marks(t *testing.T) (string, int64) {
	t.Helper()
	response, err := d.etcd.Client.Get(t.Context(), "/lodia.io/", clientv3.WithPrefix())
	if err != nil {
		t.Fatal(err)
	}
	if len(response.Kvs) != 1 || string(response.Kvs[0].GetKey()) != "/lodia.io/rehearsal" {
		t.Fatalf("the etcd holds %v under /lodia.io/, want the mark alone", response.Kvs)
	}
	return string(response.Kvs[0].GetValue()), response.Kvs[0].GetModRevision()
}

func (d *daily) complete(t *testing.T, job *batchv1.Job) {
	t.Helper()
	endJob(t, job, batchv1.JobComplete, podEnd{"check", 0, "everything came back"})
	d.pass(t)
}

type past struct {
	minutes     int
	answer      rehearsal.Answer
	marked, at  time.Duration
	place       string
	credentials string
	template    string
	revision    string
	running     bool
}

func (d *daily) had(t *testing.T, p past) *batchv1.Job {
	t.Helper()
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("src-rehearsal-%d", d.now.Now().Unix()/60-int64(p.minutes)), Namespace: d.ns, Labels: d.rendered.Labels, OwnerReferences: d.rendered.OwnerReferences, Annotations: maps.Clone(d.rendered.Annotations)},
		Spec:       *d.rendered.Spec.DeepCopy(),
	}
	job.Spec.Selector, job.Spec.Template.Labels, job.Spec.Suspend = nil, d.rendered.Labels, new(!p.running)
	job.Annotations["lodia.io/rehearsal-marked"] = d.now.Now().Add(-p.marked).UTC().Format(time.RFC3339)
	for key, value := range map[string]string{
		"lodia.io/rehearsal-place": p.place, "lodia.io/rehearsal-credentials": p.credentials, "lodia.io/rehearsal-template": p.template, "lodia.io/rehearsal-revision": p.revision, rehearsal.AnswerAnnotation: string(p.answer),
	} {
		if value != "" {
			job.Annotations[key] = value
		}
	}
	if p.running {
		job.Annotations[rehearsal.ResumedAnnotation] = d.now.Now().UTC().Format(time.RFC3339)
	}
	if p.answer != "" {
		job.Annotations[rehearsal.AnsweredAnnotation] = d.now.Now().Add(-p.at).UTC().Format(time.RFC3339)
		job.Annotations[rehearsal.WordsAnnotation] = "the words of " + string(p.answer)
	}
	create(t, job)
	return job
}

func (d *daily) fresh(t *testing.T) {
	t.Helper()
	if d.rendered == nil {
		d.save(t)
		d.pass(t)
		d.rendered = d.only(t)
	}
	for _, job := range d.jobs(t) {
		if err := k8s.Delete(t.Context(), &job, client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil {
			t.Fatal(err)
		}
	}
}

func (d *daily) setBackupReady(t *testing.T, status metav1.ConditionStatus, reason string, since time.Duration) {
	t.Helper()
	d.setCondition(t, lodiav1alpha1.ConditionBackupReady, status, reason, since)
}

func (d *daily) setCondition(t *testing.T, conditionType string, status metav1.ConditionStatus, reason string, since time.Duration) {
	t.Helper()
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		cp := getControlPlane(t, d.ns, sourceName)
		c := meta.FindStatusCondition(cp.Status.Conditions, conditionType)
		c.Status, c.Reason, c.LastTransitionTime = status, reason, metav1.NewTime(d.now.Now().Add(-since))
		return k8s.Status().Update(t.Context(), cp)
	}); err != nil {
		t.Fatal(err)
	}
}

func TestTheSnapshotsAreRestoredEveryDay(t *testing.T) {
	t.Parallel()
	d := newDaily(t, nil)
	paused, before := like(d.r), getControlPlane(t, d.ns, sourceName)
	paused.Client = k8s
	mustPass(t, paused, d.ns, sourceName)
	if jobs := d.jobs(t); len(jobs) != 0 || getControlPlane(t, d.ns, sourceName).ResourceVersion != before.ResourceVersion {
		t.Fatalf("a paused ControlPlane got %v, and BackupReady %+v", names(jobs), d.backupReady(t))
	}

	var dialled *clientv3.Client
	d.r.EtcdClient = func(ctx context.Context, etcd *etcddruid.Store) (*clientv3.Client, error) {
		c, err := d.dial(ctx, etcd)
		dialled = c
		return c, err
	}
	if result := mustPass(t, d.r, d.ns, sourceName); result.RequeueAfter != time.Minute {
		t.Errorf("a pass without a snapshot Lease asks for the next in %s, want a minute", result.RequeueAfter)
	}
	d.says(t, metav1.ConditionUnknown, lodiav1alpha1.ReasonSnapshotsPending, "Etcd src-etcd has no snapshot Lease yet")
	if dialled != nil {
		t.Fatal("the pass that made the Job dialled the etcd, want the next pass to put the mark")
	}
	mustPass(t, d.r, d.ns, sourceName)
	if state := dialled.ActiveConnection().GetState(); state != connectivity.Shutdown {
		t.Errorf("after the pass that put the mark its client's connection is %s, want %s", state, connectivity.Shutdown)
	}
	marked := d.now.Now()
	job := d.only(t)
	ownedBy := metav1.OwnerReference{APIVersion: "lodia.io/v1alpha1", Kind: "ControlPlane", Name: sourceName, UID: d.uid, Controller: new(true), BlockOwnerDeletion: new(true)}
	if want := fmt.Sprintf("src-rehearsal-%d", marked.Unix()/60); job.Name != want || !ptr.Deref(job.Spec.Suspend, false) || len(job.OwnerReferences) != 1 || job.OwnerReferences[0].String() != ownedBy.String() {
		t.Errorf("Job %s is suspended %v and owned by %v, want %s suspended and owned by %v", job.Name, job.Spec.Suspend, job.OwnerReferences, want, ownedBy)
	}
	pod := job.Spec.Template.Spec
	if disk := pod.Containers[0].Resources.Requests[corev1.ResourceEphemeralStorage]; disk.Value() != 50<<20 || !slices.ContainsFunc(pod.InitContainers, func(c corev1.Container) bool { return c.Image == operatorImage }) {
		t.Errorf("the pod asks for a disk of %s and its init containers are %v, want the sample's 50Mi and one of %s", disk.String(), pod.InitContainers, operatorImage)
	}
	fetch, check := strings.Join(pod.InitContainers[1].Command, " "), strings.Join(pod.Containers[0].Command, " ")
	if from := getControlPlane(t, d.ns, sourceName).Status.Snapshots.Prefix; from == "" || !strings.Contains(fetch, "--store-container=lodia-backups --store-prefix="+from+" ") || !strings.Contains(check, " --mark-key=/lodia.io/rehearsal ") {
		t.Errorf("the Job restores with %q and checks with %q, want the snapshots under %q and the mark", fetch, check, from)
	}
	if value, revision := d.marks(t); value != string(job.UID) || job.Annotations["lodia.io/rehearsal-revision"] != strconv.FormatInt(revision, 10) {
		t.Errorf("the mark is %q of revision %d, and the Job says %q; want the Job's UID %s and that revision", value, revision, job.Annotations["lodia.io/rehearsal-revision"], job.UID)
	}

	d.lease(t, nil)
	if result := d.pass(t); result.RequeueAfter != time.Minute {
		t.Errorf("a pass before the first snapshot asks for the next in %s, want a minute", result.RequeueAfter)
	}
	d.says(t, metav1.ConditionUnknown, lodiav1alpha1.ReasonSnapshotsPending, "nothing is saved at "+d.place(), "yet, and the first snapshot is due by ")

	if result := d.after(t, 0); result.RequeueAfter != expected {
		t.Errorf("a pass after the mark asks for the next in %s, want %s", result.RequeueAfter, expected)
	}
	d.says(t, metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, "no restore of the snapshots at "+d.place(),
		fmt.Sprintf("Job %s put its mark at %s, and restores them once a snapshot has to hold it, at %s", job.Name, marked.UTC().Format(time.RFC3339), marked.Add(expected).UTC().Format(time.RFC3339)))
	if result := d.after(t, expected-time.Second); result.RequeueAfter != time.Second || !ptr.Deref(d.only(t).Spec.Suspend, false) {
		t.Errorf("a second before a snapshot has to hold the mark a pass asks for the next in %s and leaves the Job suspended %v, want 1s and true", result.RequeueAfter, d.only(t).Spec.Suspend)
	}
	if result := d.after(t, time.Second); result.RequeueAfter != 5*time.Second {
		t.Errorf("a pass that resumed the Job asks for the next in %s, want 5s", result.RequeueAfter)
	}
	d.says(t, metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, "Job "+job.Name+" restores them, and waits for the Job controller to start it")
	resumed := d.only(t)
	if ptr.Deref(resumed.Spec.Suspend, true) {
		t.Fatal("the Job is still suspended once a snapshot has to hold its mark")
	}
	d.after(t, time.Second)
	if now := d.only(t); now.ResourceVersion != resumed.ResourceVersion {
		t.Errorf("a pass over the Job that runs wrote it again: %v", now.Annotations)
	}
	d.complete(t, job)
	d.says(t, metav1.ConditionTrue, lodiav1alpha1.ReasonBackupSucceeded, fmt.Sprintf("Job %s restored the snapshots at %s", job.Name, d.place()), ": everything came back")

	version := getControlPlane(t, d.ns, sourceName).ResourceVersion
	d.now.SetTime(marked.Add(day - time.Second))
	if result := d.after(t, 0); result.RequeueAfter != time.Second || d.only(t).UID != job.UID {
		t.Errorf("a second before its day ends a pass asks for the next in %s and leaves %v, want 1s and the Job %s", result.RequeueAfter, names(d.jobs(t)), job.Name)
	}
	if value, _ := d.marks(t); value != string(job.UID) {
		t.Errorf("the mark changed to %q before the next rehearsal", value)
	}
	d.after(t, time.Second)
	d.after(t, expected)
	jobs := d.jobs(t)
	if len(jobs) != 2 || jobs[1].UID != job.UID || ptr.Deref(jobs[0].Spec.Suspend, true) {
		t.Fatalf("a day after its mark there are %v, want %s and another that runs", names(jobs), job.Name)
	}
	if now := getControlPlane(t, d.ns, sourceName).ResourceVersion; now != version {
		t.Errorf("a ControlPlane whose snapshots came back was written again at %s, before the next answer: %s", now, d.backupReady(t).Message)
	}
	d.complete(t, &jobs[0])
	d.says(t, metav1.ConditionTrue, lodiav1alpha1.ReasonBackupSucceeded, "Job "+jobs[0].Name+" restored")
	if last := d.only(t); last.UID != jobs[0].UID {
		t.Errorf("the Job %s stays, want the one that answered last, %s", last.Name, jobs[0].Name)
	}
}

func TestWhatIsKnownOfTheSnapshots(t *testing.T) {
	t.Parallel()
	d := newDaily(t, nil)
	const (
		late   = 2*expected + 48*time.Hour
		backup = "; a new Backup takes a full snapshot"
	)
	in := func(by time.Duration) string { return d.now.Now().Add(by).UTC().Format(time.RFC3339) }
	waits := "restores them once a snapshot has to hold it, at " + in(expected)
	deleting := fmt.Sprintf("%s, and deleting Job src-rehearsal-%d then starts the next rehearsal at once", backup, d.now.Now().Unix()/60)
	for _, row := range []struct {
		name   string
		newest []past
		was    metav1.ConditionStatus
		why    string
		since  time.Duration
		saved  time.Duration
		status metav1.ConditionStatus
		reason string
		parts  []string
		ends   string
		wake   time.Duration
	}{
		{"nothing saved for too long, beside a restore that succeeded", []past{{answer: rehearsal.Proven, marked: time.Hour}}, "", "", 0, expected, metav1.ConditionFalse, lodiav1alpha1.ReasonBackupFailed,
			[]string{"nothing was saved at " + d.place(), "since " + in(-expected) + ", and the next snapshot was due by " + in(0)}, "the log of container backup-restore in the pods of StatefulSet src-etcd says why", 0},
		{"nothing saved, a second before that", []past{{answer: rehearsal.Proven, marked: time.Hour}}, "", "", 0, expected - time.Second, metav1.ConditionTrue, lodiav1alpha1.ReasonBackupSucceeded, nil, "", time.Second},
		{"a restore that failed", []past{{answer: rehearsal.Failed, marked: time.Hour}}, "", "", 0, 0, metav1.ConditionFalse, lodiav1alpha1.ReasonRehearsalFailed,
			[]string{"failed on the snapshots at " + d.place()}, ": the words of failed" + deleting, 0},
		{"a failure, and the next mark", []past{{minutes: 90, answer: rehearsal.Failed, marked: 2 * time.Hour, at: time.Hour}}, "", "", 0, 0, metav1.ConditionFalse, lodiav1alpha1.ReasonRehearsalFailed, nil, ": the words of failed" + backup, 0},
		{"a failure two days old, and the next mark", []past{{minutes: 9, answer: rehearsal.Failed, marked: late, at: late}}, "", "", 0, 0, metav1.ConditionFalse, lodiav1alpha1.ReasonRehearsalFailed, nil, ": the words of failed" + backup, 0},
		{"a failure, and then no answer", []past{{answer: rehearsal.None, marked: time.Hour}, {minutes: 9, answer: rehearsal.Failed, marked: 3 * time.Hour}}, "", "", 0, 0, metav1.ConditionFalse, lodiav1alpha1.ReasonRehearsalFailed,
			[]string{fmt.Sprintf("Job src-rehearsal-%d failed on ", d.now.Now().Unix()/60-9), "the words of failed; Job src-rehearsal-"}, "ended without an answer: the words of none; the next one starts after " + in(time.Hour) + deleting, 0},
		{"a failure, and then the store moved", []past{{minutes: 9, answer: rehearsal.Failed, marked: time.Hour, place: "S3 elsewhere"}}, metav1.ConditionFalse, lodiav1alpha1.ReasonRehearsalFailed, time.Hour, 0, metav1.ConditionFalse, lodiav1alpha1.ReasonRehearsalFailed,
			[]string{"no restore of the snapshots at " + d.place(), "has succeeded yet: Job src-rehearsal-"}, waits, 0},
		{"a failure whose Job is gone", nil, metav1.ConditionFalse, lodiav1alpha1.ReasonRehearsalFailed, time.Hour, 0, metav1.ConditionFalse, lodiav1alpha1.ReasonRehearsalFailed,
			[]string{"no restore of the snapshots at " + d.place(), "has succeeded yet: Job src-rehearsal-"}, waits, 0},
		{"a success, and then no answer", []past{{answer: rehearsal.None, marked: time.Hour}, {minutes: 9, answer: rehearsal.Proven, marked: 26 * time.Hour}}, "", "", 0, 0, metav1.ConditionTrue, lodiav1alpha1.ReasonBackupSucceeded,
			[]string{"the words of proven; Job src-rehearsal-"}, "ended without an answer: the words of none; the next one starts after " + in(time.Hour), 0},
		{"a success, no answer, and the next mark", []past{{minutes: 90, answer: rehearsal.None, marked: 2 * time.Hour, at: time.Hour}, {minutes: 180, answer: rehearsal.Proven, marked: 3 * time.Hour}}, "", "", 0, 0, metav1.ConditionTrue, lodiav1alpha1.ReasonBackupSucceeded,
			nil, ": the words of proven", 0},
		{"a success two days too old", []past{{answer: rehearsal.None, marked: time.Hour}, {minutes: 9, answer: rehearsal.Proven, marked: late}}, "", "", 0, 0, metav1.ConditionFalse, lodiav1alpha1.ReasonRehearsalFailed,
			[]string{"has succeeded since Job src-rehearsal-", ", whose mark is of " + in(-late) + ": "}, "ended without an answer: the words of none; the next one starts after " + in(time.Hour), 0},
		{"a success a second younger", []past{{answer: rehearsal.None, marked: time.Hour}, {minutes: 9, answer: rehearsal.Proven, marked: late - time.Second}}, "", "", 0, 0, metav1.ConditionTrue, lodiav1alpha1.ReasonBackupSucceeded, nil, "", time.Second},
		{"a success, and a pause of three days that ends", []past{{minutes: 9, answer: rehearsal.Proven, marked: 3 * day, at: 3 * day}}, "", "", 0, 0, metav1.ConditionFalse, lodiav1alpha1.ReasonRehearsalFailed,
			[]string{"has succeeded since Job src-rehearsal-"}, waits, 0},
		{"a success from another place", []past{{minutes: 9, answer: rehearsal.Proven, marked: time.Hour, place: "S3 elsewhere"}}, "", "", late, 0, metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, nil, "", 0},
		{"snapshots that were late", nil, metav1.ConditionFalse, lodiav1alpha1.ReasonBackupFailed, late, 0, metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, nil, "", 0},
		{"no answer for two days", nil, metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, late, 0, metav1.ConditionFalse, lodiav1alpha1.ReasonRehearsalFailed, []string{"has succeeded yet: Job src-rehearsal-"}, waits, 0},
		{"no answer for a second less", nil, metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, late - time.Second, 0, metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, nil, "", time.Second},
	} {
		t.Run(row.name, func(t *testing.T) {
			d.fresh(t)
			for _, job := range slices.Backward(row.newest) {
				d.had(t, job)
			}
			d.setBackupReady(t, cmp.Or(row.was, metav1.ConditionTrue), cmp.Or(row.why, lodiav1alpha1.ReasonBackupSucceeded), row.since)
			d.lease(t, &druidtest.Saved{At: d.now.Now().Add(-row.saved)})
			result := d.pass(t)
			d.says(t, row.status, row.reason, row.parts...)
			if message := d.backupReady(t).Message; !strings.HasSuffix(message, row.ends) {
				t.Errorf("BackupReady says %q, want it to end with %q", message, row.ends)
			}
			if row.wake != 0 && result.RequeueAfter != row.wake {
				t.Errorf("a second before its bound a pass asks for the next in %s", result.RequeueAfter)
			}
		})
	}
}

func TestWhenTheNextRehearsalStarts(t *testing.T) {
	t.Parallel()
	d := newDaily(t, nil)
	for _, row := range []struct {
		name string
		last past
		next bool
	}{
		{"proven, a day after its mark", past{answer: rehearsal.Proven, marked: day, at: time.Hour}, true},
		{"proven, a second earlier", past{answer: rehearsal.Proven, marked: day - time.Second, at: time.Hour}, false},
		{"failed, an hour after its answer", past{answer: rehearsal.Failed, marked: 2 * time.Hour, at: time.Hour}, true},
		{"failed, a second earlier", past{answer: rehearsal.Failed, marked: 2 * time.Hour, at: time.Hour - time.Second}, false},
		{"none, an hour after its answer", past{answer: rehearsal.None, marked: 2 * time.Hour, at: time.Hour}, true},
		{"none, a second earlier", past{answer: rehearsal.None, marked: 2 * time.Hour, at: time.Hour - time.Second}, false},
		{"another place, suspended", past{place: "S3 elsewhere"}, true},
		{"another place, running", past{place: "S3 elsewhere", running: true}, true},
		{"another place, proven", past{place: "S3 elsewhere", answer: rehearsal.Proven, marked: time.Hour}, true},
		{"other credentials, suspended", past{credentials: "1"}, false},
		{"other credentials, running", past{credentials: "1", running: true}, false},
		{"other credentials, proven", past{credentials: "1", answer: rehearsal.Proven, marked: time.Hour}, true},
		{"other credentials, failed", past{credentials: "1", answer: rehearsal.Failed, marked: time.Hour}, true},
		{"another template, running", past{template: "other", running: true}, false},
		{"another template, proven", past{template: "other", answer: rehearsal.Proven, marked: time.Hour}, false},
	} {
		t.Run(row.name, func(t *testing.T) {
			d.fresh(t)
			row.last.minutes = 1
			last := d.had(t, row.last)
			d.save(t)
			d.pass(t)
			newest := d.jobs(t)[0]
			if started := newest.UID != last.UID; started != row.next {
				t.Fatalf("after a pass there are %v, started another is %t, want %t", names(d.jobs(t)), started, row.next)
			}
			if !row.next {
				return
			}
			if value, _ := d.marks(t); value != string(newest.UID) {
				t.Errorf("the mark is %q, want that of the next Job %s", value, newest.UID)
			}
			credentials := &corev1.Secret{}
			if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: d.ns, Name: "src-etcd-backup"}, credentials); err != nil {
				t.Fatal(err)
			}
			if got := newest.Annotations["lodia.io/rehearsal-credentials"]; got != credentials.ResourceVersion {
				t.Errorf("the next Job has the credentials of resourceVersion %q, want today's %s", got, credentials.ResourceVersion)
			}
		})
	}
}

func TestWhichJobsStay(t *testing.T) {
	t.Parallel()
	d := newDaily(t, nil)
	d.fresh(t)
	d.had(t, past{minutes: 400, answer: rehearsal.Failed, marked: 40 * time.Hour})
	proven := d.had(t, past{minutes: 300, answer: rehearsal.Proven, marked: 30 * time.Hour})
	d.had(t, past{minutes: 200, answer: rehearsal.Failed, place: "S3 elsewhere"})
	d.had(t, past{minutes: 100, running: true})
	newest := d.had(t, past{minutes: 10, answer: rehearsal.None, marked: time.Hour})
	backup := createBackup(t, d.ns, "beside", nil)
	theirs := d.rendered.DeepCopy()
	theirs = &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name: task(backup.UID), Namespace: d.ns, Labels: theirs.Labels, Annotations: provenElsewhere,
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(backup, lodiav1alpha1.GroupVersion.WithKind("Backup"))},
		},
		Spec: theirs.Spec,
	}
	theirs.Spec.Selector, theirs.Spec.Template.Labels = nil, theirs.Labels
	create(t, theirs)
	stay := func(what string, want ...string) {
		t.Helper()
		slices.Sort(want)
		if got := slices.Sorted(slices.Values(names(d.jobs(t)))); !slices.Equal(got, want) {
			t.Errorf("%s: %v stay, want %v", what, got, want)
		}
	}

	d.save(t)
	d.pass(t)
	stay("beside an answer none", proven.Name, newest.Name, theirs.Name)

	d.r.Places = &rehearsal.Places{}
	d.pass(t)
	stay("with rehearsals off", theirs.Name)
	d.says(t, metav1.ConditionTrue, lodiav1alpha1.ReasonBackupSucceeded, "snapshots are saved, and no restore of them is rehearsed: fleet.maxConcurrentRestoreRehearsals is 0")

	d.r.Places = &rehearsal.Places{Max: 4}
	d.pass(t)
	stay("with rehearsals on again", fmt.Sprintf("src-rehearsal-%d", d.now.Now().Unix()/60), theirs.Name)
	d.says(t, metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, "put its mark at")
}

func TestAJobWaitsWhileNothingIsSaved(t *testing.T) {
	t.Parallel()
	d := newDaily(t, nil)
	d.fresh(t)
	job := d.had(t, past{minutes: 120, marked: 2 * time.Hour})
	suspended := func(why string) {
		t.Helper()
		if !ptr.Deref(d.only(t).Spec.Suspend, false) {
			t.Fatalf("the Job was resumed while %s", why)
		}
	}
	d.lease(t, nil)
	d.pass(t)
	suspended("nothing is saved")
	d.now.SetTime(d.now.Now().Add(2 * expected))
	d.pass(t)
	suspended("the first snapshot is late")
	d.says(t, metav1.ConditionFalse, lodiav1alpha1.ReasonBackupFailed, "nothing was saved at "+d.place())
	d.lease(t, &druidtest.Saved{At: d.now.Now().Add(-expected)})
	if result := d.pass(t); result.RequeueAfter != time.Minute {
		t.Errorf("a pass while the snapshots are late asks for the next in %s, want a minute", result.RequeueAfter)
	}
	suspended("the snapshots are late")
	d.says(t, metav1.ConditionFalse, lodiav1alpha1.ReasonBackupFailed, "since "+d.now.Now().Add(-expected).UTC().Format(time.RFC3339))
	d.after(t, 0)
	if got := d.only(t); got.UID != job.UID || ptr.Deref(got.Spec.Suspend, true) {
		t.Errorf("once a snapshot is saved there is Job %s, suspended %v, want %s resumed", got.Name, got.Spec.Suspend, job.Name)
	}
}

func TestARehearsalWaitsForASnapshotOfItsMarksRevision(t *testing.T) {
	t.Parallel()
	d := newDaily(t, nil)
	for _, row := range []struct {
		name    string
		since   time.Duration
		saved   int64
		resumed bool
	}{
		{"an earlier one is saved", expected, 99, false},
		{"an earlier one is saved, a second before the hour ends", expected + time.Hour - time.Second, 99, false},
		{"an earlier one is saved, and the hour is over", expected + time.Hour, 99, true},
		{"that of the mark is saved", expected, 100, true},
		{"a later one is saved, of an etcd that lost its volume since", expected, 100_000, true},
	} {
		t.Run(row.name, func(t *testing.T) {
			d.fresh(t)
			job := d.had(t, past{minutes: 100, marked: row.since, revision: "100"})
			d.setBackupReady(t, metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, 0)
			d.lease(t, &druidtest.Saved{At: d.now.Now(), Revision: row.saved})
			result := d.pass(t)
			if got := d.only(t); got.UID != job.UID || ptr.Deref(got.Spec.Suspend, false) == row.resumed {
				t.Fatalf("there is Job %s, suspended %v, want %s resumed %t", got.Name, got.Spec.Suspend, job.Name, row.resumed)
			}
			if row.resumed {
				return
			}
			if result.RequeueAfter != time.Minute {
				t.Errorf("the pass asks for the next in %s, want a minute", result.RequeueAfter)
			}
			d.says(t, metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing,
				"Job "+job.Name+" put its mark at ", "restores them once a snapshot of revision 100 or a later one is saved, at "+d.now.Now().Add(expected+time.Hour-row.since).UTC().Format(time.RFC3339)+" at the latest")
		})
	}
}

func TestASuspendedJobIsReplacedOnceANewOneWouldBeAnother(t *testing.T) {
	t.Parallel()
	d := newDaily(t, nil)
	reader, dial, size := d.r.Reader, d.r.EtcdClient, int64(50<<20)
	d.r.Sample = func(types.NamespacedName, types.UID) (datastore.EtcdSample, bool) {
		return datastore.EtcdSample{DBSize: &size}, true
	}
	run := func(t *testing.T, quota string) {
		t.Helper()
		etcd := getEtcd(t, d.ns, sourceName)
		etcd.Spec.Etcd.Quota = new(resource.MustParse(quota))
		if err := druidtest.RunMembers(t.Context(), k8s, etcd, true); err != nil {
			t.Fatal(err)
		}
	}
	for _, row := range []struct {
		name     string
		unmarked bool
		change   func(*testing.T)
		runs     string
	}{
		{"a quota raised before the mark", true, func(t *testing.T) { run(t, "3Gi") }, "--quota=3221225472"},
		{"a quota raised after the mark", false, func(t *testing.T) { run(t, "4Gi") }, "--embedded-etcd-quota-bytes=4294967296"},
		{"another size of the database", false, func(*testing.T) { size *= 2 }, ""},
		{"another operator", false, func(*testing.T) { d.r.OperatorImage += "-next" }, operatorImage + "-next"},
		{"another operator, without a sidecar", true, func(*testing.T) {
			d.r.OperatorImage, d.r.Reader = operatorImage, withoutSidecars{reader}
		}, ""},
		{"another certificate", false, func(t *testing.T) {
			writeGeneration(t, d.ns, sourceName, 2)
			mustPass(t, operatorAt(unpaused(k8s), revision), d.ns, sourceName)
			if err := k8s.Delete(t.Context(), &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: contract.EtcdName(sourceName), Namespace: d.ns}}); err != nil {
				t.Fatal(err)
			}
			runStatefulSet(t, d.ns, sourceName, 2)
			setEtcdStatus(t, d.ns, sourceName)
			run(t, "4Gi")
			mustPass(t, operatorAt(unpaused(k8s), revision), d.ns, sourceName)
		}, contract.EtcdCertificateSecretName(sourceName, contract.EtcdClientRole, 2)},
	} {
		t.Run(row.name, func(t *testing.T) {
			d.r.Reader = reader
			d.fresh(t)
			d.save(t)
			mustPass(t, d.r, d.ns, sourceName)
			if row.unmarked {
				d.r.EtcdClient = func(context.Context, *etcddruid.Store) (*clientv3.Client, error) { return nil, errUnanswered }
			}
			if _, err := passOf(t, d.r, d.ns, sourceName); errors.Is(err, errUnanswered) != row.unmarked {
				t.Fatal(err)
			}
			job := d.only(t)
			d.r.EtcdClient = dial

			row.change(t)
			d.after(t, time.Minute)

			next := d.only(t)
			if replaced := next.UID != job.UID; replaced != (row.runs != "") {
				t.Fatalf("there is Job %s after %s, replaced is %t", next.Name, job.Name, replaced)
			}
			template, err := json.Marshal(next.Spec.Template)
			if err != nil || !strings.Contains(string(template), row.runs) {
				t.Errorf("the next Job runs %s, want it with %s", template, row.runs)
			}
			if value, _ := d.marks(t); value != string(next.UID) {
				t.Errorf("the mark is %q, want that of Job %s, %s", value, next.Name, next.UID)
			}
		})
	}
}

func TestARehearsalWaitsForItsPlace(t *testing.T) {
	t.Parallel()
	d := newDaily(t, nil)
	d.fresh(t)
	d.r.Places = &rehearsal.Places{Max: 1}
	elsewhere := func(name string, suspended bool) {
		t.Helper()
		create(t, &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: d.ns, Labels: rehearsal.Labels("other")},
			Spec: batchv1.JobSpec{Suspend: new(suspended), Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyNever, Containers: []corev1.Container{{Name: "other", Image: "other"}},
			}}},
		})
	}
	elsewhere("running", false)
	d.r = d.with(interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		err := c.List(ctx, list, opts...)
		if jobs, ok := list.(*batchv1.JobList); ok {
			jobs.Items = slices.DeleteFunc(jobs.Items, func(j batchv1.Job) bool { return j.Name == "running" })
		}
		return err
	}})
	for i := range 13 {
		elsewhere(fmt.Sprintf("waiting-%d", i), true)
	}
	job := d.had(t, past{marked: time.Hour})
	if result := d.after(t, 0); result.RequeueAfter != 70*time.Second {
		t.Errorf("one of 14 that wait for a place asks for the next pass in %s, want 70s", result.RequeueAfter)
	}
	d.says(t, metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, "Job "+job.Name+" waits for a place: fleet.maxConcurrentRestoreRehearsals is 1")
	if err := k8s.DeleteAllOf(t.Context(), &batchv1.Job{}, client.InNamespace(d.ns), client.MatchingLabels(rehearsal.Labels("other")), client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil {
		t.Fatal(err)
	}
	d.pass(t)
	d.says(t, metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, "waits for the Job controller to start it")
}

var errInjected = errors.New("injected: the API server went away")

type unread struct {
	client.Reader
	what string
}

func (u unread) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if fmt.Sprintf("%T", obj) == u.what {
		return errInjected
	}
	return u.Reader.Get(ctx, key, obj, opts...)
}

func (u unread) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if fmt.Sprintf("%T", list) == u.what {
		return errInjected
	}
	return u.Reader.List(ctx, list, opts...)
}

func (d *daily) unread(what string) *datastore.BackupRehearsalReconciler {
	r := like(d.r)
	r.Reader = unread{d.r.Reader, what}
	return r
}

func TestACrashBetweenAnyTwoStepsLosesNone(t *testing.T) {
	t.Parallel()
	d := newDaily(t, nil)
	d.save(t)
	crash := func(what string, r *datastore.BackupRehearsalReconciler, want error) {
		t.Helper()
		if _, err := passOf(t, r, d.ns, sourceName); !errors.Is(err, want) {
			t.Fatalf("%s: the pass returned %v, want %v", what, err, want)
		}
	}
	lost := func(times int) interceptor.Funcs {
		return interceptor.Funcs{Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if _, ok := obj.(*batchv1.Job); ok {
				if times--; times < 0 {
					return errInjected
				}
			}
			return c.Patch(ctx, obj, patch, opts...)
		}}
	}

	crash("before it is known where the members save", d.unread("*v1.PodList"), errInjected)
	crash("before the Job", d.with(interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
		if _, ok := obj.(*batchv1.Job); ok {
			return errInjected
		}
		return c.Create(ctx, obj, opts...)
	}}), errInjected)
	if jobs := d.jobs(t); len(jobs) != 0 {
		t.Fatalf("there are %v before a pass created one", names(jobs))
	}
	mustPass(t, d.r, d.ns, sourceName)
	away := like(d.r)
	away.EtcdClient = func(context.Context, *etcddruid.Store) (*clientv3.Client, error) { return nil, errUnanswered }
	crash("after the Job", away, errUnanswered)
	job := d.only(t)
	if job.Annotations["lodia.io/rehearsal-marked"] != "" {
		t.Fatalf("a Job whose mark was never put says %v", job.Annotations)
	}

	if _, err := d.etcd.Put(t.Context(), "/lodia.io/rehearsal", "yesterday"); err != nil {
		t.Fatal(err)
	}
	crash("before the credentials are known", d.unread("*v1.PartialObjectMetadata"), errInjected)
	crash("after the mark", d.with(lost(0)), errInjected)
	value, revision := d.marks(t)
	if _, err := d.etcd.Put(t.Context(), "/later", "x"); err != nil {
		t.Fatal(err)
	}
	d.now.SetTime(d.now.Now().Add(time.Minute))
	marked := d.now.Now()
	d.after(t, 0)
	if again, at := d.marks(t); value != string(job.UID) || again != value || at != revision {
		t.Errorf("the mark is %q of revision %d after the next pass, want %s of %d still", again, at, job.UID, revision)
	}
	if got := d.only(t).Annotations; got["lodia.io/rehearsal-marked"] != marked.UTC().Format(time.RFC3339Nano) || got["lodia.io/rehearsal-revision"] != strconv.FormatInt(revision, 10) {
		t.Errorf("the Job says that its mark was there at %s, of revision %s; want the pass that read it, %s, and %d", got["lodia.io/rehearsal-marked"], got["lodia.io/rehearsal-revision"], marked.UTC(), revision)
	}

	d.now.SetTime(marked.Add(expected))
	d.save(t)
	unread := like(d.r)
	unread.Reader = unreadableJobs{d.r.Reader}
	crash("after the resumption", unread, errJobUnread)
	resumed := d.only(t)
	if ptr.Deref(resumed.Spec.Suspend, true) {
		t.Fatal("the Job is suspended after the pass that resumed it")
	}
	endJob(t, resumed, batchv1.JobComplete, podEnd{"check", 0, "everything came back"})
	crash("after the Job's end", d.with(lost(0)), errInjected)
	d.pass(t)
	d.says(t, metav1.ConditionTrue, lodiav1alpha1.ReasonBackupSucceeded, "Job "+job.Name+" restored")
	if last := d.only(t); last.UID != job.UID {
		t.Errorf("Job %s answered, want the first, %s", last.Name, job.Name)
	}
}

func TestAnEtcdThatDoesNotAnswerEndsThePassWithinItsDeadline(t *testing.T) {
	t.Parallel()
	d := newDaily(t, nil)
	d.save(t)
	mustPass(t, d.r, d.ns, sourceName)
	d.r.EtcdClient = func(context.Context, *etcddruid.Store) (*clientv3.Client, error) {
		return clientv3.New(clientv3.Config{Endpoints: []string{"http://127.0.0.1:1"}, Logger: zap.NewNop()})
	}
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()

	_, err := d.r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: d.ns, Name: sourceName}})

	if err == nil || ctx.Err() != nil {
		t.Errorf("a pass whose mark no etcd answers returned %v, and its 25 s are over: %v; want an error of the mark's own 10 s", err, ctx.Err())
	}
	d.says(t, metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, "the next step of the rehearsal failed, and Lodia's log says why")
}

func TestBackupReadyIsJudgedAlthoughAStepFails(t *testing.T) {
	t.Parallel()
	d := newDaily(t, nil)
	d.fresh(t)
	proven := d.had(t, past{minutes: 100, answer: rehearsal.Proven, marked: day, at: day})
	d.setBackupReady(t, metav1.ConditionTrue, lodiav1alpha1.ReasonBackupSucceeded, 0)
	fails := 0
	away := like(d.r)
	away.EtcdClient = func(context.Context, *etcddruid.Store) (*clientv3.Client, error) {
		fails++
		return nil, fmt.Errorf("%w: try %d", errUnanswered, fails)
	}
	fail := func(after time.Duration) {
		t.Helper()
		d.now.SetTime(d.now.Now().Add(after))
		if _, err := passOf(t, away, d.ns, sourceName); !errors.Is(err, errUnanswered) {
			t.Fatalf("the pass returned %v, want %v", err, errUnanswered)
		}
	}
	const failed = "the next step of the rehearsal failed, and Lodia's log says why"

	d.save(t)
	mustPass(t, d.r, d.ns, sourceName)
	fail(0)
	d.says(t, metav1.ConditionTrue, lodiav1alpha1.ReasonBackupSucceeded, "Job "+proven.Name+" restored", "the words of proven; "+failed)
	version := getControlPlane(t, d.ns, sourceName).ResourceVersion
	fail(time.Minute)
	if now := getControlPlane(t, d.ns, sourceName).ResourceVersion; now != version {
		t.Errorf("a second pass with the same fault wrote the ControlPlane again: %s", d.backupReady(t).Message)
	}
	fail(expected)
	d.says(t, metav1.ConditionFalse, lodiav1alpha1.ReasonBackupFailed, "nothing was saved at "+d.place())
	d.now.SetTime(d.now.Now().Add(day + expected))
	d.save(t)
	fail(0)
	d.says(t, metav1.ConditionFalse, lodiav1alpha1.ReasonRehearsalFailed, "has succeeded since Job "+proven.Name, ": "+failed)
}

func TestBackupReadyStaysAsItIsWhileTheLeasesCannotBeRead(t *testing.T) {
	t.Parallel()
	d := newDaily(t, nil)
	d.save(t)
	d.pass(t)
	was := d.backupReady(t)

	_, err := passOf(t, d.unread("*v1.Lease"), d.ns, sourceName)

	if is := d.backupReady(t); !errors.Is(err, errInjected) || is != was {
		t.Errorf("a pass that cannot read the Leases returned %v and BackupReady is %+v, want %v and it as it was, %+v", err, is, errInjected, was)
	}
}

func TestAPassOnAStaleCacheEndsInALaterOne(t *testing.T) {
	t.Parallel()
	d := newDaily(t, nil)
	d.save(t)
	d.pass(t)
	was, job, marked := d.backupReady(t), d.only(t), d.now.Now()
	ends := func(what string, r *datastore.BackupRehearsalReconciler, want time.Duration) {
		t.Helper()
		if result := mustPass(t, r, d.ns, sourceName); result.RequeueAfter != want {
			t.Errorf("%s: the pass asks for the next in %s, want %s", what, result.RequeueAfter, want)
		}
		if is := d.backupReady(t); is != was {
			t.Errorf("%s: BackupReady is %+v, want it as it was, %+v", what, is, was)
		}
		if got := d.only(t); got.UID != job.UID || got.ResourceVersion != job.ResourceVersion {
			t.Errorf("%s: Job %s changed to %s of resourceVersion %s", what, job.Name, got.Name, got.ResourceVersion)
		}
	}
	d.now.SetTime(time.Unix(d.now.Now().Unix()/60*60+20, 0))
	ends("a cache without the Job", d.with(interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		if _, ok := list.(*batchv1.JobList); ok {
			return nil
		}
		return c.List(ctx, list, opts...)
	}}), 40*time.Second)

	d.now.SetTime(marked.Add(expected))
	d.save(t)
	stale := func(edit func(*batchv1.Job)) *datastore.BackupRehearsalReconciler {
		return d.with(interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			err := c.List(ctx, list, opts...)
			if jobs, ok := list.(*batchv1.JobList); ok {
				for i := range jobs.Items {
					edit(&jobs.Items[i])
				}
			}
			return err
		}})
	}
	ends("a cache with an earlier version of the Job", stale(func(j *batchv1.Job) { j.ResourceVersion = "1" }), time.Second)
	ends("a cache with the Job before its mark", stale(func(j *batchv1.Job) {
		delete(j.Annotations, "lodia.io/rehearsal-marked")
		j.ResourceVersion = "1"
	}), time.Second)
	ends("a cache with a Job that is gone", stale(func(j *batchv1.Job) { j.Name += "0" }), time.Second)
}

func TestAnEtcdWithoutSpaceRefusesTheMark(t *testing.T) {
	t.Parallel()
	d := newDaily(t, &testetcd.Config{QuotaBackendBytes: 1 << 20})
	for i := 0; ; i++ {
		if _, err := d.etcd.Put(t.Context(), fmt.Sprintf("/filler/%d", i), strings.Repeat("x", 256<<10)); err != nil {
			break
		}
	}
	d.fresh(t)
	proven := d.had(t, past{minutes: 100, answer: rehearsal.Proven, marked: day, at: day})
	if result := d.after(t, 0); result.RequeueAfter != time.Minute {
		t.Errorf("a pass whose mark was refused asks for the next in %s, want a minute", result.RequeueAfter)
	}
	d.says(t, metav1.ConditionTrue, lodiav1alpha1.ReasonBackupSucceeded, "Job "+proven.Name+" restored",
		"the words of proven; the etcd refuses the mark of Job "+d.jobs(t)[0].Name, "etcdserver: mvcc: database space exceeded; see https://docs.lodia.io/runbooks/etcd-full/")
}

func TestARefusedJobIsSaidBesideTheLastAnswer(t *testing.T) {
	t.Parallel()
	d := newDaily(t, nil)
	d.fresh(t)
	proven := d.had(t, past{minutes: 1, answer: rehearsal.Proven, marked: day})
	quota := &corev1.ResourceQuota{ObjectMeta: metav1.ObjectMeta{Name: "jobs", Namespace: d.ns}, Spec: corev1.ResourceQuotaSpec{Hard: corev1.ResourceList{"count/jobs.batch": resource.MustParse("1")}}}
	create(t, quota)
	quota.Status = corev1.ResourceQuotaStatus{Hard: quota.Spec.Hard, Used: quota.Spec.Hard}
	if err := k8s.Status().Update(t.Context(), quota); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		d.after(t, 0)
		if c := d.backupReady(t); !strings.Contains(c.Message, "exceeded quota: jobs") {
			return fmt.Errorf("BackupReady says %q of a Job that a quota refuses", c.Message)
		}
		return nil
	})
	d.says(t, metav1.ConditionTrue, lodiav1alpha1.ReasonBackupSucceeded, "Job "+proven.Name+" restored", `the words of proven; the API server refuses the Job of the next rehearsal: jobs.batch "src-rehearsal" is forbidden`)
	version := getControlPlane(t, d.ns, sourceName).ResourceVersion
	if result := d.after(t, time.Minute); result.RequeueAfter != time.Minute || getControlPlane(t, d.ns, sourceName).ResourceVersion != version {
		t.Errorf("a minute later the pass asks for the next in %s and says %q, want a minute and no write", result.RequeueAfter, d.backupReady(t).Message)
	}
}

func TestAnEtcdThatIsNotReadyStartsNothingAndItsJobIsJudged(t *testing.T) {
	t.Parallel()
	d := newDaily(t, nil)
	d.fresh(t)
	for _, ready := range []struct {
		status metav1.ConditionStatus
		reason string
	}{{metav1.ConditionUnknown, lodiav1alpha1.ReasonReconciling}, {metav1.ConditionFalse, lodiav1alpha1.ReasonRestoring}} {
		d.setCondition(t, lodiav1alpha1.ConditionDatastoreReady, ready.status, ready.reason, 0)
		d.after(t, 0)
		if jobs := d.jobs(t); len(jobs) != 0 {
			t.Fatalf("an etcd whose DatastoreReady is %s got %v", ready.status, names(jobs))
		}
		d.says(t, metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, "the next step waits for DatastoreReady")
	}
	job := d.had(t, past{marked: time.Hour, running: true})
	startJob(t, job, d.now.Now())
	endJob(t, job, batchv1.JobFailed, podEnd{"check", 3, "2 keys are missing"})
	d.after(t, 0)
	d.says(t, metav1.ConditionFalse, lodiav1alpha1.ReasonRehearsalFailed, "2 keys are missing; a new Backup takes a full snapshot")
	if message := d.backupReady(t).Message; strings.Contains(message, "deleting Job") {
		t.Errorf("BackupReady says %q, and nothing starts while the etcd is not ready", message)
	}
}

type withoutSidecars struct {
	client.Reader
}

func (w withoutSidecars) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	err := w.Reader.Get(ctx, key, obj, opts...)
	if sts, ok := obj.(*appsv1.StatefulSet); ok {
		sts.Spec.Template.Spec.Containers = nil
	}
	return err
}

func TestANewRehearsalWaitsForWhatItIsMadeFrom(t *testing.T) {
	t.Parallel()
	d := newDaily(t, nil)
	d.fresh(t)
	replaced := d.had(t, past{marked: time.Hour, place: "S3 elsewhere"})
	waits := func(r *datastore.BackupRehearsalReconciler, message string) {
		t.Helper()
		d.save(t)
		if result := mustPass(t, r, d.ns, sourceName); result.RequeueAfter != time.Minute {
			t.Errorf("%s: the pass asks for the next in %s, want a minute", message, result.RequeueAfter)
		}
		d.says(t, metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, message)
		if job := d.only(t); job.ResourceVersion != replaced.ResourceVersion {
			t.Fatalf("%s, and yet Job %s is suspended %v after %s", message, job.Name, *job.Spec.Suspend, replaced.Name)
		}
	}
	moved := getEtcd(t, d.ns, sourceName)
	moved.Spec.Backup.Store.Prefix = "prod/elsewhere"
	if err := druidtest.RunMembers(t.Context(), k8s, moved, true); err != nil {
		t.Fatal(err)
	}
	waits(d.r, "the next rehearsal waits until every member saves there: member src-etcd-0 saves to S3 https://s3.example.test lodia-backups/prod/elsewhere")
	runMembers(t, d.ns, sourceName, true)
	bare := like(d.r)
	bare.Reader = withoutSidecars{d.r.Reader}
	waits(bare, "the next rehearsal waits for the StatefulSet of Etcd src-etcd, whose sidecar it is made from")
}

func TestAnEtcdThatWasReadyAtAnEarlierGenerationIsRehearsed(t *testing.T) {
	t.Parallel()
	d := newDaily(t, nil)
	cp := getControlPlane(t, d.ns, sourceName)
	if c := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionDatastoreReady); c.Status != metav1.ConditionTrue || c.ObservedGeneration >= cp.Generation {
		t.Fatalf("DatastoreReady is %+v, want it True at a generation before %d", c, cp.Generation)
	}
	d.after(t, 0)
	if value, _ := d.marks(t); value != string(d.only(t).UID) {
		t.Errorf("the mark is %q, want the UID of Job %s", value, d.only(t).Name)
	}
	d.says(t, metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, "put its mark at")
	if c := d.backupReady(t); c.ObservedGeneration != cp.Generation {
		t.Errorf("BackupReady is at generation %d, want the ControlPlane's, %d", c.ObservedGeneration, cp.Generation)
	}
}

func TestADeletedControlPlaneLeavesItsRehearsalAlone(t *testing.T) {
	t.Parallel()
	d := newDaily(t, nil)
	d.fresh(t)
	job := d.had(t, past{marked: time.Hour, running: true})
	d.after(t, 0)
	startJob(t, job, d.now.Now())
	endJob(t, job, batchv1.JobFailed, podEnd{"check", 3, "2 keys are missing"})
	if err := k8s.Delete(t.Context(), getControlPlane(t, d.ns, sourceName)); err != nil {
		t.Fatal(err)
	}
	deleting := getControlPlane(t, d.ns, sourceName)
	d.pass(t)
	if is := getControlPlane(t, d.ns, sourceName); is.ResourceVersion != deleting.ResourceVersion {
		t.Errorf("a ControlPlane that is being deleted was written, and its BackupReady is %+v", d.backupReady(t))
	}
	if left := d.only(t); left.UID != job.UID || rehearsal.Of(left).Answer != "" {
		t.Errorf("Job %s is answered %q, want %s without an answer", left.Name, rehearsal.Of(left).Answer, job.Name)
	}
}

func TestAChangeOfARehearsalsStatusBringsAPass(t *testing.T) {
	t.Parallel()
	src := newSource(t, nil, nil)
	if err := druidtest.SnapshotLeases(t.Context(), k8s, src.ns, sourceName, nil, &druidtest.Saved{At: time.Now()}); err != nil {
		t.Fatal(err)
	}
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name: "src-rehearsal-1", Namespace: src.ns, Labels: map[string]string{lodiav1alpha1.ControlPlaneLabel: sourceName},
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(getControlPlane(t, src.ns, sourceName), lodiav1alpha1.GroupVersion.WithKind("ControlPlane"))},
		},
		Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever, Containers: []corev1.Container{{Name: "check", Image: "etcd"}},
		}}},
	}
	create(t, job)
	consistently(t, func() error {
		return k8s.Get(t.Context(), client.ObjectKeyFromObject(job), &batchv1.Job{})
	})

	job.Labels, job.Status.StartTime = rehearsal.Labels(sourceName), new(metav1.Now())
	if err := k8s.Status().Update(t.Context(), job); err != nil {
		t.Fatal(err)
	}

	testenv.Eventually(t, func() error {
		err := k8s.Get(t.Context(), client.ObjectKeyFromObject(job), &batchv1.Job{})
		if apierrors.IsNotFound(err) {
			return nil
		}
		return errors.Join(errors.New("the suite's manager, whose rehearsals are off, left the Job that has started"), err)
	})
}

func TestAnEditOfTheStoreAndNewKeysEachBringAPassOfTheRehearsal(t *testing.T) {
	t.Parallel()
	ns, credentialsNamespace := namespace(t), namespace(t)
	const cp = "brought"
	create(t, credentials(credentialsNamespace))
	createClass(t, fullClass(cp, credentialsNamespace))
	if err := druidtest.SnapshotLeases(t.Context(), k8s, ns, cp, nil, &druidtest.Saved{At: time.Now()}); err != nil {
		t.Fatal(err)
	}
	create(t, controlPlane(ns, cp, cp))
	writeGeneration(t, ns, cp, 1)
	waitEtcd(t, ns, cp, namesGeneration(1))
	readyOn(t, ns, cp, 1)
	pause(t, ns, cp)
	key := client.ObjectKey{Namespace: ns, Name: cp}
	quiet := func() int {
		t.Helper()
		passes, since := rehearsalReads.passesOf(key), time.Now()
		testenv.Eventually(t, func() error {
			if now := rehearsalReads.passesOf(key); now != passes {
				passes, since = now, time.Now()
			}
			if time.Since(since) < 2*time.Second {
				return fmt.Errorf("pass %d was less than 2 seconds ago", passes)
			}
			return nil
		})
		return passes
	}
	brings := func(what string, change func()) {
		t.Helper()
		before := quiet()
		change()
		testenv.Eventually(t, func() error {
			if rehearsalReads.passesOf(key) == before {
				return fmt.Errorf("%s brought no pass", what)
			}
			return nil
		})
	}

	brings("an edit of the Etcd's store", func() { editStore(t, ns, cp, `{"spec":{"backup":{"store":{"prefix":"elsewhere"}}}}`) })
	brings("a new key in the copy of the credentials", func() {
		credentials := getCopy(t, ns, cp)
		credentials.Data["secretAccessKey"] = []byte("another")
		if err := k8s.Update(t.Context(), credentials); err != nil {
			t.Fatal(err)
		}
	})
	before := quiet()
	setEtcdStatus(t, ns, cp, druidtest.Members(1, 0))
	if now := quiet(); now != before {
		t.Errorf("a new status of the Etcd brought %d passes, want none", now-before)
	}
}

func TestBackupReadyNamesWhatTheStatusCannotHoldOfAStore(t *testing.T) {
	t.Parallel()
	ns, credentialsNamespace := namespace(t), namespace(t)
	const cp = "named-store"
	create(t, credentials(credentialsNamespace))
	createClass(t, fullClass(cp, credentialsNamespace))
	heldTenant(t, ns, cp, cp, nil)
	r := &datastore.BackupRehearsalReconciler{Client: unpaused(k8s), Reader: k8s, Druid: newDruid()}
	for _, edit := range []struct{ patch, why string }{
		{storeEdits[0].patch, "its provider is none of S3, GCS, ABS and Swift"},
		{storeEdits[1].patch, "its bucket is not 1 to 63 characters long"},
		{`{"spec":{"backup":{"store":{"prefix":"prod\u0001x"}}}}`, "its prefix holds a control character, U+FFFE or U+FFFF"},
	} {
		editStore(t, ns, cp, edit.patch)
		mustPass(t, r, ns, cp)
		c := meta.FindStatusCondition(getControlPlane(t, ns, cp).Status.Conditions, lodiav1alpha1.ConditionBackupReady)
		if c == nil || c.Status != metav1.ConditionFalse || c.Reason != lodiav1alpha1.ReasonStoreUnsupported || !strings.Contains(c.Message, edit.why) {
			t.Errorf("BackupReady is %+v, want False, %s, with %q", c, lodiav1alpha1.ReasonStoreUnsupported, edit.why)
		}
	}
}

func TestAnEtcdOfAnotherControlPlaneCountsAsNone(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "anothers-etcd"
	createClass(t, newClass(cp, "Retain"))
	heldTenant(t, ns, cp, cp, nil)
	predecessors := interceptor.NewClient(unpaused(k8s), interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		err := c.Get(ctx, key, obj, opts...)
		if etcd, ok := obj.(*druidv1alpha1.Etcd); ok && err == nil {
			etcd.OwnerReferences[0].UID = "another"
		}
		return err
	}})
	mustPass(t, &datastore.BackupRehearsalReconciler{Client: predecessors, Reader: k8s, Druid: newDruid()}, ns, cp)
	if c := meta.FindStatusCondition(getControlPlane(t, ns, cp).Status.Conditions, lodiav1alpha1.ConditionBackupReady); c == nil || c.Reason != lodiav1alpha1.ReasonWaitingForDatastore {
		t.Errorf("beside the Etcd of a ControlPlane with another UID BackupReady is %+v, want %s", c, lodiav1alpha1.ReasonWaitingForDatastore)
	}
}

func TestABackupRehearsalWhoseStatusWritesConflictComesBackWithoutAnError(t *testing.T) {
	t.Parallel()
	ns := leftAlone(t)
	cp := controlPlane(ns, "overtaken", "")
	cp.Finalizers = []string{lodiav1alpha1.DatastoreFinalizer}
	if err := k8s.Create(t.Context(), cp); err != nil {
		t.Fatal(err)
	}
	pass := func(c client.Client) (ctrl.Result, error) {
		return passOf(t, &datastore.BackupRehearsalReconciler{Client: c, Reader: k8s, Druid: newDruid()}, ns, cp.Name)
	}
	result, err := pass(testenv.Overtaken(k8s))
	wantConflict(t, result, err)
	if result, err := pass(testenv.OvertakenOnce(k8s)); err != nil || result != (ctrl.Result{}) {
		t.Errorf("a pass whose first status write alone conflicts returned %+v, %v, want neither a requeue nor an error", result, err)
	}
	if c := meta.FindStatusCondition(getControlPlane(t, ns, cp.Name).Status.Conditions, lodiav1alpha1.ConditionBackupReady); c == nil || c.Reason != lodiav1alpha1.ReasonWaitingForDatastore {
		t.Errorf("BackupReady is %+v after that pass, want %s", c, lodiav1alpha1.ReasonWaitingForDatastore)
	}
}

func TestAPassOnACacheBehindTheBackupRehearsalsLastWriteSendsNoRequest(t *testing.T) {
	t.Parallel()
	ns := leftAlone(t)
	cp := controlPlane(ns, "behind", "")
	cp.Finalizers = []string{lodiav1alpha1.DatastoreFinalizer}
	if err := k8s.Create(t.Context(), cp); err != nil {
		t.Fatal(err)
	}
	behind := getControlPlane(t, ns, cp.Name)
	r := &datastore.BackupRehearsalReconciler{Client: k8s, Reader: k8s, Druid: newDruid()}
	mustPass(t, r, ns, cp.Name)
	if getControlPlane(t, ns, cp.Name).ResourceVersion == behind.ResourceVersion {
		t.Fatal("the first pass wrote nothing")
	}
	var requests testenv.Requests
	r.Client, r.Reader = requests.Cache(k8s, behind), requests.Server(k8s)
	if result := mustPass(t, r, ns, cp.Name); result.RequeueAfter != consistency.Stale || requests.Sent() != 0 {
		t.Errorf("a pass on a cache behind its own last write requeues after %s and sent %d requests, want %s and none", result.RequeueAfter, requests.Sent(), consistency.Stale)
	}
}

func TestAJobIsMarkedByThePassAfterTheOneThatMadeItWithoutAConflict(t *testing.T) {
	t.Parallel()
	d := newDaily(t, nil)
	d.save(t)
	dials, patches := 0, 0
	d.r.EtcdClient = func(ctx context.Context, etcd *etcddruid.Store) (*clientv3.Client, error) {
		dials++
		return d.dial(ctx, etcd)
	}
	r := d.with(interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if err := c.Create(ctx, obj, opts...); err != nil {
				return err
			}
			job, ok := obj.(*batchv1.Job)
			if !ok {
				return nil
			}
			written := job.DeepCopy()
			written.Annotations["test.lodia.io/written-by-the-job-controller"] = "yes"
			return k8s.Patch(ctx, written, client.MergeFrom(job))
		},
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if _, ok := obj.(*batchv1.Job); ok {
				patches++
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
	})

	mustPass(t, r, d.ns, sourceName)
	job := d.only(t)
	if marked := job.Annotations["lodia.io/rehearsal-marked"]; marked != "" || dials != 0 || patches != 0 {
		t.Fatalf("the pass that made Job %s says %q after %d calls of the etcd and %d patches of Jobs, want none", job.Name, marked, dials, patches)
	}
	d.says(t, metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, "Job "+job.Name+" is made, and gets its mark in the next pass")

	mustPass(t, r, d.ns, sourceName)
	if marked := d.only(t).Annotations["lodia.io/rehearsal-marked"]; marked == "" || dials != 1 || patches != 1 {
		t.Errorf("the next pass left %q after %d calls of the etcd and %d patches of Jobs, want a mark after one of each", marked, dials, patches)
	}
	if value, _ := d.marks(t); value != string(job.UID) {
		t.Errorf("the mark is %q, want the UID of Job %s, %s", value, job.Name, job.UID)
	}
	d.says(t, metav1.ConditionUnknown, lodiav1alpha1.ReasonRehearsing, "Job "+job.Name+" put its mark at")
}
