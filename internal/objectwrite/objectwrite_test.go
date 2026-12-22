// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package objectwrite_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/uuid"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/objectwrite"
	"go.lodia.io/lodia/internal/operator"
	"go.lodia.io/lodia/internal/testenv"
)

const manager = "lodia/test"

var (
	k8s      client.WithWatch
	recorded func() (*consistency.Record, client.Client, client.Reader)
	starting = apierrors.NewServiceUnavailable("the API server is starting")
	denied   = apierrors.NewForbidden(schema.GroupResource{}, "", errors.New("denied by a policy"))
)

func TestMain(m *testing.M) {
	testenv.SkipUnlessAvailable("the object writer's tests")
	env := testenv.Start(testenv.Options{Scheme: operator.Scheme()})
	k8s = env.Client
	mgr := env.Manager(env.Admin(), false, operator.DiscoveryConfig{})
	var err error
	if recorded, err = testenv.Records(mgr, operator.Served{}); err != nil {
		env.Fatal("records", err)
	}
	env.StartManager(mgr)
	os.Exit(env.Finish(m.Run()))
}

type controller struct {
	client.Client
	record *consistency.Record
	live   *reader
	memory objectwrite.Memory
	sent   []string
	on     map[string]func() error
}

type reader struct {
	client.Reader
	gets []string
	on   func() error
}

func (r *reader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	r.gets = append(r.gets, key.Name)
	if r.on != nil {
		if err := r.on(); err != nil {
			return err
		}
	}
	return r.Reader.Get(ctx, key, obj, opts...)
}

func started() *controller {
	record, recording, live := recorded()
	return &controller{Client: recording, record: record, live: &reader{Reader: live}, on: map[string]func() error{}}
}

func (c *controller) send(what string, request func() error) error {
	c.sent = append(c.sent, what)
	if on := c.on[what]; on != nil {
		if err := on(); err != nil {
			return err
		}
	}
	return request()
}

func (c *controller) Apply(ctx context.Context, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
	what := name(obj.(client.Object))
	if len((&client.ApplyOptions{}).ApplyOptions(opts).DryRun) > 0 {
		what = "dry run of " + what
	}
	return c.send(what, func() error { return c.Client.Apply(ctx, obj, opts...) })
}

func (c *controller) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	return c.send("patch of "+name(obj), func() error { return c.Client.Patch(ctx, obj, patch, opts...) })
}

func (c *controller) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	return c.send("deletion of "+name(obj), func() error { return c.Client.Delete(ctx, obj, opts...) })
}

func (c *controller) pass(t *testing.T, cp *lodiav1alpha1.ControlPlane, held bool) (context.Context, *objectwrite.Pass) {
	t.Helper()
	var ctx context.Context
	testenv.Eventually(t, func() error {
		begun, begins, err := c.record.Begin(t.Context(), client.ObjectKeyFromObject(cp))
		if err != nil || !begins {
			return errors.Join(errors.New("the cache is behind"), err)
		}
		ctx = begun
		return nil
	})
	c.sent, c.live.gets = nil, nil
	return ctx, objectwrite.Writer{Client: c, Live: c.live, Manager: manager, Memory: &c.memory}.Pass(cp, held)
}

func (c *controller) apply(t *testing.T, cp *lodiav1alpha1.ControlPlane, objects ...client.Object) []string {
	t.Helper()
	ctx, pass := c.pass(t, cp, false)
	return outcomes(pass.Apply(ctx, rendered(objects...)...))
}

func rendered(objects ...client.Object) []objectwrite.Object {
	var out []objectwrite.Object
	for _, obj := range objects {
		out = append(out, objectwrite.Object{Render: obj})
	}
	return out
}

func outcomes(results []objectwrite.Result) []string {
	var out []string
	for _, r := range results {
		var outcome string
		switch {
		case r.Owner != nil:
			outcome = "kept by " + r.Owner.Kind + " " + r.Owner.Name
		case r.Refused != nil:
			outcome = "refused"
		case r.Failed != nil:
			outcome = "failed"
		case r.LeftOut:
			outcome = "left out"
		case r.Applied:
			outcome = "applied"
		case r.Stored != nil:
			outcome = "as it was"
		}
		out = append(out, r.Name+" "+outcome)
	}
	return out
}

func controlPlane(t *testing.T) *lodiav1alpha1.ControlPlane {
	t.Helper()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "objectwrite-"}}
	if err := k8s.Create(t.Context(), ns); err != nil {
		t.Fatal(err)
	}
	return named(ns.Name, "dev")
}

func named(ns, name string) *lodiav1alpha1.ControlPlane {
	return &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, UID: uuid.NewUUID()}}
}

func another(ns string) *lodiav1alpha1.ControlPlane { return named(ns, "other") }

func of(cp *lodiav1alpha1.ControlPlane, name string) metav1.ObjectMeta {
	return metav1.ObjectMeta{
		Namespace: cp.Namespace, Name: name, Labels: map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name},
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(cp, lodiav1alpha1.GroupVersion.WithKind("ControlPlane"))},
	}
}

func file(cp *lodiav1alpha1.ControlPlane, name, text string) *corev1.ConfigMap {
	return &corev1.ConfigMap{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"}, ObjectMeta: of(cp, name), Data: map[string]string{"text": text}}
}

func deployment(cp *lodiav1alpha1.ControlPlane, name string, mounted ...string) *appsv1.Deployment {
	d := &appsv1.Deployment{
		TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"}, ObjectMeta: of(cp, name),
		Spec: appsv1.DeploymentSpec{
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": name}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": name}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "example.com/main:v1"}}},
			},
		},
	}
	for _, file := range mounted {
		d.Spec.Template.Spec.Volumes = append(d.Spec.Template.Spec.Volumes, corev1.Volume{Name: file, VolumeSource: corev1.VolumeSource{
			ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: file}},
		}})
	}
	return d
}

func name(obj client.Object) string {
	return obj.GetObjectKind().GroupVersionKind().Kind + " " + obj.GetName()
}

func create[T client.Object](t *testing.T, obj T, opts ...client.CreateOption) T {
	t.Helper()
	if err := k8s.Create(t.Context(), obj, opts...); err != nil {
		t.Fatal(err)
	}
	return obj
}

func stored(t *testing.T, obj client.Object) *metav1.PartialObjectMetadata {
	t.Helper()
	m := metadata(obj)
	if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(obj), m); err != nil {
		t.Fatal(err)
	}
	return m
}

func texts(t *testing.T, cp *lodiav1alpha1.ControlPlane, files ...string) []string {
	t.Helper()
	var out []string
	for _, file := range files {
		cm := &corev1.ConfigMap{}
		if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: file}, cm); err != nil {
			t.Fatal(err)
		}
		out = append(out, file+" "+cm.Data["text"])
	}
	return out
}

func metadata(obj client.Object) *metav1.PartialObjectMetadata {
	m := &metav1.PartialObjectMetadata{}
	m.SetGroupVersionKind(obj.GetObjectKind().GroupVersionKind())
	m.Namespace, m.Name = obj.GetNamespace(), obj.GetName()
	return m
}

func (c *controller) sees(t *testing.T, obj client.Object, version string) {
	t.Helper()
	testenv.Eventually(t, func() error {
		cached := client.Object(metadata(obj))
		if _, isFile := obj.(*corev1.ConfigMap); !isFile {
			cached = obj.DeepCopyObject().(client.Object)
			cached.SetResourceVersion("")
		}
		if err := c.Get(t.Context(), client.ObjectKeyFromObject(obj), cached); client.IgnoreNotFound(err) != nil {
			return err
		}
		if cached.GetResourceVersion() != version {
			return fmt.Errorf("the cache holds %s at %q, want %q", name(obj), cached.GetResourceVersion(), version)
		}
		return nil
	})
}

func expect(t *testing.T, what string, got, want []string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("%s\n%q, want\n%q", what, got, want)
	}
}

func TestWhatIsNotWrittenLeavesOutOnlyWhatMountsIt(t *testing.T) {
	cp := controlPlane(t)
	c := started()
	kept := create(t, file(another(cp.Namespace), "kept", "theirs"))
	c.sees(t, kept, kept.ResourceVersion)
	c.on["ConfigMap refused"] = func() error { return denied }
	c.on["ConfigMap failed"] = func() error { return starting }
	objects := []client.Object{
		file(cp, "refused", "a"), file(cp, "failed", "a"), file(cp, "kept", "a"),
		deployment(cp, "mounts-refused", "last", "refused"), deployment(cp, "mounts-failed", "failed"), deployment(cp, "mounts-kept", "kept"),
		deployment(cp, "mounts-last", "last"), file(cp, "last", "a"),
	}
	expect(t, "the first pass left", c.apply(t, cp, objects...), []string{
		"ConfigMap refused refused", "ConfigMap failed failed", "ConfigMap kept kept by ControlPlane other",
		"Deployment mounts-refused left out", "Deployment mounts-failed left out", "Deployment mounts-kept left out",
		"Deployment mounts-last applied", "ConfigMap last applied",
	})
	expect(t, "the first pass sent", c.sent, []string{"ConfigMap refused", "ConfigMap failed", "Deployment mounts-last", "ConfigMap last"})

	clear(c.on)
	expect(t, "the pass after it left", c.apply(t, cp, objects...), []string{
		"ConfigMap refused applied", "ConfigMap failed applied", "ConfigMap kept kept by ControlPlane other",
		"Deployment mounts-refused applied", "Deployment mounts-failed applied", "Deployment mounts-kept left out",
		"Deployment mounts-last applied", "ConfigMap last applied",
	})
	expect(t, "the pass after it sent", c.sent, []string{
		"Deployment mounts-last", "ConfigMap last",
		"ConfigMap refused", "Deployment mounts-refused", "ConfigMap failed", "Deployment mounts-failed",
	})
	if now := stored(t, kept); now.ResourceVersion != kept.ResourceVersion {
		t.Errorf("another owner's ConfigMap went from version %s to %s", kept.ResourceVersion, now.ResourceVersion)
	}
}

func TestAWriteThatHangsTakesNoTurnOfAnother(t *testing.T) {
	cp := controlPlane(t)
	c := started()
	hanging, other := file(cp, "hanging", "a"), file(cp, "other", "a")
	c.on["ConfigMap hanging"] = func() error { return starting }
	c.on["ConfigMap other"] = func() error { return starting }
	expect(t, "the first pass left", c.apply(t, cp, hanging, other), []string{"ConfigMap hanging failed", "ConfigMap other failed"})

	clear(c.on)
	ctx, pass := c.pass(t, cp, false)
	ctx, end := context.WithCancel(ctx)
	c.on["ConfigMap hanging"] = func() error { end(); return ctx.Err() }
	expect(t, "the pass whose time a webhook takes left", outcomes(pass.Apply(ctx, rendered(hanging, other)...)), []string{"ConfigMap hanging failed", "ConfigMap other failed"})
	expect(t, "the pass whose time a webhook takes sent", c.sent, []string{"ConfigMap hanging"})

	clear(c.on)
	expect(t, "the pass after it left", c.apply(t, cp, hanging, other), []string{"ConfigMap hanging applied", "ConfigMap other applied"})
	expect(t, "the pass after it sent", c.sent, []string{"ConfigMap other", "ConfigMap hanging"})
}

func TestAnObjectWithoutTheLabelIsReadLiveOnlyForItsOwnersName(t *testing.T) {
	for _, row := range []struct {
		name string
		of   func(ns string) *lodiav1alpha1.ControlPlane
		live func(*testing.T, client.Object) error
		want string
		gets []string
	}{
		{"another owner's", another, nil, "ConfigMap file kept by ControlPlane other", []string{"file"}},
		{"another owner's, and gone since", another, func(t *testing.T, obj client.Object) error { return k8s.Delete(t.Context(), obj) }, "ConfigMap file refused", []string{"file"}},
		{"another owner's, and not read", another, func(*testing.T, client.Object) error { return starting }, "ConfigMap file refused", []string{"file"}},
		{"nobody's", nil, nil, "ConfigMap file applied", nil},
	} {
		t.Run(row.name, func(t *testing.T) {
			cp := controlPlane(t)
			obj := file(cp, "file", "theirs")
			obj.Labels, obj.OwnerReferences = nil, nil
			if row.of != nil {
				obj.OwnerReferences = of(row.of(cp.Namespace), "file").OwnerReferences
			}
			create(t, obj, client.FieldOwner("someone"))
			c := started()
			if row.live != nil {
				c.live.on = func() error { return row.live(t, obj) }
			}
			expect(t, "the pass left", c.apply(t, cp, file(cp, "file", "a")), []string{row.want})
			expect(t, "the pass read live", c.live.gets, row.gets)
		})
	}
}

func TestAHeldPassCreatesWhatIsMissingAndSendsOverTheRestWhatItIsToldTo(t *testing.T) {
	cp := controlPlane(t)
	c := started()
	names := []string{"rest", "always", "repaired", "whole"}
	for _, n := range names {
		c.apply(t, cp, file(cp, n, "a"))
	}
	patch := func(patch []byte) func(client.Object) ([]byte, error) {
		return func(client.Object) ([]byte, error) { return patch, nil }
	}
	ctx, pass := c.pass(t, cp, true)
	expect(t, "the held pass left", outcomes(pass.Apply(ctx,
		objectwrite.Object{Render: file(cp, "rest", "b")},
		objectwrite.Object{Render: file(cp, "always", "b"), Always: true},
		objectwrite.Object{Render: file(cp, "repaired", "b"), Repair: patch([]byte(`{"data":{"text":"repaired"}}`))},
		objectwrite.Object{Render: file(cp, "whole", "b"), Repair: patch(nil)},
		objectwrite.Object{Render: file(cp, "missing", "b")},
	)), []string{"ConfigMap rest as it was", "ConfigMap always applied", "ConfigMap repaired as it was", "ConfigMap whole as it was", "ConfigMap missing applied"})
	expect(t, "the held pass sent", c.sent, []string{"ConfigMap always", "patch of ConfigMap repaired", "ConfigMap missing"})
	expect(t, "the ConfigMaps hold", texts(t, cp, append(names, "missing")...), []string{"rest a", "always b", "repaired repaired", "whole a", "missing b"})
}

func TestOnlyWhatTheTenantControlsIsDeleted(t *testing.T) {
	cp := controlPlane(t)
	c := started()
	c.apply(t, cp, file(cp, "own", "a"), file(cp, "replaced", "a"))
	theirs, nobodys := file(another(cp.Namespace), "theirs", "a"), file(cp, "nobodys", "a")
	nobodys.OwnerReferences = nil
	for _, obj := range []client.Object{theirs, nobodys} {
		create(t, obj)
		c.sees(t, obj, obj.GetResourceVersion())
	}
	successor := file(another(cp.Namespace), "replaced", "a")
	c.on["deletion of ConfigMap replaced"] = func() error {
		return errors.Join(k8s.Delete(t.Context(), file(cp, "replaced", "")), k8s.Create(t.Context(), successor))
	}
	ctx, pass := c.pass(t, cp, false)
	for _, n := range []string{"own", "theirs", "nobodys", "missing"} {
		if err := pass.Delete(ctx, file(cp, n, "")); err != nil {
			t.Errorf("the deletion of %s returned %v", n, err)
		}
	}
	if err := pass.Delete(ctx, file(cp, "replaced", "")); !apierrors.IsConflict(err) {
		t.Errorf("the deletion of an object that another has replaced returned %v, want a conflict", err)
	}
	expect(t, "the pass sent", c.sent, []string{"deletion of ConfigMap own", "deletion of ConfigMap replaced"})
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: "own"}, &corev1.ConfigMap{}); !apierrors.IsNotFound(err) {
		t.Errorf("the tenant's own ConfigMap is read with %v, want it gone", err)
	}
	if now := stored(t, successor); now.UID != successor.UID {
		t.Errorf("the successor's ConfigMap has UID %s, want %s", now.UID, successor.UID)
	}
}

func (c *controller) try(t *testing.T, cp *lodiav1alpha1.ControlPlane, objects ...objectwrite.Object) *objectwrite.Trial {
	t.Helper()
	ctx, pass := c.pass(t, cp, true)
	pass.Apply(ctx, objects...)
	tried := &objectwrite.Trial{}
	if err := pass.Try(ctx, tried, objects...); err != nil {
		t.Fatal(err)
	}
	return tried
}

func TestATrialIsOfWhatTheWritesOfThePassLeaveOpenAndEachPassMakesItAgain(t *testing.T) {
	cp := controlPlane(t)
	c := started()
	c.apply(t, cp, file(cp, "stored", "a"), file(cp, "refused", "a"), file(cp, "tried", "a"), deployment(cp, "mounts-tried", "tried"), deployment(cp, "mounts-stored", "stored"))
	kept := create(t, file(another(cp.Namespace), "kept", "theirs"))
	c.sees(t, kept, kept.ResourceVersion)
	c.on["ConfigMap refused"] = func() error { return denied }
	c.on["dry run of ConfigMap tried"] = func() error { return denied }
	objects := append([]objectwrite.Object{
		{Render: file(cp, "refused", "b"), Always: true},
		{Render: file(cp, "made", "b")},
		{Render: file(cp, "made-otherwise", "b"), Grant: file(cp, "made-otherwise", "c")},
	}, rendered(
		file(cp, "stored", "b"), file(cp, "tried", "b"), file(cp, "kept", "b"),
		deployment(cp, "mounts-refused", "refused"), deployment(cp, "mounts-tried", "tried"), deployment(cp, "mounts-stored", "stored"),
	)...)
	c.try(t, cp, objects...)
	expect(t, "the held pass sent", c.sent, []string{
		"ConfigMap refused", "ConfigMap made", "ConfigMap made-otherwise",
		"dry run of ConfigMap made-otherwise", "dry run of ConfigMap stored", "dry run of ConfigMap tried", "dry run of Deployment mounts-stored",
	})
	c.try(t, cp, objects...)
	expect(t, "the held pass after it sent", c.sent, []string{
		"ConfigMap refused",
		"dry run of ConfigMap made", "dry run of ConfigMap made-otherwise", "dry run of ConfigMap stored", "dry run of ConfigMap tried", "dry run of Deployment mounts-stored",
	})
	expect(t, "the ConfigMaps hold", texts(t, cp, "made-otherwise", "stored"), []string{"made-otherwise b", "stored a"})
}

func TestATrialHasTheForceOfTheWrite(t *testing.T) {
	cp := controlPlane(t)
	c := started()
	c.apply(t, cp, file(cp, "edited", "a"))
	edited := file(cp, "edited", "by hand")
	if err := k8s.Update(t.Context(), edited, client.FieldOwner("kubectl-edit")); err != nil {
		t.Fatal(err)
	}
	c.sees(t, edited, edited.ResourceVersion)
	if tried := c.try(t, cp, rendered(file(cp, "edited", "a"))...); !tried.Silent() {
		t.Errorf("the trial of a write that takes a field back found %v", tried.Refusals)
	}
	expect(t, "the held pass sent", c.sent, []string{"dry run of ConfigMap edited"})
}

type answers struct {
	client.Client
	to map[string]error
}

func (a answers) Apply(_ context.Context, obj runtime.ApplyConfiguration, _ ...client.ApplyOption) error {
	return a.to[name(obj.(client.Object))]
}

func TestATrialEndsTheConditionWithWhatItFound(t *testing.T) {
	const running = "kube-apiserver has 1 of 1 replicas ready"
	const invalid = "spec.authentication is invalid"
	const refused = "; the grant's write of ConfigMap a, Deployment b would be refused: the API server refuses the dry run; the reason is in Lodia's log"
	const explained = "; the grant's write of the render of c would be refused: the API server refuses the dry run: a field is empty"
	const untried = "; the grant's write of ConfigMap d, ConfigMap e, ConfigMap f cannot be tried: admission webhook \"probe.lodia.io\" does not support dry run, admission webhook \"other.lodia.io\" does not support dry run"
	unsupported := func(webhook string) error {
		return apierrors.NewBadRequest("admission webhook \"" + webhook + "\" does not support dry run")
	}
	cp := named("team-a", "dev")
	refusing := map[string]error{"ConfigMap a": denied, "Deployment b": denied}
	untrying := map[string]error{"ConfigMap d": unsupported("probe.lodia.io"), "ConfigMap e": unsupported("other.lodia.io"), "ConfigMap f": unsupported("probe.lodia.io")}
	all := map[string]error{"ConfigMap c": denied}
	maps.Copy(all, refusing)
	maps.Copy(all, untrying)
	for _, row := range []struct {
		name   string
		to     map[string]error
		status metav1.ConditionStatus
		reason string
		before string
		want   string
		found  string
	}{
		{"nothing", nil, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, running, lodiav1alpha1.ReasonReady, ""},
		{"refused", refusing, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, running, lodiav1alpha1.ReasonRefused, refused},
		{"untried", untrying, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, running, lodiav1alpha1.ReasonRefusedBeforeHold, untried},
		{"both", all, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, running, lodiav1alpha1.ReasonRefused, refused + explained + untried},
		{"untried beside another refusal", untrying, metav1.ConditionTrue, lodiav1alpha1.ReasonAuthenticationInvalid, running + "; " + invalid, lodiav1alpha1.ReasonAuthenticationInvalid, untried},
		{"refused over what does not serve", refusing, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable, "kube-apiserver has 0 of 1 replicas ready", lodiav1alpha1.ReasonUnavailable, refused},
	} {
		t.Run(row.name, func(t *testing.T) {
			tried := &objectwrite.Trial{}
			pass := objectwrite.Writer{Client: answers{to: row.to}, Manager: manager, Memory: &objectwrite.Memory{}}.Pass(cp, true)
			err := pass.Try(t.Context(), tried,
				objectwrite.Object{Render: file(cp, "a", "")}, objectwrite.Object{Render: deployment(cp, "b")},
				objectwrite.Object{Render: file(cp, "c", ""), Named: "the render of c", Explain: func(error) (string, error) { return ": a field is empty", nil }},
				objectwrite.Object{Render: file(cp, "d", "")}, objectwrite.Object{Render: file(cp, "e", "")}, objectwrite.Object{Render: file(cp, "f", "")})
			if err != nil {
				t.Fatal(err)
			}
			before := metav1.Condition{Type: lodiav1alpha1.ConditionAPIServerReady, Status: row.status, Reason: row.reason, Message: row.before}
			want := before
			want.Reason, want.Message = row.want, row.before+row.found
			if got := tried.On(before); got != want {
				t.Errorf("the trial gives\n%+v, want\n%+v", got, want)
			}
		})
	}
}

func TestADryRunWithoutAnAnswerEndsTheTrial(t *testing.T) {
	cp := named("team-a", "dev")
	tried := &objectwrite.Trial{}
	pass := objectwrite.Writer{Client: answers{to: map[string]error{"ConfigMap a": starting}}, Manager: manager, Memory: &objectwrite.Memory{}}.Pass(cp, true)
	if err := pass.Try(t.Context(), tried, rendered(file(cp, "a", ""))...); !apierrors.IsServiceUnavailable(err) || !tried.Silent() {
		t.Errorf("a dry run without an answer returned %v, and the trial says %+v", err, tried.On(metav1.Condition{}))
	}
}
