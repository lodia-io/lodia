// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package objectwrite_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/uuid"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/objectwrite"
	"go.lodia.io/lodia/internal/operator"
	"go.lodia.io/lodia/internal/testenv"
)

const manager = "lodia/test"

var (
	k8s      client.WithWatch
	cached   cache.Cache
	recorded func() (*consistency.Record, client.Client, client.Reader)
	starting = apierrors.NewServiceUnavailable("the API server is starting")
	denied   = apierrors.NewForbidden(schema.GroupResource{}, "", errors.New("denied by a policy"))
	barred   = apierrors.NewForbidden(schema.GroupResource{}, "", errors.New("denied by another"))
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
	cached = mgr.GetCache()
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

func (c *controller) unchanged(t *testing.T, cp *lodiav1alpha1.ControlPlane, obj client.Object) bool {
	t.Helper()
	ctx, pass := c.pass(t, cp, false)
	return pass.Unchanged(ctx, objectwrite.Object{Render: metadata(t, obj)})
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

func service(cp *lodiav1alpha1.ControlPlane, name string) *corev1.Service {
	return &corev1.Service{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Service"}, ObjectMeta: of(cp, name),
		Spec: corev1.ServiceSpec{Selector: map[string]string{"app": name}, Ports: []corev1.ServicePort{{Port: 80, TargetPort: intstr.FromInt32(8080)}}},
	}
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
	m := metadata(t, obj)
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

func metadata(t *testing.T, obj client.Object) *metav1.PartialObjectMetadata {
	t.Helper()
	gvk, err := apiutil.GVKForObject(obj, k8s.Scheme())
	if err != nil {
		t.Fatal(err)
	}
	m := &metav1.PartialObjectMetadata{}
	m.SetGroupVersionKind(gvk)
	m.Namespace, m.Name = obj.GetNamespace(), obj.GetName()
	return m
}

func (c *controller) sees(t *testing.T, obj client.Object, version string) {
	t.Helper()
	testenv.Eventually(t, func() error {
		held := client.Object(metadata(t, obj))
		if _, isFile := obj.(*corev1.ConfigMap); !isFile {
			held = obj.DeepCopyObject().(client.Object)
			held.SetResourceVersion("")
		}
		err := c.Get(t.Context(), client.ObjectKeyFromObject(obj), held)
		if client.IgnoreNotFound(err) != nil {
			return err
		}
		if held.GetResourceVersion() != version {
			return fmt.Errorf("the cache holds %s at %q, want %q", name(metadata(t, obj)), held.GetResourceVersion(), version)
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
	expect(t, "the pass after it sent", c.sent, []string{"ConfigMap refused", "Deployment mounts-refused", "ConfigMap failed", "Deployment mounts-failed"})
	if now := stored(t, kept); now.ResourceVersion != kept.ResourceVersion {
		t.Errorf("another owner's ConfigMap went from version %s to %s", kept.ResourceVersion, now.ResourceVersion)
	}
}

func nextImage(d *appsv1.Deployment) *appsv1.Deployment {
	d.Spec.Template.Spec.Containers[0].Image = "example.com/main:v2"
	return d
}

func running(t *testing.T, cp *lodiav1alpha1.ControlPlane) string {
	t.Helper()
	d := &appsv1.Deployment{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: "main"}, d); err != nil {
		if apierrors.IsNotFound(err) {
			return ""
		}
		t.Fatal(err)
	}
	return runs(d)
}

func runs(d *appsv1.Deployment) string {
	return d.Spec.Template.Spec.Containers[0].Image + " restarted " + d.Spec.Template.Annotations["example.com/restarted"]
}

func restart(value string) func(client.Object) ([]byte, error) {
	return func(stored client.Object) ([]byte, error) {
		if stored.(*appsv1.Deployment).Spec.Template.Annotations["example.com/restarted"] == value {
			return nil, nil
		}
		return []byte(`{"spec":{"template":{"metadata":{"annotations":{"example.com/restarted":"` + value + `"}}}}}`), nil
	}
}

func TestADeploymentThatIsLeftOutIsRepairedWhileEveryFileThatTheStoredOneMountsIsThere(t *testing.T) {
	const before, repaired = "example.com/main:v1 restarted ", "example.com/main:v1 restarted now"
	for _, row := range []struct {
		name            string
		held            bool
		unstored, files []string
		added           []string
		theirs          bool
		repair          string
		on              map[string]error
		left, sent      []string
		running         string
	}{
		{
			name: "refused", files: []string{"file"}, repair: "now", on: map[string]error{"ConfigMap file": denied},
			left: []string{"ConfigMap file refused", "Deployment main left out"},
			sent: []string{"ConfigMap file", "patch of Deployment main"}, running: repaired,
		},
		{
			name: "without an answer", files: []string{"file"}, repair: "now", on: map[string]error{"ConfigMap file": starting},
			left: []string{"ConfigMap file failed", "Deployment main left out"},
			sent: []string{"ConfigMap file", "patch of Deployment main"}, running: repaired,
		},
		{
			name: "refused to a held pass", held: true, files: []string{"file"}, repair: "now", on: map[string]error{"ConfigMap file": denied},
			left: []string{"ConfigMap file refused", "Deployment main left out"},
			sent: []string{"ConfigMap file", "patch of Deployment main"}, running: repaired,
		},
		{
			name: "written by a held pass", held: true, files: []string{"file"}, repair: "now",
			left: []string{"ConfigMap file applied", "Deployment main as it was"},
			sent: []string{"ConfigMap file", "patch of Deployment main"}, running: repaired,
		},
		{
			name: "with a repair that is refused, too", files: []string{"file"}, repair: "now", on: map[string]error{"ConfigMap file": denied, "patch of Deployment main": denied},
			left: []string{"ConfigMap file refused", "Deployment main refused"},
			sent: []string{"ConfigMap file", "patch of Deployment main"}, running: before,
		},
		{
			name: "without a repair that is due", files: []string{"file"}, on: map[string]error{"ConfigMap file": denied},
			left: []string{"ConfigMap file refused", "Deployment main left out"},
			sent: []string{"ConfigMap file"}, running: before,
		},
		{
			name: "missing", files: []string{"file"}, unstored: []string{"file"}, repair: "now", on: map[string]error{"ConfigMap file": denied},
			left: []string{"ConfigMap file refused", "Deployment main left out"},
			sent: []string{"ConfigMap file"}, running: before,
		},
		{
			name: "one of two missing", files: []string{"file", "second"}, unstored: []string{"second"}, repair: "now", on: map[string]error{"ConfigMap file": denied, "ConfigMap second": denied},
			left: []string{"ConfigMap file refused", "ConfigMap second refused", "Deployment main left out"},
			sent: []string{"ConfigMap file", "ConfigMap second"}, running: before,
		},
		{
			name: "missing, and mounted by the render alone", files: []string{"file"}, added: []string{"added"}, repair: "now", on: map[string]error{"ConfigMap added": denied},
			left: []string{"ConfigMap file applied", "ConfigMap added refused", "Deployment main left out"},
			sent: []string{"ConfigMap file", "ConfigMap added", "patch of Deployment main"}, running: repaired,
		},
		{
			name: "another owner's", files: []string{"file"}, theirs: true, repair: "now",
			left: []string{"ConfigMap file kept by ControlPlane other", "Deployment main left out"}, running: before,
		},
		{
			name: "of a Deployment that is missing", files: []string{"file"}, unstored: []string{"main"}, repair: "now", on: map[string]error{"ConfigMap file": denied},
			left: []string{"ConfigMap file refused", "Deployment main left out"},
			sent: []string{"ConfigMap file"},
		},
	} {
		t.Run(row.name, func(t *testing.T) {
			cp := controlPlane(t)
			c := started()
			owner := cp
			if row.theirs {
				owner = another(cp.Namespace)
			}
			stands := []client.Object{deployment(cp, "main", row.files...)}
			objects := []objectwrite.Object{}
			for _, n := range row.files {
				stands = append(stands, file(owner, n, "a"))
			}
			mounted := slices.Concat(row.files, row.added)
			for _, n := range mounted {
				objects = append(objects, objectwrite.Object{Render: file(cp, n, "b"), Always: true})
			}
			for _, obj := range stands {
				if !slices.Contains(row.unstored, obj.GetName()) {
					create(t, obj)
					c.sees(t, obj, obj.GetResourceVersion())
				}
			}
			for what, answer := range row.on {
				c.on[what] = func() error { return answer }
			}
			objects = append(objects, objectwrite.Object{Render: nextImage(deployment(cp, "main", mounted...)), Repair: restart(row.repair)})
			ctx, pass := c.pass(t, cp, row.held)
			results := pass.Apply(ctx, objects...)
			expect(t, "the pass left", outcomes(results), row.left)
			expect(t, "the pass sent", c.sent, row.sent)
			if results[len(results)-1].Applied {
				t.Error("the Deployment is said to be stored as it was rendered")
			}
			if got := running(t, cp); got != row.running {
				t.Errorf("the Deployment runs %q, want %q", got, row.running)
			}
		})
	}
}

func TestARepairAloneWritesNoRenderAndGoesToNoPodThatLacksAFile(t *testing.T) {
	const before, repaired = "example.com/main:v1 restarted ", "example.com/main:v1 restarted now"
	for _, row := range []struct {
		name       string
		stands     []string
		theirs     bool
		on         error
		left, sent []string
		running    string
	}{
		{"with its file", []string{"file", "main"}, false, nil, []string{"ConfigMap file as it was", "Deployment main as it was"}, []string{"patch of Deployment main"}, repaired},
		{"without an answer", []string{"file", "main"}, false, starting, []string{"ConfigMap file as it was", "Deployment main failed"}, []string{"patch of Deployment main"}, before},
		{"refused", []string{"file", "main"}, false, denied, []string{"ConfigMap file as it was", "Deployment main refused"}, []string{"patch of Deployment main"}, before},
		{"with its file missing", []string{"main"}, false, nil, []string{"ConfigMap file ", "Deployment main as it was"}, nil, before},
		{"with another owner's", []string{"file", "main"}, true, nil, []string{"ConfigMap file kept by ControlPlane other", "Deployment main left out"}, nil, before},
		{"missing itself", []string{"file"}, false, nil, []string{"ConfigMap file as it was", "Deployment main "}, nil, ""},
	} {
		t.Run(row.name, func(t *testing.T) {
			cp, c := controlPlane(t), started()
			owner := cp
			if row.theirs {
				owner = another(cp.Namespace)
			}
			for _, obj := range []client.Object{file(owner, "file", "a"), deployment(cp, "main", "file")} {
				if slices.Contains(row.stands, obj.GetName()) {
					create(t, obj)
					c.sees(t, obj, obj.GetResourceVersion())
				}
			}
			c.on["patch of Deployment main"] = func() error { return row.on }
			ctx, pass := c.pass(t, cp, false)
			results := pass.Repair(ctx, objectwrite.Object{Render: file(cp, "file", "b"), Always: true}, objectwrite.Object{Render: nextImage(deployment(cp, "main", "file")), Repair: restart("now")})
			expect(t, "the pass left", outcomes(results), row.left)
			expect(t, "the pass sent", c.sent, row.sent)
			if got := running(t, cp); got != row.running {
				t.Errorf("the Deployment runs %q, want %q", got, row.running)
			}
		})
	}
}

func TestADeploymentThatWasLeftOutAndRepairedIsAppliedWholeOnceItsFileIs(t *testing.T) {
	cp := controlPlane(t)
	c := started()
	c.apply(t, cp, file(cp, "file", "a"), deployment(cp, "main", "file"))
	objects := []objectwrite.Object{
		{Render: file(cp, "file", "b")},
		{Render: nextImage(deployment(cp, "main", "file")), Repair: restart("now")},
	}
	c.on["ConfigMap file"] = func() error { return denied }
	ctx, pass := c.pass(t, cp, false)
	pass.Apply(ctx, objects...)
	expect(t, "while the file is refused the pass sent", c.sent, []string{"ConfigMap file", "patch of Deployment main"})
	clear(c.on)
	ctx, pass = c.pass(t, cp, false)
	expect(t, "once it is not the pass left", outcomes(pass.Apply(ctx, objects...)), []string{"ConfigMap file applied", "Deployment main applied"})
	expect(t, "once it is not the pass sent", c.sent, []string{"ConfigMap file", "Deployment main"})
	expect(t, "the ConfigMap holds", texts(t, cp, "file"), []string{"file b"})
	if got, want := running(t, cp), "example.com/main:v2 restarted now"; got != want {
		t.Errorf("the Deployment runs %q, want %q", got, want)
	}
}

func TestADeploymentWhoseOwnApplyIsRefusedIsRepaired(t *testing.T) {
	const before, repaired = "example.com/main:v1 restarted ", "example.com/main:v1 restarted now"
	for _, row := range []struct {
		name       string
		missing    bool
		mounted    []string
		repair     string
		on         map[string]error
		left, sent []string
		running    string
	}{
		{
			name: "refused", repair: "now", on: map[string]error{"Deployment main": denied},
			left: []string{"Deployment main refused"}, sent: []string{"Deployment main", "patch of Deployment main"}, running: repaired,
		},
		{
			name: "without an answer", repair: "now", on: map[string]error{"Deployment main": starting},
			left: []string{"Deployment main failed"}, sent: []string{"Deployment main"}, running: before,
		},
		{
			name: "with a repair that is refused, too", repair: "now", on: map[string]error{"Deployment main": denied, "patch of Deployment main": denied},
			left: []string{"Deployment main refused"}, sent: []string{"Deployment main", "patch of Deployment main"}, running: before,
		},
		{
			name: "with a repair that gets no answer", repair: "now", on: map[string]error{"Deployment main": denied, "patch of Deployment main": starting},
			left: []string{"Deployment main refused"}, sent: []string{"Deployment main", "patch of Deployment main"}, running: before,
		},
		{
			name: "without a repair that is due", on: map[string]error{"Deployment main": denied},
			left: []string{"Deployment main refused"}, sent: []string{"Deployment main"}, running: before,
		},
		{
			name: "a stored one that mounts a missing file", mounted: []string{"file"}, repair: "now", on: map[string]error{"ConfigMap file": denied, "Deployment main": denied},
			left: []string{"ConfigMap file refused", "Deployment main refused"}, sent: []string{"ConfigMap file", "Deployment main"}, running: before,
		},
		{
			name: "one that is missing", missing: true, repair: "now", on: map[string]error{"Deployment main": denied},
			left: []string{"Deployment main refused"}, sent: []string{"Deployment main"},
		},
	} {
		t.Run(row.name, func(t *testing.T) {
			cp := controlPlane(t)
			c := started()
			if !row.missing {
				stands := create(t, deployment(cp, "main", row.mounted...))
				c.sees(t, stands, stands.GetResourceVersion())
			}
			for what, answer := range row.on {
				c.on[what] = func() error { return answer }
			}
			var objects []objectwrite.Object
			for _, n := range row.mounted {
				objects = append(objects, objectwrite.Object{Render: file(cp, n, "a")})
			}
			objects = append(objects, objectwrite.Object{Render: nextImage(deployment(cp, "main")), Repair: restart(row.repair), Condition: lodiav1alpha1.ConditionAPIServerReady})
			ctx, pass := c.pass(t, cp, false)
			results := pass.Apply(ctx, objects...)
			expect(t, "the pass left", outcomes(results), row.left)
			expect(t, "the pass sent", c.sent, row.sent)
			if errors.Is(row.on["Deployment main"], denied) {
				expect(t, "the pass says", standing(pass, lodiav1alpha1.ConditionAPIServerReady)[1:], []string{"Refused: the API server refuses Deployment main: forbidden: denied by a policy"})
			}
			result := results[len(results)-1]
			if result.Applied {
				t.Error("the Deployment is said to be stored as it was rendered")
			}
			answered := result.Err()
			for what, answer := range row.on {
				if strings.HasSuffix(what, "Deployment main") && !errors.Is(answered, answer) {
					t.Errorf("the pass left %v, which lacks the answer to %s, %v", answered, what, answer)
				}
			}
			if got := running(t, cp); got != row.running {
				t.Errorf("the Deployment runs %q, want %q", got, row.running)
			}
			if row.missing {
				return
			}
			if got := runs(result.Stored.(*appsv1.Deployment)); got != row.running {
				t.Errorf("the pass left the stored Deployment as %q, want %q", got, row.running)
			}
		})
	}
}

func TestARepairThatIsThereIsNotSentAgainWhileTheRefusalStands(t *testing.T) {
	cp := controlPlane(t)
	c := started()
	c.apply(t, cp, deployment(cp, "main"))
	o := objectwrite.Object{Render: nextImage(deployment(cp, "main")), Repair: restart("now")}
	c.on["Deployment main"] = func() error { return denied }
	for _, sent := range [][]string{{"Deployment main", "patch of Deployment main"}, {"Deployment main"}, {"Deployment main"}} {
		ctx, pass := c.pass(t, cp, false)
		expect(t, "while its apply is refused the pass left", outcomes(pass.Apply(ctx, o)), []string{"Deployment main refused"})
		expect(t, "while its apply is refused the pass sent", c.sent, sent)
	}
	clear(c.on)
	ctx, pass := c.pass(t, cp, false)
	expect(t, "once it is not the pass left", outcomes(pass.Apply(ctx, o)), []string{"Deployment main applied"})
	expect(t, "once it is not the pass sent", c.sent, []string{"Deployment main"})
	if got, want := running(t, cp), "example.com/main:v2 restarted now"; got != want {
		t.Errorf("the Deployment runs %q, want %q", got, want)
	}
}

func TestAnObjectThatStandsAsAnApplyLeftItIsNotSent(t *testing.T) {
	cp := controlPlane(t)
	objects := []client.Object{file(cp, "file", "a"), deployment(cp, "main", "file"), service(cp, "main")}
	all, applied := []string{"ConfigMap file", "Deployment main", "Service main"}, []string{"ConfigMap file applied", "Deployment main applied", "Service main applied"}
	c := started()
	passes := func(what string) {
		t.Helper()
		for _, want := range [][]string{all, nil} {
			expect(t, what+" the pass left", c.apply(t, cp, objects...), applied)
			expect(t, what+" the pass sent", c.sent, want)
			expect(t, what+" the pass read live", c.live.gets, nil)
		}
	}
	stand := func(what string, want bool) {
		t.Helper()
		for _, obj := range objects {
			if got := c.unchanged(t, cp, obj); got != want {
				t.Errorf("%s %s is said to stand as the last apply left it: %t, want %t", what, name(obj), got, want)
			}
		}
	}
	stand("before the first pass", false)
	passes("at first")
	stand("after two passes", true)

	d := &appsv1.Deployment{}
	if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(objects[1]), d); err != nil {
		t.Fatal(err)
	}
	d.Status = appsv1.DeploymentStatus{ObservedGeneration: d.Generation, Replicas: 1}
	if err := k8s.Status().Update(t.Context(), d); err != nil {
		t.Fatal(err)
	}
	c.sees(t, d, d.ResourceVersion)
	objects[1].SetResourceVersion(d.ResourceVersion)
	objects[1].SetUID(d.UID)
	expect(t, "after a write of the Deployment's status the pass left", c.apply(t, cp, objects...), applied)
	expect(t, "after a write of the Deployment's status the pass sent", c.sent, nil)
	stand("after a write of the Deployment's status", true)

	c = started()
	stand("after a start", false)
	passes("after a start")
	c.memory.Forget(client.ObjectKeyFromObject(cp))
	passes("once the tenant is forgotten")
}

func TestAnObjectThatSomebodyChangedIsSentOnce(t *testing.T) {
	configMap := func(cp *lodiav1alpha1.ControlPlane) client.Object { return file(cp, "main", "a") }
	noted := func(cp *lodiav1alpha1.ControlPlane) client.Object {
		d := deployment(cp, "main")
		d.Annotations = map[string]string{"example.com/note": "a"}
		return d
	}
	byHand := func(patch string) func(*testing.T, *controller, *lodiav1alpha1.ControlPlane, client.Object) error {
		return func(t *testing.T, _ *controller, _ *lodiav1alpha1.ControlPlane, obj client.Object) error {
			return k8s.Patch(t.Context(), obj, client.RawPatch(types.MergePatchType, []byte(patch)), client.FieldOwner("kubectl-edit"))
		}
	}
	otherLeader := func(t *testing.T, obj client.Object) error {
		_, err := objectwrite.Writer{Client: k8s, Manager: manager}.Send(t.Context(), obj)
		return err
	}
	for _, row := range []struct {
		name   string
		render func(*lodiav1alpha1.ControlPlane) client.Object
		change func(*testing.T, *controller, *lodiav1alpha1.ControlPlane, client.Object) error
	}{
		{"a field of Lodia's", noted, byHand(`{"spec":{"template":{"spec":{"containers":[{"name":"main","image":"example.com/main:v2"}]}}}}`)},
		{"a field that nobody had set", noted, byHand(`{"spec":{"minReadySeconds":5}}`)},
		{"a ConfigMap's text", configMap, byHand(`{"data":{"text":"b"}}`)},
		{"a Service's port", func(cp *lodiav1alpha1.ControlPlane) client.Object { return service(cp, "main") }, byHand(`{"spec":{"ports":[{"port":80,"targetPort":9090}]}}`)},
		{"an annotation, by a held pass's merge patch", noted, func(t *testing.T, c *controller, cp *lodiav1alpha1.ControlPlane, obj client.Object) error {
			ctx, pass := c.pass(t, cp, true)
			return pass.Apply(ctx, objectwrite.Object{Render: obj, Repair: func(client.Object) ([]byte, error) {
				return []byte(`{"metadata":{"annotations":{"example.com/note":"b"}}}`), nil
			}})[0].Err()
		}},
		{"deleted and made again under its name", configMap, func(t *testing.T, _ *controller, _ *lodiav1alpha1.ControlPlane, obj client.Object) error {
			return errors.Join(k8s.Delete(t.Context(), metadata(t, obj)), otherLeader(t, obj))
		}},
		{"other values of another leader, with a generation", noted, func(t *testing.T, _ *controller, cp *lodiav1alpha1.ControlPlane, _ client.Object) error {
			d := noted(cp).(*appsv1.Deployment)
			d.Spec.Template.Spec.Containers[0].Image = "example.com/main:v2"
			return otherLeader(t, d)
		}},
		{"other values of another leader, without a generation", configMap, func(t *testing.T, _ *controller, cp *lodiav1alpha1.ControlPlane, _ client.Object) error {
			time.Sleep(1100 * time.Millisecond)
			return otherLeader(t, file(cp, "main", "b"))
		}},
	} {
		t.Run(row.name, func(t *testing.T) {
			cp := controlPlane(t)
			c := started()
			c.apply(t, cp, row.render(cp))
			if err := row.change(t, c, cp, row.render(cp)); err != nil {
				t.Fatal(err)
			}
			changed := row.render(cp)
			c.sees(t, changed, stored(t, changed).ResourceVersion)
			if c.unchanged(t, cp, changed) {
				t.Error("the change is not told")
			}
			for _, want := range [][]string{{name(changed)}, nil} {
				expect(t, "the pass left", c.apply(t, cp, row.render(cp)), []string{name(changed) + " applied"})
				expect(t, "the pass sent", c.sent, want)
			}
			if !c.unchanged(t, cp, changed) {
				t.Error("a change is told of what the pass has applied")
			}
		})
	}
}

func TestAContentThatStoodBeforeIsSentAgain(t *testing.T) {
	cp := controlPlane(t)
	c := started()
	for _, text := range []string{"x", "y", "x"} {
		c.apply(t, cp, file(cp, "file", text))
		expect(t, "the pass with "+text+" sent", c.sent, []string{"ConfigMap file"})
		expect(t, "after the pass with "+text+" the ConfigMap holds", texts(t, cp, "file"), []string{"file " + text})
	}
}

func TestAWriteWithoutAnAnswerIsForgotten(t *testing.T) {
	cp := controlPlane(t)
	c := started()
	c.apply(t, cp, file(cp, "file", "x"))
	c.on["ConfigMap file"] = func() error {
		_, err := objectwrite.Writer{Client: k8s, Manager: manager}.Send(t.Context(), file(cp, "file", "y"))
		return errors.Join(err, starting)
	}
	expect(t, "the pass whose write got no answer left", c.apply(t, cp, file(cp, "file", "y")), []string{"ConfigMap file failed"})
	clear(c.on)
	if c.unchanged(t, cp, file(cp, "file", "")) {
		t.Error("the ConfigMap is said to stand as the last apply left it, which got no answer")
	}
	c.apply(t, cp, file(cp, "file", "x"))
	expect(t, "the pass after it sent", c.sent, []string{"ConfigMap file"})
	expect(t, "the ConfigMap holds", texts(t, cp, "file"), []string{"file x"})
}

func TestAnApplyThatNamesAnObjectWhichAnotherHasReplacedFailsAndIsNotRefused(t *testing.T) {
	cp := controlPlane(t)
	c := started()
	c.apply(t, cp, file(cp, "file", "a"))
	render := file(cp, "file", "b")
	render.UID = stored(t, render).UID
	c.on["ConfigMap file"] = func() error {
		return errors.Join(k8s.Delete(t.Context(), file(cp, "file", "")), k8s.Create(t.Context(), file(cp, "file", "c")))
	}
	ctx, pass := c.pass(t, cp, false)
	if result := pass.Apply(ctx, rendered(render)...)[0]; !apierrors.IsInvalid(result.Failed) || result.Refused != nil {
		t.Errorf("the apply over a ConfigMap that another has replaced failed with %v and was refused with %v, want the API server's Invalid as a failure", result.Failed, result.Refused)
	}
}

func TestEveryCopyOfAnObjectHasTheDigestOfItsAnswer(t *testing.T) {
	cp := controlPlane(t)
	c := started()
	d := deployment(cp, "main")
	d.Spec.Template.Spec.Containers[0].Ports = []corev1.ContainerPort{{ContainerPort: 80}, {ContainerPort: 443}}
	ctx, pass := c.pass(t, cp, false)
	result := pass.Apply(ctx, rendered(d)...)[0]
	if result.Err() != nil {
		t.Fatal(result.Err())
	}
	answered := result.Stored
	c.sees(t, d, answered.GetResourceVersion())
	objectwrite.KeepDigests(answered)
	want := answered.GetManagedFields()
	if len(want) != 1 || len(want[0].FieldsV1.GetRawBytes()) != len(`""`)+64 {
		t.Fatalf("the answer keeps %+v, want one digest", want)
	}
	untyped := &unstructured.Unstructured{}
	untyped.SetGroupVersionKind(d.GroupVersionKind())
	live := &appsv1.Deployment{}
	if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(d), live); err != nil {
		t.Fatal(err)
	}
	objectwrite.KeepDigests(live)
	typed := &appsv1.Deployment{}
	for what, copied := range map[string]client.Object{"a typed": typed, "an unstructured": untyped, "a metadata": metadata(t, d)} {
		if _, err := cached.GetInformer(t.Context(), copied); err != nil {
			t.Fatal(err)
		}
		testenv.Eventually(t, func() error { return cached.Get(t.Context(), client.ObjectKeyFromObject(d), copied) })
		if got := copied.GetManagedFields(); len(got) != 1 || !bytes.Equal(got[0].FieldsV1.GetRawBytes(), want[0].FieldsV1.GetRawBytes()) || !got[0].Time.Equal(want[0].Time) {
			t.Errorf("%s informer keeps %+v, want %+v", what, got, want)
		}
	}
	if got := live.ManagedFields; len(got) != 1 || !bytes.Equal(got[0].FieldsV1.GetRawBytes(), want[0].FieldsV1.GetRawBytes()) {
		t.Errorf("a typed answer keeps %+v, want %+v", got, want)
	}

	changed := typed.DeepCopy()
	changed.Spec.Replicas = new(int32(2))
	patch, err := client.MergeFrom(typed).Data(changed)
	if err != nil || string(patch) != `{"spec":{"replicas":2}}` {
		t.Errorf("a merge patch over the cached object is %s, %v", patch, err)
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

func TestAnObjectIsSentAgainAfterItsDeletionWhileTheCacheStillShowsIt(t *testing.T) {
	cp := controlPlane(t)
	c := started()
	for _, answer := range []error{apierrors.NewNotFound(schema.GroupResource{}, "file"), starting} {
		c.apply(t, cp, file(cp, "file", "a"))
		c.on["deletion of ConfigMap file"] = func() error { return answer }
		ctx, pass := c.pass(t, cp, false)
		if err := pass.Delete(ctx, file(cp, "file", "")); err != nil && !errors.Is(err, starting) {
			t.Fatal(err)
		}
		expect(t, "after a deletion answered with "+answer.Error()+" the pass left", c.apply(t, cp, file(cp, "file", "a")), []string{"ConfigMap file applied"})
		expect(t, "after a deletion answered with "+answer.Error()+" the pass sent", c.sent, []string{"ConfigMap file"})
	}
}

func (c *controller) try(t *testing.T, cp *lodiav1alpha1.ControlPlane, objects ...objectwrite.Object) error {
	t.Helper()
	ctx, pass := c.pass(t, cp, true)
	pass.Apply(ctx, objects...)
	return pass.Try(ctx, objects...)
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
	if err := c.try(t, cp, objects...); !errors.Is(err, denied) {
		t.Errorf("a trial with a refusal returned %v, want it", err)
	}
	expect(t, "the held pass sent", c.sent, []string{
		"ConfigMap refused", "ConfigMap made", "ConfigMap made-otherwise",
		"dry run of ConfigMap made-otherwise", "dry run of ConfigMap stored", "dry run of ConfigMap tried", "dry run of Deployment mounts-stored",
	})
	if err := c.try(t, cp, objects...); !errors.Is(err, denied) {
		t.Errorf("the next trial with a refusal returned %v, want it", err)
	}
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
	granted, edited := file(cp, "edited", "a"), file(cp, "edited", "by hand")
	granted.ResourceVersion = stored(t, granted).ResourceVersion
	if err := k8s.Update(t.Context(), edited, client.FieldOwner("kubectl-edit")); err != nil {
		t.Fatal(err)
	}
	c.sees(t, edited, edited.ResourceVersion)
	if err := c.try(t, cp, rendered(granted)...); err != nil {
		t.Errorf("the trial of a write that takes a field back, locked on the version before the edit, returned %v", err)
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

func TestOnlyTheConflictOfAnApplyUnderAVersionIsLeftToTheNextPass(t *testing.T) {
	cp := named("team-a", "dev")
	conflict := apierrors.NewConflict(schema.GroupResource{Resource: "configmaps"}, "a", errors.New("the object has been modified"))
	w := objectwrite.Writer{Client: answers{to: map[string]error{"ConfigMap a": conflict}}, Manager: manager}
	for version, want := range map[string]error{"5": nil, "": conflict} {
		sent := file(cp, "a", "")
		sent.ResourceVersion = version
		_, err := w.Send(t.Context(), sent)
		if consistency.ComeBack(&ctrl.Result{}, &err); !errors.Is(err, want) {
			t.Errorf("an apply at version %q that conflicts leaves its pass the error %v, want %v", version, err, want)
		}
	}
}

func TestATrialLeavesOneRefusalForEachReason(t *testing.T) {
	const condition = lodiav1alpha1.ConditionAPIServerReady
	const refused = "Refused: a dry run shows that the API server would refuse the next write of ConfigMap a, Deployment b: forbidden: denied by a policy"
	const other = "; a dry run shows that the API server would refuse the next write of the render of c: forbidden: denied by another"
	const untried = "RefusedBeforeHold: the next write of ConfigMap d, ConfigMap e, ConfigMap f cannot be tried: admission webhook \"probe.lodia.io\" does not support dry run, admission webhook \"other.lodia.io\" does not support dry run"
	unsupported := func(webhook string) error {
		return apierrors.NewBadRequest("admission webhook \"" + webhook + "\" does not support dry run")
	}
	cp := named("team-a", "dev")
	refusing := map[string]error{"ConfigMap a": denied, "Deployment b": denied}
	untrying := map[string]error{"ConfigMap d": unsupported("probe.lodia.io"), "ConfigMap e": unsupported("other.lodia.io"), "ConfigMap f": unsupported("probe.lodia.io")}
	all := map[string]error{"ConfigMap c": barred}
	maps.Copy(all, refusing)
	maps.Copy(all, untrying)
	for _, row := range []struct {
		name  string
		to    map[string]error
		found []string
	}{
		{"nothing", nil, nil},
		{"refused", refusing, []string{refused}},
		{"untried", untrying, []string{untried}},
		{"both", all, []string{refused + other, untried}},
	} {
		t.Run(row.name, func(t *testing.T) {
			objects := judged(condition, file(cp, "a", ""), deployment(cp, "b"), file(cp, "c", ""), file(cp, "d", ""), file(cp, "e", ""), file(cp, "f", ""))
			objects[2].Named = "the render of c"
			pass := objectwrite.Writer{Client: answers{to: row.to}, Manager: manager, Memory: &objectwrite.Memory{}}.Pass(cp, true)
			if err := pass.Try(t.Context(), objects...); errors.Is(err, denied) != (row.to["ConfigMap a"] != nil) {
				t.Errorf("the trial returned %v", err)
			}
			expect(t, "the trial leaves", standing(pass, condition), append([]string{"complete: false"}, row.found...))
		})
	}
}

func TestADryRunWithoutAnAnswerKeepsNoOtherFromItsOwn(t *testing.T) {
	const condition = lodiav1alpha1.ConditionAPIServerReady
	cp := named("team-a", "dev")
	pass := objectwrite.Writer{Client: answers{to: map[string]error{"ConfigMap a": starting, "ConfigMap b": denied}}, Manager: manager, Memory: &objectwrite.Memory{}}.Pass(cp, true)
	if err := pass.Try(t.Context(), judged(condition, file(cp, "a", ""), file(cp, "b", ""))...); !errors.Is(err, starting) || !errors.Is(err, denied) {
		t.Errorf("a dry run without an answer and a refused one returned %v, want both", err)
	}
	expect(t, "the trial leaves", standing(pass, condition), []string{
		"complete: false", "Refused: a dry run shows that the API server would refuse the next write of ConfigMap b: forbidden: denied by a policy",
	})
}

func TestARefusedWriteIsNamedByItsObject(t *testing.T) {
	const condition = lodiav1alpha1.ConditionAPIServerReady
	cp := controlPlane(t)
	c := started()
	c.on["ConfigMap a"], c.on["ConfigMap b"] = func() error { return barred }, func() error { return denied }
	ctx, pass := c.pass(t, cp, false)
	objects := judged(condition, file(cp, "a", "1"), file(cp, "b", "1"))
	objects[0].Named = "the render of a"
	pass.Apply(ctx, objects...)
	pass.Whole(condition)
	expect(t, "the writes leave", standing(pass, condition), []string{
		"complete: true", "Refused: the API server refuses ConfigMap b: forbidden: denied by a policy; the API server refuses the render of a: forbidden: denied by another",
	})
}

func TestAHeldPasssOwnWriteLeavesTheVerdictOnTheGrants(t *testing.T) {
	const condition = lodiav1alpha1.ConditionAPIServerReady
	const wouldBe = "Refused: a dry run shows that the API server would refuse the next write of ConfigMap a: forbidden: denied by a policy"
	cp := controlPlane(t)
	c := started()
	c.apply(t, cp, file(cp, "a", "1"))
	held := objectwrite.Object{Render: file(cp, "a", "1"), Always: true, Grant: file(cp, "a", "2"), Condition: condition}
	for _, answer := range []error{denied, starting} {
		c.on["dry run of ConfigMap a"] = func() error { return answer }
		ctx, pass := c.pass(t, cp, true)
		pass.Apply(ctx, held)
		pass.Whole(condition)
		if err := pass.Try(ctx, held); !errors.Is(err, answer) {
			t.Fatalf("a dry run answered with %v returned %v", answer, err)
		}
		expect(t, "after a dry run answered with "+answer.Error()+" there is", standing(pass, condition), []string{"complete: true", wouldBe})
		if !pass.Refused() {
			t.Error("a pass over a tenant with a refusal says that none stands")
		}
	}
	ctx, pass := c.pass(t, cp, false)
	pass.Apply(ctx, judged(condition, file(cp, "a", "2"))...)
	pass.Whole(condition)
	expect(t, "once the grant's write is accepted there is", standing(pass, condition), []string{"complete: true"})
	if pass.Refused() {
		t.Error("a pass over a tenant without a refusal says that one stands")
	}
}

func TestAHeldPasssOwnWriteIsNoVerdictOnTheGrants(t *testing.T) {
	const condition = lodiav1alpha1.ConditionAPIServerReady
	cp := controlPlane(t)
	c := started()
	for _, row := range []struct {
		name, text string
		on         map[string]error
		wants      []string
	}{
		{"a dry run without an answer", "1", map[string]error{"dry run of ConfigMap a": starting}, []string{"complete: false"}},
		{"an accepted dry run", "1", nil, []string{"complete: true"}},
		{"a refusal of its own write", "2", map[string]error{"ConfigMap a": denied}, []string{"complete: true", "Refused: the API server refuses ConfigMap a: forbidden: denied by a policy"}},
		{"its own write accepted and a dry run without an answer", "2", map[string]error{"dry run of ConfigMap a": starting}, []string{"complete: false"}},
	} {
		clear(c.on)
		for what, answer := range row.on {
			c.on[what] = func() error { return answer }
		}
		held := objectwrite.Object{Render: file(cp, "a", row.text), Always: true, Grant: file(cp, "a", "the grant's"), Condition: condition}
		ctx, pass := c.pass(t, cp, true)
		pass.Apply(ctx, held)
		pass.Whole(condition)
		if err := pass.Try(ctx, held); err != nil && !errors.Is(err, starting) {
			t.Fatal(err)
		}
		expect(t, "after "+row.name+" there is", standing(pass, condition), row.wants)
	}
	_, pass := started().pass(t, cp, true)
	_, untold := pass.Refusals(condition)
	expect(t, "a process without a verdict has not learnt of", untold, []string{lodiav1alpha1.ReasonRefused, lodiav1alpha1.ReasonObjectsControlledElsewhere, lodiav1alpha1.ReasonRefusedBeforeHold})
}

func TestAnotherWriteOfAnObjectHasAVerdictOfItsOwn(t *testing.T) {
	const (
		condition = lodiav1alpha1.ConditionDatastoreReady
		asked     = "the API server refuses the request on a: forbidden: denied by a policy"
		wouldBe   = "a dry run shows that the API server would refuse the next write of ConfigMap a: forbidden: denied by a policy"
	)
	cp := controlPlane(t)
	c := started()
	own := objectwrite.Object{Render: file(cp, "a", "1"), Condition: condition}
	request := own
	request.Named, request.Apart = "the request on a", true

	ctx, pass := c.pass(t, cp, false)
	pass.Apply(ctx, own)
	pass.Judge(request, objectwrite.Result{Refused: denied})
	pass.Whole(condition)
	expect(t, "after a refused request there is", standing(pass, condition), []string{"complete: true", "Refused: " + asked})

	ctx, pass = c.pass(t, cp, false)
	pass.Apply(ctx, own)
	expect(t, "after a pass whose request got no answer there is", standing(pass, condition), []string{"complete: true", "Refused: " + asked})

	own.Always, own.Grant = true, file(cp, "a", "2")
	c.on["dry run of ConfigMap a"] = func() error { return denied }
	ctx, pass = c.pass(t, cp, true)
	pass.Apply(ctx, own)
	pass.Judge(request, objectwrite.Result{Refused: denied})
	pass.Whole(condition)
	if err := pass.Try(ctx, own); !errors.Is(err, denied) {
		t.Fatalf("a refused dry run beside a refused request returned %v", err)
	}
	expect(t, "after a held pass whose request and dry run are refused there is", standing(pass, condition), []string{"complete: true", "Refused: " + asked + "; " + wouldBe})

	ctx, pass = c.pass(t, cp, true)
	pass.Apply(ctx, own)
	pass.Whole(condition)
	expect(t, "after a pass that has nothing to request there is", standing(pass, condition), []string{"complete: true", "Refused: " + wouldBe})
}

func TestTheRefusalOfARepairStandsBesideThatOfTheApplyUntilNoneIsOwed(t *testing.T) {
	const (
		condition = lodiav1alpha1.ConditionAPIServerReady
		unapplied = "Refused: the API server refuses Deployment main: forbidden: denied by a policy"
		both      = "Refused: the API server refuses Deployment main, the restart of Deployment main: forbidden: denied by a policy"
	)
	cp := controlPlane(t)
	c := started()
	c.apply(t, cp, deployment(cp, "main"))
	o := objectwrite.Object{Render: nextImage(deployment(cp, "main")), Condition: condition}
	c.on["Deployment main"] = func() error { return denied }
	ctx, pass := c.pass(t, cp, false)
	pass.Apply(ctx, o)
	pass.Whole(condition)
	expect(t, "after a refused apply there is", standing(pass, condition), []string{"complete: true", unapplied})

	o.Repair = restart("now")
	for _, step := range []struct {
		name   string
		answer error
		says   string
	}{
		{"is refused", denied, both},
		{"gets no answer", starting, both},
		{"goes through", nil, unapplied},
		{"has nothing to send", denied, unapplied},
	} {
		c.on["patch of Deployment main"] = func() error { return step.answer }
		ctx, pass = c.pass(t, cp, false)
		pass.Repair(ctx, o)
		pass.Whole(condition)
		expect(t, "after a repair that "+step.name+" there is", standing(pass, condition), []string{"complete: true", step.says})
	}
}

func judged(condition string, renders ...client.Object) []objectwrite.Object {
	objects := rendered(renders...)
	for i := range objects {
		objects[i].Condition = condition
	}
	return objects
}

func standing(p *objectwrite.Pass, condition string) []string {
	refusals, untold := p.Refusals(condition)
	out := []string{fmt.Sprintf("complete: %t", len(untold) == 0)}
	for _, r := range refusals {
		out = append(out, r.Reason+": "+r.Message)
	}
	return out
}

func TestARefusalStandsUntilItsObjectIsAnsweredOtherwiseOrRenderedNoMore(t *testing.T) {
	const (
		condition = lodiav1alpha1.ConditionAPIServerReady
		refused   = "Refused: the API server refuses ConfigMap a: forbidden: denied by a policy"
	)
	cp := controlPlane(t)
	c := started()
	a, b := file(cp, "a", "1"), file(cp, "b", "1")
	c.on["ConfigMap a"] = func() error { return denied }

	ctx, pass := c.pass(t, cp, false)
	expect(t, "before anything is written there is", standing(pass, condition), []string{"complete: false"})
	pass.Apply(ctx, judged(condition, a)...)
	expect(t, "before the whole render was handed over there is", standing(pass, condition), []string{"complete: false", refused})
	pass.Apply(ctx, judged(condition, b)...)
	pass.Apply(ctx, judged(lodiav1alpha1.ConditionRoutesReady, file(cp, "route", "1"))...)
	pass.Whole(condition)
	expect(t, "after the render there is", standing(pass, condition), []string{"complete: true", refused})
	expect(t, "another condition has", standing(pass, lodiav1alpha1.ConditionRoutesReady), []string{"complete: false"})

	c.on["ConfigMap a"] = func() error { return starting }
	ctx, pass = c.pass(t, cp, false)
	pass.Apply(ctx, judged(condition, a, b)...)
	pass.Whole(condition)
	expect(t, "after a write without an answer there is", standing(pass, condition), []string{"complete: true", refused})

	_, pass = c.pass(t, cp, false)
	expect(t, "a pass that comes to no write has", standing(pass, condition), []string{"complete: true", refused})

	ctx, pass = c.pass(t, cp, false)
	pass.Apply(ctx, judged(condition, b)...)
	pass.Whole(condition)
	expect(t, "once the object is rendered no more there is", standing(pass, condition), []string{"complete: true"})

	c.on["ConfigMap a"] = func() error { return denied }
	ctx, pass = c.pass(t, cp, false)
	pass.Apply(ctx, judged(condition, a, b)...)
	pass.Whole(condition)
	delete(c.on, "ConfigMap a")
	ctx, pass = c.pass(t, cp, false)
	pass.Apply(ctx, judged(condition, a, b)...)
	pass.Whole(condition)
	expect(t, "once the write is accepted there is", standing(pass, condition), []string{"complete: true"})

	c.memory.Forget(client.ObjectKeyFromObject(cp))
	_, pass = c.pass(t, cp, false)
	expect(t, "once the tenant is forgotten there is", standing(pass, condition), []string{"complete: false"})
}

func TestAPassThatOnlyLooksEndsARefusalOnceTheOtherOwnerHasLetGo(t *testing.T) {
	const condition = lodiav1alpha1.ConditionAPIServerReady
	cp := controlPlane(t)
	c := started()
	kept := create(t, file(another(cp.Namespace), "file", "theirs"))
	reasons := func() []string {
		t.Helper()
		c.sees(t, kept, kept.ResourceVersion)
		ctx, pass := c.pass(t, cp, true)
		pass.Look(ctx, judged(condition, file(cp, "file", "ours"))...)
		refusals, _ := pass.Refusals(condition)
		var out []string
		for _, r := range refusals {
			out = append(out, r.Reason)
		}
		return out
	}
	expect(t, "while another owner keeps the object there is", reasons(), []string{lodiav1alpha1.ReasonObjectsControlledElsewhere})
	kept.OwnerReferences = nil
	if err := k8s.Update(t.Context(), kept); err != nil {
		t.Fatal(err)
	}
	expect(t, "once it has let go there is", reasons(), nil)
}

func TestADeploymentThatIsLeftOutWaitsForNoVerdictOfItsOwnAndLosesNone(t *testing.T) {
	const (
		condition = lodiav1alpha1.ConditionAPIServerReady
		theirs    = "Refused: the API server refuses ConfigMap file: forbidden: denied by a policy"
		its       = "Refused: the API server refuses Deployment main: forbidden: denied by a policy"
		both      = "Refused: the API server refuses ConfigMap file, Deployment main: forbidden: denied by a policy"
	)
	cp := controlPlane(t)
	c := started()
	for _, row := range []struct {
		name  string
		text  string
		on    map[string]error
		wants []string
	}{
		{"a ConfigMap whose write got no answer", "a", map[string]error{"ConfigMap file": starting}, []string{"complete: false"}},
		{"a refused ConfigMap", "a", map[string]error{"ConfigMap file": denied}, []string{"complete: true", theirs}},
		{"a Deployment that is refused itself", "a", map[string]error{"Deployment main": denied}, []string{"complete: true", its}},
		{"a ConfigMap that is refused after it", "b", map[string]error{"ConfigMap file": denied}, []string{"complete: true", both}},
	} {
		clear(c.on)
		for what, answer := range row.on {
			c.on[what] = func() error { return answer }
		}
		ctx, pass := c.pass(t, cp, false)
		pass.Apply(ctx, judged(condition, file(cp, "file", row.text), deployment(cp, "main", "file"))...)
		pass.Whole(condition)
		expect(t, "over "+row.name+" there is", standing(pass, condition), row.wants)
	}
}

func TestAPassTriesWhatItOnlyLookedAtWhileARefusalIsOnRecord(t *testing.T) {
	const (
		condition = lodiav1alpha1.ConditionAPIServerReady
		wouldBe   = "Refused: a dry run shows that the API server would refuse the next write of ConfigMap looked: forbidden: denied by a policy"
	)
	cp := controlPlane(t)
	for _, row := range []struct {
		name         string
		on           metav1.ConditionStatus
		reason       string
		answer       error
		sends, leads []string
	}{
		{"a condition that waits", metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates, denied, []string{"ConfigMap written"}, []string{"complete: false"}},
		{"a condition that is True", metav1.ConditionTrue, lodiav1alpha1.ReasonReady, denied, []string{"ConfigMap written"}, []string{"complete: false"}},
		{"a refusal that stands", metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, denied, []string{"ConfigMap written", "dry run of ConfigMap looked"}, []string{"complete: true", wouldBe}},
		{"a refusal without an answer", metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, starting, []string{"ConfigMap written", "dry run of ConfigMap looked"}, []string{"complete: false"}},
		{"a refusal that is over", metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, nil, []string{"ConfigMap written", "dry run of ConfigMap looked"}, []string{"complete: true"}},
	} {
		c := started()
		c.on["dry run of ConfigMap looked"] = func() error { return row.answer }
		cp.Status.Conditions = []metav1.Condition{{Type: condition, Status: row.on, Reason: row.reason}}
		ctx, pass := c.pass(t, cp, false)
		written, looked := judged(condition, file(cp, "written", "1")), judged(condition, file(cp, "looked", "1"))
		pass.Apply(ctx, written...)
		pass.Look(ctx, looked...)
		pass.Whole(condition)
		if err := pass.Try(ctx, append(written, looked...)...); len(row.sends) > 1 && !errors.Is(err, row.answer) {
			t.Errorf("over %s the trial returned %v, want %v", row.name, err, row.answer)
		}
		expect(t, "over "+row.name+" the pass sends", c.sent, row.sends)
		expect(t, "over "+row.name+" there is", standing(pass, condition), row.leads)
	}
}

func TestAPassTriesWhatARefusalStandsAgainstUnderAnyReason(t *testing.T) {
	const condition = lodiav1alpha1.ConditionAPIServerReady
	cp, c := controlPlane(t), started()
	for _, row := range []struct {
		reason string
		answer error
		sends  []string
	}{
		{lodiav1alpha1.ReasonRefused, denied, []string{"dry run of ConfigMap a", "dry run of ConfigMap b"}},
		{lodiav1alpha1.ReasonUnavailable, nil, []string{"dry run of ConfigMap a"}},
		{lodiav1alpha1.ReasonUnavailable, denied, nil},
	} {
		c.on["dry run of ConfigMap a"] = func() error { return row.answer }
		cp.Status.Conditions = []metav1.Condition{{Type: condition, Status: metav1.ConditionFalse, Reason: row.reason}}
		ctx, pass := c.pass(t, cp, false)
		objects := judged(condition, file(cp, "a", "1"), file(cp, "b", "1"))
		pass.Look(ctx, objects...)
		if err := pass.Try(ctx, objects...); len(row.sends) > 0 && !errors.Is(err, row.answer) {
			t.Errorf("under %s the trial returned %v, want %v", row.reason, err, row.answer)
		}
		expect(t, "under "+row.reason+" the pass sends", c.sent, row.sends)
	}
}

func TestOnlyAHeldPassSaysThatAWriteCannotBeTried(t *testing.T) {
	const (
		condition = lodiav1alpha1.ConditionAPIServerReady
		untried   = `RefusedBeforeHold: the next write of ConfigMap a cannot be tried: admission webhook "probe.lodia.io" does not support dry run`
	)
	cp := controlPlane(t)
	cp.Status.Conditions = []metav1.Condition{{Type: condition, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonRefused}}
	for held, leaves := range map[bool][]string{false: {"complete: false"}, true: {"complete: true", untried}} {
		c := started()
		c.on["dry run of ConfigMap a"] = func() error {
			return apierrors.NewBadRequest(`admission webhook "probe.lodia.io" does not support dry run`)
		}
		ctx, pass := c.pass(t, cp, held)
		objects := judged(condition, file(cp, "a", "1"))
		pass.Look(ctx, objects...)
		pass.Whole(condition)
		if err := pass.Try(ctx, objects...); err != nil {
			t.Error(err)
		}
		expect(t, fmt.Sprintf("a pass that is held, %t, sends", held), c.sent, []string{"dry run of ConfigMap a"})
		expect(t, fmt.Sprintf("a pass that is held, %t, leaves", held), standing(pass, condition), leaves)
	}
}

func TestAHeldPassJudgesOnlyWhatItSendsOrTries(t *testing.T) {
	const condition = lodiav1alpha1.ConditionAPIServerReady
	cp := controlPlane(t)
	created := file(cp, "a", "1")
	started().apply(t, cp, created)
	record := func(status metav1.ConditionStatus, reason string) {
		cp.Status.Conditions = []metav1.Condition{{Type: condition, Status: status, Reason: reason}}
	}
	c := started()
	c.sees(t, created, stored(t, created).ResourceVersion)
	c.on["dry run of ConfigMap a"] = func() error { return denied }
	held := func() *objectwrite.Pass {
		ctx, pass := c.pass(t, cp, true)
		objects := judged(condition, file(cp, "a", "2"))
		pass.Apply(ctx, objects...)
		pass.Whole(condition)
		if err := pass.Try(ctx, objects...); err != nil && !errors.Is(err, denied) {
			t.Fatal(err)
		}
		return pass
	}
	record(metav1.ConditionTrue, lodiav1alpha1.ReasonReady)
	expect(t, "over a condition that is True there is", standing(held(), condition), []string{"complete: false"})
	expect(t, "it sends", c.sent, nil)
	const wouldBe = "Refused: a dry run shows that the API server would refuse the next write of ConfigMap a: forbidden: denied by a policy"
	for _, on := range []struct {
		status metav1.ConditionStatus
		reason string
	}{{metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable}, {metav1.ConditionTrue, lodiav1alpha1.ReasonRefused}} {
		record(on.status, on.reason)
		expect(t, "over "+string(on.status)+" "+on.reason+" there is", standing(held(), condition), []string{"complete: true", wouldBe})
		expect(t, "it sends", c.sent, []string{"dry run of ConfigMap a"})
	}
	delete(c.on, "dry run of ConfigMap a")
	expect(t, "once the dry run is accepted there is", standing(held(), condition), []string{"complete: true"})
}
