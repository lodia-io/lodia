// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package consistency_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
	appsv1ac "k8s.io/client-go/applyconfigurations/apps/v1"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/operator"
)

var (
	dev         = types.NamespacedName{Namespace: "team-a", Name: "dev"}
	ofLodia     = map[string]string{lodiav1alpha1.ControlPlaneLabel: "dev"}
	deployments = appsv1.SchemeGroupVersion.WithKind("Deployment")
)

type informers struct {
	cache.Informers
	stores map[schema.GroupVersionKind]toolscache.SharedIndexInformer
}

func (i informers) GetInformer(_ context.Context, obj client.Object, _ ...cache.InformerGetOption) (cache.Informer, error) {
	gvk, err := apiutil.GVKForObject(obj, operator.Scheme())
	if err != nil {
		return nil, err
	}
	i.stores[gvk] = toolscache.NewSharedIndexInformer(&toolscache.ListWatch{}, obj, 0, toolscache.Indexers{})
	i.stores[gvk].GetStore().Bookmark("1")
	return i.stores[gvk], nil
}

type server struct {
	client.Client
	version string
	err     error
	stands  []*metav1.PartialObjectMetadata
	unread  error
	writes  int
	gets    int
	lists   map[schema.GroupVersionKind][]string
	listing func(from string)
	endless int
}

func (s *server) reads(ctx context.Context) {
	if _, bounded := ctx.Deadline(); !bounded {
		s.endless++
	}
}

func (s *server) write(obj client.Object) error {
	s.writes++
	if s.err == nil {
		obj.SetResourceVersion(s.version)
	}
	return s.err
}

func (s *server) Create(_ context.Context, obj client.Object, _ ...client.CreateOption) error {
	return s.write(obj)
}

func (s *server) Patch(_ context.Context, obj client.Object, _ client.Patch, _ ...client.PatchOption) error {
	return s.write(obj)
}

func (s *server) Apply(_ context.Context, configuration runtime.ApplyConfiguration, _ ...client.ApplyOption) error {
	return s.write(configuration.(client.Object))
}

func (s *server) Status() client.SubResourceWriter { return statusOf{server: s} }

type statusOf struct {
	client.SubResourceWriter
	server *server
}

func (s statusOf) Patch(_ context.Context, obj client.Object, _ client.Patch, _ ...client.SubResourcePatchOption) error {
	return s.server.write(obj)
}

func (s *server) Get(ctx context.Context, key client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	s.reads(ctx)
	s.gets++
	if s.unread != nil {
		return s.unread
	}
	gvk, err := apiutil.GVKForObject(obj, operator.Scheme())
	if err != nil {
		return err
	}
	for _, o := range s.stands {
		if o.GroupVersionKind() == gvk && client.ObjectKeyFromObject(o) == key {
			obj.SetResourceVersion(o.ResourceVersion)
			obj.SetLabels(o.Labels)
			return nil
		}
	}
	return apierrors.NewNotFound(schema.GroupResource{Group: gvk.Group, Resource: gvk.Kind}, key.Name)
}

func (s *server) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	s.reads(ctx)
	found := list.(*metav1.PartialObjectMetadataList)
	gvk := found.GroupVersionKind()
	gvk.Kind = strings.TrimSuffix(gvk.Kind, "List")
	o := (&client.ListOptions{}).ApplyOptions(opts)
	s.lists[gvk] = append(s.lists[gvk], o.Continue)
	if s.listing != nil {
		s.listing(o.Continue)
	}
	if s.unread != nil {
		return s.unread
	}
	*found = metav1.PartialObjectMetadataList{TypeMeta: found.TypeMeta, ListMeta: metav1.ListMeta{ResourceVersion: "900"}}
	from := 0
	if o.Continue != "" {
		if _, err := fmt.Sscan(o.Continue, &from); err != nil {
			return err
		}
	}
	for i, each := range s.stands[from:] {
		if each.GroupVersionKind() != gvk || !o.LabelSelector.Matches(labels.Set(each.Labels)) {
			continue
		}
		if int64(len(found.Items)) == o.Limit {
			found.Continue = fmt.Sprint(from + i)
			return nil
		}
		found.Items = append(found.Items, *each)
	}
	return nil
}

func standing(gvk schema.GroupVersionKind, name, version string) *metav1.PartialObjectMetadata {
	o := &metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{Namespace: dev.Namespace, Name: name, Labels: ofLodia, ResourceVersion: version}}
	o.SetGroupVersionKind(gvk)
	return o
}

func deployment(version string) *appsv1.Deployment {
	return &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: dev.Namespace, Name: "dev-kube-apiserver", Labels: ofLodia, ResourceVersion: version}}
}

type world struct {
	server    *server
	informers informers
	cache     *consistency.Cache
}

func newWorld(t *testing.T) *world {
	t.Helper()
	kinds, err := operator.Kinds(operator.Served{GatewayAPI: true, BackendTrafficPolicy: true})
	if err != nil {
		t.Fatal(err)
	}
	w := &world{server: &server{version: "7", lists: map[schema.GroupVersionKind][]string{}}, informers: informers{stores: map[schema.GroupVersionKind]toolscache.SharedIndexInformer{}}}
	if w.cache, err = consistency.New(t.Context(), operator.Scheme(), w.informers, w.server, kinds); err != nil {
		t.Fatal(err)
	}
	return w
}

func (w *world) shows(t *testing.T, obj client.Object) {
	t.Helper()
	gvk, err := apiutil.GVKForObject(obj, operator.Scheme())
	if err != nil {
		t.Fatal(err)
	}
	if err := w.informers.stores[gvk].GetStore().Update(obj); err != nil {
		t.Fatal(err)
	}
}

func begin(t *testing.T, r *consistency.Record, controlPlane types.NamespacedName) (context.Context, bool) {
	t.Helper()
	ctx, begins, err := r.Begin(t.Context(), controlPlane)
	if err != nil {
		t.Fatal(err)
	}
	return ctx, begins
}

func expect(t *testing.T, r *consistency.Record, controlPlane types.NamespacedName, want bool, when string) {
	t.Helper()
	if _, begins := begin(t, r, controlPlane); begins != want {
		t.Errorf("%s, a pass over %s begins: %t, want %t", when, controlPlane.Name, begins, want)
	}
}

func pass(t *testing.T, r *consistency.Record) context.Context {
	t.Helper()
	ctx, begins := begin(t, r, dev)
	if !begins {
		t.Fatal("no pass begins on a cache that holds everything")
	}
	return ctx
}

func taken(t *testing.T, selector labels.Selector) map[string]string {
	t.Helper()
	requirements, selectable := selector.Requirements()
	if !selectable {
		t.Fatalf("%s takes nothing", selector)
	}
	out := map[string]string{}
	for _, r := range requirements {
		out[r.Key()] = "any"
		if values := r.Values().UnsortedList(); len(values) > 0 {
			out[r.Key()] = values[0]
		}
	}
	return out
}

func TestAWriteOfEachKindHoldsTheNextPassUntilTheCacheHasIt(t *testing.T) {
	kinds, err := operator.Kinds(operator.Served{GatewayAPI: true, BackendTrafficPolicy: true})
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range kinds {
		gvk, err := apiutil.GVKForObject(k.Object, operator.Scheme())
		if err != nil {
			t.Fatal(err)
		}
		written := func(t *testing.T, r *consistency.Record, w *world, l map[string]string) client.Object {
			t.Helper()
			made, err := operator.Scheme().New(gvk)
			if err != nil {
				t.Fatal(err)
			}
			obj := made.(client.Object)
			obj.SetNamespace(dev.Namespace)
			obj.SetName("written")
			obj.SetLabels(l)
			if err := r.Client(w.server).Create(pass(t, r), obj); err != nil {
				t.Fatal(err)
			}
			return obj
		}
		t.Run(gvk.Kind, func(t *testing.T) {
			w := newWorld(t)
			r := w.cache.Record()
			obj := written(t, r, w, taken(t, k.Selector))
			expect(t, r, dev, false, "before the cache has the write")
			w.shows(t, obj)
			expect(t, r, dev, true, "once the cache has the write")
		})
		if k.Selector.Empty() {
			continue
		}
		t.Run(gvk.Kind+" that the cache does not take", func(t *testing.T) {
			w := newWorld(t)
			r := w.cache.Record()
			written(t, r, w, nil)
			expect(t, r, dev, true, "after a write whose object the informer never shows")
		})
	}
}

func TestWhatTheAPIServerAnswersToEachCallIsOnRecord(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("KUBEBUILDER_ASSETS is not set; run make test")
	}
	env := &envtest.Environment{UseExistingCluster: new(false)}
	t.Cleanup(func() { _ = env.Stop() })
	cfg, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	k8s, err := client.New(cfg, client.Options{Scheme: operator.Scheme()})
	if err != nil {
		t.Fatal(err)
	}
	seen, err := consistency.New(t.Context(), operator.Scheme(), informers{stores: map[schema.GroupVersionKind]toolscache.SharedIndexInformer{}}, k8s,
		[]consistency.Kind{{Object: &appsv1.Deployment{}, Selector: labels.Everything()}})
	if err != nil {
		t.Fatal(err)
	}
	stands := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "dev-kube-apiserver"},
		Spec: appsv1.DeploymentSpec{Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "api"}}, Template: corev1.PodTemplateSpec{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "api"}}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "api", Image: "example.com/api"}}},
		}},
	}
	key := client.ObjectKeyFromObject(stands)
	patched := func() (client.Object, client.Patch) {
		return &appsv1.Deployment{ObjectMeta: stands.ObjectMeta}, client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"annotations":{"patched":"yes"}}}`))
	}
	pass(t, seen.Record())
	for _, c := range []struct {
		name string
		call func(context.Context, client.Client, client.Reader) error
	}{
		{"Create", func(ctx context.Context, c client.Client, _ client.Reader) error {
			return c.Create(ctx, stands.DeepCopy())
		}},
		{"Patch", func(ctx context.Context, c client.Client, _ client.Reader) error {
			obj, patch := patched()
			return c.Patch(ctx, obj, patch)
		}},
		{"a status's Patch", func(ctx context.Context, c client.Client, _ client.Reader) error {
			obj, patch := patched()
			return c.Status().Patch(ctx, obj, patch)
		}},
		{"Apply", func(ctx context.Context, c client.Client, _ client.Reader) error {
			content, err := consistency.Content(appsv1ac.Deployment(key.Name, key.Namespace).WithAnnotations(map[string]string{"applied": "yes"}))
			if err != nil {
				return err
			}
			return c.Apply(ctx, client.ApplyConfigurationFromUnstructured(content), client.FieldOwner("lodia/test"))
		}},
		{"Get", func(ctx context.Context, _ client.Client, reader client.Reader) error {
			return reader.Get(ctx, key, &appsv1.Deployment{})
		}},
		{"a Get of the metadata", func(ctx context.Context, _ client.Client, reader client.Reader) error {
			metadata := &metav1.PartialObjectMetadata{}
			metadata.SetGroupVersionKind(deployments)
			return reader.Get(ctx, key, metadata)
		}},
		{"List", func(ctx context.Context, _ client.Client, reader client.Reader) error {
			return reader.List(ctx, &appsv1.DeploymentList{}, client.InNamespace(key.Namespace))
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := seen.Record()
			if err := c.call(pass(t, r), r.Client(k8s), r.Reader(k8s)); err != nil {
				t.Fatal(err)
			}
			expect(t, r, dev, false, "on a cache behind the answer")
		})
	}
}

func TestAWriteWithoutAnAnswerIsReadLiveOnceBeforeTheNextPass(t *testing.T) {
	for name, lost := range map[string]error{
		"a deadline that ran out":     fmt.Errorf("send the request: %w", context.DeadlineExceeded),
		"an answer of the server's":   apierrors.NewServiceUnavailable("etcdserver: request timed out"),
		"a time-out of the server's":  apierrors.NewTimeoutError("the server was unable to return a response in the time allotted", 1),
		"a connection that broke off": errors.New("unexpected EOF"),
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			r := w.cache.Record()
			w.server.err = lost
			if err := r.Client(w.server).Patch(pass(t, r), deployment(""), client.RawPatch(types.MergePatchType, []byte(`{}`))); !errors.Is(err, lost) {
				t.Fatalf("the patch returned %v, want its own error", err)
			}
			w.server.unread = errors.New("injected: the API server does not answer")
			if _, begins, err := r.Begin(t.Context(), dev); !errors.Is(err, w.server.unread) || begins {
				t.Errorf("a pass whose live read fails begins: %t, %v, want the read's error", begins, err)
			}
			w.server.unread, w.server.gets, w.server.stands = nil, 0, []*metav1.PartialObjectMetadata{standing(deployments, "dev-kube-apiserver", "7")}
			expect(t, r, dev, false, "on a cache behind a write that landed")
			expect(t, r, dev, false, "still on that cache")
			w.shows(t, deployment("7"))
			expect(t, r, dev, true, "once the cache has the write")
			if w.server.gets != 1 {
				t.Errorf("the object was read live %d times, want once", w.server.gets)
			}
		})
	}
	t.Run("of an object that is not there", func(t *testing.T) {
		w := newWorld(t)
		r := w.cache.Record()
		w.server.err = context.DeadlineExceeded
		if err := r.Client(w.server).Create(pass(t, r), deployment("")); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		expect(t, r, dev, true, "after a create that made nothing")
	})
}

func TestWhatBeginReadsLiveHasADeadlineAndThePassHasNone(t *testing.T) {
	w := newWorld(t)
	r := w.cache.Record()
	w.server.err = context.DeadlineExceeded
	if err := r.Client(w.server).Create(pass(t, r), deployment("")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	ctx := pass(t, r)
	if len(w.server.lists) == 0 || w.server.gets != 1 || w.server.endless != 0 {
		t.Errorf("of %d lists and %d gets %d had no deadline, want some lists, one get and none", len(w.server.lists), w.server.gets, w.server.endless)
	}
	if until, bounded := ctx.Deadline(); bounded {
		t.Errorf("the pass has to end at %s, want no deadline", until)
	}
}

func TestAWriteThatConflictedHoldsTheNextPassWhileTheCachedCopyIsNotPastItsLock(t *testing.T) {
	conflict := apierrors.NewConflict(appsv1.Resource("deployments"), "dev-kube-apiserver", errors.New("the object has been modified"))
	locked := client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"resourceVersion":"5"}}`))
	for name, write := range map[string]func(context.Context, client.Client) error{
		"a patch":          func(ctx context.Context, c client.Client) error { return c.Patch(ctx, deployment(""), locked) },
		"a status's patch": func(ctx context.Context, c client.Client) error { return c.Status().Patch(ctx, deployment(""), locked) },
		"an apply":         func(ctx context.Context, c client.Client) error { return c.Apply(ctx, applied(t, "5")) },
		"a patch of a copy": func(ctx context.Context, c client.Client) error {
			return c.Patch(ctx, deployment("6"), client.MergeFromWithOptions(deployment("5"), client.MergeFromWithOptimisticLock{}))
		},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			r := w.cache.Record()
			ctx := pass(t, r)
			w.shows(t, deployment("5"))
			w.server.err = conflict
			if err := write(ctx, r.Client(w.server)); !apierrors.IsConflict(err) {
				t.Fatalf("the write returned %v, want the conflict", err)
			}
			another := deployment("9")
			another.Name = "prod-kube-apiserver"
			w.shows(t, another)
			expect(t, r, dev, false, "while the cached copy is the one that conflicted")
			w.shows(t, deployment("4"))
			expect(t, r, dev, false, "while the cached copy is an earlier one")
			w.shows(t, deployment("8"))
			expect(t, r, dev, true, "once the cached copy is a later one")
			if w.server.gets != 0 {
				t.Errorf("%d live reads, want none", w.server.gets)
			}
		})
	}
	t.Run("on an object that the cache no longer has", func(t *testing.T) {
		w := newWorld(t)
		r := w.cache.Record()
		w.server.err = conflict
		if err := r.Client(w.server).Patch(pass(t, r), deployment(""), locked); !apierrors.IsConflict(err) {
			t.Fatal(err)
		}
		expect(t, r, dev, true, "on a cache without a copy")
	})
	t.Run("but for a webhook's denial with a conflict's code", func(t *testing.T) {
		w := newWorld(t)
		r := w.cache.Record()
		ctx := pass(t, r)
		w.shows(t, deployment("5"))
		w.server.err = deniedAsAConflict()
		if err := r.Client(w.server).Apply(ctx, applied(t, "5")); !errors.Is(err, w.server.err) {
			t.Fatalf("the write returned %v, want the denial", err)
		}
		expect(t, r, dev, true, "after a denial, which no later copy mends")
	})
}

func applied(t *testing.T, version string) runtime.ApplyConfiguration {
	t.Helper()
	content, err := consistency.Content(appsv1ac.Deployment("dev-kube-apiserver", dev.Namespace).WithLabels(ofLodia).WithResourceVersion(version))
	if err != nil {
		t.Fatal(err)
	}
	return client.ApplyConfigurationFromUnstructured(content)
}

func TestAWriteThatWroteNothingIsNotOnRecord(t *testing.T) {
	resource := appsv1.Resource("deployments")
	named, generated := deployment(""), deployment("")
	generated.Name, generated.GenerateName = "", "dev-rehearsal-"
	apply := func(opts ...client.ApplyOption) func(context.Context, client.Client) error {
		return func(ctx context.Context, c client.Client) error { return c.Apply(ctx, applied(t, ""), opts...) }
	}
	create := func(obj *appsv1.Deployment) func(context.Context, client.Client) error {
		return func(ctx context.Context, c client.Client) error { return c.Create(ctx, obj.DeepCopy()) }
	}
	for name, c := range map[string]struct {
		err   error
		write func(context.Context, client.Client) error
	}{
		"a create that is refused":                              {apierrors.NewInvalid(deployments.GroupKind(), "dev", field.ErrorList{field.Required(field.NewPath("spec"), "")}), create(named)},
		"a create that is denied":                               {apierrors.NewForbidden(resource, "dev", errors.New("denied by a policy")), create(named)},
		"a create of what is there":                             {apierrors.NewAlreadyExists(resource, "dev"), create(named)},
		"an apply that conflicts with another manager's fields": {apierrors.NewApplyConflict([]metav1.StatusCause{{Type: metav1.CauseTypeFieldManagerConflict}}, "a field is another's"), apply()},
		"a create by a prefix without an answer":                {context.DeadlineExceeded, create(generated)},
		"a dry run":                                             {nil, apply(client.DryRunAll)},
		"a dry run without an answer":                           {context.DeadlineExceeded, apply(client.DryRunAll)},
		"a dry run that the server refuses":                     {apierrors.NewBadRequest("admission webhook does not support dry run"), apply(client.DryRunAll)},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			w.server.stands = []*metav1.PartialObjectMetadata{standing(deployments, "dev-kube-apiserver", "1")}
			r := w.cache.Record()
			ctx := pass(t, r)
			w.server.err = c.err
			if err := c.write(ctx, r.Client(w.server)); !errors.Is(err, c.err) || w.server.writes != 1 {
				t.Fatalf("the write returned %v after %d requests, want %v after one", err, w.server.writes, c.err)
			}
			expect(t, r, dev, true, "after "+name)
			if w.server.gets != 0 {
				t.Errorf("%d live reads, want none", w.server.gets)
			}
		})
	}
}

func TestWhatIsOnRecordHoldsPassesOfOneControllerOverOneName(t *testing.T) {
	w := newWorld(t)
	r, another := w.cache.Record(), w.cache.Record()
	if err := r.Client(w.server).Create(pass(t, r), deployment("")); err != nil {
		t.Fatal(err)
	}
	expect(t, r, dev, false, "after a write of a predecessor's")
	expect(t, r, types.NamespacedName{Namespace: dev.Namespace, Name: "prod"}, true, "after a write for dev")
	expect(t, another, dev, true, "after another controller's write")
}

func TestWhatTheCacheHasComeToIsOffTheRecord(t *testing.T) {
	w := newWorld(t)
	r := w.cache.Record()
	if err := r.Client(w.server).Create(pass(t, r), deployment("")); err != nil {
		t.Fatal(err)
	}
	store := w.informers.stores[deployments].GetStore()
	store.Bookmark("7")
	expect(t, r, dev, true, "once the informer's bookmark is at the write")
	if err := store.Replace(nil, "2"); err != nil {
		t.Fatal(err)
	}
	expect(t, r, dev, true, "after that")
}

func TestNoPassBeginsBeforeTheCacheHasWhatStoodAtTheStart(t *testing.T) {
	w := newWorld(t)
	for i := range 700 {
		w.server.stands = append(w.server.stands, standing(deployments, fmt.Sprintf("dev-%d", i), fmt.Sprint(2+i)))
	}
	unlabelled := standing(deployments, "another", "5000")
	unlabelled.Labels = nil
	w.server.stands = append(w.server.stands, unlabelled, standing(corev1.SchemeGroupVersion.WithKind("Service"), "dev", "1"))
	first, second := w.cache.Record(), w.cache.Record()
	expect(t, first, dev, false, "on an empty cache")
	store := w.informers.stores[deployments].GetStore()
	store.Bookmark("700")
	expect(t, second, dev, false, "on a cache that lacks the last object of the second page")
	store.Bookmark("701")
	expect(t, first, dev, true, "on a cache that has every object, whose version the list itself is past")
	expect(t, second, dev, true, "on a cache that has every object, whose version the list itself is past")
	for gvk := range w.informers.stores {
		if want := map[bool]int{true: 2, false: 1}[gvk == deployments]; len(w.server.lists[gvk]) != want {
			t.Errorf("%s was listed %d times, want %d", gvk.Kind, len(w.server.lists[gvk]), want)
		}
	}
}

func TestAListAtTheStartThatFailsIsThatPassesErrorAndIsTriedAgain(t *testing.T) {
	for _, unread := range []error{errors.New("injected: the API server does not answer"), apierrors.NewResourceExpired("injected: before any page")} {
		w := newWorld(t)
		r := w.cache.Record()
		w.server.unread = unread
		if _, begins, err := r.Begin(t.Context(), dev); !errors.Is(err, unread) || begins {
			t.Errorf("a pass whose list fails begins: %t, %v, want the list's error, %v", begins, err, unread)
		}
		w.server.unread = nil
		expect(t, r, dev, true, "after a list that failed")
	}
}

func TestAListAtTheStartGoesOnAtThePageThatFailed(t *testing.T) {
	w := newWorld(t)
	for i := range 1200 {
		w.server.stands = append(w.server.stands, standing(deployments, fmt.Sprintf("dev-%d", i), fmt.Sprint(2+i)))
	}
	unread := errors.New("injected: the API server does not answer")
	w.server.listing = func(from string) {
		if from == "1000" {
			w.server.unread = unread
		}
	}
	r := w.cache.Record()
	if _, begins, err := r.Begin(t.Context(), dev); !errors.Is(err, unread) || begins {
		t.Fatalf("a pass whose third page fails begins: %t, %v, want the page's error", begins, err)
	}
	w.server.unread, w.server.listing = nil, nil
	w.informers.stores[deployments].GetStore().Bookmark("1201")
	expect(t, r, dev, true, "once the third page answers")
	if got, want := w.server.lists[deployments], []string{"", "500", "1000", "1000"}; !slices.Equal(got, want) {
		t.Errorf("the pages were asked for by the tokens %q, want %q", got, want)
	}
}

func TestAListAtTheStartWhoseTokenExpiredBeginsAnewWithWhatItFound(t *testing.T) {
	w := newWorld(t)
	w.server.stands = []*metav1.PartialObjectMetadata{standing(deployments, "deleted-since", "5000")}
	for i := range 700 {
		w.server.stands = append(w.server.stands, standing(deployments, fmt.Sprintf("dev-%d", i), fmt.Sprint(2+i)))
	}
	w.server.listing = func(from string) {
		w.server.unread = nil
		if from != "" && len(w.server.stands) == 701 {
			w.server.unread, w.server.stands = apierrors.NewResourceExpired("injected: the token is too old"), w.server.stands[1:]
		}
	}
	r := w.cache.Record()
	store := w.informers.stores[deployments].GetStore()
	store.Bookmark("701")
	expect(t, r, dev, false, "on a cache behind an object of the page before the token expired")
	store.Bookmark("5000")
	expect(t, r, dev, true, "on a cache that has come to that object's version")
	if got, want := w.server.lists[deployments], []string{"", "500", "", "500"}; !slices.Equal(got, want) {
		t.Errorf("the pages were asked for by the tokens %q, want %q", got, want)
	}
}

func TestWithoutAPassNothingIsOnRecord(t *testing.T) {
	w := newWorld(t)
	r := w.cache.Record()
	pass(t, r)
	if err := r.Client(w.server).Create(t.Context(), deployment("")); err != nil {
		t.Fatal(err)
	}
	expect(t, r, dev, true, "after a write outside any pass")
}

func TestAnApplyThatWouldHideItsVersionIsNotSent(t *testing.T) {
	w := newWorld(t)
	r := w.cache.Record()
	if err := r.Client(w.server).Apply(pass(t, r), appsv1ac.Deployment("dev-kube-apiserver", dev.Namespace)); err == nil || w.server.writes != 0 {
		t.Errorf("a typed apply returned %v after %d requests, want an error and none", err, w.server.writes)
	}
}

func TestWithoutARecordEveryPassBeginsAndNothingIsWrapped(t *testing.T) {
	var r *consistency.Record
	s := &server{}
	expect(t, r, dev, true, "without a record")
	if r.Client(s) != client.Client(s) || r.Reader(s) != client.Reader(s) {
		t.Error("without a record the client and the reader are not those given")
	}
}

type blind struct{ informers }

func (blind) GetInformer(context.Context, client.Object, ...cache.InformerGetOption) (cache.Informer, error) {
	return struct{ cache.Informer }{}, nil
}

func TestAnInformerThatDoesNotSayItsVersionIsRefused(t *testing.T) {
	_, err := consistency.New(t.Context(), operator.Scheme(), blind{}, &server{}, []consistency.Kind{{Object: &unstructured.Unstructured{Object: map[string]any{"apiVersion": "apps/v1", "kind": "Deployment"}}, Selector: labels.Everything()}})
	if err == nil || !strings.Contains(err.Error(), "Deployment") {
		t.Errorf("New over an informer without a store returned %v, want an error that names the kind", err)
	}
}

func TestACacheThatStaysBehindIsAnErrorFromTenSecondsOn(t *testing.T) {
	for name, c := range map[string]struct {
		falls  func(*testing.T, *world, *consistency.Record)
		behind string
	}{
		"at the start": {func(_ *testing.T, w *world, _ *consistency.Record) {
			w.server.stands = []*metav1.PartialObjectMetadata{standing(deployments, "dev", "7")}
		}, "it holds Deployment up to version 1, and the operator found version 7 at its start"},
		"after a write": {func(t *testing.T, w *world, r *consistency.Record) {
			if err := r.Client(w.server).Create(pass(t, r), deployment("")); err != nil {
				t.Fatal(err)
			}
		}, "it holds Deployment up to version 1, and the controller has seen version 7"},
		"after a write that conflicted": {func(t *testing.T, w *world, r *consistency.Record) {
			ctx := pass(t, r)
			w.shows(t, deployment("4"))
			w.server.err = apierrors.NewConflict(appsv1.Resource("deployments"), "dev-kube-apiserver", errors.New("the object has been modified"))
			if err := r.Client(w.server).Apply(ctx, applied(t, "5")); !apierrors.IsConflict(err) {
				t.Fatalf("the write returned %v, want the conflict", err)
			}
		}, "it holds Deployment dev-kube-apiserver at version 4, and a write locked on version 5 conflicted"},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				w := newWorld(t)
				r := w.cache.Record()
				c.falls(t, w, r)
				for waited := time.Duration(0); waited <= 12*time.Second; waited += time.Second {
					got, want := "", ""
					if waited >= 10*time.Second {
						want = fmt.Sprintf("the cache has been behind for %s: %s", waited, c.behind)
					}
					_, begins, err := r.Begin(t.Context(), dev)
					if err != nil {
						got = err.Error()
					}
					if begins || got != want {
						t.Errorf("after %s a pass begins: %t, with the error %q, want none begun and %q", waited, begins, got, want)
					}
					time.Sleep(time.Second)
				}
			})
		})
	}
}

func TestEachWaitForTheCacheHasTenSecondsOfItsOwn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t)
		r := w.cache.Record()
		for _, version := range []string{"7", "8"} {
			w.server.version = version
			if err := r.Client(w.server).Create(pass(t, r), deployment("")); err != nil {
				t.Fatal(err)
			}
			expect(t, r, dev, false, "right after the write of version "+version)
			time.Sleep(11 * time.Second)
			if _, _, err := r.Begin(t.Context(), dev); err == nil {
				t.Errorf("no error 11 seconds after the write of version %s, which the cache lacks", version)
			}
			w.shows(t, deployment(version))
		}
	})
}

func TestTheCacheIsBehindForAsLongAsTheLongestWaitThatGoesOn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t)
		behind := func(want time.Duration, when string) {
			t.Helper()
			if got := w.cache.Behind(); got != want {
				t.Errorf("%s, the cache is behind for %s, want %s", when, got, want)
			}
		}
		first, second := w.cache.Record(), w.cache.Record()
		store := w.informers.stores[deployments].GetStore()
		w.server.stands = []*metav1.PartialObjectMetadata{standing(deployments, "dev", "7")}
		behind(0, "before the first pass")
		expect(t, first, dev, false, "on a cache that lacks what stood at the start")
		time.Sleep(3 * time.Second)
		behind(3*time.Second, "after 3 seconds of the start")
		store.Bookmark("7")
		expect(t, first, dev, true, "once the cache has what stood at the start")
		behind(0, "once the start is over")

		waits := []struct {
			record       *consistency.Record
			controlPlane types.NamespacedName
			version      string
		}{{first, dev, "8"}, {first, types.NamespacedName{Namespace: dev.Namespace, Name: "prod"}, "9"}, {second, dev, "10"}}
		for _, wait := range waits {
			ctx, _ := begin(t, wait.record, wait.controlPlane)
			w.server.version = wait.version
			if err := wait.record.Client(w.server).Create(ctx, deployment("")); err != nil {
				t.Fatal(err)
			}
			expect(t, wait.record, wait.controlPlane, false, "after the write of version "+wait.version)
			time.Sleep(time.Second)
		}
		for i, wait := range waits {
			going := len(waits) - i
			behind(time.Duration(going)*time.Second, fmt.Sprintf("with %d waits, begun a second apart", going))
			store.Bookmark(wait.version)
			expect(t, wait.record, wait.controlPlane, true, "once the cache has version "+wait.version)
		}
		behind(0, "once every pass has begun")
	})
}

func TestTheCacheIsBehindFromAListThatFailedUntilTheStartIsOver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t)
		r := w.cache.Record()
		w.server.unread = errors.New("injected: the API server does not answer")
		for _, waited := range []time.Duration{0, 20 * time.Second, 40 * time.Second} {
			if got := w.cache.Behind(); got != waited {
				t.Errorf("%s after the first list failed the cache is behind for %s", waited, got)
			}
			if _, _, err := r.Begin(t.Context(), dev); !errors.Is(err, w.server.unread) {
				t.Errorf("a pass whose list fails returned %v, want the list's error", err)
			}
			time.Sleep(20 * time.Second)
		}
		w.server.unread = nil
		expect(t, r, dev, true, "once the lists answer")
		if got := w.cache.Behind(); got != 0 {
			t.Errorf("once the start is over the cache is behind for %s, want 0", got)
		}
	})
}

func TestTheFirstWaitForTheCacheIsNoErrorAfterListsThatFailed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t)
		r := w.cache.Record()
		w.server.stands = []*metav1.PartialObjectMetadata{standing(deployments, "dev", "7")}
		w.server.unread = errors.New("injected: the API server does not answer")
		if _, _, err := r.Begin(t.Context(), dev); !errors.Is(err, w.server.unread) {
			t.Fatalf("a pass whose list fails returned %v, want the list's error", err)
		}
		time.Sleep(3 * time.Minute)
		w.server.unread = nil
		expect(t, r, dev, false, "once the lists answer, on a cache that lacks what they found")
		if got := w.cache.Behind(); got != 3*time.Minute {
			t.Errorf("3 minutes after the first list failed the cache is behind for %s", got)
		}
	})
}

func TestHowLongTheCacheIsBehindIsToldWhileAListOfTheStartHangs(t *testing.T) {
	w := newWorld(t)
	w.server.listing = func(string) {
		w.server.listing = nil
		told := make(chan time.Duration, 1)
		go func() { told <- w.cache.Behind() }()
		select {
		case <-told:
		case <-time.After(10 * time.Second):
			t.Error("no answer in the 10 seconds that a scrape has")
		}
	}
	pass(t, w.cache.Record())
}
