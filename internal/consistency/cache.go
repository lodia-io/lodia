// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package consistency

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/duration"
	"k8s.io/apimachinery/pkg/util/resourceversion"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
)

const (
	// Until behindAtMost a wait is no error, since each pass waits some milliseconds for what the one before it wrote.
	behindAtMost = 10 * time.Second
	// listPage is the page of a reflector (k8s.io/client-go@v0.37.4 tools/pager/pager.go).
	listPage = 500
	// beginsWithin bounds the live reads of Begin, since a list that hangs at the start holds up the passes of every controller.
	beginsWithin = time.Minute
)

// Cache compares what this process has seen live with what the informers have come to.
type Cache struct {
	scheme  *runtime.Scheme
	live    client.Reader
	kinds   []*informed
	records []*Record

	mu    sync.Mutex
	begun bool
	lag   lag
	// unlisted is the wait since a list of the start first failed.
	// It is apart from lag, so that what the lists find still has behindAtMost to come to the cache.
	unlisted lag
}

// A Kind is one that Lodia's controllers write or read live, as the manager's cache holds it.
type Kind struct {
	Object   client.Object
	Selector labels.Selector
}

type informed struct {
	gvk      schema.GroupVersionKind
	selector labels.Selector
	store    toolscache.Store
	// found is the highest version among the objects that this process found live at its start.
	// Until all are listed, next is the token of the page to go on with.
	listed      bool
	next, found string
}

// New fails where an informer does not say which version it has come to.
// Its argument live must not be a cache.
func New(ctx context.Context, scheme *runtime.Scheme, informers cache.Informers, live client.Reader, kinds []Kind) (*Cache, error) {
	c := &Cache{scheme: scheme, live: live}
	for _, k := range kinds {
		gvk, err := apiutil.GVKForObject(k.Object, scheme)
		if err != nil {
			return nil, err
		}
		informer, err := informers.GetInformer(ctx, k.Object, cache.BlockUntilSynced(false))
		if err != nil {
			return nil, fmt.Errorf("the informer of %s: %w", gvk.Kind, err)
		}
		shared, ok := informer.(toolscache.SharedIndexInformer)
		if !ok {
			return nil, fmt.Errorf("the informer of %s is a %T, which does not say which version it has come to", gvk.Kind, informer)
		}
		c.kinds = append(c.kinds, &informed{gvk: gvk, selector: k.Selector, store: shared.GetStore()})
	}
	return c, nil
}

// Record is one controller's.
// With a nil one every pass begins at once.
// Each is given out before the manager starts, since Behind goes over them without a lock.
func (c *Cache) Record() *Record {
	r := &Record{cache: c, tenants: map[types.NamespacedName]*seen{}}
	c.records = append(c.records, r)
	return r
}

// Behind is how long the longest wait for the cache has lasted, of those that go on, and 0 without one.
// It does not take c.mu, which caughtUp holds over its lists for up to a minute, since a scrape has ten seconds.
func (c *Cache) Behind() time.Duration {
	longest := max(c.lag.lasted(), c.unlisted.lasted())
	for _, r := range c.records {
		longest = max(longest, r.behind())
	}
	return longest
}

// caughtUp says whether each informer has come to what this process found live at its start.
// The version of the list itself would hold up a quiet kind, whose informer comes to it only with a bookmark.
func (c *Cache) caughtUp(ctx context.Context) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.begun {
		return true, nil
	}
	for _, k := range c.kinds {
		if err := c.list(ctx, k); err != nil {
			c.unlisted.begin()
			return false, fmt.Errorf("list %s: %w", k.gvk.Kind, err)
		}
	}
	for _, k := range c.kinds {
		if have := k.store.LastStoreSyncResourceVersion(); newer(k.found, have) {
			return false, c.lag.tooLong(fmt.Sprintf("it holds %s up to version %s, and the operator found version %s at its start", k.gvk.Kind, have, k.found))
		}
	}
	c.begun = true
	c.lag.since.Store(nil)
	c.unlisted.since.Store(nil)
	return true, nil
}

func (c *Cache) list(ctx context.Context, k *informed) error {
	for !k.listed {
		page := &metav1.PartialObjectMetadataList{}
		page.SetGroupVersionKind(k.gvk.GroupVersion().WithKind(k.gvk.Kind + "List"))
		err := c.live.List(ctx, page, client.MatchingLabelsSelector{Selector: k.selector}, client.Limit(listPage), client.Continue(k.next))
		switch {
		case apierrors.IsResourceExpired(err) && k.next != "":
			k.next = ""
			continue
		case err != nil:
			return err
		}
		for i := range page.Items {
			k.found = later(k.found, page.Items[i].ResourceVersion)
		}
		k.next, k.listed = page.Continue, page.Continue == ""
	}
	return nil
}

func (c *Cache) kind(gvk schema.GroupVersionKind) *informed {
	i := slices.IndexFunc(c.kinds, func(k *informed) bool { return k.gvk == gvk })
	if i < 0 {
		return nil
	}
	return c.kinds[i]
}

// Record is what one controller has written and read live and its cache may lack, by tenant.
type Record struct {
	cache *Cache

	mu      sync.Mutex
	tenants map[types.NamespacedName]*seen
}

type seen struct {
	versions map[*informed]string
	// conflicts has the version of each lock.
	conflicts map[object]string
	// unanswered may have been written all the same.
	unanswered map[object]bool
	lag        lag
}

type object struct {
	kind *informed
	key  types.NamespacedName
}

type tenant struct{}

// Begin says whether a pass over controlPlane may begin.
// If not, and without an error, the pass is to come back after Stale.
// With one it has failed: a live read did, or the cache has been behind for behindAtMost.
// By the context that it returns, Client and Reader know on whose record to put what they see.
func (r *Record) Begin(ctx context.Context, controlPlane types.NamespacedName) (context.Context, bool, error) {
	if r == nil {
		return ctx, true, nil
	}
	ctx = context.WithValue(ctx, tenant{}, controlPlane)
	reading, cancel := context.WithTimeout(ctx, beginsWithin)
	defer cancel()
	if ok, err := r.cache.caughtUp(reading); err != nil || !ok {
		return ctx, false, err
	}
	if err := r.readUnanswered(reading, controlPlane); err != nil {
		return ctx, false, err
	}
	begins, err := r.reached(controlPlane)
	return ctx, begins, err
}

func (r *Record) readUnanswered(ctx context.Context, controlPlane types.NamespacedName) error {
	var unanswered []object
	r.mu.Lock()
	if s := r.tenants[controlPlane]; s != nil {
		unanswered = slices.Collect(maps.Keys(s.unanswered))
	}
	r.mu.Unlock()
	for _, o := range unanswered {
		current := &metav1.PartialObjectMetadata{}
		current.SetGroupVersionKind(o.kind.gvk)
		err := r.cache.live.Get(ctx, o.key, current)
		if client.IgnoreNotFound(err) != nil {
			return fmt.Errorf("read %s %s, whose write got no answer: %w", o.kind.gvk.Kind, o.key.Name, err)
		}
		r.saw(ctx, o.kind, current)
		r.of(ctx, func(s *seen) { delete(s.unanswered, o) })
	}
	return nil
}

// reached lets go of what the cache has come to.
func (r *Record) reached(controlPlane types.NamespacedName) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.tenants[controlPlane]
	if s == nil {
		return true, nil
	}
	maps.DeleteFunc(s.versions, func(k *informed, version string) bool {
		return !newer(version, k.store.LastStoreSyncResourceVersion())
	})
	maps.DeleteFunc(s.conflicts, func(o object, locked string) bool {
		held, ok := o.held()
		return !ok || locked != held && !newer(locked, held)
	})
	for k, version := range s.versions {
		return false, s.lag.tooLong(fmt.Sprintf("it holds %s up to version %s, and the controller has seen version %s", k.gvk.Kind, k.store.LastStoreSyncResourceVersion(), version))
	}
	for o, locked := range s.conflicts {
		held, _ := o.held()
		return false, s.lag.tooLong(fmt.Sprintf("it holds %s %s at version %s, and a write locked on version %s conflicted", o.kind.gvk.Kind, o.key.Name, held, locked))
	}
	delete(r.tenants, controlPlane)
	return true, nil
}

func (r *Record) behind() time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	var longest time.Duration
	for _, s := range r.tenants {
		longest = max(longest, s.lag.lasted())
	}
	return longest
}

// held is the version of the cached copy, if there is one.
func (o object) held() (string, bool) {
	stored, ok, err := o.kind.store.GetByKey(o.key.String())
	if err != nil || !ok {
		return "", false
	}
	obj, err := meta.Accessor(stored)
	if err != nil {
		return "", false
	}
	return obj.GetResourceVersion(), true
}

// of runs change over what is on record for the tenant of ctx, if ctx names one.
func (r *Record) of(ctx context.Context, change func(*seen)) {
	controlPlane, ok := ctx.Value(tenant{}).(types.NamespacedName)
	if !ok {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.tenants[controlPlane]
	if s == nil {
		s = &seen{versions: map[*informed]string{}, conflicts: map[object]string{}, unanswered: map[object]bool{}}
		r.tenants[controlPlane] = s
	}
	change(s)
}

// saw takes obj by an answer of the API server's.
// Of an object that the kind's selector does not take no event would tell.
func (r *Record) saw(ctx context.Context, k *informed, obj metav1.Object) {
	version := obj.GetResourceVersion()
	if k == nil || !k.selector.Matches(labels.Set(obj.GetLabels())) || !newer(version, k.store.LastStoreSyncResourceVersion()) {
		return
	}
	r.of(ctx, func(s *seen) { s.versions[k] = later(s.versions[k], version) })
}

// wrote takes the outcome of a write of obj, which was locked on the version locked, or on none.
func (r *Record) wrote(ctx context.Context, obj client.Object, locked string, err error) {
	gvk, unknown := apiutil.GVKForObject(obj, r.cache.scheme)
	k := r.cache.kind(gvk)
	if unknown != nil || k == nil {
		return
	}
	o := object{kind: k, key: client.ObjectKeyFromObject(obj)}
	var status apierrors.APIStatus
	switch {
	case err == nil:
		r.saw(ctx, k, obj)
	case Overtaken(err) && locked != "":
		r.of(ctx, func(s *seen) { s.conflicts[o] = later(s.conflicts[o], locked) })
	// Refused, so nothing was written.
	case errors.As(err, &status) && status.Status().Code >= 400 && status.Status().Code < 500:
	// The rehearsal's Pod takes its name from the API server, and its fence lists live after a create without an answer.
	case o.key.Name == "":
	default:
		r.of(ctx, func(s *seen) { s.unanswered[o] = true })
	}
}

// newer is false where a does not compare with b, so that it holds up no pass, as in Kubernetes' own controllers
// (https://github.com/kubernetes/kubernetes/blob/v1.37.4/pkg/controller/util/consistency/consistency.go#L174-L184).
func newer(a, b string) bool {
	order, err := resourceversion.CompareResourceVersion(a, b)
	return err == nil && order > 0
}

func later(a, b string) string {
	if a == "" || newer(b, a) {
		return b
	}
	return a
}

// lag is a wait for the cache.
type lag struct{ since atomic.Pointer[time.Time] }

func (l *lag) lasted() time.Duration {
	since := l.since.Load()
	if since == nil {
		return 0
	}
	return time.Since(*since)
}

func (l *lag) begin() {
	l.since.CompareAndSwap(nil, new(time.Now()))
}

func (l *lag) tooLong(behind string) error {
	l.begin()
	lasted := l.lasted()
	if lasted < behindAtMost {
		return nil
	}
	return fmt.Errorf("the cache has been behind for %s: %s", duration.HumanDuration(lasted), behind)
}

// Client tells the record what its writes left.
func (r *Record) Client(c client.Client) client.Client {
	if r == nil {
		return c
	}
	return &recordingClient{Client: c, record: r}
}

type recordingClient struct {
	client.Client
	record *Record
}

func (c *recordingClient) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	err := c.Client.Create(ctx, obj, opts...)
	c.record.wrote(ctx, obj, "", err)
	return err
}

func (c *recordingClient) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	err := c.Client.Patch(ctx, obj, patch, opts...)
	c.record.wrote(ctx, obj, lockOf(obj, patch, err), err)
	return err
}

// Content is an apply configuration as unstructured content, in which alone the answer to its apply shows the version.
func Content(configuration runtime.ApplyConfiguration) (*unstructured.Unstructured, error) {
	content, err := runtime.DefaultUnstructuredConverter.ToUnstructured(configuration)
	return &unstructured.Unstructured{Object: content}, err
}

func (c *recordingClient) Apply(ctx context.Context, configuration runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
	obj, ok := configuration.(client.Object)
	if !ok {
		return fmt.Errorf("an apply of %T would leave no version on record: send its Content", configuration)
	}
	o := &client.ApplyOptions{}
	o.ApplyOptions(opts)
	err := c.Client.Apply(ctx, configuration, opts...)
	if len(o.DryRun) == 0 {
		// An answer that did not come has left the lock of the content in place.
		c.record.wrote(ctx, obj, obj.GetResourceVersion(), err)
	}
	return err
}

func (c *recordingClient) Status() client.SubResourceWriter {
	return &recordingStatus{SubResourceWriter: c.Client.Status(), record: c.record}
}

type recordingStatus struct {
	client.SubResourceWriter
	record *Record
}

func (s *recordingStatus) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
	err := s.SubResourceWriter.Patch(ctx, obj, patch, opts...)
	s.record.wrote(ctx, obj, lockOf(obj, patch, err), err)
	return err
}

// lockOf is the version in a patch that conflicted.
func lockOf(obj client.Object, patch client.Patch, err error) string {
	if !apierrors.IsConflict(err) {
		return ""
	}
	data, err := patch.Data(obj)
	if err != nil {
		return ""
	}
	var content struct {
		Metadata struct {
			ResourceVersion string `json:"resourceVersion"`
		} `json:"metadata"`
	}
	if err := json.Unmarshal(data, &content); err != nil {
		return ""
	}
	return content.Metadata.ResourceVersion
}

// Reader tells the record what it read.
// Its argument live must not be a cache.
func (r *Record) Reader(live client.Reader) client.Reader {
	if r == nil {
		return live
	}
	return &recordingReader{live: live, record: r}
}

type recordingReader struct {
	live   client.Reader
	record *Record
}

func (l *recordingReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := l.live.Get(ctx, key, obj, opts...); err != nil {
		return err
	}
	l.record.saw(ctx, l.kindOf(obj), obj)
	return nil
}

func (l *recordingReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if err := l.live.List(ctx, list, opts...); err != nil {
		return err
	}
	k := l.kindOf(list)
	return meta.EachListItem(list, func(item runtime.Object) error {
		obj, err := meta.Accessor(item)
		if err != nil {
			return err
		}
		l.record.saw(ctx, k, obj)
		return nil
	})
}

func (l *recordingReader) kindOf(obj runtime.Object) *informed {
	gvk, err := apiutil.GVKForObject(obj, l.record.cache.scheme)
	if err != nil {
		return nil
	}
	gvk.Kind = strings.TrimSuffix(gvk.Kind, "List")
	return l.record.cache.kind(gvk)
}
