// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package statuswrite_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/statuswrite"
)

const manager = "lodia/test"

var (
	k8s     client.WithWatch
	cfg     *rest.Config
	earlier = metav1.Date(2026, 11, 2, 18, 0, 0, 0, time.UTC)
	later   = metav1.Date(2026, 11, 3, 18, 0, 0, 0, time.UTC)
)

func TestMain(m *testing.M) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		os.Exit(m.Run())
	}
	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "api", "crds")},
		ErrorIfCRDPathMissing: true,
		UseExistingCluster:    new(false),
	}
	var err error
	if cfg, err = env.Start(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		_ = env.Stop()
		os.Exit(1)
	}
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err := lodiav1alpha1.AddToScheme(scheme); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err := eventsv1.AddToScheme(scheme); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if k8s, err = client.NewWithWatch(cfg, client.Options{Scheme: scheme}); err != nil {
		fmt.Fprintln(os.Stderr, err)
		_ = env.Stop()
		os.Exit(1)
	}
	code := m.Run()
	if err := env.Stop(); err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
	os.Exit(code)
}

func condition(status metav1.ConditionStatus, message string, at metav1.Time) metav1.Condition {
	return metav1.Condition{Type: lodiav1alpha1.ConditionReady, Status: status, Reason: lodiav1alpha1.ReasonReconciling, Message: message, ObservedGeneration: 1, LastTransitionTime: at}
}

func namespace(t *testing.T) string {
	t.Helper()
	if k8s == nil {
		t.Skip("KUBEBUILDER_ASSETS is not set; run make test")
	}
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "statuswrite-"}}
	if err := k8s.Create(t.Context(), ns); err != nil {
		t.Fatal(err)
	}
	return ns.Name
}

func controlPlane(t *testing.T, ns string) *lodiav1alpha1.ControlPlane {
	t.Helper()
	cp := &lodiav1alpha1.ControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: ns},
		Spec: lodiav1alpha1.ControlPlaneSpec{
			Version:    "v1.38.0",
			Endpoint:   lodiav1alpha1.Endpoint{LoadBalancer: &lodiav1alpha1.LoadBalancerEndpoint{}},
			Networking: lodiav1alpha1.Networking{ServiceCIDRs: []lodiav1alpha1.CIDR{"10.96.0.0/16"}, PodCIDRs: []lodiav1alpha1.CIDR{"10.244.0.0/16"}},
		},
	}
	if err := k8s.Create(t.Context(), cp); err != nil {
		t.Fatal(err)
	}
	return cp
}

func stored(t *testing.T, cp *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	t.Helper()
	got := &lodiav1alpha1.ControlPlane{}
	if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(cp), got); err != nil {
		t.Fatal(err)
	}
	return got
}

func writer() statuswrite.Writer {
	return statuswrite.Writer{Client: k8s, Reader: k8s, Manager: manager}
}

func TestFirstPassIsUnknownAtTheGeneration(t *testing.T) {
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Generation: 3}}
	c := statuswrite.FirstPass(cp, lodiav1alpha1.ConditionReady)
	if c.Type != lodiav1alpha1.ConditionReady || c.Status != metav1.ConditionUnknown || c.Reason != lodiav1alpha1.ReasonReconciling || c.Message != "the first pass has not finished" || c.ObservedGeneration != 3 {
		t.Errorf("%+v", c)
	}
}

func TestTrueAt(t *testing.T) {
	for _, c := range []struct {
		name       string
		conditions []metav1.Condition
		want       bool
	}{
		{"none", nil, false},
		{"True at the generation", []metav1.Condition{{Type: lodiav1alpha1.ConditionReady, Status: metav1.ConditionTrue, ObservedGeneration: 2}}, true},
		{"True at an earlier generation", []metav1.Condition{{Type: lodiav1alpha1.ConditionReady, Status: metav1.ConditionTrue, ObservedGeneration: 1}}, false},
		{"False at the generation", []metav1.Condition{{Type: lodiav1alpha1.ConditionReady, Status: metav1.ConditionFalse, ObservedGeneration: 2}}, false},
		{"another condition", []metav1.Condition{{Type: lodiav1alpha1.ConditionProgressing, Status: metav1.ConditionTrue, ObservedGeneration: 2}}, false},
	} {
		cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Generation: 2}, Status: lodiav1alpha1.ControlPlaneStatus{Conditions: c.conditions}}
		if got := statuswrite.TrueAt(cp, lodiav1alpha1.ConditionReady); got != c.want {
			t.Errorf("%s: %t, want %t", c.name, got, c.want)
		}
	}
}

func TestWaitKeepsOnlyAnEarlierGeneration(t *testing.T) {
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Generation: 2}}
	waiting := metav1.Condition{Type: lodiav1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: "WaitingForX"}
	earlierGeneration := metav1.Condition{Type: lodiav1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: "Kept", ObservedGeneration: 1}
	current := metav1.Condition{Type: lodiav1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: "Current", ObservedGeneration: 2}
	if got := statuswrite.Wait(cp, &earlierGeneration, waiting); got.Reason != "Kept" {
		t.Errorf("an earlier generation gave %+v", got)
	}
	if got := statuswrite.Wait(cp, &current, waiting); got.Reason != "WaitingForX" {
		t.Errorf("the current generation gave %+v", got)
	}
	if got := statuswrite.Wait(cp, nil, waiting); got.Reason != "WaitingForX" {
		t.Errorf("no condition gave %+v", got)
	}
}

// A refusal keeps the status of what serves, takes over a True's reason alone, and ends either's message.
func TestARefusalKeepsTheStatusOfWhatServes(t *testing.T) {
	refused := metav1.Condition{Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonRefused, Message: "the API server refuses ConfigMap x"}
	for _, c := range []struct {
		serving metav1.Condition
		want    metav1.Condition
	}{
		{
			metav1.Condition{Type: lodiav1alpha1.ConditionAPIServerReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonReady, Message: "every replica is ready", ObservedGeneration: 3},
			metav1.Condition{Type: lodiav1alpha1.ConditionAPIServerReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonRefused, Message: "every replica is ready; the API server refuses ConfigMap x", ObservedGeneration: 3},
		},
		{
			metav1.Condition{Type: lodiav1alpha1.ConditionAPIServerReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonUnavailable, Message: "kube-apiserver has 0 of 1 replicas ready"},
			metav1.Condition{Type: lodiav1alpha1.ConditionAPIServerReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonUnavailable, Message: "kube-apiserver has 0 of 1 replicas ready; the API server refuses ConfigMap x"},
		},
	} {
		if got := statuswrite.Refusing(c.serving, refused); got != c.want {
			t.Errorf("Refusing(%+v) = %+v, want %+v", c.serving, got, c.want)
		}
	}
}

// A dry run refused beside a refusal the held pass met itself keeps that refusal's reason, and is named after it.
func TestATrialKeepsTheReasonOfARefusalThePassMet(t *testing.T) {
	const wouldBe = "the grant's write of NetworkPolicy dev-etcd would be refused: the API server refuses the dry run"
	for _, met := range []string{lodiav1alpha1.ReasonObjectsControlledElsewhere, lodiav1alpha1.ReasonSecretNotFound, lodiav1alpha1.ReasonAuthenticationInvalid} {
		t.Run(met, func(t *testing.T) {
			c := metav1.Condition{Type: lodiav1alpha1.ConditionDatastoreReady, Status: metav1.ConditionTrue, Reason: met, Message: "what serves; the refusal the pass met", ObservedGeneration: 3}
			want := c
			want.Message += "; " + wouldBe
			if got := statuswrite.Tried(c, wouldBe, ""); got != want {
				t.Errorf("Tried(%+v) = %+v, want %+v", c, got, want)
			}
		})
	}
}

func set(c ...metav1.Condition) func(*lodiav1alpha1.ControlPlane) {
	return func(next *lodiav1alpha1.ControlPlane) {
		for _, each := range c {
			meta.SetStatusCondition(&next.Status.Conditions, each)
		}
	}
}

func write(t *testing.T, w statuswrite.Writer, read *lodiav1alpha1.ControlPlane, c ...metav1.Condition) *lodiav1alpha1.ControlPlane {
	t.Helper()
	written, err := statuswrite.Write(t.Context(), w, read, set(c...))
	if err != nil {
		t.Fatal(err)
	}
	return written
}

func ready(cp *lodiav1alpha1.ControlPlane) metav1.Condition {
	return ptr.Deref(meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionReady), metav1.Condition{})
}

func holding(cp *lodiav1alpha1.ControlPlane) client.WithWatch {
	return interceptor.NewClient(k8s, interceptor.Funcs{Get: func(_ context.Context, _ client.WithWatch, _ client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
		cp.DeepCopyInto(obj.(*lodiav1alpha1.ControlPlane))
		return nil
	}})
}

type traffic struct{ patches, reads int }

func (n *traffic) writer(cache client.WithWatch) statuswrite.Writer {
	return statuswrite.Writer{
		Client: interceptor.NewClient(cache, interceptor.Funcs{SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			n.patches++
			return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
		}}),
		Reader:  n.reader(),
		Manager: manager,
	}
}

func (n *traffic) reader() client.Reader {
	return interceptor.NewClient(k8s, interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		n.reads++
		return c.Get(ctx, key, obj, opts...)
	}})
}

func (n *traffic) were(t *testing.T, patches, reads int) {
	t.Helper()
	if n.patches != patches || n.reads != reads {
		t.Errorf("%d patches and %d live reads, want %d and %d", n.patches, n.reads, patches, reads)
	}
}

func TestAPassThatChangesNothingSendsNothing(t *testing.T) {
	cp := controlPlane(t, namespace(t))
	held := condition(metav1.ConditionTrue, "held", earlier)
	write(t, writer(), cp, held)
	read := stored(t, cp)
	var n traffic
	held.LastTransitionTime = later
	if got := write(t, n.writer(k8s), read, held); got.ResourceVersion != read.ResourceVersion {
		t.Errorf("Write returned resourceVersion %s, want the %s that is there", got.ResourceVersion, read.ResourceVersion)
	}
	n.were(t, 0, 0)
}

func TestWriteReturnsWhatItLeft(t *testing.T) {
	cp := controlPlane(t, namespace(t))
	first := write(t, writer(), cp, condition(metav1.ConditionTrue, "before", earlier))
	written := write(t, writer(), first, condition(metav1.ConditionTrue, "after", later))
	got := stored(t, cp)
	if c := ready(got); written.ResourceVersion != got.ResourceVersion || c.Message != "after" || !c.LastTransitionTime.Equal(&earlier) || !equality.Semantic.DeepEqual(written.Status, got.Status) {
		t.Errorf("Write returned %+v at %s, and the server holds %+v at %s", written.Status, written.ResourceVersion, got.Status, got.ResourceVersion)
	}
	if len(cp.Status.Conditions) != 0 {
		t.Errorf("the copy that the pass read became %+v", cp.Status)
	}
}

func TestAFieldThatIsClearedIsRemoved(t *testing.T) {
	cp := controlPlane(t, namespace(t))
	granted, err := statuswrite.Write(t.Context(), writer(), cp, func(next *lodiav1alpha1.ControlPlane) {
		next.Status.Target, next.Status.ObservedGeneration = &lodiav1alpha1.Target{Version: "v1.38.0"}, new(int64(1))
	})
	if err != nil {
		t.Fatal(err)
	}
	left, err := statuswrite.Write(t.Context(), writer(), granted, func(next *lodiav1alpha1.ControlPlane) { next.Status.Target = nil })
	if err != nil {
		t.Fatal(err)
	}
	for name, got := range map[string]lodiav1alpha1.ControlPlaneStatus{"stored": stored(t, cp).Status, "returned": left.Status} {
		if got.Target != nil || ptr.Deref(got.ObservedGeneration, 0) != 1 {
			t.Errorf("target %+v and observedGeneration %d are %s, want none and 1", got.Target, ptr.Deref(got.ObservedGeneration, 0), name)
		}
	}
}

func TestACopyOfAPredecessorWritesNothingToItsSuccessor(t *testing.T) {
	ns := namespace(t)
	predecessor := controlPlane(t, ns)
	read := predecessor.DeepCopy()
	if err := k8s.Delete(t.Context(), predecessor); err != nil {
		t.Fatal(err)
	}
	successor := controlPlane(t, ns)
	if successor.UID == read.UID {
		t.Fatal("the successor has the predecessor's UID")
	}
	for name, w := range map[string]statuswrite.Writer{
		"the cache holds the successor":         writer(),
		"the cache still holds the predecessor": {Client: holding(read), Reader: k8s, Manager: manager},
		"without a Reader":                      {Client: k8s, Manager: manager},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := statuswrite.Write(t.Context(), w, read, set(condition(metav1.ConditionTrue, "the predecessor's", earlier))); !apierrors.IsConflict(err) {
				t.Errorf("error %v, want a conflict", err)
			}
			if got := stored(t, successor); got.ResourceVersion != successor.ResourceVersion {
				t.Errorf("the successor's status became %+v", got.Status)
			}
		})
	}
}

func TestADeletedObjectIsNotWritten(t *testing.T) {
	cp := controlPlane(t, namespace(t))
	read := cp.DeepCopy()
	if err := k8s.Delete(t.Context(), cp); err != nil {
		t.Fatal(err)
	}
	for name, cache := range map[string]client.WithWatch{"the cache still holds it": holding(read), "the cache holds it no more": k8s} {
		t.Run(name, func(t *testing.T) {
			var n traffic
			if _, err := statuswrite.Write(t.Context(), n.writer(cache), read, set(condition(metav1.ConditionTrue, "m", earlier))); !apierrors.IsNotFound(err) {
				t.Errorf("error %v, want NotFound", err)
			}
		})
	}
}

func TestWhatAnotherControllerHasWrittenSinceTheReadStaysAndIsStillItsOwn(t *testing.T) {
	for _, c := range []struct {
		name           string
		cache          func(read *lodiav1alpha1.ControlPlane) client.WithWatch
		patches, reads int
	}{
		{"over the cache's newer copy", func(*lodiav1alpha1.ControlPlane) client.WithWatch { return k8s }, 1, 0},
		{"after a conflict", holding, 2, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			read := write(t, writer(), controlPlane(t, namespace(t)), condition(metav1.ConditionTrue, "before", earlier))
			progressing := metav1.Condition{Type: lodiav1alpha1.ConditionProgressing, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonReconciling, ObservedGeneration: 1}
			if _, err := statuswrite.Write(t.Context(), statuswrite.Writer{Client: k8s, Manager: "lodia/other"}, read, func(next *lodiav1alpha1.ControlPlane) {
				meta.SetStatusCondition(&next.Status.Conditions, progressing)
				next.Status.Target = &lodiav1alpha1.Target{Version: "v1.38.0"}
			}); err != nil {
				t.Fatal(err)
			}
			var n traffic
			write(t, n.writer(c.cache(read)), read, condition(metav1.ConditionTrue, "after", later))
			n.were(t, c.patches, c.reads)
			got := stored(t, read)
			if got.Status.Target == nil || got.Status.Target.Version != "v1.38.0" || !meta.IsStatusConditionTrue(got.Status.Conditions, lodiav1alpha1.ConditionProgressing) {
				t.Errorf("the other controller's part became %+v", got.Status)
			}
			if after := ready(got); after.Message != "after" || !after.LastTransitionTime.Equal(&earlier) {
				t.Errorf("Ready is %+v, want the message after since %s", after, earlier)
			}
			for _, m := range got.ManagedFields {
				if m.Subresource != "status" {
					continue
				}
				if others := strings.Contains(m.FieldsV1.String(), lodiav1alpha1.ConditionProgressing); others != (m.Manager == "lodia/other") {
					t.Errorf("%s owns %s", m.Manager, m.FieldsV1)
				}
			}
		})
	}
}

func comesBack(t *testing.T, err error) {
	t.Helper()
	result := ctrl.Result{RequeueAfter: time.Hour}
	if consistency.ComeBack(&result, &err); err != nil || result.RequeueAfter != consistency.Stale {
		t.Errorf("the pass ends with %+v, %v, want it back after %s", result, err, consistency.Stale)
	}
}

func TestAWriteOverWhatSomebodyHasChangedSinceTheReadIsAConflictAndSendsNothing(t *testing.T) {
	for _, c := range []struct {
		name        string
		before      []metav1.Condition
		theirs, own func(*lodiav1alpha1.ControlPlane)
	}{
		{"a condition", []metav1.Condition{condition(metav1.ConditionTrue, "before", earlier)}, set(condition(metav1.ConditionFalse, "theirs", later)), set(condition(metav1.ConditionTrue, "from the read", later))},
		{"a condition that the read lacks", nil, set(condition(metav1.ConditionFalse, "theirs", later)), set(condition(metav1.ConditionTrue, "from the read", later))},
		{"a field", nil, func(next *lodiav1alpha1.ControlPlane) {
			next.Status.Target = &lodiav1alpha1.Target{Version: "v1.38.1"}
		}, func(next *lodiav1alpha1.ControlPlane) {
			next.Status.Target = &lodiav1alpha1.Target{Version: "v1.38.0"}
		}},
	} {
		for _, lags := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, the cache behind it: %t", c.name, lags), func(t *testing.T) {
				read := write(t, writer(), kept(t, controlPlane(t, namespace(t))), c.before...)
				theirs, err := statuswrite.Write(t.Context(), writer(), read, c.theirs)
				if err != nil {
					t.Fatal(err)
				}
				var n traffic
				var writes consistency.Writes
				w, sent, live := n.writer(k8s), 0, 0
				if lags {
					w, sent, live = n.writer(holding(read)), 1, 1
				}
				w.Writes = &writes
				if _, err = statuswrite.Write(t.Context(), w, read, c.own); !apierrors.IsConflict(err) {
					t.Errorf("error %v, want a conflict", err)
				}
				comesBack(t, err)
				if got := stored(t, read); got.ResourceVersion != theirs.ResourceVersion {
					t.Errorf("the status became %+v", got.Status)
				}
				for cached, want := range map[*lodiav1alpha1.ControlPlane]bool{read: false, theirs: true} {
					if usable, err := writes.Usable(t.Context(), n.reader(), cached); err != nil || usable != want {
						t.Errorf("a cached copy at %s gave %t, %v, want %t: theirs is %s", cached.ResourceVersion, usable, err, want, theirs.ResourceVersion)
					}
				}
				n.were(t, sent, live)
			})
		}
	}
}

func TestAfterAConflictTheTransitionIsThatOfTheLiveCopy(t *testing.T) {
	read := write(t, writer(), controlPlane(t, namespace(t)), condition(metav1.ConditionFalse, "before", earlier))
	between := metav1.Date(2026, 11, 3, 6, 0, 0, 0, time.UTC)
	write(t, writer(), read, condition(metav1.ConditionTrue, "after", between))

	var n traffic
	var r recorder
	w := n.writer(holding(read))
	w.Events = &r
	if _, err := statuswrite.Write(t.Context(), w, read, func(next *lodiav1alpha1.ControlPlane) {
		set(condition(metav1.ConditionTrue, "after", later))(next)
		next.Status.ObservedGeneration = new(int64(1))
	}); err != nil {
		t.Fatal(err)
	}
	n.were(t, 2, 1)
	got := stored(t, read)
	if c := ready(got); ptr.Deref(got.Status.ObservedGeneration, 0) != 1 || !c.LastTransitionTime.Equal(&between) {
		t.Errorf("observedGeneration %d and Ready %+v, want 1 and a transition at %s", ptr.Deref(got.Status.ObservedGeneration, 0), c, between)
	}
	if len(r.events) != 0 {
		t.Errorf("recorded %+v for a transition that the live copy already held", r.events)
	}
}

func TestAConflictIsReturnedAfterTheOnlyTryOrTheSecond(t *testing.T) {
	contended := interceptor.NewClient(k8s, interceptor.Funcs{SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
		current := &lodiav1alpha1.ControlPlane{}
		if err := k8s.Get(ctx, client.ObjectKeyFromObject(obj), current); err != nil {
			return err
		}
		current.Annotations = map[string]string{"test.lodia.io/edited-over": current.ResourceVersion}
		if err := k8s.Update(ctx, current); err != nil {
			return err
		}
		return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
	}})
	for _, c := range []struct {
		name           string
		reader         bool
		patches, reads int
	}{
		{"with a Reader", true, 2, 1},
		{"without a Reader", false, 1, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp := controlPlane(t, namespace(t))
			var n traffic
			w := n.writer(contended)
			if !c.reader {
				w.Reader = nil
			}
			_, err := statuswrite.Write(t.Context(), w, cp, set(condition(metav1.ConditionTrue, "decided from the read", earlier)))
			if !apierrors.IsConflict(err) {
				t.Fatalf("error %v, want a conflict", err)
			}
			n.were(t, c.patches, c.reads)
			if got := stored(t, cp); len(got.Status.Conditions) != 0 {
				t.Errorf("the status became %+v", got.Status)
			}
			comesBack(t, err)
		})
	}
}

func TestAPassThatUsedItsWholeDeadlineStillWrites(t *testing.T) {
	cp := controlPlane(t, namespace(t))
	ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	var deadline time.Time
	w := writer()
	w.Client = interceptor.NewClient(k8s, interceptor.Funcs{SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
		deadline, _ = ctx.Deadline()
		return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
	}})
	if _, err := statuswrite.Write(ctx, w, cp, set(condition(metav1.ConditionFalse, "why the pass ended", earlier))); err != nil {
		t.Fatal(err)
	}
	if c := ready(stored(t, cp)); c.Message != "why the pass ended" {
		t.Errorf("Ready is %+v", c)
	}
	if left := time.Until(deadline); left <= 0 || left > 10*time.Second {
		t.Errorf("the write had %s left, want its own 10 s", left)
	}
}

func TestACancelledPassWritesNothingAndReturnsItsError(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	cp := controlPlane(t, namespace(t))
	var n traffic
	for name, c := range map[string]metav1.Condition{
		"a change":  condition(metav1.ConditionFalse, "only the cancellation", earlier),
		"no change": {},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := statuswrite.Write(ctx, n.writer(k8s), cp, func(next *lodiav1alpha1.ControlPlane) {
				if c.Type != "" {
					set(c)(next)
				}
			}); !errors.Is(err, context.Canceled) {
				t.Errorf("the write returned %v, want the cancellation", err)
			}
			n.were(t, 0, 0)
		})
	}
}

func kept(t *testing.T, cp *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	t.Helper()
	cp.Finalizers = []string{"test.lodia.io/keep"}
	if err := k8s.Update(t.Context(), cp); err != nil {
		t.Fatal(err)
	}
	return cp
}

func TestAWriteIsRecordedAtTheVersionItLeft(t *testing.T) {
	before := kept(t, controlPlane(t, namespace(t)))
	var writes consistency.Writes
	w := writer()
	w.Writes = &writes
	written := write(t, w, before, condition(metav1.ConditionTrue, "written", earlier))
	var n traffic
	if usable, err := writes.Usable(t.Context(), n.reader(), before); err != nil || usable {
		t.Errorf("a cached copy from before the write gave %t, %v, want false", usable, err)
	}
	if usable, err := writes.Usable(t.Context(), n.reader(), written); err != nil || !usable {
		t.Errorf("a cached copy that holds the write gave %t, %v, want true", usable, err)
	}
	n.were(t, 0, 0)
}

func TestAWriteThatMayHaveLandedDropsTheRecord(t *testing.T) {
	var writes consistency.Writes
	w := writer()
	w.Writes = &writes
	recorded := write(t, w, kept(t, controlPlane(t, namespace(t))), condition(metav1.ConditionTrue, "recorded", earlier))
	w.Client = interceptor.NewClient(k8s, interceptor.Funcs{SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
		if err := c.SubResource(subResource).Patch(ctx, obj, patch, opts...); err != nil {
			return err
		}
		return apierrors.NewServiceUnavailable("the answer was lost")
	}})
	if _, err := statuswrite.Write(t.Context(), w, recorded, set(condition(metav1.ConditionTrue, "landed", earlier))); !apierrors.IsServiceUnavailable(err) {
		t.Fatalf("error %v, want ServiceUnavailable", err)
	}
	var n traffic
	if usable, err := writes.Usable(t.Context(), n.reader(), recorded); err != nil || usable {
		t.Errorf("a cached copy from before a write that landed gave %t, %v, want false", usable, err)
	}
	n.were(t, 0, 1)
	if usable, err := writes.Usable(t.Context(), n.reader(), stored(t, recorded)); err != nil || !usable {
		t.Errorf("a cached copy that holds the write that landed gave %t, %v, want true", usable, err)
	}
	n.were(t, 0, 1)
}

func TestAWriteThatConflictedOnAnEditSinceItsReadWaitsForALaterVersion(t *testing.T) {
	read := kept(t, controlPlane(t, namespace(t)))
	edited := read.DeepCopy()
	edited.Spec.Version = "v1.38.1"
	if err := k8s.Update(t.Context(), edited); err != nil {
		t.Fatal(err)
	}
	var writes consistency.Writes
	w := statuswrite.Writer{Client: k8s, Manager: manager, Writes: &writes}
	decided := condition(metav1.ConditionTrue, "decided from the read", earlier)
	if _, err := statuswrite.Write(t.Context(), w, read, set(decided)); !apierrors.IsConflict(err) {
		t.Fatalf("error %v, want a conflict", err)
	}
	var n traffic
	if usable, err := writes.Usable(t.Context(), n.reader(), read); err != nil || usable {
		t.Errorf("a cached copy at the version the write conflicted on gave %t, %v, want false", usable, err)
	}
	if usable, err := writes.Usable(t.Context(), n.reader(), edited); err != nil || !usable {
		t.Errorf("a cached copy at a later version gave %t, %v, want true", usable, err)
	}
	n.were(t, 0, 0)
	if got := write(t, w, edited, decided); ready(got).Message != decided.Message {
		t.Errorf("Ready is %+v after a pass on the edit", ready(got))
	}
}

func TestAMessageOfAnyRunesIsStoredAsJSONCarriesItAndTheSamePassAgainSendsNothing(t *testing.T) {
	cp := controlPlane(t, namespace(t))
	said := condition(metav1.ConditionFalse, "upstream said \u0001\u007f\u0085\ufffe\uffff and \xff beside é and 😀", earlier)
	write(t, writer(), cp, said)
	got := stored(t, cp)
	if want := strings.ToValidUTF8(said.Message, "\ufffd"); ready(got).Message != want {
		t.Errorf("Ready's message is %q, want %q", ready(got).Message, want)
	}
	var n traffic
	write(t, n.writer(k8s), got, said)
	n.were(t, 0, 0)
}

func TestAMessagePastTheAPIsBoundIsCutBetweenRunesAndTheSamePassAgainSendsNothing(t *testing.T) {
	const bound = 32768
	for _, c := range []struct {
		name, message, want string
	}{
		{"at the bound", strings.Repeat("é", bound), strings.Repeat("é", bound)},
		{"past the bound", strings.Repeat("é", bound+1), strings.Repeat("é", bound)},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp := controlPlane(t, namespace(t))
			long := condition(metav1.ConditionFalse, c.message, earlier)
			write(t, writer(), cp, long)
			got := stored(t, cp)
			if message := ready(got).Message; message != c.want {
				t.Fatalf("Ready's message holds %d characters, want %d", utf8.RuneCountInString(message), utf8.RuneCountInString(c.want))
			}
			var n traffic
			write(t, n.writer(k8s), got, long)
			n.were(t, 0, 0)
		})
	}
}

func newBackup(t *testing.T, ns string) *lodiav1alpha1.Backup {
	t.Helper()
	backup := &lodiav1alpha1.Backup{
		ObjectMeta: metav1.ObjectMeta{Name: "b", Namespace: ns},
		Spec:       lodiav1alpha1.BackupSpec{ControlPlaneRef: lodiav1alpha1.LocalReference{Name: "dev"}},
	}
	if err := k8s.Create(t.Context(), backup); err != nil {
		t.Fatal(err)
	}
	return backup
}
