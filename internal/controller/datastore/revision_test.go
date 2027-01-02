// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clocktesting "k8s.io/utils/clock/testing"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/buildertest"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/controller/controlplane"
	engine "go.lodia.io/lodia/internal/etcd"
	"go.lodia.io/lodia/internal/etcd/etcdtest"
	"go.lodia.io/lodia/internal/testenv"
)

func older(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	version, err := strconv.ParseUint(cp.ResourceVersion, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	cp.ResourceVersion = strconv.FormatUint(version-1, 10)
}

func ahead(r *controlplane.Reconciler, by time.Duration, run func()) {
	own := r.Datastore.Clock
	r.Datastore.Clock = clocktesting.NewFakePassiveClock(time.Now().Add(by))
	run()
	r.Datastore.Clock = own
}

func passOf(t *testing.T, r reconcile.Reconciler, ns, name string) (ctrl.Result, error) {
	t.Helper()
	return r.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: name}})
}

func decide(t *testing.T, r *controlplane.Reconciler, ns, name string) error {
	t.Helper()
	var err error
	testenv.Eventually(t, func() error {
		var result ctrl.Result
		result, err = passOf(t, r, ns, name)
		if err == nil && result.RequeueAfter == consistency.Stale {
			return errors.New("another write came before the pass's")
		}
		return nil
	})
	return err
}

func mustPass(t *testing.T, r reconcile.Reconciler, ns, name string) ctrl.Result {
	t.Helper()
	result, err := passOf(t, r, ns, name)
	if err != nil {
		t.Fatalf("the pass of %s returned %v", name, err)
	}
	return result
}

func heldTenant(t *testing.T, ns, name, class string, edit func(*lodiav1alpha1.ControlPlane)) *appsv1.StatefulSet {
	t.Helper()
	leave(ns)
	cp := controlPlane(ns, name, class)
	if edit != nil {
		edit(cp)
	}
	create(t, cp)
	previous := operatorAt(k8s, previousRevision)
	buildertest.Decide(t, previous, cp)
	mustPass(t, previous, ns, name)
	serve(t, ns, name)
	mustPass(t, previous, ns, name)
	holdReleases(t, ns, name)
	etcd := getEtcd(t, ns, name)
	if records, err := engine.RecordsOf(etcd); err != nil || records.Formed == nil || engine.Revision(etcd) != previousRevision {
		t.Fatalf("the StatefulSet of the previous operator is annotated %v (%v)", etcd.Annotations, err)
	}
	return etcd
}

func holdReleases(t *testing.T, ns, name string) {
	t.Helper()
	cp := getControlPlane(t, ns, name)
	buildertest.TakeUp(t, k8s, cp, lodiav1alpha1.ConditionAddonsApplied)
	progressing := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionProgressing)
	buildertest.SetCondition(t, k8s, cp, progressing.Type, progressing.Status, progressing.Reason, progressing.Message)
}

func wasHeld(t *testing.T, ns, name, running string) {
	t.Helper()
	if target := getControlPlane(t, ns, name).Status.Target; target == nil || target.OperatorRevision == running {
		t.Fatalf("the pass of operator revision %s was not held: status.target is %+v", running, target)
	}
}

func managedBy(t *testing.T, obj client.Object, operation metav1.ManagedFieldsOperationType) []string {
	t.Helper()
	var paths []string
	var walk func(prefix string, fields map[string]any)
	walk = func(prefix string, fields map[string]any) {
		for key, value := range fields {
			if key == "." {
				continue
			}
			child, _ := value.(map[string]any)
			if len(child) == 0 || (len(child) == 1 && child["."] != nil) {
				paths = append(paths, prefix+key)
			}
			walk(prefix+key+" ", child)
		}
	}
	for _, entry := range obj.GetManagedFields() {
		if entry.Manager != contract.BuilderFieldManager || entry.Operation != operation || entry.FieldsV1 == nil {
			continue
		}
		fields := map[string]any{}
		if err := json.Unmarshal(entry.FieldsV1.GetRawBytes(), &fields); err != nil {
			t.Fatal(err)
		}
		walk("", fields)
	}
	slices.Sort(paths)
	return paths
}

func TestAHeldPassChangesNothingButTheCertificateReferences(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "held-copy"
	createClass(t, fullClass("held-copy"))
	heldTenant(t, ns, cp, "held-copy", func(cp *lodiav1alpha1.ControlPlane) {
		cp.Spec.HighAvailability = lodiav1alpha1.HighAvailability{FailureTolerance: "Node"}
	})

	editClass(t, "held-copy", func(class *lodiav1alpha1.DatastoreClass) {
		class.Spec.Etcd.QuotaBackendBytes = new(resource.MustParse("3Gi"))
		class.Spec.Placement.PriorityClassName = "another"
	})
	setHighAvailability(t, ns, cp, lodiav1alpha1.HighAvailability{})
	holdReleases(t, ns, cp)
	before := getEtcd(t, ns, cp)
	ownedBefore := managedBy(t, before, metav1.ManagedFieldsOperationApply)

	held := operatorAt(k8s, revision)
	mustPass(t, held, ns, cp)
	after := getEtcd(t, ns, cp)
	if !reflect.DeepEqual(after.Spec, before.Spec) {
		t.Errorf("a held pass changed the StatefulSet's spec from\n%+v\nto\n%+v", before.Spec, after.Spec)
	}
	if !reflect.DeepEqual(after.Annotations, before.Annotations) {
		t.Errorf("a held pass changed the StatefulSet's annotations from %v to %v", before.Annotations, after.Annotations)
	}
	owned := managedBy(t, after, metav1.ManagedFieldsOperationApply)
	for _, field := range ownedBefore {
		if !slices.Contains(owned, field) {
			t.Errorf("the copy took %s out of %s's apply", field, contract.BuilderFieldManager)
		}
	}
	for _, field := range owned {
		if !slices.Contains(ownedBefore, field) && (!strings.HasPrefix(field, "f:spec ") || strings.HasSuffix(field, "f:replicas")) {
			t.Errorf("the copy made %s's apply own %s, which another writes", contract.BuilderFieldManager, field)
		}
	}
	settled := after.ResourceVersion
	mustPass(t, held, ns, cp)
	if again := getEtcd(t, ns, cp); again.ResourceVersion != settled {
		t.Errorf("a held pass with no new certificate generation moved the StatefulSet from resourceVersion %s to %s", settled, again.ResourceVersion)
	}

	stale := getEtcd(t, ns, cp)
	renewed := loseCertificate(t, ns, cp)
	mustPass(t, held, ns, cp)
	rolled := getEtcd(t, ns, cp)
	if err := namesGeneration(renewed)(rolled); err != nil {
		t.Error(err)
	}
	if !reflect.DeepEqual(withoutCertificates(rolled), withoutCertificates(before)) {
		t.Errorf("a held pass on a new certificate generation changed more of the spec than the references:\n%+v\nwas\n%+v", withoutCertificates(rolled), withoutCertificates(before))
	}
	if !reflect.DeepEqual(rolled.Annotations, before.Annotations) {
		t.Errorf("a held pass on a new certificate generation changed the annotations from %v to %v", before.Annotations, rolled.Annotations)
	}

	current := getEtcd(t, ns, cp).ResourceVersion
	staleCache := interceptor.NewClient(k8s, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if etcd, ok := obj.(*appsv1.StatefulSet); ok {
				stale.DeepCopyInto(etcd)
				return nil
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	result, err := passOf(t, operatorAt(staleCache, revision), ns, cp)
	wantConflict(t, result, err)
	if got := getEtcd(t, ns, cp).ResourceVersion; got != current {
		t.Errorf("a held pass on a stale StatefulSet moved it from resourceVersion %s to %s", current, got)
	}

	grant(t, getControlPlane(t, ns, cp), revision)
	grantClass(t, ns, cp, "held-copy")
	mustPass(t, held, ns, cp)
	granted := getEtcd(t, ns, cp)
	if quota := engine.Quota(granted).String(); quota != "3Gi" || engine.Revision(granted) != revision {
		t.Errorf("the grant left quota %s and stamp %s, want the class's 3Gi and %s", quota, engine.Revision(granted), revision)
	}
}

func TestAHeldPassOverAGoneClassKeepsTheEtcd(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "held-class-gone"
	createClass(t, newClass(cp, "Retain"))
	before := heldTenant(t, ns, cp, cp, nil)
	if err := k8s.Delete(t.Context(), newClass(cp, "Retain")); err != nil {
		t.Fatal(err)
	}
	mustPass(t, operatorAt(k8s, revision), ns, cp)
	wasHeld(t, ns, cp, revision)
	if after := getEtcd(t, ns, cp); !reflect.DeepEqual(after.Spec, before.Spec) {
		t.Errorf("a held pass over a gone class changed the StatefulSet's spec from\n%+v\nto\n%+v", before.Spec, after.Spec)
	}
	if message := readyMessage(t, ns, cp); message != "StatefulSet "+cp+"-etcd has quorum, 1 of 1 members serving" {
		t.Errorf("a held pass over a gone class writes DatastoreReady %q", message)
	}
}

func TestAHeldPassCreatesAMissingEtcdFromTheFullRender(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "held-create"
	createClass(t, newClass("held-create", "Retain"))
	leave(ns)
	plane := controlPlane(ns, cp, "held-create")
	create(t, plane)
	buildertest.Decide(t, operatorAt(k8s, previousRevision), plane)
	holdReleases(t, ns, cp)
	mustPass(t, operatorAt(k8s, revision), ns, cp)
	wasHeld(t, ns, cp, revision)
	etcd := getEtcd(t, ns, cp)
	if engine.Revision(etcd) != revision || etcd.Annotations[lodiav1alpha1.DatastoreClassAnnotation] != "held-create" || engine.Quota(etcd).String() != "4Gi" || volume(etcd) != "16Gi" {
		t.Errorf("a held pass created a StatefulSet stamped %q, of class %q, quota %s, capacity %s; want the full render of class held-create, stamped %s",
			engine.Revision(etcd), etcd.Annotations[lodiav1alpha1.DatastoreClassAnnotation], engine.Quota(etcd).String(), volume(etcd), revision)
	}
	sameSpec(t, getPolicy(t, ns, cp).Spec, policySpec(cp))
}

func TestAHeldPassWritesTheNetworkPolicyOnlyWhenItIsMissing(t *testing.T) {
	t.Parallel()
	createClass(t, newClass("held-policy", "Retain"))
	ns := namespace(t)
	const cp, name = "held-policy", "held-policy-etcd"
	heldTenant(t, ns, cp, "held-policy", nil)
	held := operatorAt(k8s, revision)
	held.Datastore.Network.DNSPorts = []int32{5353}

	if err := k8s.Delete(t.Context(), waitPolicy(t, ns, cp, nil)); err != nil {
		t.Fatal(err)
	}
	mustPass(t, held, ns, cp)
	created := waitPolicy(t, ns, cp, nil)
	if !metav1.IsControlledBy(created, getControlPlane(t, ns, cp)) {
		t.Errorf("the NetworkPolicy a held pass created is owned by %+v", created.OwnerReferences)
	}

	edited := created.DeepCopy()
	edited.Spec.Egress = edited.Spec.Egress[:1]
	if err := k8s.Update(t.Context(), edited); err != nil {
		t.Fatal(err)
	}
	mustPass(t, held, ns, cp)
	if got := waitPolicy(t, ns, cp, nil); got.ResourceVersion != edited.ResourceVersion || len(got.Spec.Egress) != 1 {
		t.Errorf("a held pass wrote the NetworkPolicy that exists: resourceVersion %s, was %s, %d egress rules", got.ResourceVersion, edited.ResourceVersion, len(got.Spec.Egress))
	}

	if err := k8s.Delete(t.Context(), waitPolicy(t, ns, cp, nil)); err != nil {
		t.Fatal(err)
	}
	foreign := &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "Deployment", Name: "someone", UID: "5e1f7c3a-0000-4000-8000-0000000000aa", Controller: new(true)}}},
		Spec:       networkingv1.NetworkPolicySpec{PodSelector: metav1.LabelSelector{}},
	}
	create(t, foreign)
	mustPass(t, held, ns, cp)
	ready := meta.FindStatusCondition(getControlPlane(t, ns, cp).Status.Conditions, lodiav1alpha1.ConditionDatastoreReady)
	if ready.Reason != lodiav1alpha1.ReasonObjectsControlledElsewhere || !strings.Contains(ready.Message, "NetworkPolicy "+name+" is controlled by Deployment someone") {
		t.Errorf("a held pass over another owner's NetworkPolicy reports %s %q", ready.Reason, ready.Message)
	}
	if got := waitPolicy(t, ns, cp, nil); got.ResourceVersion != foreign.ResourceVersion {
		t.Errorf("a held pass wrote another owner's NetworkPolicy")
	}
}

func TestAWebhookThatHangsOnTheNetworkPoliciesLeavesTheEtcdItsTime(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "hung-policies"
	createClass(t, newClass(cp, "Retain"))
	heldTenant(t, ns, cp, cp, nil)
	grant(t, getControlPlane(t, ns, cp), revision)
	ctx, end := context.WithCancel(t.Context())
	defer end()
	hanging := interceptor.NewClient(k8s, interceptor.Funcs{Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
		if o, ok := obj.(client.Object); ok && o.GetObjectKind().GroupVersionKind().Kind == "NetworkPolicy" && strings.HasPrefix(o.GetName(), cp+"-etcd") {
			end()
			return ctx.Err()
		}
		return c.Apply(ctx, obj, opts...)
	}})
	if _, err := operatorAt(hanging, revision).Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: cp}}); !errors.Is(err, context.Canceled) {
		t.Fatalf("a pass whose time ends on a NetworkPolicy returned %v, want that", err)
	}
	if etcd := getEtcd(t, ns, cp); engine.Revision(etcd) != revision {
		t.Errorf("a pass whose time ends on a NetworkPolicy leaves the StatefulSet stamped %s, want %s", engine.Revision(etcd), revision)
	}
}

func TestAReleaseHasRunWholeOnceTheEtcdHasRolledOut(t *testing.T) {
	t.Parallel()
	cp := ran(t)
	ns, name := cp.Namespace, cp.Name
	reports := func(t *testing.T, want string) {
		t.Helper()
		if got := getControlPlane(t, ns, name).Status.OperatorRevision; got != want {
			t.Errorf("status.operatorRevision is %q, want %q", got, want)
		}
	}
	reports(t, revision)
	grant(t, cp, nextRevision)
	buildertest.SetAddons(t, k8s, cp, cp.Spec.Version, nextRevision)
	r := operatorAt(k8s, nextRevision)
	keeps := func(t *testing.T) {
		t.Helper()
		mustPass(t, r, ns, name)
		reports(t, "")
	}

	mustPass(t, r, ns, name)
	buildertest.RollOut(t, k8s, cp)
	t.Run("the StatefulSet has not observed its generation", func(t *testing.T) {
		setStatefulSetStatus(t, ns, name, func(s *appsv1.StatefulSetStatus) { s.ObservedGeneration-- })
		keeps(t)
	})
	t.Run("a member is not updated", func(t *testing.T) {
		setStatefulSetStatus(t, ns, name, func(s *appsv1.StatefulSetStatus) { s.UpdatedReplicas = 0 })
		keeps(t)
	})
	serve(t, ns, name)
	mustPass(t, r, ns, name)
	reports(t, nextRevision)
}

func TestAHeldPassAtANewGenerationReportsTheQuorumAtTheGenerationItDescribes(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "held-generation"
	createClass(t, newClass("held-generation", "Retain"))
	heldTenant(t, ns, cp, "held-generation", nil)
	r := operatorAt(k8s, revision)
	mustPass(t, r, ns, cp)
	setHighAvailability(t, ns, cp, lodiav1alpha1.HighAvailability{FailureTolerance: "Node"})
	holdReleases(t, ns, cp)
	generation := getControlPlane(t, ns, cp).Generation

	check := func(status metav1.ConditionStatus, reason, message string) {
		t.Helper()
		c := meta.FindStatusCondition(getControlPlane(t, ns, cp).Status.Conditions, lodiav1alpha1.ConditionDatastoreReady)
		if c == nil || c.Status != status || c.Reason != reason || !strings.Contains(c.Message, message) || c.ObservedGeneration != 1 {
			t.Errorf("DatastoreReady is %+v, want %s %s with %q at generation 1 while the ControlPlane is at %d", c, status, reason, message, generation)
		}
	}
	serve(t, ns, cp, etcdtest.Down(0))
	mustPass(t, r, ns, cp)
	check(metav1.ConditionFalse, lodiav1alpha1.ReasonQuorumLost, "StatefulSet "+cp+"-etcd has 0 of 1 members serving")
	if wanted, err := engine.WantedMembers(getEtcd(t, ns, cp)); err != nil || wanted != 1 {
		t.Errorf("a held pass asks for %d members (%v)", wanted, err)
	}

	serve(t, ns, cp)
	mustPass(t, r, ns, cp)
	check(metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "StatefulSet "+cp+"-etcd has quorum, 1 of 1 members serving")

	grant(t, getControlPlane(t, ns, cp), revision)
	mustPass(t, r, ns, cp)
	atGeneration := func(after string) {
		t.Helper()
		if c := meta.FindStatusCondition(getControlPlane(t, ns, cp).Status.Conditions, lodiav1alpha1.ConditionDatastoreReady); c.ObservedGeneration != generation {
			t.Errorf("%s DatastoreReady is at generation %d, want %d", after, c.ObservedGeneration, generation)
		}
	}
	atGeneration("after the grant")

	stale := interceptor.NewClient(k8s, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if err := c.Get(ctx, key, obj, opts...); err != nil {
				return err
			}
			if plane, ok := obj.(*lodiav1alpha1.ControlPlane); ok {
				meta.FindStatusCondition(plane.Status.Conditions, lodiav1alpha1.ConditionDatastoreReady).ObservedGeneration = 1
				older(t, plane)
			}
			return nil
		},
	})
	serve(t, ns, cp, etcdtest.Down(0))
	held := operatorAt(stale, nextRevision)
	if result := mustPass(t, held, ns, cp); result.RequeueAfter != consistency.Stale {
		t.Errorf("a held pass on a cache that lags the last write requeues after %s, want %s", result.RequeueAfter, consistency.Stale)
	}
	atGeneration("after a held pass on a cache that lags the last write,")
	held.Client = k8s
	mustPass(t, buildertest.Drive(held), ns, cp)
	if ready := meta.FindStatusCondition(getControlPlane(t, ns, cp).Status.Conditions, lodiav1alpha1.ConditionDatastoreReady); ready.Reason != lodiav1alpha1.ReasonQuorumLost {
		t.Errorf("a held pass once the cache holds the last write left DatastoreReady %s %q", ready.Reason, ready.Message)
	}
	atGeneration("after a held pass once the cache holds the last write,")
}

func refuseAnnotated(t *testing.T, ns, key, value string) *refusal {
	t.Helper()
	rule := admissionregistrationv1.Rule{APIGroups: []string{appsv1.GroupName}, APIVersions: []string{"v1"}, Resources: []string{"statefulsets"}}
	return refuseUnless(t, ns, "refuse-an-annotation-in-"+ns, rule, "object.metadata.namespace != '"+ns+"' || !has(object.metadata.annotations) || !('"+key+"' in object.metadata.annotations) || object.metadata.annotations['"+key+"'] != '"+value+"'", func() client.Object {
		probe := plainSet(ns, "probe")
		probe.Annotations = map[string]string{key: value}
		return probe
	})
}

func expectRefused(t *testing.T, ns, name, message string, generation int64) {
	t.Helper()
	c := meta.FindStatusCondition(getControlPlane(t, ns, name).Status.Conditions, lodiav1alpha1.ConditionDatastoreReady)
	if c == nil || c.Status != metav1.ConditionTrue || c.Reason != lodiav1alpha1.ReasonRefused || c.Message != message || c.ObservedGeneration != generation {
		t.Fatalf("DatastoreReady is %+v, want True %s %q at generation %d", c, lodiav1alpha1.ReasonRefused, message, generation)
	}
}

func heldRefused(t *testing.T, held *controlplane.Reconciler, ns, name, message string, generation int64) {
	t.Helper()
	for range 2 {
		if _, err := passOf(t, held, ns, name); !apistatus.Refused(err) {
			t.Fatalf("a held pass whose dry run is refused returned %v, want the refusal", err)
		}
		expectRefused(t, ns, name, message, generation)
	}
}

func TestAHeldPassTriesARefusedPolicyUpdateUntilItsCauseIsGone(t *testing.T) {
	t.Parallel()
	createClass(t, newClass("walling-held", "Retain"))
	ns := namespace(t)
	const name, refusedPolicy = "walled-held", "walled-held-etcd"
	const quorum = "StatefulSet walled-held-etcd has quorum, 1 of 1 members serving"
	heldTenant(t, ns, name, "walling-held", nil)
	policy := waitPolicy(t, ns, name, nil)
	refused := refusePolicy(t, ns, refusedPolicy)
	granted, held := operatorAt(k8s, previousRevision), operatorAt(k8s, revision)
	if _, err := passOf(t, granted, ns, name); !apistatus.Refused(err) {
		t.Fatalf("a granted pass over a refused update of the policy returned %v", err)
	}
	described := getControlPlane(t, ns, name).Generation
	expectRefused(t, ns, name, quorum+"; the API server refuses NetworkPolicy "+refusedPolicy+": "+refused.of(refusedPolicy), described)
	heldRefused(t, held, ns, name, quorum+"; a dry run shows that the API server would refuse the next write of NetworkPolicy "+refusedPolicy+": "+refused.of(refusedPolicy), described)

	refused.lift(t)
	testenv.Eventually(t, func() error {
		if _, err := passOf(t, held, ns, name); err != nil {
			return err
		}
		if c := meta.FindStatusCondition(getControlPlane(t, ns, name).Status.Conditions, lodiav1alpha1.ConditionDatastoreReady); c.Reason != lodiav1alpha1.ReasonReady || c.Message != quorum || c.ObservedGeneration != described {
			return fmt.Errorf("DatastoreReady is %+v, want True Ready %q at generation %d", c, quorum, described)
		}
		return nil
	})
	if after := waitPolicy(t, ns, name, nil); after.ResourceVersion != policy.ResourceVersion {
		t.Errorf("a held pass wrote the NetworkPolicy: resourceVersion %s, then %s", policy.ResourceVersion, after.ResourceVersion)
	}
}

func TestAHeldPassMeetsARefusedCreateOfThePolicy(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const name = "walled-create"
	createClass(t, newClass("walling-create", "Retain"))
	heldTenant(t, ns, name, "walling-create", nil)
	waitPolicy(t, ns, name, nil)
	refused := refusePolicy(t, ns, name+"-etcd")
	if err := k8s.Delete(t.Context(), &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name + "-etcd"}}); err != nil {
		t.Fatal(err)
	}
	described := getControlPlane(t, ns, name).Generation
	held := operatorAt(k8s, revision)
	testenv.Eventually(t, func() error {
		if _, err := passOf(t, held, ns, name); !apistatus.Refused(err) {
			return fmt.Errorf("a held pass that creates the policy returned %w, want the refusal", err)
		}
		return nil
	})
	wasHeld(t, ns, name, revision)
	expectRefused(t, ns, name, "StatefulSet walled-create-etcd has quorum, 1 of 1 members serving; the API server refuses NetworkPolicy walled-create-etcd: "+refused.of("walled-create-etcd"), described)
}

func TestAHeldPassTriesTheEtcdsRender(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const name, class = "rendered-held", "rendering-held"
	const quorum = "StatefulSet rendered-held-etcd has quorum, 1 of 1 members serving"
	createClass(t, newClass(class, "Retain"))
	heldTenant(t, ns, name, class, nil)
	editClass(t, class, quota("3Gi"))
	grantClass(t, ns, name, class)
	refused := refuseAnnotated(t, ns, lodiav1alpha1.DatastoreClassGenerationAnnotation, "2")
	granted, held := operatorAt(k8s, previousRevision), operatorAt(k8s, revision)
	if _, err := passOf(t, granted, ns, name); !apistatus.Refused(err) {
		t.Fatalf("a granted pass over a refused render returned %v", err)
	}
	described := getControlPlane(t, ns, name).Generation
	expectRefused(t, ns, name, quorum+"; the API server refuses StatefulSet rendered-held-etcd on certificate generation 1 with the fields of DatastoreClass rendering-held generation 2: "+refused.of("rendered-held-etcd"), described)
	heldRefused(t, held, ns, name, quorum+"; a dry run shows that the API server would refuse the next write of StatefulSet rendered-held-etcd on certificate generation 1 with the fields of DatastoreClass rendering-held generation 2: "+refused.of("rendered-held-etcd"), described)
	renewCertificates(t, ns, name)
	refused = refuseEtcds(t, ns)
	heldRefused(t, held, ns, name, quorum+"; the API server refuses StatefulSet rendered-held-etcd on certificate generation 2, the rest of its spec as stored: "+refused.of("rendered-held-etcd"), described)
	if _, err := passOf(t, granted, ns, name); !apistatus.Refused(err) {
		t.Errorf("the granted revision's pass returned %v, want the refusal again", err)
	}
	waitConditionAt(t, ns, name, described, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, quorum+"; the API server refuses StatefulSet rendered-held-etcd on certificate generation 2 with the fields of DatastoreClass rendering-held generation 2: ")
}

func TestAHeldPassMeetsARefusalOfItsCopyUntilTheCopyIsApplied(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const name = "copied-held"
	const quorum = "StatefulSet copied-held-etcd has quorum, 1 of 1 members serving"
	createClass(t, newClass("copying-held", "Retain"))
	heldTenant(t, ns, name, "copying-held", nil)
	renewCertificates(t, ns, name)
	refused := refuseEtcds(t, ns)
	held := operatorAt(k8s, revision)
	if _, err := passOf(t, held, ns, name); !apistatus.Refused(err) {
		t.Fatalf("a held pass whose copy is refused returned %v", err)
	}
	described := getControlPlane(t, ns, name).Generation
	expectRefused(t, ns, name, quorum+"; the API server refuses StatefulSet copied-held-etcd on certificate generation 2, the rest of its spec as stored: "+refused.of("copied-held-etcd"), described)
	refused.lift(t)
	testenv.Eventually(t, func() error {
		if _, err := passOf(t, held, ns, name); err != nil {
			return err
		}
		if c := meta.FindStatusCondition(getControlPlane(t, ns, name).Status.Conditions, lodiav1alpha1.ConditionDatastoreReady); c == nil || c.Reason != lodiav1alpha1.ReasonReady {
			return fmt.Errorf("DatastoreReady is %+v, want the refusal ended", c)
		}
		return nil
	})
}
