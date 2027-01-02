// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore_test

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/buildertest"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/controller/controlplane"
	engine "go.lodia.io/lodia/internal/etcd"
	"go.lodia.io/lodia/internal/etcd/etcdtest"
	"go.lodia.io/lodia/internal/testenv"
)

func decidedTenant(t *testing.T, ns, name, class string, edits ...func(*lodiav1alpha1.ControlPlane)) *controlplane.Reconciler {
	t.Helper()
	leave(ns)
	cp := controlPlane(ns, name, class)
	for _, edit := range edits {
		edit(cp)
	}
	create(t, cp)
	r := operatorAt(k8s, revision)
	buildertest.Decide(t, r, cp)
	return r
}

func classTenant(t *testing.T, ns, name, class string, edits ...func(*lodiav1alpha1.ControlPlane)) *controlplane.Reconciler {
	t.Helper()
	r := decidedTenant(t, ns, name, class, edits...)
	mustPass(t, r, ns, name)
	serve(t, ns, name)
	mustPass(t, r, ns, name)
	return r
}

func appliedClass(t *testing.T, ns, cp, quota, generation string) *appsv1.StatefulSet {
	t.Helper()
	etcd := getEtcd(t, ns, cp)
	if got, recorded := engine.Quota(etcd).String(), etcd.Annotations[lodiav1alpha1.DatastoreClassGenerationAnnotation]; got != quota || recorded != generation {
		t.Errorf("the StatefulSet has quota %s of class generation %s, want %s of generation %s", got, recorded, quota, generation)
	}
	return etcd
}

func runsClass(t *testing.T, ns, cp, quota, generation string) {
	t.Helper()
	want := engine.RecordedClass(appliedClass(t, ns, cp, quota, generation))
	if got := getControlPlane(t, ns, cp).Status.Datastore.ClassRef; got != want || want.UID == "" {
		t.Errorf("status.datastore.classRef is %+v, want %+v", got, want)
	}
}

func rollOut(t *testing.T, r *controlplane.Reconciler, ns, cp string) {
	t.Helper()
	serve(t, ns, cp)
	mustPass(t, r, ns, cp)
}

func classAt(t *testing.T, name string, g int64) *lodiav1alpha1.DatastoreClassGeneration {
	t.Helper()
	class := &lodiav1alpha1.DatastoreClass{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Name: name}, class); err != nil {
		t.Fatal(err)
	}
	return &lodiav1alpha1.DatastoreClassGeneration{UID: class.UID, Generation: g}
}

func quota(q string) func(*lodiav1alpha1.DatastoreClass) {
	return func(class *lodiav1alpha1.DatastoreClass) {
		if class.Spec.Etcd == nil {
			class.Spec.Etcd = &lodiav1alpha1.EtcdSettings{}
		}
		class.Spec.Etcd.QuotaBackendBytes = new(resource.MustParse(q))
	}
}

func readyMessage(t *testing.T, ns, cp string) string {
	t.Helper()
	return trueWith(t, ns, cp, lodiav1alpha1.ReasonReady)
}

func trueWith(t *testing.T, ns, cp, reason string) string {
	t.Helper()
	c := meta.FindStatusCondition(getControlPlane(t, ns, cp).Status.Conditions, lodiav1alpha1.ConditionDatastoreReady)
	if c == nil || c.Status != metav1.ConditionTrue || c.Reason != reason {
		t.Fatalf("DatastoreReady is %+v, want True, %s", c, reason)
	}
	return c.Message
}

func TestAClassEditWaitsUntilItsGenerationIsGranted(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name, quota string
		class       func(name string) *lodiav1alpha1.DatastoreClass
	}{
		{"with a backup store", "2Gi", fullClass},
		{"without a backup store", "4Gi", func(name string) *lodiav1alpha1.DatastoreClass { return newClass(name, "Retain") }},
	} {
		t.Run(c.name, func(t *testing.T) {
			ns := namespace(t)
			cp := "waits-" + strings.Fields(c.name)[0]
			createClass(t, c.class(cp))
			r := classTenant(t, ns, cp, cp)
			runsClass(t, ns, cp, c.quota, "1")
			waits := func(generation string) string {
				return "DatastoreClass " + cp + " generation " + generation + " is not applied yet: Progressing says what it waits for"
			}
			if message := readyMessage(t, ns, cp); strings.Contains(message, "is not applied yet") {
				t.Errorf("a new StatefulSet notes %q", message)
			}

			editClass(t, cp, quota("3Gi"))
			mustPass(t, r, ns, cp)
			runsClass(t, ns, cp, c.quota, "1")
			if message := readyMessage(t, ns, cp); !strings.HasSuffix(message, "; "+waits("2")) {
				t.Errorf("DatastoreReady says %q, want it to end with %q", message, waits("2"))
			}

			renewed := renewCertificates(t, ns, cp)
			mustPass(t, r, ns, cp)
			waitEtcd(t, ns, cp, namesGeneration(renewed))
			runsClass(t, ns, cp, c.quota, "1")

			applyTarget(t, getControlPlane(t, ns, cp), "v1.38.1", revision, classAt(t, cp, 1))
			mustPass(t, r, ns, cp)
			runsClass(t, ns, cp, c.quota, "1")

			editClass(t, cp, quota("1Gi"))
			mustPass(t, r, ns, cp)
			runsClass(t, ns, cp, c.quota, "1")
			if message := readyMessage(t, ns, cp); !strings.HasSuffix(message, "; "+waits("3")) {
				t.Errorf("DatastoreReady says %q, want it to end with %q", message, waits("3"))
			}

			grantClass(t, ns, cp, cp)
			mustPass(t, r, ns, cp)
			rollOut(t, r, ns, cp)
			runsClass(t, ns, cp, "1Gi", "3")
			if message := readyMessage(t, ns, cp); strings.Contains(message, "is not applied yet") {
				t.Errorf("a granted class still notes %q", message)
			}
		})
	}
}

func TestAGrantedClassEditThatEmptiesAnObjectOfTheEtcdRemovesIt(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "emptied-resources"
	class := newClass(cp, "Retain")
	class.Spec.Etcd = &lodiav1alpha1.EtcdSettings{Resources: &lodiav1alpha1.Resources{
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("30m")},
		Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("2Gi")},
	}}
	createClass(t, class)
	r := withoutEtcdDefaults(classTenant(t, ns, cp, cp))
	has := func() (resources, limit bool) {
		etcd := getEtcd(t, ns, cp)
		own := engine.Resources(etcd)
		return len(own.Requests)+len(own.Limits) > 0, slices.ContainsFunc(etcd.Spec.Template.Spec.Containers[0].Env, func(e corev1.EnvVar) bool { return e.Name == "GOMEMLIMIT" })
	}
	if resources, limit := has(); !resources || !limit {
		t.Fatalf("the StatefulSet of the class's first generation has resources: %t, and GOMEMLIMIT: %t, want both", resources, limit)
	}

	editClass(t, cp, func(class *lodiav1alpha1.DatastoreClass) { class.Spec.Etcd.Resources = &lodiav1alpha1.Resources{} })
	grantClass(t, ns, cp, cp)
	mustPass(t, r, ns, cp)
	rollOut(t, r, ns, cp)
	runsClass(t, ns, cp, "4Gi", "2")
	readyMessage(t, ns, cp)
	if resources, limit := has(); resources || limit {
		t.Errorf("the StatefulSet of the granted edit keeps its resources: %t, and GOMEMLIMIT: %t, want neither", resources, limit)
	}
}

func withoutEtcdDefaults(r *controlplane.Reconciler) *controlplane.Reconciler {
	r.Datastore.Resources = maps.Clone(defaultResources)
	r.Datastore.Resources[contract.EtcdResources] = lodiav1alpha1.Resources{}
	return r
}

func classOf(name, quotaBytes string) *lodiav1alpha1.DatastoreClass {
	class := newClass(name, "Retain")
	quota(quotaBytes)(class)
	return class
}

func deleteClass(t *testing.T, name string) {
	t.Helper()
	if err := k8s.Delete(t.Context(), newClass(name, "Retain")); err != nil {
		t.Fatal(err)
	}
}

func recordsUID(t *testing.T, ns, cp string, class *lodiav1alpha1.DatastoreClass) {
	t.Helper()
	if got := getEtcd(t, ns, cp).Annotations[lodiav1alpha1.DatastoreClassUIDAnnotation]; got != string(class.UID) {
		t.Errorf("the StatefulSet records class UID %s, want %s", got, class.UID)
	}
}

func TestAClassCreatedAgainUnderItsNameWaitsForItsGrant(t *testing.T) {
	t.Parallel()
	t.Run("at the generation granted to the class it replaces", func(t *testing.T) {
		ns := namespace(t)
		const cp = "again-same"
		replaced := classOf(cp, "2Gi")
		createClass(t, replaced)
		r := classTenant(t, ns, cp, cp)
		grantClass(t, ns, cp, cp)
		deleteClass(t, cp)
		mustPass(t, r, ns, cp)
		runsClass(t, ns, cp, "2Gi", "1")

		again := classOf(cp, "3Gi")
		createClass(t, again)
		mustPass(t, r, ns, cp)
		runsClass(t, ns, cp, "2Gi", "1")
		recordsUID(t, ns, cp, replaced)
		if want := "; DatastoreClass " + cp + " generation 1 of UID " + string(again.UID) + " is not applied yet: Progressing says what it waits for"; !strings.HasSuffix(readyMessage(t, ns, cp), want) {
			t.Errorf("DatastoreReady says %q, want it to end with %q", readyMessage(t, ns, cp), want)
		}

		grantClass(t, ns, cp, cp)
		mustPass(t, r, ns, cp)
		recordsUID(t, ns, cp, again)
		if got := getControlPlane(t, ns, cp).Status.Datastore.ClassRef; got == (lodiav1alpha1.DatastoreClassStatus{}) || got.UID != replaced.UID {
			t.Errorf("while the class created again rolls status.datastore.classRef is %+v, want UID %s kept", got, replaced.UID)
		}
		rollOut(t, r, ns, cp)
		runsClass(t, ns, cp, "3Gi", "1")
		recordsUID(t, ns, cp, again)
	})
	t.Run("reaching the generation granted to the class it replaces", func(t *testing.T) {
		ns := namespace(t)
		const cp = "again-reaches"
		replaced := classOf(cp, "2Gi")
		createClass(t, replaced)
		r := classTenant(t, ns, cp, cp)
		editClass(t, cp, quota("1Gi"))
		grantClass(t, ns, cp, cp)
		mustPass(t, r, ns, cp)
		rollOut(t, r, ns, cp)
		runsClass(t, ns, cp, "1Gi", "2")

		deleteClass(t, cp)
		createClass(t, classOf(cp, "3Gi"))
		mustPass(t, r, ns, cp)
		runsClass(t, ns, cp, "1Gi", "2")

		editClass(t, cp, quota("4Gi"))
		mustPass(t, r, ns, cp)
		runsClass(t, ns, cp, "1Gi", "2")
		recordsUID(t, ns, cp, replaced)
	})
}

func TestANewEtcdTakesTheClassAsItIs(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "as-it-is"
	createClass(t, newClass(cp, "Retain"))
	editClass(t, cp, func(class *lodiav1alpha1.DatastoreClass) {
		class.Spec.Etcd = &lodiav1alpha1.EtcdSettings{QuotaBackendBytes: new(resource.MustParse("3Gi"))}
	})
	r := classTenant(t, ns, cp, cp)
	runsClass(t, ns, cp, "3Gi", "2")

	editClass(t, cp, func(class *lodiav1alpha1.DatastoreClass) {
		class.Spec.Etcd = &lodiav1alpha1.EtcdSettings{QuotaBackendBytes: new(resource.MustParse("1Gi"))}
	})
	mustPass(t, r, ns, cp)
	runsClass(t, ns, cp, "3Gi", "2")

	if err := k8s.Delete(t.Context(), getEtcd(t, ns, cp)); err != nil {
		t.Fatal(err)
	}
	mustPass(t, r, ns, cp)
	rollOut(t, r, ns, cp)
	runsClass(t, ns, cp, "1Gi", "3")
}

func TestAPassThatFindsEverythingAsItLeftItSendsNothingAndReadsNothingLive(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "settled"
	createClass(t, fullClass(cp))
	r := classTenant(t, ns, cp, cp)
	grantClass(t, ns, cp, cp)
	mustPass(t, r, ns, cp)
	var writes, live testenv.Requests
	r.Client, r.Reader = writes.Writes(k8s), live.Server(k8s)
	buildertest.Drive(r).PKI.Reader = k8s
	for _, later := range []time.Duration{0, 58 * time.Minute} {
		ahead(r, later, func() {
			unchanged(t, getControlPlane(t, ns, cp), func() { mustPass(t, r, ns, cp) })
		})
		if sent, read := writes.Take(), live.Take(); len(sent) > 0 || len(read) > 0 {
			t.Errorf("a pass %s later sent %q and read %q live, want neither", later, sent, read)
		}
	}
}

func unrolledTenant(t *testing.T, ns, name string) *controlplane.Reconciler {
	t.Helper()
	r := decidedTenant(t, ns, name, name)
	mustPass(t, r, ns, name)
	serve(t, ns, name)
	setStatefulSetStatus(t, ns, name, func(s *appsv1.StatefulSetStatus) { s.UpdatedReplicas = 0 })
	mustPass(t, r, ns, name)
	return r
}

func TestAnEtcdThatNeverRolledOutReportsTheClassItWasCreatedWith(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "never-rolled"
	createClass(t, newClass(cp, "Retain"))
	r := unrolledTenant(t, ns, cp)
	runsClass(t, ns, cp, "4Gi", "1")

	editClass(t, cp, quota("3Gi"))
	mustPass(t, r, ns, cp)
	runsClass(t, ns, cp, "4Gi", "1")
	if want := "; DatastoreClass " + cp + " generation 2 is not applied yet: Progressing says what it waits for"; !strings.HasSuffix(readyMessage(t, ns, cp), want) {
		t.Errorf("DatastoreReady says %q, want it to end with %q", readyMessage(t, ns, cp), want)
	}

	grantClass(t, ns, cp, cp)
	mustPass(t, r, ns, cp)
	appliedClass(t, ns, cp, "3Gi", "2")
	if got := reportedClass(t, ns, cp); got != 1 {
		t.Errorf("status.datastore.classRef is at generation %d once an edit is granted before any member ran, want 1", got)
	}
	serve(t, ns, cp)
	mustPass(t, r, ns, cp)
	runsClass(t, ns, cp, "3Gi", "2")
}

func reportedClass(t *testing.T, ns, cp string) int64 {
	t.Helper()
	class := getControlPlane(t, ns, cp).Status.Datastore.ClassRef
	if class == (lodiav1alpha1.DatastoreClassStatus{}) {
		t.Fatal("status.datastore.classRef is empty")
	}
	return class.Generation
}

func TestAClassReportNeverMovesBackwardsAcrossARoll(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "report-forward"
	createClass(t, newClass(cp, "Retain"))
	r := classTenant(t, ns, cp, cp)
	runsClass(t, ns, cp, "4Gi", "1")

	editClass(t, cp, quota("3Gi"))
	grantClass(t, ns, cp, cp)
	mustPass(t, r, ns, cp)
	appliedClass(t, ns, cp, "3Gi", "2")
	if got := reportedClass(t, ns, cp); got != 1 {
		t.Errorf("while generation 2 rolls status.datastore.classRef is at generation %d, want 1", got)
	}
	serve(t, ns, cp, etcdtest.Rolling(0))
	mustPass(t, r, ns, cp)
	if got := reportedClass(t, ns, cp); got != 1 {
		t.Errorf("while a member is not updated status.datastore.classRef is at generation %d, want 1", got)
	}
	serve(t, ns, cp)
	mustPass(t, r, ns, cp)
	runsClass(t, ns, cp, "3Gi", "2")
}

func defaultClass(name string) *lodiav1alpha1.DatastoreClass {
	class := newClass(name, "Retain")
	class.Annotations = map[string]string{lodiav1alpha1.DefaultClassAnnotation: "true"}
	return class
}

func recreateEtcd(t *testing.T, r *controlplane.Reconciler, ns, cp string) {
	t.Helper()
	if err := errors.Join(k8s.Delete(t.Context(), getEtcd(t, ns, cp)), etcdtest.Collect(t.Context(), k8s, ns, cp)); err != nil {
		t.Fatal(err)
	}
	removeClaim(t, ns, contract.EtcdClaimName(cp, 0))
	mustPass(t, r, ns, cp)
}

func TestAnEtcdCreatedAgainFromAnotherClassReportsItsOwnClass(t *testing.T) {
	ns := namespace(t)
	const cp = "recreated-other"
	first, second := defaultClass(cp+"-a"), defaultClass(cp+"-b")
	createClass(t, first)
	r := classTenant(t, ns, cp, "")
	grantClass(t, ns, cp, first.Name)
	mustPass(t, r, ns, cp)
	runsClass(t, ns, cp, "4Gi", "1")

	editClass(t, first.Name, func(class *lodiav1alpha1.DatastoreClass) {
		delete(class.Annotations, lodiav1alpha1.DefaultClassAnnotation)
	})
	createClass(t, second)
	recreateEtcd(t, r, ns, cp)
	if got := getEtcd(t, ns, cp).Annotations[lodiav1alpha1.DatastoreClassAnnotation]; got != second.Name {
		t.Fatalf("the StatefulSet created again records class %s, want the default %s", got, second.Name)
	}
	runsClass(t, ns, cp, "4Gi", "1")

	mustPass(t, r, ns, cp)
	editClass(t, second.Name, quota("3Gi"))
	mustPass(t, r, ns, cp)
	runsClass(t, ns, cp, "4Gi", "1")
	if c, want := meta.FindStatusCondition(getControlPlane(t, ns, cp).Status.Conditions, lodiav1alpha1.ConditionDatastoreReady), "; DatastoreClass "+second.Name+" generation 2 is not applied yet: Progressing says what it waits for"; c == nil || !strings.HasSuffix(c.Message, want) {
		t.Errorf("DatastoreReady is %+v, want its message to end with %q", c, want)
	}

	grantClass(t, ns, cp, second.Name)
	mustPass(t, r, ns, cp)
	if got := reportedClass(t, ns, cp); got != 1 {
		t.Errorf("while generation 2 of %s rolls status.datastore.classRef is at generation %d, want 1", second.Name, got)
	}
	serve(t, ns, cp)
	mustPass(t, r, ns, cp)
	runsClass(t, ns, cp, "3Gi", "2")
}

func TestAPassThatKeepsTheClassFromAStaleCacheWritesNoOlderClassBack(t *testing.T) {
	t.Parallel()
	const cp = "stale-keep"
	ns := namespace(t)
	createClass(t, fullClass(cp))
	r := unrolledTenant(t, ns, cp)
	before := getEtcd(t, ns, cp)
	editClass(t, cp, quota("3Gi"))
	grantClass(t, ns, cp, cp)
	mustPass(t, r, ns, cp)
	appliedClass(t, ns, cp, "3Gi", "2")

	editClass(t, cp, quota("1Gi"))
	current := getEtcd(t, ns, cp).ResourceVersion
	stale := interceptor.NewClient(k8s, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if etcd, ok := obj.(*appsv1.StatefulSet); ok {
				before.DeepCopyInto(etcd)
				return nil
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	result, err := passOf(t, operatorAt(stale, revision), ns, cp)
	wantConflict(t, result, err)
	if got := getEtcd(t, ns, cp).ResourceVersion; got != current {
		t.Errorf("a pass on a cache that holds the StatefulSet before the grant moved it from resourceVersion %s to %s", current, got)
	}
	appliedClass(t, ns, cp, "3Gi", "2")

	mustPass(t, r, ns, cp)
	appliedClass(t, ns, cp, "3Gi", "2")
}
