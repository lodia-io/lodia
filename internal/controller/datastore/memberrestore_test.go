// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore_test

import (
	"cmp"
	"fmt"
	"strings"
	"testing"
	"time"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	eventsv1 "k8s.io/api/events/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/buildertest"
	"go.lodia.io/lodia/internal/controller/controlplane"
	"go.lodia.io/lodia/internal/controller/datastore"
	"go.lodia.io/lodia/internal/etcddruid/druidtest"
	"go.lodia.io/lodia/internal/testenv"
)

func recordForManager(t *testing.T, cp *lodiav1alpha1.ControlPlane, told lodiav1alpha1.MemberRestoreStatus) {
	t.Helper()
	tell(managerLatches, cp, told)
	datastore.Send(t.Context(), managerLatches, cp)
	testenv.Eventually(t, func() error {
		if got := liveRecord(t, cp); got == (lodiav1alpha1.MemberRestoreStatus{}) || !got.DetectionTime.Equal(&told.DetectionTime) {
			return fmt.Errorf("status.memberRestore is %+v, want %+v", got, told)
		}
		return nil
	})
}

func warned(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	testenv.Eventually(t, func() error {
		var list eventsv1.EventList
		if err := k8s.List(t.Context(), &list, client.InNamespace(cp.Namespace)); err != nil {
			return err
		}
		for _, e := range list.Items {
			if e.Reason == lodiav1alpha1.ReasonMemberRestored && e.Type == "Warning" && e.ReportingController == "lodia.io/"+controlplane.Name && e.Regarding.Name == cp.Name {
				return nil
			}
		}
		return fmt.Errorf("no Warning event %s regarding %s among %d", lodiav1alpha1.ReasonMemberRestored, cp.Name, len(list.Items))
	})
}

func ran(t *testing.T, change ...func(*lodiav1alpha1.ControlPlaneSpec)) *lodiav1alpha1.ControlPlane {
	t.Helper()
	ns := leftAlone(t)
	class := newClass(ns, "Retain")
	createClass(t, class)
	cp := controlPlane(ns, "dev", ns)
	cp.Spec.Endpoint = lodiav1alpha1.Endpoint{NodePort: &lodiav1alpha1.NodePortEndpoint{}}
	for _, each := range change {
		each(&cp.Spec)
	}
	create(t, cp)
	buildertest.Certify(t, operatorAt(k8s, revision), cp)
	buildertest.SetDatastore(t, k8s, cp, revision, class)
	buildertest.SetAddons(t, k8s, cp, cp.Spec.Version, revision)
	buildertest.TakeUp(t, k8s, cp)
	buildertest.Settle(t, k8s, operatorAt(k8s, revision), cp)
	return cp
}

func restarts(t *testing.T, cp *lodiav1alpha1.ControlPlane) string {
	t.Helper()
	var got []string
	for _, component := range buildertest.Components {
		d := &appsv1.Deployment{}
		if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: cp.Name + "-" + component}, d); err != nil {
			t.Fatal(err)
		}
		got = append(got, cmp.Or(d.Spec.Template.Annotations[lodiav1alpha1.MemberRestoreDetectionTimeAnnotation], "none"))
	}
	return strings.Join(got, " ")
}

func available(t *testing.T, cp *lodiav1alpha1.ControlPlane, component string) {
	t.Helper()
	buildertest.Available(t, k8s, client.ObjectKey{Namespace: cp.Namespace, Name: cp.Name + "-" + component})
}

func TestARestoredMemberIsReportedUntilEveryComponentHasRestarted(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		name, revision string
		spec           func(*lodiav1alpha1.ControlPlaneSpec)
	}{
		{"a granted tenant", revision, func(spec *lodiav1alpha1.ControlPlaneSpec) {
			spec.Addons = &lodiav1alpha1.Addons{Konnectivity: &lodiav1alpha1.Konnectivity{Version: "v0.37.2"}}
		}},
		{"a held tenant", nextRevision, func(spec *lodiav1alpha1.ControlPlaneSpec) { spec.Maintenance = buildertest.ClosedWindow() }},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			cp := ran(t, row.spec)
			r := operatorAt(k8s, row.revision)
			reported := func(reason string, complete bool) {
				t.Helper()
				status := getControlPlane(t, cp.Namespace, cp.Name).Status
				if c := meta.FindStatusCondition(status.Conditions, lodiav1alpha1.ConditionDatastoreReady); c.Status != metav1.ConditionTrue || c.Reason != reason || (status.MemberRestore.CompletionTime != nil) != complete {
					t.Fatalf("DatastoreReady is %+v and status.memberRestore %+v, want True %s and completed: %t", c, status.MemberRestore, reason, complete)
				}
			}
			passes := func(want string) {
				t.Helper()
				for range 3 {
					mustPass(t, r, cp.Namespace, cp.Name)
				}
				if got := restarts(t, cp); got != want {
					t.Fatalf("the pod templates carry %s, want %s", got, want)
				}
			}
			told := toldAt("dev-etcd-0", restoredAt, lodiav1alpha1.MemberRestoreFromSnapshots)
			at := told.DetectionTime.UTC().Format(time.RFC3339)

			tell(r.Datastore.Latches, cp, told)
			mustPass(t, r, cp.Namespace, cp.Name)
			wantRecord(t, cp, told)
			reported(lodiav1alpha1.ReasonReady, false)
			if got := restarts(t, cp); got != "none none none" {
				t.Fatalf("the pass that recorded the restore wrote templates that carry %s, want nothing beside the record", got)
			}
			mustPass(t, r, cp.Namespace, cp.Name)
			reported(lodiav1alpha1.ReasonMemberRestored, false)
			passes(at + " none none")
			available(t, cp, lodiav1alpha1.APIServerComponent)
			passes(at + " " + at + " " + at)
			available(t, cp, lodiav1alpha1.ControllerManagerComponent)
			mustPass(t, r, cp.Namespace, cp.Name)
			reported(lodiav1alpha1.ReasonMemberRestored, false)
			available(t, cp, lodiav1alpha1.SchedulerComponent)
			mustPass(t, r, cp.Namespace, cp.Name)
			reported(lodiav1alpha1.ReasonReady, true)

			completed := liveRecord(t, cp)
			if row.revision == revision {
				buildertest.DeleteSecret(t, k8s, cp, lodiav1alpha1.KonnectivityServerSecret.Name(cp.Name))
				passes(at + " " + at + " " + at)
				if rollout := getControlPlane(t, cp.Namespace, cp.Name).Status.Components.APIServer.UpdatedReplicas; ptr.Deref(rollout, -1) == 1 {
					t.Fatal("a new certificate of the konnectivity server rolled no API server")
				}
			}
			mustPass(t, r, cp.Namespace, cp.Name)
			reported(lodiav1alpha1.ReasonReady, true)
			if got := liveRecord(t, cp); !equality.Semantic.DeepEqual(got, completed) {
				t.Errorf("status.memberRestore went from %+v to %+v after it was complete", completed, got)
			}

			tell(r.Datastore.Latches, cp, told)
			mustPass(t, r, cp.Namespace, cp.Name)
			told.DetectionTime = metav1.NewTime(told.DetectionTime.Add(time.Second))
			wantRecord(t, cp, told)
			mustPass(t, r, cp.Namespace, cp.Name)
			reported(lodiav1alpha1.ReasonMemberRestored, false)
		})
	}
}

func TestAnEmptyStartIsReportedWithEveryWriteLost(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	cp := formedControlPlane(t, ns, "emptied")
	recordForManager(t, cp, toldAt("emptied-etcd-0", restoredAt, lodiav1alpha1.MemberRestoreFromEmpty))
	waitCondition(t, ns, cp.Name, metav1.ConditionTrue, lodiav1alpha1.ReasonMemberRestored,
		"member emptied-etcd-0 was found started empty at 2026-11-26T10:00:00Z: every write is lost and the tenant's cluster starts again from nothing; Lodia rolls the API server, then the controller manager and the scheduler")
}

func TestARestoreToldWhileQuorumIsLostIsReportedByTheFirstTrue(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	cp := formedControlPlane(t, ns, "lost")
	setEtcdStatus(t, ns, cp.Name, druidtest.Members(1, 0))
	waitCondition(t, ns, cp.Name, metav1.ConditionFalse, lodiav1alpha1.ReasonQuorumLost, "0 of 1 members ready")
	recordForManager(t, cp, toldAt("lost-etcd-0", restoredAt, lodiav1alpha1.MemberRestoreFromSnapshots))
	waitCondition(t, ns, cp.Name, metav1.ConditionFalse, lodiav1alpha1.ReasonQuorumLost, "0 of 1 members ready")
	setEtcdStatus(t, ns, cp.Name)
	waitCondition(t, ns, cp.Name, metav1.ConditionTrue, lodiav1alpha1.ReasonMemberRestored, "member lost-etcd-0")
	warned(t, cp)
}

func TestAHeldClassKeepsItsReasonAndTheMessageNamesTheRestore(t *testing.T) {
	t.Parallel()
	ns, credentialsNamespace := namespace(t), namespace(t)
	const name = "heldrestore"
	create(t, credentials(credentialsNamespace))
	createClass(t, fullClass("heldrestore", credentialsNamespace))
	create(t, controlPlane(ns, name, "heldrestore"))
	waitEtcd(t, ns, name, namesGeneration(1))
	readyOn(t, ns, name, 1)
	if err := k8s.Delete(t.Context(), credentials(credentialsNamespace)); err != nil {
		t.Fatal(err)
	}
	editClass(t, name, quota("3Gi"))
	grantClass(t, ns, name, name)
	waitCondition(t, ns, name, metav1.ConditionTrue, lodiav1alpha1.ReasonSecretNotFound, "is held: its credentials Secret")
	cp := getControlPlane(t, ns, name)
	recordForManager(t, cp, toldAt("heldrestore-etcd-0", restoredAt, lodiav1alpha1.MemberRestoreFromSnapshots))
	waitCondition(t, ns, name, metav1.ConditionTrue, lodiav1alpha1.ReasonSecretNotFound, credentialsNamespace+"/s3 is missing; member heldrestore-etcd-0 was found restored from the store's snapshots at ")
	create(t, credentials(credentialsNamespace))
	editClass(t, name, quota("4Gi"))
	grantClass(t, ns, name, name)
	waitEtcd(t, ns, name, func(etcd *druidv1alpha1.Etcd) error {
		if got := quantity(etcd.Spec.Etcd.Quota); got != "4Gi" {
			return fmt.Errorf("quota %s, want the class's once its Secret is back", got)
		}
		return nil
	})
	setEtcdStatus(t, ns, name)
	waitCondition(t, ns, name, metav1.ConditionTrue, lodiav1alpha1.ReasonMemberRestored, "1 of 1 members ready; member heldrestore-etcd-0 was found restored")
	warned(t, cp)
}
