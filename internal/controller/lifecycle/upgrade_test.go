// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package lifecycle_test

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	clocktesting "k8s.io/utils/clock/testing"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/buildertest"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/controller/controlplane"
	"go.lodia.io/lodia/internal/testenv"
)

var (
	startedAt = time.Date(2026, 11, 9, 10, 0, 0, 0, time.UTC)
	later     = startedAt.Add(time.Hour)
)

func quietControlPlane(t *testing.T) *lodiav1alpha1.ControlPlane {
	t.Helper()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "lifecycle-"}}
	if err := quiet.Create(t.Context(), ns); err != nil {
		t.Fatal(err)
	}
	cp := &lodiav1alpha1.ControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: ns.Name},
		Spec: lodiav1alpha1.ControlPlaneSpec{
			Version:    "v1.38.1",
			Endpoint:   lodiav1alpha1.Endpoint{NodePort: &lodiav1alpha1.NodePortEndpoint{}},
			Networking: lodiav1alpha1.Networking{ServiceCIDRs: []lodiav1alpha1.CIDR{"10.96.0.0/16"}, PodCIDRs: []lodiav1alpha1.CIDR{"10.244.0.0/16"}},
		},
	}
	if err := quiet.Create(t.Context(), cp); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := client.IgnoreNotFound(quiet.Delete(context.Background(), cp)); err != nil {
			t.Error(err)
		}
	})
	return cp
}

func applyQuiet(t *testing.T, cp *lodiav1alpha1.ControlPlane, manager string, status map[string]any) {
	t.Helper()
	buildertest.Report(t, quiet, cp, manager, status)
}

func lifecycleStatus(target string, step lodiav1alpha1.UpgradeStep, since time.Time) map[string]any {
	status := map[string]any{"target": map[string]any{"version": target}}
	if step != "" {
		status["kubernetes"] = map[string]any{"upgrade": map[string]any{"step": string(step), "startTime": since.Format(time.RFC3339)}}
	}
	return status
}

func quietConditions(cp *lodiav1alpha1.ControlPlane, overrides ...metav1.Condition) []any {
	list := []any{}
	generation := cp.Generation
	seen := map[string]bool{}
	entry := func(c metav1.Condition) map[string]any {
		return map[string]any{"type": c.Type, "status": string(c.Status), "reason": c.Reason, "message": c.Message, "observedGeneration": generation, "lastTransitionTime": startedAt.Format(time.RFC3339)}
	}
	for _, c := range overrides {
		seen[c.Type] = true
		list = append(list, entry(c))
	}
	for _, conditionType := range readiness {
		if !seen[conditionType] {
			list = append(list, entry(metav1.Condition{Type: conditionType, Status: metav1.ConditionTrue, Reason: "Fine"}))
		}
	}
	return list
}

func seedQuiet(t *testing.T, cp *lodiav1alpha1.ControlPlane, target string, step lodiav1alpha1.UpgradeStep, reports [4]string, oldestKubeletVersion string) {
	t.Helper()
	applyQuiet(t, cp, contract.BuilderFieldManager, lifecycleStatus(target, step, startedAt))
	components := map[string]any{}
	for i, key := range []string{"apiServer", "controllerManager", "scheduler"} {
		components[key] = map[string]any{"desiredReplicas": int64(1), "readyReplicas": int64(1), "updatedReplicas": int64(1), "version": reports[i]}
	}
	status := map[string]any{
		"components": components,
		"addons":     map[string]any{"version": reports[3], "operatorRevision": runningRevision},
		"conditions": quietConditions(cp),
	}
	status["nodes"] = map[string]any{"total": int64(0), "ready": int64(0)}
	if oldestKubeletVersion != "" {
		status["nodes"] = map[string]any{"total": int64(1), "ready": int64(1), "oldestKubeletVersion": oldestKubeletVersion}
	}
	applyQuiet(t, cp, "test/seed", status)
}

func all(version string) [4]string { return [4]string{version, version, version, version} }

func quietPass(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	mustPass(t, deciding(quiet, quiet, later, 5), cp)
}

func building(c client.Client, now time.Time) *controlplane.Reconciler {
	return buildertest.Drive(builder(c, quiet, clocktesting.NewFakePassiveClock(now)))
}

func getQuiet(t *testing.T, cp *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	t.Helper()
	fresh := &lodiav1alpha1.ControlPlane{}
	if err := quiet.Get(t.Context(), client.ObjectKeyFromObject(cp), fresh); err != nil {
		t.Fatal(err)
	}
	return fresh
}

func createBackup(t *testing.T, cp *lodiav1alpha1.ControlPlane, name string, status metav1.ConditionStatus, reason string) {
	t.Helper()
	backup := &lodiav1alpha1.Backup{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: cp.Namespace},
		Spec:       lodiav1alpha1.BackupSpec{ControlPlaneRef: lodiav1alpha1.LocalReference{Name: cp.Name}},
	}
	if err := quiet.Create(t.Context(), backup); err != nil {
		t.Fatal(err)
	}
	backup.Status.Conditions = []metav1.Condition{{Type: lodiav1alpha1.ConditionReady, Status: status, Reason: reason, Message: reason + " says so", LastTransitionTime: metav1.NewTime(startedAt)}}
	if err := quiet.Status().Update(t.Context(), backup); err != nil {
		t.Fatal(err)
	}
}

func preUpgrade(cp *lodiav1alpha1.ControlPlane, started time.Time) string {
	return lodiav1alpha1.PreUpgradeBackupName(cp.Name, "1.38", cp.UID, metav1.NewTime(started))
}

func editQuiet(t *testing.T, cp *lodiav1alpha1.ControlPlane, change func(*lodiav1alpha1.ControlPlaneSpec)) {
	t.Helper()
	fresh := getQuiet(t, cp)
	patch := client.MergeFrom(fresh.DeepCopy())
	change(&fresh.Spec)
	if err := quiet.Patch(t.Context(), fresh, patch); err != nil {
		t.Fatal(err)
	}
}

func atVersion(version string) func(*lodiav1alpha1.ControlPlaneSpec) {
	return func(spec *lodiav1alpha1.ControlPlaneSpec) { spec.Version = version }
}

func staleClient(behind *lodiav1alpha1.ControlPlane, writes *int) client.WithWatch {
	return interceptor.NewClient(quiet, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if cp, ok := obj.(*lodiav1alpha1.ControlPlane); ok {
				behind.DeepCopyInto(cp)
				return nil
			}
			return c.Get(ctx, key, obj, opts...)
		},
		SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			*writes++
			return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
		},
	})
}

func keepQuiet(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	keep := func(ctx context.Context, finalizers []string) error {
		fresh := &lodiav1alpha1.ControlPlane{}
		if err := quiet.Get(ctx, client.ObjectKeyFromObject(cp), fresh); err != nil {
			return err
		}
		fresh.Finalizers = finalizers
		return quiet.Update(ctx, fresh)
	}
	if err := keep(t.Context(), []string{"test.lodia.io/keep"}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := keep(context.Background(), nil); err != nil {
			t.Error(err)
		}
	})
}

func earlier(t *testing.T, cp *lodiav1alpha1.ControlPlane) string {
	t.Helper()
	version, err := strconv.ParseUint(cp.ResourceVersion, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	return strconv.FormatUint(version-1, 10)
}

func TestAWriteThatMovesAMinorRecordsNoTransition(t *testing.T) {
	cp := quietControlPlane(t)
	seedQuiet(t, cp, "v1.37.6", lodiav1alpha1.UpgradeStepBackup, all("v1.37.6"), "")
	createBackup(t, cp, preUpgrade(cp, startedAt), metav1.ConditionUnknown, lodiav1alpha1.ReasonCopying)
	quietPass(t, cp)
	written := getQuiet(t, cp)
	backup := &lodiav1alpha1.Backup{}
	if err := quiet.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: preUpgrade(cp, startedAt)}, backup); err != nil {
		t.Fatal(err)
	}
	backup.Status.Conditions = []metav1.Condition{{Type: lodiav1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonCompleted, LastTransitionTime: metav1.NewTime(startedAt)}}
	if err := quiet.Status().Update(t.Context(), backup); err != nil {
		t.Fatal(err)
	}
	recorded := events.NewFakeRecorder(10)
	r := deciding(quiet, quiet, later, 5)
	r.Events = recorded
	mustPass(t, r, cp)
	fresh := getQuiet(t, cp)
	if fresh.Status.Target.Version != "v1.38.1" || fresh.Status.Kubernetes.Upgrade.Step != lodiav1alpha1.UpgradeStepAPIServer {
		t.Fatalf("a Completed Backup left the target at %s and the upgrade %+v, want v1.38.1 at step APIServer", fresh.Status.Target.Version, fresh.Status.Kubernetes.Upgrade)
	}
	for _, conditionType := range []string{lodiav1alpha1.ConditionReady, lodiav1alpha1.ConditionProgressing} {
		before, after := meta.FindStatusCondition(written.Status.Conditions, conditionType), meta.FindStatusCondition(fresh.Status.Conditions, conditionType)
		if before == nil || after == nil || after.Status != before.Status || after.Reason != before.Reason || !after.LastTransitionTime.Equal(&before.LastTransitionTime) {
			t.Errorf("%s is %+v after the write that moved the minor, want the status, reason and lastTransitionTime of %+v", conditionType, after, before)
		}
	}
	for len(recorded.Events) > 0 {
		t.Errorf("the write that moved the minor recorded %q", <-recorded.Events)
	}
}

func synced(c client.WithWatch) client.WithWatch {
	return interceptor.NewClient(c, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			return c.Get(context.Background(), key, obj, opts...)
		},
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			return c.List(context.Background(), list, opts...)
		},
	})
}

func countingReader(reads *int) client.WithWatch {
	return interceptor.NewClient(quiet, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			*reads++
			return c.Get(ctx, key, obj, opts...)
		},
	})
}

func TestAPassThatChangesNothingMakesNoLiveReadAndNoWrite(t *testing.T) {
	for _, c := range []struct {
		name string
		seed func(cp *lodiav1alpha1.ControlPlane)
	}{
		{"an idle tenant", func(cp *lodiav1alpha1.ControlPlane) { seedQuiet(t, cp, "v1.38.1", "", all("v1.38.1"), "") }},
		{"an upgrade at step Backup with a Backup copying", func(cp *lodiav1alpha1.ControlPlane) {
			seedQuiet(t, cp, "v1.37.6", lodiav1alpha1.UpgradeStepBackup, all("v1.37.6"), "")
			createBackup(t, cp, preUpgrade(cp, startedAt), metav1.ConditionUnknown, lodiav1alpha1.ReasonCopying)
		}},
		{"a rollout under way", func(cp *lodiav1alpha1.ControlPlane) {
			seedQuiet(t, cp, "v1.38.1", lodiav1alpha1.UpgradeStepAPIServer, all("v1.37.6"), "")
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp := quietControlPlane(t)
			keepQuiet(t, cp)
			c.seed(cp)
			r := deciding(quiet, quiet, later, 5)
			mustPass(t, r, cp)
			settled := getQuiet(t, cp)
			reads, writes := 0, 0
			r.Client, r.Reader = staleClient(settled, &writes), countingReader(&reads)
			mustPass(t, r, cp)
			if reads != 0 || writes != 0 {
				t.Errorf("a pass that changes nothing read live %d times and wrote %d times", reads, writes)
			}
			if after := getQuiet(t, cp); after.ResourceVersion != settled.ResourceVersion {
				t.Errorf("resourceVersion moved from %s to %s", settled.ResourceVersion, after.ResourceVersion)
			}
		})
	}
}

func TestStepAndStartTimeSurviveARestartAndThePreflightIsNotRerun(t *testing.T) {
	cp := quietControlPlane(t)
	seedQuiet(t, cp, "v1.37.6", lodiav1alpha1.UpgradeStepBackup, all("v1.37.6"), "")
	quietPass(t, cp)

	held := metav1.Condition{Type: lodiav1alpha1.ConditionControllerManagerHeld, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonNodesSilent}
	stopped := metav1.Condition{Type: lodiav1alpha1.ConditionDatastoreReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonProvisioning}
	applyQuiet(t, cp, "test/seed", map[string]any{"conditions": quietConditions(cp, held, stopped), "nodes": map[string]any{"total": int64(1), "ready": int64(1), "oldestKubeletVersion": "v1.30.0"}})

	mustPass(t, building(quiet, later.Add(24*time.Hour)), cp)
	fresh := getQuiet(t, cp)
	u := fresh.Status.Kubernetes.Upgrade
	if u == (lodiav1alpha1.UpgradeStatus{}) || u.Step != lodiav1alpha1.UpgradeStepBackup || !u.StartTime.Time.Equal(startedAt) {
		t.Errorf("after a restart upgrade is %+v, want step Backup at %s", u, startedAt)
	}
	if fresh.Status.Target.Version != "v1.37.6" {
		t.Errorf("target is %s", fresh.Status.Target.Version)
	}
	c := meta.FindStatusCondition(fresh.Status.Conditions, lodiav1alpha1.ConditionProgressing)
	if c == nil || c.Reason != lodiav1alpha1.ReasonUpgrading {
		t.Errorf("Progressing is %+v, want Upgrading", c)
	}
	backup := &lodiav1alpha1.Backup{}
	if err := quiet.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: preUpgrade(cp, startedAt)}, backup); err != nil {
		t.Fatalf("the Backup a hold and a datastore's fall did not stop: %v", err)
	}
	backup.Status.Conditions = []metav1.Condition{{Type: lodiav1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonCompleted, LastTransitionTime: metav1.NewTime(startedAt)}}
	if err := quiet.Status().Update(t.Context(), backup); err != nil {
		t.Fatal(err)
	}
	quietPass(t, cp)
	fresh = getQuiet(t, cp)
	if fresh.Status.Target.Version != "v1.38.1" || fresh.Status.Kubernetes.Upgrade.Step != lodiav1alpha1.UpgradeStepAPIServer || !fresh.Status.Kubernetes.Upgrade.StartTime.Time.Equal(startedAt) {
		t.Errorf("a Completed Backup under a hold and a datastore's fall: target %s, upgrade %+v", fresh.Status.Target.Version, fresh.Status.Kubernetes.Upgrade)
	}
}

func TestTheBackupIsCreatedOnceWithTheUpgradesNameAndNoOwner(t *testing.T) {
	cp := quietControlPlane(t)
	seedQuiet(t, cp, "v1.37.6", "", all("v1.37.6"), "v1.37.6")
	quietPass(t, cp)
	fresh := getQuiet(t, cp)
	if u := fresh.Status.Kubernetes.Upgrade; u == (lodiav1alpha1.UpgradeStatus{}) || u.Step != lodiav1alpha1.UpgradeStepBackup {
		t.Fatalf("upgrade is %+v, want step Backup", u)
	}
	mustPass(t, building(quiet, later), cp)
	want := preUpgrade(cp, later)
	backup := &lodiav1alpha1.Backup{}
	if err := quiet.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: want}, backup); err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(want, "-pre-upgrade-v1.38-"+string(cp.UID)+"-20261109110000") || len(backup.OwnerReferences) != 0 || backup.Labels[lodiav1alpha1.ControlPlaneLabel] != cp.Name || backup.Spec.ControlPlaneRef.Name != cp.Name {
		t.Errorf("Backup %s has owners %+v and the labels %v, and refers to %+v", backup.Name, backup.OwnerReferences, backup.Labels, backup.Spec.ControlPlaneRef)
	}

	gone := interceptor.NewClient(quiet, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*lodiav1alpha1.Backup); ok {
				return apierrors.NewNotFound(lodiav1alpha1.GroupVersion.WithResource("backups").GroupResource(), key.Name)
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	if _, err := passOf(t.Context(), building(gone, later), cp); err != nil {
		t.Fatalf("a repeat of the create, on a cache without the Backup: %v", err)
	}
	again := &lodiav1alpha1.Backup{}
	if err := quiet.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: want}, again); err != nil {
		t.Fatal(err)
	}
	if again.UID != backup.UID || again.ResourceVersion != backup.ResourceVersion {
		t.Errorf("the Backup changed: %s/%s, then %s/%s", backup.UID, backup.ResourceVersion, again.UID, again.ResourceVersion)
	}
	list := &lodiav1alpha1.BackupList{}
	if err := quiet.List(t.Context(), list, client.InNamespace(cp.Namespace)); err != nil {
		t.Fatal(err)
	}
	if len(list.Items) != 1 {
		t.Errorf("%d Backups in the namespace, want 1", len(list.Items))
	}
}

func TestProgressingSaysWhyTheBackupBeforeAnUpgradeCouldNotBeCreated(t *testing.T) {
	cp := quietControlPlane(t)
	seedQuiet(t, cp, "v1.37.6", "", all("v1.37.6"), "v1.37.6")
	quietPass(t, cp)
	name := preUpgrade(cp, later)
	denied := apierrors.NewForbidden(lodiav1alpha1.GroupVersion.WithResource("backups").GroupResource(), name, errors.New("injected: exceeded quota"))
	refusing := interceptor.NewClient(quiet, interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if _, ok := obj.(*lodiav1alpha1.Backup); ok {
				return denied
			}
			return c.Create(ctx, obj, opts...)
		},
	})
	refusal := "the Backup " + name + ", after which the target moves to v1.38.1, could not be created: " + denied.Error()
	progressing := func() *metav1.Condition {
		t.Helper()
		c := meta.FindStatusCondition(getQuiet(t, cp).Status.Conditions, lodiav1alpha1.ConditionProgressing)
		if c == nil || c.Status != metav1.ConditionTrue || c.Reason != lodiav1alpha1.ReasonUpgrading {
			t.Fatalf("Progressing is %+v, want True, Upgrading", c)
		}
		return c
	}
	if _, err := passOf(t.Context(), building(refusing, later), cp); !errors.Is(err, denied) {
		t.Fatalf("a pass whose Backup is refused returned %v", err)
	}
	if c := progressing(); !strings.HasPrefix(c.Message, refusal) {
		t.Errorf("Progressing says %q, want %q", c.Message, refusal)
	}
	mustPass(t, building(quiet, later), cp)
	if c := progressing(); strings.Contains(c.Message, "could not be created") {
		t.Errorf("Progressing says %q once the Backup is there", c.Message)
	}
}

func TestAnEditThatOvertakesTheWriteMovingTheTargetComesFirst(t *testing.T) {
	gate := func(spec *lodiav1alpha1.ControlPlaneSpec) {
		spec.APIServer = &lodiav1alpha1.APIServer{FeatureGates: map[string]bool{"APIServerTracing": true}}
	}
	rehearsedAgain := lodiav1alpha1.UpgradeStatus{Step: lodiav1alpha1.UpgradeStepRehearsal, StartTime: metav1.NewTime(startedAt)}
	for _, tc := range []struct {
		name      string
		ready     metav1.ConditionStatus
		reason    string
		takesSlot bool
		edit      func(*lodiav1alpha1.ControlPlaneSpec)
		upgrade   lodiav1alpha1.UpgradeStatus
	}{
		{"a Backup that completed", metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted, false, gate, rehearsedAgain},
		{"a Backup of a class with no store", metav1.ConditionFalse, lodiav1alpha1.ReasonNoBackupStore, false, gate, rehearsedAgain},
		{"a pass that also takes a slot of the fleet", metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted, true, gate, rehearsedAgain},
		{"an edit back to the target's minor", metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted, false, atVersion("v1.37.6"), lodiav1alpha1.UpgradeStatus{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cp := quietControlPlane(t)
			seedQuiet(t, cp, "v1.37.6", lodiav1alpha1.UpgradeStepBackup, all("v1.37.6"), "")
			applyQuiet(t, cp, "test/rehearsal", map[string]any{
				"rehearsal":  map[string]any{"version": "v1.38.1"},
				"conditions": []any{map[string]any{"type": lodiav1alpha1.ConditionRehearsed, "status": "True", "reason": lodiav1alpha1.ReasonPassed, "message": "listed", "observedGeneration": getQuiet(t, cp).Generation, "lastTransitionTime": startedAt.Format(time.RFC3339)}},
			})
			createBackup(t, cp, preUpgrade(cp, startedAt), tc.ready, tc.reason)
			if tc.takesSlot {
				class := datastoreClass(t, quiet, "overtaken-"+cp.Namespace)
				applyQuiet(t, cp, "test/datastore", runsClass(class))
				applyQuiet(t, cp, contract.BuilderFieldManager, map[string]any{
					"target":     map[string]any{"version": "v1.37.6", "operatorRevision": runningRevision, "datastoreClass": map[string]any{"uid": string(class.UID), "generation": int64(1)}},
					"kubernetes": map[string]any{"upgrade": map[string]any{"step": string(lodiav1alpha1.UpgradeStepBackup), "startTime": startedAt.Format(time.RFC3339)}},
				})
				editClass(t, quiet, class.Name)
			}
			counts, edited := 0, false
			overtaken := interceptor.NewClient(quiet, interceptor.Funcs{
				List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
					if _, ok := list.(*lodiav1alpha1.ControlPlaneList); ok {
						counts++
					}
					return c.List(ctx, list, opts...)
				},
				SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
					if !edited {
						edited = true
						editQuiet(t, cp, tc.edit)
					}
					return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
				},
			})
			pass := func(c client.Client) (ctrl.Result, error) {
				r := deciding(c, quiet, later, 5)
				r.MaxConcurrentRehearsals = 5
				return passOf(t.Context(), r, cp)
			}
			if result, err := pass(overtaken); err != nil || result != (ctrl.Result{RequeueAfter: consistency.Stale}) {
				t.Fatalf("the pass an edit overtook returned %+v, %v, want a requeue after %s and no error", result, err, consistency.Stale)
			}
			if again := counts == 2; again != tc.takesSlot {
				t.Errorf("the pass counted the fleet %d times, want it to take a slot and so to count again under the fence: %t", counts, tc.takesSlot)
			}
			if fresh := getQuiet(t, cp); fresh.Status.Target.Version != "v1.37.6" || fresh.Status.Kubernetes.Upgrade.Step != lodiav1alpha1.UpgradeStepBackup {
				t.Fatalf("after the edit overtook the write the target is %s and the upgrade %+v, want v1.37.6 at step Backup", fresh.Status.Target.Version, fresh.Status.Kubernetes.Upgrade)
			}
			if _, err := pass(quiet); err != nil {
				t.Fatal(err)
			}
			if fresh := getQuiet(t, cp); fresh.Status.Target.Version != "v1.37.6" || !equality.Semantic.DeepEqual(fresh.Status.Kubernetes.Upgrade, tc.upgrade) {
				t.Errorf("the next pass leaves the target at %s and the upgrade %+v, want v1.37.6 and %+v", fresh.Status.Target.Version, fresh.Status.Kubernetes.Upgrade, tc.upgrade)
			}
		})
	}
}

func TestAStepTakenAgainAfterAnEditBackTakesABackupOfItsOwn(t *testing.T) {
	cp := quietControlPlane(t)
	seedQuiet(t, cp, "v1.37.6", lodiav1alpha1.UpgradeStepBackup, all("v1.37.6"), "")
	createBackup(t, cp, preUpgrade(cp, startedAt), metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
	editQuiet(t, cp, atVersion("v1.37.6"))
	quietPass(t, cp)
	if fresh := getQuiet(t, cp); fresh.Status.Target.Version != "v1.37.6" || fresh.Status.Kubernetes.Upgrade != (lodiav1alpha1.UpgradeStatus{}) {
		t.Fatalf("after the edit back the target is %s and the upgrade %+v, want v1.37.6 and none", fresh.Status.Target.Version, fresh.Status.Kubernetes.Upgrade)
	}

	editQuiet(t, cp, atVersion("v1.38.1"))
	seedQuiet(t, getQuiet(t, cp), "v1.37.6", "", all("v1.37.6"), "")
	r := building(quiet, later)
	mustPass(t, r, cp)
	mustPass(t, r, cp)
	if fresh := getQuiet(t, cp); fresh.Status.Target.Version != "v1.37.6" || fresh.Status.Kubernetes.Upgrade.Step != lodiav1alpha1.UpgradeStepBackup {
		t.Errorf("the step taken again leaves the target at %s and the upgrade %+v, want v1.37.6 at step Backup", fresh.Status.Target.Version, fresh.Status.Kubernetes.Upgrade)
	}
	if err := quiet.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: preUpgrade(cp, later)}, &lodiav1alpha1.Backup{}); err != nil {
		t.Errorf("the step taken again has no Backup of its own: %v", err)
	}
}

func TestAPredecessorsBackupOfTheSameNameDoesNotStandIn(t *testing.T) {
	cp := quietControlPlane(t)
	seedQuiet(t, cp, "v1.37.6", lodiav1alpha1.UpgradeStepBackup, all("v1.37.6"), "")
	createBackup(t, cp, lodiav1alpha1.PreUpgradeBackupName(cp.Name, "1.38", types.UID("predecessor"), metav1.NewTime(startedAt)), metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
	quietPass(t, cp)
	mustPass(t, building(quiet, later), cp)
	fresh := getQuiet(t, cp)
	if fresh.Status.Target.Version != "v1.37.6" || fresh.Status.Kubernetes.Upgrade.Step != lodiav1alpha1.UpgradeStepBackup {
		t.Errorf("target %s, upgrade %+v", fresh.Status.Target.Version, fresh.Status.Kubernetes.Upgrade)
	}
	if err := quiet.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: preUpgrade(cp, startedAt)}, &lodiav1alpha1.Backup{}); err != nil {
		t.Errorf("no Backup of this ControlPlane: %v", err)
	}
}

func TestAFailureMidPassLosesNothing(t *testing.T) {
	injected := errors.New("injected")
	withErrors := func(write, create error) client.WithWatch {
		return interceptor.NewClient(quiet, interceptor.Funcs{
			SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
				if write != nil {
					return write
				}
				return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
			},
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if _, ok := obj.(*lodiav1alpha1.Backup); ok && create != nil {
					return create
				}
				return c.Create(ctx, obj, opts...)
			},
		})
	}
	backupExists := func(cp *lodiav1alpha1.ControlPlane) bool {
		err := quiet.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: preUpgrade(cp, later)}, &lodiav1alpha1.Backup{})
		if err != nil && !apierrors.IsNotFound(err) {
			t.Fatal(err)
		}
		return err == nil
	}

	t.Run("a status write that fails creates no Backup", func(t *testing.T) {
		cp := quietControlPlane(t)
		seedQuiet(t, cp, "v1.37.6", "", all("v1.37.6"), "")
		if _, err := passOf(t.Context(), building(withErrors(injected, nil), later), cp); !errors.Is(err, injected) {
			t.Fatalf("the pass returned %v", err)
		}
		if backupExists(cp) {
			t.Error("a Backup was created though the upgrade was not recorded")
		}
		if u := getQuiet(t, cp).Status.Kubernetes; u != nil && u.Upgrade != (lodiav1alpha1.UpgradeStatus{}) {
			t.Errorf("upgrade is %+v", u.Upgrade)
		}
		r := building(quiet, later)
		mustPass(t, r, cp)
		if backupExists(cp) || getQuiet(t, cp).Status.Kubernetes.Upgrade.Step != lodiav1alpha1.UpgradeStepBackup {
			t.Error("the next pass did not record the step before all else")
		}
		mustPass(t, r, cp)
		if !backupExists(cp) {
			t.Error("the pass that found the step on record did not create the Backup")
		}
	})

	t.Run("a create that fails is repaired by the next pass", func(t *testing.T) {
		cp := quietControlPlane(t)
		seedQuiet(t, cp, "v1.37.6", "", all("v1.37.6"), "")
		r := building(withErrors(nil, injected), later)
		mustPass(t, r, cp)
		recordedAt := getQuiet(t, cp).Status.Kubernetes.Upgrade.StartTime
		if _, err := passOf(t.Context(), r, cp); !errors.Is(err, injected) {
			t.Fatalf("the pass returned %v", err)
		}
		if backupExists(cp) {
			t.Fatal("the failed create left a Backup")
		}
		mustPass(t, building(quiet, later.Add(time.Hour)), cp)
		fresh := getQuiet(t, cp)
		if !backupExists(cp) || !fresh.Status.Kubernetes.Upgrade.StartTime.Equal(&recordedAt) {
			t.Errorf("the next pass: Backup %t, startTime %s then %s", backupExists(cp), recordedAt, fresh.Status.Kubernetes.Upgrade.StartTime)
		}
	})

	t.Run("a Backup read that fails writes nothing", func(t *testing.T) {
		cp := quietControlPlane(t)
		seedQuiet(t, cp, "v1.37.6", lodiav1alpha1.UpgradeStepBackup, all("v1.37.6"), "")
		before := getQuiet(t, cp)
		failing := interceptor.NewClient(quiet, interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*lodiav1alpha1.Backup); ok {
					return injected
				}
				return c.Get(ctx, key, obj, opts...)
			},
		})
		if _, err := passOf(t.Context(), building(failing, later), cp); !errors.Is(err, injected) {
			t.Fatalf("the pass returned %v", err)
		}
		if after := getQuiet(t, cp); !equality.Semantic.DeepEqual(after.Status, before.Status) {
			t.Error("a pass that could not read the Backup wrote the status")
		}
	})
}

func TestAMinorStepFromEditToEndThroughTheManager(t *testing.T) {
	cp := ran(t, "v1.37.6")
	buildertest.Report(t, k8s, cp, "test/nodes", map[string]any{"nodes": map[string]any{"total": int64(0), "ready": int64(0)}})

	setVersion(t, cp, "v1.38.1")
	buildertest.TakeUp(t, k8s, cp)
	var name string
	var upgradeStarted metav1.Time
	testenv.Eventually(t, func() error {
		fresh := get(t, cp)
		if fresh.Status.Target.Version != "v1.37.6" {
			return fmt.Errorf("target is %s before the Backup", fresh.Status.Target.Version)
		}
		k := fresh.Status.Kubernetes
		if k == nil || k.Upgrade == (lodiav1alpha1.UpgradeStatus{}) || k.Upgrade.Step != lodiav1alpha1.UpgradeStepBackup {
			return fmt.Errorf("status.kubernetes is %+v", k)
		}
		upgradeStarted = k.Upgrade.StartTime
		name = preUpgrade(fresh, upgradeStarted.Time)
		return k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: name}, &lodiav1alpha1.Backup{})
	})
	backup := &lodiav1alpha1.Backup{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: name}, backup); err != nil {
		t.Fatal(err)
	}
	if len(backup.OwnerReferences) != 0 {
		t.Errorf("Backup %s has owners %+v", backup.Name, backup.OwnerReferences)
	}
	backup.Status.Conditions = []metav1.Condition{{Type: lodiav1alpha1.ConditionReady, Status: metav1.ConditionUnknown, Reason: lodiav1alpha1.ReasonCopying, Message: "copying", LastTransitionTime: metav1.Now()}}
	if err := k8s.Status().Update(t.Context(), backup); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		c := condition(t, cp, lodiav1alpha1.ConditionProgressing)
		if c == nil || c.Reason != lodiav1alpha1.ReasonUpgrading || !strings.Contains(c.Message, "Copying: copying") {
			return fmt.Errorf("Progressing is %+v", c)
		}
		return nil
	})
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: name}, backup); err != nil {
		t.Fatal(err)
	}
	backup.Status.Conditions = []metav1.Condition{{Type: lodiav1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonFailed, Message: "the copy failed", LastTransitionTime: metav1.Now()}}
	if err := k8s.Status().Update(t.Context(), backup); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		c := condition(t, cp, lodiav1alpha1.ConditionProgressing)
		if c == nil || c.Reason != lodiav1alpha1.ReasonFailed || c.Status != metav1.ConditionFalse {
			return fmt.Errorf("Progressing is %+v", c)
		}
		return nil
	})
	if err := k8s.Delete(t.Context(), backup); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		replaced := &lodiav1alpha1.Backup{}
		if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: name}, replaced); err != nil {
			return err
		}
		if replaced.UID == backup.UID {
			return fmt.Errorf("Backup %s is still the failed one", name)
		}
		return nil
	})
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: name}, backup); err != nil {
		t.Fatal(err)
	}
	backup.Status.Conditions = []metav1.Condition{{Type: lodiav1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonCompleted, Message: "copied", LastTransitionTime: metav1.Now()}}
	if err := k8s.Status().Update(t.Context(), backup); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		fresh := get(t, cp)
		if fresh.Status.Target.Version != "v1.38.1" {
			return fmt.Errorf("target is %s", fresh.Status.Target.Version)
		}
		k := fresh.Status.Kubernetes
		if k == nil || k.Upgrade == (lodiav1alpha1.UpgradeStatus{}) || k.Upgrade.Step != lodiav1alpha1.UpgradeStepAPIServer || !k.Upgrade.StartTime.Equal(&upgradeStarted) {
			return fmt.Errorf("status.kubernetes is %+v, want step APIServer started at %s", k, upgradeStarted)
		}
		return nil
	})
	buildertest.Run(t, k8s, cp, "v1.38.1", runningRevision)
	testenv.Eventually(t, func() error {
		if k := get(t, cp).Status.Kubernetes; k == nil || k.Upgrade != (lodiav1alpha1.UpgradeStatus{}) || k.Version != "v1.38.1" {
			return fmt.Errorf("status.kubernetes is %+v", k)
		}
		return expect(t, cp, "v1.38.1", lodiav1alpha1.ReasonIdle)
	})
}
