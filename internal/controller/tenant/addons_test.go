// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenant_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	corev1ac "k8s.io/client-go/applyconfigurations/core/v1"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/controller/tenant"
	"go.lodia.io/lodia/internal/testenv"
)

const older = "v1.38.7"

type recorder struct {
	client.Client
	made *[]lodiav1alpha1.ControlPlaneStatus
	fail error
}

func (c recorder) Status() client.SubResourceWriter {
	return recording{SubResourceWriter: c.Client.Status(), made: c.made, fail: c.fail}
}

type recording struct {
	client.SubResourceWriter
	made *[]lodiav1alpha1.ControlPlaneStatus
	fail error
}

func (w recording) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
	raw, err := patch.Data(obj)
	if err != nil {
		return err
	}
	cp := &lodiav1alpha1.ControlPlane{}
	if err := json.Unmarshal(raw, cp); err != nil {
		return err
	}
	*w.made = append(*w.made, cp.Status)
	if w.fail != nil {
		return w.fail
	}
	return w.SubResourceWriter.Patch(ctx, obj, patch, opts...)
}

func pass(t *testing.T, cp, cached *lodiav1alpha1.ControlPlane, dial dialFunc, fail error) ([]lodiav1alpha1.ControlPlaneStatus, error) {
	t.Helper()
	var made []lodiav1alpha1.ControlPlaneStatus
	r := &tenant.Reconciler{Client: recorder{Client: snapshot{Client: k8s, cp: cached}, made: &made, fail: fail}, Reader: k8s, Secrets: k8s, Clock: clock.RealClock{}, Revision: revision, ApplyPeriod: time.Hour, Dial: dial}
	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
	return made, err
}

func paused(cp *lodiav1alpha1.ControlPlane) { cp.Spec.Paused = new(true) }

func kept(cp *lodiav1alpha1.ControlPlane) { cp.Finalizers = []string{"test.lodia.io/keep"} }

func TestAPassOnACacheBehindTenantsLastWriteSendsNoRequest(t *testing.T) {
	cp := controlPlane(t, "tenant-cache-behind", paused, kept)
	refresh(t, cp)
	behind := cp.DeepCopy()
	behind.Spec.Paused = new(false)
	r := &tenant.Reconciler{Client: unpaused{k8s}, Reader: k8s, Secrets: k8s, Clock: clock.RealClock{}, Revision: revision, ApplyPeriod: time.Hour, Dial: unreachable}
	if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err != nil {
		t.Fatal(err)
	}
	if refresh(t, cp); cp.ResourceVersion == behind.ResourceVersion {
		t.Fatal("the first pass wrote no status")
	}
	var requests testenv.Requests
	server := k8s.(client.WithWatch)
	r.Client, r.Reader, r.Secrets = requests.Cache(server, behind), requests.Server(server), requests.Server(server)
	result, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
	if err != nil || result.RequeueAfter != consistency.Stale || requests.Sent() != 0 {
		t.Errorf("a pass on a cache behind Tenant's last write returned %+v, %v after %d requests, want a requeue after %s and none", result, err, requests.Sent(), consistency.Stale)
	}
}

func TestAPassWhoseStatusWritesConflictComesBackWithoutAnError(t *testing.T) {
	cp := controlPlane(t, "tenant-conflict", paused)
	refresh(t, cp)
	server := k8s.(client.WithWatch)
	pass := func(c client.Client) (ctrl.Result, error) {
		r := &tenant.Reconciler{Client: snapshot{Client: c, cp: cp.DeepCopy()}, Reader: k8s, Secrets: k8s, Clock: clock.RealClock{}, Revision: revision, ApplyPeriod: time.Hour, Dial: unreachable}
		return r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
	}
	if result, err := pass(testenv.Overtaken(server)); err != nil || result != (ctrl.Result{RequeueAfter: consistency.Stale}) {
		t.Errorf("a pass whose status writes conflict returned %+v, %v, want a requeue after %s and no error", result, err, consistency.Stale)
	}
	if result, err := pass(testenv.OvertakenOnce(server)); err != nil || result != (ctrl.Result{}) {
		t.Errorf("a pass whose first status write alone conflicts returned %+v, %v, want neither a requeue nor an error", result, err)
	}
	if err := expectCondition(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAPIServer); err != nil {
		t.Error(err)
	}
}

func setAddons(t *testing.T, cp *lodiav1alpha1.ControlPlane, version string) {
	t.Helper()
	applyStatus(t, cp, "test/addons", map[string]any{"addons": map[string]any{"version": version, "operatorRevision": previous}})
}

func storedAddons(t *testing.T, cp *lodiav1alpha1.ControlPlane) string {
	t.Helper()
	refresh(t, cp)
	if cp.Status.Addons == nil {
		return "absent"
	}
	return cp.Status.Addons.Version
}

func expectStored(t *testing.T, cp *lodiav1alpha1.ControlPlane, version string) {
	t.Helper()
	if got := storedAddons(t, cp); got != version || cp.Status.Addons.OperatorRevision != previous {
		t.Errorf("status.addons is %+v, want version %s and operator revision %s", cp.Status.Addons, version, previous)
	}
}

func expectNoVersion(t *testing.T, made []lodiav1alpha1.ControlPlaneStatus) {
	t.Helper()
	for i, s := range made {
		if s.Addons != nil && s.Addons.Version != "" {
			t.Errorf("status write %d of the pass carries the addons %+v, want no version", i+1, s.Addons)
		}
	}
}

func wroteApplied(made []lodiav1alpha1.ControlPlaneStatus, reason, message string) bool {
	for _, s := range made {
		if c := meta.FindStatusCondition(s.Conditions, lodiav1alpha1.ConditionAddonsApplied); c != nil && c.Reason == reason && strings.Contains(c.Message, message) {
			return true
		}
	}
	return false
}

func TestTheAddonsVersionIsTheRenderOfAPassThatAppliedInFull(t *testing.T) {
	cp, _ := servedTenant(t, "tenant-addons-full")
	testenv.Eventually(t, func() error {
		if err := expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied); err != nil {
			return err
		}
		if got := storedAddons(t, cp); got != version {
			return fmt.Errorf("status.addons.version is %s, want %s", got, version)
		}
		return nil
	})
	if cp.Status.Addons.OperatorRevision != revision {
		t.Errorf("status.addons.operatorRevision is %q, want the running %s", cp.Status.Addons.OperatorRevision, revision)
	}
	owned := false
	for _, e := range cp.ManagedFields {
		if e.Subresource == "status" && e.FieldsV1 != nil && strings.Contains(e.FieldsV1.GetRawString(), `"f:addons"`) {
			owned = true
			if e.Manager != tenant.FieldManager {
				t.Errorf("status.addons is also owned by %s", e.Manager)
			}
		}
	}
	if !owned {
		t.Errorf("no manager owns status.addons: %+v", cp.ManagedFields)
	}

	setTargetVersion(t, cp, "v1.38.9")
	testenv.Eventually(t, func() error {
		if got := storedAddons(t, cp); got != "v1.38.9" {
			return fmt.Errorf("status.addons.version is %s, want the render's v1.38.9", got)
		}
		return nil
	})
}

func TestAPassThatAppliedInFullReportsEvenWhenTheRolloutCannotBeRead(t *testing.T) {
	cp, admin := servedTenant(t, "tenant-addons-rollout")
	testenv.Eventually(t, func() error {
		return expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied)
	})
	pause(t, cp)
	setAPIServerReady(t, cp)
	restrictOperator(t, admin, []rbacv1.PolicyRule{
		{APIGroups: []string{"", "discovery.k8s.io", "rbac.authorization.k8s.io"}, Resources: []string{"*"}, Verbs: []string{"*"}},
		{APIGroups: []string{"apps"}, Resources: []string{"*"}, Verbs: []string{"patch"}},
		{NonResourceURLs: []string{"*"}, Verbs: []string{"*"}},
	}, authorizationv1.ResourceAttributes{Group: "apps", Resource: "deployments", Verb: "get", Namespace: "kube-system"})
	setAddons(t, cp, older)
	refresh(t, cp)

	made, err := pass(t, cp, cp.DeepCopy(), *dial.Load(), nil)
	if err == nil {
		t.Fatal("a pass that cannot read the rollout succeeded")
	}
	if err := expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied); err != nil {
		t.Error(err)
	}
	if len(made) != 2 {
		t.Fatalf("the pass wrote %+v, want AccessReady first and the addons after it", made)
	}
	expectNoVersion(t, made[:1])
	if sent := made[1].Addons; sent == nil || sent.Version != version || sent.OperatorRevision != revision {
		t.Errorf("the write of the addons carries %+v, want version %s and operator revision %s", sent, version, revision)
	}
	if got := storedAddons(t, cp); got != version {
		t.Errorf("status.addons.version is %s after a full apply, want %s", got, version)
	}
}

func TestAPassThatDidNotApplyInFullKeepsTheAddonsVersion(t *testing.T) {
	t.Run("the tenant refuses an object", func(t *testing.T) {
		cp, admin := servedTenant(t, "tenant-addons-refused")
		testenv.Eventually(t, func() error {
			return expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied)
		})
		taken := cp.Generation
		pause(t, cp)
		setAPIServerReady(t, cp)
		restrictOperator(t, admin, writesButConfigMaps, authorizationv1.ResourceAttributes{Resource: "configmaps", Verb: "patch", Namespace: "kube-system"})
		setAddons(t, cp, older)
		refresh(t, cp)

		made, err := pass(t, cp, cp.DeepCopy(), *dial.Load(), nil)
		if err == nil {
			t.Fatal("a pass whose apply the tenant refuses succeeded")
		}
		if err := expectAddonsApplied(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused, refusedConfigMaps("is refused by the tenant's API server"), taken); err != nil {
			t.Error(err)
		}
		expectNoVersion(t, made)
		if got := storedAddons(t, cp); got != older {
			t.Errorf("status.addons.version is %s after a refused apply, want %s", got, older)
		}
	})

	t.Run("an object is another owner's", func(t *testing.T) {
		cp, admin := servedTenant(t, "tenant-addons-owners")
		setCoreDNS(t, cp, false)
		testenv.Eventually(t, func() error {
			return expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied)
		})
		foreign := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "kube-system", Name: "coredns"}, Data: map[string]string{"Corefile": ".:53 { forward . 9.9.9.9 }"}}
		if err := admin.Create(t.Context(), foreign, client.FieldOwner("helm")); err != nil {
			t.Fatal(err)
		}
		if err := admin.Apply(t.Context(), corev1ac.ConfigMap(foreign.Name, foreign.Namespace).WithLabels(map[string]string{"edited": "applied"}), client.FieldOwner("kubectl")); err != nil {
			t.Fatal(err)
		}
		edit := client.MergeFrom(foreign.DeepCopy())
		foreign.Annotations = map[string]string{"edited": "updated"}
		if err := admin.Patch(t.Context(), foreign, edit, client.FieldOwner("kubectl")); err != nil {
			t.Fatal(err)
		}
		taken := cp.Generation
		setCoreDNS(t, cp, true)
		testenv.Eventually(t, func() error {
			return expectAddonsApplied(t, cp, metav1.ConditionTrue, lodiav1alpha1.ReasonObjectsControlledElsewhere, "ConfigMap kube-system/coredns exists and is not Lodia's: its field managers are helm, kubectl; delete it or disable the addon", taken)
		})
		pause(t, cp)
		setAPIServerReady(t, cp)
		setAddons(t, cp, older)
		refresh(t, cp)

		made, err := pass(t, cp, cp.DeepCopy(), *dial.Load(), nil)
		if err != nil {
			t.Fatal(err)
		}
		if !wroteApplied(made, lodiav1alpha1.ReasonObjectsControlledElsewhere, "ConfigMap kube-system/coredns exists and is not Lodia's: its field managers are helm, kubectl; delete it or disable the addon") {
			t.Fatalf("the pass wrote %+v, want AddonsApplied ObjectsControlledElsewhere naming the object and its field managers", made)
		}
		expectNoVersion(t, made)
		if got := storedAddons(t, cp); got != older {
			t.Errorf("status.addons.version is %s beside another owner's object, want %s", got, older)
		}

		generation := condition(t, cp, lodiav1alpha1.ConditionAddonsApplied).ObservedGeneration
		setTarget(t, cp, version, previous)
		heldPass(t, cp)
		expectAt(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonObjectsControlledElsewhere, generation)
	})
}

func TestAFailedStatusWriteLeavesTheAddonsVersionForTheNextPass(t *testing.T) {
	cp, _ := servedTenant(t, "tenant-addons-write")
	testenv.Eventually(t, func() error {
		if err := expectCondition(t, cp, lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied); err != nil {
			return err
		}
		if got := storedAddons(t, cp); got != version {
			return fmt.Errorf("status.addons.version is %s", got)
		}
		return nil
	})
	pause(t, cp)
	setAPIServerReady(t, cp)
	heldPass(t, cp)
	setAddons(t, cp, older)
	refresh(t, cp)

	injected := errors.New("injected: the API server did not answer")
	made, err := pass(t, cp, cp.DeepCopy(), *dial.Load(), injected)
	if !errors.Is(err, injected) {
		t.Fatalf("a pass whose status write fails returned %v, want the write's error", err)
	}
	if len(made) == 0 || made[len(made)-1].Addons == nil || made[len(made)-1].Addons.Version != version {
		t.Fatalf("the failed write carried %+v, want the addons at %s", made, version)
	}
	if got := storedAddons(t, cp); got != older {
		t.Errorf("status.addons.version is %s after a failed write, want %s", got, older)
	}

	if _, err := pass(t, cp, cp.DeepCopy(), *dial.Load(), nil); err != nil {
		t.Fatal(err)
	}
	if got := storedAddons(t, cp); got != version {
		t.Errorf("status.addons.version is %s after the next pass, want %s", got, version)
	}
}

func TestAPassWhoseWriteOfAccessReadyFailsSendsNoAddon(t *testing.T) {
	r, cp, s := slowSetUp(t, "tenant-access-write", direct, false, 0)
	applyStatus(t, cp, tenant.FieldManager, map[string]any{})
	injected := errors.New("injected: the API server did not answer")
	var made []lodiav1alpha1.ControlPlaneStatus
	r.Client = recorder{Client: unpaused{k8s}, made: &made, fail: injected}
	_, sent, err := slowPass(t, r, cp, s)
	if !errors.Is(err, injected) {
		t.Fatalf("a pass whose status write fails returned %v, want the write's error", err)
	}
	if len(made) != 1 || !meta.IsStatusConditionTrue(made[0].Conditions, lodiav1alpha1.ConditionAccessReady) || made[0].Addons == nil || made[0].Addons.ClientTrustReductionTime == nil {
		t.Fatalf("the pass wrote %+v, want AccessReady True with the stamp alone", made)
	}
	for _, conditionType := range []string{lodiav1alpha1.ConditionAddonsApplied, lodiav1alpha1.ConditionAddonsAvailable} {
		if c := meta.FindStatusCondition(made[0].Conditions, conditionType); c == nil || c.Status != metav1.ConditionUnknown || c.Reason != lodiav1alpha1.ReasonReconciling {
			t.Errorf("%s is %+v beside the first AccessReady, want Unknown Reconciling", conditionType, c)
		}
	}
	if len(sent) != 5 || slices.ContainsFunc(sent, func(request string) bool {
		return !strings.Contains(request, "/clusterrolebindings/lodia:") && !strings.HasSuffix(request, "/"+trustConfigMap)
	}) {
		t.Errorf("the pass sent %v, want the three bindings, the look and nothing after them", sent)
	}
}

func TestAPassThatWaitsSaysForWhatInOneWriteAndLeavesTheAddons(t *testing.T) {
	t.Run("the first pass", func(t *testing.T) {
		cp := controlPlane(t, "tenant-addons-first", paused)
		setAddons(t, cp, older)
		refresh(t, cp)
		made, err := pass(t, cp, cp.DeepCopy(), unreachable, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(made) != 1 {
			t.Fatalf("the pass wrote %+v, want one write of what it found", made)
		}
		for conditionType, reason := range map[string]string{
			lodiav1alpha1.ConditionAccessReady:     lodiav1alpha1.ReasonWaitingForAPIServer,
			lodiav1alpha1.ConditionAddonsApplied:   lodiav1alpha1.ReasonWaitingForAccess,
			lodiav1alpha1.ConditionAddonsAvailable: lodiav1alpha1.ReasonWaitingForAccess,
		} {
			if err := expectCondition(t, cp, conditionType, metav1.ConditionFalse, reason); err != nil {
				t.Error(err)
			}
		}
		expectStored(t, cp, older)
	})

	t.Run("APIServerReady is not True, and the cache is older than the API server", func(t *testing.T) {
		cp := controlPlane(t, "tenant-addons-access", paused)
		setAddons(t, cp, older)
		refresh(t, cp)
		stale := cp.DeepCopy()
		setAddons(t, cp, version)
		refresh(t, cp)
		applyStatus(t, cp, tenant.FieldManager, map[string]any{"conditions": []any{
			conditionAt(lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonBound, cp.Generation),
			conditionAt(lodiav1alpha1.ConditionAddonsApplied, metav1.ConditionTrue, lodiav1alpha1.ReasonApplied, cp.Generation),
			conditionAt(lodiav1alpha1.ConditionAddonsAvailable, metav1.ConditionTrue, lodiav1alpha1.ReasonAvailable, cp.Generation),
		}})
		applyStatus(t, cp, "test/"+lodiav1alpha1.ConditionAPIServerReady, map[string]any{"conditions": []any{
			conditionAt(lodiav1alpha1.ConditionAPIServerReady, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable, cp.Generation),
		}})
		made, err := pass(t, cp, stale, unreachable, nil)
		if err != nil || len(made) != 0 {
			t.Fatalf("a pass on the older cache returned %v after writing %+v, want nothing written", err, made)
		}
		refresh(t, cp)
		made, err = pass(t, cp, cp.DeepCopy(), unreachable, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(made) != 1 || !wroteApplied(made, lodiav1alpha1.ReasonWaitingForAccess, "AccessReady is not True for this generation") {
			t.Fatalf("the pass wrote %+v, want one write that waits for access", made)
		}
		expectStored(t, cp, version)
	})

	t.Run("a Secret is missing", func(t *testing.T) {
		cp := controlPlane(t, "tenant-addons-secret", paused)
		setAddons(t, cp, older)
		setAPIServerReady(t, cp)
		refresh(t, cp)
		made, err := pass(t, cp, cp.DeepCopy(), unreachable, nil)
		if err != nil {
			t.Fatal(err)
		}
		if !wroteApplied(made, lodiav1alpha1.ReasonWaitingForAccess, "Secret dev-ca-bundle does not exist") {
			t.Fatalf("the pass wrote %+v, want a wait for the missing CA bundle", made)
		}
		expectStored(t, cp, older)
	})

	t.Run("the render waits", func(t *testing.T) {
		cp := controlPlane(t, "tenant-addons-render")
		publish(t, cp)
		reconcilePKI(t, issuer(), cp)
		testenv.EventuallyWithin(t, 10*time.Second, func() error {
			return expectCondition(t, cp, lodiav1alpha1.ConditionAddonsAvailable, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess)
		})
		pause(t, cp)
		setAPIServerReady(t, cp)
		setAddons(t, cp, older)
		applyStatus(t, cp, "test/target", map[string]any{})
		appliedAtTheGeneration(t, cp)
		if cp.Status.Target != nil && cp.Status.Target.Version != "" {
			t.Fatalf("status.target is %+v, want none", cp.Status.Target)
		}
		made, err := pass(t, cp, cp.DeepCopy(), answeringFor(t, cp).dial, nil)
		if err != nil {
			t.Fatal(err)
		}
		if !wroteApplied(made, lodiav1alpha1.ReasonWaitingForTarget, "status.target has no version") {
			t.Fatalf("the pass wrote %+v, want a wait for the target", made)
		}
		expectStored(t, cp, older)
	})

	t.Run("a component runs a version outside the table", func(t *testing.T) {
		cp := controlPlane(t, "tenant-addons-outside")
		publish(t, cp)
		reconcilePKI(t, issuer(), cp)
		testenv.EventuallyWithin(t, 10*time.Second, func() error {
			return expectCondition(t, cp, lodiav1alpha1.ConditionAddonsAvailable, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForAccess)
		})
		pause(t, cp)
		setAPIServerReady(t, cp)
		setAddons(t, cp, older)
		setComponents(t, cp, running(version), running("v1.34.2"), running(version))
		appliedAtTheGeneration(t, cp)
		made, err := pass(t, cp, cp.DeepCopy(), answeringFor(t, cp).dial, nil)
		if err != nil {
			t.Fatal(err)
		}
		if !wroteApplied(made, lodiav1alpha1.ReasonWaitingForTarget, `"v1.34.2", is not a version Lodia runs`) {
			t.Fatalf("the pass wrote %+v, want a wait that names v1.34.2", made)
		}
		expectStored(t, cp, older)
	})
}
