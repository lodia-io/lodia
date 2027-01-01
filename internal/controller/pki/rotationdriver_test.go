// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki_test

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

func enforceRotations(t *testing.T) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "charts", "lodia", "files", "policies", "credentialrotations.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	documents := strings.Split(string(raw), "\n---\n")
	if len(documents) != 2 {
		t.Fatalf("the chart's policy file holds %d documents, want the policy and its binding", len(documents))
	}
	policy, binding := &admissionregistrationv1.ValidatingAdmissionPolicy{}, &admissionregistrationv1.ValidatingAdmissionPolicyBinding{}
	if err := yaml.UnmarshalStrict([]byte(documents[0]), policy); err != nil {
		t.Fatal(err)
	}
	if err := yaml.UnmarshalStrict([]byte(documents[1]), binding); err != nil {
		t.Fatal(err)
	}
	for _, obj := range []client.Object{policy, binding} {
		if err := k8s.Create(t.Context(), obj); err != nil && !apierrors.IsAlreadyExists(err) {
			t.Fatal(err)
		}
	}
}

func marked(t *testing.T, o *lodiav1alpha1.CredentialRotation) bool {
	t.Helper()
	got, ok := freshRotation(t, o).Annotations[lodiav1alpha1.DecidedUIDAnnotation]
	if ok && got != string(o.UID) {
		t.Errorf("%s is marked %q, want its own UID %s", o.Name, got, o.UID)
	}
	return ok
}

func expectMarked(t *testing.T, o *lodiav1alpha1.CredentialRotation) {
	t.Helper()
	if !marked(t, o) {
		t.Errorf("%s is not marked", o.Name)
	}
}

func TestOneFirstWriteServesEveryObjectThatWaits(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "queue-one-write")
	all := []*lodiav1alpha1.CredentialRotation{newRotation(t, cp, "week", 604800, ofSigner), newRotation(t, cp, "slow", 7200, ofSigner), newRotation(t, cp, "soon", 600, ofSigner)}
	r.Client = cacheWithout{Client: controller, rotations: []string{"slow"}}
	pass(t, r, clock, cp)
	key := secretOf(t, cp, "dev-kubelet-signer")
	got := map[string]string{}
	for _, name := range []string{"rotation-grace-seconds", "rotation-since"} {
		got[name] = string(key.Data[name])
	}
	if want := map[string]string{"rotation-grace-seconds": "600", "rotation-since": ""}; !maps.Equal(got, want) {
		t.Errorf("the first write recorded %v, want the shortest grace, %v", got, want)
	}
	r.Client = controller
	pass(t, r, clock, cp)
	for _, o := range all {
		if !slices.Contains(uidsOn(key), o.UID) {
			t.Errorf("the first write names %v, without %s", uidsOn(key), o.Name)
		}
		expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing)
		expectMarked(t, o)
	}
}

func TestAnObjectWaitsForTheRotationUnderWayAndStartsByItself(t *testing.T) {
	const then = "; the rotation for this object starts by itself after that"
	cp, r, clock := rotatingTenant(t, "queue-waits")
	first := newRotation(t, cp, "first", 7200, ofSigner)
	next := signerBegun(t, r, clock, cp, first).next
	second := newRotation(t, cp, "second", 7200, ofSigner)
	pass(t, r, clock, cp)
	expectWaits := func(o *lodiav1alpha1.CredentialRotation, want string) {
		t.Helper()
		if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonRotationInProgress); message != want+then {
			t.Errorf("%s says %q, want %q", o.Name, message, want+then)
		}
		if marked(t, o) {
			t.Errorf("%s waits and is marked", o.Name)
		}
	}
	expectWaits(second, "CredentialRotation first is rotating the kubelet signer")
	handedOver(t, r, clock, cp)
	since := sinceOn(t, secretOf(t, cp, "dev-kubelet-signer"))
	clock.SetTime(since)
	reconcileOnce(t, r, cp)
	expectWaits(second, "CredentialRotation first is rotating the kubelet signer, with a grace until "+stampOf(since.Add(2*time.Hour)))

	third := newRotation(t, cp, "third", 1800, ofSigner)
	reconcileOnce(t, r, cp)
	if got := expectRotation(t, first, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared).Status.GraceEndTime; !got.Time.Equal(since.Add(2 * time.Hour)) {
		t.Errorf("beside an object that waits with a grace of half an hour the nodes of the one under way have until %s, want %s", got, since.Add(2*time.Hour))
	}
	const undriven = "a rotation of the kubelet signer that no CredentialRotation drives"
	if message := certificatesReady(t, cp).Message; strings.Contains(message, undriven) {
		t.Errorf("while its object is there CertificatesReady says %q", message)
	}
	if err := k8s.Delete(t.Context(), first); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r, cp)
	if message := certificatesReady(t, cp).Message; !strings.Contains(message, undriven) {
		t.Errorf("beside objects that wait alone CertificatesReady says %q, want %q in it", message, undriven)
	}
	expectWaits(third, "a rotation of the kubelet signer is under way, which no CredentialRotation asks for, with a grace until "+stampOf(since.Add(2*time.Hour)))
	clock.SetTime(since.Add(2 * time.Hour))
	reconcileOnce(t, r, cp)
	if s := readClientCAs(t, cp); len(s.record) != 0 || !s.signer.Equal(next) || s.next != nil {
		t.Fatal("the rotation under way did not end first")
	}
	r.Client = failingApply{Client: controller, secret: "dev-kubelet-signer"}
	reconcileFails(t, r, cp)
	expectRotation(t, second, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates)
	r.Client = controller
	reconcileOnce(t, r, cp)
	if uids := uidsOn(secretOf(t, cp, "dev-kubelet-signer")); readClientCAs(t, cp).next == nil || !slices.Contains(uids, second.UID) || !slices.Contains(uids, third.UID) {
		t.Fatalf("dev-kubelet-signer names %v, want another signer for second and third", uids)
	}
	expectRotation(t, second, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing)
	expectMarked(t, second)
}

func TestARotationWhoseObjectIsDeletedIsToldWithTheCertificates(t *testing.T) {
	for _, c := range []struct {
		name, what string
		change     func(*lodiav1alpha1.CredentialRotationSpec)
	}{
		{"client-ca", "the client CA", func(*lodiav1alpha1.CredentialRotationSpec) {}},
		{"request-ca", "the request CA", ofRequestCA},
		{"sa-key", "the ServiceAccount key", ofServiceAccountKey},
		{"etcd-ca", "the etcd CA", etcdPair.of},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			cp, r, clock := rotatingTenant(t, "queue-deleted-"+c.name)
			o := newRotation(t, cp, "rotate", 3600, c.change)
			pass(t, r, clock, cp)
			if err := k8s.Delete(t.Context(), o); err != nil {
				t.Fatal(err)
			}
			pass(t, r, clock, cp)
			want := "every certificate verifies and is valid beyond its renewal time; a rotation of " + c.what + " that no CredentialRotation drives runs to its end"
			if message := certificatesReady(t, cp).Message; message != want {
				t.Errorf("CertificatesReady says %q, want %q", message, want)
			}
		})
	}
}

func TestTheNextRotationBeginsInThePassAfterTheOneBeforeItIsOver(t *testing.T) {
	type tenant struct {
		*remembered
		first *lodiav1alpha1.CredentialRotation
	}
	const completed = "nothing trusts the old kubelet signer: " + cutOff + ", see " + joinAgain
	completes := func(t *testing.T, k tenant) {
		t.Helper()
		reportTrustLost(t, k.cp)
		if answered := k.pass(t); answered.Err != nil || !answered.Fresh {
			t.Fatalf("the pass after Tenant's report ran: %t (%v), want a run", answered.Fresh, answered.Err)
		}
		if message := readyMessage(t, k.first, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted); message != completed {
			t.Errorf("Completed says %q, want %q", message, completed)
		}
	}
	for _, c := range []struct {
		name string
		ends func(*testing.T, tenant)
		over func(*testing.T, tenant)
	}{
		{"completed", func(*testing.T, tenant) {}, completes},
		{"completed-after-a-pause", func(t *testing.T, k tenant) {
			paused := freshControlPlane(t, k.cp)
			paused.Spec.Paused = new(true)
			if err := k.r.Wait(t.Context(), paused); err != nil {
				t.Fatal(err)
			}
			expectRotation(t, k.first, metav1.ConditionFalse, lodiav1alpha1.ReasonPaused)
		}, completes},
		{"deleted", func(*testing.T, tenant) {}, func(t *testing.T, k tenant) {
			if err := k8s.Delete(t.Context(), k.first); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			cp, r, clock := rotatingTenant(t, "queue-next-"+c.name)
			k := tenant{&remembered{r: r, clock: clock, cp: cp}, newRotation(t, cp, "first", 600, ofSigner)}
			since := signerPrepared(t, r, clock, cp, k.first)
			next := newRotation(t, cp, "next", 604800, ofSigner)
			clock.SetTime(since.Add(10 * time.Minute))
			reconcileOnce(t, r, cp)
			c.ends(t, k)
			k.settle(t)
			s := readClientCAs(t, cp)
			if uids := uidsOn(secretOf(t, cp, "dev-kubelet-signer")); len(s.record) != 0 || s.next != nil || !slices.Equal(uids, []types.UID{k.first.UID}) {
				t.Fatalf("before the API servers have restarted dev-kubelet-signer names %v beside %v, want the first object and no old signer", uids, subjects(s.record))
			}
			want := "CredentialRotation first is rotating the kubelet signer, with a grace until " + stampOf(since.Add(10*time.Minute)) + "; the rotation for this object starts by itself after that"
			if message := readyMessage(t, next, metav1.ConditionFalse, lodiav1alpha1.ReasonRotationInProgress); message != want {
				t.Errorf("the next object says %q, want %q", message, want)
			}

			c.over(t, k)
			if answered := k.pass(t); answered.Err != nil || !answered.Fresh {
				t.Fatalf("the pass after the first object was %s ran: %t (%v), want a run", c.name, answered.Fresh, answered.Err)
			}
			if b := secretOf(t, cp, "dev-kubelet-signer"); readClientCAs(t, cp).next == nil || !slices.Equal(uidsOn(b), []types.UID{next.UID}) || string(b.Data["rotation-grace-seconds"]) != "604800" {
				t.Errorf("dev-kubelet-signer is for %v with a grace of %s, want another signer for the next object alone, with its own", uidsOn(b), b.Data["rotation-grace-seconds"])
			}
			expectRotation(t, next, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing)
		})
	}
}

func TestOnlyAnObjectThatSaysReplaceReplacesALostClientCAAndServesAllThatWait(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "queue-lost")
	first := newRotation(t, cp, "first", 0)
	b := begun(t, r, clock, cp, first)
	waits := newRotation(t, cp, "waits", 0)
	pass(t, r, clock, cp)
	expectRotation(t, waits, metav1.ConditionFalse, lodiav1alpha1.ReasonRotationInProgress)
	paused := freshControlPlane(t, cp)
	paused.Spec.Paused = new(true)
	if err := r.Wait(t.Context(), paused); err != nil {
		t.Fatal(err)
	}
	expectRotation(t, waits, metav1.ConditionFalse, lodiav1alpha1.ReasonPaused)
	deleteSecrets(t, cp, "dev-cakey-client")
	pass(t, r, clock, cp)
	expectRotation(t, first, metav1.ConditionFalse, lodiav1alpha1.ReasonRecordLost)
	if err := r.Wait(t.Context(), paused); err != nil {
		t.Fatal(err)
	}
	expectRotation(t, first, metav1.ConditionFalse, lodiav1alpha1.ReasonRecordLost)
	expectRotation(t, waits, metav1.ConditionFalse, lodiav1alpha1.ReasonPaused)
	replaces := newRotation(t, cp, "replaces", 0, replacing)
	pass(t, r, clock, cp)
	s := readClientCAs(t, cp)
	if uids := uidsOn(s.key); s.ca.Equal(b.ca) || len(s.replaced) != 2 || !slices.Contains(uids, replaces.UID) || !slices.Contains(uids, waits.UID) || slices.Contains(uids, first.UID) {
		t.Errorf("dev-cakey-client holds %s beside %v for %v, want a new client CA beside both of before, for the two that wait", s.ca.Subject.CommonName, subjects(s.replaced), uids)
	}
}

type cacheWithout struct {
	client.Client
	rotations []string
}

func (c cacheWithout) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*lodiav1alpha1.CredentialRotation); ok && slices.Contains(c.rotations, key.Name) {
		return apierrors.NewNotFound(lodiav1alpha1.GroupVersion.WithResource("credentialrotations").GroupResource(), key.Name)
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func (c cacheWithout) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if err := c.Client.List(ctx, list, opts...); err != nil {
		return err
	}
	if rotations, ok := list.(*lodiav1alpha1.CredentialRotationList); ok {
		rotations.Items = slices.DeleteFunc(rotations.Items, func(o lodiav1alpha1.CredentialRotation) bool { return slices.Contains(c.rotations, o.Name) })
	}
	return nil
}

func TestARotationLeavesTheSecretsOfAnotherControlPlaneInItsNamespaceAlone(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "driver-neighbour")
	neighbour := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "prod", Namespace: cp.Namespace}, Spec: cp.Spec}
	if err := k8s.Create(t.Context(), neighbour); err != nil {
		t.Fatal(err)
	}
	publishEndpoint(t, neighbour)
	reconcile(t, r, neighbour)
	before := secretsOf(t, neighbour)
	o := newRotation(t, cp, "rotate", 0)
	clock.SetTime(time.Now().Add(2 * propagation))
	for range 3 {
		reconcileOnce(t, r, neighbour)
	}
	after := secretsOf(t, neighbour)
	for name, s := range after {
		if before[name] == nil || !maps.EqualFunc(before[name].Data, s.Data, bytes.Equal) {
			t.Errorf("a CredentialRotation of ControlPlane dev wrote %s, a Secret of ControlPlane prod", name)
		}
	}
	if len(after) != len(before) {
		t.Errorf("ControlPlane prod has %d Secrets beside a CredentialRotation of ControlPlane dev, want its %d", len(after), len(before))
	}
	begun(t, r, clock, cp, o)
}

type refusedOnce struct {
	client.Client
	refused *bool
	match   func(client.Object) bool
}

func (c refusedOnce) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if !*c.refused && c.match(obj) {
		*c.refused = true
		return errors.New("the API server refused the patch")
	}
	return c.Client.Patch(ctx, obj, patch, opts...)
}

func TestTheMarkFollowsTheSecretThatNamesTheObject(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "driver-mark")
	first := readClientCAs(t, cp)
	o := newRotation(t, cp, "rotate", 0)
	r.Client = failingApply{Client: controller, secret: "dev-cakey-client"}
	reconcileFails(t, r, cp)
	if marked(t, o) {
		t.Fatal("the object was marked before a Secret named it")
	}
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates)
	refused := false
	r.Client = refusedOnce{Client: controller, refused: &refused, match: func(obj client.Object) bool {
		_, ok := obj.(*lodiav1alpha1.CredentialRotation)
		return ok
	}}
	reconcileFails(t, r, cp)
	b := readClientCAs(t, cp)
	if b.ca.Equal(first.ca) || !slices.Equal(uidsOn(b.key), []types.UID{o.UID}) || marked(t, o) {
		t.Fatal("a refused mark left no new client CA for the object, or a mark")
	}
	r.Client = controller
	pass(t, r, clock, cp)
	expectMarked(t, o)
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
	if !readClientCAs(t, cp).ca.Equal(b.ca) {
		t.Error("the run after a refused mark started another rotation")
	}
}

func TestWhatEndsAnObjectForGoodIsWrittenOnlyOnceItsMarkIs(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "driver-refusal-mark")
	o := newRotation(t, cp, "rotate", 0)
	refused := false
	r.Reader = withoutPolicy{Reader: apiReader}
	r.Client = refusedOnce{Client: controller, refused: &refused, match: func(obj client.Object) bool { return obj.GetName() == o.Name }}
	reconcileFails(t, r, cp)
	r.Client = controller
	if ready := meta.FindStatusCondition(freshRotation(t, o).Status.Conditions, lodiav1alpha1.ConditionReady); ready != nil {
		t.Errorf("the object reads %s after its mark was refused, want no Ready until it is marked", ready.Reason)
	}
	pass(t, r, clock, cp)
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPolicyNotEnforced)
	expectMarked(t, o)
	r.Reader = apiReader
	copied := restoredCopy(t, o)
	pass(t, r, clock, cp)
	expectRecordLostOfACopy(t, copied, o)
	if uids := uidsOn(secretOf(t, cp, "dev-cakey-client")); len(uids) != 0 {
		t.Errorf("a refused object restored through the API started a rotation for %v", uids)
	}
}

func TestACompletedObjectIsLeftAsItIsAndNotNamedByTheNextRotation(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "driver-completed")
	first := newRotation(t, cp, "first", 0)
	ended(t, r, clock, cp, first)
	done := freshRotation(t, first).ResourceVersion
	paused := freshControlPlane(t, cp)
	paused.Spec.Paused = new(true)
	if err := r.Wait(t.Context(), paused); err != nil {
		t.Fatal(err)
	}
	begun(t, r, clock, cp, newRotation(t, cp, "second", 0))
	if got := freshRotation(t, first).ResourceVersion; got != done {
		t.Errorf("the Completed object was written again, from version %s to %s", done, got)
	}
}

func TestAnObjectRestoredWithAnotherUIDOrAWipedStatusStartsNothing(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "driver-restored")
	o := newRotation(t, cp, "rotate", 0)
	ca := ended(t, r, clock, cp, o).ca
	fresh := freshRotation(t, o)
	fresh.Status = lodiav1alpha1.CredentialRotationStatus{}
	if err := k8s.Status().Update(t.Context(), fresh); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r, cp)
	expectRotation(t, o, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
	copied := restoredCopy(t, o)
	reconcileOnce(t, r, cp)
	expectRecordLostOfACopy(t, copied, o)
	if !readClientCAs(t, cp).ca.Equal(ca) {
		t.Error("a copy or a wiped status started a rotation")
	}
}

const recordLost = "Lodia has already acted on this object or refused it, and no Secret records a rotation for it, so it rotates nothing more: create another if the credential still has to be rotated"

func expectRecordLostOfACopy(t *testing.T, copied, decided *lodiav1alpha1.CredentialRotation) {
	t.Helper()
	want := "this object is a copy of one that Lodia has acted on already (UID " + string(decided.UID) + "), so it rotates nothing: create another only if the credential still has to be rotated"
	if message := readyMessage(t, copied, metav1.ConditionFalse, lodiav1alpha1.ReasonRecordLost); message != want {
		t.Errorf("RecordLost of the copy says %q, want %q", message, want)
	}
}

func restoredCopy(t *testing.T, o *lodiav1alpha1.CredentialRotation) *lodiav1alpha1.CredentialRotation {
	t.Helper()
	stored := freshRotation(t, o)
	if err := k8s.Delete(t.Context(), stored); err != nil {
		t.Fatal(err)
	}
	copied := &lodiav1alpha1.CredentialRotation{ObjectMeta: metav1.ObjectMeta{Name: stored.Name + "-restored", Namespace: stored.Namespace, Annotations: stored.Annotations}, Spec: stored.Spec}
	if err := k8s.Create(t.Context(), copied); err != nil {
		t.Fatal(err)
	}
	return copied
}

type withoutPolicy struct {
	client.Reader
	fails error
}

func (r withoutPolicy) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if key.Name == lodiav1alpha1.CredentialRotationPolicy {
		return cmp.Or[error](r.fails, apierrors.NewNotFound(admissionregistrationv1.Resource("validatingadmissionpolicies"), key.Name))
	}
	return r.Reader.Get(ctx, key, obj, opts...)
}

func TestNoRotationBeginsWhileItsPolicyCannotBeRead(t *testing.T) {
	cp, r, _ := rotatingTenant(t, "driver-policy-unread")
	newRotation(t, cp, "rotate", 0)
	before := readClientCAs(t, cp).ca
	r.Reader = withoutPolicy{Reader: apiReader, fails: errors.New("the API server is down")}
	if _, err := attempt(t, r, cp); err == nil {
		t.Error("a run that could not read the policy ended without an error")
	}
	if !readClientCAs(t, cp).ca.Equal(before) {
		t.Error("a rotation began although nobody could tell whether the policy had checked its object")
	}
}

func TestPolicyNotEnforcedRefusesNoObjectThatHasBeenToldItsTurnUnlessItsSpecChanged(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "driver-policy")
	under := newRotation(t, cp, "under-way", 3600, ofSigner)
	signerBegun(t, r, clock, cp, under)
	told, changed := newRotation(t, cp, "told", 3600, ofSigner), newRotation(t, cp, "changed", 3600, ofSigner)
	pass(t, r, clock, cp)
	expectRotation(t, told, metav1.ConditionFalse, lodiav1alpha1.ReasonRotationInProgress)
	expectRotation(t, changed, metav1.ConditionFalse, lodiav1alpha1.ReasonRotationInProgress)
	r.Reader = withoutPolicy{Reader: apiReader}
	lowerGrace(t, changed, 60)
	pass(t, r, clock, cp)
	expectRotation(t, told, metav1.ConditionFalse, lodiav1alpha1.ReasonRotationInProgress)
	expectRotation(t, under, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing)
	if message := readyMessage(t, changed, metav1.ConditionFalse, lodiav1alpha1.ReasonPolicyNotEnforced); !strings.Contains(message, "the ValidatingAdmissionPolicy does not exist") {
		t.Errorf("PolicyNotEnforced says %q", message)
	}
	expectMarked(t, changed)
}

func TestAnObjectThatWasCheckedIsNotCheckedAgainAfterAPauseNorBesideALostKey(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "driver-policy-paused")
	signerBegun(t, r, clock, cp, newRotation(t, cp, "under-way", 3600, ofSigner))
	deleteSecrets(t, cp, "dev-cakey-client")
	turn, lost := newRotation(t, cp, "turn", 3600, ofSigner), newRotation(t, cp, "lost", 0)
	expectWaits := func(when string) {
		t.Helper()
		pass(t, r, clock, cp)
		for o, want := range map[*lodiav1alpha1.CredentialRotation]string{turn: lodiav1alpha1.ReasonRotationInProgress, lost: lodiav1alpha1.ReasonWaitingForCertificates} {
			if ready := meta.FindStatusCondition(freshRotation(t, o).Status.Conditions, lodiav1alpha1.ConditionReady); ready == nil || ready.Reason != want {
				t.Errorf("%s %s says %+v, want %s", when, o.Name, ready, want)
			}
		}
	}
	expectWaits("before the pause")
	paused := freshControlPlane(t, cp)
	paused.Spec.Paused = new(true)
	later := newRotation(t, cp, "later", 3600, ofSigner)
	if err := r.Wait(t.Context(), paused); err != nil {
		t.Fatal(err)
	}
	for _, o := range []*lodiav1alpha1.CredentialRotation{turn, lost, later} {
		expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPaused)
	}
	r.Reader = withoutPolicy{Reader: apiReader}
	expectWaits("after the pause, without the policy that checked it,")
	expectRotation(t, later, metav1.ConditionFalse, lodiav1alpha1.ReasonPolicyNotEnforced)
	expectWaits("a pass later")
}

func TestACandidateThatWaitedAcrossAPolicyCreatedAgainIsOnePKICannotTellWasChecked(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "driver-policy-again")
	fresh := freshControlPlane(t, cp)
	fresh.Spec.Paused = new(true)
	if err := k8s.Update(t.Context(), fresh); err != nil {
		t.Fatal(err)
	}
	o := newRotation(t, cp, "rotate", 0)
	if err := r.Wait(t.Context(), freshControlPlane(t, cp)); err != nil {
		t.Fatal(err)
	}
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPaused)
	time.Sleep(time.Until(o.CreationTimestamp.Add(1100 * time.Millisecond)))
	for _, obj := range []client.Object{
		&admissionregistrationv1.ValidatingAdmissionPolicyBinding{ObjectMeta: metav1.ObjectMeta{Name: lodiav1alpha1.CredentialRotationPolicy}},
		&admissionregistrationv1.ValidatingAdmissionPolicy{ObjectMeta: metav1.ObjectMeta{Name: lodiav1alpha1.CredentialRotationPolicy}},
	} {
		if err := k8s.Delete(t.Context(), obj); err != nil {
			t.Fatal(err)
		}
	}
	enforceRotations(t)
	fresh = freshControlPlane(t, cp)
	fresh.Spec.Paused = nil
	if err := k8s.Update(t.Context(), fresh); err != nil {
		t.Fatal(err)
	}
	pass(t, r, clock, cp)
	want := "Lodia cannot tell whether the admission policy credentialrotations.lodia.io checked this object: the object was created less than 0s after the policy as it stands, or before it; nothing is rotated for it, create another object once the policy is in place"
	if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPolicyNotEnforced); message != want {
		t.Errorf("PolicyNotEnforced says %q, want %q", message, want)
	}
	expectMarked(t, o)
	pass(t, r, clock, cp)
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPolicyNotEnforced)
}

type staleList struct {
	client.Client
}

func (c staleList) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if err := c.Client.List(ctx, list, opts...); err != nil {
		return err
	}
	if rotations, ok := list.(*lodiav1alpha1.CredentialRotationList); ok {
		for i := range rotations.Items {
			rotations.Items[i].Annotations = nil
			rotations.Items[i].Status = lodiav1alpha1.CredentialRotationStatus{}
		}
	}
	return nil
}

func TestAStartIsDecidedOnTheObjectsAsTheAPIServerHoldsThem(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "driver-stale")
	ended(t, r, clock, cp, newRotation(t, cp, "rotate", 0))
	updateSecret(t, cp, "dev-cakey-client", func(s *corev1.Secret) { s.Data["rotation-uid"] = []byte("another-uid") })
	ca := readClientCAs(t, cp).ca
	r.Client = staleList{Client: controller}
	reconcileOnce(t, r, cp)
	if !readClientCAs(t, cp).ca.Equal(ca) {
		t.Fatal("an object the cache shows unmarked and without its final condition started a rotation")
	}
}

func TestAnObjectFromBeforeTheFirstRunOfItsTenantWaitsForTheFirstClientCA(t *testing.T) {
	cp := controlPlane(t, "driver-first-run")
	publishEndpoint(t, cp)
	r, clock := longLived(), clocktesting.NewFakePassiveClock(time.Now())
	r.Clock, r.SignerPropagation = clock, propagation
	o := newRotation(t, cp, "rotate", 0)
	r.Client = failingApply{Client: controller, secret: "dev-cakey-client"}
	reconcileFails(t, r, cp)
	if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates); message != "CertificatesReady of ControlPlane dev says what is missing" {
		t.Errorf("while the first client CA cannot be written the object says %q", message)
	}
	r.Client = controller
	pass(t, r, clock, cp)
	if s := readClientCAs(t, cp); len(uidsOn(s.key)) != 0 {
		t.Fatalf("the first client CA is for %v, want it for nobody", uidsOn(s.key))
	}
	begun(t, r, clock, cp, o)
}

func TestTheFirstKubeletSignerServesAnObjectFromBeforeIt(t *testing.T) {
	cp := controlPlane(t, "driver-first-signer")
	publishEndpoint(t, cp)
	r, clock := longLived(), clocktesting.NewFakePassiveClock(time.Now())
	r.Clock, r.SignerPropagation = clock, propagation
	o := newRotation(t, cp, "rotate", 3600, ofSigner)
	pass(t, r, clock, cp)
	first := readClientCAs(t, cp)
	if uids := uidsOn(secretOf(t, cp, "dev-kubelet-signer")); first.signer == nil || first.next != nil || !slices.Equal(uids, []types.UID{o.UID}) {
		t.Fatalf("the first kubelet signer is for %v, want one that signs, for %s", uids, o.UID)
	}
	reportTrustLost(t, cp)
	clock.SetTime(clock.Now().Add(propagation + 2*time.Second))
	reconcileOnce(t, r, cp)
	expectRotation(t, o, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
	if s := readClientCAs(t, cp); !s.signer.Equal(first.signer) || s.next != nil {
		t.Error("a second signer was made for the object")
	}
}

func TestAnObjectOlderThanItsControlPlaneIsControlPlaneNotFoundForGood(t *testing.T) {
	if err := client.IgnoreAlreadyExists(k8s.Create(t.Context(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "driver-older"}})); err != nil {
		t.Fatal(err)
	}
	o := newRotation(t, &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "driver-older"}}, "rotate", 0)
	time.Sleep(time.Until(o.CreationTimestamp.Add(1100 * time.Millisecond)))
	cp := controlPlane(t, "driver-older")
	publishEndpoint(t, cp)
	r, clock := longLived(), clocktesting.NewFakePassiveClock(time.Now())
	r.Clock, r.SignerPropagation = clock, propagation
	r.Client = refusingMarks(k8s.(client.WithWatch))
	if _, err := attempt(t, r, cp); err != nil {
		t.Fatal(err)
	}
	if marked(t, o) {
		t.Fatal("the first run marked the object")
	}
	r.Client = controller
	pass(t, r, clock, cp)
	if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonControlPlaneNotFound); !strings.HasSuffix(message, ", after this object, so this object rotates nothing: create another if a credential of this ControlPlane has to be rotated") {
		t.Errorf("the object older than its ControlPlane says %q, want when to create another", message)
	}
	expectMarked(t, o)
	pass(t, r, clock, cp)
	if len(uidsOn(secretOf(t, cp, "dev-cakey-client"))) != 0 {
		t.Fatal("an object older than its ControlPlane started a rotation")
	}
}
