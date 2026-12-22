// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki_test

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/yaml"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/operator"
	"go.lodia.io/lodia/internal/testenv"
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

func uidOn(t *testing.T, s *corev1.Secret) types.UID {
	t.Helper()
	return types.UID(s.Data["rotation-uid"])
}

func TestTheOldestCandidateStartsAndTheOthersAreRefused(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "driver-oldest")
	older := newRotation(t, cp, "zz-older", 0)
	time.Sleep(time.Until(older.CreationTimestamp.Add(1100 * time.Millisecond)))
	newer := newRotation(t, cp, "aa-newer", 0)
	pass(t, r, clock, cp)
	if got := uidOn(t, readClientCAs(t, cp).next); got != older.UID {
		t.Fatalf("the staged CA names %s, want the oldest object %s", got, older.UID)
	}
	expectRotation(t, older, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing)
	expectMarked(t, older)
	expectRotation(t, newer, metav1.ConditionFalse, lodiav1alpha1.ReasonRotationInProgress)
	expectMarked(t, newer)
}

func TestTwoCandidatesOfOneSecondStartByName(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "driver-same-second")
	b := newRotation(t, cp, "b", 0)
	a := newRotation(t, cp, "a", 0)
	pass(t, r, clock, cp)
	want := a
	if b.CreationTimestamp.Before(&a.CreationTimestamp) {
		want = b
	}
	if got := uidOn(t, readClientCAs(t, cp).next); got != want.UID {
		t.Fatalf("the staged CA names %s, want %s", got, want.Name)
	}
}

func TestACandidateBesideADriverIsRefusedThroughTheEnd(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "driver-beside")
	o := newRotation(t, cp, "rotate", 0)
	p := promoted(t, r, clock, cp, staged(t, r, clock, cp, o))
	beside := newRotation(t, cp, "beside", 0)
	pass(t, r, clock, cp)
	expectRotation(t, beside, metav1.ConditionFalse, lodiav1alpha1.ReasonRotationInProgress)
	expectMarked(t, beside)
	if again := readClientCAs(t, cp); uidOn(t, again.key) != o.UID || !again.ca.Equal(p.ca) {
		t.Error("a refused object changed the rotation")
	}
	clock.SetTime(time.Now().Add(15*time.Minute + 2*time.Second))
	reconcileOnce(t, r, cp)
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
	end := newRotation(t, cp, "at-the-end", 0)
	reconcileOnce(t, r, cp)
	expectRotation(t, end, metav1.ConditionFalse, lodiav1alpha1.ReasonRotationInProgress)
	if readClientCAs(t, cp).next != nil {
		t.Error("an object started a rotation beside a driver at its end")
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

func TestADriverTheCacheDoesNotShowKeepsItsRotation(t *testing.T) {
	for i, c := range []struct {
		name, reason string
		since        time.Duration
	}{
		{"while both client CAs are trusted", lodiav1alpha1.ReasonPrepared, 0},
		{"at its end", lodiav1alpha1.ReasonCompleting, 15*time.Minute + 2*time.Second},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp, r, clock := rotatingTenant(t, "driver-unseen-"+strconv.Itoa(i))
			o := newRotation(t, cp, "rotate", 0)
			p := promoted(t, r, clock, cp, staged(t, r, clock, cp, o))
			clock.SetTime(time.Now().Add(c.since))
			reconcileOnce(t, r, cp)
			expectRotation(t, o, metav1.ConditionFalse, c.reason)
			second, unseen := newRotation(t, cp, "second", 0), newRotation(t, cp, "unseen", 0)
			r.Client = cacheWithout{Client: controller, rotations: []string{o.Name, unseen.Name}}
			reconcileOnce(t, r, cp)
			s := readClientCAs(t, cp)
			if s.next != nil || !s.ca.Equal(p.ca) {
				t.Error("an object started a second rotation beside a driver that the API server shows and the cache does not")
			}
			if got := uidOn(t, s.key); got != o.UID {
				t.Errorf("dev-cakey-client names %s, want the driver %s, which the API server shows and the cache does not", got, o.UID)
			}
			expectRotation(t, second, metav1.ConditionFalse, lodiav1alpha1.ReasonRotationInProgress)
			expectRotation(t, unseen, metav1.ConditionFalse, lodiav1alpha1.ReasonRotationInProgress)
			r.Client = controller
			reconcileOnce(t, r, cp)
			expectRotation(t, unseen, metav1.ConditionFalse, lodiav1alpha1.ReasonRotationInProgress)
		})
	}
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
	staged(t, r, clock, cp, o)
}

func TestAnObjectCreatedBesideATenantAtRestStartsItsRotation(t *testing.T) {
	cp := controlPlane(t, "driver-watch")
	publishEndpoint(t, cp)
	options, err := operator.Cache(false, operator.DiscoveryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	options.NewInformer = testenv.Within(cp.Namespace)
	options.ReaderFailOnMissingInformer = true
	mgr, err := ctrl.NewManager(controllerCfg, ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		Cache:                  options,
		Controller:             config.Controller{SkipNameValidation: new(true)},
	})
	if err != nil {
		t.Fatal(err)
	}
	r := longLived()
	recorded, err := testenv.Records(mgr, operator.Served{})
	if err != nil {
		t.Fatal(err)
	}
	r.Record, r.Client, r.Reader = recorded()
	r.SignerPropagation = propagation
	if err := r.SetupWithManager(mgr, 1); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	waitFor(t, 30*time.Second, func() bool {
		c := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady)
		return c != nil && c.Reason == lodiav1alpha1.ReasonIssued
	})
	settled(t, cp)
	o := newRotation(t, cp, "rotate", 0)
	for deadline := time.Now().Add(10 * time.Second); secretsOf(t, cp)["dev-cakey-client-next"] == nil; time.Sleep(100 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("a CredentialRotation created beside a tenant at rest started nothing within ten seconds")
		}
	}
	if got := uidOn(t, secretOf(t, cp, "dev-cakey-client-next")); got != o.UID {
		t.Errorf("the staged CA names %s, want the object %s", got, o.UID)
	}
}

func TestATakeOverOnlyLowersTheTime(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "driver-take-over")
	o := newRotation(t, cp, "rotate", 7200, revoking)
	s := staged(t, r, clock, cp, o)
	start := s.staged.NotBefore.Add(certs.Backdate)
	if err := k8s.Delete(t.Context(), o); err != nil {
		t.Fatal(err)
	}
	hurry := newRotation(t, cp, "hurry", 600, revoking)
	pass(t, r, clock, cp)
	next := readClientCAs(t, cp).next
	if uidOn(t, next) != hurry.UID || !distrustOn(t, next).Equal(start.Add(10*time.Minute)) {
		t.Fatalf("the take-over left UID %s and time %s, want %s and %s", uidOn(t, next), distrustOn(t, next), hurry.UID, start.Add(10*time.Minute))
	}
	expectRotation(t, hurry, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing)
	expectMarked(t, hurry)
	if err := k8s.Delete(t.Context(), hurry); err != nil {
		t.Fatal(err)
	}
	slow := newRotation(t, cp, "slow", 9000, revoking)
	p := promoted(t, r, clock, cp, s)
	if uidOn(t, p.key) != slow.UID || !distrustOn(t, p.key).Equal(start.Add(10*time.Minute)) {
		t.Fatalf("a take-over with a longer grace left UID %s and time %s, want %s and %s", uidOn(t, p.key), distrustOn(t, p.key), slow.UID, start.Add(10*time.Minute))
	}
}

func TestAPassThatFinishesAPromotionKeepsTheTakeOverItsFirstWriteRecorded(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "driver-half-take-over")
	o := newRotation(t, cp, "rotate", 3600, revoking)
	s := staged(t, r, clock, cp, o)
	start := s.staged.NotBefore.Add(certs.Backdate)
	if err := k8s.Delete(t.Context(), o); err != nil {
		t.Fatal(err)
	}
	hurry := newRotation(t, cp, "hurry", 600, revoking)
	backdateSecret(t, cp, "dev-client-ca", propagation+2*time.Second)
	r.Client = failingApply{Client: controller, secret: "dev-kubelet-signer"}
	reconcileFails(t, r, cp)
	r.Client = controller
	half := readClientCAs(t, cp)
	if !half.ca.Equal(s.staged) || half.next == nil {
		t.Fatal("the refused signer write did not leave the promotion half done")
	}
	if uidOn(t, half.key) != hurry.UID || !distrustOn(t, half.key).Equal(start.Add(10*time.Minute)) {
		t.Fatalf("the promotion's first write recorded UID %s and time %s, want %s and %s", uidOn(t, half.key), distrustOn(t, half.key), hurry.UID, start.Add(10*time.Minute))
	}
	expectRotation(t, hurry, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing)
	expectMarked(t, hurry)
	lowerGrace(t, hurry, 0)
	pass(t, r, clock, cp)
	done := readClientCAs(t, cp)
	if done.next != nil || !done.signer.Equal(s.stagedSigner) {
		t.Fatal("the next pass did not finish the promotion")
	}
	if uidOn(t, done.key) != hurry.UID || !distrustOn(t, done.key).Equal(start) {
		t.Errorf("the pass that finished the promotion left UID %s and time %s, want the taker %s, lowered to %s", uidOn(t, done.key), distrustOn(t, done.key), hurry.UID, start)
	}
	expectRotation(t, hurry, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
	expectMarked(t, hurry)
	if err := k8s.Delete(t.Context(), hurry); err != nil {
		t.Fatal(err)
	}
	pass(t, r, clock, cp)
	if got := distrustOn(t, readClientCAs(t, cp).key); !got.Equal(start) {
		t.Errorf("with the taker deleted the rotation runs to %s, want %s", got, start)
	}
}

func TestAPassThatFinishesAPromotionKeepsTheLoweringItsFirstWriteRecorded(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "driver-half-lowered")
	o := newRotation(t, cp, "rotate", 3600, revoking)
	s := staged(t, r, clock, cp, o)
	start := s.staged.NotBefore.Add(certs.Backdate)
	lowerGrace(t, o, 0)
	backdateSecret(t, cp, "dev-client-ca", propagation+2*time.Second)
	r.Client = failingApply{Client: controller, secret: "dev-kubelet-signer"}
	reconcileFails(t, r, cp)
	r.Client = controller
	half := readClientCAs(t, cp)
	if !half.ca.Equal(s.staged) || half.next == nil || !distrustOn(t, half.key).Equal(start) || !distrustOn(t, half.next).Equal(start.Add(time.Hour)) {
		t.Fatal("the refused signer write did not leave the promotion half done with the lowered time on dev-cakey-client alone")
	}
	if err := k8s.Delete(t.Context(), o); err != nil {
		t.Fatal(err)
	}
	pass(t, r, clock, cp)
	done := readClientCAs(t, cp)
	if done.next != nil {
		t.Fatal("the next pass did not finish the promotion")
	}
	if got := distrustOn(t, done.key); !got.Equal(start) {
		t.Errorf("the pass that finished the promotion raised the time on dev-cakey-client from %s to %s", start, got)
	}
}

func TestAPassThatFinishesAPromotionAndCannotDeleteTheKeySecretReadsTheTakeOverFromIt(t *testing.T) {
	for _, why := range []string{"refused", "terminating"} {
		t.Run(why, func(t *testing.T) {
			t.Parallel()
			cp, r, clock := rotatingTenant(t, "driver-half-undeleted-"+why)
			o := newRotation(t, cp, "rotate", 0)
			s := staged(t, r, clock, cp, o)
			if err := k8s.Delete(t.Context(), o); err != nil {
				t.Fatal(err)
			}
			hurry := newRotation(t, cp, "hurry", 0)
			backdateSecret(t, cp, "dev-client-ca", propagation+2*time.Second)
			r.Client = failingApply{Client: controller, secret: "dev-kubelet-signer"}
			reconcileFails(t, r, cp)
			r.Client = controller
			half := readClientCAs(t, cp)
			if !half.ca.Equal(s.staged) || half.next == nil || uidOn(t, half.key) != hurry.UID || uidOn(t, half.next) != o.UID {
				t.Fatal("the refused signer write did not leave the promotion half done with the taker on dev-cakey-client alone")
			}
			expectRotation(t, hurry, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing)
			expectMarked(t, hurry)
			key := half.key.DeepCopy()
			key.Immutable = new(true)
			passes := 1
			switch why {
			case "refused":
				if err := k8s.Update(t.Context(), key); err != nil {
					t.Fatal(err)
				}
				cluster := secretOf(t, cp, "dev-cakey-cluster")
				delete(cluster.Annotations, lodiav1alpha1.DataHashAnnotation)
				if err := k8s.Update(t.Context(), cluster); err != nil {
					t.Fatal(err)
				}
				r.Client = failingApply{Client: controller, secret: "dev-cakey-cluster"}
			default:
				key.Data[lodiav1alpha1.TLSPrivateKeyKey] = []byte("lost")
				key.Finalizers = append(key.Finalizers, "example.com/hold")
				if err := k8s.Update(t.Context(), key); err != nil {
					t.Fatal(err)
				}
				if err := k8s.Delete(t.Context(), key); err != nil {
					t.Fatal(err)
				}
				passes = 2
			}
			for range passes {
				reconcileFails(t, r, cp)
				if after := secretOf(t, cp, "dev-cakey-client"); after.UID != half.key.UID || uidOn(t, after) != hurry.UID {
					t.Fatalf("dev-cakey-client is %s naming %s, want %s untouched, naming %s", after.UID, uidOn(t, after), half.key.UID, hurry.UID)
				}
				expectRotation(t, hurry, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing)
			}
		})
	}
}

func TestAnObjectWhoseStagedSecretAStartCannotDeleteIsNotRecordLost(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "driver-stage-undeleted")
	o := newRotation(t, cp, "rotate", 0)
	pass(t, r, clock, cp)
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing)
	expectMarked(t, o)
	next := secretOf(t, cp, "dev-cakey-client-next")
	next.Data[lodiav1alpha1.TLSCertKey] = []byte("garbage")
	next.Immutable = new(true)
	if err := k8s.Update(t.Context(), next); err != nil {
		t.Fatal(err)
	}
	newRotation(t, cp, "start", 0)
	cluster := secretOf(t, cp, "dev-cakey-cluster")
	delete(cluster.Annotations, lodiav1alpha1.DataHashAnnotation)
	if err := k8s.Update(t.Context(), cluster); err != nil {
		t.Fatal(err)
	}
	r.Client = failingApply{Client: controller, secret: "dev-cakey-cluster"}
	reconcileFails(t, r, cp)
	if after := secretOf(t, cp, "dev-cakey-client-next"); after.UID != next.UID || uidOn(t, after) != o.UID {
		t.Fatalf("dev-cakey-client-next is %s naming %s, want %s untouched, naming %s", after.UID, uidOn(t, after), next.UID, o.UID)
	}
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing)
}

func TestATakeOverByAnObjectThatAsksOtherwiseIsRefused(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "driver-otherwise")
	o := newRotation(t, cp, "rotate", 0)
	staged(t, r, clock, cp, o)
	if err := k8s.Delete(t.Context(), o); err != nil {
		t.Fatal(err)
	}
	revoke := newRotation(t, cp, "revoke", 0, func(s *lodiav1alpha1.CredentialRotationSpec) {
		s.KubeletCertificates = lodiav1alpha1.KubeletCertificatesRevoke
	})
	pass(t, r, clock, cp)
	expectRotation(t, revoke, metav1.ConditionFalse, lodiav1alpha1.ReasonRotationInProgress)
	expectMarked(t, revoke)
	if next := readClientCAs(t, cp).next; uidOn(t, next) != o.UID || len(next.Data["rotation-kubelet-certificates"]) != 0 {
		t.Error("an object that asks for other kubelet certificates took the rotation over")
	}
}

func TestATakeOverWaitsUnmarkedWhileTheClientCAsKeyCannotBeReadAndTakesOverOnceItsCopyIsBack(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "driver-take-over-lost")
	o := newRotation(t, cp, "rotate", 0)
	p := promoted(t, r, clock, cp, staged(t, r, clock, cp, o))
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
	copied := p.key.DeepCopy()
	if err := k8s.Delete(t.Context(), o); err != nil {
		t.Fatal(err)
	}
	lost := secretOf(t, cp, "dev-cakey-client")
	lost.Data[lodiav1alpha1.TLSPrivateKeyKey] = []byte("lost")
	if err := k8s.Update(t.Context(), lost); err != nil {
		t.Fatal(err)
	}
	hurry := newRotation(t, cp, "hurry", 0)
	otherwise := newRotation(t, cp, "otherwise", 0, revoking)
	pass(t, r, clock, cp)
	for _, conditionType := range []string{lodiav1alpha1.ConditionCertificatesReady, lodiav1alpha1.ConditionCAValidityAcceptable} {
		expectMessage(t, cp, conditionType, lodiav1alpha1.ReasonCAMissing, "missing or unreadable CA key: client; restore it, nothing it signs is written; the rotation of the client CA under way waits for the copy of dev-cakey-client taken once it held replaced.crt, when the rotation read Prepared: put that copy back, and a copy of dev-cakey-client taken before its last rotation is not the way back")
	}
	if message := readyMessage(t, hurry, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates); !strings.Contains(message, "dev-cakey-client") || !strings.Contains(message, "Prepared") {
		t.Errorf("the object that would take the rotation over says %q, want the unreadable key and the copy taken at Prepared named", message)
	}
	if marked(t, hurry) {
		t.Error("an object waiting to take the rotation over was marked")
	}
	expectRotation(t, otherwise, metav1.ConditionFalse, lodiav1alpha1.ReasonRotationInProgress)
	expectMarked(t, otherwise)
	if uidOn(t, secretOf(t, cp, "dev-cakey-client")) != o.UID {
		t.Fatal("a take-over was recorded while the client CA's key could not be read")
	}
	putBack(t, cp, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: copied.Name, Labels: copied.Labels}, Type: copied.Type, Data: copied.Data})
	pass(t, r, clock, cp)
	if got := uidOn(t, secretOf(t, cp, "dev-cakey-client")); got != hurry.UID {
		t.Fatalf("dev-cakey-client names %s once its copy is back, want %s", got, hurry.UID)
	}
	expectRotation(t, hurry, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
	expectMarked(t, hurry)
}

func TestATakeOverWhoseWriteFailsIsNeitherMarkedNorRefusedAndTakesOverOnTheNextPass(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "driver-take-over-refused")
	o := newRotation(t, cp, "rotate", 0)
	promoted(t, r, clock, cp, staged(t, r, clock, cp, o))
	if err := k8s.Delete(t.Context(), o); err != nil {
		t.Fatal(err)
	}
	hurry := newRotation(t, cp, "hurry", 0)
	younger := newRotation(t, cp, "younger", 0)
	r.Client = failingApply{Client: controller, secret: "dev-cakey-client"}
	reconcileFails(t, r, cp)
	r.Client = controller
	for _, waiting := range []*lodiav1alpha1.CredentialRotation{hurry, younger} {
		if ready := meta.FindStatusCondition(freshRotation(t, waiting).Status.Conditions, lodiav1alpha1.ConditionReady); ready != nil || marked(t, waiting) {
			t.Fatalf("%s reads %+v and is marked %t after the write of the take-over failed, want neither, for the next pass", waiting.Name, ready, marked(t, waiting))
		}
	}
	pass(t, r, clock, cp)
	if got := uidOn(t, secretOf(t, cp, "dev-cakey-client")); got != hurry.UID {
		t.Fatalf("dev-cakey-client names %s, want the older object %s", got, hurry.UID)
	}
	expectRotation(t, hurry, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
	expectMarked(t, hurry)
	expectRotation(t, younger, metav1.ConditionFalse, lodiav1alpha1.ReasonRotationInProgress)
	expectMarked(t, younger)
}

func TestATakeOverOfARotationOverALostKeyWhoseWriteFailsWaitsForTheNextPass(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "driver-take-over-lost-refused")
	lost := secretOf(t, cp, "dev-cakey-client")
	lost.Data[lodiav1alpha1.TLSPrivateKeyKey] = []byte("lost")
	if err := k8s.Update(t.Context(), lost); err != nil {
		t.Fatal(err)
	}
	o := newRotation(t, cp, "rotate", 0)
	pass(t, r, clock, cp)
	pass(t, r, clock, cp)
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing)
	if err := k8s.Delete(t.Context(), o); err != nil {
		t.Fatal(err)
	}
	hurry := newRotation(t, cp, "hurry", 0)
	r.Client = failingApply{Client: controller, secret: "dev-cakey-client-next"}
	reconcileFails(t, r, cp)
	r.Client = controller
	if ready := meta.FindStatusCondition(freshRotation(t, hurry).Status.Conditions, lodiav1alpha1.ConditionReady); ready != nil || marked(t, hurry) {
		t.Fatalf("hurry reads %+v and is marked %t after the write of the take-over failed, want neither, for the next pass", ready, marked(t, hurry))
	}
	pass(t, r, clock, cp)
	if got := uidOn(t, secretOf(t, cp, "dev-cakey-client-next")); got != hurry.UID {
		t.Fatalf("dev-cakey-client-next names %s, want %s", got, hurry.UID)
	}
	expectRotation(t, hurry, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing)
	expectMarked(t, hurry)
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
	o := newRotation(t, cp, "rotate", 0)
	r.Client = failingApply{Client: controller, secret: "dev-cakey-client-next"}
	reconcileFails(t, r, cp)
	if marked(t, o) {
		t.Fatal("the object was marked before a Secret named it")
	}
	refused := false
	r.Client = refusedOnce{Client: controller, refused: &refused, match: func(obj client.Object) bool {
		_, ok := obj.(*lodiav1alpha1.CredentialRotation)
		return ok
	}}
	reconcileFails(t, r, cp)
	if uidOn(t, readClientCAs(t, cp).next) != o.UID || marked(t, o) {
		t.Fatal("a refused mark left no staged CA naming the object, or a mark")
	}
	r.Client = controller
	pass(t, r, clock, cp)
	expectMarked(t, o)
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing)
	if uidOn(t, readClientCAs(t, cp).next) != o.UID {
		t.Error("the pass after a refused mark staged another rotation")
	}
}

func TestARefusalIsWrittenOnlyOnceItsMarkIs(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "driver-refusal-mark")
	o := newRotation(t, cp, "rotate", 0)
	s := staged(t, r, clock, cp, o)
	beside := newRotation(t, cp, "beside", 0, revoking)
	refused := false
	r.Client = refusedOnce{Client: controller, refused: &refused, match: func(obj client.Object) bool { return obj.GetName() == "beside" }}
	reconcileFails(t, r, cp)
	r.Client = controller
	if ready := meta.FindStatusCondition(freshRotation(t, beside).Status.Conditions, lodiav1alpha1.ConditionReady); ready != nil {
		t.Errorf("beside reads %s after its mark was refused, want no Ready until it is marked", ready.Reason)
	}
	pass(t, r, clock, cp)
	expectRotation(t, beside, metav1.ConditionFalse, lodiav1alpha1.ReasonRotationInProgress)
	expectMarked(t, beside)
	promoted(t, r, clock, cp, s)
	clock.SetTime(time.Now().Add(15*time.Minute + 2*time.Second))
	reconcileOnce(t, r, cp)
	reportTrustLost(t, cp)
	reconcileOnce(t, r, cp)
	expectRotation(t, o, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
	ca := readClientCAs(t, cp).ca
	stored := freshRotation(t, beside)
	if err := k8s.Delete(t.Context(), stored); err != nil {
		t.Fatal(err)
	}
	restored := &lodiav1alpha1.CredentialRotation{ObjectMeta: metav1.ObjectMeta{Name: stored.Name, Namespace: stored.Namespace, Annotations: stored.Annotations}, Spec: stored.Spec}
	if err := k8s.Create(t.Context(), restored); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r, cp)
	if after := readClientCAs(t, cp); after.next != nil || !after.ca.Equal(ca) {
		t.Errorf("a refused object restored through the API started a rotation, asking %s", restored.Spec.KubeletCertificates)
	}
}

func TestATakeOverByAnObjectThePolicyMayNotHaveCheckedIsRefused(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "driver-take-over-policy")
	o := newRotation(t, cp, "rotate", 0)
	staged(t, r, clock, cp, o)
	if err := k8s.Delete(t.Context(), o); err != nil {
		t.Fatal(err)
	}
	hurry := newRotation(t, cp, "hurry", 0)
	r.Reader = withoutPolicy{Reader: apiReader}
	pass(t, r, clock, cp)
	if got := uidOn(t, readClientCAs(t, cp).next); got != o.UID {
		t.Errorf("an object the policy may not have checked took the rotation over: the staged Secret names %s, want %s", got, o.UID)
	}
	expectRotation(t, hurry, metav1.ConditionFalse, lodiav1alpha1.ReasonPolicyNotEnforced)
	expectMarked(t, hurry)
}

func TestADecidedObjectNoSecretNamesIsRecordLostUntilItComesBack(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "driver-lost")
	o := newRotation(t, cp, "rotate", 0)
	s := staged(t, r, clock, cp, o)
	expectMarked(t, o)
	saved := s.next.DeepCopy()
	if err := k8s.Delete(t.Context(), s.next); err != nil {
		t.Fatal(err)
	}
	pass(t, r, clock, cp)
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonRecordLost)
	pass(t, r, clock, cp)
	if readClientCAs(t, cp).next != nil {
		t.Fatal("a rotation started by itself after its Secret was lost")
	}
	putBack(t, cp, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: saved.Name, Namespace: saved.Namespace, Labels: saved.Labels}, Type: saved.Type, Data: saved.Data})
	pass(t, r, clock, cp)
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing)
	if uidOn(t, readClientCAs(t, cp).next) != o.UID {
		t.Error("the Secret put back whole does not drive its object again")
	}
}

func TestAnObjectRestoredWithAnotherUIDOrAWipedStatusStartsNothing(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "driver-restored")
	o := newRotation(t, cp, "rotate", 0)
	promoted(t, r, clock, cp, staged(t, r, clock, cp, o))
	clock.SetTime(time.Now().Add(15*time.Minute + 2*time.Second))
	reconcileOnce(t, r, cp)
	reportTrustLost(t, cp)
	reconcileOnce(t, r, cp)
	done := expectRotation(t, o, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
	ca := readClientCAs(t, cp).ca

	copied := newRotation(t, cp, "copied", 0)
	fresh := freshRotation(t, copied)
	fresh.Annotations = map[string]string{lodiav1alpha1.DecidedUIDAnnotation: string(o.UID)}
	if err := k8s.Update(t.Context(), fresh); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r, cp)
	expectRotation(t, copied, metav1.ConditionFalse, lodiav1alpha1.ReasonRecordLost)

	applyRotationStatus(t, o, map[string]any{"startTime": done.Status.StartTime.UTC().Format(time.RFC3339)})
	reconcileOnce(t, r, cp)
	again := expectRotation(t, o, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
	if !sameTimes(again.Status.StartTime, done.Status.StartTime) || !sameTimes(again.Status.DistrustTime, done.Status.DistrustTime) {
		t.Errorf("a wiped status was written again as %+v, want %+v", again.Status, done.Status)
	}
	if after := readClientCAs(t, cp); after.next != nil || !after.ca.Equal(ca) {
		t.Error("a copy or a wiped status started a rotation")
	}
}

func TestACopyOfTheDriverMadeUnderWayIsRecordLostWhileTheRotationRunsOn(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "driver-copy-under-way")
	first := readClientCAs(t, cp)
	o := newRotation(t, cp, "rotate", 0)
	promoted(t, r, clock, cp, staged(t, r, clock, cp, o))
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
	copied := restoredCopy(t, o)
	pass(t, r, clock, cp)
	expectRecordLostUnderWay(t, copied, "the client CA", "dev-cakey-client-next and dev-cakey-client")
	clock.SetTime(time.Now().Add(15*time.Minute + 2*time.Second))
	reconcileOnce(t, r, cp)
	if d := readClientCAs(t, cp); len(d.replaced) != 0 || containsCert(d.bundle, first.ca) || uidOn(t, d.key) != o.UID {
		t.Fatalf("the rotation did not run to its end: dev-cakey-client names %s and records %v, the bundle holds %v", uidOn(t, d.key), subjects(d.replaced), subjects(d.bundle))
	}
	reconcileOnce(t, r, cp)
	expectRecordLostOfACopy(t, copied, o, "that rotation is recorded on dev-cakey-client-next or dev-cakey-client and not under way")
}

func expectRecordLostOfACopy(t *testing.T, copied, decided *lodiav1alpha1.CredentialRotation, record string) {
	t.Helper()
	message := readyMessage(t, copied, metav1.ConditionFalse, lodiav1alpha1.ReasonRecordLost)
	if !strings.Contains(message, "PKI decided the object this one copies under UID "+string(decided.UID)+", and this object, made under another UID, drives nothing: "+record) || strings.Contains(message, "put back") || strings.Contains(message, "comes back") {
		t.Errorf("RecordLost of the copy says %q, want the UID it copies, %s, and %q, with no put-back claimed", message, decided.UID, record)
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

func expectRecordLostUnderWay(t *testing.T, o *lodiav1alpha1.CredentialRotation, what, carriers string) {
	t.Helper()
	message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonRecordLost)
	if !strings.Contains(message, "a rotation of "+what+" is under way, which runs to its end from "+carriers) || !strings.Contains(message, "nothing is rotated for this object") {
		t.Errorf("RecordLost says %q, want the rotation of %s under way, running to its end from %s, and nothing rotated for this object", message, what, carriers)
	}
	for _, claim := range []string{"is over", "a new object is a new rotation", "put back", "comes back"} {
		if strings.Contains(message, claim) {
			t.Errorf("RecordLost says %q beside a rotation under way, which claims %q", message, claim)
		}
	}
}

func sameTimes(a, b *metav1.Time) bool {
	return a != nil && b != nil && a.Time.Equal(b.Time)
}

func applyRotationStatus(t *testing.T, o *lodiav1alpha1.CredentialRotation, status map[string]any) {
	t.Helper()
	fresh := freshRotation(t, o)
	fresh.Status = lodiav1alpha1.CredentialRotationStatus{}
	if s, ok := status["startTime"].(string); ok {
		at, err := time.Parse(time.RFC3339, s)
		if err != nil {
			t.Fatal(err)
		}
		fresh.Status.StartTime = &metav1.Time{Time: at}
	}
	if err := k8s.Status().Update(t.Context(), fresh); err != nil {
		t.Fatal(err)
	}
}

type withoutPolicy struct {
	client.Reader
}

func (r withoutPolicy) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if key.Name == lodiav1alpha1.CredentialRotationPolicy {
		return apierrors.NewNotFound(admissionregistrationv1.Resource("validatingadmissionpolicies"), key.Name)
	}
	return r.Reader.Get(ctx, key, obj, opts...)
}

func TestPolicyNotEnforcedRefusesACandidateAndLeavesADriver(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "driver-policy")
	o := newRotation(t, cp, "rotate", 0)
	r.Reader = withoutPolicy{Reader: apiReader}
	pass(t, r, clock, cp)
	ready := meta.FindStatusCondition(expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPolicyNotEnforced).Status.Conditions, lodiav1alpha1.ConditionReady)
	if !strings.Contains(ready.Message, "the ValidatingAdmissionPolicy does not exist") {
		t.Errorf("PolicyNotEnforced says %q", ready.Message)
	}
	expectMarked(t, o)
	if readClientCAs(t, cp).next != nil {
		t.Fatal("an object the policy did not check started a rotation")
	}
	r.Reader = apiReader
	driver := newRotation(t, cp, "driver", 0)
	s := staged(t, r, clock, cp, driver)
	r.Reader = withoutPolicy{Reader: apiReader}
	promoted(t, r, clock, cp, s)
	expectRotation(t, driver, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
}

func TestACandidateThatWaitedAcrossAPolicyCreatedAgainIsOnePKICannotTellWasChecked(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "driver-policy-again")
	fresh := freshControlPlane(t, cp)
	fresh.Spec.Paused = new(true)
	if err := k8s.Update(t.Context(), fresh); err != nil {
		t.Fatal(err)
	}
	o := newRotation(t, cp, "rotate", 0)
	pass(t, r, clock, cp)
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
	want := "PKI cannot tell whether the admission policy credentialrotations.lodia.io checked this object: the object was created less than 0s after the policy as it stands, or before it; nothing is rotated for it, create another object once the policy is in place"
	if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPolicyNotEnforced); message != want {
		t.Errorf("PolicyNotEnforced says %q, want %q", message, want)
	}
	expectMarked(t, o)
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
	o := newRotation(t, cp, "rotate", 0)
	promoted(t, r, clock, cp, staged(t, r, clock, cp, o))
	clock.SetTime(time.Now().Add(15*time.Minute + 2*time.Second))
	reconcileOnce(t, r, cp)
	reportTrustLost(t, cp)
	reconcileOnce(t, r, cp)
	expectRotation(t, o, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
	other := secretOf(t, cp, "dev-cakey-client")
	other.Data["rotation-uid"] = []byte("another-uid")
	if err := k8s.Update(t.Context(), other); err != nil {
		t.Fatal(err)
	}
	r.Client = staleList{Client: controller}
	reconcileOnce(t, r, cp)
	if readClientCAs(t, cp).next != nil {
		t.Fatal("an object the cache shows unmarked and without its final condition started a rotation")
	}
}

func TestAnObjectOlderThanItsControlPlaneIsControlPlaneNotFoundForGood(t *testing.T) {
	if err := client.IgnoreAlreadyExists(k8s.Create(t.Context(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "driver-older"}})); err != nil {
		t.Fatal(err)
	}
	o := newRotation(t, &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "driver-older"}}, "rotate", 0)
	time.Sleep(time.Until(o.CreationTimestamp.Add(1100 * time.Millisecond)))
	cp, r, clock := rotatingTenant(t, "driver-older")
	pass(t, r, clock, cp)
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonControlPlaneNotFound)
	expectMarked(t, o)
	pass(t, r, clock, cp)
	if secretsOf(t, cp)["dev-cakey-client-next"] != nil {
		t.Fatal("an object older than its ControlPlane started a rotation")
	}
}

type missingFromTheCache struct {
	client.Client
}

func (c missingFromTheCache) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*lodiav1alpha1.ControlPlane); ok {
		return apierrors.NewNotFound(lodiav1alpha1.GroupVersion.WithResource("controlplanes").GroupResource(), key.Name)
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func TestControlPlaneNotFoundIsWrittenOnlyOnceTheAPIServerConfirmsIt(t *testing.T) {
	cp, r, _ := rotatingTenant(t, "driver-cache-miss")
	o := newRotation(t, cp, "rotate", 0)
	r.Client = missingFromTheCache{Client: controller}
	reconcileOnce(t, r, cp)
	if ready := meta.FindStatusCondition(freshRotation(t, o).Status.Conditions, lodiav1alpha1.ConditionReady); ready != nil {
		t.Fatalf("a ControlPlane missing from the cache alone wrote %s", ready.Reason)
	}
}
