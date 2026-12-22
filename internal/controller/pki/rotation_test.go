// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki_test

import (
	"bytes"
	"context"
	"crypto"
	"crypto/x509"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	corev1ac "k8s.io/client-go/applyconfigurations/core/v1"
	clocktesting "k8s.io/utils/clock/testing"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/controller/pki"
	"go.lodia.io/lodia/internal/testenv"
)

const propagation = 5 * time.Minute

// rotatingTenant is a tenant after its first passes, under a clock that
// follows the API server's unless a test moves it ahead.
func rotatingTenant(t *testing.T, namespace string) (*lodiav1alpha1.ControlPlane, *pki.Reconciler, *clocktesting.FakePassiveClock) {
	t.Helper()
	clock := clocktesting.NewFakePassiveClock(time.Now())
	r := longLived()
	r.Clock, r.SignerPropagation = clock, propagation
	cp := controlPlane(t, namespace)
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	return cp, r, clock
}

// pass reconciles once at the later of the clock and the API server's time.
func pass(t *testing.T, r *pki.Reconciler, clock *clocktesting.FakePassiveClock, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	if now := time.Now(); now.After(clock.Now()) {
		clock.SetTime(now)
	}
	reconcileOnce(t, r, cp)
}

func newRotation(t *testing.T, cp *lodiav1alpha1.ControlPlane, name string, grace int64, change ...func(*lodiav1alpha1.CredentialRotationSpec)) *lodiav1alpha1.CredentialRotation {
	t.Helper()
	enforceRotations(t)
	o := &lodiav1alpha1.CredentialRotation{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: cp.Namespace},
		Spec: lodiav1alpha1.CredentialRotationSpec{
			ControlPlaneRef:    lodiav1alpha1.LocalReference{Name: cp.Name},
			Credential:         lodiav1alpha1.RotationCredentialClientCA,
			RequestedBy:        requesterName(t),
			GracePeriodSeconds: &grace,
		},
	}
	for _, c := range change {
		c(&o.Spec)
	}
	if err := k8s.Create(t.Context(), o); err != nil {
		t.Fatal(err)
	}
	return o
}

func freshRotation(t *testing.T, o *lodiav1alpha1.CredentialRotation) *lodiav1alpha1.CredentialRotation {
	t.Helper()
	fresh := &lodiav1alpha1.CredentialRotation{}
	if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(o), fresh); err != nil {
		t.Fatal(err)
	}
	return fresh
}

func expectRotation(t *testing.T, o *lodiav1alpha1.CredentialRotation, status metav1.ConditionStatus, reason string) *lodiav1alpha1.CredentialRotation {
	t.Helper()
	fresh := freshRotation(t, o)
	c := meta.FindStatusCondition(fresh.Status.Conditions, lodiav1alpha1.ConditionReady)
	if c == nil {
		t.Fatalf("%s has no Ready", o.Name)
	}
	if c.Status != status || c.Reason != reason {
		t.Fatalf("%s's Ready is %s %s (%s), want %s %s", o.Name, c.Status, c.Reason, c.Message, status, reason)
	}
	if c.ObservedGeneration != fresh.Generation {
		t.Errorf("%s's Ready observed generation %d, want %d", o.Name, c.ObservedGeneration, fresh.Generation)
	}
	return fresh
}

func lowerGrace(t *testing.T, o *lodiav1alpha1.CredentialRotation, grace int64) {
	t.Helper()
	fresh := freshRotation(t, o)
	fresh.Spec.GracePeriodSeconds = &grace
	if err := k8s.Update(t.Context(), fresh); err != nil {
		t.Fatal(err)
	}
}

// clientCAs are the client CA's Secrets as the API server holds them.
type clientCAs struct {
	ca, staged, signer, stagedSigner *x509.Certificate
	replaced, record, bundle         []*x509.Certificate
	key, next                        *corev1.Secret
}

func readClientCAs(t *testing.T, cp *lodiav1alpha1.ControlPlane) clientCAs {
	t.Helper()
	secrets := secretsOf(t, cp)
	var s clientCAs
	s.key, s.next = secrets["dev-cakey-client"], secrets["dev-cakey-client-next"]
	s.ca = parseTLS(t, s.key).Cert
	s.replaced = certificatesIn(t, cp, "dev-cakey-client", "replaced.crt")
	if s.next != nil {
		s.staged = parseTLS(t, s.next).Cert
		signer, err := certs.Parse(s.next.Data["signer.crt"], s.next.Data["signer.key"])
		if err != nil {
			t.Fatal(err)
		}
		s.stagedSigner = signer.Cert
	}
	s.signer = parseTLS(t, secrets["dev-kubelet-signer"]).Cert
	s.record = certificatesIn(t, cp, "dev-kubelet-signer", "replaced.crt")
	s.bundle = certificatesIn(t, cp, "dev-client-ca", lodiav1alpha1.CACertKey)
	return s
}

func distrustOn(t *testing.T, s *corev1.Secret) time.Time {
	t.Helper()
	at, err := time.Parse(time.RFC3339, string(s.Data["rotation-distrust-time"]))
	if err != nil {
		t.Fatalf("%s holds no time: %v", s.Name, err)
	}
	return at
}

func kubeconfigLeaves(t *testing.T, cp *lodiav1alpha1.ControlPlane) map[string]*x509.Certificate {
	t.Helper()
	leaves := map[string]*x509.Certificate{}
	secrets := secretsOf(t, cp)
	for _, name := range []string{"dev-konnectivity-kubeconfig", "dev-controller-manager-kubeconfig", "dev-scheduler-kubeconfig", "dev-lodia-kubeconfig"} {
		leaves[name] = leafOf(t, secrets[name]).Cert
	}
	return leaves
}

func expectKubeconfigsUnder(t *testing.T, cp *lodiav1alpha1.ControlPlane, ca *x509.Certificate, at time.Time) {
	t.Helper()
	for name, leaf := range kubeconfigLeaves(t, cp) {
		if err := certs.Verify(leaf, ca, at); err != nil {
			t.Errorf("%s does not verify under %s: %v", name, ca.Subject.CommonName, err)
		}
	}
}

// backdateSecret moves the time of PKI's last write of name back by by.
func backdateSecret(t *testing.T, cp *lodiav1alpha1.ControlPlane, name string, by time.Duration) {
	t.Helper()
	s := secretOf(t, cp, name)
	want := appliedAt(t, s).Add(-by)
	for i := range s.ManagedFields {
		if f := &s.ManagedFields[i]; f.Manager == "lodia/pki" && f.Operation == metav1.ManagedFieldsOperationApply {
			f.Time = &metav1.Time{Time: want}
		}
	}
	if s.Annotations == nil {
		s.Annotations = map[string]string{}
	}
	s.Annotations["example.com/backdated"] = strconv.FormatInt(time.Now().UnixNano(), 10)
	if err := k8s.Update(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	if got := appliedAt(t, secretOf(t, cp, name)); !got.Equal(want) {
		t.Fatalf("the entry of lodia/pki on %s is at %s, want %s", name, got, want)
	}
}

// staged runs the passes that stage the new client CA and have the bundle
// trust it, and leaves it due for its promotion.
func staged(t *testing.T, r *pki.Reconciler, clock *clocktesting.FakePassiveClock, cp *lodiav1alpha1.ControlPlane, o *lodiav1alpha1.CredentialRotation) clientCAs {
	t.Helper()
	before := readClientCAs(t, cp)
	pass(t, r, clock, cp)
	s := readClientCAs(t, cp)
	if s.staged == nil || s.ca.Equal(s.staged) {
		t.Fatal("the pass staged no new client CA")
	}
	if string(s.next.Data["rotation-uid"]) != string(o.UID) {
		t.Fatalf("the staged CA names %q, want %s", s.next.Data["rotation-uid"], o.UID)
	}
	if !slices.EqualFunc(s.bundle, before.bundle, (*x509.Certificate).Equal) {
		t.Error("the pass that staged the new client CA changed the bundle")
	}
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing)
	pass(t, r, clock, cp)
	s = readClientCAs(t, cp)
	if !containsCert(s.bundle, s.staged) || !containsCert(s.bundle, s.stagedSigner) || !containsCert(s.bundle, s.ca) {
		t.Fatalf("the pass after the staging left the bundle holding %v", subjects(s.bundle))
	}
	if !s.ca.Equal(before.ca) {
		t.Fatal("the client CA changed before its successor was trusted")
	}
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing)
	return s
}

// promoted backdates the bundle past SignerPropagation and runs the pass that
// promotes the staged CA.
func promoted(t *testing.T, r *pki.Reconciler, clock *clocktesting.FakePassiveClock, cp *lodiav1alpha1.ControlPlane, before clientCAs) clientCAs {
	t.Helper()
	backdateSecret(t, cp, "dev-client-ca", propagation+2*time.Second)
	pass(t, r, clock, cp)
	s := readClientCAs(t, cp)
	if !s.ca.Equal(before.staged) || s.next != nil {
		t.Fatalf("the staged CA was not promoted: the client CA is %s, the staged Secret exists: %t", s.ca.Subject.CommonName, s.next != nil)
	}
	if len(s.replaced) != 1 || !s.replaced[0].Equal(before.ca) {
		t.Fatalf("dev-cakey-client records %v as replaced, want %s", subjects(s.replaced), before.ca.Subject.CommonName)
	}
	if !s.signer.Equal(before.stagedSigner) {
		t.Fatalf("dev-kubelet-signer holds %s, want the staged signer", s.signer.Subject.CommonName)
	}
	expectKubeconfigsUnder(t, cp, s.ca, clock.Now())
	return s
}

func TestAPassWhoseWriteOfARotationConflictsComesBackWithoutAnError(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-overtaken")
	o := newRotation(t, cp, "overtaken", 0)
	server := k8s.(client.WithWatch)
	for _, c := range []struct {
		overtaken string
		funcs     interceptor.Funcs
	}{
		{"mark", interceptor.Funcs{
			Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				if _, ok := obj.(*lodiav1alpha1.CredentialRotation); ok {
					return apierrors.NewConflict(schema.GroupResource{}, obj.GetName(), errors.New("injected: the object changed"))
				}
				return c.Patch(ctx, obj, patch, opts...)
			},
		}},
		{"status", interceptor.Funcs{
			SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
				if _, ok := obj.(*lodiav1alpha1.CredentialRotation); ok {
					c = testenv.Overtaken(server)
				}
				return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
			},
		}},
	} {
		r.Client = interceptor.NewClient(server, c.funcs)
		clock.SetTime(time.Now())
		if result, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); err != nil || result != (ctrl.Result{RequeueAfter: consistency.Stale}) {
			t.Errorf("a pass whose write of a rotation's %s conflicts returned %+v, %v, want a requeue after %s and no error", c.overtaken, result, err, consistency.Stale)
		}
	}
	r.Client = server
	pass(t, r, clock, cp)
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing)
}

func TestAClientCARotationRunsFromStagingToCompleted(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-whole")
	first := readClientCAs(t, cp)
	o := newRotation(t, cp, "rotate", 0)
	s := staged(t, r, clock, cp, o)
	keepsApproval := func(reason string) {
		t.Helper()
		if c := meta.FindStatusCondition(freshRotation(t, o).Status.Conditions, lodiav1alpha1.ConditionReady); c == nil || c.Reason != reason || strings.Contains(c.Message, "approval of kubelet certificates") {
			t.Errorf("a rotation that keeps the kubelet certificates says %v, want %s with no approval step", c, reason)
		}
	}
	keepsApproval(lodiav1alpha1.ReasonPreparing)
	fresh := freshRotation(t, o)
	if want := s.staged.NotBefore.Add(certs.Backdate); fresh.Status.StartTime == nil || !fresh.Status.StartTime.Time.Equal(want) {
		t.Errorf("startTime is %v, want %s", fresh.Status.StartTime, want)
	}
	p := promoted(t, r, clock, cp, s)
	if !containsCert(p.bundle, first.ca) || !containsCert(p.bundle, p.ca) || !containsCert(p.bundle, p.signer) {
		t.Errorf("after the promotion the bundle holds %v", subjects(p.bundle))
	}
	fresh = expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
	if fresh.Status.DistrustTime == nil {
		t.Fatal("Prepared without distrustTime")
	}
	keepsApproval(lodiav1alpha1.ReasonPrepared)
	expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)

	clock.SetTime(time.Now().Add(14 * time.Minute))
	reconcileOnce(t, r, cp)
	if s := readClientCAs(t, cp); len(s.replaced) != 1 || !containsCert(s.bundle, first.ca) {
		t.Fatal("the old client CA left before the floor")
	}
	clock.SetTime(time.Now().Add(15*time.Minute + 2*time.Second))
	reconcileOnce(t, r, cp)
	left := clock.Now().UTC().Truncate(time.Second)
	d := readClientCAs(t, cp)
	if len(d.replaced) != 0 || containsCert(d.bundle, first.ca) {
		t.Fatalf("the old client CA did not leave: replaced %v, bundle %v", subjects(d.replaced), subjects(d.bundle))
	}
	if got := distrustOn(t, d.key); !got.Equal(left) {
		t.Errorf("the time on dev-cakey-client is %s, want the time the old CA left, %s", got, left)
	}
	fresh = expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
	if fresh.Status.DistrustTime == nil || !fresh.Status.DistrustTime.Time.Equal(left) {
		t.Errorf("distrustTime is %v, want %s", fresh.Status.DistrustTime, left)
	}
	keepsApproval(lodiav1alpha1.ReasonCompleting)
	if stamp, err := time.Parse(time.RFC3339, reductionOf(t, cp)); err != nil || stamp.Before(left) {
		t.Fatalf("the bundle's stamp %q is not at the old CA's departure %s", reductionOf(t, cp), left)
	}
	reportTrustLost(t, cp)
	ended := left.Add(time.Minute)
	clock.SetTime(ended)
	reconcileOnce(t, r, cp)
	fresh = expectRotation(t, o, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
	keepsApproval(lodiav1alpha1.ReasonCompleted)
	if fresh.Status.CompletionTime == nil || !fresh.Status.CompletionTime.Time.Equal(ended) {
		t.Errorf("completionTime is %v, want the time of the pass after Tenant's report, %s", fresh.Status.CompletionTime, ended)
	}
}

type writeLog struct {
	client.Client
	writes *[]string
	refuse string
}

func (c writeLog) Apply(ctx context.Context, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
	if s, ok := obj.(*corev1ac.SecretApplyConfiguration); ok {
		if *s.GetName() == c.refuse {
			return errors.New("the API server refused the apply")
		}
		*c.writes = append(*c.writes, "apply "+*s.GetName())
	}
	return c.Client.Apply(ctx, obj, opts...)
}

func (c writeLog) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	if _, ok := obj.(*corev1.Secret); ok {
		if "delete "+obj.GetName() == c.refuse {
			return errors.New("the API server refused the delete")
		}
		*c.writes = append(*c.writes, "delete "+obj.GetName())
	}
	return c.Client.Delete(ctx, obj, opts...)
}

func TestTheStagedClientCAIsPromotedOnceTheBundleHasHeldItForThePropagation(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-propagation")
	o := newRotation(t, cp, "rotate", 0)
	s := staged(t, r, clock, cp, o)
	pass(t, r, clock, cp)
	backdateSecret(t, cp, "dev-client-ca", propagation-10*time.Second)
	clock.SetTime(time.Now())
	result := reconcileOnce(t, r, cp)
	if got := readClientCAs(t, cp); !got.ca.Equal(s.ca) || got.next == nil {
		t.Fatal("the staged CA was promoted before the bundle had held it for the propagation")
	}
	if result.RequeueAfter > 11*time.Second {
		t.Errorf("a pass ten seconds before the staged CA's promotion asks for the next after %s, want one at the promotion", result.RequeueAfter)
	}
	promoted(t, r, clock, cp, s)
}

func TestThePromotionWritesTheClientCAThenItsSignerThenDeletesTheStagedSecret(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-order")
	dueSigner(t, cp)
	pass(t, r, clock, cp)
	pass(t, r, clock, cp)
	if secretsOf(t, cp)["dev-kubelet-signer-next"] == nil {
		t.Fatal("no signer of the old CA is pending")
	}
	o := newRotation(t, cp, "rotate", 0)
	s := staged(t, r, clock, cp, o)
	if secretsOf(t, cp)["dev-kubelet-signer-next"] == nil {
		t.Fatal("the pending signer of the old CA went before the promotion")
	}
	var writes []string
	r.Client = writeLog{Client: controller, writes: &writes}
	promoted(t, r, clock, cp, s)
	at := func(write string) int {
		t.Helper()
		i := slices.Index(writes, write)
		if i < 0 {
			t.Fatalf("the promotion did not %s: %v", write, writes)
		}
		return i
	}
	order := []string{"apply dev-cakey-client", "apply dev-kubelet-signer", "delete dev-cakey-client-next", "delete dev-kubelet-signer-next", "apply dev-client-ca"}
	for i := 1; i < len(order); i++ {
		if at(order[i-1]) > at(order[i]) {
			t.Errorf("the promotion did %s after %s: %v", order[i-1], order[i], writes)
		}
	}
	for _, kubeconfig := range []string{"dev-konnectivity-kubeconfig", "dev-controller-manager-kubeconfig", "dev-scheduler-kubeconfig", "dev-lodia-kubeconfig"} {
		if at("apply "+kubeconfig) < at("delete dev-cakey-client-next") {
			t.Errorf("%s was written before the promotion ended: %v", kubeconfig, writes)
		}
	}
	if secretsOf(t, cp)["dev-kubelet-signer-next"] != nil {
		t.Error("the pending signer of the old CA outlived the promotion")
	}
}

func TestAHalfDonePromotionIsFinishedBeforeAnythingIsIssuedUnderTheNewCA(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-half")
	first := readClientCAs(t, cp)
	leaves := kubeconfigLeaves(t, cp)
	o := newRotation(t, cp, "rotate", 0)
	s := staged(t, r, clock, cp, o)
	backdateSecret(t, cp, "dev-client-ca", propagation+2*time.Second)
	var writes []string
	r.Client = writeLog{Client: controller, writes: &writes, refuse: "dev-kubelet-signer"}
	reconcileFails(t, r, cp)
	half := readClientCAs(t, cp)
	if !half.ca.Equal(s.staged) || half.next == nil || !half.signer.Equal(first.signer) {
		t.Fatalf("a refused signer write left the client CA %s, the staged Secret there %t, the signer %s", half.ca.Subject.CommonName, half.next != nil, half.signer.Subject.CommonName)
	}
	if !slices.EqualFunc(half.bundle, s.bundle, (*x509.Certificate).Equal) {
		t.Errorf("the bundle was written between the promotion's writes: %v", subjects(half.bundle))
	}
	for name, leaf := range kubeconfigLeaves(t, cp) {
		if !leaf.Equal(leaves[name]) {
			t.Errorf("%s was issued again between the promotion's writes", name)
		}
	}
	writes = nil
	r.Client = writeLog{Client: controller, writes: &writes, refuse: "dev-kubelet-signer"}
	reconcileFails(t, r, cp)
	for _, write := range writes {
		if write != "apply dev-cakey-client" {
			t.Errorf("a pass that could not finish the promotion did %s", write)
		}
	}
	r.Client = controller
	pass(t, r, clock, cp)
	done := readClientCAs(t, cp)
	if done.next != nil || !done.signer.Equal(s.stagedSigner) || !done.ca.Equal(s.staged) {
		t.Fatal("the next pass did not finish the promotion")
	}
	if len(done.replaced) != 1 || !done.replaced[0].Equal(first.ca) {
		t.Errorf("the old client CA is recorded as %v", subjects(done.replaced))
	}
	expectKubeconfigsUnder(t, cp, done.ca, clock.Now())
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
}

func TestAHalfDonePromotionThatFindsTheBundleGoneKeepsTheSignerInUse(t *testing.T) {
	for _, way := range []lodiav1alpha1.KubeletCertificates{lodiav1alpha1.KubeletCertificatesKeep, lodiav1alpha1.KubeletCertificatesRevoke} {
		t.Run(string(way), func(t *testing.T) {
			t.Parallel()
			cp, r, clock := rotatingTenant(t, "rotation-half-bundle-"+strings.ToLower(string(way)))
			first := readClientCAs(t, cp)
			node, err := parseTLS(t, secretOf(t, cp, "dev-kubelet-signer")).Issue(certs.Profile{CommonName: "system:node:n1", Organizations: []string{"system:nodes"}, Usages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}, time.Now(), time.Hour)
			if err != nil {
				t.Fatal(err)
			}
			o := newRotation(t, cp, "rotate", 0, func(s *lodiav1alpha1.CredentialRotationSpec) { s.KubeletCertificates = way })
			s := staged(t, r, clock, cp, o)
			backdateSecret(t, cp, "dev-client-ca", propagation+2*time.Second)
			r.Client = failingApply{Client: controller, secret: "dev-kubelet-signer"}
			reconcileFails(t, r, cp)
			r.Client = controller
			if half := readClientCAs(t, cp); !half.ca.Equal(s.staged) || half.next == nil || !half.signer.Equal(first.signer) {
				t.Fatal("the refused signer write did not leave the promotion half done")
			}
			deleteSecrets(t, cp, "dev-client-ca")
			pass(t, r, clock, cp)
			after := readClientCAs(t, cp)
			if after.next != nil || !after.signer.Equal(s.stagedSigner) {
				t.Fatal("the pass did not finish the promotion")
			}
			for name, list := range map[string][]*x509.Certificate{"bundle": after.bundle, "record": after.record} {
				if !containsCert(list, first.signer) {
					t.Errorf("the %s written again holds %v, want the signer in use until the promotion, %s", name, subjects(list), first.signer.Subject.CommonName)
				}
			}
			if !slices.ContainsFunc(after.bundle, func(root *x509.Certificate) bool { return certs.Verify(node.Cert, root, clock.Now()) == nil }) {
				t.Errorf("a node certificate of the signer in use verifies under nothing the bundle written again holds: %v", subjects(after.bundle))
			}
			want := 0
			if way == lodiav1alpha1.KubeletCertificatesKeep {
				want = 1
			}
			if certified := ofKey(signedBy(after.bundle, after.ca, clock.Now()), first.signer); len(certified) != want {
				t.Errorf("the bundle holds %v of the first signer's key under the new client CA, want %d under %s", subjects(certified), want, way)
			}
			expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
		})
	}
}

func TestAHalfDonePromotionWhoseNewKeyIsLostIsFinishedFromTheStagedSecret(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-half-lost-key")
	first := readClientCAs(t, cp)
	node, err := parseTLS(t, secretOf(t, cp, "dev-kubelet-signer")).Issue(certs.Profile{CommonName: "system:node:n1", Organizations: []string{"system:nodes"}, Usages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}, time.Now(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	old := leafOf(t, secretOf(t, cp, "dev-lodia-kubeconfig")).Cert
	stamp := reductionOf(t, cp)
	o := newRotation(t, cp, "rotate", 3600, revoking)
	s := staged(t, r, clock, cp, o)
	start := s.staged.NotBefore.Add(certs.Backdate)
	lowerGrace(t, o, 600)
	backdateSecret(t, cp, "dev-client-ca", propagation+2*time.Second)
	r.Client = failingApply{Client: controller, secret: "dev-kubelet-signer"}
	reconcileFails(t, r, cp)
	r.Client = controller
	half := readClientCAs(t, cp)
	if !half.ca.Equal(s.staged) || half.next == nil || len(half.replaced) != 1 || !half.replaced[0].Equal(first.ca) || !distrustOn(t, half.key).Equal(start.Add(10*time.Minute)) || !distrustOn(t, half.next).Equal(start.Add(time.Hour)) {
		t.Fatal("the refused signer write did not leave the promotion half done with the lowered time on dev-cakey-client alone")
	}
	if err := k8s.Delete(t.Context(), o); err != nil {
		t.Fatal(err)
	}
	lost := half.key.DeepCopy()
	lost.Data[lodiav1alpha1.TLSPrivateKeyKey] = []byte("lost")
	if err := k8s.Update(t.Context(), lost); err != nil {
		t.Fatal(err)
	}
	pass(t, r, clock, cp)
	after := readClientCAs(t, cp)
	if after.next != nil || !after.signer.Equal(s.stagedSigner) {
		t.Fatal("the pass did not finish the promotion")
	}
	if key, err := certs.Parse(after.key.Data[lodiav1alpha1.TLSCertKey], after.key.Data[lodiav1alpha1.TLSPrivateKeyKey]); err != nil || !key.Cert.Equal(s.staged) {
		t.Errorf("dev-cakey-client holds no key of the new client CA: %v", err)
	}
	if len(after.replaced) != 1 || !after.replaced[0].Equal(first.ca) {
		t.Errorf("dev-cakey-client records %v as replaced, want %s", subjects(after.replaced), first.ca.Subject.CommonName)
	}
	if uid, at := uidOn(t, after.key), distrustOn(t, after.key); uid != o.UID || !at.Equal(start.Add(10*time.Minute)) {
		t.Errorf("dev-cakey-client carries the request of %s until %s, want the one the promotion's first write recorded, %s until %s", uid, at, o.UID, start.Add(10*time.Minute))
	}
	for name, c := range map[string]*x509.Certificate{"the old client CA": first.ca, "the signer in use until the promotion": first.signer} {
		if !containsCert(after.bundle, c) {
			t.Errorf("the bundle holds %v without %s", subjects(after.bundle), name)
		}
	}
	for name, leaf := range map[string]*x509.Certificate{"Lodia's old kubeconfig": old, "a node of the first signer": node.Cert} {
		if !slices.ContainsFunc(after.bundle, func(root *x509.Certificate) bool { return certs.Verify(leaf, root, clock.Now()) == nil }) {
			t.Errorf("%s verifies under nothing the bundle holds: %v", name, subjects(after.bundle))
		}
	}
	if got := reductionOf(t, cp); got != stamp {
		t.Errorf("the pass that finished the promotion moved the bundle's stamp from %s to %s", stamp, got)
	}
	expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
}

func TestAPassThatFinishesAPromotionDeletesAKeySecretAnApplyCannotOverwriteFirst(t *testing.T) {
	for _, how := range []string{"immutable", "Opaque"} {
		t.Run(how, func(t *testing.T) {
			t.Parallel()
			cp, r, clock := rotatingTenant(t, "rotation-half-key-"+strings.ToLower(how))
			first := readClientCAs(t, cp)
			o := newRotation(t, cp, "rotate", 3600, revoking)
			s := staged(t, r, clock, cp, o)
			start := s.staged.NotBefore.Add(certs.Backdate)
			lowerGrace(t, o, 600)
			backdateSecret(t, cp, "dev-client-ca", propagation+2*time.Second)
			r.Client = failingApply{Client: controller, secret: "dev-kubelet-signer"}
			reconcileFails(t, r, cp)
			r.Client = controller
			half := readClientCAs(t, cp)
			if !half.ca.Equal(s.staged) || half.next == nil || !distrustOn(t, half.key).Equal(start.Add(10*time.Minute)) {
				t.Fatal("the refused signer write did not leave the promotion half done with the lowered time on dev-cakey-client")
			}
			if err := k8s.Delete(t.Context(), o); err != nil {
				t.Fatal(err)
			}
			lost := half.key.DeepCopy()
			lost.Data[lodiav1alpha1.TLSPrivateKeyKey] = []byte("lost")
			switch how {
			case "immutable":
				lost.Immutable = new(true)
				if err := k8s.Update(t.Context(), lost); err != nil {
					t.Fatal(err)
				}
			default:
				deleteSecrets(t, cp, "dev-cakey-client")
				putBack(t, cp, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "dev-cakey-client"}, Type: corev1.SecretTypeOpaque, Data: lost.Data})
			}
			held := secretOf(t, cp, "dev-cakey-client")
			pass(t, r, clock, cp)
			after := readClientCAs(t, cp)
			if after.next != nil || !after.signer.Equal(s.stagedSigner) {
				t.Fatal("the pass did not finish the promotion")
			}
			if after.key.UID == held.UID || after.key.Type != corev1.SecretTypeTLS || immutable(after.key) {
				t.Errorf("dev-cakey-client is %s, type %s, immutable %t, want a new Secret", after.key.UID, after.key.Type, immutable(after.key))
			}
			if key, err := certs.Parse(after.key.Data[lodiav1alpha1.TLSCertKey], after.key.Data[lodiav1alpha1.TLSPrivateKeyKey]); err != nil || !key.Cert.Equal(s.staged) {
				t.Errorf("dev-cakey-client holds no key of the new client CA: %v", err)
			}
			if len(after.replaced) != 1 || !after.replaced[0].Equal(first.ca) {
				t.Errorf("dev-cakey-client records %v as replaced, want %s", subjects(after.replaced), first.ca.Subject.CommonName)
			}
			if uid, at := uidOn(t, after.key), distrustOn(t, after.key); uid != o.UID || !at.Equal(start.Add(10*time.Minute)) {
				t.Errorf("dev-cakey-client carries the request of %s until %s, want the one the promotion's first write recorded, %s until %s", uid, at, o.UID, start.Add(10*time.Minute))
			}
			for name, c := range map[string]*x509.Certificate{"the old client CA": first.ca, "the signer in use until the promotion": first.signer} {
				if !containsCert(after.bundle, c) {
					t.Errorf("the bundle holds %v without %s", subjects(after.bundle), name)
				}
			}
			expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
		})
	}
}

func TestAStagedSecretBeingDeletedLeavesThePromotionUnfinishedUntilItIsGone(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-staged-terminating")
	o := newRotation(t, cp, "rotate", 0)
	s := staged(t, r, clock, cp, o)
	held := s.next.DeepCopy()
	held.Finalizers = append(held.Finalizers, "example.com/hold")
	if err := k8s.Update(t.Context(), held); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Delete(t.Context(), held); err != nil {
		t.Fatal(err)
	}
	backdateSecret(t, cp, "dev-client-ca", propagation+2*time.Second)
	for range 2 {
		pass(t, r, clock, cp)
		after := readClientCAs(t, cp)
		if !after.ca.Equal(s.staged) || !after.signer.Equal(s.stagedSigner) || after.next == nil || after.next.UID != held.UID {
			t.Fatal("the pass did not make the promotion's writes beside the staged Secret being deleted")
		}
		expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing)
	}
	terminating := secretOf(t, cp, "dev-cakey-client-next")
	terminating.Finalizers = nil
	if err := k8s.Update(t.Context(), terminating); err != nil {
		t.Fatal(err)
	}
	pass(t, r, clock, cp)
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
}

func TestEveryOldKubeletSignerIsCertifiedOnceUntilThirtyDaysAfterThePromotionOrItsOwnEnd(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-certified")
	first := readClientCAs(t, cp)
	clientCA := parseTLS(t, first.key)
	sooner, err := clientCA.Issue(certs.Profile{CommonName: "kubelet-signer@1", CA: true}, time.Now().Add(-300*day), 310*day)
	if err != nil {
		t.Fatal(err)
	}
	lapsed, err := clientCA.Issue(certs.Profile{CommonName: "kubelet-signer@0", CA: true}, time.Now().Add(-2*day), day)
	if err != nil {
		t.Fatal(err)
	}
	storeBundle(t, cp, append(slices.Clone(first.bundle), sooner.Cert, lapsed.Cert)...)
	pass(t, r, clock, cp)
	if record := readClientCAs(t, cp).record; len(record) != 1 || !record[0].Equal(sooner.Cert) {
		t.Fatalf("the signer's record holds %v before the rotation", subjects(record))
	}
	o := newRotation(t, cp, "rotate", 0)
	s := staged(t, r, clock, cp, o)
	backdateSecret(t, cp, "dev-client-ca", propagation+2*time.Second)
	var writes []string
	r.Client = writeLog{Client: controller, writes: &writes, refuse: "delete dev-cakey-client-next"}
	clock.SetTime(time.Now())
	promotion := clock.Now()
	reconcileFails(t, r, cp)
	r.Client = controller
	p := readClientCAs(t, cp)
	if p.next == nil || !p.signer.Equal(s.stagedSigner) {
		t.Fatal("a refused delete of the staged Secret did not leave the promotion half done after the signer's write")
	}
	certified := signedBy(p.record, p.ca, clock.Now())
	if len(certified) != 2 || len(p.record) != 4 || !containsCert(p.record, first.signer) || !containsCert(p.record, sooner.Cert) {
		t.Fatalf("the signer's record holds %v, want the two valid old signers and each certified again", subjects(p.record))
	}
	for _, c := range certified {
		original := first.signer
		want := promotion.Add(30*day + time.Hour + propagation).Truncate(time.Second)
		if c.Subject.CommonName == sooner.Cert.Subject.CommonName {
			original, want = sooner.Cert, sooner.Cert.NotAfter
		}
		if c.Equal(original) || certs.Verify(c, p.ca, clock.Now()) != nil {
			t.Errorf("%s on the record is not certified by the new client CA", c.Subject.CommonName)
		}
		if !c.PublicKey.(interface{ Equal(crypto.PublicKey) bool }).Equal(original.PublicKey) || !slices.Equal(c.SubjectKeyId, original.SubjectKeyId) || !c.NotBefore.Equal(original.NotBefore) {
			t.Errorf("%s is not certified for the old signer's key, identifier and first day", c.Subject.CommonName)
		}
		if !c.NotAfter.Equal(want) {
			t.Errorf("%s is certified until %s, want %s", c.Subject.CommonName, c.NotAfter, want)
		}
	}
	pass(t, r, clock, cp)
	for range 2 {
		again := readClientCAs(t, cp)
		if again.next != nil || !slices.EqualFunc(signedBy(again.record, p.ca, clock.Now()), certified, (*x509.Certificate).Equal) {
			t.Fatalf("the old signers were certified again: %v", subjects(again.record))
		}
		for _, c := range certified {
			if !containsCert(again.bundle, c) {
				t.Errorf("the bundle lacks %s certified by the new client CA", c.Subject.CommonName)
			}
		}
		clock.SetTime(time.Now().Add(15*time.Minute + 2*time.Second))
		reconcileOnce(t, r, cp)
	}
	if left := readClientCAs(t, cp); len(left.replaced) != 0 || containsCert(left.bundle, first.ca) {
		t.Fatal("the old client CA did not leave")
	}
}

func TestASignerCertificateThatFailedToWriteIsIssuedAnewFromItsOwnPass(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-certified-again")
	first := readClientCAs(t, cp)
	o := newRotation(t, cp, "rotate", 0)
	staged(t, r, clock, cp, o)
	backdateSecret(t, cp, "dev-client-ca", propagation+2*time.Second)
	var writes []string
	r.Client = writeLog{Client: controller, writes: &writes, refuse: "dev-kubelet-signer"}
	reconcileFails(t, r, cp)
	r.Client = controller
	clock.SetTime(time.Now().Add(time.Hour))
	reconcileOnce(t, r, cp)
	p := readClientCAs(t, cp)
	certified := signedBy(p.record, p.ca, clock.Now())
	if len(certified) != 1 || certified[0].SubjectKeyId == nil || !slices.Equal(certified[0].SubjectKeyId, first.signer.SubjectKeyId) {
		t.Fatalf("the signer's record holds %v, want the old signer certified", subjects(p.record))
	}
	if want := clock.Now().Add(30*day + time.Hour + propagation).Truncate(time.Second); !certified[0].NotAfter.Equal(want) {
		t.Errorf("the old signer is certified until %s, want %s from the pass that stored it", certified[0].NotAfter, want)
	}
}

func TestTheOldClientCALeavesNoSoonerThanTheTimeOnItsSecret(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-time")
	first := readClientCAs(t, cp)
	o := newRotation(t, cp, "rotate", 3600, revoking)
	s := staged(t, r, clock, cp, o)
	at := distrustOn(t, s.next)
	if want := s.staged.NotBefore.Add(certs.Backdate + time.Hour); !at.Equal(want) {
		t.Errorf("the staged Secret's time is %s, want the start plus the grace, %s", at, want)
	}
	promoted(t, r, clock, cp, s)
	clock.SetTime(at.Add(-time.Second))
	reconcileOnce(t, r, cp)
	if p := readClientCAs(t, cp); len(p.replaced) != 1 || !containsCert(p.bundle, first.ca) {
		t.Fatal("the old client CA left before the time on its Secret")
	}
	fresh := expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
	if fresh.Status.DistrustTime == nil || !fresh.Status.DistrustTime.Time.Equal(at) {
		t.Errorf("distrustTime is %v, want the time on the Secret, %s", fresh.Status.DistrustTime, at)
	}
	clock.SetTime(at)
	reconcileOnce(t, r, cp)
	if d := readClientCAs(t, cp); len(d.replaced) != 0 || containsCert(d.bundle, first.ca) {
		t.Fatal("the old client CA did not leave at the time on its Secret")
	}
}

func TestAPreparedClientCARotationRequeuesForItsDistrustTime(t *testing.T) {
	for _, c := range []struct {
		name  string
		grace int64
	}{
		{"time", 3600},
		{"floor", 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			cp, r, clock := rotatingTenant(t, "rotation-wake-"+c.name)
			o := newRotation(t, cp, "rotate", c.grace, revoking)
			promoted(t, r, clock, cp, staged(t, r, clock, cp, o))
			reconcileOnce(t, r, cp)
			prepared := expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
			if prepared.Status.DistrustTime == nil {
				t.Fatal("Prepared without distrustTime")
			}
			at := prepared.Status.DistrustTime.Time
			clock.SetTime(at.Add(-time.Minute))
			if result := reconcileOnce(t, r, cp); result.RequeueAfter > time.Minute {
				t.Errorf("the Prepared pass a minute before %s requeues after %s, want at most 1m0s", at, result.RequeueAfter)
			}
			expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
		})
	}
}

func TestTheOldClientCALeavesFifteenMinutesAfterTheLastKubeconfigVerifiesUnderTheNewOne(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-floor")
	first := readClientCAs(t, cp)
	o := newRotation(t, cp, "rotate", 0)
	s := staged(t, r, clock, cp, o)
	backdateSecret(t, cp, "dev-client-ca", propagation+2*time.Second)
	r.Client = failingApply{Client: controller, secret: "dev-lodia-kubeconfig"}
	reconcileFails(t, r, cp)
	if !readClientCAs(t, cp).ca.Equal(s.staged) {
		t.Fatal("the staged CA was not promoted")
	}
	if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing); strings.Contains(message, "approval of kubelet certificates") {
		t.Errorf("a rotation that keeps the kubelet certificates says %q, want no approval step", message)
	}
	clock.SetTime(time.Now().Add(time.Hour))
	reconcileFails(t, r, cp)
	if p := readClientCAs(t, cp); len(p.replaced) != 1 || !containsCert(p.bundle, first.ca) {
		t.Fatal("the old client CA left while Lodia's kubeconfig did not verify under the new one")
	}
	r.Client = controller
	clock.SetTime(time.Now())
	reconcileOnce(t, r, cp)
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
	for _, name := range []string{"dev-konnectivity-kubeconfig", "dev-controller-manager-kubeconfig", "dev-scheduler-kubeconfig"} {
		backdateSecret(t, cp, name, time.Hour)
	}
	written := appliedAt(t, secretOf(t, cp, "dev-lodia-kubeconfig"))
	clock.SetTime(written.Add(15 * time.Minute))
	reconcileOnce(t, r, cp)
	if p := readClientCAs(t, cp); len(p.replaced) != 1 || !containsCert(p.bundle, first.ca) {
		t.Fatal("the old client CA left within fifteen minutes of the last kubeconfig's write")
	}
	clock.SetTime(written.Add(15*time.Minute + time.Second))
	reconcileOnce(t, r, cp)
	if d := readClientCAs(t, cp); len(d.replaced) != 0 || containsCert(d.bundle, first.ca) {
		t.Fatal("the old client CA did not leave fifteen minutes after the last kubeconfig's write")
	}
}

func TestTheFloorCountsFromTheLatestWriteOfAnyKubeconfig(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-floor-any")
	first := readClientCAs(t, cp)
	o := newRotation(t, cp, "rotate", 0)
	s := staged(t, r, clock, cp, o)
	backdateSecret(t, cp, "dev-client-ca", propagation+2*time.Second)
	r.Client = failingApply{Client: controller, secret: "dev-konnectivity-kubeconfig"}
	reconcileFails(t, r, cp)
	if !readClientCAs(t, cp).ca.Equal(s.staged) {
		t.Fatal("the staged CA was not promoted")
	}
	r.Client = controller
	clock.SetTime(time.Now())
	reconcileOnce(t, r, cp)
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
	for _, name := range []string{"dev-controller-manager-kubeconfig", "dev-scheduler-kubeconfig", "dev-lodia-kubeconfig"} {
		backdateSecret(t, cp, name, time.Hour)
	}
	written := appliedAt(t, secretOf(t, cp, "dev-konnectivity-kubeconfig"))
	clock.SetTime(written.Add(15 * time.Minute))
	reconcileOnce(t, r, cp)
	if p := readClientCAs(t, cp); len(p.replaced) != 1 || !containsCert(p.bundle, first.ca) {
		t.Fatal("the old client CA left within fifteen minutes of dev-konnectivity-kubeconfig's write")
	}
	clock.SetTime(written.Add(15*time.Minute + time.Second))
	reconcileOnce(t, r, cp)
	if d := readClientCAs(t, cp); len(d.replaced) != 0 || containsCert(d.bundle, first.ca) {
		t.Fatal("the old client CA did not leave fifteen minutes after dev-konnectivity-kubeconfig's write")
	}
}

func TestPreparedReadsTheFloorsEndWhereItIsLaterThanTheTimeOnTheSecret(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-distrust-floor")
	o := newRotation(t, cp, "rotate", 0)
	p := promoted(t, r, clock, cp, staged(t, r, clock, cp, o))
	fresh := expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
	floor := appliedAt(t, secretOf(t, cp, "dev-lodia-kubeconfig")).Add(15 * time.Minute)
	if !floor.After(distrustOn(t, p.key)) {
		t.Fatalf("the floor's end %s is not after the time on the Secret %s", floor, distrustOn(t, p.key))
	}
	if fresh.Status.DistrustTime == nil || fresh.Status.DistrustTime.Time.Before(floor) {
		t.Errorf("Prepared reads distrustTime %v, before the floor's end %s", fresh.Status.DistrustTime, floor)
	}
	if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared); !strings.Contains(message, "both CAs are trusted until "+fresh.Status.DistrustTime.UTC().Format(time.RFC3339)) {
		t.Errorf("Prepared says %q, want the time of distrustTime", message)
	}
}

func TestARotationOfALostKeyWritesNoBundleOfItsOwnWhereTheBundleIsLostAfterItsStaging(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-lost-key-bundle")
	lost := readClientCAs(t, cp).key.DeepCopy()
	lost.Data[lodiav1alpha1.TLSPrivateKeyKey] = []byte("lost")
	if err := k8s.Update(t.Context(), lost); err != nil {
		t.Fatal(err)
	}
	pass(t, r, clock, cp)
	o := newRotation(t, cp, "rotate", 0)
	pass(t, r, clock, cp)
	pass(t, r, clock, cp)
	deleteSecrets(t, cp, "dev-client-ca")
	pass(t, r, clock, cp)
	if b := secretsOf(t, cp)["dev-client-ca"]; b != nil {
		t.Errorf("a bundle of the rotation's own making was written: %v", subjects(certificatesIn(t, cp, "dev-client-ca", lodiav1alpha1.CACertKey)))
	}
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates)
}

func TestTheTimeOnTheSecretOnlyFalls(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-falls")
	o := newRotation(t, cp, "rotate", 7200, revoking)
	s := staged(t, r, clock, cp, o)
	start := s.staged.NotBefore.Add(certs.Backdate)
	lowerGrace(t, o, 3600)
	pass(t, r, clock, cp)
	if got := distrustOn(t, readClientCAs(t, cp).next); !got.Equal(start.Add(time.Hour)) {
		t.Errorf("a lowered grace left the time at %s, want %s", got, start.Add(time.Hour))
	}
	setDistrust(t, cp, "dev-cakey-client-next", start.Add(time.Minute))
	pass(t, r, clock, cp)
	if got := distrustOn(t, readClientCAs(t, cp).next); !got.Equal(start.Add(time.Minute)) {
		t.Errorf("the driver's grace raised the time from %s to %s", start.Add(time.Minute), got)
	}
	p := promoted(t, r, clock, cp, s)
	if got := distrustOn(t, p.key); !got.Equal(start.Add(time.Minute)) {
		t.Errorf("the promotion carried the time %s, want %s", got, start.Add(time.Minute))
	}
	setDistrust(t, cp, "dev-cakey-client", start.Add(3*time.Hour))
	pass(t, r, clock, cp)
	if got := distrustOn(t, readClientCAs(t, cp).key); !got.Equal(start.Add(time.Hour)) {
		t.Errorf("a time put back later is %s, want the driver's grace again, %s", got, start.Add(time.Hour))
	}
}

func setDistrust(t *testing.T, cp *lodiav1alpha1.ControlPlane, name string, at time.Time) {
	t.Helper()
	s := secretOf(t, cp, name)
	s.Data["rotation-distrust-time"] = []byte(at.UTC().Format(time.RFC3339))
	if err := k8s.Update(t.Context(), s); err != nil {
		t.Fatal(err)
	}
}

func TestDeletingTheObjectAtAnyStageChangesNothing(t *testing.T) {
	for _, stage := range []string{"staged", "trusted", "promoted", "left"} {
		t.Run(stage, func(t *testing.T) {
			t.Parallel()
			cp, r, clock := rotatingTenant(t, "rotation-deleted-"+stage)
			first := readClientCAs(t, cp)
			o := newRotation(t, cp, "rotate", 0)
			at := func(here string) {
				t.Helper()
				if here != stage {
					return
				}
				if err := k8s.Delete(t.Context(), o); err != nil {
					t.Fatal(err)
				}
				if here == "left" {
					return
				}
				reconcileOnce(t, r, cp)
				if c := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady); c.Status != metav1.ConditionTrue || !strings.Contains(c.Message, "no CredentialRotation drives") || strings.Contains(c.Message, "approval of kubelet certificates") {
					t.Errorf("CertificatesReady is %s: %s, want a rotation under way that nothing drives named, and no approval step", c.Status, c.Message)
				}
			}
			pass(t, r, clock, cp)
			at("staged")
			pass(t, r, clock, cp)
			at("trusted")
			backdateSecret(t, cp, "dev-client-ca", propagation+2*time.Second)
			pass(t, r, clock, cp)
			at("promoted")
			clock.SetTime(time.Now().Add(15*time.Minute + 2*time.Second))
			reconcileOnce(t, r, cp)
			at("left")
			d := readClientCAs(t, cp)
			if d.next != nil || len(d.replaced) != 0 || containsCert(d.bundle, first.ca) || d.ca.Equal(first.ca) {
				t.Fatal("the rotation did not run to its end")
			}
			clock.SetTime(clock.Now().Add(time.Hour))
			reconcileOnce(t, r, cp)
			if again := readClientCAs(t, cp); !again.ca.Equal(d.ca) || len(again.replaced) != 0 || containsCert(again.bundle, first.ca) {
				t.Error("a pass after the end changed the client CA's record")
			}
		})
	}
}

func TestALoweredGraceAfterTheOldCALeftChangesNothing(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-after")
	o := newRotation(t, cp, "rotate", 0)
	promoted(t, r, clock, cp, staged(t, r, clock, cp, o))
	clock.SetTime(time.Now().Add(15*time.Minute + 2*time.Second))
	reconcileOnce(t, r, cp)
	d := readClientCAs(t, cp)
	if len(d.replaced) != 0 {
		t.Fatal("the old client CA did not leave")
	}
	setDistrust(t, cp, "dev-cakey-client", clock.Now().Add(time.Hour))
	reconcileOnce(t, r, cp)
	if got := distrustOn(t, readClientCAs(t, cp).key); !got.Equal(clock.Now().Add(time.Hour).Truncate(time.Second)) {
		t.Errorf("a pass after the old CA left moved the time on the Secret to %s", got)
	}
}

func TestTheRemovalOfAKeyPKIDropsCoversTheClientCAsSecrets(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-put-back")
	first := readClientCAs(t, cp)
	o := newRotation(t, cp, "rotate", 0)
	p := promoted(t, r, clock, cp, staged(t, r, clock, cp, o))
	putBackServerSide(t, p.key, nil)
	clock.SetTime(time.Now().Add(15*time.Minute + 2*time.Second))
	reconcileOnce(t, r, cp)
	d := readClientCAs(t, cp)
	if _, ok := d.key.Data["replaced.crt"]; ok || containsCert(d.bundle, first.ca) {
		t.Fatal("the old client CA stayed on dev-cakey-client after kubectl apply --server-side put it back")
	}
}

func TestNoRotationIsStagedWhileTheBundleIsGone(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-no-bundle")
	if err := k8s.Delete(t.Context(), secretOf(t, cp, "dev-client-ca")); err != nil {
		t.Fatal(err)
	}
	o := newRotation(t, cp, "rotate", 0)
	pass(t, r, clock, cp)
	if secretsOf(t, cp)["dev-cakey-client-next"] != nil {
		t.Fatal("a rotation was staged while the bundle was gone")
	}
	if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates); !strings.Contains(message, "dev-client-ca was gone") {
		t.Errorf("the object says %q, want the bundle the pass found gone named", message)
	}
	pass(t, r, clock, cp)
	if secretsOf(t, cp)["dev-cakey-client-next"] == nil {
		t.Fatal("no rotation was staged once the bundle was written again")
	}
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing)
}

func TestNoRotationIsStagedBesideOneUnderWay(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-under-way")
	o := newRotation(t, cp, "rotate", 0)
	p := promoted(t, r, clock, cp, staged(t, r, clock, cp, o))
	if err := k8s.Delete(t.Context(), o); err != nil {
		t.Fatal(err)
	}
	newRotation(t, cp, "again", 0)
	pass(t, r, clock, cp)
	pass(t, r, clock, cp)
	if again := readClientCAs(t, cp); again.next != nil || !again.ca.Equal(p.ca) {
		t.Fatal("a second rotation was staged beside one under way")
	}
}

func TestStagedClientCAIsLeftOutOfNotAfter(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-not-after")
	want := freshControlPlane(t, cp).Status.CertificatesNotAfter.Time
	newRotation(t, cp, "rotate", 0)
	r.CALifetime = 30 * time.Minute
	pass(t, r, clock, cp)
	if staged := readClientCAs(t, cp).staged; staged == nil || !staged.NotAfter.Before(want) {
		t.Fatal("no staged CA that ends first")
	}
	expectNotAfter(t, cp, want)
}

func TestCAValidityAcceptableTurnsTrueWithThePromotion(t *testing.T) {
	clock := clocktesting.NewFakePassiveClock(time.Now())
	r := longLived()
	r.Clock, r.SignerPropagation = clock, propagation
	cp := controlPlane(t, "rotation-expiring")
	expiring, err := certs.NewCA("client-ca@1", time.Now(), 300*day)
	if err != nil {
		t.Fatal(err)
	}
	if err := k8s.Create(t.Context(), &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "dev-cakey-client", Namespace: cp.Namespace}, Type: corev1.SecretTypeTLS,
		Data: map[string][]byte{lodiav1alpha1.TLSCertKey: mustPEM(t, expiring.Cert), lodiav1alpha1.TLSPrivateKeyKey: mustKeyPEM(t, expiring.Key)}}); err != nil {
		t.Fatal(err)
	}
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	expectCondition(t, cp, lodiav1alpha1.ConditionCAValidityAcceptable, metav1.ConditionFalse, lodiav1alpha1.ReasonCAExpiring)
	o := newRotation(t, cp, "rotate", 0)
	s := staged(t, r, clock, cp, o)
	expectCondition(t, cp, lodiav1alpha1.ConditionCAValidityAcceptable, metav1.ConditionFalse, lodiav1alpha1.ReasonCAExpiring)
	promoted(t, r, clock, cp, s)
	expectCondition(t, cp, lodiav1alpha1.ConditionCAValidityAcceptable, metav1.ConditionTrue, lodiav1alpha1.ReasonValid)
}

func TestASecondRotationCertifiesTheFirstsSignersNoLongerThanTheirEnd(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-second")
	first := readClientCAs(t, cp)
	one := newRotation(t, cp, "one", 0)
	p := promoted(t, r, clock, cp, staged(t, r, clock, cp, one))
	if len(signedBy(p.record, p.ca, clock.Now())) != 1 {
		t.Fatalf("the first rotation's record holds %v", subjects(p.record))
	}
	certified := signedBy(p.record, p.ca, clock.Now())[0]
	clock.SetTime(time.Now().Add(15*time.Minute + 2*time.Second))
	reconcileOnce(t, r, cp)
	reportTrustLost(t, cp)
	reconcileOnce(t, r, cp)
	expectRotation(t, one, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
	clock.SetTime(clock.Now().Add(10 * day))
	two := newRotation(t, cp, "two", 0)
	reconcileOnce(t, r, cp)
	reconcileOnce(t, r, cp)
	backdateSecret(t, cp, "dev-client-ca", propagation+2*time.Second)
	reconcileOnce(t, r, cp)
	q := readClientCAs(t, cp)
	if q.ca.Equal(p.ca) || len(q.replaced) != 1 || !q.replaced[0].Equal(p.ca) {
		t.Fatal("the second rotation did not promote")
	}
	for _, c := range q.record {
		switch {
		case slices.Equal(c.SubjectKeyId, first.signer.SubjectKeyId):
			if !c.NotAfter.Equal(certified.NotAfter) {
				t.Errorf("the first signer is certified again until %s, past its certificate's end %s", c.NotAfter, certified.NotAfter)
			}
		case c.Equal(p.signer):
		case slices.Equal(c.SubjectKeyId, p.signer.SubjectKeyId):
			if want := clock.Now().Add(30*day + time.Hour + propagation).Truncate(time.Second); !c.NotAfter.Equal(want) {
				t.Errorf("the first rotation's signer is certified until %s, want %s", c.NotAfter, want)
			}
		default:
			t.Errorf("the record holds %s, no old signer", c.Subject.CommonName)
		}
	}
	if len(q.record) != 4 {
		t.Errorf("the record holds %v, want both old signers under the first rotation's CA and each certified again", subjects(q.record))
	}
	expectRotation(t, two, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared)
}

func TestWhereThePassReturnsEarlyTheObjectsSayWhy(t *testing.T) {
	t.Run("paused", func(t *testing.T) {
		cp, r, clock := rotatingTenant(t, "rotation-paused")
		o := newRotation(t, cp, "rotate", 0)
		fresh := freshControlPlane(t, cp)
		fresh.Spec.Paused = new(true)
		if err := k8s.Update(t.Context(), fresh); err != nil {
			t.Fatal(err)
		}
		pass(t, r, clock, cp)
		expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPaused)
		if secretsOf(t, cp)["dev-cakey-client-next"] != nil {
			t.Error("a paused tenant's rotation was staged")
		}
	})
	t.Run("blocked", func(t *testing.T) {
		cp, r, clock := rotatingTenant(t, "rotation-blocked")
		o := newRotation(t, cp, "rotate", 0)
		holdSecret(t, cp)
		pass(t, r, clock, cp)
		expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates)
	})
	t.Run("being deleted", func(t *testing.T) {
		cp, r, clock := rotatingTenant(t, "rotation-deleting")
		o := newRotation(t, cp, "rotate", 0)
		fresh := freshControlPlane(t, cp)
		fresh.Finalizers = append(fresh.Finalizers, "example.com/hold")
		if err := k8s.Update(t.Context(), fresh); err != nil {
			t.Fatal(err)
		}
		if err := k8s.Delete(t.Context(), fresh); err != nil {
			t.Fatal(err)
		}
		deleteSecrets(t, cp, "dev-front-proxy-client")
		before := namespaceSecrets(t, cp.Namespace)
		pass(t, r, clock, cp)
		for name, version := range namespaceSecrets(t, cp.Namespace) {
			if before[name] != version {
				t.Errorf("a pass on a ControlPlane that is being deleted wrote %s", name)
			}
		}
		expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonControlPlaneNotFound)
	})
	t.Run("gone", func(t *testing.T) {
		cp, r, clock := rotatingTenant(t, "rotation-gone")
		o := newRotation(t, cp, "rotate", 0)
		if err := k8s.Delete(t.Context(), cp); err != nil {
			t.Fatal(err)
		}
		pass(t, r, clock, cp)
		expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonControlPlaneNotFound)
	})
}

func TestARotationSurvivesEachRefusedWrite(t *testing.T) {
	writes := rotateRefusing(t, "rotation-refused", 0)
	for nth := 1; nth <= writes; nth++ {
		t.Run(strconv.Itoa(nth), func(t *testing.T) {
			t.Parallel()
			rotateRefusing(t, "rotation-refused-"+strconv.Itoa(nth), nth)
		})
	}
}

func TestADepartureWhoseWriteFailsIsCompletedOnlyOnceTenantReportsTheBundleWithoutTheOldCA(t *testing.T) {
	for _, refused := range []string{"dev-cakey-client", "dev-kubelet-signer", "dev-client-ca"} {
		t.Run(refused, func(t *testing.T) {
			t.Parallel()
			cp, r, clock := rotatingTenant(t, "rotation-departure-"+strings.TrimPrefix(refused, "dev-"))
			first := readClientCAs(t, cp)
			reportTrustLost(t, cp)
			o := newRotation(t, cp, "rotate", 0)
			promoted(t, r, clock, cp, staged(t, r, clock, cp, o))
			clock.SetTime(time.Now().Add(15*time.Minute + 2*time.Second))
			left := clock.Now().UTC().Truncate(time.Second)
			r.Client = failingApply{Client: controller, secret: refused}
			reconcileFails(t, r, cp)
			r.Client = controller
			d := readClientCAs(t, cp)
			if !containsCert(d.bundle, first.ca) {
				t.Fatalf("the refused apply of %s left a bundle without the old client CA", refused)
			}
			if len(d.replaced) != 0 || !distrustOn(t, d.key).Equal(left) {
				t.Errorf("dev-cakey-client records %v until %s, want nothing on the record and the time the old CA left, %s", subjects(d.replaced), distrustOn(t, d.key), left)
			}
			if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting); !strings.Contains(message, "leaves dev-client-ca at PKI's next write of it") {
				t.Errorf("Completing says %q, want the bundle's write still owed", message)
			}
			if fresh := freshRotation(t, o); fresh.Status.DistrustTime == nil || !fresh.Status.DistrustTime.Time.Equal(left) {
				t.Errorf("distrustTime is %v, want the time the old CA left, %s", fresh.Status.DistrustTime, left)
			}
			reconcileOnce(t, r, cp)
			if containsCert(readClientCAs(t, cp).bundle, first.ca) {
				t.Fatal("the next pass left the old client CA in the bundle")
			}
			expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting)
			reportTrustLost(t, cp)
			reconcileOnce(t, r, cp)
			fresh := expectRotation(t, o, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)
			if fresh.Status.CompletionTime == nil || !fresh.Status.CompletionTime.After(fresh.Status.StartTime.Time) {
				t.Errorf("completionTime is %v, want after startTime %v", fresh.Status.CompletionTime, fresh.Status.StartTime)
			}
			if fresh.Status.DistrustTime == nil || !fresh.Status.DistrustTime.Time.Equal(left) || !distrustOn(t, readClientCAs(t, cp).key).Equal(left) {
				t.Errorf("Completed with distrustTime %v and %s on dev-cakey-client, want the time the old CA left, %s", fresh.Status.DistrustTime, distrustOn(t, readClientCAs(t, cp).key), left)
			}
		})
	}
}

// rotateRefusing runs a rotation with no grace, refusing the nth write of a
// Secret, and checks after every pass that no client of Lodia's and no node
// loses its trust anchor and that the promotion's order holds.
func rotateRefusing(t *testing.T, namespace string, nth int) int {
	t.Helper()
	cp, r, clock := rotatingTenant(t, namespace)
	first := readClientCAs(t, cp)
	newRotation(t, cp, "rotate", 0)
	writes := 0
	r.Client = refusingNth{Client: controller, writes: &writes, nth: nth}
	anchored := func(bundle []*x509.Certificate, c *x509.Certificate, at time.Time) bool {
		return slices.ContainsFunc(bundle, func(b *x509.Certificate) bool {
			return b.PublicKey.(interface{ Equal(crypto.PublicKey) bool }).Equal(c.PublicKey) && slices.Equal(b.RawSubject, c.RawSubject) && at.Before(b.NotAfter)
		})
	}
	for p := 1; ; p++ {
		if p > 30 {
			t.Fatal("the rotation did not end in 30 passes")
		}
		before := readClientCAs(t, cp)
		leaves := kubeconfigLeaves(t, cp)
		drained := time.Time{}
		for name := range leaves {
			if at := appliedAt(t, secretOf(t, cp, name)).Add(15 * time.Minute); at.After(drained) {
				drained = at
			}
		}
		if now := time.Now(); now.After(clock.Now()) {
			clock.SetTime(now)
		}
		previous := writes
		_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
		if err != nil && (nth <= previous || nth > writes) {
			t.Fatalf("pass %d failed though it refused no write: %v", p, err)
		}
		now := clock.Now()
		after := readClientCAs(t, cp)
		for name, leaf := range kubeconfigLeaves(t, cp) {
			if !slices.ContainsFunc(after.bundle, func(root *x509.Certificate) bool {
				return root.IsCA && !root.MaxPathLenZero && certs.Verify(leaf, root, now) == nil
			}) {
				t.Errorf("after pass %d %s verifies under no root of the bundle", p, name)
			}
		}
		if after.next != nil && after.ca.Equal(after.staged) {
			for name, leaf := range kubeconfigLeaves(t, cp) {
				if certs.Verify(leaf, after.ca, now) == nil {
					t.Errorf("after pass %d %s was issued under the new CA before its promotion ended", p, name)
				}
			}
		}
		if !anchored(after.bundle, first.signer, now) {
			t.Errorf("after pass %d the bundle holds nothing for the first signer's key: %v", p, subjects(after.bundle))
		}
		if !containsCert(after.bundle, after.signer) {
			t.Errorf("after pass %d the bundle lacks the signer the controller manager signs with", p)
		}
		if containsCert(before.bundle, first.ca) && !containsCert(after.bundle, first.ca) {
			for name, leaf := range leaves {
				if certs.Verify(leaf, after.ca, now) != nil {
					t.Errorf("pass %d dropped the old client CA while %s did not verify under the new one", p, name)
				}
			}
			if now.Before(drained) {
				t.Errorf("pass %d dropped the old client CA within fifteen minutes of a kubeconfig's write", p)
			}
		}
		for _, c := range after.record {
			if !c.Equal(first.signer) && slices.Equal(c.SubjectKeyId, first.signer.SubjectKeyId) && c.NotAfter.After(now.Add(30*day+time.Hour+propagation)) {
				t.Errorf("after pass %d the first signer is certified until %s", p, c.NotAfter)
			}
		}
		if after.next == nil && len(after.replaced) == 0 && !after.ca.Equal(first.ca) && !containsCert(after.bundle, first.ca) {
			return writes
		}
		switch {
		case after.next != nil && containsCert(after.bundle, after.staged) && time.Since(appliedAt(t, secretOf(t, cp, "dev-client-ca"))) < propagation+2*time.Second:
			backdateSecret(t, cp, "dev-client-ca", propagation+2*time.Second)
		case len(after.replaced) == 1:
			clock.SetTime(now.Add(15*time.Minute + 2*time.Second))
		}
	}
}

func TestTheOldClientCAWaitsForTheBundleToBeStored(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-bundle-gone")
	first := readClientCAs(t, cp)
	o := newRotation(t, cp, "rotate", 0)
	promoted(t, r, clock, cp, staged(t, r, clock, cp, o))
	if err := k8s.Delete(t.Context(), secretOf(t, cp, "dev-client-ca")); err != nil {
		t.Fatal(err)
	}
	clock.SetTime(time.Now().Add(15*time.Minute + 2*time.Second))
	reconcileOnce(t, r, cp)
	if s := readClientCAs(t, cp); len(s.replaced) != 1 || !containsCert(s.bundle, first.ca) {
		t.Fatal("the old client CA left while the bundle was gone, or the bundle was written again without it")
	}
	reconcileOnce(t, r, cp)
	if d := readClientCAs(t, cp); len(d.replaced) != 0 || containsCert(d.bundle, first.ca) {
		t.Fatal("the old client CA did not leave once the bundle was stored again")
	}
}

func TestAKeepingPromotionLeavesTheStampAndTheOldCAsDepartureMovesItOnce(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-keep-stamp")
	first := readClientCAs(t, cp)
	o := newRotation(t, cp, "rotate", 0)
	s := staged(t, r, clock, cp, o)
	before := reductionOf(t, cp)
	p := promoted(t, r, clock, cp, s)
	if got := reductionOf(t, cp); got != before {
		t.Errorf("the promotion moved the bundle's stamp from %s to %s", before, got)
	}
	certified := ofKey(signedBy(p.record, p.ca, clock.Now()), first.signer)
	if len(certified) != 1 {
		t.Fatalf("the signer's record holds %v, want the first signer certified once", subjects(p.record))
	}
	for name, list := range map[string][]*x509.Certificate{"bundle": p.bundle, "record": p.record} {
		if !containsCert(list, first.signer) || !containsCert(list, certified[0]) {
			t.Errorf("the %s holds %v, want the first signer under both client CAs", name, subjects(list))
		}
	}
	clock.SetTime(time.Now().Add(15*time.Minute + 2*time.Second))
	reconcileOnce(t, r, cp)
	d := readClientCAs(t, cp)
	for name, list := range map[string][]*x509.Certificate{"bundle": d.bundle, "record": d.record} {
		if left := append(signedBy(list, first.ca, clock.Now()), ofKey(list, first.ca)...); len(left) > 0 {
			t.Errorf("the %s keeps %v of the old client CA after it left", name, subjects(left))
		}
		if !containsCert(list, certified[0]) {
			t.Errorf("the %s lost the first signer's certificate under the new client CA", name)
		}
	}
	moved := reductionOf(t, cp)
	if moved == before {
		t.Fatal("the old client CA left and the bundle's stamp stayed")
	}
	clock.SetTime(clock.Now().Add(time.Hour))
	reconcileOnce(t, r, cp)
	if got := reductionOf(t, cp); got != moved {
		t.Errorf("a pass after the old client CA left moved the stamp again, from %s to %s", moved, got)
	}
}

const rejoin = "a token from kubeadm token create, then kubeadm reset and kubeadm join on the node"

const refusedUntilRejoined = "is refused until it joins again, by " + rejoin + "; while those are most of the nodes"

const approvalOff = "the controller manager's or the platform's own, until nothing trusts the old client CA and the requests to kubernetes.io/kube-apiserver-client-kubelet filed meanwhile are deleted: while the old client CA is trusted beside the new kubelet signer, a node with an old certificate gets one of the new signer; otherwise leave it on, since the nodes that join again need it"

const approvalOffNow = "if a kubelet signer or a node's certificate leaked, turn the approval of kubelet certificates off if it is not, " + approvalOff

func revoking(s *lodiav1alpha1.CredentialRotationSpec) {
	s.KubeletCertificates = lodiav1alpha1.KubeletCertificatesRevoke
}

func readyMessage(t *testing.T, o *lodiav1alpha1.CredentialRotation, status metav1.ConditionStatus, reason string) string {
	t.Helper()
	return meta.FindStatusCondition(expectRotation(t, o, status, reason).Status.Conditions, lodiav1alpha1.ConditionReady).Message
}

func TestARevokingRotationCertifiesNothingAndTheOldSignersLeaveWithTheOldCA(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-revoke")
	first := readClientCAs(t, cp)
	o := newRotation(t, cp, "rotate", 0, revoking)
	s := staged(t, r, clock, cp, o)
	if string(s.next.Data["rotation-kubelet-certificates"]) != "Revoke" {
		t.Fatalf("the staged Secret records %q", s.next.Data["rotation-kubelet-certificates"])
	}
	if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing); !strings.Contains(message, "; if a kubelet signer or a node's certificate leaked, turn the approval of kubelet certificates off before the promotion, "+approvalOff) {
		t.Errorf("Preparing says %q, want the approval off after a leak and on otherwise", message)
	}
	before := reductionOf(t, cp)
	p := promoted(t, r, clock, cp, s)
	if got := reductionOf(t, cp); got != before {
		t.Errorf("the promotion moved the bundle's stamp from %s to %s", before, got)
	}
	for name, list := range map[string][]*x509.Certificate{"bundle": p.bundle, "record": p.record} {
		if !containsCert(list, first.signer) {
			t.Errorf("the %s holds %v, want the first signer as the old client CA signed it", name, subjects(list))
		}
		if certified := ofKey(signedBy(list, p.ca, clock.Now()), first.signer); len(certified) > 0 {
			t.Errorf("the %s holds the first signer certified by the new client CA", name)
		}
	}
	if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPrepared); !strings.Contains(message, "set spec.health.holdControllerManager to false before then") || !strings.Contains(message, refusedUntilRejoined) || !strings.Contains(message, approvalOffNow) {
		t.Errorf("Prepared says %q, want the way back, the hold's step, and the approval off after a leak and on otherwise", message)
	}
	clock.SetTime(time.Now().Add(15*time.Minute + 2*time.Second))
	reconcileOnce(t, r, cp)
	d := readClientCAs(t, cp)
	for name, list := range map[string][]*x509.Certificate{"bundle": d.bundle, "record": d.record} {
		if left := append(ofKey(list, first.signer), ofKey(list, first.ca)...); len(left) > 0 {
			t.Errorf("the %s keeps %v after the old client CA left", name, subjects(left))
		}
	}
	moved := reductionOf(t, cp)
	if moved == before {
		t.Fatal("the old client CA left and the bundle's stamp stayed")
	}
	if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonCompleting); !strings.Contains(message, "set spec.health.holdControllerManager to false if it is not") || !strings.Contains(message, refusedUntilRejoined) || !strings.Contains(message, approvalOffNow) {
		t.Errorf("Completing says %q, want the way back, the hold's step, and the approval off after a leak and on otherwise", message)
	}
	clock.SetTime(clock.Now().Add(time.Hour))
	reconcileOnce(t, r, cp)
	if got := reductionOf(t, cp); got != moved {
		t.Errorf("a pass after the old client CA left moved the stamp again, from %s to %s", moved, got)
	}
	reportTrustLost(t, cp)
	reconcileOnce(t, r, cp)
	if message := readyMessage(t, o, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted); !strings.Contains(message, "; if you turned the approval of kubelet certificates off, delete the requests to kubernetes.io/kube-apiserver-client-kubelet filed while the old CA was trusted before you turn it on again; every node whose certificate one of them signed joins again by "+rejoin+", and spec.health.holdControllerManager goes back to true") {
		t.Errorf("Completed says %q, want the requests deleted before an approval that was off, the way back and the hold's end", message)
	}
}

func TestARevokingRotationNamesTheApprovalStepWhileLodiasKubeconfigsMove(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-revoke-moving")
	o := newRotation(t, cp, "rotate", 0, revoking)
	staged(t, r, clock, cp, o)
	r.Client = failingApply{Client: r.Client, secret: "dev-scheduler-kubeconfig"}
	backdateSecret(t, cp, "dev-client-ca", propagation+2*time.Second)
	if now := time.Now(); now.After(clock.Now()) {
		clock.SetTime(now)
	}
	reconcileFails(t, r, cp)
	if message := readyMessage(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonPreparing); !strings.Contains(message, "Lodia's kubeconfigs move to it; "+approvalOffNow) {
		t.Errorf("Preparing after the promotion says %q, want the approval off after a leak and on otherwise", message)
	}
}

func TestARevokingRotationNoObjectDrivesNamesTheHoldsStep(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-revoke-alone")
	o := newRotation(t, cp, "rotate", 0, revoking)
	staged(t, r, clock, cp, o)
	if err := k8s.Delete(t.Context(), o); err != nil {
		t.Fatal(err)
	}
	pass(t, r, clock, cp)
	c := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady)
	if c.Status != metav1.ConditionTrue || !strings.Contains(c.Message, "no CredentialRotation drives") || !strings.Contains(c.Message, "set spec.health.holdControllerManager to false before then") || !strings.Contains(c.Message, refusedUntilRejoined) || !strings.Contains(c.Message, approvalOffNow) {
		t.Errorf("CertificatesReady is %s: %s, want the rotation that nothing drives, the way back, the hold's step, and the approval off after a leak and on otherwise", c.Status, c.Message)
	}
}

func TestTheKeptOldSignersAreCountedByKey(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-by-key")
	first := readClientCAs(t, cp)
	clientCA := parseTLS(t, first.key)
	old := []*x509.Certificate{first.signer}
	for i := range 9 {
		c, err := clientCA.Issue(certs.Profile{CommonName: "kubelet-signer@" + strconv.Itoa(i+1), CA: true}, time.Now().Add(-time.Duration(i+1)*day), 300*day)
		if err != nil {
			t.Fatal(err)
		}
		old = append(old, c.Cert)
	}
	storeBundle(t, cp, append(slices.Clone(first.bundle), old[1:]...)...)
	pass(t, r, clock, cp)
	if record := readClientCAs(t, cp).record; len(record) != 9 {
		t.Fatalf("the signer's record holds %v before the rotation, want the nine replaced signers", subjects(record))
	}
	o := newRotation(t, cp, "rotate", 0)
	s := staged(t, r, clock, cp, o)
	before := reductionOf(t, cp)
	p := promoted(t, r, clock, cp, s)
	for _, c := range old {
		for name, list := range map[string][]*x509.Certificate{"bundle": p.bundle, "record": p.record} {
			if !containsCert(list, c) || len(ofKey(signedBy(list, p.ca, clock.Now()), c)) != 1 {
				t.Errorf("the %s lacks %s under one of the two client CAs", name, c.Subject.CommonName)
			}
		}
	}
	if got := reductionOf(t, cp); got != before {
		t.Errorf("the promotion of a rotation that keeps ten old signers moved the bundle's stamp from %s to %s", before, got)
	}
}

func TestAStagedSecretDeletedByHandMidPromotionLeavesTheOldSignersToTheOldCA(t *testing.T) {
	cp, r, clock := rotatingTenant(t, "rotation-next-deleted")
	first := readClientCAs(t, cp)
	o := newRotation(t, cp, "rotate", 0)
	s := staged(t, r, clock, cp, o)
	backdateSecret(t, cp, "dev-client-ca", propagation+2*time.Second)
	var writes []string
	r.Client = writeLog{Client: controller, writes: &writes, refuse: "dev-kubelet-signer"}
	reconcileFails(t, r, cp)
	r.Client = controller
	half := readClientCAs(t, cp)
	if !half.ca.Equal(s.staged) || half.next == nil || !half.signer.Equal(first.signer) {
		t.Fatal("a refused signer write did not leave the promotion half done")
	}
	if err := k8s.Delete(t.Context(), half.next); err != nil {
		t.Fatal(err)
	}
	pass(t, r, clock, cp)
	c := condition(t, cp, lodiav1alpha1.ConditionCertificatesReady)
	if c.Status != metav1.ConditionFalse || c.Reason != lodiav1alpha1.ReasonIssuing || !strings.Contains(c.Message, "dev-kubelet-signer holds no usable signer") {
		t.Errorf("CertificatesReady is %s %s: %s, want the signer of the old client CA unusable", c.Status, c.Reason, c.Message)
	}
	pending := secretsOf(t, cp)["dev-kubelet-signer-next"]
	if pending == nil || certs.Verify(parseTLS(t, pending).Cert, s.staged, clock.Now()) != nil {
		t.Fatal("no signer of the new client CA is staged")
	}
	after := readClientCAs(t, cp)
	if !containsCert(after.bundle, first.signer) || len(ofKey(signedBy(after.bundle, s.staged, clock.Now()), first.signer)) > 0 {
		t.Errorf("the bundle holds %v, want the first signer as the old client CA signed it and nothing certified", subjects(after.bundle))
	}
	pass(t, r, clock, cp)
	backdateSecret(t, cp, "dev-client-ca", propagation+2*time.Second)
	pass(t, r, clock, cp)
	if signer := readClientCAs(t, cp).signer; certs.Verify(signer, s.staged, clock.Now()) != nil {
		t.Fatalf("dev-kubelet-signer holds %s, want a signer of the new client CA", signer.Subject.CommonName)
	}
	expectCondition(t, cp, lodiav1alpha1.ConditionCertificatesReady, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
	clock.SetTime(time.Now().Add(15*time.Minute + 2*time.Second))
	reconcileOnce(t, r, cp)
	d := readClientCAs(t, cp)
	if left := append(ofKey(d.bundle, first.signer), ofKey(d.bundle, first.ca)...); len(left) > 0 {
		t.Errorf("the bundle keeps %v after the old client CA left", subjects(left))
	}
}

func ofKey(list []*x509.Certificate, of *x509.Certificate) []*x509.Certificate {
	var out []*x509.Certificate
	for _, c := range list {
		if bytes.Equal(c.RawSubjectPublicKeyInfo, of.RawSubjectPublicKeyInfo) {
			out = append(out, c)
		}
	}
	return out
}
