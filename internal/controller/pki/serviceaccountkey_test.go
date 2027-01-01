// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-jose/go-jose/v4"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/controller/pki"
	"go.lodia.io/lodia/internal/sakeys"
	"go.lodia.io/lodia/internal/signer"
)

const (
	serviceAccountKeyLost = "Secret dev-sa-keys is lost or cannot be read: put its newest copy back, or have a CredentialRotation of ServiceAccountKey with ifLost Replace, which refuses every token of the old one at once" + seeRunbook
	apiServersRestart     = "; the rotation ends once every API server has restarted; if that takes long, the conditions of ControlPlane dev say why"
	podsRefused           = ", and pods are refused until their kubelets renew their tokens or are restarted"
	keyCompleted          = "no API server accepts a token of the old ServiceAccount key; a party outside that keeps the issuer's keys does until it reads them again"
)

func ofServiceAccountKey(s *lodiav1alpha1.CredentialRotationSpec) {
	s.Credential = lodiav1alpha1.RotationCredentialServiceAccountKey
}

type keyRotation struct {
	cp     *lodiav1alpha1.ControlPlane
	r      *pki.Part
	clock  *clocktesting.FakePassiveClock
	seen   pki.Seen
	writes []string
}

func keyTenant(t *testing.T, namespace string) *keyRotation {
	t.Helper()
	k := &keyRotation{}
	k.cp, k.r, k.clock = rotatingTenant(t, namespace)
	k.r.Client = writeLog{Client: controller, writes: &k.writes}
	return k
}

func (k *keyRotation) pass(t *testing.T) {
	t.Helper()
	k.seen.Secrets = labelledSecrets(t, k.cp)
	attemptSeeing(t, k.r, k.cp, k.seen)
}

func (k *keyRotation) passAt(t *testing.T, at time.Time) serviceAccountKeys {
	t.Helper()
	k.clock.SetTime(at)
	k.pass(t)
	return k.keys(t)
}

func (k *keyRotation) restarted(t *testing.T) {
	t.Helper()
	reportComponents(t, k.cp, map[string]any{"apiServer": map[string]any{"version": "v1.38.1", "restartTime": k.keys(t).stamp}})
	k.pass(t)
}

func (k *keyRotation) refusedPass(t *testing.T) {
	t.Helper()
	working := k.r.Client
	k.r.Client = failingApply{Client: working, secret: "dev-sa-keys"}
	reconcileFails(t, k.r, k.cp)
	k.r.Client = working
}

func (k *keyRotation) keyWrites() int {
	return len(slices.DeleteFunc(slices.Clone(k.writes), func(write string) bool { return write != "apply dev-sa-keys" }))
}

func (k *keyRotation) says(t *testing.T, o *lodiav1alpha1.CredentialRotation, reason, want string, graceEnd time.Time) {
	t.Helper()
	status := metav1.ConditionFalse
	if reason == lodiav1alpha1.ReasonCompleted {
		status = metav1.ConditionTrue
	}
	if message := readyMessage(t, o, status, reason); message != want {
		t.Errorf("%s says %q, want %q", reason, message, want)
	}
	end := freshRotation(t, o).Status.GraceEndTime
	if graceEnd.IsZero() != (end == nil) || end != nil && !end.Time.Equal(graceEnd) {
		t.Errorf("%s has the grace end at %v, want %s", reason, end, graceEnd)
	}
}

type serviceAccountKeys struct {
	signing, next string
	others        []string
	stamp         string
	secret        *corev1.Secret
}

func (k *keyRotation) keys(t *testing.T) serviceAccountKeys {
	t.Helper()
	s := secretOf(t, k.cp, "dev-sa-keys")
	set, err := sakeys.Load(s.Data)
	if err != nil {
		t.Fatal(err)
	}
	out := serviceAccountKeys{signing: set.SigningKey.ID, stamp: s.Annotations[lodiav1alpha1.RestartTimeAnnotation], secret: s}
	for _, key := range set.Keys {
		if key.ID != out.signing {
			out.others = append(out.others, key.ID)
		}
	}
	if private := s.Data["next.key"]; private != nil {
		next, err := sakeys.Load(map[string][]byte{lodiav1alpha1.SigningKeyKey: private})
		if err != nil {
			t.Fatal(err)
		}
		out.next = next.SigningKey.ID
	}
	if id := s.Annotations["lodia.io/signing-key-id"]; id != out.signing {
		t.Errorf("dev-sa-keys names %q as the key that signs, want %s", id, out.signing)
	}
	return out
}

func (k *keyRotation) holds(t *testing.T, signing, next string, others ...string) {
	t.Helper()
	got := k.keys(t)
	if got.signing != signing || got.next != next || !slices.Equal(got.others, others) {
		t.Fatalf("dev-sa-keys signs with %s, has %q wait and accepts %v, want %s, %q and %v", got.signing, got.next, got.others, signing, next, others)
	}
}

func issuers(urls ...string) []lodiav1alpha1.ServiceAccountIssuer {
	var out []lodiav1alpha1.ServiceAccountIssuer
	for _, url := range urls {
		out = append(out, lodiav1alpha1.ServiceAccountIssuer{URL: url})
	}
	return out
}

func documentsWith(at time.Time, ids ...string) *metav1.PartialObjectMetadata {
	return &metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{
		Annotations:   map[string]string{"lodia.io/key-ids": strings.Join(ids, " ")},
		ManagedFields: []metav1.ManagedFieldsEntry{{Time: &metav1.Time{Time: at}}},
	}}
}

func TestAServiceAccountKeyRotationRunsToCompleted(t *testing.T) {
	t.Parallel()
	stopped := issuers("https://id.example", "https://before.example")
	stopped[1].StoppedSigningTime = new(metav1.Now())
	for _, c := range []struct {
		name           string
		served         []lodiav1alpha1.ServiceAccountIssuer
		waits          time.Duration
		grace          time.Duration
		change         func(*lodiav1alpha1.CredentialRotationSpec)
		add, left, end string
	}{
		{"day", nil, propagation, 25 * time.Hour, withoutGrace, "", "", ""},
		{"minutes", nil, propagation, 10 * time.Minute, func(*lodiav1alpha1.CredentialRotationSpec) {}, "", podsRefused, ""},
		{"served", stopped, propagation + time.Hour, time.Hour, func(*lodiav1alpha1.CredentialRotationSpec) {},
			"; add it, key id %s, to the documents of https://id.example now", "", "; the old key can leave the documents of https://before.example, https://id.example"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			k := keyTenant(t, "sa-key-whole-"+c.name)
			k.seen.Issuers.Served = c.served
			first := k.keys(t)
			o := newRotation(t, k.cp, "rotate", int64(c.grace/time.Second), ofServiceAccountKey, c.change)

			k.pass(t)
			added := k.keys(t)
			if !slices.Equal(uidsOn(added.secret), []types.UID{o.UID}) {
				t.Fatalf("dev-sa-keys names %v, want %s", uidsOn(added.secret), o.UID)
			}
			k.holds(t, first.signing, added.next, added.next)
			signs := appliedAt(t, added.secret).Add(c.waits + time.Second)
			k.says(t, o, lodiav1alpha1.ReasonPreparing, "the new ServiceAccount key signs from "+stampOf(signs)+" on"+strings.Replace(c.add, "%s", added.next, 1), time.Time{})

			k.passAt(t, signs.Add(-time.Second))
			k.holds(t, first.signing, added.next, added.next)
			k.passAt(t, signs)
			k.holds(t, added.next, "", first.signing)
			over := signs.Add(c.grace)
			prepared := "the new ServiceAccount key signs, and tokens of the old one are accepted until " + stampOf(over) + "; a lower gracePeriodSeconds ends that sooner"
			if c.grace > time.Hour {
				prepared += ", and from " + stampOf(signs.Add(time.Hour)) + " on costs no pod that reads its token again, unless that is made for more than an hour"
			}
			k.says(t, o, lodiav1alpha1.ReasonPrepared, prepared, over)

			if s := k.passAt(t, over.Add(-time.Second)); s.stamp != first.stamp {
				t.Errorf("before a key has left, the API servers restart for %s, want %s", s.stamp, first.stamp)
			}
			k.holds(t, added.next, "", first.signing)
			if s := k.passAt(t, over); s.stamp != stampOf(over) {
				t.Errorf("after the old key has left the API servers restart for %s, want %s", s.stamp, stampOf(over))
			}
			k.holds(t, added.next, "")
			k.says(t, o, lodiav1alpha1.ReasonCompleting, "the old ServiceAccount key has left Secret dev-sa-keys"+c.left+apiServersRestart, over)
			k.restarted(t)
			k.says(t, o, lodiav1alpha1.ReasonCompleted, keyCompleted+c.end, over)
			if n := k.keyWrites(); n != 3 {
				t.Errorf("the rotation wrote dev-sa-keys %d times, want 3", n)
			}
		})
	}
}

func TestAnIssuerThatHasStoppedSigningIsAskedForNoNewKey(t *testing.T) {
	t.Parallel()
	for _, grace := range []int64{0, 3600} {
		t.Run(strconv.FormatInt(grace, 10), func(t *testing.T) {
			t.Parallel()
			k := keyTenant(t, "sa-key-stopped-"+strconv.FormatInt(grace, 10))
			stopped := issuers("https://before.example")
			stopped[0].StoppedSigningTime = new(metav1.Now())
			k.seen.Issuers.Served = stopped
			o := newRotation(t, k.cp, "rotate", grace, ofServiceAccountKey)
			k.pass(t)
			since := k.clock.Now().Truncate(time.Second)
			left := "the old ServiceAccount key has left Secret dev-sa-keys" + podsRefused + apiServersRestart
			if grace > 0 {
				signs := appliedAt(t, k.keys(t).secret).Add(propagation + time.Second)
				k.says(t, o, lodiav1alpha1.ReasonPreparing, "the new ServiceAccount key signs from "+stampOf(signs)+" on", time.Time{})
				k.passAt(t, signs)
				since = signs
				k.passAt(t, signs.Add(time.Hour))
				left = "the old ServiceAccount key has left Secret dev-sa-keys" + apiServersRestart
			}
			over := since.Add(time.Duration(grace) * time.Second)
			k.says(t, o, lodiav1alpha1.ReasonCompleting, left, over)
			k.restarted(t)
			k.says(t, o, lodiav1alpha1.ReasonCompleted, keyCompleted+"; the old key can leave the documents of https://before.example", over)
			if at := freshRotation(t, o).Status.CompletionTime; at == nil || !at.Time.Equal(k.clock.Now().Truncate(time.Second)) {
				t.Errorf("completionTime is %v, want the time of the run that found every API server restarted, %s", at, k.clock.Now())
			}
		})
	}
}

func TestAServiceAccountKeyRotationWaitsForThePublicDocuments(t *testing.T) {
	t.Parallel()
	const slow = "; if they take long, APIServerReady of ControlPlane dev says why"
	k := keyTenant(t, "sa-key-documents")
	k.seen.Issuers.Public = &issuers("https://oidc.example/uid")[0]
	first := k.keys(t)
	k.seen.Issuers.Documents = documentsWith(k.clock.Now(), first.signing)
	o := newRotation(t, k.cp, "rotate", 7200, ofServiceAccountKey)
	k.pass(t)
	next := k.keys(t).next
	refused := k.clock.Now().Add(3 * time.Hour).Truncate(time.Second)
	k.passAt(t, refused)
	k.holds(t, first.signing, next, next)
	k.says(t, o, lodiav1alpha1.ReasonPreparing, "the new ServiceAccount key signs about an hour after the public documents hold it"+slow, time.Time{})

	k.seen.Issuers.Documents = documentsWith(refused, first.signing, next)
	signs := refused.Add(65*time.Minute + time.Second)
	k.passAt(t, signs.Add(-time.Second))
	k.holds(t, first.signing, next, next)
	k.says(t, o, lodiav1alpha1.ReasonPreparing, "the new ServiceAccount key signs from "+stampOf(signs)+" on", time.Time{})
	k.passAt(t, signs)
	k.holds(t, next, "", first.signing)

	over := signs.Add(2 * time.Hour)
	k.passAt(t, over)
	k.holds(t, next, "")
	left := "the old ServiceAccount key has left Secret dev-sa-keys"
	k.says(t, o, lodiav1alpha1.ReasonCompleting, left+apiServersRestart, over)
	k.restarted(t)
	k.says(t, o, lodiav1alpha1.ReasonCompleting, left+"; the rotation ends once the public documents hold the new key alone; if that takes long, APIServerReady of ControlPlane dev says why", over)
	k.seen.Issuers.Documents = documentsWith(over, next)
	k.pass(t)
	k.says(t, o, lodiav1alpha1.ReasonCompleted, keyCompleted, over)
}

func TestAServiceAccountKeyRotationWhoseWriteIsRefusedSaysWhereItStands(t *testing.T) {
	t.Parallel()
	k := keyTenant(t, "sa-key-refused-writes")
	k.restarted(t)
	first := k.keys(t).signing
	o := newRotation(t, k.cp, "rotate", 3600, ofServiceAccountKey)
	k.refusedPass(t)
	k.says(t, o, lodiav1alpha1.ReasonWaitingForCertificates, "CertificatesReady of ControlPlane dev says what is missing", time.Time{})

	k.pass(t)
	signs := appliedAt(t, k.keys(t).secret).Add(propagation + time.Second)
	next, over := k.passAt(t, signs).signing, signs.Add(time.Hour)
	k.clock.SetTime(over)
	k.refusedPass(t)
	k.holds(t, next, "", first)
	k.says(t, o, lodiav1alpha1.ReasonCompleting, "the old ServiceAccount key leaves Secret dev-sa-keys next", over)
}

func TestAServiceAccountKeyRotationWithoutItsObjectIsToldUntilItEnds(t *testing.T) {
	t.Parallel()
	const issued = "every certificate verifies and is valid beyond its renewal time"
	k := keyTenant(t, "sa-key-undriven")
	certificatesSay := func(when, want string) {
		t.Helper()
		if message := certificatesReady(t, k.cp).Message; message != want {
			t.Errorf("%s CertificatesReady says %q, want %q", when, message, want)
		}
	}
	first := newRotation(t, k.cp, "first", 3600, ofServiceAccountKey)
	k.pass(t)
	certificatesSay("beside its object", issued)
	second := newRotation(t, k.cp, "second", 3600, ofServiceAccountKey)
	if err := k8s.Delete(t.Context(), first); err != nil {
		t.Fatal(err)
	}
	k.pass(t)
	k.says(t, second, lodiav1alpha1.ReasonRotationInProgress, "a rotation of the ServiceAccount key that no CredentialRotation drives is under way; the rotation for this object starts by itself after that", time.Time{})
	if err := k8s.Delete(t.Context(), second); err != nil {
		t.Fatal(err)
	}
	signs := appliedAt(t, k.keys(t).secret).Add(propagation + time.Second)
	k.passAt(t, signs)
	certificatesSay("in the grace", issued+"; the rotation of the ServiceAccount key runs to its end without its CredentialRotation, with a grace until "+stampOf(signs.Add(time.Hour)))
	k.passAt(t, signs.Add(time.Hour))
	certificatesSay("after the end", issued)
}

func TestALowerGraceOfAServiceAccountKey(t *testing.T) {
	t.Parallel()
	const added, used = 2, 3
	for _, c := range []struct {
		name          string
		grace, lowers int64
		after         int
		alone         bool
	}{
		{"nothing at the beginning", 0, 0, 0, true},
		{"nothing while the new key waits", 90000, 0, added, true},
		{"nothing while the old one is accepted", 90000, 0, used, true},
		{"two hours while the new key waits", 90000, 7200, added, false},
		{"two hours while the old one is accepted", 90000, 7200, used, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			k := keyTenant(t, "sa-key-lower-"+strconv.Itoa(c.after)+"-"+strconv.FormatInt(c.lowers, 10))
			k.seen.Issuers.Served = issuers("https://id.example")
			first := k.keys(t)
			o := newRotation(t, k.cp, "rotate", c.grace, ofServiceAccountKey)
			var signs time.Time
			uses := func() {
				signs = appliedAt(t, k.keys(t).secret).Add(65*time.Minute + time.Second)
				k.passAt(t, signs)
			}
			if c.after > 0 {
				k.pass(t)
			}
			if c.after == used {
				uses()
			}
			if c.after > 0 {
				lowerGrace(t, o, c.lowers)
			}
			before, at := k.keyWrites(), k.clock.Now().Add(time.Minute).Truncate(time.Second)
			s := k.passAt(t, at)

			if !c.alone {
				if c.after == added {
					if n := k.keyWrites() - before; n != 0 {
						t.Errorf("the lower grace wrote dev-sa-keys %d times while the new key waits, want none", n)
					}
					uses()
				}
				if end := freshRotation(t, o).Status.GraceEndTime; end == nil || !end.Time.Equal(signs.Add(2*time.Hour)) {
					t.Errorf("the grace ends at %v, want two hours after %s", end, signs)
				}
				return
			}
			if n := k.keyWrites() - before; n != 1 || s.signing == first.signing || s.next != "" || len(s.others) != 0 || s.stamp != stampOf(at) {
				t.Fatalf("after %d writes dev-sa-keys signs with %s, has %q wait and accepts %v, for a restart at %s, want one write that leaves a new key alone, and a restart at %s", n, s.signing, s.next, s.others, s.stamp, stampOf(at))
			}
			since := at
			if c.after == used {
				since = signs
			}
			k.says(t, o, lodiav1alpha1.ReasonCompleting, "the old ServiceAccount key has left Secret dev-sa-keys"+podsRefused+
				"; add the new one, key id "+s.signing+", which signs since "+stampOf(since)+", to the documents of https://id.example"+apiServersRestart, since)
			k.restarted(t)
			k.says(t, o, lodiav1alpha1.ReasonCompleted, keyCompleted+"; the old key can leave the documents of https://id.example", since)
		})
	}
}

func TestOnlyAnObjectThatSaysReplaceReplacesALostServiceAccountKeyAndServesAllThatWait(t *testing.T) {
	t.Parallel()
	k := keyTenant(t, "sa-key-lost")
	first := newRotation(t, k.cp, "first", 90000, ofServiceAccountKey)
	k.pass(t)
	was := k.keys(t)
	waits := newRotation(t, k.cp, "waits", 90000, ofServiceAccountKey)
	k.pass(t)
	k.says(t, waits, lodiav1alpha1.ReasonRotationInProgress, "CredentialRotation first is rotating the ServiceAccount key; the rotation for this object starts by itself after that", time.Time{})

	deleteSecrets(t, k.cp, "dev-sa-keys")
	k.pass(t)
	if c := certificatesReady(t, k.cp); c.Reason != lodiav1alpha1.ReasonKeyMissing || c.Message != serviceAccountKeyLost {
		t.Errorf("CertificatesReady is %s: %q, want both ways to a key", c.Reason, c.Message)
	}
	expectRotation(t, first, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates)

	replaces := newRotation(t, k.cp, "replaces", 90000, ofServiceAccountKey, replacing)
	k.refusedPass(t)
	s := k.passAt(t, k.clock.Now().Add(time.Minute))
	k.holds(t, s.signing, "")
	if s.signing == was.signing || s.signing == was.next || s.stamp != stampOf(k.clock.Now()) {
		t.Errorf("dev-sa-keys signs with %s, for a restart at %s, want a key of its own and a restart at %s", s.signing, s.stamp, stampOf(k.clock.Now()))
	}
	for _, o := range []*lodiav1alpha1.CredentialRotation{first, waits, replaces} {
		k.says(t, o, lodiav1alpha1.ReasonCompleting, "the old ServiceAccount key has left Secret dev-sa-keys"+podsRefused+apiServersRestart, k.clock.Now().Truncate(time.Second))
	}
}

func TestACopyOfTheServiceAccountKeysThatIsPutBackGoesOnFromWhereItWas(t *testing.T) {
	t.Parallel()
	k := keyTenant(t, "sa-key-copy")
	first := k.keys(t)
	o := newRotation(t, k.cp, "rotate", 3600, ofServiceAccountKey)
	k.pass(t)
	added := k.keys(t)
	backdateSecret(t, k.cp, "dev-sa-keys", propagation+2*time.Second)
	k.passAt(t, time.Now())
	k.holds(t, added.next, "", first.signing)

	deleteSecrets(t, k.cp, "dev-sa-keys")
	k.pass(t)
	expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates)
	putBack(t, k.cp, added.secret)
	k.pass(t)
	k.holds(t, first.signing, added.next, added.next)
	signs := appliedAt(t, k.keys(t).secret).Add(propagation + time.Second)
	k.says(t, o, lodiav1alpha1.ReasonPreparing, "the new ServiceAccount key signs from "+stampOf(signs)+" on", time.Time{})
	k.passAt(t, signs)
	k.passAt(t, signs.Add(time.Hour))
	k.holds(t, added.next, "")
	k.restarted(t)
	expectRotation(t, o, metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted)

	putBack(t, k.cp, first.secret)
	k.pass(t)
	k.holds(t, first.signing, "")
	newRotation(t, k.cp, "again", 3600, ofServiceAccountKey)
	k.pass(t)
	if s := k.keys(t); s.signing != first.signing || s.next == "" || s.next == added.next {
		t.Errorf("after an old key was put back another object has %q wait behind %s, want a key of its own behind %s", s.next, s.signing, first.signing)
	}
}

func TestAServiceAccountKeyRotationUnderATenantAPIServerAcrossEachStop(t *testing.T) {
	t.Parallel()
	k := keyTenant(t, "sa-key-tenant")
	const refreshHint = time.Second
	socketDir, err := os.MkdirTemp("", "signer")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(socketDir) })
	socket, volume := filepath.Join(socketDir, "s.sock"), t.TempDir()
	s := signer.New(volume, refreshHint, slog.New(slog.NewTextHandler(t.Output(), nil)))
	propagates := func() {
		t.Helper()
		entries, err := os.ReadDir(volume)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if err := os.Remove(filepath.Join(volume, e.Name())); err != nil {
				t.Fatal(err)
			}
		}
		for name, content := range k.keys(t).secret.Data {
			if err := os.WriteFile(filepath.Join(volume, name), content, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		if !s.Reload() {
			t.Fatal("lodia-signer cannot read dev-sa-keys")
		}
	}
	propagates()
	lis, err := signer.Listen(socket)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- s.Serve(ctx, lis) }()
	t.Cleanup(func() {
		cancel()
		if err := <-served; err != nil {
			t.Error(err)
		}
	})
	env := &envtest.Environment{UseExistingCluster: new(false)}
	env.ControlPlane.GetAPIServer().Configure().Disable("service-account-key-file").Disable("service-account-signing-key-file").Set("service-account-signing-endpoint", socket)
	cfg, err := env.Start()
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Error(err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	tenant, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tenant.CoreV1().ServiceAccounts("default").Create(t.Context(), &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "pod"}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	token := func() (token, kid string) {
		t.Helper()
		request, err := tenant.CoreV1().ServiceAccounts("default").CreateToken(t.Context(), "pod", &authenticationv1.TokenRequest{}, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		parsed, err := jose.ParseSignedCompact(request.Status.Token, []jose.SignatureAlgorithm{jose.RS256})
		if err != nil {
			t.Fatal(err)
		}
		return request.Status.Token, parsed.Signatures[0].Header.KeyID
	}
	accepted := func(token string) bool {
		t.Helper()
		review, err := tenant.AuthenticationV1().TokenReviews().Create(t.Context(), &authenticationv1.TokenReview{Spec: authenticationv1.TokenReviewSpec{Token: token}}, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return review.Status.Authenticated
	}
	published := func() []string {
		t.Helper()
		raw, err := tenant.RESTClient().Get().AbsPath("/openid/v1/jwks").DoRaw(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		var set jose.JSONWebKeySet
		if err := json.Unmarshal(raw, &set); err != nil {
			t.Fatal(err)
		}
		var ids []string
		for _, key := range set.Keys {
			ids = append(ids, key.KeyID)
		}
		return slices.Sorted(slices.Values(ids))
	}

	first := k.keys(t)
	held, kid := token()
	if kid != first.signing || !accepted(held) {
		t.Fatalf("the first token is of key %s, want %s, and accepted", kid, first.signing)
	}
	newRotation(t, k.cp, "rotate", 3600, ofServiceAccountKey)
	client := k.r.Client
	steps := func(at time.Time) serviceAccountKeys {
		t.Helper()
		k.clock.SetTime(at)
		before := k.keys(t)
		k.r.Client = failingApply{Client: controller, secret: "dev-sa-keys"}
		reconcileFails(t, k.r, k.cp)
		if !maps.EqualFunc(k.keys(t).secret.Data, before.secret.Data, slices.Equal) {
			t.Fatal("a refused write changed dev-sa-keys")
		}
		k.r.Client = client
		k.pass(t)
		behind, kid := token()
		if kid != before.signing || !accepted(behind) || !accepted(held) {
			t.Errorf("an API server whose kubelet is behind signs with %s, want %s, and accepts its token and the first one", kid, before.signing)
		}
		propagates()
		return k.keys(t)
	}

	added := steps(k.clock.Now())
	both := slices.Sorted(slices.Values([]string{first.signing, added.next}))
	waitFor(t, 30*time.Second, func() bool { return slices.Equal(published(), both) })
	if _, kid := token(); kid != first.signing || !accepted(held) {
		t.Errorf("while the next key waits %s signs, want %s, and the first token accepted", kid, first.signing)
	}

	signs := appliedAt(t, added.secret).Add(propagation + time.Second)
	steps(signs)
	renewed, kid := token()
	if kid != added.next || !accepted(renewed) || !accepted(held) {
		t.Errorf("in the grace %s signs, want %s, and both tokens accepted", kid, added.next)
	}

	steps(signs.Add(time.Hour))
	waitFor(t, 30*time.Second, func() bool { return !accepted(held) })
	if !accepted(renewed) || !slices.Equal(published(), []string{added.next}) {
		t.Errorf("after the grace the keys %v are published, want %s alone, and its token accepted", published(), added.next)
	}
}
