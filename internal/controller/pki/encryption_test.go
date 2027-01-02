// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki_test

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/controller/pki"
	"go.lodia.io/lodia/internal/encryptionkeys"
)

const (
	encryptionConfig = "dev-encryption-config"
	allIssued        = "every certificate verifies"
)

var newKeyName = regexp.MustCompile(`^key-[0-9]+$`)

func ofEncryptionKey(s *lodiav1alpha1.CredentialRotationSpec) {
	s.Credential = lodiav1alpha1.RotationCredentialEncryptionKey
}

func encryptWith(t *testing.T, cp *lodiav1alpha1.ControlPlane, provider lodiav1alpha1.EncryptionProvider) {
	t.Helper()
	fresh := freshControlPlane(t, cp)
	fresh.Spec.APIServer.Encryption = &lodiav1alpha1.Encryption{Provider: provider}
	if err := k8s.Update(t.Context(), fresh); err != nil {
		t.Fatal(err)
	}
}

type encryptionRotation struct{ *keyRotation }

func encryptionTenant(t *testing.T, namespace string) encryptionRotation {
	return encryptionRotation{keyTenant(t, namespace)}
}

func (e encryptionRotation) keys(t *testing.T) []string {
	t.Helper()
	providers, ok := encryptionkeys.Read(secretOf(t, e.cp, encryptionConfig).Data[lodiav1alpha1.EncryptionConfigKey])
	if !ok {
		t.Fatal("the file of the encryption keys cannot be read")
	}
	var keys []string
	for _, p := range providers {
		provider, name := encryptionkeys.Name(p)
		keys = append(keys, string(provider)+"/"+name)
	}
	return keys
}

func (e encryptionRotation) finds(t *testing.T, change func(version string) lodiav1alpha1.EncryptionStatus) {
	t.Helper()
	raw, err := json.Marshal(change(secretOf(t, e.cp, encryptionConfig).ResourceVersion))
	if err != nil {
		t.Fatal(err)
	}
	status := map[string]any{}
	if err := json.Unmarshal(raw, &status); err != nil {
		t.Fatal(err)
	}
	applyStatusAs(t, e.cp, "test/encryption", map[string]any{"encryption": status})
}

func loaded(version string) lodiav1alpha1.EncryptionStatus {
	return lodiav1alpha1.EncryptionStatus{Loaded: version}
}

func loadedButRefused(version string) lodiav1alpha1.EncryptionStatus {
	return lodiav1alpha1.EncryptionStatus{Loaded: version, WaitsFor: "Secret web/a, which is refused"}
}

func notLoaded(string) lodiav1alpha1.EncryptionStatus {
	return lodiav1alpha1.EncryptionStatus{WaitsFor: "pod x on node y, which has not loaded the file yet"}
}

func rewritten(version string) lodiav1alpha1.EncryptionStatus {
	return lodiav1alpha1.EncryptionStatus{Loaded: version, Rewritten: version}
}

func nameOf(key string) string {
	_, name, _ := strings.Cut(key, "/")
	return name
}

func (e encryptionRotation) holds(t *testing.T, when string, want ...string) {
	t.Helper()
	if got := e.keys(t); !slices.Equal(got, want) {
		t.Fatalf("%s the file holds %v, want %v", when, got, want)
	}
}

func (e encryptionRotation) certificatesSay(t *testing.T, want string) {
	t.Helper()
	if message := certificatesReady(t, e.cp).Message; message != want {
		t.Errorf("CertificatesReady says %q, want %q", message, want)
	}
}

func (e encryptionRotation) wrote() int {
	return len(slices.DeleteFunc(slices.Clone(e.writes), func(write string) bool { return write != "apply "+encryptionConfig }))
}

func (e encryptionRotation) added(t *testing.T, provider lodiav1alpha1.EncryptionProvider, before ...string) string {
	t.Helper()
	e.pass(t)
	keys := e.keys(t)
	if len(keys) != len(before)+1 || !slices.Equal(keys[:len(before)], before) || !strings.HasPrefix(keys[len(before)], string(provider)+"/") {
		t.Fatalf("the file holds %v, want %v and one of %s behind them", keys, before, provider)
	}
	return keys[len(before)]
}

func (e encryptionRotation) refused(t *testing.T) {
	t.Helper()
	before, working := e.keys(t), e.r.Client
	e.r.Client = failingApply{Client: working, secret: encryptionConfig}
	reconcileFails(t, e.r, e.cp)
	e.r.Client = working
	e.holds(t, "after a refused write", before...)
}

func TestANewEncryptionKeyIsNamedAfterItsNanosecond(t *testing.T) {
	t.Parallel()
	r := newReconciler(time.Hour)
	cp := controlPlane(t, "pki-key-name")
	before := time.Now().UnixNano()
	reconcile(t, r, cp)
	after := time.Now().UnixNano()
	keys := encryptionRotation{&keyRotation{cp: cp}}.keys(t)
	if len(keys) != 1 {
		t.Fatalf("keys %v, want one", keys)
	}
	name := nameOf(keys[0])
	nanosecond, err := strconv.ParseInt(strings.TrimPrefix(name, "key-"), 10, 64)
	if !newKeyName.MatchString(name) || err != nil || nanosecond < before || nanosecond > after {
		t.Errorf("the new key is named %q, want key-<unix nanoseconds> of the run, between %d and %d", name, before, after)
	}
}

func TestAStoredFileOfEncryptionKeysStaysByteForByte(t *testing.T) {
	t.Parallel()
	r := newReconciler(time.Hour)
	cp := controlPlane(t, "pki-existing-key")
	reconcile(t, r, cp)
	secret := base64.StdEncoding.EncodeToString([]byte(strings.Repeat("k", 32)))
	entry := func(name string) string {
		return "  - secretbox:\n      keys:\n      - name: " + name + "\n        secret: " + secret + "\n"
	}
	existing := map[string][]byte{lodiav1alpha1.EncryptionConfigKey: []byte("apiVersion: apiserver.config.k8s.io/v1\nkind: EncryptionConfiguration\nresources:\n- resources: [secrets]\n  providers:\n" + entry("key-2") + entry("key-1"))}
	s := secretOf(t, cp, encryptionConfig)
	s.Data = existing
	if err := k8s.Update(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	reconcile(t, r, cp)
	if got := secretOf(t, cp, encryptionConfig).Data; !maps.EqualFunc(got, existing, bytes.Equal) {
		t.Fatalf("a run on the same provider, whose newest key writes, left the Secret with %q", got)
	}
}

func TestAnEncryptionKeyRotationRunsToCompletedAcrossEachStop(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name     string
		grace    time.Duration
		change   func(*lodiav1alpha1.CredentialRotationSpec)
		provider lodiav1alpha1.EncryptionProvider
		next     string
	}{
		{"day", 25 * time.Hour, withoutGrace, encryptionkeys.Secretbox, "the new key"},
		{"minutes", 10 * time.Minute, func(*lodiav1alpha1.CredentialRotationSpec) {}, encryptionkeys.AESCBC, "the new key"},
		{"week", 7 * 24 * time.Hour, func(*lodiav1alpha1.CredentialRotationSpec) {}, encryptionkeys.Secretbox, "the new key"},
		{"plain", time.Hour, func(*lodiav1alpha1.CredentialRotationSpec) {}, encryptionkeys.Identity, "identity"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := encryptionTenant(t, "encryption-whole-"+c.name)
			first := e.keys(t)[0]
			e.pass(t)
			e.certificatesSay(t, allIssued)
			o := newRotation(t, e.cp, "rotate", int64(c.grace/time.Second), ofEncryptionKey, c.change)
			if c.provider != encryptionkeys.Secretbox {
				encryptWith(t, e.cp, c.provider)
			}
			before := e.wrote()
			e.refused(t)
			expectRotation(t, o, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForCertificates)
			next, over := e.added(t, c.provider, first), e.clock.Now().Truncate(time.Second).Add(c.grace)
			for _, at := range []time.Time{e.clock.Now(), over.Add(-time.Second)} {
				e.clock.SetTime(at)
				e.pass(t)
				e.holds(t, "in the grace", first, next)
				e.says(t, o, lodiav1alpha1.ReasonPrepared, "copy Secret dev-encryption-config now; "+c.next+" writes from "+stampOf(over)+" on, and a lower gracePeriodSeconds has it write sooner", over)
				e.certificatesSay(t, allIssued+"; Secrets are written into etcd with "+nameOf(first)+" until "+stampOf(over)+", and then with "+nameOf(next)+": copy Secret dev-encryption-config now")
				e.finds(t, loadedButRefused)
			}
			e.finds(t, notLoaded)
			e.clock.SetTime(over)
			e.pass(t)
			e.holds(t, "without the file on every API server", first, next)
			e.says(t, o, lodiav1alpha1.ReasonCompleting, "copy Secret dev-encryption-config now; "+c.next+" writes once every API server has loaded it; that waits for pod x on node y, which has not loaded the file yet", over)
			e.certificatesSay(t, allIssued+"; Secrets are written into etcd with "+nameOf(first)+" until every API server has loaded the file, and then with "+nameOf(next)+": copy Secret dev-encryption-config now; that waits for pod x on node y, which has not loaded the file yet")

			e.finds(t, loaded)
			e.refused(t)
			e.finds(t, loaded)
			e.pass(t)
			e.holds(t, "after the grace", next, first)
			again := c.next + " writes, and every Secret that an old one wrote is written again"
			e.says(t, o, lodiav1alpha1.ReasonCompleting, again, over)
			e.finds(t, loadedButRefused)
			e.pass(t)
			e.says(t, o, lodiav1alpha1.ReasonCompleting, again+"; that waits for Secret web/a, which is refused", over)
			e.certificatesSay(t, allIssued+"; Secrets are written into etcd with "+nameOf(next)+", and those that another key wrote are written again; that waits for Secret web/a, which is refused")

			e.finds(t, rewritten)
			e.pass(t)
			e.says(t, o, lodiav1alpha1.ReasonCompleted, "every Secret in etcd is written by "+c.next+"; Secret dev-encryption-config keeps the old ones, for reading, and they open older snapshots until those expire and older Backups until somebody deletes them", over)
			e.certificatesSay(t, allIssued)
			e.pass(t)
			e.holds(t, "after the end", next, first)
			if wrote := e.wrote() - before; wrote != 2 {
				t.Errorf("the rotation wrote the Secret %d times, want twice", wrote)
			}
		})
	}
}

func TestANewEncryptionKeyBeginsWithTheShortestGraceOfTheObjectsThatItServes(t *testing.T) {
	t.Parallel()
	e := encryptionTenant(t, "encryption-shortest")
	week := newRotation(t, e.cp, "week", 604800, ofEncryptionKey)
	leftOut := newRotation(t, e.cp, "left-out", 0, ofEncryptionKey, withoutGrace)
	e.added(t, encryptionkeys.Secretbox, e.keys(t)[0])
	over := e.clock.Now().Truncate(time.Second).Add(25 * time.Hour)
	for _, o := range []*lodiav1alpha1.CredentialRotation{week, leftOut} {
		e.says(t, o, lodiav1alpha1.ReasonPrepared, "copy Secret dev-encryption-config now; the new key writes from "+stampOf(over)+" on, and a lower gracePeriodSeconds has it write sooner", over)
	}
}

func TestAGraceOfZeroHasTheNewEncryptionKeyWriteOnceItIsLoaded(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name  string
		grace int64
	}{{"beginning", 0}, {"middle", 90000}} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := encryptionTenant(t, "encryption-zero-"+c.name)
			first, before := e.keys(t)[0], e.wrote()
			o := newRotation(t, e.cp, "rotate", c.grace, ofEncryptionKey)
			next, since := e.added(t, encryptionkeys.Secretbox, first), e.clock.Now().Truncate(time.Second)
			e.clock.SetTime(since.Add(time.Minute))
			if c.grace > 0 {
				lowerGrace(t, o, 0)
			}
			e.pass(t)
			e.holds(t, "before the file is loaded", first, next)
			e.says(t, o, lodiav1alpha1.ReasonCompleting, "copy Secret dev-encryption-config now; the new key writes once every API server has loaded it", since)
			e.certificatesSay(t, allIssued+"; Secrets are written into etcd with "+nameOf(first)+" until every API server has loaded the file, and then with "+nameOf(next)+": copy Secret dev-encryption-config now")
			e.finds(t, loaded)
			e.pass(t)
			e.holds(t, "once it is loaded", next, first)
			e.says(t, o, lodiav1alpha1.ReasonCompleting, "the new key writes, and every Secret that an old one wrote is written again", since)
			if wrote := e.wrote() - before; wrote != 2 {
				t.Errorf("the rotation wrote the Secret %d times, want twice", wrote)
			}
		})
	}
}

func TestAChangeOfTheProviderTakesADayUnlessAnObjectBesideItAsksForLess(t *testing.T) {
	t.Parallel()
	e := encryptionTenant(t, "encryption-provider")
	first := e.keys(t)[0]
	done := newRotation(t, e.cp, "done", 0, ofEncryptionKey)
	second := e.added(t, encryptionkeys.Secretbox, first)
	for _, found := range []func(string) lodiav1alpha1.EncryptionStatus{loaded, rewritten} {
		e.finds(t, found)
		e.pass(t)
	}
	expectRotation(t, done, "True", lodiav1alpha1.ReasonCompleted)

	encryptWith(t, e.cp, encryptionkeys.AESCBC)
	third, over := e.added(t, encryptionkeys.AESCBC, second, first), e.clock.Now().Truncate(time.Second).Add(25*time.Hour)
	e.finds(t, loaded)
	e.clock.SetTime(over.Add(-time.Second))
	e.pass(t)
	e.holds(t, "in the grace of a change that no object asks for", second, first, third)
	o := newRotation(t, e.cp, "beside", 90000, ofEncryptionKey)
	e.pass(t)
	e.says(t, o, lodiav1alpha1.ReasonRotationInProgress, "a rotation of the encryption key that no CredentialRotation drives is under way, with a grace until "+stampOf(over)+"; the rotation for this object starts by itself, at the latest after that", time.Time{})
	lowerGrace(t, o, 0)
	e.pass(t)
	e.holds(t, "beside an object without a grace", third, second, first)

	e.finds(t, rewritten)
	e.pass(t)
	e.added(t, encryptionkeys.AESCBC, third, second, first)
}

func TestAKeyLeftBehindBesideAnObjectWaitsADayAtALaterChangeOfTheProvider(t *testing.T) {
	t.Parallel()
	e := encryptionTenant(t, "encryption-left-behind")
	first := e.keys(t)[0]
	done := newRotation(t, e.cp, "done", 3600, ofEncryptionKey)
	second := e.added(t, encryptionkeys.Secretbox, first)
	e.finds(t, loaded)
	e.clock.SetTime(e.clock.Now().Add(time.Hour))
	e.pass(t)
	encryptWith(t, e.cp, encryptionkeys.AESCBC)
	third, over := e.added(t, encryptionkeys.AESCBC, second, first), e.clock.Now().Truncate(time.Second).Add(25*time.Hour)
	encryptWith(t, e.cp, encryptionkeys.Secretbox)
	for _, found := range []func(string) lodiav1alpha1.EncryptionStatus{loaded, rewritten} {
		e.finds(t, found)
		e.pass(t)
	}
	expectRotation(t, done, "True", lodiav1alpha1.ReasonCompleted)

	encryptWith(t, e.cp, encryptionkeys.AESCBC)
	e.clock.SetTime(over.Add(-time.Second))
	e.pass(t)
	e.holds(t, "in the day of a key that was added beside an object which is Completed since", second, first, third)
	e.certificatesSay(t, allIssued+"; Secrets are written into etcd with "+nameOf(second)+" until "+stampOf(over)+", and then with "+nameOf(third)+": copy Secret dev-encryption-config now")
}

func TestAnObjectStartsBehindOneThatASecretHoldsOnceThatIsDeleted(t *testing.T) {
	t.Parallel()
	e := encryptionTenant(t, "encryption-turn")
	first := e.keys(t)[0]
	held := newRotation(t, e.cp, "held", 3600, ofEncryptionKey)
	second, over := e.added(t, encryptionkeys.Secretbox, first), e.clock.Now().Truncate(time.Second).Add(time.Hour)
	o := newRotation(t, e.cp, "next", 3600, ofEncryptionKey)
	e.finds(t, loadedButRefused)
	e.pass(t)
	turn := func(grace string) {
		t.Helper()
		e.says(t, o, lodiav1alpha1.ReasonRotationInProgress, "CredentialRotation held is rotating the encryption key"+grace+"; the rotation for this object starts by itself after that", time.Time{})
	}
	turn(", with a grace until " + stampOf(over))
	e.clock.SetTime(over)
	e.pass(t)
	e.holds(t, "after the grace", second, first)
	for _, found := range []func(string) lodiav1alpha1.EncryptionStatus{notLoaded, loadedButRefused} {
		e.finds(t, found)
		e.pass(t)
		turn("")
	}
	if err := k8s.Delete(t.Context(), held); err != nil {
		t.Fatal(err)
	}
	third := e.added(t, encryptionkeys.Secretbox, second, first)
	expectRotation(t, o, "False", lodiav1alpha1.ReasonPrepared)
	if err := k8s.Delete(t.Context(), o); err != nil {
		t.Fatal(err)
	}
	e.finds(t, loaded)
	e.clock.SetTime(over.Add(2 * time.Hour))
	e.pass(t)
	e.holds(t, "after the grace of an object that is deleted", third, second, first)
}

func TestTheWordOfAnObjectThatStoodBesideAnotherGoesWithIt(t *testing.T) {
	t.Parallel()
	for name, change := range map[string]func(*testing.T, encryptionRotation) func(){
		"provider": func(t *testing.T, e encryptionRotation) func() {
			t.Helper()
			encryptWith(t, e.cp, encryptionkeys.AESCBC)
			return func() {}
		},
		"uncopied": func(t *testing.T, e encryptionRotation) func() {
			t.Helper()
			held := secretOf(t, e.cp, "dev-cakey-front-proxy")
			deleteSecrets(t, e.cp, held.Name)
			e.pass(t)
			e.clock.SetTime(e.clock.Now().Add(3 * time.Minute))
			e.pass(t)
			return func() { putBack(t, e.cp, held) }
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := encryptionTenant(t, "encryption-beside-another-"+name)
			first := e.keys(t)[0]
			newRotation(t, e.cp, "rotates", 90000, ofEncryptionKey)
			e.added(t, encryptionkeys.Secretbox, first)
			goOn := change(t, e)
			beside := newRotation(t, e.cp, "beside", 0, ofEncryptionKey)
			e.pass(t)
			if err := k8s.Delete(t.Context(), beside); err != nil {
				t.Fatal(err)
			}
			goOn()
			e.pass(t)
			e.finds(t, loaded)
			e.pass(t)
			if writes := e.keys(t)[0]; writes != first {
				t.Errorf("%s writes minutes after it was added, once the object with a grace of 0 that stood beside it is deleted, want %s for a day", writes, first)
			}
		})
	}
}

func TestAChangeOfTheProviderKeepsTheWeekOfTheObjectUnderWay(t *testing.T) {
	t.Parallel()
	e := encryptionTenant(t, "encryption-week-beside-a-change")
	first := e.keys(t)[0]
	week, sooner := newRotation(t, e.cp, "week", 604800, ofEncryptionKey), newRotation(t, e.cp, "sooner", 0, ofEncryptionKey)
	second := e.added(t, encryptionkeys.Secretbox, first)
	if err := k8s.Delete(t.Context(), sooner); err != nil {
		t.Fatal(err)
	}
	encryptWith(t, e.cp, encryptionkeys.AESCBC)
	e.added(t, encryptionkeys.AESCBC, first, second)
	over := e.clock.Now().Truncate(time.Second).Add(7 * 24 * time.Hour)
	e.says(t, week, lodiav1alpha1.ReasonPrepared, "copy Secret dev-encryption-config now; the new key writes from "+stampOf(over)+" on, and a lower gracePeriodSeconds has it write sooner", over)
}

func TestNothingIsRotatedWhileTheFileLacksAKey(t *testing.T) {
	t.Parallel()
	e := encryptionTenant(t, "encryption-lacks")
	first := e.keys(t)[0]
	o := newRotation(t, e.cp, "rotate", 3600, ofEncryptionKey)
	old := secretOf(t, e.cp, encryptionConfig)
	second := e.added(t, encryptionkeys.Secretbox, first)
	e.finds(t, loaded)
	e.clock.SetTime(e.clock.Now().Add(time.Hour))
	e.pass(t)
	good := secretOf(t, e.cp, encryptionConfig)
	e.holds(t, "after the grace", second, first)

	putBack(t, e.cp, old)
	e.finds(t, func(string) lodiav1alpha1.EncryptionStatus {
		return lodiav1alpha1.EncryptionStatus{MissingKey: nameOf(second)}
	})
	lacks := "Secret dev-encryption-config lacks the encryption key " + nameOf(second) + ", which a Secret in etcd needs: put the newest copy that has it back, see https://docs.lodia.io/runbooks/encryption-key/"
	late := newRotation(t, e.cp, "late", 0, ofEncryptionKey)
	for range 2 {
		e.pass(t)
		e.holds(t, "without the second key", first)
		if c := certificatesReady(t, e.cp); c.Status != "False" || c.Reason != lodiav1alpha1.ReasonKeyMissing || c.Message != lacks {
			t.Errorf("CertificatesReady is %s, %s: %q, want False, KeyMissing: %q", c.Status, c.Reason, c.Message, lacks)
		}
		for _, object := range []*lodiav1alpha1.CredentialRotation{o, late} {
			e.says(t, object, lodiav1alpha1.ReasonWaitingForCertificates, lacks, time.Time{})
		}
		e.clock.SetTime(e.clock.Now().Add(26 * time.Hour))
	}

	putBack(t, e.cp, good)
	e.pass(t)
	e.holds(t, "with the good copy", second, first)
	e.certificatesSay(t, allIssued+"; Secrets are written into etcd with "+nameOf(second)+", and those that another key wrote are written again")
	e.finds(t, rewritten)
	e.pass(t)
	expectRotation(t, o, "True", lodiav1alpha1.ReasonCompleted)
	e.added(t, encryptionkeys.Secretbox, second, first)
}

func TestTheGraceBeginsAnewOnceAFileThatLackedAKeyIsWhole(t *testing.T) {
	t.Parallel()
	e := encryptionTenant(t, "encryption-anew")
	first := e.keys(t)[0]
	newRotation(t, e.cp, "rotate", 3600, ofEncryptionKey)
	second := e.added(t, encryptionkeys.Secretbox, first)
	e.finds(t, func(string) lodiav1alpha1.EncryptionStatus {
		return lodiav1alpha1.EncryptionStatus{MissingKey: "key-0"}
	})
	e.pass(t)
	e.clock.SetTime(e.clock.Now().Add(26 * time.Hour))
	e.finds(t, func(string) lodiav1alpha1.EncryptionStatus { return lodiav1alpha1.EncryptionStatus{WaitsFor: "pod x"} })
	e.pass(t)
	e.pass(t)
	e.finds(t, loaded)
	e.clock.SetTime(e.clock.Now().Add(time.Hour - time.Second))
	e.pass(t)
	e.holds(t, "within an hour of its last key", first, second)
	e.clock.SetTime(e.clock.Now().Add(time.Second))
	e.pass(t)
	e.holds(t, "after that hour", second, first)
}

func TestTheGraceBeginsAnewOnceTheFileCanBeCopiedAgain(t *testing.T) {
	t.Parallel()
	lost := func(name string) func(*testing.T, encryptionRotation) func() {
		return func(t *testing.T, e encryptionRotation) func() {
			t.Helper()
			held := secretOf(t, e.cp, name)
			deleteSecrets(t, e.cp, name)
			return func() { putBack(t, e.cp, held) }
		}
	}
	lostWithoutTheObject := func(t *testing.T, e encryptionRotation) func() {
		t.Helper()
		if err := k8s.Delete(t.Context(), &lodiav1alpha1.CredentialRotation{ObjectMeta: metav1.ObjectMeta{Namespace: e.cp.Namespace, Name: "rotate"}}); err != nil {
			t.Fatal(err)
		}
		return lost("dev-cakey-front-proxy")(t, e)
	}
	for i, c := range []struct {
		name  string
		grace int64
		stop  func(*testing.T, encryptionRotation) func()
	}{
		{"the file is lost, and comes back from a pod", 90000, lost(encryptionConfig)},
		{"another key is lost, and an object asks for a week", 604800, lost("dev-cakey-front-proxy")},
		{"another key is lost once an object that asked for a week is deleted", 604800, lostWithoutTheObject},
		{"another key is lost once an object with a grace of 0 is deleted", 0, lostWithoutTheObject},
		{"another key is lost beside a change of the provider", -1, lost("dev-cakey-front-proxy")},
		{"another key is lost beside a grace of 0", 0, lost("dev-cakey-front-proxy")},
		{"a name belongs to another owner", 90000, func(t *testing.T, e encryptionRotation) func() {
			t.Helper()
			own := secretOf(t, e.cp, "dev-sa-keys")
			holdSecret(t, e.cp)
			return func() {
				deleteSecrets(t, e.cp, own.Name)
				putBack(t, e.cp, own)
			}
		}},
		{"a write is refused", 90000, func(t *testing.T, e encryptionRotation) func() {
			t.Helper()
			deleteSecrets(t, e.cp, "dev-front-proxy-client")
			working := e.r.Client
			e.r.Client = failingApply{Client: working, secret: "dev-front-proxy-client"}
			return func() { e.r.Client = working }
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := encryptionTenant(t, "encryption-uncopied-"+string(rune('a'+i)))
			first, provider, grace := e.keys(t)[0], encryptionkeys.Secretbox, 25*time.Hour
			if c.grace < 0 {
				provider = encryptionkeys.AESCBC
				encryptWith(t, e.cp, provider)
			} else {
				newRotation(t, e.cp, "rotate", c.grace, ofEncryptionKey)
				grace = time.Duration(c.grace) * time.Second
			}
			second, start := e.added(t, provider, first), e.clock.Now()
			goOn := c.stop(t, e)
			for _, after := range []time.Duration{time.Minute, 3 * time.Minute, 26 * time.Hour} {
				e.clock.SetTime(start.Add(after))
				_, _ = attempt(t, e.r, e.cp)
				if ready := certificatesReady(t, e.cp); ready.Status != metav1.ConditionFalse {
					t.Fatalf("%s after it began CertificatesReady is %s: %s", after, ready.Status, ready.Message)
				}
			}
			goOn()
			e.pass(t)
			if c.grace == 0 {
				e.finds(t, loaded)
				e.pass(t)
				e.holds(t, "without a grace", second, first)
				return
			}
			e.pass(t)
			e.finds(t, loaded)
			e.clock.SetTime(e.clock.Now().Add(grace - time.Second))
			e.pass(t)
			e.holds(t, "a second before the grace that began anew ends", first, second)
			e.clock.SetTime(e.clock.Now().Add(time.Second))
			e.pass(t)
			e.holds(t, "after that grace", second, first)
		})
	}
}

func TestTheGraceGoesOnWhereCertificatesReadyWasFalseForAMinute(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name string
		lost time.Duration
		anew bool
	}{
		{"minute", time.Minute, false},
		{"longer", time.Minute + time.Second, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := encryptionTenant(t, "encryption-uncopied-"+c.name)
			first := e.keys(t)[0]
			newRotation(t, e.cp, "rotate", 3600, ofEncryptionKey)
			second := e.added(t, encryptionkeys.Secretbox, first)
			over := e.clock.Now().Truncate(time.Second).Add(time.Hour)
			held := secretOf(t, e.cp, "dev-cakey-front-proxy")
			deleteSecrets(t, e.cp, held.Name)
			for _, at := range []time.Duration{0, c.lost} {
				e.clock.SetTime(over.Add(at - 30*time.Minute))
				e.pass(t)
			}
			putBack(t, e.cp, held)
			e.pass(t)
			e.finds(t, loaded)
			e.clock.SetTime(over)
			e.pass(t)
			if anew := e.keys(t)[0] == first; anew != c.anew {
				t.Errorf("%s after CertificatesReady turned False the grace of %s began anew: %t, want %t", c.lost, second, anew, c.anew)
			}
		})
	}
}

func TestTheFileIsNotWrittenAgainWhileALaterSecretIsRefused(t *testing.T) {
	t.Parallel()
	e := encryptionTenant(t, "encryption-quota")
	newRotation(t, e.cp, "rotate", 90000, ofEncryptionKey)
	e.added(t, encryptionkeys.Secretbox, e.keys(t)[0])
	deleteSecrets(t, e.cp, "dev-etcd-client-1")
	e.r.Client = beforeApply{e.r.Client, func(s *corev1.Secret) error {
		if strings.HasPrefix(s.Name, "dev-etcd-") {
			return errors.New("exceeded quota: secrets")
		}
		return nil
	}}
	for range 3 {
		reconcileFails(t, e.r, e.cp)
		e.clock.SetTime(e.clock.Now().Add(5 * time.Minute))
	}
	version := secretOf(t, e.cp, encryptionConfig).ResourceVersion
	for range 5 {
		reconcileFails(t, e.r, e.cp)
		e.clock.SetTime(e.clock.Now().Add(2 * time.Second))
	}
	if now := secretOf(t, e.cp, encryptionConfig).ResourceVersion; now != version {
		t.Errorf("while a certificate of etcd is refused the file is written again: version %s, then %s", version, now)
	}
}

func TestARestoredClusterNeverWritesWithAKeyOfTheBackup(t *testing.T) {
	t.Parallel()
	cp := controlPlane(t, "encryption-of-backup", restoring)
	publishEndpoint(t, cp)
	older, newest := secretboxKey(), aescbcKey()
	older.Secretbox.Keys[0].Name, newest.AESCBC.Keys[0].Name = "key-1700000000000000000", "key-1700000000000000001"
	seal(t, cp.Namespace, encryptionConfiguration(t, newest, older))
	r := newReconciler(time.Hour)
	reconcile(t, r, cp)
	e := encryptionRotation{&keyRotation{cp: cp, r: r}}
	before := e.keys(t)
	encryptWith(t, cp, encryptionkeys.AESCBC)
	reconcile(t, r, cp)
	if after := e.keys(t); len(after) != len(before)+1 {
		t.Errorf("a change to the provider of the Backup's newest key leaves the file at %v, so that key is to write", after)
	}
}

func TestALackedKeyIsToldBesideWhatElseIsLost(t *testing.T) {
	t.Parallel()
	e := encryptionTenant(t, "encryption-beside")
	for _, lost := range []string{"dev-cakey-front-proxy", "dev-sa-keys"} {
		deleteSecrets(t, e.cp, lost)
		e.finds(t, func(string) lodiav1alpha1.EncryptionStatus {
			return lodiav1alpha1.EncryptionStatus{MissingKey: "key-0"}
		})
		e.pass(t)
		if c := certificatesReady(t, e.cp); !strings.Contains(c.Message, "lacks the encryption key key-0") {
			t.Errorf("without %s and without a key CertificatesReady says %q", lost, c.Message)
		}
	}
}

func TestALostFileOfEncryptionKeysIsMadeAnewOnlyWhereThereIsNoEtcd(t *testing.T) {
	t.Parallel()
	for i, c := range []struct {
		name                string
		restore, backupGone bool
	}{
		{"a tenant", false, false},
		{"a restored one", true, false},
		{"a restored one whose Backup is gone", true, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := longLived()
			cp := lostCATenant(t, fmt.Sprintf("encryption-lost-with-etcds-%d", i), c.restore, r)
			if c.backupGone {
				if err := k8s.DeleteAllOf(t.Context(), &lodiav1alpha1.Backup{}, client.InNamespace(cp.Namespace)); err != nil {
					t.Fatal(err)
				}
			}
			lost := []string{encryptionConfig}
			for name := range secretsOf(t, cp) {
				if etcdGeneration(name) > 0 {
					lost = append(lost, name)
				}
			}
			deleteSecrets(t, cp, lost...)
			for range 3 {
				attemptSeeing(t, r, cp, pki.Seen{Secrets: labelledSecrets(t, cp)})
			}
			if secretsOf(t, cp)[encryptionConfig] != nil {
				t.Fatal("a file of encryption keys was made beside an etcd")
			}
			if c := certificatesReady(t, cp); c.Status != metav1.ConditionFalse || c.Reason != lodiav1alpha1.ReasonKeyMissing || !strings.Contains(c.Message, encryptionConfig) {
				t.Errorf("CertificatesReady is %s %s: %q, want False %s naming %s", c.Status, c.Reason, c.Message, lodiav1alpha1.ReasonKeyMissing, encryptionConfig)
			}

			attemptSeeing(t, r, cp, pki.Seen{Secrets: labelledSecrets(t, cp), NoEtcdYet: true})
			if made := secretsOf(t, cp)[encryptionConfig] != nil; made == c.backupGone {
				t.Errorf("without an etcd a file of encryption keys was made: %t, want %t", made, !c.backupGone)
			}
		})
	}
}

func TestALostFileOfEncryptionKeysIsReplacedForNoObject(t *testing.T) {
	t.Parallel()
	e := encryptionTenant(t, "encryption-lost")
	before := newRotation(t, e.cp, "before", 0, ofEncryptionKey)
	e.pass(t)
	file := secretOf(t, e.cp, encryptionConfig)
	deleteSecrets(t, e.cp, encryptionConfig)
	after := newRotation(t, e.cp, "after", 0, ofEncryptionKey)
	e.pass(t)
	if secretsOf(t, e.cp)[encryptionConfig] != nil {
		t.Fatal("a lost file of encryption keys was replaced")
	}
	for _, o := range []*lodiav1alpha1.CredentialRotation{before, after} {
		e.says(t, o, lodiav1alpha1.ReasonWaitingForCertificates, "Secret dev-encryption-config is lost or cannot be read: put its newest copy back, since Lodia makes no other in its place, see https://docs.lodia.io/runbooks/encryption-key/", time.Time{})
	}
	putBack(t, e.cp, file)
	e.finds(t, loaded)
	e.pass(t)
	expectRotation(t, before, "False", lodiav1alpha1.ReasonCompleting)
}
