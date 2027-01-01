// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"cmp"
	"context"
	"encoding/base64"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	apiserverv1 "k8s.io/apiserver/pkg/apis/apiserver/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/encryptionkeys"
)

const (
	plain int8 = 1

	firstWalkedKey int8 = 2
	lastWalkedKey  int8 = 11

	noGrace   int8 = 0
	graceZero int8 = 1
	graceDay  int8 = 2

	asks      int8 = 1
	completed int8 = 2
	deleted   int8 = 3
)

func walkedProvider(key int8) int8 {
	if key <= plain {
		return key
	}
	return firstWalkedKey + key%2
}

func providerNamed(provider int8) lodiav1alpha1.EncryptionProvider {
	return map[int8]lodiav1alpha1.EncryptionProvider{plain: encryptionkeys.Identity, firstWalkedKey: encryptionkeys.Secretbox, firstWalkedKey + 1: encryptionkeys.AESCBC}[provider]
}

type walkedFile struct {
	First int8
	Keys  uint16
}

func fileOf(keys ...int8) walkedFile {
	f := walkedFile{First: keys[0]}
	for _, k := range keys {
		f.Keys |= 1 << k
	}
	return f
}

func (f walkedFile) has(key int8) bool { return f.Keys&(1<<key) != 0 }

func (f walkedFile) newest() int8 {
	for k := lastWalkedKey; k >= firstWalkedKey; k-- {
		if f.has(k) {
			return k
		}
	}
	return 0
}

type walkedEncryption struct {
	walkedFile
	After, Grace int8
	UIDs         uint8
	Begun, Over  bool
}

func (e walkedEncryption) lost() bool { return e.First == 0 }

type walkedAsk struct {
	State, Born int8
	Zero        bool
}

type walkedServer struct {
	Mounted walkedEncryption
	Loaded  walkedFile
	Flying  int8
}

type walkedManagement struct {
	Secret            walkedEncryption
	Loaded, Rewritten bool
	Missing, Want     int8
	Objects           [2]walkedAsk
}

type encryptionWalk struct {
	walkedManagement
	Servers              [2]walkedServer
	Value                int8
	Since, Looked        int8
	Settled              bool
	Kept, Middle         walkedEncryption
	Night                walkedManagement
	Stuck, Rough, Untrue bool
	OldKey               bool
	OtherLost, Unready   bool
	Made, Left           int8
}

type encryptionStep = walkStep[encryptionWalk]

type encryptionPass struct {
	secret  walkedEncryption
	unready bool
	reasons [2]string
}

type encryptionWalker struct {
	t         *testing.T
	kinds     string
	now       time.Time
	providers map[int8]apiserverv1.ProviderConfiguration
	numbers   map[string]int8
	passes    map[encryptionWalk]encryptionPass
}

func newEncryptionWalker(t *testing.T) *encryptionWalker {
	t.Helper()
	w := &encryptionWalker{
		t: t, now: time.Now().UTC().Truncate(time.Second),
		providers: map[int8]apiserverv1.ProviderConfiguration{plain: {Identity: &apiserverv1.IdentityConfiguration{}}},
		numbers:   map[string]int8{string(encryptionkeys.Identity): plain},
		passes:    map[encryptionWalk]encryptionPass{},
	}
	for k := firstWalkedKey; k <= lastWalkedKey; k++ {
		keys := []apiserverv1.Key{{Name: w.name(k), Secret: base64.StdEncoding.EncodeToString(slices.Repeat([]byte{byte(k)}, encryptionKeyBytes))}}
		w.numbers[w.name(k)] = k
		if providerNamed(walkedProvider(k)) == encryptionkeys.Secretbox {
			w.providers[k] = apiserverv1.ProviderConfiguration{Secretbox: &apiserverv1.SecretboxConfiguration{Keys: keys}}
		} else {
			w.providers[k] = apiserverv1.ProviderConfiguration{AESCBC: &apiserverv1.AESConfiguration{Keys: keys}}
		}
	}
	return w
}

func (w *encryptionWalker) name(key int8) string {
	return "key-" + strconv.FormatInt(w.now.Add(time.Duration(key)*time.Minute).UnixNano(), 10)
}

func (w *encryptionWalker) record(e walkedEncryption) encryptionRecord {
	providers := []apiserverv1.ProviderConfiguration{w.providers[e.First]}
	for k := plain; k <= lastWalkedKey; k++ {
		if k != e.First && e.has(k) {
			providers = append(providers, w.providers[k])
		}
	}
	rec, err := encryptionRecord{}.with(providers...)
	if err != nil {
		w.t.Fatal(err)
	}
	if e.After != 0 {
		rec.after = w.name(e.After)
	}
	for i := range 2 {
		if e.UIDs&(1<<i) != 0 {
			rec.uids = append(rec.uids, types.UID(strconv.Itoa(i)))
		}
	}
	if e.Grace != noGrace {
		rec.grace = new(map[int8]int64{graceZero: 0, graceDay: absentGrace}[e.Grace])
	}
	switch {
	case e.Over:
		rec.since = w.now.Add(-26 * time.Hour)
	case e.Begun:
		rec.since = w.now
	}
	return rec
}

func (w *encryptionWalker) walked(rec encryptionRecord, added int8) walkedEncryption {
	var out walkedEncryption
	number := func(name string) int8 {
		if k, ok := w.numbers[name]; ok {
			return k
		}
		for _, p := range rec.providers {
			if provider, other := encryptionkeys.Name(p); provider != encryptionkeys.Identity && other > name {
				w.t.Fatalf("the new key %s is not named later than %s", name, other)
			}
		}
		return added
	}
	for i, p := range rec.providers {
		_, name := encryptionkeys.Name(p)
		k := number(name)
		if i == 0 {
			out.First = k
		}
		out.Keys |= 1 << k
	}
	if rec.after != "" {
		out.After = number(rec.after)
	}
	for _, uid := range rec.uids {
		i, _ := strconv.Atoi(string(uid))
		out.UIDs |= 1 << i
	}
	if rec.grace != nil {
		out.Grace = graceDay
		if *rec.grace == 0 {
			out.Grace = graceZero
		}
	}
	out.Begun = !rec.since.IsZero()
	out.Over = out.Begun && w.now.Sub(rec.since) > 25*time.Hour
	return out
}

func (s encryptionWalk) names(i int) bool { return s.Secret.UIDs&(1<<i) != 0 }

func (s encryptionWalk) there(i int) bool {
	return s.Objects[i].State == asks
}

func (s encryptionWalk) zero() bool {
	return slices.ContainsFunc([]int{0, 1}, func(i int) bool {
		return s.there(i) && s.Objects[i].Zero
	})
}

func (s encryptionWalk) added() int8 {
	k := s.Made + 1
	if s.Want != plain && walkedProvider(k) != s.Want {
		k++
	}
	return k
}

type stubWriter struct{ client.Client }

func (stubWriter) Patch(_ context.Context, obj client.Object, _ client.Patch, _ ...client.PatchOption) error {
	obj.SetResourceVersion("2")
	return nil
}

func (w *encryptionWalker) pass(s encryptionWalk) encryptionPass {
	in := encryptionWalk{walkedManagement: s.walkedManagement, Made: s.Made, OtherLost: s.OtherLost, Unready: s.Unready}
	if out, ok := w.passes[in]; ok {
		return out
	}
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", UID: "dev"}}
	cp.Spec.APIServer = &lodiav1alpha1.APIServer{Encryption: &lodiav1alpha1.Encryption{Provider: providerNamed(s.Want)}}
	if s.Loaded {
		cp.Status.Encryption.Loaded = "1"
	}
	if s.Rewritten {
		cp.Status.Encryption.Rewritten = "1"
	}
	if s.Missing != 0 {
		_, cp.Status.Encryption.MissingKey = encryptionkeys.Name(w.providers[s.Missing])
	}
	if s.Unready {
		cp.Status.Conditions = []metav1.Condition{{Type: lodiav1alpha1.ConditionCertificatesReady, Status: metav1.ConditionFalse, LastTransitionTime: metav1.NewTime(w.now.Add(-time.Hour))}}
	}
	owned := metav1.ObjectMeta{ResourceVersion: "1", Labels: map[string]string{lodiav1alpha1.ControlPlaneLabel: "dev"}, OwnerReferences: []metav1.OwnerReference{{UID: "dev", Controller: new(true)}}}
	t := newTenant(cp, w.now)
	t.existing[contract.EtcdCertificateSecretName("dev", contract.EtcdCARole, 1)] = &corev1.Secret{ObjectMeta: owned}
	if s.OtherLost {
		t.lost[lodiav1alpha1.RotationCredentialFrontProxyCA] = "lost"
	}
	if !s.Secret.lost() {
		owned.Name = "dev-encryption-config"
		t.existing[owned.Name] = &corev1.Secret{ObjectMeta: owned, Type: corev1.SecretTypeOpaque, Data: w.record(s.Secret).content()}
	}
	c := rotatableOf(lodiav1alpha1.RotationCredentialEncryptionKey)
	var objects [2]lodiav1alpha1.CredentialRotation
	var there walkedObjects
	for i, ask := range s.Objects {
		if !s.there(i) {
			continue
		}
		o := &objects[i]
		o.Name, o.UID, o.Spec.ControlPlaneRef.Name, o.Spec.Credential = strconv.Itoa(i), types.UID(strconv.Itoa(i)), "dev", c.name
		if ask.Zero {
			o.Spec.GracePeriodSeconds = new(int64(0))
		}
		there = append(there, *o)
	}
	var err error
	if t.queues[c.name], err = (&Part{Reader: there}).readQueue(w.t.Context(), t, c, there); err != nil {
		w.t.Fatal(err)
	}
	if err := (&Part{Client: stubWriter{}}).encryptionKey(w.t.Context(), t); err != nil || t.writeErr != nil {
		w.t.Fatal(err, t.writeErr)
	}
	out := encryptionPass{secret: s.Secret, unready: len(t.lost) > 0}
	if stored := t.existing["dev-encryption-config"]; stored != nil && stored.ResourceVersion == "2" {
		out.secret = w.walked(readEncryption(stored), s.added())
	}
	for i := range objects {
		if !s.there(i) {
			continue
		}
		if status := (&Part{}).verdict(t, c, &objects[i]); status != nil {
			out.reasons[i] = status.ready.Reason
		}
	}
	w.passes[in] = out
	return out
}

func (s *encryptionWalk) stored(e walkedEncryption) {
	s.Secret, s.Loaded, s.Rewritten = e, false, false
	s.Since, s.Looked, s.Settled = 0, 0, false
}

func (s encryptionWalk) loadedByAll() bool {
	return !s.Secret.lost() && s.Servers[0].Loaded == s.Secret.walkedFile && s.Servers[1].Loaded == s.Secret.walkedFile
}

var walkedAges = []time.Duration{0, 5 * time.Minute, 24 * time.Hour}

func (w *encryptionWalker) looks(s encryptionWalk) encryptionWalk {
	at := func(age int8) time.Time {
		if age == 0 {
			return time.Time{}
		}
		return w.now.Add(-walkedAges[age-1])
	}
	age := func(at time.Time) int8 {
		if at.IsZero() {
			return 0
		}
		return int8(slices.Index(walkedAges, w.now.Sub(at))) + 1
	}
	watch := encryptionkeys.Watch{Since: at(s.Since), Looked: at(s.Looked)}
	if s.Settled {
		watch.Since = watch.Looked.Add(-walkedAges[1])
	}
	if !s.Loaded {
		watch.Shown(s.loadedByAll(), w.now)
	}
	if again := s.Loaded && s.Settled && !s.Rewritten; again || !watch.Due(s.Missing != 0).After(w.now) {
		watch.Look(s.Loaded, w.now)
		missing := ""
		if !s.Secret.has(s.Value) {
			_, missing = encryptionkeys.Name(w.providers[s.Value])
		}
		status := lodiav1alpha1.EncryptionStatus{}
		if s.Loaded {
			status.Loaded = "1"
		}
		if s.Rewritten {
			status.Rewritten = "1"
		}
		status = watch.Found(status, "1", missing, s.Value == s.Secret.First)
		s.Loaded, s.Rewritten, s.Missing = status.Loaded != "", status.Rewritten != "", w.numbers[status.MissingKey]
	}
	s.Since, s.Looked, s.Settled = age(watch.Since), age(watch.Looked), watch.Settled()
	return s
}

func (s encryptionWalk) calm() bool {
	return !s.Secret.lost() && !slices.ContainsFunc(s.Servers[:], func(server walkedServer) bool {
		return server.Mounted != s.Secret && server.Mounted != (walkedEncryption{walkedFile: s.Secret.walkedFile}) || server.Loaded != s.Secret.walkedFile || server.Flying != 0
	})
}

func (s encryptionWalk) atRest() bool {
	return s.calm() && s.Loaded && s.Settled && s.Missing == 0 && (s.Stuck || s.Rewritten && s.Value == s.Secret.First)
}

func (s encryptionWalk) aged(day bool) encryptionWalk {
	s.Since, s.Looked = min(2, 2*s.Since), min(2, 2*s.Looked)
	if day {
		for _, e := range []*walkedEncryption{&s.Secret, &s.Kept, &s.Middle, &s.Night.Secret, &s.Servers[0].Mounted, &s.Servers[1].Mounted} {
			e.Over = e.Begun
		}
		s.Looked = 3
		s.Night = s.walkedManagement
		if s.Missing == 0 && !s.OtherLost && !s.Secret.lost() {
			s.Kept = s.Secret
		}
	}
	if s.atRest() {
		s.Looked = 1
	}
	return s
}

func (w *encryptionWalker) normal(s encryptionWalk) encryptionWalk {
	left := func(kinds string) bool { return s.Left > 0 && strings.ContainsAny(w.kinds, kinds) }
	if !left("n") {
		s.Night = walkedManagement{}
	}
	if !left("c") {
		s.Middle = walkedEncryption{}
	}
	if !left("scn") && s.Secret.has(s.Value) && !slices.ContainsFunc(s.Servers[:], func(server walkedServer) bool {
		return !s.Secret.has(server.Mounted.First) || !s.Secret.has(server.Loaded.First) || server.Flying != 0 && !s.Secret.has(server.Flying)
	}) {
		s.Kept = walkedEncryption{}
	}
	if !left("s") && !s.Secret.lost() {
		for i := range s.Servers {
			s.Servers[i].Mounted = walkedEncryption{walkedFile: s.Servers[i].Mounted.walkedFile}
		}
	}
	if s.Rough && s.calm() && s.Secret.has(s.Value) {
		s.Rough = false
	}
	if s.Servers[1].before(s.Servers[0]) {
		s.Servers[0], s.Servers[1] = s.Servers[1], s.Servers[0]
	}
	return s
}

func (s walkedServer) before(o walkedServer) bool {
	return cmp.Or(
		cmp.Compare(s.Flying, o.Flying), cmp.Compare(s.Loaded.First, o.Loaded.First), cmp.Compare(s.Loaded.Keys, o.Loaded.Keys),
		cmp.Compare(s.Mounted.First, o.Mounted.First), cmp.Compare(s.Mounted.Keys, o.Mounted.Keys), cmp.Compare(s.Mounted.After, o.Mounted.After), cmp.Compare(s.Mounted.Grace, o.Mounted.Grace), cmp.Compare(s.Mounted.UIDs, o.Mounted.UIDs),
	) < 0
}

func (s encryptionWalk) older(key, born int8) bool {
	return key == plain && s.Secret.First != plain || key > plain && key <= born
}

func (w *encryptionWalker) steps(s encryptionWalk) []encryptionStep {
	var out []encryptionStep
	add := func(what string, to encryptionWalk) {
		if to = w.normal(to); to != s {
			out = append(out, encryptionStep{what, to})
		}
	}
	pass := w.pass(s)
	if pass.secret != s.Secret {
		to := s
		if to.stored(pass.secret); pass.secret.newest() > s.Made {
			to.Made = pass.secret.newest()
		}
		if s.Middle.lost() && pass.secret.First == s.Secret.First {
			to.Middle = pass.secret
		}
		if first := pass.secret.First; first != s.Secret.First {
			if !s.Secret.Over && s.zero() {
				to.Kept = s.Secret
			}
			for i, o := range s.Objects {
				to.OldKey = to.OldKey || s.Secret.newest() == s.Made && first != plain && first <= o.Born && (o.State == completed || s.there(i) && s.names(i))
			}
		}
		add(fmt.Sprintf("write %+v", pass.secret), to)
	}
	if pass.secret == s.Secret && pass.unready != s.Unready {
		to := s
		to.Unready = pass.unready
		add(fmt.Sprintf("CertificatesReady is False: %t", pass.unready), to)
	}
	if s.OtherLost {
		to := s
		to.OtherLost = false
		add("the owner puts the other key back", to)
	}
	for i, reason := range pass.reasons {
		switch to := s; {
		case reason == lodiav1alpha1.ReasonCompleted:
			to.Objects[i].State = completed
			for _, k := range []int8{s.Value, s.Servers[0].Flying, s.Servers[1].Flying, s.Servers[0].Loaded.First, s.Servers[1].Loaded.First} {
				to.Untrue = to.Untrue || !s.Rough && k != 0 && s.older(k, s.Objects[i].Born)
			}
			add(fmt.Sprintf("object %d is Completed", i), to)
		case s.Stuck && reason == lodiav1alpha1.ReasonRotationInProgress && s.there(1-i) && s.names(1-i):
			to.Objects[1-i].State = deleted
			add(fmt.Sprintf("the owner deletes object %d, which a Secret holds", 1-i), to)
		}
	}
	for i := range s.Servers {
		if to := s; !s.Secret.lost() {
			to.Servers[i].Mounted = s.Secret
			add(fmt.Sprintf("the kubelet brings %+v to API server %d", s.Secret, i), to)
		}
		to := s
		to.Servers[i].Loaded = s.Servers[i].Mounted.walkedFile
		add(fmt.Sprintf("API server %d loads %+v", i, to.Servers[i].Loaded), to)
		if to = s; s.Servers[i].Flying != 0 {
			to.Value, to.Servers[i].Flying = s.Servers[i].Flying, 0
			add(fmt.Sprintf("etcd takes the write of API server %d on %d", i, to.Value), to)
		}
		if to = s; !s.Stuck && s.Settled && s.Loaded && !s.Rewritten && s.Servers[i].Loaded.has(s.Value) {
			to.Value = s.Servers[i].Loaded.First
			add(fmt.Sprintf("an empty patch through API server %d brings the value to %d", i, to.Value), to)
		}
	}
	if !s.Secret.lost() {
		add("the reconciler asks the API servers and looks", w.looks(s))
		if s.calm() {
			add("five minutes are over", s.aged(false))
			if s.Settled && pass.secret == s.Secret && pass.unready == s.Unready {
				add("a day is over", s.aged(true))
			}
		}
	}
	put := func(what string, copied walkedEncryption) {
		to := s
		to.stored(copied)
		to.Rough = true
		add(what, to)
	}
	switch {
	case s.Secret.lost():
		for i, server := range s.Servers {
			put(fmt.Sprintf("the owner puts the files of API server %d back: %+v", i, server.Mounted), server.Mounted)
		}
		put(fmt.Sprintf("the owner puts the daily copy back: %+v", s.Kept), s.Kept)
	case s.Missing != 0 && !s.Secret.has(s.Missing) && s.Kept.has(s.Missing):
		put(fmt.Sprintf("the owner puts the newest copy back: %+v", s.Kept), s.Kept)
	}
	return out
}

func (w *encryptionWalker) events(s encryptionWalk) []encryptionStep {
	var out []encryptionStep
	add := func(kind, what string, change func(*encryptionWalk)) {
		if strings.Contains(w.kinds, kind) && s.Left > 0 {
			to := s
			to.Left--
			if change(&to); to.walkedManagement != s.walkedManagement || to.Stuck != s.Stuck || to.OtherLost != s.OtherLost || kind == "d" {
				out = append(out, encryptionStep{"* " + what, w.normal(to)})
			}
		}
	}
	for i, server := range s.Servers {
		if to := s; server.Flying == 0 && !s.Stuck {
			to.Servers[i].Flying = server.Loaded.First
			out = append(out, encryptionStep{fmt.Sprintf("* API server %d encrypts a write on %d", i, server.Loaded.First), w.normal(to)})
		}
	}
	if to := s; s.Looked != 0 {
		to.Since, to.Looked, to.Settled = 0, 0, false
		out = append(out, encryptionStep{"* THE OPERATOR starts again", w.normal(to)})
	}
	if i := slices.IndexFunc(s.Objects[:], func(o walkedAsk) bool { return o.State == 0 }); i >= 0 {
		add("o", fmt.Sprintf("OBJECT %d", i), func(to *encryptionWalk) { to.Objects[i] = walkedAsk{State: asks, Born: s.Made} })
		add("z", fmt.Sprintf("OBJECT %d with a grace of 0", i), func(to *encryptionWalk) { to.Objects[i] = walkedAsk{State: asks, Born: s.Made, Zero: true} })
	}
	for i := range s.Objects {
		if s.there(i) {
			add("l", fmt.Sprintf("THE GRACE OF OBJECT %d IS LOWERED to 0", i), func(to *encryptionWalk) { to.Objects[i].Zero = true })
			add("x", fmt.Sprintf("OBJECT %d IS DELETED", i), func(to *encryptionWalk) { to.Objects[i].State = deleted })
		}
	}
	for want := plain; want <= firstWalkedKey+1; want++ {
		add("e", "SPEC asks for "+string(providerNamed(want)), func(to *encryptionWalk) { to.Want = want })
	}
	add("t", "THE SECRET OF THE VALUE cannot be written again", func(to *encryptionWalk) {
		to.Stuck, to.Servers[0].Flying, to.Servers[1].Flying = true, 0, 0
	})
	add("a", "ANOTHER KEY is lost", func(to *encryptionWalk) { to.OtherLost = true })
	if s.Secret.lost() {
		add("d", "A DAY PASSES WITHOUT THE FILE", func(to *encryptionWalk) {
			*to = to.aged(true)
			to.Unready = true
		})
	}
	if !s.Secret.lost() {
		add("s", "THE FILE is lost", func(to *encryptionWalk) { to.stored(walkedEncryption{}) })
		for _, copied := range []walkedEncryption{{walkedFile: fileOf(firstWalkedKey)}, s.Middle} {
			if !copied.lost() {
				add("c", fmt.Sprintf("A COPY, %+v, takes the place of the file", copied), func(to *encryptionWalk) {
					to.stored(copied)
					to.Rough = true
				})
			}
		}
	}
	if !s.Night.Secret.lost() {
		add("n", "THE MANAGEMENT CLUSTER comes back from last night's copy", func(to *encryptionWalk) {
			to.stored(walkedEncryption{})
			to.walkedManagement, to.Rough = s.Night, true
			for i, o := range s.Objects {
				if o.State != 0 && s.Night.Objects[i].State == 0 {
					to.Objects[i] = walkedAsk{State: deleted}
				}
			}
		})
	}
	return out
}

func (w *encryptionWalker) broken(s encryptionWalk) string {
	readable := s.Secret.has(s.Value) || s.Kept.has(s.Value) || s.Secret.lost() && (s.Servers[0].Mounted.has(s.Value) || s.Servers[1].Mounted.has(s.Value))
	switch {
	case !readable:
		return fmt.Sprintf("the value on %d is LOST: the file has %b and the newest copy %b", s.Value, s.Secret.Keys, s.Kept.Keys)
	case s.Untrue:
		return "Completed is said while something older than the object is written or on its way"
	case s.OldKey:
		return "a key older than the object writes again"
	}
	for i, server := range s.Servers {
		if !s.Rough && !server.Loaded.has(s.Value) {
			return fmt.Sprintf("API server %d cannot read the value on %d", i, s.Value)
		}
	}
	return ""
}

func (w *encryptionWalker) rest(s encryptionWalk) string {
	over := !s.Secret.lost() && s.Loaded && s.Missing == 0 && walkedProvider(s.Secret.First) == s.Want && (s.Stuck || s.Rewritten && s.Value == s.Secret.First)
	for i, o := range s.Objects {
		over = over && (o.State != asks || s.Stuck && s.names(i))
	}
	if !over {
		return fmt.Sprintf("stuck: %+v", s)
	}
	return ""
}

func (w *encryptionWalker) walk(t *testing.T, begin encryptionWalk, kinds string) {
	t.Helper()
	w.t, w.kinds = t, kinds
	walk(t, w.normal(begin), walkSpace[encryptionWalk]{
		steps:  w.steps,
		events: w.events,
		broken: w.broken,
		rest:   w.rest,
		cut:    func(s encryptionWalk) bool { return s.Made >= lastWalkedKey-1 },
	})
}

func begun(e walkedEncryption, value int8, events int8) encryptionWalk {
	server := walkedServer{Mounted: e, Loaded: e.walkedFile}
	s := encryptionWalk{Servers: [2]walkedServer{server, server}, Value: value, Made: max(e.newest(), plain), Left: events, Kept: e}
	s.Secret, s.Want = e, walkedProvider(e.First)
	return s
}

func (w *encryptionWalker) lead(t *testing.T, s encryptionWalk, path ...string) encryptionWalk {
	t.Helper()
	for _, what := range path {
		for taken := false; ; taken = true {
			offered := slices.Concat(w.steps(s), w.events(s))
			i := slices.IndexFunc(offered, func(step encryptionStep) bool { return strings.Contains(step.what, what) })
			if i < 0 && taken {
				break
			}
			if i < 0 {
				t.Fatalf("no step %q from %+v", what, s)
			}
			s = offered[i].to
			if why := w.broken(s); why != "" {
				t.Fatalf("after %q %s", offered[i].what, why)
			}
		}
	}
	return s
}

func TestAKeyAddedBesideAnObjectOfZeroIsNotLostAfterALaterChangeOfTheProvider(t *testing.T) {
	t.Parallel()
	w := newEncryptionWalker(t)
	w.kinds = "zes"
	s := w.normal(begun(walkedEncryption{walkedFile: fileOf(firstWalkedKey)}, firstWalkedKey, 5))
	loads := []string{"the kubelet brings", " loads ", "the reconciler asks", "five minutes are over", "the reconciler asks"}
	s = w.lead(t, s, "OBJECT 0 with a grace of 0", "write {")
	s = w.lead(t, s, loads...)
	s = w.lead(t, s, "write {", "SPEC asks for aescbc", "write {", "SPEC asks for secretbox")
	s = w.lead(t, s, loads...)
	s = w.lead(t, s, "an empty patch", "the reconciler asks", "object 0 is Completed", "SPEC asks for aescbc")
	if w.pass(s).secret == s.Secret {
		s = w.lead(t, s, "a day is over")
	}
	w.lead(t, s, "write {", "the kubelet brings", " loads ", "encrypts a write on 5", "etcd takes the write", "THE FILE is lost", "the owner puts the daily copy back")
}

func TestNoOrderOfEventsLosesASecretOrLeavesOneOnAnOldKey(t *testing.T) {
	t.Parallel()
	w := newEncryptionWalker(t)
	for _, c := range []struct {
		name, kinds string
		events      int8
	}{
		{"objects that come, wait, are lowered and go", "ozlx", 4},
		{"changes of the provider", "e", 3},
		{"an object beside changes of the provider", "oze", 3},
		{"a Secret that cannot be written again", "oxt", 4},
		{"the file is lost and an old copy put back, beside an object", "osc", 3},
		{"the file is lost and an old copy put back, beside an object with a grace of 0", "zsc", 3},
		{"the file is lost and an old copy put back, beside changes of the provider", "esc", 3},
		{"the management cluster comes back", "ozen", 3},
		{"another key is lost, beside an object", "oas", 3},
		{"another key is lost, beside a change of the provider", "eas", 5},
		{"a day without the file, beside a change of the provider", "esd", 4},
	} {
		t.Run(c.name, func(t *testing.T) {
			w.walk(t, begun(walkedEncryption{walkedFile: fileOf(firstWalkedKey)}, firstWalkedKey, c.events), c.kinds)
		})
	}
	for _, c := range []struct {
		file  walkedFile
		value int8
	}{
		{fileOf(2), 2}, {fileOf(2, 4), 2}, {fileOf(4, 2), 2}, {fileOf(2, plain), 2}, {fileOf(plain, 2), 2}, {fileOf(3, 2, plain), plain},
	} {
		for _, want := range []int8{plain, firstWalkedKey, firstWalkedKey + 1} {
			t.Run(fmt.Sprintf("restored from %+v, with %s in spec", c.file, providerNamed(want)), func(t *testing.T) {
				w.t = t
				first, err := firstEncryption(providerNamed(want), w.now, w.record(walkedEncryption{walkedFile: c.file}).providers)
				if err != nil {
					t.Fatal(err)
				}
				if at := first.target(providerNamed(want)); at != 0 {
					t.Fatalf("a restored cluster has something to change from the start: what has to write is at %d of its %d providers", at, len(first.providers))
				}
				added := encryptionWalk{Made: c.file.newest()}
				added.Want = want
				s := begun(w.walked(first, added.added()), c.value, 2)
				if walkedProvider(s.Secret.First) != want || s.Secret.First != plain && s.Secret.First <= c.file.newest() {
					t.Fatalf("a restored cluster writes with %d", s.Secret.First)
				}
				w.walk(t, s, "oe")
			})
		}
	}
}
