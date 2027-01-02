// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/discovery"
)

const walkedPairs = 5

type keyNumbers uint8

func (k keyNumbers) has(n int8) bool { return k&(1<<n) != 0 }

var (
	walkAges   = [...]time.Duration{0, time.Minute, 6 * time.Minute, 66 * time.Minute}
	walkSinces = [...]time.Duration{0, 66 * time.Minute, 26 * time.Hour, 31 * 24 * time.Hour}
	walkGraces = [...]int64{0, 3600, absentGrace, 30 * 24 * 3600}
)

type walkedKeys struct {
	Signing, Next, Grace int8
	Signed, Accepted     keyNumbers
}

func (k walkedKeys) rotating() bool { return k.Next != 0 || k.Signed != 0 }

func (k walkedKeys) newest() int8 { return max(k.Signing, k.Next) }

type walkedVolume struct {
	Signing  int8
	Accepted keyNumbers
}

func (k walkedKeys) volume() walkedVolume { return walkedVolume{k.Signing, k.Accepted} }

type walkedObject struct {
	There, Word bool
	Grace       int8
}

type keyWalk struct {
	Secret                 walkedKeys
	Applied, Served, Since int8
	Documents, Party       keyNumbers
	Volumes                [2]walkedVolume
	Tokens                 [2]int8
	Excused                [2]bool
	Rough, Strange         bool
	Driver, Waiting        walkedObject
	Drives, Asked          int8
	Past                   keyNumbers
	Copies                 [2]walkedKeys
	CopySince              int8
	Made, Left             int8
}

type keyStep = walkStep[keyWalk]

type keyWalker struct {
	t       *testing.T
	public  bool
	now     time.Time
	keys    [walkedPairs + 1]*keyPair
	numbers map[string]int8
	runs    map[keyWalk]*walkedKeys
}

func newKeyWalker(t *testing.T) *keyWalker {
	t.Helper()
	w := &keyWalker{t: t, now: time.Now().UTC().Truncate(time.Second), numbers: map[string]int8{}, runs: map[keyWalk]*walkedKeys{}}
	for i := int8(1); i <= walkedPairs; i++ {
		key, err := newKeyPair()
		if err != nil {
			t.Fatal(err)
		}
		w.keys[i], w.numbers[key.ID] = key, i
	}
	return w
}

func (w *keyWalker) appliedAgo(age int8) metav1.ObjectMeta {
	return metav1.ObjectMeta{ManagedFields: []metav1.ManagedFieldsEntry{{Time: &metav1.Time{Time: w.now.Add(-walkAges[age])}}}}
}

func (w *keyWalker) record(s keyWalk) keyRecord {
	if s.Secret.Signing == 0 {
		return keyRecord{}
	}
	rec := keyRecord{signing: w.keys[s.Secret.Signing], next: w.keys[s.Secret.Next]}
	for i := int8(1); i <= walkedPairs; i++ {
		if s.Secret.Signed.has(i) {
			rec.signed = append(rec.signed, w.keys[i].Key)
		}
	}
	if s.Secret.rotating() {
		rec.grace = new(walkGraces[s.Secret.Grace])
	}
	if s.Secret.Signed != 0 {
		rec.since = w.now.Add(-walkSinces[s.Since])
	}
	return rec
}

func (w *keyWalker) walked(rec keyRecord) walkedKeys {
	number := func(k *keyPair) int8 {
		if k == nil {
			return 0
		}
		return w.numbers[k.ID]
	}
	out := walkedKeys{Signing: number(rec.signing), Next: number(rec.next)}
	for _, k := range rec.signed {
		out.Signed |= 1 << w.numbers[k.ID]
	}
	out.Accepted = 1 << out.Signing
	for _, k := range rec.published() {
		out.Accepted |= 1 << w.numbers[k.ID]
	}
	if out.rotating() {
		out.Grace = int8(slices.Index(walkGraces[:], *rec.grace))
	}
	return out
}

func (s keyWalk) lost() bool { return s.Secret.Signing == 0 }

func (s keyWalk) open() bool { return s.Driver.There && !s.lost() && s.Secret.newest() == s.Drives }

func (s keyWalk) lowest() int8 {
	out := int8(len(walkGraces))
	if s.open() {
		out = min(out, s.Driver.Grace)
	}
	if s.Waiting.There {
		out = min(out, s.Waiting.Grace)
	}
	return out
}

func (w *keyWalker) run(s keyWalk) *walkedKeys {
	in := keyWalk{Secret: s.Secret, Applied: s.Applied, Served: s.Served, Since: s.Since, Documents: s.Documents, Driver: s.Driver, Waiting: s.Waiting, Drives: s.Drives, Made: s.Made}
	if out, ok := w.runs[in]; ok {
		return out
	}
	w.runs[in] = w.step(in)
	return w.runs[in]
}

func (w *keyWalker) step(s keyWalk) *walkedKeys {
	rec, facts := w.record(s), keyFacts{open: s.open()}
	if lowest := s.lowest(); lowest < int8(len(walkGraces)) {
		facts.lowest = new(walkGraces[lowest])
	}
	if rec.next != nil {
		var issuers Issuers
		if w.public {
			var ids []string
			for i := int8(1); i <= walkedPairs; i++ {
				if s.Documents.has(i) {
					ids = append(ids, w.keys[i].ID)
				}
			}
			issuers.Public, issuers.Documents = &lodiav1alpha1.ServiceAccountIssuer{}, &metav1.PartialObjectMetadata{ObjectMeta: w.appliedAgo(s.Served)}
			issuers.Documents.Annotations = map[string]string{discovery.KeyIDsAnnotation: strings.Join(ids, " ")}
		}
		facts.known = come(issuers.known(&corev1.Secret{ObjectMeta: w.appliedAgo(s.Applied)}, rec.next.ID, 5*time.Minute), w.now)
	}
	var asked *wish
	if s.Waiting.There {
		asked = &wish{grace: new(walkGraces[s.Waiting.Grace]), replace: s.Waiting.Word}
	}
	next, err := rec.step(asked, facts, w.now, func() (*keyPair, error) { return w.keys[s.Made+1], nil })
	if err != nil {
		w.t.Fatal(err)
	}
	if next.signing == nil {
		return nil
	}
	if out := w.walked(next); out != s.Secret {
		return &out
	}
	return nil
}

func (w *keyWalker) wrote(s keyWalk, out walkedKeys) keyWalk {
	before := s.Secret
	s.Secret, s.Applied = out, 0
	if out.newest() > s.Made {
		s.Made++
		s.Driver, s.Drives, s.Asked, s.Waiting = walkedObject{There: true, Grace: s.Waiting.Grace}, s.Made, s.Waiting.Grace, walkedObject{}
		if out.Next != 0 {
			s.Copies = [2]walkedKeys{out}
		}
	}
	if before.Signing == 0 {
		s.Rough, s.Strange, s.Excused = true, true, [2]bool{true, true}
	}
	if out.Signed != 0 && before.Signed == 0 {
		s.Since = 0
	}
	if !out.rotating() && before.rotating() || out.Next == 0 && out.newest() != before.newest() {
		s.Since = 0
		if s.Asked == 0 {
			s.Rough, s.Strange = true, true
		}
		for i, token := range s.Tokens {
			s.Excused[i] = s.Excused[i] || !out.Accepted.has(token) && walkGraces[s.Asked] < []int64{3600, absentGrace}[i]
		}
	}
	return s
}

func (w *keyWalker) normal(s keyWalk) keyWalk {
	if s.Secret.Next == 0 {
		s.Applied, s.Served = 0, 0
	}
	if !w.public {
		s.Served, s.Documents, s.Party, s.Strange = 0, 0, 0, false
	}
	s.Asked = min(s.Asked, s.lowest())
	if !s.Secret.rotating() && !s.lost() {
		s.Asked = int8(len(walkGraces))
		if s.Drives != s.Secret.newest() {
			s.Driver, s.Drives = walkedObject{}, 0
		}
	}
	return s
}

func (w *keyWalker) lets(s keyWalk, long time.Duration) keyWalk {
	older := func(ages []time.Duration, age *int8) {
		for i, at := range ages {
			if at <= long {
				*age = max(*age, int8(i))
			}
		}
	}
	older(walkAges[:], &s.Applied)
	older(walkAges[:], &s.Served)
	older(walkSinces[:], &s.Since)
	if s.Copies[1].Signing != 0 {
		older(walkSinces[:], &s.CopySince)
	}
	if long < 5*time.Minute {
		return s
	}
	if !s.lost() {
		s.Volumes = [2]walkedVolume{s.Secret.volume(), s.Secret.volume()}
		if s.Secret.Signed != 0 {
			s.Copies[1], s.CopySince = s.Secret, s.Since
		}
	}
	if s.Rough && !s.lost() {
		s.Rough = false
		for i, token := range s.Tokens {
			s.Excused[i] = !s.Volumes[0].Accepted.has(token) || s.Strange
		}
	}
	for i, after := range []time.Duration{time.Hour, 25 * time.Hour} {
		if long >= after {
			s.Tokens[i], s.Excused[i] = s.Volumes[0].Signing, s.Rough
		}
	}
	if long >= time.Hour {
		s.Party = s.Documents
		s.Strange = s.Strange && s.Documents != s.Secret.Accepted
	}
	return s
}

func (w *keyWalker) steps(s keyWalk) []keyStep {
	var out []keyStep
	add := func(what string, to keyWalk) {
		if to = w.normal(to); to != s {
			out = append(out, keyStep{what, to})
		}
	}
	written := w.run(s)
	if written != nil {
		add(fmt.Sprintf("write %+v", *written), w.wrote(s, *written))
	}
	if w.public && !s.lost() && s.Documents != s.Secret.Accepted {
		to := s
		to.Documents, to.Served = s.Secret.Accepted, 0
		add(fmt.Sprintf("the documents hold %b", to.Documents), to)
	}
	for i := range s.Volumes {
		if s.lost() {
			break
		}
		to := s
		to.Volumes[i] = s.Secret.volume()
		add(fmt.Sprintf("API server %d has %+v", i, to.Volumes[i]), to)
		to = s
		to.Tokens[0] = s.Volumes[i].Signing
		to.Excused[0] = s.Rough
		add(fmt.Sprintf("API server %d gives a token of key %d", i, to.Tokens[0]), to)
	}
	if to := s; w.public {
		to.Party = s.Documents
		add("the party outside reads the documents", to)
	}
	add("a minute is over", w.lets(s, time.Minute))
	add("six minutes are over", w.lets(s, 6*time.Minute))
	add("an hour is over", w.lets(s, 66*time.Minute))
	add("a day is over", w.lets(s, 26*time.Hour))
	add("a month is over", w.lets(s, 31*24*time.Hour))
	if s.open() && !s.Secret.rotating() && written == nil && s.Volumes == [2]walkedVolume{s.Secret.volume(), s.Secret.volume()} && (!w.public || s.Documents == s.Secret.Accepted) {
		to := s
		to.Driver, to.Drives = walkedObject{}, 0
		to.Past = 1<<(s.Made+1) - 1 - 1 - s.Secret.Accepted
		add("the rotation is over", to)
	}
	return out
}

func (w *keyWalker) events(s keyWalk, kinds string) []keyStep {
	if s.Left == 0 {
		return nil
	}
	var out []keyStep
	add := func(kind, what string, change func(*keyWalk)) {
		if strings.Contains(kinds, kind) {
			to := s
			to.Left--
			change(&to)
			out = append(out, keyStep{"* " + what, w.normal(to)})
		}
	}
	for grace := range int8(len(walkGraces)) {
		if !s.Waiting.There {
			add(string("0hdm"[grace]), fmt.Sprintf("AN OBJECT with a grace of %d s", walkGraces[grace]), func(to *keyWalk) { to.Waiting = walkedObject{There: true, Grace: grace} })
		}
		if s.open() && grace < s.Driver.Grace {
			add("l", fmt.Sprintf("ITS GRACE IS LOWERED to %d s", walkGraces[grace]), func(to *keyWalk) { to.Driver.Grace = grace })
		}
		if s.Waiting.There && grace < s.Waiting.Grace {
			add("l", fmt.Sprintf("THE GRACE OF THE ONE THAT WAITS IS LOWERED to %d s", walkGraces[grace]), func(to *keyWalk) { to.Waiting.Grace = grace })
		}
	}
	if s.Waiting.There && !s.Waiting.Word {
		add("w", "THE ONE THAT WAITS SAYS REPLACE", func(to *keyWalk) { to.Waiting.Word = true })
	}
	if s.Driver.There {
		add("x", "THE OBJECT IS DELETED", func(to *keyWalk) { to.Driver = walkedObject{} })
	}
	if !s.lost() {
		add("s", "THE SECRET is lost", func(to *keyWalk) { to.Secret = walkedKeys{} })
	}
	for i, stored := range [...]walkedKeys{{Signing: 1, Accepted: 1 << 1}, s.Copies[0], s.Copies[1]} {
		if stored.Signing == 0 || stored == s.Secret {
			continue
		}
		add("c", fmt.Sprintf("A COPY, %+v, takes the place of the Secret", stored), func(to *keyWalk) {
			to.Secret, to.Applied, to.Since = stored, 0, 0
			if i == 2 {
				to.Since = s.CopySince
			}
			to.Past &^= stored.Accepted
			to.Rough, to.Strange, to.Excused = true, true, [2]bool{true, true}
			to.Asked = stored.Grace
			clear(to.Copies[i:])
		})
	}
	return out
}

func (w *keyWalker) broken(s keyWalk) string {
	if back := (s.Secret.Accepted | s.Documents) & s.Past; back != 0 {
		return fmt.Sprintf("keys %b are trusted again, which a finished rotation has taken away", back)
	}
	if s.lost() && !s.Waiting.Word && w.run(s) != nil {
		return "a lost key is replaced, and no object says Replace"
	}
	for i, token := range s.Tokens {
		if s.Rough || s.Excused[i] {
			continue
		}
		for n, volume := range s.Volumes {
			if !volume.Accepted.has(token) {
				return fmt.Sprintf("API server %d refuses the token of key %d", n, token)
			}
		}
		if w.public && !s.Strange && !s.Party.has(token) {
			return fmt.Sprintf("the party outside refuses the token of key %d", token)
		}
	}
	if !s.Secret.rotating() {
		return ""
	}
	grace := walkGraces[min(s.lowest(), s.Secret.Grace)]
	over := grace == 0 || s.Secret.Signed != 0 && walkSinces[s.Since] >= time.Duration(grace)*time.Second
	if next := w.run(s); over && (next == nil || next.rotating()) {
		return "the grace is over, and the old key stays"
	}
	return ""
}

func (w *keyWalker) rest(s keyWalk) string {
	if s.lost() && !s.Waiting.Word {
		return ""
	}
	if s.lost() || s.Secret.rotating() || s.Driver.There || s.Waiting.There || s.Excused != [2]bool{} {
		return fmt.Sprintf("stuck: %+v", s)
	}
	return ""
}

func TestNoOrderOfEventsHasATokenRefusedOrAnOldKeyTrustedAgain(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name, kinds string
		public      bool
		events      int8
	}{
		{"one rotation", "0hdm", false, 1},
		{"one rotation with public documents", "0hdm", true, 1},
		{"objects that come, wait, are lowered and go", "0hdlx", false, 5},
		{"objects that come, wait, are lowered and go, with public documents", "0dlx", true, 4},
		{"what is lost and comes back", "0dlxscw", false, 5},
		{"what is lost and comes back, with public documents", "0dscw", true, 4},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			w := newKeyWalker(t)
			w.public = c.public
			first := walkedVolume{1, 1 << 1}
			begin := keyWalk{
				Secret: walkedKeys{Signing: 1, Accepted: 1 << 1}, Documents: 1 << 1, Party: 1 << 1, Volumes: [2]walkedVolume{first, first}, Tokens: [2]int8{1, 1},
				Made: 1, Left: c.events,
			}
			walk(t, w.normal(begin), walkSpace[keyWalk]{
				steps:  w.steps,
				events: func(s keyWalk) []keyStep { return w.events(s, c.kinds) },
				broken: w.broken,
				rest:   w.rest,
				cut:    func(s keyWalk) bool { return s.Made == walkedPairs-1 && s.Waiting.There },
			})
		})
	}
}
