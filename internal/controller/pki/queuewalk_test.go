// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
)

const walkObjects = 4

type queuePhase int8

const (
	queueOver queuePhase = iota
	queueUnderWay
	queueLost
	queueOldCopy
)

type queuedObject struct {
	There, Marked, Served, Word bool
	Reason                      string
}

type queuedRecord struct {
	Phase queuePhase
	Names uint8
}

type queueWalk struct {
	Record, Newest queuedRecord
	ToldBoth       bool
	Objects        [walkObjects]queuedObject
	Wrong          string
	Made, Left     int8
}

type queueStep = walkStep[queueWalk]

type queueWalker struct {
	t       *testing.T
	now     time.Time
	cas     [4]*certs.Certificate
	bundles map[bool]*corev1.Secret
	runs    map[queueWalk][]queueStep
}

type walkedObjects []lodiav1alpha1.CredentialRotation

func (o walkedObjects) List(_ context.Context, list client.ObjectList, _ ...client.ListOption) error {
	list.(*lodiav1alpha1.CredentialRotationList).Items = o
	return nil
}

func (walkedObjects) Get(_ context.Context, key client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	obj.SetName(key.Name)
	if binding, ok := obj.(*admissionregistrationv1.ValidatingAdmissionPolicyBinding); ok {
		binding.Spec = admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec{PolicyName: key.Name, ValidationActions: []admissionregistrationv1.ValidationAction{admissionregistrationv1.Deny}}
	}
	return nil
}

func newQueueWalker(t *testing.T) *queueWalker {
	t.Helper()
	w := &queueWalker{t: t, now: time.Now().Truncate(time.Second), bundles: map[bool]*corev1.Secret{}, runs: map[queueWalk][]queueStep{}}
	for i := 1; i < len(w.cas); i++ {
		ca, err := certs.NewCA("client-ca@"+strconv.Itoa(i), w.now.Add(time.Duration(i)*time.Minute-time.Hour), 24*time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		w.cas[i] = ca
	}
	w.bundles[false], w.bundles[true] = w.bundle(set{w.cas[2].Cert}), w.bundle(set{w.cas[1].Cert, w.cas[2].Cert})
	return w
}

func (w *queueWalker) bundle(trusted set) *corev1.Secret {
	w.t.Helper()
	pem, err := certs.Bundle(trusted...)
	if err != nil {
		w.t.Fatal(err)
	}
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "dev-client-ca", Annotations: map[string]string{lodiav1alpha1.RestartTimeAnnotation: w.now.Format(time.RFC3339)}},
		Data:       map[string][]byte{lodiav1alpha1.CACertKey: pem},
	}
}

func (w *queueWalker) secret(rec record) *corev1.Secret {
	w.t.Helper()
	if rec.own == nil {
		return nil
	}
	content, err := rec.content()
	if err != nil {
		w.t.Fatal(err)
	}
	return &corev1.Secret{Data: content}
}

func (w *queueWalker) record(r queuedRecord) record {
	rec := record{}
	for o := range walkObjects {
		if r.Names&(1<<o) != 0 {
			rec.uids = append(rec.uids, types.UID(strconv.Itoa(o)))
		}
	}
	switch r.Phase {
	case queueOver:
		rec.own = w.cas[2]
	case queueUnderWay:
		rec.own, rec.replaced = w.cas[2], set{w.cas[1].Cert}
	case queueOldCopy:
		rec.own = w.cas[1]
	case queueLost:
	}
	return rec
}

func (w *queueWalker) objects(s queueWalk, credential lodiav1alpha1.RotationCredential) []lodiav1alpha1.CredentialRotation {
	var out []lodiav1alpha1.CredentialRotation
	for i, o := range s.Objects {
		if !o.There {
			continue
		}
		uid := strconv.Itoa(i)
		object := lodiav1alpha1.CredentialRotation{
			ObjectMeta: metav1.ObjectMeta{Name: "object-" + uid, UID: types.UID(uid)},
			Spec:       lodiav1alpha1.CredentialRotationSpec{ControlPlaneRef: lodiav1alpha1.LocalReference{Name: "dev"}, Credential: credential},
		}
		if o.Word {
			object.Spec.IfLost = lodiav1alpha1.IfLostReplace
		}
		if o.Marked {
			object.Annotations = map[string]string{lodiav1alpha1.DecidedUIDAnnotation: uid}
		}
		if o.Reason != "" {
			object.Status.Conditions = []metav1.Condition{{Type: lodiav1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: o.Reason}}
		}
		out = append(out, object)
	}
	return out
}

func (w *queueWalker) pass(s queueWalk, ends, follows bool, written int) queueWalk {
	w.t.Helper()
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev"}}
	if follows {
		cp.Status.Addons = trustLostAt(w.now)
	}
	objects := w.objects(s, lodiav1alpha1.RotationCredentialClientCA)
	tn := newTenant(cp, w.now)
	tn.existing["dev-cakey-client"], tn.existing["dev-client-ca"] = w.secret(w.record(s.Record)), w.bundles[s.ToldBoth]
	r := &Part{Reader: walkedObjects(objects)}
	q, err := r.readQueue(w.t.Context(), tn, tn.clientRecord(), lodiav1alpha1.RotationCredentialClientCA, objects)
	if err != nil {
		w.t.Fatal(err)
	}
	begins := false
	rec, err := readRecord(tn.existing["dev-cakey-client"]).clientStep(tn.told().client, q.wish, clientFacts{open: q.open, signed: ends, shown: ends}, w.now, func(set) (*certs.Certificate, error) {
		begins = true
		return w.cas[3], nil
	})
	if err != nil {
		w.t.Fatal(err)
	}
	if rec.own != nil {
		var names uint8
		for _, uid := range rec.uids {
			o, _ := strconv.Atoi(string(uid))
			names |= 1 << o
		}
		if begins {
			lost, word, served, open := tn.clientRecord().own == nil, false, false, false
			for i := range s.Objects {
				o := &s.Objects[i]
				open = open || o.There && s.Record.Names&(1<<i) != 0
				if names&(1<<i) != 0 {
					word, served = word || o.Word, served || o.Served
					o.Served = true
				}
			}
			switch {
			case !lost && s.Record.Phase == queueUnderWay:
				s.Wrong = "a rotation starts in the middle of another"
			case !lost && open:
				s.Wrong = "a rotation starts before each object of the one before it is Completed"
			case lost && !word:
				s.Wrong = "a lost client CA is replaced, and no object says Replace"
			case !lost && served:
				s.Wrong = "a second rotation starts for the same object"
			}
		}
		s.Record, s.ToldBoth = queuedRecord{queueOver, names}, len(rec.replaced) > 0
		if s.ToldBoth {
			s.Record.Phase = queueUnderWay
		}
		s.Newest = s.Record
		tn.existing["dev-cakey-client"], tn.existing["dev-client-ca"] = w.secret(rec), w.bundle(rec.trusted())
	}
	tn.clientQueue = q
	stands := r.clientStands(tn)
	for i := range q.objects {
		status, mark := q.verdict(cp, stands, &q.objects[i])
		n, _ := strconv.Atoi(string(q.objects[i].UID))
		o := &s.Objects[n]
		if status == nil || written == 0 {
			continue
		}
		o.Marked = o.Marked || mark
		if written == 1 {
			continue
		}
		o.Reason = status.ready.Reason
		if status.ready.Status == metav1.ConditionTrue {
			if !o.Served {
				s.Wrong = "object " + strconv.Itoa(n) + " is Completed, and no client CA was made for it"
			}
			*o = queuedObject{}
		}
	}
	return s
}

func (w *queueWalker) steps(s queueWalk) []queueStep {
	if out, ok := w.runs[s]; ok {
		return out
	}
	var out []queueStep
	for _, ends := range []bool{true, false} {
		for _, follows := range []bool{true, false} {
			for written := range 3 {
				next := w.pass(s, ends, follows, written)
				if next != s && !slices.ContainsFunc(out, func(o queueStep) bool { return o.to == next }) {
					out = append(out, queueStep{what: fmt.Sprintf("a pass, over %t, followed %t, of the objects %d of 2 written: %v", ends, follows, written, next), to: next})
				}
			}
		}
	}
	w.runs[s] = out
	return out
}

type internalQueueWalk struct {
	Records, Newest [3]queuedRecord
	ToldBoth        [3]bool
	Objects         [walkObjects]queuedObject
	Wrong           string
	Made, Left      int8
}

type internalQueueStep = walkStep[internalQueueWalk]

type internalPass struct {
	records  [3]queuedRecord
	toldBoth [3]bool
	objects  [walkObjects]queuedObject
}

type internalOutcome struct {
	internalPass
	wrong string
}

type internalQueueWalker struct {
	*queueWalker
	runs map[internalPass][]internalOutcome
}

func (w *internalQueueWalker) states(p internalPass, ends int, over bool) (*tenant, internalStates) {
	w.t.Helper()
	tn := newTenant(&lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev"}}, w.now)
	tn.cp.Status.Components = &lodiav1alpha1.ComponentsStatus{APIServer: lodiav1alpha1.ComponentStatus{RestartTime: &metav1.Time{Time: w.now}}}
	var out internalStates
	for i, name := range []string{etcdCA, tunnelCA, frontProxyCA} {
		secret, told := lodiav1alpha1.Secret("bundle-"+name), roots(w.bundles[p.toldBoth[i]])
		tn.existing[tn.secret(secret)] = w.bundles[p.toldBoth[i]]
		out = append(out, internalState{
			internalCA: internalCA{
				name: name, bundle: secret,
				gone: func(*Part, *tenant, record) time.Time {
					if ends == i {
						return w.now
					}
					return time.Time{}
				},
				lag: func(_ *tenant, rec record) string {
					if over && len(rec.replaced) == 0 {
						return ""
					}
					return "the API servers have yet to restart"
				},
			},
			told: told,
			rec:  w.record(p.records[i]).counted(told, false),
		})
	}
	return tn, out
}

func (w *internalQueueWalker) pass(p internalPass, ends int, over bool, records, written int) internalOutcome {
	w.t.Helper()
	out := internalOutcome{internalPass: p}
	objects := w.objects(queueWalk{Objects: p.objects}, lodiav1alpha1.RotationCredentialInternalCAs)
	tn, states := w.states(p, ends, over)
	r := &Part{Reader: walkedObjects(objects)}
	var err error
	if tn.internalQueue, err = r.readQueue(w.t.Context(), tn, states.names(), lodiav1alpha1.RotationCredentialInternalCAs, objects); err != nil {
		w.t.Fatal(err)
	}
	wishes, served := states.wishes(&tn.internalQueue, tn.cp), states.served(&tn.internalQueue, tn.cp)
	if len(served) == 0 {
		served = states.left()
	}
	for i, c := range states[:records] {
		begins := false
		rec, err := c.rec.internalStep(c.told, wishes[c.name], internalFacts{gone: ends == i}, func(set) (*certs.Certificate, error) {
			begins = true
			return w.cas[3], nil
		})
		if err != nil {
			w.t.Fatal(err)
		}
		if rec.own == nil {
			continue
		}
		next := queuedRecord{Phase: queueOver}
		if len(rec.replaced) > 0 {
			next.Phase = queueUnderWay
		}
		for _, uid := range rec.uids {
			o, _ := strconv.Atoi(string(uid))
			next.Names |= 1 << o
		}
		if begins {
			out.wrong = w.begun(p, c, served, next)
		}
		out.records[i], out.toldBoth[i] = next, len(rec.replaced) > 0
	}
	if records < len(states) {
		return out
	}
	_, states = w.states(out.internalPass, ends, over)
	for i := range states {
		tn.existing[tn.secret(states[i].bundle)] = w.bundles[out.toldBoth[i]]
	}
	stands := r.internalStands(tn, states)
	for i := range tn.internalQueue.objects {
		status, mark := tn.internalQueue.verdict(tn.cp, stands, &tn.internalQueue.objects[i])
		n, _ := strconv.Atoi(string(tn.internalQueue.objects[i].UID))
		o := &out.objects[n]
		if status == nil || written == 0 {
			continue
		}
		o.Marked = o.Marked || mark
		if written == 1 {
			continue
		}
		o.Reason = status.ready.Reason
		if status.ready.Status == metav1.ConditionTrue {
			if slices.ContainsFunc(out.records[:], func(r queuedRecord) bool { return r.Phase != queueOver || r.Names&(1<<n) == 0 }) {
				out.wrong = "object " + strconv.Itoa(n) + " is Completed before each record that names it is over"
			}
			*o = queuedObject{}
		}
	}
	return out
}

func (w *internalQueueWalker) begun(p internalPass, before internalState, served []types.UID, next queuedRecord) string {
	lost, word := before.rec.own == nil, false
	for i, o := range p.objects {
		under := slices.Contains(served, types.UID(strconv.Itoa(i)))
		word = word || o.There && o.Word && (under || !o.Marked)
		if next.Names&(1<<i) == 0 {
			continue
		}
		switch {
		case !under && len(served) > 0:
			return "the next rotation starts before each object of the one before it is Completed"
		case under && slices.Contains(before.rec.uids, types.UID(strconv.Itoa(i))):
			return "a second rotation of a CA starts for the same object"
		}
	}
	switch {
	case next.Names == 0:
		return "a rotation starts for nobody"
	case !lost && len(before.rec.replaced) > 0:
		return "a rotation starts in the middle of another"
	case !before.rec.namesAll(served) || len(served) == 0:
	default:
		return "a rotation starts that no object waits for"
	}
	if lost && !word {
		return "a lost CA is replaced, and no object says Replace"
	}
	if !lost && len(served) == 0 && slices.ContainsFunc(p.records[:], func(r queuedRecord) bool { return r.Phase == queueUnderWay }) &&
		!slices.ContainsFunc(p.records[:], func(r queuedRecord) bool { return r.Phase == queueLost || r.Phase == queueOldCopy }) {
		return "the next rotation starts before the one under way is over with all three"
	}
	return ""
}

func (w *internalQueueWalker) steps(s internalQueueWalk) []internalQueueStep {
	before := internalPass{s.Records, s.ToldBoth, s.Objects}
	found, ok := w.runs[before]
	if !ok {
		add := func(o internalOutcome) {
			if (o.internalPass != before || o.wrong != "") && !slices.Contains(found, o) {
				found = append(found, o)
			}
		}
		for ends := range 4 {
			if ends == 3 {
				add(w.pass(before, ends, true, 1, 0))
				add(w.pass(before, ends, true, 2, 0))
			}
			for _, over := range []bool{true, false} {
				for written := range 3 {
					add(w.pass(before, ends, over, 3, written))
				}
			}
		}
		w.runs[before] = found
	}
	var out []internalQueueStep
	for _, o := range found {
		next := s
		next.Records, next.ToldBoth, next.Objects, next.Wrong = o.records, o.toldBoth, o.objects, o.wrong
		for i, r := range next.Records {
			if r != s.Records[i] {
				next.Newest[i] = r
			}
		}
		out = append(out, internalQueueStep{what: fmt.Sprintf("a pass: %v", next), to: next})
	}
	return out
}

func (s internalQueueWalk) events(kinds string) []internalQueueStep {
	if s.Left == 0 {
		return nil
	}
	var out []internalQueueStep
	add := func(kind, what string, change func(*internalQueueWalk)) {
		if next := s; strings.Contains(kinds, kind) {
			next.Left--
			change(&next)
			out = append(out, internalQueueStep{what: "* " + what, to: next})
		}
	}
	if s.Made < walkObjects {
		add("n", "a new object", func(s *internalQueueWalk) { s.Objects[s.Made], s.Made = queuedObject{There: true}, s.Made+1 })
		add("N", "a new object that says Replace", func(s *internalQueueWalk) {
			s.Objects[s.Made], s.Made = queuedObject{There: true, Word: true}, s.Made+1
		})
	}
	for i, o := range s.Objects {
		if o.There {
			add("d", fmt.Sprintf("object %d is deleted", i), func(s *internalQueueWalk) { s.Objects[i] = queuedObject{} })
			if !o.Word {
				add("w", fmt.Sprintf("object %d says Replace", i), func(s *internalQueueWalk) { s.Objects[i].Word = true })
			}
		}
	}
	for i, r := range s.Records {
		if r.Phase == queueOver || r.Phase == queueUnderWay {
			add("l", fmt.Sprintf("record %d is lost", i), func(s *internalQueueWalk) { s.Records[i] = queuedRecord{Phase: queueLost} })
			continue
		}
		add("c", fmt.Sprintf("the newest copy of record %d comes back", i), func(s *internalQueueWalk) { s.Records[i] = s.Newest[i] })
		add("o", fmt.Sprintf("an old copy of record %d comes back", i), func(s *internalQueueWalk) { s.Records[i] = queuedRecord{Phase: queueOldCopy} })
	}
	return out
}

func (s queueWalk) events(kinds string) []queueStep {
	if s.Left == 0 {
		return nil
	}
	var out []queueStep
	add := func(kind, what string, change func(*queueWalk)) {
		if next := s; strings.Contains(kinds, kind) {
			next.Left--
			change(&next)
			out = append(out, queueStep{what: "* " + what, to: next})
		}
	}
	if s.Made < walkObjects {
		add("n", "a new object", func(s *queueWalk) { s.Objects[s.Made], s.Made = queuedObject{There: true}, s.Made+1 })
		add("N", "a new object that says Replace", func(s *queueWalk) { s.Objects[s.Made], s.Made = queuedObject{There: true, Word: true}, s.Made+1 })
	}
	for i, o := range s.Objects {
		if o.There {
			add("d", fmt.Sprintf("object %d is deleted", i), func(s *queueWalk) { s.Objects[i] = queuedObject{} })
			if !o.Word {
				add("w", fmt.Sprintf("object %d says Replace", i), func(s *queueWalk) { s.Objects[i].Word = true })
			}
		}
	}
	if s.Record.Phase == queueOver || s.Record.Phase == queueUnderWay {
		add("l", "the record is lost", func(s *queueWalk) { s.Record = queuedRecord{Phase: queueLost} })
	} else {
		add("c", "its newest copy comes back", func(s *queueWalk) {
			s.Record = s.Newest
			for i := range s.Objects {
				o := &s.Objects[i]
				o.Served = o.Served || o.There && s.Newest.Names&(1<<i) != 0
			}
		})
		add("o", "an old copy of it comes back", func(s *queueWalk) {
			s.Record = queuedRecord{Phase: queueOldCopy}
			for i := range s.Objects {
				s.Objects[i].Served = false
			}
		})
	}
	return out
}

func TestEveryObjectEndsInWhateverOrderTheyComeAndTheirRecordIsLost(t *testing.T) {
	t.Parallel()
	w := newQueueWalker(t)
	for _, c := range []struct {
		name, kinds string
		events      int8
	}{
		{"objects that come and go", "nd", 4},
		{"a record that is lost and comes back", "nNwdlco", 4},
	} {
		t.Run(c.name, func(t *testing.T) {
			w.t = t
			walk(t, queueWalk{Left: c.events}, walkSpace[queueWalk]{
				steps:  w.steps,
				events: func(s queueWalk) []queueStep { return s.events(c.kinds) },
				broken: func(s queueWalk) string { return s.Wrong },
				cut:    func(queueWalk) bool { return false },
				rest: func(s queueWalk) string {
					lost := s.Record.Phase == queueLost || s.Record.Phase == queueOldCopy
					for i, o := range s.Objects {
						recordLost := o.Marked && o.Reason == lodiav1alpha1.ReasonRecordLost && s.Record.Names&(1<<i) == 0 && strings.Contains(c.kinds, "l")
						if o.There && !recordLost && (!lost || o.Word || o.Reason != lodiav1alpha1.ReasonWaitingForCertificates) {
							return fmt.Sprintf("object %d never ends: %+v", i, s)
						}
					}
					if s.Record.Phase == queueUnderWay {
						return fmt.Sprintf("the rotation never ends: %+v", s)
					}
					return ""
				},
			})
		})
	}
}

func TestEveryObjectOfTheThreeInternalCAsEndsInWhateverOrderTheyComeAndTheirRecordsAreLost(t *testing.T) {
	t.Parallel()
	w := &internalQueueWalker{queueWalker: newQueueWalker(t), runs: map[internalPass][]internalOutcome{}}
	for _, c := range []struct {
		name, kinds string
		events      int8
	}{
		{"objects that come and go", "nd", 4},
		{"records that are lost and come back", "nNwdlco", 4},
	} {
		t.Run(c.name, func(t *testing.T) {
			w.t = t
			walk(t, internalQueueWalk{Left: c.events}, walkSpace[internalQueueWalk]{
				steps:  w.steps,
				events: func(s internalQueueWalk) []internalQueueStep { return s.events(c.kinds) },
				broken: func(s internalQueueWalk) string { return s.Wrong },
				cut:    func(internalQueueWalk) bool { return false },
				rest: func(s internalQueueWalk) string {
					var names uint8
					lost := false
					first := s.Records[0].Names
					for _, r := range s.Records {
						if c.kinds == "nd" && r.Names&first == 0 && r.Names|first != 0 {
							return fmt.Sprintf("one CA was replaced for an object, and another was not: %+v", s)
						}
						names |= r.Names
						lost = lost || r.Phase == queueLost || r.Phase == queueOldCopy
						if r.Phase == queueUnderWay {
							return fmt.Sprintf("a rotation never ends: %+v", s)
						}
					}
					open := false
					for i, o := range s.Objects {
						open = open || o.There && names&(1<<i) != 0
					}
					for i, o := range s.Objects {
						recordLost := o.Marked && o.Reason == lodiav1alpha1.ReasonRecordLost && names&(1<<i) == 0 && strings.Contains(c.kinds, "l")
						behind := o.Reason == lodiav1alpha1.ReasonRotationInProgress && names&(1<<i) == 0 && open
						if o.There && !recordLost && (!lost || o.Word || o.Reason != lodiav1alpha1.ReasonWaitingForCertificates && !behind) {
							return fmt.Sprintf("object %d never ends: %+v", i, s)
						}
					}
					return ""
				},
			})
		})
	}
}
