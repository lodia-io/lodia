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
	There, Served, Word bool
	Dated, Spent        bool
	Reason              string
}

type queuedRecord struct {
	Phase queuePhase
	Names uint8
	Dated bool
}

type queueWalk struct {
	Record, Newest queuedRecord
	ToldBoth       bool
	First          bool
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
	if r.Dated {
		rec.dated(w.now)
	}
	return rec
}

func (rec *record) dated(at time.Time) { rec.grace, rec.since = new(int64), at }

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
		if o.Dated {
			object.Status.GraceEndTime = &metav1.Time{Time: w.now}
		}
		if o.Reason != "" {
			object.Status.Conditions = []metav1.Condition{{Type: lodiav1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: o.Reason}}
		}
		out = append(out, object)
	}
	return out
}

func (w *queueWalker) pass(s queueWalk, dates, ends, follows, written bool) queueWalk {
	w.t.Helper()
	for i := range s.Objects {
		s.Objects[i].Spent = s.Objects[i].Spent || s.Objects[i].Word && s.Objects[i].Dated
	}
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev"}}
	if follows {
		cp.Status.Addons = trustLostAt(w.now)
	}
	objects := w.objects(s, lodiav1alpha1.RotationCredentialClientCA)
	tn := newTenant(cp, w.now)
	tn.seen.NoEtcdYet = s.First
	if !s.First || s.Record.Phase != queueLost {
		tn.existing["dev-cakey-client"], tn.existing["dev-client-ca"] = w.secret(w.record(s.Record)), w.bundles[s.ToldBoth]
	}
	r, c := &Part{Reader: walkedObjects(objects)}, rotatableOf(lodiav1alpha1.RotationCredentialClientCA)
	q, err := r.readQueue(w.t.Context(), tn, c, objects)
	if err != nil {
		w.t.Fatal(err)
	}
	begins := false
	rec, err := tn.clientRecord().step(tn.told().client, q.wish, q.open != "", ends, func(set) (*certs.Certificate, error) {
		begins = true
		return w.cas[3], nil
	})
	if err != nil {
		w.t.Fatal(err)
	}
	if rec.own != nil {
		if dates && !begins && len(rec.replaced) > 0 {
			rec.dated(w.now)
		}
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
					word, served = word || o.Word && !o.Spent, served || o.Served
					o.Served, o.Spent = true, false
				}
			}
			switch {
			case !lost && s.Record.Phase == queueUnderWay:
				s.Wrong = "a rotation starts in the middle of another"
			case !lost && open:
				s.Wrong = "a rotation starts before each object of the one before it is Completed"
			case lost && s.First && names != 0:
				s.Wrong = "the first client CA is for an object from before it"
			case lost && !word && !s.First:
				s.Wrong = "a lost client CA is replaced, and no object says Replace of this loss"
			case !lost && served:
				s.Wrong = "a second rotation starts for the same object"
			}
		}
		s.Record, s.ToldBoth = queuedRecord{queueOver, names, !rec.since.IsZero()}, len(rec.replaced) > 0
		if s.ToldBoth {
			s.Record.Phase = queueUnderWay
		}
		s.Newest = s.Record
		tn.existing["dev-cakey-client"], tn.existing["dev-client-ca"] = w.secret(rec), w.bundle(rec.trusted())
	} else {
		tn.lose(c.name, c.secret, "")
	}
	tn.queues[c.name] = q
	for i := range q.objects {
		status := r.verdict(tn, c, &q.objects[i])
		n, _ := strconv.Atoi(string(q.objects[i].UID))
		o := &s.Objects[n]
		if status == nil || !written {
			continue
		}
		o.Reason, o.Dated = status.ready.Reason, status.graceEnd != nil
		if s.Record.Names&(1<<n) != 0 {
			o.Spent = o.Word && o.Dated
		}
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
	for facts := range 16 {
		dates, ends, follows, written := facts&1 == 0, facts&2 == 0, facts&4 == 0, facts&8 == 0
		next := w.pass(s, dates, ends, follows, written)
		if next != s && !slices.ContainsFunc(out, func(o queueStep) bool { return o.to == next }) {
			out = append(out, queueStep{what: fmt.Sprintf("a pass, the grace begins %t, over %t, followed %t, the objects written %t: %v", dates, ends, follows, written, next), to: next})
		}
	}
	if s.First && s.Record.Phase != queueLost {
		next := s
		next.First = false
		out = append(out, queueStep{what: "the first etcd is there", to: next})
	}
	w.runs[s] = out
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
	for _, c := range []struct {
		name, kinds string
		begin       queueWalk
	}{
		{"objects that come and go", "nd", queueWalk{Left: 4}},
		{"a record that is lost and comes back", "nNwdlco", queueWalk{Left: 4}},
		{"an object from before the first client CA", "nd", queueWalk{Left: 3, First: true, Record: queuedRecord{Phase: queueLost}, Objects: [walkObjects]queuedObject{{There: true}}, Made: 1}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			w := newQueueWalker(t)
			walk(t, c.begin, walkSpace[queueWalk]{
				steps:  w.steps,
				events: func(s queueWalk) []queueStep { return s.events(c.kinds) },
				broken: func(s queueWalk) string { return s.Wrong },
				cut:    func(queueWalk) bool { return false },
				rest: func(s queueWalk) string {
					lost := s.Record.Phase == queueLost || s.Record.Phase == queueOldCopy
					for i, o := range s.Objects {
						if o.There && (!lost || o.Word && !o.Spent || o.Reason != lodiav1alpha1.ReasonWaitingForCertificates) {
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
