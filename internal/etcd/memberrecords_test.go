// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcd_test

import (
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"go.lodia.io/lodia/internal/etcd"
	"go.lodia.io/lodia/internal/etcdpage"
)

func whole() etcd.Records {
	return etcd.Records{
		Born: new(etcdpage.ID(0xa1)),
		Formed: &etcd.Formed{Cluster: 0xa1, From: etcdpage.FromEmpty, Minor: "3.7", Voters: []etcd.Voter{{Name: "dev-etcd-0", ID: 0xb2}}, Joins: []etcd.Join{
			{Name: "dev-etcd-1", ID: 0xc3, Added: time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)}, {Name: "dev-etcd-2"},
		}, Ends: &etcd.Ending{Name: "dev-etcd-0", Pod: "pod-1"}},
		Seeding: &etcd.Seeding{From: etcdpage.FromEmpty, Member: "dev-etcd-0", Words: []string{"first", "second"}, Go: "pod-1"},
		Says: &etcd.Says{
			Members: []etcd.MemberSays{{Name: "dev-etcd-0", Pod: "pod-1", State: etcdpage.StateRuns, ID: new(etcdpage.ID(0xb2)), Votes: true, Serves: true, Revision: "dev-etcd-5d", Says: "nothing"}},
			Cluster: new(etcdpage.ID(0xa1)), Alarms: []string{"NOSPACE"},
			Started: &etcd.Started{Cluster: 0xa1, From: etcdpage.FromEmpty, Member: "dev-etcd-0", Word: "second"},
			Waits:   "nobody",
		},
	}
}

var wholeWritten = map[string]string{
	"lodia.io/etcd-born": `00000000000000a1`,
	"lodia.io/etcd-formed": `{"cluster":"00000000000000a1","from":"empty","minor":"3.7","voters":[{"name":"dev-etcd-0","id":"00000000000000b2"}],` +
		`"joins":[{"name":"dev-etcd-1","id":"00000000000000c3","added":"2027-01-01T12:00:00Z"},{"name":"dev-etcd-2"}],"ends":{"name":"dev-etcd-0","pod":"pod-1"}}`,
	"lodia.io/etcd-seeding": `{"from":"empty","member":"dev-etcd-0","words":["first","second"],"go":"pod-1"}`,
	"lodia.io/etcd-says": `{"members":[{"name":"dev-etcd-0","pod":"pod-1","state":"Runs","id":"00000000000000b2","votes":true,"serves":true,"revision":"dev-etcd-5d","says":"nothing"}],` +
		`"cluster":"00000000000000a1","alarms":["NOSPACE"],"started":{"cluster":"00000000000000a1","from":"empty","member":"dev-etcd-0","word":"second"},"waits":"nobody"}`,
}

func TestTheRecordsOfTheMembersControllerReadAsTheyWereWritten(t *testing.T) {
	set := annotated(nil)
	if records, err := etcd.RecordsOf(set); err != nil || records != (etcd.Records{}) {
		t.Errorf("a StatefulSet without records has %+v, %v", records, err)
	}
	if err := whole().Write(set); err != nil {
		t.Fatal(err)
	}
	if diff := cmp.Diff(wholeWritten, set.Annotations); diff != "" {
		t.Errorf("the records are written otherwise (-want +got):\n%s", diff)
	}
	if got, err := etcd.RecordsOf(set); err != nil || !cmp.Equal(got, whole()) {
		t.Errorf("they are read as another: %v\n%s", err, cmp.Diff(whole(), got))
	}
	if err := (etcd.Records{}).Write(set); err != nil || len(set.Annotations) != 0 {
		t.Errorf("without records the StatefulSet has %v, %v", set.Annotations, err)
	}
}

func TestARecordOfTheMembersControllerThatCannotBeReadIsAnErrorThatNamesItsKey(t *testing.T) {
	for key, c := range map[string]struct {
		want   string
		values []string
	}{
		"lodia.io/etcd-born": {"is not an ID of 16 lower-case hex digits", []string{``, `a1`, `00000000000000A1`, `null`, `{}`}},
		"lodia.io/etcd-formed": {`it is not a JSON object with "cluster", "from", "minor" and "voters", each with "name" and "id", and with the "name" of each of "joins" and both its "id" and "added" or neither, and with the "name" and the "pod" of "ends"`, []string{
			``, `null`, `[]`, `{}`, `{"cluster":`,
			`{"from":"empty","minor":"3.7","voters":[{"name":"dev-etcd-0","id":"00000000000000b2"}]}`,
			`{"cluster":161,"from":"empty","minor":"3.7","voters":[{"name":"dev-etcd-0","id":"00000000000000b2"}]}`,
			`{"cluster":"00000000000000a1","minor":"3.7","voters":[{"name":"dev-etcd-0","id":"00000000000000b2"}]}`,
			`{"cluster":"00000000000000a1","from":"empty","voters":[{"name":"dev-etcd-0","id":"00000000000000b2"}]}`,
			`{"cluster":"00000000000000a1","from":"empty","minor":"3.7"}`,
			`{"cluster":"00000000000000a1","from":"empty","minor":"3.7","voters":[{"name":"dev-etcd-0"}]}`,
			`{"cluster":"00000000000000a1","from":"empty","minor":"3.7","voters":[{"id":"00000000000000b2"}]}`,
			`{"cluster":"00000000000000a1","from":"empty","minor":"3.7","voters":[{"name":"dev-etcd-0","id":"00000000000000b2"}],"joins":[{}]}`,
			`{"cluster":"00000000000000a1","from":"empty","minor":"3.7","voters":[{"name":"dev-etcd-0","id":"00000000000000b2"}],"joins":[{"name":"dev-etcd-1","id":"00000000000000c3"}]}`,
			`{"cluster":"00000000000000a1","from":"empty","minor":"3.7","voters":[{"name":"dev-etcd-0","id":"00000000000000b2"}],"joins":[{"name":"dev-etcd-1","added":"2027-01-01T12:00:00Z"}]}`,
			`{"cluster":"00000000000000a1","from":"empty","minor":"3.7","voters":[{"name":"dev-etcd-0","id":"00000000000000b2"}],"ends":{"name":"dev-etcd-0"}}`,
			`{"cluster":"00000000000000a1","from":"empty","minor":"3.7","voters":[{"name":"dev-etcd-0","id":"00000000000000b2"}],"ends":{"pod":"pod-1"}}`,
		}},
		"lodia.io/etcd-seeding": {`it is not a JSON object with "from", "member" and "words"`, []string{
			`null`, `{}`, `{"member":"dev-etcd-0","words":["first"]}`, `{"from":"empty","words":["first"]}`, `{"from":"empty","member":"dev-etcd-0"}`, `{"from":"empty","member":"dev-etcd-0","words":[""]}`,
		}},
		"lodia.io/etcd-says": {`it is not a JSON object with "members", each with "name"`, []string{`null`, `{}`, `{"members":[]}`, `{"members":[{}]}`}},
	} {
		for _, value := range c.values {
			annotations := maps.Clone(wholeWritten)
			annotations[key] = value
			set := annotated(maps.Clone(annotations))
			records, err := etcd.RecordsOf(set)
			if err == nil || records != (etcd.Records{}) || !strings.HasPrefix(err.Error(), "read the annotation "+key+" of StatefulSet dev-etcd: ") || !strings.HasSuffix(err.Error(), c.want) {
				t.Errorf("%s: %s is read as %+v: %v, want an error that ends with %q", key, value, records, err, c.want)
			}
			if err := whole().Write(set); err == nil || !maps.Equal(set.Annotations, annotations) {
				t.Errorf("%s: %s is written over: %v", key, value, err)
			}
		}
	}
}

func TestARecordThatCouldNotBeReadAgainIsNotWritten(t *testing.T) {
	for name, c := range map[string]struct {
		key    string
		change func(*etcd.Records)
	}{
		"a cluster without etcd's minor":           {"lodia.io/etcd-formed", func(r *etcd.Records) { r.Formed.Minor = "" }},
		"a cluster without voters":                 {"lodia.io/etcd-formed", func(r *etcd.Records) { r.Formed.Voters = nil }},
		"a cluster with a voter that has no name":  {"lodia.io/etcd-formed", func(r *etcd.Records) { r.Formed.Voters[0].Name = "" }},
		"a learner without the time of its add":    {"lodia.io/etcd-formed", func(r *etcd.Records) { r.Formed.Joins[0].Added = time.Time{} }},
		"a start without a word":                   {"lodia.io/etcd-seeding", func(r *etcd.Records) { r.Seeding.Words = nil }},
		"what the members say without the members": {"lodia.io/etcd-says", func(r *etcd.Records) { r.Says.Members = nil }},
	} {
		records, set := whole(), annotated(nil)
		c.change(&records)
		err := records.Write(set)
		if err == nil || !strings.HasPrefix(err.Error(), "write the records: read the annotation "+c.key+" of StatefulSet dev-etcd: it is not a JSON object with ") {
			t.Errorf("%s: the error is %v", name, err)
		}
		if len(set.Annotations) != 0 {
			t.Errorf("%s: %v is written", name, set.Annotations)
		}
	}
}

func TestARecordThatSaysTheSameKeepsTheFieldsOfALaterVersion(t *testing.T) {
	later := `{"cluster":"00000000000000a1","from":"empty","minor":"3.7","voters":[{"name":"dev-etcd-0","id":"00000000000000b2"}],"later":true}`
	annotations := maps.Clone(wholeWritten)
	annotations["lodia.io/etcd-formed"] = later
	set := annotated(annotations)
	records, err := etcd.RecordsOf(set)
	if err != nil {
		t.Fatal(err)
	}
	records.Seeding, records.Says.Waits = nil, "a person"
	if err := records.Write(set); err != nil {
		t.Fatal(err)
	}
	if got := set.Annotations["lodia.io/etcd-formed"]; got != later {
		t.Errorf("beside a change of two others the record became %s", got)
	}
}
