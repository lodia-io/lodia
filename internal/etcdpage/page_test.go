// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcdpage_test

import (
	"encoding/json"
	"reflect"
	"testing"

	"go.lodia.io/lodia/internal/etcdpage"
)

func TestAPageReadsBackAsItWasWritten(t *testing.T) {
	for _, c := range []struct {
		name    string
		page    etcdpage.Page
		written string
	}{
		{
			"before the first decision", etcdpage.Page{Pod: "p", Understands: etcdpage.Understands},
			`{"pod":"p","state":"","understands":1}`,
		},
		{
			"every field", etcdpage.Page{
				Pod: "p", State: etcdpage.StateFailed, Word: wordID, Tried: &etcdpage.Trial{Cluster: 0xa, Revision: 7, Bump: 1_000_000_000, Keys: 3, Took: 2, Beyond: 4, Lacks: "the entries from 9 on"}, Failed: "no room", Waits: "another word",
				Cluster: new(etcdpage.ID(0xdff9075b40debe6)), Understands: etcdpage.Understands, Ended: &etcdpage.Ended{Who: etcdpage.EndedHelper, Reason: "no more"},
			},
			`{"pod":"p","state":"Failed","word":"` + wordID + `","tried":{"cluster":"000000000000000a","revision":7,"bump":1000000000,"keys":3,"took":2,"beyond":4,"lacks":"the entries from 9 on"},"failed":"no room","waits":"another word","cluster":"0dff9075b40debe6","understands":1,"ended":{"who":"helper","reason":"no more"}}`,
		},
		{
			"etcd ended with 0", etcdpage.Page{Pod: "p", State: etcdpage.StateRuns, Understands: etcdpage.Understands, Ended: &etcdpage.Ended{Who: etcdpage.EndedEtcd, Code: new(0)}},
			`{"pod":"p","state":"Runs","understands":1,"ended":{"who":"etcd","code":0}}`,
		},
		{
			"a signal ended etcd", etcdpage.Page{Pod: "p", State: etcdpage.StateRuns, Understands: etcdpage.Understands, Ended: &etcdpage.Ended{Who: etcdpage.EndedEtcd, Signal: 9}},
			`{"pod":"p","state":"Runs","understands":1,"ended":{"who":"etcd","signal":9}}`,
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			written, err := json.Marshal(c.page)
			if err != nil {
				t.Fatal(err)
			}
			if string(written) != c.written {
				t.Errorf("the page is written as\n%s\nwant\n%s", written, c.written)
			}
			var read etcdpage.Page
			if err := json.Unmarshal(written, &read); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(read, c.page) {
				t.Errorf("the page is read as %+v, want %+v", read, c.page)
			}
		})
	}
}

func TestTwoBuildsAgreeOnTheStatesThePathThePortsAndTheFiles(t *testing.T) {
	for _, c := range []struct {
		name      string
		got, want any
	}{
		{"StateForeign", etcdpage.StateForeign, etcdpage.State("Foreign")},
		{"StateNotListed", etcdpage.StateNotListed, etcdpage.State("NotListed")},
		{"StateDataLost", etcdpage.StateDataLost, etcdpage.State("DataLost")},
		{"StateNoData", etcdpage.StateNoData, etcdpage.State("NoData")},
		{"StateUnwritable", etcdpage.StateUnwritable, etcdpage.State("Unwritable")},
		{"StateUnreadable", etcdpage.StateUnreadable, etcdpage.State("Unreadable")},
		{"StateTrying", etcdpage.StateTrying, etcdpage.State("Trying")},
		{"StateTried", etcdpage.StateTried, etcdpage.State("Tried")},
		{"StateFailed", etcdpage.StateFailed, etcdpage.State("Failed")},
		{"StateRuns", etcdpage.StateRuns, etcdpage.State("Runs")},
		{"StartPath", etcdpage.StartPath, "/lodia/start"},
		{"PortClients", etcdpage.PortClients, 2379},
		{"PortPeers", etcdpage.PortPeers, 2380},
		{"PortHelper", etcdpage.PortHelper, 2381},
		{"PortAgent", etcdpage.PortAgent, 2382},
		{"SavesPath", etcdpage.SavesPath, "/lodia/saves"},
		{"AsScheduled", etcdpage.AsScheduled, "scheduled"},
		{"PortHTTP", etcdpage.PortHTTP, 2383},
		{"PortTrialClients", etcdpage.PortTrialClients, 2384},
		{"PortTrialPeers", etcdpage.PortTrialPeers, 2385},
		{"PortMetrics", etcdpage.PortMetrics, 2386},
		{"FetchDir", etcdpage.FetchDir, "fetch"},
		{"PartSuffix", etcdpage.PartSuffix, ".db.part"},
		{"SaveSuffix", etcdpage.SaveSuffix, ".db"},
		{"FailedSuffix", etcdpage.FailedSuffix, ".failed"},
	} {
		if c.got != c.want {
			t.Errorf("%s is %v, want %v", c.name, c.got, c.want)
		}
	}
}

func TestAPageOfANewerHelperIsRead(t *testing.T) {
	var read etcdpage.Page
	if err := json.Unmarshal([]byte(`{"pod":"p","state":"Dreams","term":7,"cluster":"0dff9075b40debe6","understands":2}`), &read); err != nil {
		t.Fatal(err)
	}
	want := etcdpage.Page{Pod: "p", State: "Dreams", Cluster: new(etcdpage.ID(0xdff9075b40debe6)), Understands: 2}
	if !reflect.DeepEqual(read, want) {
		t.Errorf("the page is read as %+v, want %+v", read, want)
	}
}
