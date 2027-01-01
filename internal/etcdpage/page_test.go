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
				Pod: "p", State: etcdpage.StateFailed, Word: wordID, Tried: &etcdpage.Trial{Cluster: 0xa}, Failed: "no room", Waits: "another word",
				Cluster: new(etcdpage.ID(0xdff9075b40debe6)), Understands: etcdpage.Understands, Ended: &etcdpage.Ended{Who: etcdpage.EndedHelper, Reason: "no more"},
			},
			`{"pod":"p","state":"Failed","word":"` + wordID + `","tried":{"cluster":"000000000000000a"},"failed":"no room","waits":"another word","cluster":"0dff9075b40debe6","understands":1,"ended":{"who":"helper","reason":"no more"}}`,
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
