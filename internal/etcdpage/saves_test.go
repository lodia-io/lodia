// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcdpage_test

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"go.lodia.io/lodia/internal/etcdpage"
)

func TestTheAgentsPageReadsBackAsItWasWritten(t *testing.T) {
	at := time.Date(2026, 12, 26, 14, 9, 47, 0, time.UTC)
	failure := func(words string) *etcdpage.Failure { return &etcdpage.Failure{Words: words, Since: at, Count: 2} }
	const failed = `"since":"2026-12-26T14:09:47Z","count":2}`
	for _, c := range []struct {
		name    string
		page    etcdpage.Saves
		written string
	}{
		{
			"before the member's first answer", etcdpage.Saves{Pod: "p", Understands: etcdpage.UnderstandsRequests, Silent: at},
			`{"pod":"p","understands":1,"leads":false,"silent":"2026-12-26T14:09:47Z","store":{"endpoint":"","bucket":"","prefix":""},"read":false}`,
		},
		{
			"every field", etcdpage.Saves{
				Pod: "p", Understands: etcdpage.UnderstandsRequests, Leads: true, Member: new(etcdpage.ID(0xa)), Cluster: new(etcdpage.ID(0xdff9075b40debe6)), Silent: at,
				Store:   etcdpage.SavesIn{Endpoint: "https://s3", Bucket: "b", Prefix: "x/y"},
				Read:    true,
				Newest:  &etcdpage.Saved{Object: "o", Revision: 7, Time: at, Cause: "first", SHA256: "ab", Bytes: 9, Took: 1.5, Version: "3.7.0"},
				Current: at, Due: at,
				Saving: &etcdpage.Saving{Revision: 8, Cause: "asked", Since: at, ID: "a"},
				Failed: etcdpage.Failures{Store: failure("s"), Save: failure("v"), Retention: failure("r"), Uploads: failure("u")},
				Asked: map[string]etcdpage.Asked{
					"a": {Taken: at, Saving: true, Failed: failure("no")},
					"b": {As: etcdpage.AsScheduled, Taken: at, Done: &etcdpage.Done{Object: "o"}},
				},
				Waits: "w",
			},
			`{"pod":"p","understands":1,"leads":true,"member":"000000000000000a","cluster":"0dff9075b40debe6","silent":"2026-12-26T14:09:47Z",` +
				`"store":{"endpoint":"https://s3","bucket":"b","prefix":"x/y"},"read":true,` +
				`"newest":{"object":"o","revision":7,"time":"2026-12-26T14:09:47Z","cause":"first","sha256":"ab","bytes":9,"took":1.5,"version":"3.7.0"},` +
				`"current":"2026-12-26T14:09:47Z","due":"2026-12-26T14:09:47Z","saving":{"revision":8,"cause":"asked","since":"2026-12-26T14:09:47Z","id":"a"},` +
				`"failed":{"store":{"words":"s",` + failed + `,"save":{"words":"v",` + failed + `,"retention":{"words":"r",` + failed + `,"uploads":{"words":"u",` + failed + `},` +
				`"asked":{"a":{"taken":"2026-12-26T14:09:47Z","saving":true,"failed":{"words":"no",` + failed + `},"b":{"as":"scheduled","taken":"2026-12-26T14:09:47Z","done":{"object":"o"}}},"waits":"w"}`,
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
			var read etcdpage.Saves
			if err := json.Unmarshal(written, &read); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(read, c.page) {
				t.Errorf("the page is read as %+v, want %+v", read, c.page)
			}
		})
	}
}

func TestARequestsIDHasTheFormOfAWords(t *testing.T) {
	for id, want := range map[string]bool{"a": true, wordID: true, strings.Repeat("a", 63): true, "": false, "A": false, "a-": false, "a b": false, strings.Repeat("a", 64): false} {
		if etcdpage.ValidID(id) != want {
			t.Errorf("ValidID(%q) is %t, want %t", id, !want, want)
		}
	}
}
