// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"crypto/tls"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/objectstore"
	"go.lodia.io/lodia/internal/objectstore/storetest"
	"go.lodia.io/lodia/internal/testetcd"
)

func TestThePageIsForAClientOfEtcdsCAOverTLS13(t *testing.T) {
	w, _ := beside(t, nil)
	w.start()
	w.await("the page is served", func(etcdpage.Saves) bool { return true })
	ours, err := w.files.Client()
	if err != nil {
		t.Fatal(err)
	}
	theirs, err := testetcd.NewTLS(t).Client()
	if err != nil {
		t.Fatal(err)
	}
	for name, conf := range map[string]*tls.Config{
		"no certificate":            {RootCAs: ours.RootCAs, MinVersion: tls.VersionTLS13},
		"one of another CA":         {RootCAs: ours.RootCAs, MinVersion: tls.VersionTLS13, Certificates: theirs.Certificates},
		"etcd's own, over TLS 1.2":  {RootCAs: ours.RootCAs, MinVersion: tls.VersionTLS12, MaxVersion: tls.VersionTLS12, Certificates: ours.Certificates},
		"etcd's own and another CA": {RootCAs: theirs.RootCAs, MinVersion: tls.VersionTLS13, Certificates: ours.Certificates},
	} {
		client := &http.Client{Transport: &http.Transport{TLSClientConfig: conf}, Timeout: 5 * time.Second}
		if response, err := client.Get("https://" + w.cfg.Page + etcdpage.SavesPath); err == nil {
			_ = response.Body.Close()
			t.Errorf("with %s the page answers %d", name, response.StatusCode)
		}
	}
}

func TestThePageIsServedOnceItsAddressAndItsCertificateAreThere(t *testing.T) {
	w, _ := beside(t, nil)
	listener, err := net.Listen("tcp", w.cfg.Page)
	if err != nil {
		t.Fatal(err)
	}
	certificate, err := os.ReadFile(w.cfg.Files.Cert)
	if err != nil {
		t.Fatal(err)
	}
	w.start()
	awaitLog(t, w, "address already in use")
	if err := os.WriteFile(w.cfg.Files.Cert, []byte("none"), 0o600); err != nil {
		t.Fatal(err)
	}
	_ = listener.Close()
	awaitLog(t, w, "failed to find any PEM data")
	if err := os.WriteFile(w.cfg.Files.Cert, certificate, 0o600); err != nil {
		t.Fatal(err)
	}
	w.await("the page is served", func(etcdpage.Saves) bool { return true })
}

func awaitLog(t *testing.T, w *world, text string) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !strings.Contains(w.log.String(), text); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the log does not say %q", text)
		}
	}
}

func TestARequestIsAnsweredByItsParametersAndByWhoLeads(t *testing.T) {
	w, etcd := beside(t, nil)
	hold := make(chan struct{})
	w.store.Next("UploadPart", storetest.Fault{}, storetest.Fault{Hold: hold})
	w.start()
	w.await("the first save is done", func(p etcdpage.Saves) bool { return p.Newest != nil && p.Saving == nil })
	for _, c := range []struct {
		request string
		want    int
	}{
		{"a?under=x", http.StatusBadRequest},
		{"a?as=scheduled&under=x", http.StatusBadRequest},
		{"a?until=x", http.StatusBadRequest},
		{"a?as=asked", http.StatusBadRequest},
		{"a?as=", http.StatusBadRequest},
		{"a?as=scheduled&as=scheduled", http.StatusBadRequest},
		{"a?as=scheduled;under=x", http.StatusBadRequest},
		{"A", http.StatusBadRequest},
		{"a%20b", http.StatusBadRequest},
		{"a", http.StatusAccepted},
		{"a", http.StatusAccepted},
		{"a?as=scheduled", http.StatusBadRequest},
		{"b?as=scheduled", http.StatusAccepted},
		{"a/b", http.StatusNotFound},
	} {
		if got := w.ask(c.request); got != c.want {
			t.Errorf("PUT %s is answered %d, want %d", c.request, got, c.want)
		}
	}
	page := w.await("the request is being saved", func(p etcdpage.Saves) bool { return p.Saving != nil })
	if page.Saving.ID != "a" || page.Saving.Cause != "asked" || page.Saving.Revision != 7 || !page.Asked["a"].Saving || page.Asked["b"].Saving || page.Asked["b"].As != "scheduled" {
		t.Errorf("the page is %s, want the request a under way and b after it", text(page))
	}
	close(hold)
	page = w.await("both are done", func(p etcdpage.Saves) bool { return p.Asked["a"].Done != nil && p.Asked["b"].Done != nil })
	if got := causes(t, w.objects()); !sameCauses(got, map[objectstore.Cause]int{"first": 1, "asked": 1, "scheduled": 1}) {
		t.Errorf("the saves are %v, want one for each request", got)
	}
	for id, cause := range map[string]string{"a": "-asked.db.zst", "b": "-scheduled.db.zst"} {
		if object := page.Asked[id].Done.Object; !strings.HasSuffix(object, cause) {
			t.Errorf("the request %s is done as %s", id, object)
		}
	}
	if got := w.ask("a"); got != http.StatusOK {
		t.Errorf("a request that is done is answered %d, want 200", got)
	}
	etcd.leads(false)
	w.await("the member does not lead", func(p etcdpage.Saves) bool { return !p.Leads })
	if got := w.ask("c"); got != http.StatusConflict {
		t.Errorf("a member that does not lead answers %d, want 409", got)
	}
	w.clock.pass(59 * time.Minute)
	time.Sleep(100 * time.Millisecond)
	if page, err := w.get(); err != nil || page.Asked["a"].Done == nil || page.Asked["b"].Done == nil {
		t.Errorf("59 minutes later the page is %s, %v, want both requests", text(page), err)
	}
	w.clock.pass(2 * time.Minute)
	w.await("the page holds the requests no longer", func(p etcdpage.Saves) bool { return !p.Leads && len(p.Asked) == 0 })
	if n := len(w.objects()); n != 3 {
		t.Errorf("the store has %d saves, want 3", n)
	}
}

func TestAFaultOfTheAgentsOwnEndsItWith70(t *testing.T) {
	w, _ := beside(t, nil)
	hold := make(chan struct{})
	defer close(hold)
	w.store.Next("UploadPart", storetest.Fault{Hold: hold})
	good := w.now
	broken := make(chan struct{})
	w.now = func() time.Time {
		select {
		case <-broken:
			panic("no time")
		default:
			return good()
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	code := make(chan int, 1)
	go func() { code <- w.Run(ctx) }()
	w.store.Await(t, "UploadPart", 1)
	close(broken)
	select {
	case got := <-code:
		if got != ExitFault {
			t.Errorf("the agent ended with %d, want %d", got, ExitFault)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the agent did not end")
	}
	w.mustHaveNothing()
	if !strings.Contains(w.log.String(), "no time") {
		t.Error("the log does not name the fault")
	}
}
