// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package helper

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"go.lodia.io/lodia/internal/etcdpage"
)

const (
	sleeps = "exec sleep 600"
	stays  = "trap '' TERM\nwhile :; do sleep 0.1; done"
)

func onData(t *testing.T, script string) *member {
	t.Helper()
	m := memberOn(t, "127.0.0.1", script, "")
	makeLog(t, filepath.Join(m.claim, "etcd", "member", "wal")).entry(1, 10)
	return m
}

func (m *member) etcdAnswers(answer http.HandlerFunc) *httptest.Server {
	m.t.Helper()
	l, err := (&net.ListenConfig{}).Listen(m.t.Context(), "tcp", strings.TrimPrefix(m.etcd, "http://"))
	if err != nil {
		m.t.Fatal(err)
	}
	etcd := httptest.NewUnstartedServer(answer)
	etcd.Listener = l
	etcd.Start()
	m.t.Cleanup(etcd.Close)
	return etcd
}

func never(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() }

func TestWhileEtcdRunsItIsAskedForThreePathsAlone(t *testing.T) {
	t.Parallel()
	m := newMember(t)
	m.born()
	m.says(livePath, http.StatusOK)
	if got, err := m.ask(metricsPath); err != nil || !strings.Contains(got.body, "\netcd_server_has_leader 1\n") {
		t.Errorf("%s answers %d, %v, want etcd's metrics", metricsPath, got.code, err)
	}
	if page := m.page(); page.State != etcdpage.StateRuns || page.Pod != "pod-1" {
		t.Errorf("the page says %+v, want the helper's own answer", page)
	}
	for _, path := range []string{"/", "/health", "/livez/serializable_read", "/readyz/", "/debug/vars", etcdpage.StartPath + "/"} {
		m.says(path, http.StatusNotFound)
	}
}

func TestAnEtcdThatHasNotAnsweredIsAliveForAWhile(t *testing.T) {
	t.Parallel()
	m := onData(t, sleeps)
	m.times.mute = time.Second
	m.start()
	m.await(etcdpage.StateRuns)
	m.noted(m.claim)
	m.says(livePath, http.StatusOK)
	m.says(readyPath, http.StatusServiceUnavailable)
	m.says(metricsPath, http.StatusServiceUnavailable)
	eventually(t, "the member is not alive", func() bool {
		got, err := m.ask(livePath)
		return err == nil && got.code == http.StatusServiceUnavailable
	})
}

func TestAnEtcdThatHasAnsweredIsAliveByItsOwnWordAlone(t *testing.T) {
	t.Parallel()
	m := onData(t, sleeps)
	etcd := m.etcdAnswers(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusTeapot) })
	m.start()
	m.await(etcdpage.StateRuns)
	m.says(livePath, http.StatusTeapot)
	etcd.Close()
	m.says(livePath, http.StatusServiceUnavailable)
}

func TestAnEtcdThatNeverAnswersIsAliveWithinTheKubelets15Seconds(t *testing.T) {
	t.Parallel()
	m := onData(t, sleeps)
	m.etcdAnswers(never)
	m.start()
	m.await(etcdpage.StateRuns)
	kubelet := http.Client{Timeout: 15 * time.Second}
	res, err := kubelet.Get("http://" + m.cfg.Page + livePath)
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Errorf("%s answers %d, want 200", livePath, res.StatusCode)
	}
}

func TestEtcdWritesToTheContainersOutput(t *testing.T) {
	t.Parallel()
	m := onData(t, "echo a line of etcd\necho an error of etcd >&2\n"+sleeps)
	m.start()
	eventually(t, "the output has what etcd wrote", func() bool {
		out, err := os.ReadFile(m.output)
		return err == nil && strings.Contains(string(out), "a line of etcd\n") && strings.Contains(string(out), "an error of etcd\n")
	})
}

func TestWhatFailedIsOneLine(t *testing.T) {
	h, err := New(memberOn(t, "127.0.0.1", sleeps, "").cfg, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	h.say(etcdpage.Page{State: etcdpage.StateFailed, Failed: "no room\nand\n\tno way"})
	if got := h.current().Failed; got != "no room and no way" {
		t.Errorf("the page says %q failed, want one line", got)
	}
}

func TestAHelperThatIsToldToEndWhileItWaitsEndsWith143(t *testing.T) {
	t.Parallel()
	m := memberOn(t, "127.0.0.1", sleeps, "")
	m.start()
	m.await(etcdpage.StateNoData)
	page, code := m.stop()
	if code != 143 || page.State != etcdpage.StateNoData || page.Ended == nil || page.Ended.Who != etcdpage.EndedHelper || page.Ended.Reason == "" {
		t.Errorf("the helper ended with %d and says %+v, want 143, the state and its own reason", code, page)
	}
}

func TestAReadyEtcdServesOnForAWhileAfterSIGTERM(t *testing.T) {
	t.Parallel()
	m := newMember(t)
	m.times.serve = 2 * time.Second
	m.born()
	client := m.dial()
	if _, err := client.Put(soon(t), "/before", "1"); err != nil {
		t.Fatal(err)
	}
	told := time.Now()
	m.run.tell()
	eventually(t, "the member is not ready", func() bool {
		got, err := m.ask(readyPath)
		return err == nil && got.code == http.StatusServiceUnavailable
	})
	if took := time.Since(told); took > m.times.serve/4 {
		t.Errorf("the member was ready for %s after SIGTERM", took)
	}
	m.says(livePath, http.StatusOK)
	served := time.Duration(0)
	for time.Since(told) < within {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		_, err := client.Put(ctx, "/after", "1")
		cancel()
		if err != nil {
			break
		}
		served = time.Since(told)
		time.Sleep(20 * time.Millisecond)
	}
	page, code := m.ended()
	if took := time.Since(told); served < m.times.serve*3/4 || took > m.times.serve+5*time.Second {
		t.Errorf("etcd took writes for %s and the helper ended after %s, want about %s", served, took, m.times.serve)
	}
	if code != 143 || page.Ended == nil || page.Ended.Who != etcdpage.EndedHelper || page.Ended.Reason == "" || page.State != etcdpage.StateRuns {
		t.Errorf("the helper ended with %d and says %+v, want 143 and its own reason", code, page)
	}
}

func TestAnEtcdThatStillStartsIsToldToEndAtOnce(t *testing.T) {
	t.Parallel()
	m := newMember(t)
	m.times.serve = time.Minute
	m.say(empty(wordA, true))
	m.start()
	m.await(etcdpage.StateRuns)
	told := time.Now()
	_, code := m.stop()
	if took := time.Since(told); took > 5*time.Second || code != 143 {
		t.Errorf("the helper ended after %s with %d, want 143 at once", took, code)
	}
}

func TestAnEtcdThatDoesNotSayItIsReadyIsToldToEndAtOnce(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name   string
		answer http.HandlerFunc
	}{
		{"it says that it is not", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) }},
		{"it never answers", never},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			m := onData(t, sleeps)
			m.times.serve = time.Minute
			m.etcdAnswers(c.answer)
			m.start()
			m.await(etcdpage.StateRuns)
			told := time.Now()
			_, code := m.stop()
			if took := time.Since(told); took > 5*time.Second || code != 143 {
				t.Errorf("the helper ended after %s with %d, want 143 at once", took, code)
			}
		})
	}
}

func TestAnEtcdThatDoesNotEndIsCut(t *testing.T) {
	t.Parallel()
	m := newMember(t)
	m.times.serve, m.times.cut = time.Second, time.Second
	m.born()
	told := time.Now()
	m.run.tell()
	eventually(t, "the member is not ready", func() bool {
		got, err := m.ask(readyPath)
		return err == nil && got.code == http.StatusServiceUnavailable
	})
	time.Sleep(m.times.serve / 2)
	m.signal(syscall.SIGSTOP)
	page, code := m.ended()
	if took := time.Since(told); took < m.times.serve+m.times.cut || took > 10*time.Second || code != 143 || !strings.Contains(page.Ended.Reason, "cut") {
		t.Errorf("the helper ended after %s with %d and says %+v, want 143 after the time of serving and that of the cut", took, code, page)
	}
	if err := syscall.Kill(m.pid(), 0); !errors.Is(err, syscall.ESRCH) {
		t.Errorf("etcd is asked for with %v, want it gone", err)
	}
}

func TestAMemberEndsWithinItsPodsGrace(t *testing.T) {
	if whole := figures.ask + figures.serve + figures.cut; figures.serve != 13500*time.Millisecond || whole > 34500*time.Millisecond {
		t.Errorf("etcd serves on for %s and the end takes %s, want 13.5s and 34.5s at most", figures.serve, whole)
	}
	if figures.look != time.Second || figures.table != 500*time.Millisecond || figures.hurry != 100*time.Millisecond || figures.mute != time.Hour {
		t.Errorf("a look comes every %s, %s and %s, and a mute etcd is alive for %s, want 1s, 500ms, 100ms and 1h", figures.look, figures.table, figures.hurry, figures.mute)
	}
	if figures.trial != time.Hour || figures.keys != 10*time.Second {
		t.Errorf("a trial has %s and its question %s, want 1h and 10s", figures.trial, figures.keys)
	}
	if figures.dial != 500*time.Millisecond || figures.list != 1500*time.Millisecond {
		t.Errorf("a question has %s for its connection and %s for its answer, want 500ms and 1.5s", figures.dial, figures.list)
	}
}

func TestASignalThatComesWhileTheHelperEndsEtcdCounts(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name string
		told bool
		code int
	}{{"without a signal", false, 70}, {"with one", true, 143}} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			m := onData(t, stays)
			m.times.cut = time.Second
			h, told := m.prepare()
			r, broken := m.run, make(chan error, 1)
			go func() {
				defer close(r.done)
				r.page, r.code = h.run(told, broken, h.look(told))
			}()
			eventually(t, "etcd has started", func() bool { return m.pid() > 0 })
			time.Sleep(200 * time.Millisecond)
			broken <- errors.New("the page is broken")
			time.Sleep(m.times.cut / 2)
			if c.told {
				m.run.tell()
			}
			page, code := m.ended()
			if code != c.code || page.Ended.Who != etcdpage.EndedHelper || c.told == strings.Contains(page.Ended.Reason, "the page is broken") {
				t.Errorf("the helper ended with %d and says %+v, want %d", code, page.Ended, c.code)
			}
		})
	}
}

func TestNoAcknowledgedWriteIsMissingAfterTwentyEnds(t *testing.T) {
	t.Parallel()
	m := newMember(t)
	m.times.serve = 200 * time.Millisecond
	m.born()
	client := m.dial()
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	var writers sync.WaitGroup
	acknowledged := make([]int, 10)
	for writer := range acknowledged {
		writers.Go(func() {
			for i := 0; ctx.Err() == nil; i++ {
				key := fmt.Sprintf("/%d/%d", writer, i)
				for ctx.Err() == nil {
					try, cancel := context.WithTimeout(ctx, 2*time.Second)
					_, err := client.Put(try, key, "1")
					cancel()
					if err == nil {
						acknowledged[writer] = i + 1
						break
					}
				}
			}
		})
	}
	for range 20 {
		time.Sleep(200 * time.Millisecond)
		if page, code := m.stop(); code != 143 {
			t.Fatalf("the helper ended with %d and says %+v, want 143", code, page)
		}
		m.start()
		m.awaitReady()
	}
	stop()
	writers.Wait()
	all := 0
	for writer, n := range acknowledged {
		got, err := client.Get(soon(t), fmt.Sprintf("/%d/", writer), clientv3.WithPrefix(), clientv3.WithKeysOnly())
		if err != nil {
			t.Fatal(err)
		}
		held := map[string]bool{}
		for _, kv := range got.Kvs {
			held[string(kv.GetKey())] = true
		}
		for i := range n {
			if !held[fmt.Sprintf("/%d/%d", writer, i)] {
				t.Errorf("the key %d of the writer %d is missing, and etcd had acknowledged it", i, writer)
			}
		}
		all += n
	}
	if all < 1000 {
		t.Errorf("only %d writes were acknowledged, too few to miss one", all)
	}
	t.Logf("%d writes were acknowledged", all)
}

func TestTheTerminationMessageIsShortAndReadsBack(t *testing.T) {
	for _, c := range []struct {
		name, failed string
	}{
		{"nothing failed", ""},
		{"a line that fits", "no room"},
		{"10,000 letters", strings.Repeat("x", 10_000)},
		{"10,000 quotes", strings.Repeat(`"`, 10_000)},
		{"10,000 letters of three bytes", strings.Repeat("界", 10_000)},
	} {
		t.Run(c.name, func(t *testing.T) {
			page := etcdpage.Page{
				Pod: "p", State: etcdpage.StateFailed, Failed: c.failed, Understands: 1,
				Ended: &etcdpage.Ended{Who: etcdpage.EndedEtcd, Signal: 9},
			}
			raw, err := Message(page)
			if err != nil {
				t.Fatal(err)
			}
			if len(raw) >= 2048 || len(c.failed) > 2048 && len(raw) < 2040 {
				t.Errorf("the message has %d bytes, want less than 2,048 and no more cut than has to be", len(raw))
			}
			var read etcdpage.Page
			if err := json.Unmarshal(raw, &read); err != nil {
				t.Fatalf("%s: %v", raw, err)
			}
			if kept, cut := strings.CutSuffix(read.Failed, "…"); cut != (len(c.failed) > 2048) || !strings.HasPrefix(c.failed, kept) {
				t.Errorf("the message says %q failed, want the beginning of %.20q", read.Failed, c.failed)
			}
			read.Failed = page.Failed
			if !reflect.DeepEqual(read, page) {
				t.Errorf("the message reads back as %+v, want %+v", read, page)
			}
		})
	}
}
