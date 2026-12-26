// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tunnel

import (
	"context"
	"crypto/x509"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestAnUnchangedVolumeIsNotLoadedAgain(t *testing.T) {
	ca := newCA(t, "only")
	dir := t.TempDir()
	files := caFiles(t, ca)
	writeVolume(t, dir, files)
	log, _ := newLog(t)
	s := caSource(dir, time.Hour, log)
	s.reload(context.Background())
	first := s.current.Load()
	if first == nil {
		t.Fatal("nothing loaded")
	}
	writeVolume(t, dir, files)
	s.reload(context.Background())
	if s.current.Load() != first {
		t.Fatal("the same content was parsed and stored again")
	}
}

func TestAVolumeThatDidNotParseLeavesTheLastGoodContentAndIsParsedAgain(t *testing.T) {
	dir := t.TempDir()
	writeVolume(t, dir, caFiles(t, newCA(t, "first")))
	log, logs := newLog(t)
	s := caSource(dir, time.Hour, log)
	if !s.reload(t.Context()) {
		t.Fatal("nothing loaded")
	}
	first := s.current.Load()

	writeVolume(t, dir, caFiles(t, newCA(t, "second")))
	s.parse = func([][]byte) (*x509.CertPool, error) { return nil, syscall.EMFILE }
	if s.reload(t.Context()) || logs.count("not loaded, keeping the last good content") != 1 {
		t.Error("a load that failed passes for a good one")
	}
	if s.current.Load() != first {
		t.Error("a load that failed replaced the last good content")
	}
	s.parse = parseCA
	if !s.reload(t.Context()) || s.current.Load() == first {
		t.Error("the volume was not parsed again")
	}
}

func TestItReadsThroughDataNotTheLinksBesideIt(t *testing.T) {
	dir := t.TempDir()
	writeVolume(t, dir, caFiles(t, newCA(t, "good")))
	link := filepath.Join(dir, caCertFile)
	if err := os.Remove(link); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(link, []byte("garbage"), 0o600); err != nil {
		t.Fatal(err)
	}
	log, _ := newLog(t)
	s := caSource(dir, time.Hour, log)
	s.reload(context.Background())
	if s.current.Load() == nil {
		t.Fatal("read the file beside ..data")
	}
}

func TestADataLinkThatDoesNotResolveFailsTheLoadWhateverTheFilesBesideIt(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, caCertFile), caFiles(t, newCA(t, "good"))[caCertFile], 0o600); err != nil {
		t.Fatal(err)
	}
	swapData(t, dir, dataLink)
	log, logs := newLog(t)
	s := caSource(dir, time.Hour, log)
	if s.reload(context.Background()) || s.current.Load() != nil {
		t.Error("a ..data that loops did not fail the load: the files beside it were read, whichever version of the volume each belongs to")
	}
	if logs.count("not loaded") != 1 || logs.count("keeping") != 0 {
		t.Errorf("the log is %q, want it to say once that the volume was not loaded, and nothing of content that it keeps", logs)
	}
}
