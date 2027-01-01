// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tunnel

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"time"

	"go.lodia.io/lodia/internal/volumewatch"
)

const (
	tlsCertFile = "tls.crt"
	tlsKeyFile  = "tls.key"
	caCertFile  = "ca.crt"
	dataLink    = "..data"
)

// source is the parsed content of a mounted directory. A version that does not load leaves the last good one in use.
type source[T any] struct {
	dir   string
	files []string
	parse func(raw [][]byte) (*T, error)
	retry time.Duration
	log   *slog.Logger

	current atomic.Pointer[T]
	loaded  chan struct{}
	raw     [][]byte
}

func pairSource(dir string, retry time.Duration, log *slog.Logger) *source[tls.Certificate] {
	return &source[tls.Certificate]{
		dir: dir, files: []string{tlsCertFile, tlsKeyFile}, parse: parsePair, retry: retry, log: log, loaded: make(chan struct{}),
	}
}

func caSource(dir string, retry time.Duration, log *slog.Logger) *source[x509.CertPool] {
	return &source[x509.CertPool]{
		dir: dir, files: []string{caCertFile}, parse: parseCA, retry: retry, log: log, loaded: make(chan struct{}),
	}
}

func parsePair(raw [][]byte) (*tls.Certificate, error) {
	pair, err := tls.X509KeyPair(raw[0], raw[1])
	if err != nil {
		return nil, err
	}
	return &pair, nil
}

// parseCA refuses a bundle that it cannot parse whole.
// AppendCertsFromPEM would skip a part, as pem.Decode does, and in a rotation that drops a CA in use.
func parseCA(raw [][]byte) (*x509.CertPool, error) {
	pool := x509.NewCertPool()
	rest := bytes.TrimSpace(raw[0])
	if len(rest) == 0 {
		return nil, errors.New("no certificates")
	}
	for len(rest) > 0 {
		block, tail := pem.Decode(rest)
		if block == nil || bytes.LastIndex(rest[:len(rest)-len(tail)], []byte("-----BEGIN ")) != 0 {
			return nil, errors.New("not PEM")
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, err
		}
		pool.AddCert(cert)
		rest = bytes.TrimSpace(tail)
	}
	return pool, nil
}

func (s *source[T]) watch(ctx context.Context) {
	volumewatch.Run(ctx, s.dir, s.retry, s.log, s.reload)
}

// reload says whether the content of the directory is the one in use.
func (s *source[T]) reload(ctx context.Context) bool {
	raw, err := s.read()
	if err == nil && slices.EqualFunc(raw, s.raw, bytes.Equal) {
		return true
	}
	var next *T
	if err == nil {
		next, err = s.parse(raw)
	}
	if err != nil {
		failed := "not loaded, keeping the last good content"
		if s.current.Load() == nil {
			failed = "not loaded, and there is no earlier content to keep"
		}
		s.log.ErrorContext(ctx, failed, "dir", s.dir, "error", err)
		return false
	}
	first := s.current.Load() == nil
	s.raw = raw
	s.current.Store(next)
	s.log.InfoContext(ctx, "loaded", "dir", s.dir)
	if first {
		close(s.loaded)
	}
	return true
}

func (s *source[T]) read() ([][]byte, error) {
	dir := s.dir
	// Resolved once for all files, since the kubelet swaps this link, and two versions of the volume must not mix.
	if resolved, err := filepath.EvalSymlinks(filepath.Join(dir, dataLink)); err == nil {
		dir = resolved
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	raw := make([][]byte, len(s.files))
	for i, name := range s.files {
		var err error
		if raw[i], err = os.ReadFile(filepath.Join(dir, name)); err != nil {
			return nil, err
		}
	}
	return raw, nil
}

// wait says whether the source has loaded before ctx is done.
func (s *source[T]) wait(ctx context.Context) bool {
	select {
	case <-s.loaded:
		return true
	case <-ctx.Done():
		return false
	}
}
