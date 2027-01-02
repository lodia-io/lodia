// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"hash"
	"io"
	"sync/atomic"
	"time"

	"github.com/klauspost/compress/zstd"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
)

// sealed reads a snapshot that passes: a database, and behind it etcd's SHA-256 of it
// (https://github.com/etcd-io/etcd/blob/v3.7.5/server/etcdserver/api/v3rpc/maintenance.go#L160-L211).
type sealed struct {
	// left is how much of the database is still to come.
	left int64
	sum  hash.Hash
	seal []byte
}

func sealedOf(database int64) sealed {
	return sealed{left: database, sum: sha256.New()}
}

func (s *sealed) take(p []byte) []byte {
	data := p[:min(int64(len(p)), s.left)]
	_, _ = s.sum.Write(data)
	s.left -= int64(len(data))
	s.seal = append(s.seal, p[len(data):]...)
	return data
}

func (s *sealed) whole() bool {
	return s.left == 0 && bytes.Equal(s.seal, s.sum.Sum(nil))
}

// snapshot is etcd's stream as a reader that ends with io.EOF only behind a SHA-256 that matches.
type snapshot struct {
	sealed
	now      func() time.Time
	stream   etcdserverpb.Maintenance_SnapshotClient
	letGo    context.CancelFunc
	version  string
	database int64
	blob     []byte
	done     bool
	// awaits is since when etcd owes a byte, and nil while it owes none.
	awaits *atomic.Pointer[time.Time]
}

func (s *snapshot) begin() error {
	first, err := s.receive()
	if err != nil {
		return err
	}
	s.version = first.GetVersion()
	s.database = int64(len(first.GetBlob())) + int64(first.GetRemainingBytes())
	s.sealed = sealedOf(s.database)
	return s.accept(first.GetBlob())
}

func (s *snapshot) receive() (*etcdserverpb.SnapshotResponse, error) {
	message, err := s.stream.Recv()
	if errors.Is(err, io.EOF) {
		return nil, says("etcd ended its snapshot before the snapshot was whole")
	}
	if err != nil {
		return nil, says("etcd broke its snapshot off: " + etcdSays(err))
	}
	return message, nil
}

func (s *snapshot) accept(blob []byte) error {
	s.blob = s.take(blob)
	switch {
	case s.whole():
		s.blob, s.done = append(s.blob, s.seal...), true
	case len(s.seal) >= sha256.Size:
		return says("etcd's snapshot does not match the SHA-256 at its end")
	}
	return nil
}

func (s *snapshot) Read(p []byte) (int, error) {
	if len(s.blob) == 0 && !s.done {
		s.awaits.Store(new(s.now()))
		defer s.awaits.Store(nil)
	}
	// An etcd that cannot read its own file sends empty messages without an end.
	for len(s.blob) == 0 {
		if s.done {
			return 0, io.EOF
		}
		message, err := s.receive()
		if err != nil {
			return 0, err
		}
		if err := s.accept(message.GetBlob()); err != nil {
			return 0, err
		}
	}
	n := copy(p, s.blob)
	s.blob = s.blob[n:]
	return n, nil
}

// Close has etcd use again the pages that stand in its snapshot.
func (s *snapshot) Close() error {
	s.letGo()
	return nil
}

type packed struct {
	from io.ReadCloser
	zip  *zstd.Encoder
	out  bytes.Buffer
	in   []byte
	err  error
	sent int64
}

// pack names the size of what from holds in the frame's header.
func pack(from io.ReadCloser, size int64) (*packed, error) {
	zip, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderConcurrency(1))
	if err != nil {
		return nil, err
	}
	p := &packed{from: from, zip: zip, in: make([]byte, 64<<10)}
	zip.ResetContentSize(&p.out, size)
	return p, nil
}

func (p *packed) Read(b []byte) (int, error) {
	for p.out.Len() == 0 {
		if p.err != nil {
			return 0, p.err
		}
		n, err := p.from.Read(p.in)
		if _, failed := p.zip.Write(p.in[:n]); failed != nil {
			return 0, failed
		}
		if errors.Is(err, io.EOF) {
			if failed := p.zip.Close(); failed != nil {
				return 0, failed
			}
		}
		p.err = err
	}
	n, _ := p.out.Read(b)
	p.sent += int64(n)
	return n, nil
}

// whole says whether everything was read of it.
func (p *packed) whole() bool { return errors.Is(p.err, io.EOF) && p.out.Len() == 0 }

func (p *packed) Close() error {
	return p.from.Close()
}
