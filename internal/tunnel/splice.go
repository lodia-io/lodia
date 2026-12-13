// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tunnel

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"syscall"
)

const bufferSize = 16 * 1024

var buffers = sync.Pool{New: func() any {
	buf := make([]byte, bufferSize)
	return &buf
}}

var errSplicePanicked = errors.New("splice panicked")

type conn interface {
	net.Conn
	CloseWrite() error
}

// splice copies between the connection that a hop accepted, downstream, and the
// one that it dialed, upstream, until both directions end, and returns the
// first failure.
func splice(ctx context.Context, log *slog.Logger, downstream, upstream conn) error {
	var once sync.Once
	var failure error
	var ended, answered atomic.Bool
	finish := func(err error) {
		once.Do(func() {
			failure = err
			_ = downstream.Close()
			_ = upstream.Close()
		})
	}
	stop := context.AfterFunc(ctx, func() { finish(nil) })
	defer stop()

	oneWay := func(dst, src conn, srcIsDownstream bool) {
		srcFailed, err := false, errSplicePanicked
		recovered(ctx, log, func() {
			failed, copyErr := copyAll(dst, src, srcIsDownstream, &answered)
			switch {
			case copyErr != nil:
			// The pod has given up: a TLS client does not half-close before its
			// handshake has an answer. An upstream that never answers would hold both.
			case srcIsDownstream && !answered.Load():
				finish(nil)
			default:
				ended.Store(true)
				copyErr = dst.CloseWrite()
			}
			srcFailed, err = failed, copyErr
		})
		downstreamFailed := srcFailed == srcIsDownstream
		switch {
		case err == nil:
		// Downstream the peer chose to end its connection, and a hop further down
		// logs its own cause. Upstream a TLS session ends so against a peer that
		// closed first.
		case peerGone(err) && (downstreamFailed || ended.Load()):
			finish(nil)
		default:
			finish(err)
		}
	}
	var copies sync.WaitGroup
	copies.Go(func() { oneWay(upstream, downstream, true) })
	oneWay(downstream, upstream, false)
	copies.Wait()
	finish(nil)
	return failure
}

func copyAll(dst, src conn, srcIsDownstream bool, answered *atomic.Bool) (srcFailed bool, err error) {
	buf := buffers.Get().(*[]byte)
	defer buffers.Put(buf)
	var readErr error
	read := func(p []byte) (int, error) {
		n, err := src.Read(p)
		if n > 0 && !srcIsDownstream {
			answered.Store(true)
		}
		if !errors.Is(err, io.EOF) {
			readErr = err
		}
		return n, err
	}
	// Both are wrapped to hide ReadFrom and WriteTo, by which a TCP connection
	// would copy with a 32 KiB buffer of its own.
	_, err = io.CopyBuffer(struct{ io.Writer }{dst}, readerFunc(read), *buf)
	return readErr != nil && errors.Is(err, readErr), err
}

type readerFunc func(p []byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

func peerGone(err error) bool {
	return errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE) || errors.Is(err, syscall.ENOTCONN)
}
