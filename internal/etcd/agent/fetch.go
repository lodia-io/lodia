// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"github.com/klauspost/compress/zstd"

	"go.lodia.io/lodia/internal/etcdpage"
)

const (
	// Fetched is the name that the file has once it is whole.
	Fetched = "snapshot.db"
	partial = Fetched + ".part"

	exitOther   = 1
	exitAtFault = 3
)

// Fetch is one download: of Object, or else of the newest save of Cluster from Least on.
type Fetch struct {
	Store     Store
	Directory string
	Object    string
	// SHA256 is that of the save's page, and may be empty.
	SHA256  string
	Cluster etcdpage.ID
	Least   int64
}

// atFault is what another try of the same object would end with again.
type atFault struct{ error }

func (f Fetch) Run(ctx context.Context) (words string, code int) {
	object, size, err := f.run(ctx)
	if err == nil {
		return fmt.Sprintf("%s is in %s: %d bytes, whole by the SHA-256 at its end", object, filepath.Join(f.Directory, Fetched), size), 0
	}
	if _, ok := errors.AsType[atFault](err); ok {
		return err.Error(), exitAtFault
	}
	return err.Error(), exitOther
}

func (f Fetch) run(ctx context.Context) (object string, size int64, err error) {
	for _, name := range []string{Fetched, partial} {
		if err := os.Remove(filepath.Join(f.Directory, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return "", 0, fmt.Errorf("delete an earlier download: %w", err)
		}
	}
	b, err := f.Store.open()
	if err != nil {
		return "", 0, err
	}
	object = f.Object
	if object == "" {
		if object, err = f.newest(ctx, b); err != nil {
			return "", 0, err
		}
	}
	body, _, err := b.Get(ctx, object)
	if err != nil {
		return "", 0, fmt.Errorf("get %s: %w", object, b.says(err))
	}
	defer func() { _ = body.Close() }()
	if size, err = f.unpack(&line{from: body, says: b.says}); err != nil {
		_ = os.Remove(filepath.Join(f.Directory, partial))
		return "", 0, fmt.Errorf("%s: %w", object, err)
	}
	if err := os.Rename(filepath.Join(f.Directory, partial), filepath.Join(f.Directory, Fetched)); err != nil {
		return "", 0, err
	}
	return object, size, nil
}

func (f Fetch) newest(ctx context.Context, b *bucket) (string, error) {
	saves, _, err := b.saves(ctx, f.Cluster)
	if err != nil {
		return "", fmt.Errorf("list the saves of the cluster %s: %w", f.Cluster, err)
	}
	if len(saves) == 0 {
		return "", fmt.Errorf("the cluster %s has no save", f.Cluster)
	}
	newest := inOrder(saves, time.Now())[len(saves)-1]
	if newest.Revision < f.Least {
		return "", fmt.Errorf("the newest save of the cluster %s is at revision %d, and one from revision %d on is asked for", f.Cluster, newest.Revision, f.Least)
	}
	return newest.Key(), nil
}

// line is an object's body, and keeps the failure that is the connection's and not the object's.
type line struct {
	from   io.Reader
	says   func(error) error
	failed error
}

func (l *line) Read(p []byte) (int, error) {
	n, err := l.from.Read(p)
	if err != nil && err != io.EOF {
		l.failed = l.says(err)
	}
	return n, err
}

func (l *line) fault(format string, values ...any) error {
	if l.failed != nil {
		return fmt.Errorf("the download broke off: %w", l.failed)
	}
	return atFault{fmt.Errorf("the object is not a whole save: "+format, values...)}
}

func (f Fetch) unpack(from *line) (size int64, err error) {
	head := make([]byte, zstd.HeaderMaxSize)
	n, _ := io.ReadFull(from, head)
	var header zstd.Header
	if err := header.Decode(head[:n]); err != nil || from.failed != nil {
		return 0, from.fault("%w", err)
	}
	if !header.HasFCS || header.FrameContentSize <= sha256.Size || header.FrameContentSize >= 1<<62 {
		return 0, from.fault("it does not say how large it is unpacked")
	}
	size = int64(header.FrameContentSize)
	if err := room(f.Directory, 2*size); err != nil {
		return 0, err
	}
	zip, err := zstd.NewReader(io.MultiReader(bytes.NewReader(head[:n]), from), zstd.WithDecoderConcurrency(1))
	if err != nil {
		return 0, err
	}
	defer zip.Close()
	file, err := os.OpenFile(filepath.Join(f.Directory, partial), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return 0, err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	check := sealedOf(size - sha256.Size)
	buffer := make([]byte, 1<<20)
	for len(check.seal) <= sha256.Size {
		n, err := zip.Read(buffer)
		if _, err := file.Write(buffer[:n]); err != nil {
			return 0, err
		}
		check.take(buffer[:n])
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return 0, from.fault("%w", err)
		}
	}
	if !check.whole() {
		return 0, from.fault("its SHA-256 does not match")
	}
	if got := hex.EncodeToString(check.seal); f.SHA256 != "" && got != f.SHA256 {
		return 0, atFault{fmt.Errorf("the object is another save: its SHA-256 is %s", got)}
	}
	return size, file.Sync()
}

// room refuses a download that would leave etcd no place to unpack the file beside it.
func room(directory string, wanted int64) error {
	var disk syscall.Statfs_t
	if err := syscall.Statfs(directory, &disk); err != nil {
		return &os.PathError{Op: "statfs", Path: directory, Err: err}
	}
	if free := disk.Bavail * uint64(disk.Bsize); free < uint64(wanted) {
		return fmt.Errorf("%s has %d MiB free, and %d MiB are needed, twice the save's size", directory, free>>20, wanted>>20)
	}
	return nil
}
