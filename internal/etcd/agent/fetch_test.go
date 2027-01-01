// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"

	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/objectstore"
	"go.lodia.io/lodia/internal/objectstore/storetest"
	"go.lodia.io/lodia/internal/testetcd"
)

func packedOf(t *testing.T, data []byte) []byte {
	t.Helper()
	p, err := pack(io.NopCloser(bytes.NewReader(data)), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	out, err := io.ReadAll(p)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func sealedFile(size int) []byte {
	data := random(size)
	sum := sha256.Sum256(data)
	return append(data, sum[:]...)
}

func downloads(t *testing.T) (*storetest.S3, Fetch) {
	t.Helper()
	store := storetest.New(t, "saves")
	return store, Fetch{Store: configFor(t, store, "", &testetcd.TLS{}).Store, Directory: t.TempDir()}
}

func left(t *testing.T, directory string) []string {
	t.Helper()
	entries, err := os.ReadDir(directory)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

func TestADownloadLeavesAFileOnlyWhereItIsWholeAndTheOneThatWasMeant(t *testing.T) {
	file := sealedFile(3 << 20)
	object := packedOf(t, file)
	sum := hex.EncodeToString(file[len(file)-sha256.Size:])
	saying := func(size int64) []byte {
		var out bytes.Buffer
		zip, err := zstd.NewWriter(nil)
		if err != nil {
			t.Fatal(err)
		}
		zip.ResetContentSize(&out, size)
		if _, err := zip.Write(file); err != nil {
			t.Fatal(err)
		}
		if err := zip.Flush(); err != nil {
			t.Fatal(err)
		}
		return out.Bytes()
	}
	var disk syscall.Statfs_t
	if err := syscall.Statfs(t.TempDir(), &disk); err != nil {
		t.Fatal(err)
	}
	free := int64(disk.Bavail * uint64(disk.Bsize))
	unsized, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatal(err)
	}
	flipped := slices.Clone(file)
	flipped[1<<20] ^= 1
	const name = "snapshots/00000000000000c1/one.db.zst"
	for _, c := range []struct {
		name   string
		object []byte
		sha256 string
		fault  storetest.Fault
		code   int
		words  string
	}{
		{name: "whole", object: object, words: "whole by the SHA-256 at its end"},
		{name: "whole and the one that was named", object: object, sha256: sum, words: "whole by the SHA-256 at its end"},
		{name: "another SHA-256", object: object, sha256: strings.Repeat("0", 64), code: 3, words: "is another save: its SHA-256 is " + sum},
		{name: "cut at a third", object: object[:len(object)/3], code: 3, words: "not a whole save"},
		{name: "cut at two thirds", object: object[:2*len(object)/3], code: 3, words: "not a whole save"},
		{name: "without its last byte", object: object[:len(object)-1], code: 3, words: "not a whole save"},
		{name: "empty", object: nil, code: 3, words: "not a whole save"},
		{name: "no save at all", object: []byte("<html>not found, and long enough for a header</html>"), code: 3, words: "not a whole save"},
		{name: "a bit of the database is another one", object: packedOf(t, flipped), code: 3, words: "its SHA-256 does not match"},
		{name: "more behind it", object: append(slices.Clone(object), object...), code: 3, words: "its SHA-256 does not match"},
		{name: "without its size", object: unsized.EncodeAll(nil, nil), code: 3, words: "not a whole save"},
		{name: "larger than the disk", object: saying(1 << 60), code: 1, words: "MiB free"},
		{name: "room for it once", object: saying(free / 4 * 3), code: 1, words: "MiB free"},
		{name: "a connection that breaks", object: object, fault: storetest.Fault{Answer: true, Bytes: len(object) / 2, Cut: true}, code: 1, words: "the download broke off"},
		{name: "a store that refuses", object: object, fault: storetest.Fault{Status: http.StatusForbidden, Code: "AccessDenied"}, code: 1, words: "AccessDenied"},
		{name: "an object that is gone", object: object, fault: storetest.Fault{Status: http.StatusNotFound, Code: "NoSuchKey"}, code: 1, words: "NoSuchKey"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			store, fetch := downloads(t)
			for _, old := range []string{Fetched, partial} {
				if err := os.WriteFile(filepath.Join(fetch.Directory, old), []byte("old"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			store.Write(ownPrefix+"/"+name, c.object)
			store.Next("GetObject", c.fault)
			fetch.Object, fetch.SHA256 = name, c.sha256
			words, code := fetch.Run(t.Context())
			if code != c.code || !strings.Contains(words, c.words) || !strings.Contains(words, name) && c.code != 1 || strings.Contains(words, "\n") {
				t.Errorf("the download ends with %d and %q, want %d and %q", code, words, c.code, c.words)
			}
			if code != 0 {
				if names := left(t, fetch.Directory); len(names) > 0 {
					t.Errorf("%q are left", names)
				}
				return
			}
			got, err := os.ReadFile(filepath.Join(fetch.Directory, Fetched))
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, file) || len(left(t, fetch.Directory)) != 1 {
				t.Errorf("the file has %d bytes beside %q, want the %d that were saved", len(got), left(t, fetch.Directory), len(file))
			}
		})
	}
}

func TestADownloadFromAStoreThatHangsEndsWith1(t *testing.T) {
	t.Parallel()
	store, fetch := downloads(t)
	object := packedOf(t, sealedFile(3<<20))
	store.Write(ownPrefix+"/one", object)
	hold := make(chan struct{})
	defer close(hold)
	store.Next("GetObject", storetest.Fault{Answer: true, Bytes: len(object) / 2, Hold: hold})
	fetch.Object = "one"
	begun := time.Now()
	words, code := fetch.Run(t.Context())
	if took := time.Since(begun); code != 1 || took < 25*time.Second || took > 45*time.Second {
		t.Errorf("the download ends with %d after %s: %s", code, took, words)
	}
	if names := left(t, fetch.Directory); len(names) > 0 {
		t.Errorf("%q are left", names)
	}
}

func TestADownloadForAClusterIsItsHighestRevision(t *testing.T) {
	store, fetch := downloads(t)
	now := time.Now()
	name := func(cluster etcdpage.ID, revision int64, at time.Time) string {
		return key(cluster, revision, at, objectstore.CausePeriod)
	}
	files := map[string][]byte{}
	for i, object := range []string{
		name(0xc1, 9, now.Add(-time.Hour)), name(0xc1, 8, now.Add(time.Hour)), name(0xc1, 10, now.Add(-2*time.Hour)), name(0xc1, 10, now.Add(time.Hour)), name(0xc2, 99, now),
	} {
		file := sealedFile(1000 + i)
		files[object] = file
		store.Write(ownPrefix+"/"+object, packedOf(t, file))
	}
	store.Put(ownPrefix + "/snapshots/00000000000000c1/9999999999999999999-none")
	fetch.Cluster = 0xc1
	for _, c := range []struct {
		least int64
		code  int
	}{{0, 0}, {10, 0}, {11, 1}} {
		fetch.Least = c.least
		words, code := fetch.Run(t.Context())
		if code != c.code {
			t.Errorf("from revision %d on the download ends with %d, want %d: %s", c.least, code, c.code, words)
		}
		if got, err := os.ReadFile(filepath.Join(fetch.Directory, Fetched)); code == 0 && (err != nil || !bytes.Equal(got, files[name(0xc1, 10, now.Add(-2*time.Hour))])) {
			t.Errorf("from revision %d on another save than that of revision 10 came: %v", c.least, err)
		}
	}
	fetch.Cluster, fetch.Least = 0xc3, 0
	if words, code := fetch.Run(t.Context()); code != 1 {
		t.Errorf("a cluster without a save ends with %d: %s", code, words)
	}
}
