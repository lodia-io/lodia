// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package helper

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"go.lodia.io/lodia/internal/etcdpage"
)

const inLog = etcdpage.ID(0xdff9075b40debe6)

type logged struct {
	t   *testing.T
	dir string
	*wal.WAL
}

func makeLog(t *testing.T, dir string) *logged {
	t.Helper()
	return makeLogOf(t, dir, identity{member: etcdpage.ID(mine), cluster: inLog})
}

func makeLogOf(t *testing.T, dir string, owner identity) *logged {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(dir), 0o700); err != nil {
		t.Fatal(err)
	}
	head, err := proto.Marshal(&etcdserverpb.Metadata{NodeID: new(uint64(owner.member)), ClusterID: new(uint64(owner.cluster))})
	if err != nil {
		t.Fatal(err)
	}
	w, err := wal.Create(nil, dir, head)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	return &logged{t, dir, w}
}

func (l *logged) entry(index uint64, size int) {
	l.t.Helper()
	entry := &raftpb.Entry{Term: new(uint64(1)), Index: new(index), Data: bytes.Repeat([]byte("x"), size)}
	if err := l.Save(&raftpb.HardState{Term: new(uint64(1)), Commit: new(index)}, []*raftpb.Entry{entry}); err != nil {
		l.t.Fatal(err)
	}
}

func (l *logged) tenEntries() {
	l.t.Helper()
	for i := range uint64(10) {
		l.entry(i+1, 10)
	}
}

func (l *logged) fill(index uint64) {
	l.t.Helper()
	before := len(l.files())
	l.entry(index, 2*int(wal.SegmentSizeBytes))
	if after := len(l.files()); after != before+1 {
		l.t.Fatalf("the log has %d files, and had %d", after, before)
	}
}

func (l *logged) files() []string {
	l.t.Helper()
	files, err := filepath.Glob(filepath.Join(l.dir, "*.wal"))
	if err != nil {
		l.t.Fatal(err)
	}
	slices.Sort(files)
	return files
}

func (l *logged) overwrite(file, old, with string) {
	l.t.Helper()
	raw, err := os.ReadFile(file)
	if err != nil {
		l.t.Fatal(err)
	}
	if !bytes.Contains(raw, []byte(old)) {
		l.t.Fatalf("%s has no %q", file, old)
	}
	if err := os.WriteFile(file, bytes.Replace(raw, []byte(old), []byte(with), 1), 0o600); err != nil {
		l.t.Fatal(err)
	}
}

func (l *logged) spoil(with func(raw []byte, entry int)) {
	l.t.Helper()
	file := l.files()[0]
	raw, err := os.ReadFile(file)
	if err != nil {
		l.t.Fatal(err)
	}
	kind := bytes.Index(raw, []byte("\x08\x02\x10"))
	if kind < 0 {
		l.t.Fatalf("%s has no entry", file)
	}
	with(raw, kind-8)
	if err := os.WriteFile(file, raw, 0o600); err != nil {
		l.t.Fatal(err)
	}
}

func TestALogIsDataWithAnEntryOrADatabaseThatWasSent(t *testing.T) {
	for _, c := range []struct {
		name string
		log  func(*logged)
		data bool
	}{
		{"its head alone", func(*logged) {}, false},
		{"an entry", func(l *logged) { l.entry(1, 10) }, true},
		{"an entry, and a last file of a head alone", func(l *logged) { l.fill(1) }, true},
		{"an entry in the last file alone", func(l *logged) {
			l.fill(1)
			l.entry(2, 10)
			if err := os.Remove(l.files()[0]); err != nil {
				l.t.Fatal(err)
			}
		}, true},
		{"an entry between a first file that is purged and a last one of a head alone", func(l *logged) {
			l.fill(1)
			l.fill(2)
			if err := os.Remove(l.files()[0]); err != nil {
				l.t.Fatal(err)
			}
		}, true},
		{"the record of a database that was sent", func(l *logged) {
			if err := l.SaveSnapshot(&walpb.Snapshot{Index: new(uint64(9)), Term: new(uint64(1)), ConfState: &raftpb.ConfState{}}); err != nil {
				l.t.Fatal(err)
			}
		}, true},
		{"a first entry that was written in half", func(l *logged) {
			l.entry(1, 4096)
			file := l.files()[0]
			raw, err := os.ReadFile(file)
			if err != nil {
				l.t.Fatal(err)
			}
			end := bytes.LastIndexByte(raw, 'x') + 1
			copy(raw[end-2048:], make([]byte, len(raw)))
			if err := os.WriteFile(file, raw, 0o600); err != nil {
				l.t.Fatal(err)
			}
		}, false},
		{"a first write without its first sector", func(l *logged) {
			l.entry(1, 1500)
			l.spoil(func(raw []byte, entry int) { clear(raw[entry:512]) })
		}, false},
		{"a first write without a sector of its entry", func(l *logged) {
			l.entry(1, 1500)
			l.spoil(func(raw []byte, _ int) { clear(raw[512:1024]) })
		}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			l := makeLog(t, filepath.Join(t.TempDir(), "wal"))
			c.log(l)
			got, err := ownerOf(l.dir)
			if err != nil || (got != nil) != c.data || got != nil && *got != (identity{7, inLog}) {
				t.Errorf("the log holds the data of %v, %v, want data: %v, of the member 7 of %s", got, err, c.data, inLog)
			}
		})
	}
}

func TestALogThatCannotBeReadIsNotOneWithoutData(t *testing.T) {
	for _, c := range []struct {
		name string
		log  func(*logged)
	}{
		{"a changed byte in its first entry", func(l *logged) {
			l.entry(1, 10)
			l.overwrite(l.files()[0], "xxxxxxxxxx", "xxxxyxxxxx")
		}},
		{"a first file that ends within a record", func(l *logged) {
			l.fill(1)
			if err := os.Truncate(l.files()[0], 1024); err != nil {
				l.t.Fatal(err)
			}
		}},
		{"an entry without a head before it", func(l *logged) {
			l.entry(1, 10)
			l.overwrite(l.files()[0], "\x08\x01\x10", "\x08\x03\x10")
		}},
		{"a first entry longer than the file, before others", func(l *logged) {
			l.tenEntries()
			l.spoil(func(raw []byte, entry int) { raw[entry+4] ^= 1 })
		}},
		{"a first entry that takes in all others and the zeros behind them", func(l *logged) {
			l.tenEntries()
			l.spoil(func(raw []byte, entry int) { raw[entry+1] ^= 0x80 })
		}},
		{"zeros in place of its first entries, before others", func(l *logged) {
			l.tenEntries()
			l.spoil(func(raw []byte, entry int) { clear(raw[entry:512]) })
		}},
		{"zeros in place of its first entries, before others and a last file of a head alone", func(l *logged) {
			l.tenEntries()
			l.fill(11)
			l.spoil(func(raw []byte, entry int) { clear(raw[entry:512]) })
		}},
		{"zeros in place of its first entry, before the record of a database that was sent", func(l *logged) {
			l.entry(1, 500)
			if err := l.SaveSnapshot(&walpb.Snapshot{Index: new(uint64(9)), Term: new(uint64(1)), ConfState: &raftpb.ConfState{}}); err != nil {
				l.t.Fatal(err)
			}
			l.spoil(func(raw []byte, entry int) { clear(raw[entry:512]) })
		}},
		{"zeros in place of the head of a long first entry, before another", func(l *logged) {
			l.entry(1, 100_000)
			l.entry(2, 10)
			l.spoil(func(raw []byte, entry int) { clear(raw[entry:512]) })
		}},
		{"a changed count of the padding of its metadata, before entries", func(l *logged) {
			l.tenEntries()
			l.spoil(func(raw []byte, _ int) { raw[23] ^= 4 })
		}},
		{"a changed count of the padding of its first snapshot's record, before entries", func(l *logged) {
			l.tenEntries()
			l.spoil(func(raw []byte, _ int) { raw[55] ^= 2 })
		}},
		{"a changed sign of the padding of its first snapshot's record, before entries", func(l *logged) {
			l.tenEntries()
			l.spoil(func(raw []byte, _ int) { raw[55] ^= 0x80 })
		}},
		{"a changed bit in the length of its only entry", func(l *logged) {
			l.entry(1, 10)
			l.spoil(func(raw []byte, entry int) { raw[entry+4] ^= 1 })
		}},
		{"zeros in place of the length of its only entry", func(l *logged) {
			l.entry(1, 10)
			l.spoil(func(raw []byte, entry int) { clear(raw[entry : entry+8]) })
		}},
		{"a file of zeros", func(l *logged) {
			if err := os.WriteFile(l.files()[0], make([]byte, 4096), 0o600); err != nil {
				l.t.Fatal(err)
			}
		}},
		{"a file in the directory's place", func(l *logged) {
			if err := os.RemoveAll(l.dir); err != nil {
				l.t.Fatal(err)
			}
			if err := os.WriteFile(l.dir, nil, 0o600); err != nil {
				l.t.Fatal(err)
			}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			l := makeLog(t, filepath.Join(t.TempDir(), "wal"))
			c.log(l)
			if got, err := ownerOf(l.dir); err == nil {
				t.Errorf("the log holds the data of %v, want an error", got)
			}
		})
	}
}
