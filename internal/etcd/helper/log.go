// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package helper

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/client/pkg/v3/fileutil"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"google.golang.org/protobuf/proto"

	"go.lodia.io/lodia/internal/etcdpage"
)

// identity is the member, and its cluster, that the data of a log is of.
type identity struct {
	member, cluster etcdpage.ID
}

// errBehind is a damaged log, or one whose first write, of several entries, a power loss has broken.
var errBehind = errors.New("data follows the place where it ends")

// ownerOf is whose data etcd's log in dir holds, and nil where it holds none.
//
// @todo: after a write that failed, memory can still hold a log that the disk does not, until etcd-io/etcd#23144 is mended (todo.md).
func ownerOf(dir string) (*identity, error) {
	files, err := filesIn(dir)
	if err != nil {
		return nil, err
	}
	for i, file := range files {
		// etcd begins a new file with a head alone, so the last one can lack what an earlier one has
		// (https://github.com/etcd-io/etcd/blob/v3.7.5/server/storage/wal/wal.go#L770-L805).
		owner, err := ownerIn(file, i == len(files)-1)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", file, err)
		}
		if owner != nil {
			return owner, nil
		}
	}
	return nil, nil
}

// filesIn are the files of etcd's log in dir, the oldest first.
func filesIn(dir string) (files []string, err error) {
	entries, err := os.ReadDir(dir)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".wal") {
			files = append(files, filepath.Join(dir, e.Name()))
		}
	}
	return files, nil
}

// flushLog makes sure of the last file, which can be read before etcd has flushed it, and etcd flushes each other before it begins the next
// (https://github.com/etcd-io/etcd/blob/v3.7.5/server/storage/wal/wal.go#L785-L798).
func flushLog(dir string) error {
	files, err := filesIn(dir)
	if err != nil || len(files) == 0 {
		return err
	}
	return flush(files[len(files)-1])
}

func ownerIn(file string, last bool) (*identity, error) {
	f, err := os.Open(file)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	var owner *identity
	log, record := wal.NewDecoder(fileutil.NewFileReader(f)), &walpb.Record{}
	for {
		err := log.Decode(record)
		// A crash can leave the last record half written, which etcd cuts off.
		ends := errors.Is(err, io.EOF) || last && errors.Is(err, io.ErrUnexpectedEOF)
		if err != nil && !ends {
			return nil, err
		}
		kind := record.GetType()
		if owner == nil && (ends || kind != wal.CrcType && kind != wal.MetadataType) {
			return nil, errors.New("it has no head")
		}
		if ends {
			return nil, dataBehind(f, log.LastOffset())
		}
		switch kind {
		case wal.CrcType:
			log.UpdateCRC(record.GetCrc())
		case wal.MetadataType:
			var head etcdserverpb.Metadata
			if err := proto.Unmarshal(record.GetData(), &head); err != nil {
				return nil, err
			}
			owner = &identity{member: etcdpage.ID(head.GetNodeID()), cluster: etcdpage.ID(head.GetClusterID())}
		case wal.SnapshotType:
			// The head has one of index 0, and a database that a leader sent has one of its own.
			var database walpb.Snapshot
			if err := proto.Unmarshal(record.GetData(), &database); err != nil {
				return nil, err
			}
			if database.GetIndex() > 0 {
				return owner, nil
			}
		case wal.EntryType:
			return owner, nil
		}
	}
}

// dataBehind is an error where damage ended a log before its data.
func dataBehind(f *os.File, end int64) error {
	// The CRC leaves out the byte that counts a record's padding, so a changed one goes unseen and moves all that follows.
	if end%8 != 0 {
		return errors.New("a record ends beside a multiple of eight bytes")
	}
	info, err := f.Stat()
	if err != nil {
		return err
	}
	length := make([]byte, 8)
	if _, err := f.ReadAt(length, end); err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	// Every record begins at a multiple of eight bytes with its length, the padding's in the highest byte, and then has its kind
	// (https://github.com/etcd-io/etcd/blob/v3.7.5/server/storage/wal/decoder.go#L157-L166).
	from, size := end+8, binary.LittleEndian.Uint64(length)
	if record := size&^(0xff<<56) + size>>56&7; size > 0 && record <= uint64(max(0, info.Size()-from)) {
		// A crash can have cut this record, and its own kind is then no sign of another.
		from += 8
	}
	rest, chunk := io.NewSectionReader(f, from, info.Size()-from), make([]byte, 64<<10)
	for {
		n, err := io.ReadFull(rest, chunk)
		for at := 0; at+3 <= n; at += 8 {
			kind := int64(chunk[at+1])
			if chunk[at] == 0x08 && (kind == wal.EntryType || kind == wal.SnapshotType) && chunk[at+2] == 0x10 {
				// A crash leaves zeros in any sector of the last write, and what else it wrote behind them
				// (https://github.com/etcd-io/etcd/blob/v3.7.5/server/storage/wal/wal.go#L557-L563).
				// But the first write of a member that starts a cluster alone is one entry and a state
				// (https://github.com/etcd-io/raft/blob/v3.7.0/bootstrap.go#L49-L63).
				return errBehind
			}
		}
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}
