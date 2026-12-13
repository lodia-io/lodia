// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package auditcopy

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"
)

// backupTime is how lumberjack writes the time of the rotation into the name of
// a backup.
const backupTime = "2006-01-02T15-04-05.000"

// file is known by its inode and the hash of its whole first line. The inode
// alone would not do, since the next log file can get that of a removed one. No
// client chooses the timestamps in a first line. Without a whole first line
// there is no fingerprint.
type file struct {
	Inode       uint64 `json:"inode"`
	Fingerprint string `json:"fingerprint"`
	// Name is the last that the copier saw the file under.
	Name string `json:"name"`
}

func (f file) is(g file) bool {
	return f.Inode == g.Inode && f.Fingerprint == g.Fingerprint
}

type position struct {
	// Files are the file being read, then those seen after it, oldest first.
	Files []file `json:"files"`
	// Offset is in Files[0], after the last line written.
	Offset int64 `json:"offset"`
	// Gap is saved before it is written, so that a restart writes the same one.
	Gap json.RawMessage `json:"gap,omitempty"`
}

func inode(info fs.FileInfo) uint64 {
	return info.Sys().(*syscall.Stat_t).Ino
}

func identify(f *os.File) (file, int64, error) {
	info, err := f.Stat()
	if err != nil {
		return file{}, 0, err
	}
	id := file{Inode: inode(info)}
	sum := sha256.New()
	buf := make([]byte, 32<<10)
	for off := int64(0); ; {
		n, err := f.ReadAt(buf, off)
		if i := bytes.IndexByte(buf[:n], '\n'); i >= 0 {
			sum.Write(buf[:i+1])
			id.Fingerprint = hex.EncodeToString(sum.Sum(nil))
			return id, info.Size(), nil
		}
		sum.Write(buf[:n])
		off += int64(n)
		if errors.Is(err, io.EOF) {
			return id, info.Size(), nil
		}
		if err != nil {
			return file{}, 0, err
		}
	}
}

func identifyPath(name string) (file, int64, bool, error) {
	f, err := os.Open(name)
	if errors.Is(err, fs.ErrNotExist) {
		return file{}, 0, false, nil
	}
	if err != nil {
		return file{}, 0, false, err
	}
	defer func() { _ = f.Close() }()
	id, size, err := identify(f)
	id.Name = filepath.Base(name)
	return id, size, err == nil, err
}

// backups sorts by the times in the names, as lumberjack does to remove them.
func (c *Copier) backups() ([]string, error) {
	dir := filepath.Dir(c.file)
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	base := filepath.Base(c.file)
	ext := filepath.Ext(base)
	prefix := strings.TrimSuffix(base, ext) + "-"
	type backup struct {
		name string
		at   time.Time
	}
	var found []backup
	for _, e := range entries {
		name := e.Name()
		if !e.Type().IsRegular() || len(name) < len(prefix)+len(ext) || !strings.HasPrefix(name, prefix) || !strings.HasSuffix(name, ext) {
			continue
		}
		at, err := time.Parse(backupTime, name[len(prefix):len(name)-len(ext)])
		if err != nil {
			continue
		}
		found = append(found, backup{filepath.Join(dir, name), at})
	}
	slices.SortStableFunc(found, func(a, b backup) int { return a.at.Compare(b.at) })
	names := make([]string, len(found))
	for i, b := range found {
		names[i] = b.name
	}
	return names, nil
}

// kept returns the files that hold a whole line, oldest first. final says that
// kube-apiserver has exited: then a log file with only a cut line counts, too.
func (c *Copier) kept(final bool) ([]file, error) {
	known := make(map[string]file, len(c.known))
	name := func(path string, info fs.FileInfo) (file, bool, error) {
		if k, ok := c.known[path]; ok && k.Inode == inode(info) {
			known[path] = k
			return k, true, nil
		}
		id, size, found, err := identifyPath(path)
		if !found || err != nil {
			return file{}, false, err
		}
		if id.Fingerprint != "" {
			known[path] = id
			return id, true, nil
		}
		return id, final && size > 0 && path == c.file, nil
	}
	var current file
	var hasCurrent bool
	// Before the backups are listed, so that a rotation between the two cannot
	// hide it.
	if info, err := os.Lstat(c.file); err == nil {
		if current, hasCurrent, err = name(c.file, info); err != nil {
			return nil, err
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	backups, err := c.backups()
	if err != nil {
		return nil, err
	}
	var kept []file
	for _, path := range backups {
		info, err := os.Lstat(path)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		id, ok, err := name(path, info)
		if err != nil {
			return nil, err
		}
		if ok && !slices.ContainsFunc(kept, id.is) {
			kept = append(kept, id)
		}
	}
	if hasCurrent && !slices.ContainsFunc(kept, current.is) {
		kept = append(kept, current)
	}
	c.known = known
	return kept, nil
}

func (c *Copier) find(id file) (*os.File, error) {
	f, err := match(c.file, id)
	if f != nil || err != nil {
		return f, err
	}
	// After the look at the log file, so that a rotation between the two cannot
	// hide the file.
	backups, err := c.backups()
	if err != nil {
		return nil, err
	}
	for _, name := range backups {
		if f, err := match(name, id); f != nil || err != nil {
			return f, err
		}
	}
	return nil, nil
}

func match(name string, id file) (*os.File, error) {
	f, err := os.Open(name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	got, _, err := identify(f)
	if err == nil && got.Inode == id.Inode && (id.Fingerprint == "" || got.Fingerprint == id.Fingerprint) {
		return f, nil
	}
	_ = f.Close()
	return nil, err
}

func (c *Copier) load() (position, bool) {
	data, err := os.ReadFile(c.position)
	if err != nil {
		return position{}, false
	}
	var p position
	if json.Unmarshal(data, &p) != nil || len(p.Files) == 0 || p.Offset < 0 {
		return position{}, false
	}
	for _, f := range p.Files {
		if f.Fingerprint == "" {
			return position{}, false
		}
	}
	return p, true
}

func (c *Copier) save() {
	c.mu.Lock()
	p := position{Files: slices.Clone(c.seen), Offset: c.offset, Gap: c.due}
	c.mu.Unlock()
	if len(p.Files) == 0 {
		return
	}
	data, err := json.Marshal(p)
	if err != nil {
		return
	}
	// A save that fails leaves the last position, which the next one replaces.
	aside := c.position + ".tmp"
	if os.WriteFile(aside, data, 0o600) == nil {
		_ = os.Rename(aside, c.position)
	}
}

// merge adds to seen the files kept that are newer than all of it.
func merge(seen, kept []file) []file {
	merged := slices.Clone(seen)
	newer := 0
	for i, k := range kept {
		if j := slices.IndexFunc(merged, k.is); j >= 0 {
			merged[j].Name = k.Name
			newer = i + 1
		}
	}
	for _, k := range kept[newer:] {
		if !slices.ContainsFunc(merged, k.is) {
			merged = append(merged, k)
		}
	}
	return merged
}
