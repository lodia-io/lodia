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

// backupTime is the layout of the time lumberjack writes into a backup's
// name, the time of the rotation that renamed it.
const backupTime = "2006-01-02T15-04-05.000"

// file names a file kube-apiserver wrote by its inode and the fingerprint of
// its whole first line, since the filesystem gives a removed file's inode to
// the next log file, while a first line's timestamps no client chooses. A
// file without a whole first line has no fingerprint.
type file struct {
	Inode       uint64 `json:"inode"`
	Fingerprint string `json:"fingerprint"`
	// Name is the name the copier last saw the file under, which for a
	// backup carries the time of the rotation that renamed it.
	Name string `json:"name"`
}

func (f file) is(g file) bool {
	return f.Inode == g.Inode && f.Fingerprint == g.Fingerprint
}

// position is what the copier saves after the lines it writes, at each file
// it moves to, and around each gap record it writes.
type position struct {
	// Files are the file read, then the log files seen after it, oldest first.
	Files []file `json:"files"`
	// Offset is where in Files[0] the line after the last one written starts.
	Offset int64 `json:"offset"`
	// Gap is a gap record due before the line at Offset, saved before it is
	// written; a restart writes it first.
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

// identifyPath names the file at name; false when there is none.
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

// backups lists the backups of the log file in the order of the times in
// their names, which is the order lumberjack keeps and removes them in.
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

// kept returns the files kube-apiserver keeps that hold a whole line, oldest
// first: the backups, then the log file, which is named before the backups
// are listed, so that a rotation between the two cannot hide it; with final,
// once kube-apiserver has exited, a log file that holds only a cut line too.
// It reads the first line again only of a name new to it or of an inode new
// under its name.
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

// find opens the file of id where kube-apiserver keeps it: under the log
// file's name, then among the backups, listed after the log file is opened,
// so that a rotation between the two cannot hide it. It returns nil when
// rotation has removed the file.
func (c *Copier) find(id file) (*os.File, error) {
	f, err := match(c.file, id)
	if f != nil || err != nil {
		return f, err
	}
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

// match opens name when it holds the file of id; a file with id's inode and
// another first line is a newer one that took a removed file's inode.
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

// load reads the saved position; false when there is none the copier can use.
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

// save replaces the saved position whole, written aside and renamed over it,
// and keeps the last one while no file is seen, since a position names one;
// a save that fails leaves the last one, which the next save replaces.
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
	aside := c.position + ".tmp"
	if os.WriteFile(aside, data, 0o600) == nil {
		_ = os.Rename(aside, c.position)
	}
}

// merge returns the files seen, each under the name it is kept under,
// followed by the kept files newer than every seen one still kept.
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
