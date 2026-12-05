// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package auditcopy copies the audit events kube-apiserver writes to its log
// file, and to the backups its rotation renames that file to, onto an output:
// lodia-tunnel audit, the native sidecar audit of an audited API server pod.
// It copies each line byte for byte and never parses one, since an event
// holds a request's body as it came; reads the files in the order
// kube-apiserver wrote them, each to its end through the descriptor it holds;
// and writes a record of its own kind, an AuditGap, where events may be
// missing.
package auditcopy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	// interval is how often the copier lists the files kube-apiserver keeps
	// and, at the end of the file it reads, looks for new lines; it sees a
	// file unless kube-apiserver writes --audit-log-maxsize times
	// --audit-log-maxbackup + 1 within one interval, from the file's creation
	// to its removal.
	interval = 100 * time.Millisecond
	readSize = 256 << 10
)

// The reasons of a gap record.
const (
	reasonNoPosition      = "NoPosition"
	reasonFileRemoved     = "FileRemoved"
	reasonPositionPastEnd = "PositionPastEnd"
	reasonCutLine         = "CutLine"
)

// gapRecord is the line the copier writes where events may be missing;
// a collector tells it from an event by the line's start.
type gapRecord struct {
	Kind       string `json:"kind"`
	APIVersion string `json:"apiVersion"`
	Reason     string `json:"reason"`
	Message    string `json:"message"`
}

// Copier copies kube-apiserver's audit log file and its backups to an output.
type Copier struct {
	file     string
	position string
	out      io.Writer
	interval time.Duration

	mu   sync.Mutex
	seen []file // the file read, then the log files seen after it, oldest first
	wake chan struct{}

	known map[string]file // the files the last listing named, by path

	due    json.RawMessage // the gap record to write next, saved with the position
	held   *os.File
	offset int64
	buf    []byte
}

// New returns a copier of file, kube-apiserver's audit log, and of the
// backups beside it, to out, which saves its position in position.
func New(file, position string, out io.Writer) *Copier {
	return &Copier{file: file, position: position, out: out, interval: interval, wake: make(chan struct{}, 1), buf: make([]byte, 0, readSize)}
}

// Run copies until ctx is done, then copies every file to its end and
// returns nil; it returns early only on an error reading a file or writing
// the output.
func (c *Copier) Run(ctx context.Context) error {
	due, err := c.resume()
	if err != nil {
		return err
	}
	return c.follow(ctx, due)
}

// resume decides where copying starts and the gap record due there, and
// writes nothing, so that the files are recorded before the output can
// block: after the line its saved position names, at the next file kept when
// rotation has removed that file, or, without a position it can use, at the
// oldest file kept, with a gap record when a file holds a line. A gap record
// saved with the position, which the last copier was writing, comes before
// the one it returns. Nothing it finds makes it fail.
func (c *Copier) resume() (gapRecord, error) {
	kept, err := c.kept(false)
	if err != nil {
		return gapRecord{}, err
	}
	saved, ok := c.load()
	if !ok {
		c.seen = kept
		if len(kept) == 0 {
			return gapRecord{}, nil
		}
		return gapRecord{Reason: reasonNoPosition, Message: "no saved position to resume from; events may be missing before the oldest file kept"}, nil
	}
	c.due = saved.Gap
	c.seen = merge(saved.Files, kept)
	f, err := c.find(c.seen[0])
	if err != nil {
		return gapRecord{}, err
	}
	if f == nil {
		return c.next(true)
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return gapRecord{}, err
	}
	c.held, c.offset = f, saved.Offset
	if saved.Offset <= info.Size() {
		return gapRecord{}, nil
	}
	c.offset = info.Size()
	return gapRecord{Reason: reasonPositionPastEnd, Message: "the file ends before the saved position, as after a node's crash; events may be missing here"}, nil
}

func (c *Copier) follow(ctx context.Context, due gapRecord) error {
	defer func() {
		if c.held != nil {
			_ = c.held.Close()
		}
	}()
	recording, stopRecording := context.WithCancel(ctx)
	recorded := make(chan struct{})
	go c.record(recording, recorded)
	defer func() {
		stopRecording()
		<-recorded
	}()
	if c.due != nil {
		if err := c.writeDue(); err != nil {
			return err
		}
	}
	if err := c.begin(due); err != nil {
		return err
	}
	tick := time.NewTicker(c.interval)
	defer tick.Stop()
	draining := false
	for {
		if c.held == nil {
			if err := c.open(); err != nil {
				return err
			}
		}
		if c.held != nil {
			read, err := c.copy()
			if err != nil {
				return err
			}
			if read {
				continue
			}
			if draining || c.followed() {
				if err := c.finish(); err != nil {
					return err
				}
				continue
			}
		} else if draining {
			return nil
		}
		select {
		case <-ctx.Done():
			stopRecording()
			<-recorded
			c.poll(true)
			draining = true
		case <-c.wake:
		case <-tick.C:
		}
	}
}

// record records the files kube-apiserver keeps as they appear, in a
// goroutine of its own, so that a blocked output cannot keep it from seeing a
// file before rotation removes it.
func (c *Copier) record(ctx context.Context, done chan<- struct{}) {
	defer close(done)
	tick := time.NewTicker(c.interval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			c.poll(false)
		}
	}
}

// poll records the kept files newer than every one seen.
func (c *Copier) poll(final bool) {
	kept, err := c.kept(final)
	if err != nil {
		return
	}
	c.mu.Lock()
	n := len(c.seen)
	c.seen = merge(c.seen, kept)
	added := len(c.seen) > n
	c.mu.Unlock()
	if added {
		select {
		case c.wake <- struct{}{}:
		default:
		}
	}
}

// followed tells whether a file was seen after the one held, so that no
// later write will end the one held.
func (c *Copier) followed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.seen) > 1
}

// open opens the oldest file seen that rotation has not removed, writing one
// gap record that names the removed files before it.
func (c *Copier) open() error {
	due, err := c.next(false)
	if err != nil {
		return err
	}
	return c.begin(due)
}

// next holds the oldest file seen that rotation has not removed and returns
// the gap record due for the removed files before it. Resuming, it knows only
// the files its saved position names, and rotation may have removed files
// written after them that it never saw.
func (c *Copier) next(resuming bool) (gapRecord, error) {
	var removed []string
	for {
		c.mu.Lock()
		if len(c.seen) == 0 {
			c.mu.Unlock()
			break
		}
		id := c.seen[0]
		c.mu.Unlock()
		f, err := c.find(id)
		if err != nil {
			return gapRecord{}, err
		}
		if f != nil {
			c.held, c.offset = f, 0
			break
		}
		removed = append(removed, id.Name)
		c.pop()
	}
	if len(removed) == 0 {
		return gapRecord{}, nil
	}
	files, copied := "1 file", "it was copied to its end"
	if len(removed) > 1 {
		files, copied = fmt.Sprintf("%d files", len(removed)), "they were copied to their end"
	}
	if resuming {
		files = "at least " + files
	}
	return gapRecord{Reason: reasonFileRemoved, Message: fmt.Sprintf("kube-apiserver's rotation removed %s, last seen as %s, before %s; events may be missing here", files, strings.Join(removed, ", "), copied)}, nil
}

// begin writes the gap record due where copying starts, if any, and saves
// the position at the file it reads next, at its start unless it holds that
// file already. It saves the record with that position before it writes it,
// and the position alone after, so that a restart writes that record again,
// the same bytes, and never another in its place, unless no file is left to
// save it with: when rotation or a node's crash took every file seen and not
// read to its end, or a drain read the last one to its end, save keeps the
// older position, from which a restart derives a record of its own or none.
func (c *Copier) begin(due gapRecord) error {
	if due.Reason != "" {
		due.Kind, due.APIVersion = "AuditGap", "lodia.io/v1alpha1"
		line, err := json.Marshal(due)
		if err != nil {
			return err
		}
		c.due = line
		c.save()
		if err := c.writeDue(); err != nil {
			return err
		}
	}
	c.save()
	return nil
}

// writeDue writes the gap record due, which the saved position holds.
func (c *Copier) writeDue() error {
	if _, err := c.out.Write(append(c.due, '\n')); err != nil {
		return err
	}
	c.due = nil
	return nil
}

func (c *Copier) pop() {
	c.mu.Lock()
	c.seen = c.seen[1:]
	c.mu.Unlock()
}

// copy reads what the held file has past the bytes kept and writes every
// whole line kept, then saves the position after them; it tells whether it
// read anything.
func (c *Copier) copy() (bool, error) {
	if len(c.buf) == cap(c.buf) {
		c.buf = slices.Grow(c.buf, cap(c.buf))
	}
	kept := len(c.buf)
	n, err := c.held.ReadAt(c.buf[kept:cap(c.buf)], c.offset+int64(kept))
	if err != nil && !errors.Is(err, io.EOF) {
		return false, err
	}
	c.buf = c.buf[:kept+n]
	last := bytes.LastIndexByte(c.buf[kept:], '\n')
	if last < 0 {
		return n > 0, nil
	}
	end := kept + last + 1
	if _, err := c.out.Write(c.buf[:end]); err != nil {
		return false, err
	}
	c.offset += int64(end)
	c.buf = c.buf[:copy(c.buf, c.buf[end:])]
	c.save()
	return true, nil
}

// finish reads the held file, which no later write will end, to its end, and
// begins the next file at its start, with a gap record in place of a line cut
// before the end, so that a restart never names as removed a file it read to
// its end.
func (c *Copier) finish() error {
	for {
		read, err := c.copy()
		if err != nil {
			return err
		}
		if !read {
			break
		}
	}
	cut := len(c.buf)
	_ = c.held.Close()
	c.held, c.buf = nil, c.buf[:0]
	c.pop()
	c.offset = 0
	var due gapRecord
	if cut > 0 {
		due = gapRecord{Reason: reasonCutLine, Message: fmt.Sprintf("a file no later write will end, a backup or the log file at its pod's end, ends inside a line, as after kube-apiserver stopped while it wrote one; its last %d bytes, an event's start, are missing", cut)}
	}
	return c.begin(due)
}
