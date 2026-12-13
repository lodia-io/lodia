// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package auditcopy copies kube-apiserver's audit log and its backups to an
// output, in the order in which they were written (docs/decisions/audit.md).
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
	// The copier misses a file only if kube-apiserver writes --audit-log-maxsize
	// times --audit-log-maxbackup + 1 within one interval.
	interval = 100 * time.Millisecond
	readSize = 256 << 10
)

const (
	reasonNoPosition      = "NoPosition"
	reasonFileRemoved     = "FileRemoved"
	reasonPositionPastEnd = "PositionPastEnd"
	reasonCutLine         = "CutLine"
)

// gapRecord begins with its kind, by which a collector tells the line from an
// event.
type gapRecord struct {
	Kind       string `json:"kind"`
	APIVersion string `json:"apiVersion"`
	Reason     string `json:"reason"`
	Message    string `json:"message"`
}

type Copier struct {
	file     string
	position string
	out      io.Writer
	interval time.Duration

	mu   sync.Mutex
	seen []file // the file being read, then those seen after it, oldest first
	wake chan struct{}

	known map[string]file // the files the last listing named, by path

	due    json.RawMessage // the gap record to write next, saved with the position
	held   *os.File
	offset int64
	buf    []byte
}

func New(file, position string, out io.Writer) *Copier {
	return &Copier{file: file, position: position, out: out, interval: interval, wake: make(chan struct{}, 1), buf: make([]byte, 0, readSize)}
}

// Run copies until ctx is done, and then every file to its end.
func (c *Copier) Run(ctx context.Context) error {
	due, err := c.resume()
	if err != nil {
		return err
	}
	return c.follow(ctx, due)
}

// resume finds where to start and the gap record due there. It writes nothing,
// since the output can block before record has begun to see the files.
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

// record has a goroutine of its own, so that a blocked output cannot keep it
// from seeing a file before rotation removes it.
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

// followed says that a later file was seen, so that nothing more is written to
// the one held.
func (c *Copier) followed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.seen) > 1
}

func (c *Copier) open() error {
	due, err := c.next(false)
	if err != nil {
		return err
	}
	return c.begin(due)
}

// next holds the oldest file seen that rotation has left, and returns the gap
// record due for those before it.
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
	// Rotation may also have removed files that no copier saw.
	if resuming {
		files = "at least " + files
	}
	return gapRecord{Reason: reasonFileRemoved, Message: fmt.Sprintf("kube-apiserver's rotation removed %s, last seen as %s, before %s; events may be missing here", files, strings.Join(removed, ", "), copied)}, nil
}

// begin saves the gap record before it writes it, and the position alone after,
// so that a restart writes the same record again and never another in its
// place. Without a file left to save it with, save keeps the older position,
// and a restart writes a record of its own or none.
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

// copy reads as much of the held file as the buffer takes, writes the whole
// lines of it, and says whether it read anything. So the file is at its end only
// once a call has read nothing.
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

// finish reads the held file to its end and begins the next one, so that a
// restart never names as removed a file that was read to its end.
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
