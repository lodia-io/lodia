// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore_test

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/go-logr/logr/funcr"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"go.lodia.io/lodia/internal/objectstore"
)

type storeCall struct {
	location    objectstore.Location
	credentials objectstore.Credentials
}

type storeAnswer struct {
	progress objectstore.Progress
	err      error
}

type fakeStore struct {
	mu      sync.Mutex
	calls   map[string][]storeCall
	answers map[string][]storeAnswer
}

var managerStore = &fakeStore{}

func (s *fakeStore) Delete(_ context.Context, location objectstore.Location, credentials objectstore.Credentials) (objectstore.Progress, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.calls == nil {
		s.calls = map[string][]storeCall{}
	}
	s.calls[location.Prefix] = append(s.calls[location.Prefix], storeCall{location, maps.Clone(credentials)})
	answers := s.answers[location.Prefix]
	if len(answers) == 0 {
		return objectstore.Progress{Empty: true}, nil
	}
	if len(answers) > 1 {
		s.answers[location.Prefix] = answers[1:]
	}
	return answers[0].progress, answers[0].err
}

func (s *fakeStore) answer(prefix string, answers ...storeAnswer) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.answers == nil {
		s.answers = map[string][]storeAnswer{}
	}
	s.answers[prefix] = answers
}

func (s *fakeStore) callsTo(prefix string) []storeCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.calls[prefix])
}

type apiFailure struct{ code, message, requestID, hostID string }

func (e apiFailure) Error() string {
	return fmt.Sprintf("operation error S3: DeleteObjects, https response error StatusCode: 500, RequestID: %s, HostID: %s, api error %s: %s", e.requestID, e.hostID, e.code, e.message)
}

func (e apiFailure) ErrorCode() string { return e.code }

func (e apiFailure) ErrorMessage() string { return e.message }

type responseFailure struct {
	status            int
	requestID, hostID string
}

func (e responseFailure) Error() string {
	return fmt.Sprintf("operation error S3: ListObjectsV2, https response error StatusCode: %d, RequestID: %s, HostID: %s, deserialization failed", e.status, e.requestID, e.hostID)
}

func (e responseFailure) HTTPStatusCode() int { return e.status }

type logLines struct {
	mu    sync.Mutex
	lines []string
}

func (l *logLines) into(ctx context.Context) context.Context {
	return logf.IntoContext(ctx, funcr.New(func(_, args string) {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.lines = append(l.lines, args)
	}, funcr.Options{}))
}

func (l *logLines) text() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Join(l.lines, "\n")
}
