// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore_test

import (
	"context"
	"maps"
	"slices"
	"sync"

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
