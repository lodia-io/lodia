// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"os/exec"
	"slices"
	"strings"
	"testing"
)

func TestTheOperatorAndTheProgramsOfAnEtcdPodLinkNothingOfEachOthersWorld(t *testing.T) {
	const lodia = "go.lodia.io/lodia"
	for _, c := range []struct {
		program   string
		not, ours []string
	}{
		{"cmd/lodia", []string{"go.etcd.io/etcd/server/v3", "go.etcd.io/raft/v3", "go.etcd.io/bbolt", "go.etcd.io/etcd/etcdutl/v3"}, nil},
		{"cmd/lodia-etcd", []string{"k8s.io"}, []string{"cmd/lodia-etcd", "internal/etcd/helper", "internal/etcdpage", "internal/selfcopy"}},
		{"cmd/lodia-etcd-agent", []string{"k8s.io", "sigs.k8s.io"}, []string{"cmd/lodia-etcd-agent", "internal/etcd/agent", "internal/etcdpage", "internal/objectstore"}},
	} {
		t.Run(c.program, func(t *testing.T) {
			cmd := exec.CommandContext(t.Context(), "go", "list", "-deps", "./"+c.program)
			cmd.Dir = root
			out, err := cmd.Output()
			if err != nil {
				t.Fatalf("go list -deps ./%s: %v", c.program, err)
			}
			links := strings.Fields(string(out))
			if !slices.Contains(links, lodia+"/"+c.program) {
				t.Fatalf("go list -deps ./%s does not name the program:\n%s", c.program, out)
			}
			for _, link := range links {
				if slices.ContainsFunc(c.not, func(not string) bool { return within(link, not) }) {
					t.Errorf("%s links %s", c.program, link)
				}
				if c.ours != nil && within(link, lodia) && !slices.Contains(c.ours, strings.TrimPrefix(link, lodia+"/")) {
					t.Errorf("%s links %s, and of Lodia's own packages only %v may be in it", c.program, link, c.ours)
				}
			}
		})
	}
}

func within(link, module string) bool {
	return link == module || strings.HasPrefix(link, module+"/")
}
