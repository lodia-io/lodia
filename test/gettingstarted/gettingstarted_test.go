// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package gettingstarted runs docs/getting-started.md as its reader does.
package gettingstarted

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/util/version"
	"sigs.k8s.io/yaml"
)

const (
	pageEnv  = "LODIA_GETTING_STARTED_PAGE"
	released = "released"
	tree     = "tree"
	pageFile = "docs/getting-started.md"
)

var (
	root     = filepath.Join("..", "..")
	fence    = regexp.MustCompile("(?m)^[ \t]*(```|~~~)")
	block    = regexp.MustCompile("(?ms)^```(sh|yaml)\n(.*?\n)```$")
	saved    = regexp.MustCompile("`([^`/]+\\.yaml)`:$")
	installs = regexp.MustCompile(`(oci://\S+) --version (\S+)`)
	clusters = regexp.MustCompile(`kind (?:create|delete) cluster(?: --name (\S+))?`)
)

type script struct {
	cluster   string
	steps     []string
	removes   string
	manifests map[string][]byte
}

func scriptOf(page []byte) (script, error) {
	blocks := block.FindAllSubmatchIndex(page, -1)
	if fences := len(fence.FindAllIndex(page, -1)); fences != 2*len(blocks) {
		return script{}, fmt.Errorf("%d fences and %d blocks of sh or yaml that start a line: a block that is indented, fenced by tildes or of another language would not run", fences, len(blocks))
	}
	s := script{manifests: map[string][]byte{}}
	var commands []string
	for _, at := range blocks {
		body := page[at[4]:at[5]]
		if string(page[at[2]:at[3]]) == "sh" {
			commands = append(commands, string(body))
			continue
		}
		name := saved.FindSubmatch(bytes.TrimSpace(page[:at[0]]))
		if name == nil {
			return script{}, fmt.Errorf("the line above a manifest does not end with its file's name:\n%s", body)
		}
		if _, twice := s.manifests[string(name[1])]; twice {
			return script{}, fmt.Errorf("two manifests are saved as %s, and the run saves every manifest before the first command", name[1])
		}
		s.manifests[string(name[1])] = body
	}
	if len(commands) == 0 || !strings.Contains(commands[len(commands)-1], "kind delete cluster") {
		return script{}, errors.New("the last block of commands does not delete the kind cluster: a run would leave it")
	}
	s.steps, s.removes = commands[:len(commands)-1], commands[len(commands)-1]
	for _, named := range clusters.FindAllStringSubmatch(strings.Join(commands, ""), -1) {
		if named[1] == "" || s.cluster != "" && named[1] != s.cluster {
			return script{}, errors.New("a kind cluster is made or deleted with no --name right after it, or under two names: a run would delete a cluster that it did not make")
		}
		s.cluster = named[1]
	}
	return s, nil
}

func TestGetStartedOfTheTreeCanBeRunAsWritten(t *testing.T) {
	page, err := os.ReadFile(filepath.Join(root, pageFile))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := scriptOf(page); err != nil {
		t.Errorf("%s: %v", pageFile, err)
	}
	if !installs.Match(page) {
		t.Errorf("%s installs no chart by its version on one line, by which the run knows whether that release is out", pageFile)
	}
}

func TestTheReadmeShowsAManifestThatGetStartedApplies(t *testing.T) {
	page, err := os.ReadFile(filepath.Join(root, pageFile))
	if err != nil {
		t.Fatal(err)
	}
	readme, err := os.ReadFile(filepath.Join(root, "README.md"))
	if err != nil {
		t.Fatal(err)
	}
	applied := block.FindAllSubmatch(page, -1)
	shown := 0
	for _, found := range block.FindAllSubmatch(readme, -1) {
		if string(found[1]) != "yaml" {
			continue
		}
		shown++
		if !slices.ContainsFunc(applied, func(one [][]byte) bool { return string(one[1]) == "yaml" && bytes.Equal(one[2], found[2]) }) {
			t.Errorf("README.md shows a manifest that %s does not apply:\n%s", pageFile, found[2])
		}
	}
	if shown == 0 {
		t.Error("README.md shows no manifest in a block of yaml that starts a line")
	}
}

func TestGetStartedRunsAsWritten(t *testing.T) {
	which := os.Getenv(pageEnv)
	switch which {
	case "":
		t.Skip(pageEnv + " is not set; run make getting-started")
	case released, tree:
	default:
		t.Fatalf("%s is %q, want %s or %s", pageEnv, which, released, tree)
	}
	dir := t.TempDir()
	env := append(os.Environ(), "KUBECONFIG="+filepath.Join(dir, "no-current-context"))
	for _, variable := range env {
		if name, _, _ := strings.Cut(variable, "="); strings.HasPrefix(name, "HELM_KUBE") {
			t.Fatalf("the environment sets %s: helm lays its HELM_KUBE variables over the kubeconfig the page names, so the chart would reach another cluster", name)
		}
	}
	page, err := os.ReadFile(filepath.Join(root, pageFile))
	if err != nil {
		t.Fatal(err)
	}

	chart := installs.FindSubmatch(page)
	if chart == nil {
		t.Fatal("the tree's page installs no chart by its version")
	}
	show := exec.CommandContext(t.Context(), "helm", "show", "chart", string(chart[1]), "--devel")
	show.Env, show.Stderr = env, os.Stderr
	shown, err := show.Output()
	if err != nil {
		t.Fatalf("helm does not show the newest release of %s: %v", chart[1], err)
	}
	var newest struct {
		Version string `json:"version"`
	}
	if err := yaml.Unmarshal(shown, &newest); err != nil {
		t.Fatalf("the newest release of %s: %v", chart[1], err)
	}
	named, err := version.ParseSemantic(string(chart[2]))
	if err != nil {
		t.Fatalf("the version that the tree's page installs: %v", err)
	}
	last, err := version.ParseSemantic(newest.Version)
	if err != nil {
		t.Fatalf("the newest release of %s: %v", chart[1], err)
	}
	if named.GreaterThan(last) {
		t.Skipf("the tree's page installs %s, which is not out yet: the newest release is %s", named, last)
	}
	if which == released {
		tag := "v" + newest.Version
		at := exec.CommandContext(t.Context(), "git", "show", tag+":"+pageFile)
		at.Dir, at.Stderr = root, os.Stderr
		if page, err = at.Output(); err != nil {
			t.Fatalf("git shows no %s at %s, for which it needs the tags: %v", pageFile, tag, err)
		}
	}

	steps, err := scriptOf(page)
	if err != nil {
		t.Fatalf("the page: %v", err)
	}
	for name, manifest := range steps.manifests {
		if err := os.WriteFile(filepath.Join(dir, name), manifest, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	list := exec.CommandContext(t.Context(), "kind", "get", "clusters")
	list.Env, list.Stderr = env, os.Stderr
	listed, err := list.Output()
	if err != nil {
		t.Fatalf("kind does not list its clusters: %v", err)
	}
	if slices.Contains(strings.Fields(string(listed)), steps.cluster) {
		t.Fatalf("a kind cluster named %s exists already, and the run would delete it", steps.cluster)
	}
	shell := exec.CommandContext(t.Context(), "bash", "-c", strings.Join([]string{
		"set -euxo pipefail",
		"remove() {",
		steps.removes,
		"}",
		"look() {",
		"kubectl describe controlplanes --all-namespaces --request-timeout 30s || true",
		"kubectl get pods --all-namespaces --output wide --request-timeout 30s || true",
		"}",
		"trap 'look; remove' EXIT",
		strings.Join(steps.steps, ""),
		"trap - EXIT",
		"remove",
	}, "\n"))
	shell.Dir, shell.Env = dir, env
	shell.Stdout, shell.Stderr = os.Stdout, os.Stderr
	if err := shell.Run(); err != nil {
		t.Fatalf("the page's commands stopped: %v", err)
	}
}
