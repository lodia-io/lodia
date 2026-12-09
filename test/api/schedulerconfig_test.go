// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"golang.org/x/mod/modfile"
	"sigs.k8s.io/yaml"

	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/schedulerbinary"
	"go.lodia.io/lodia/internal/schedulerconfig"
	"go.lodia.io/lodia/internal/versions"
)

var schedulerModules = filepath.Join("..", "schedulerconfig")

var leaderElection = []string{
	"--leader-elect=true",
	"--leader-elect-resource-lock=leases",
	"--leader-elect-resource-name=" + contract.SchedulerLease,
	"--leader-elect-resource-namespace=" + contract.LeaderElectionNamespace,
}

func schedulers(t *testing.T) map[string]string {
	t.Helper()
	dir := os.Getenv(schedulerbinary.Env)
	if dir == "" {
		t.Fatalf("%s is not set: make test builds kube-scheduler of each minor Lodia runs and sets it, and `export %s=\"$(go run ./test/schedulerbinary work/kube-scheduler)\"` does the same by hand", schedulerbinary.Env, schedulerbinary.Env)
	}
	out := map[string]string{}
	for _, minor := range versions.Minors() {
		out[minor] = schedulerbinary.Path(dir, minor)
	}
	return out
}

func closedKubeconfig(t *testing.T) string {
	t.Helper()
	return writtenFile(t, "kubeconfig", []byte(`{"apiVersion":"v1","kind":"Config","clusters":[{"name":"closed","cluster":{"server":"https://127.0.0.1:1"}}],"users":[{"name":"closed","user":{"token":"x"}}],"contexts":[{"name":"closed","context":{"cluster":"closed","user":"closed"}}],"current-context":"closed"}`))
}

func writtenFile(t *testing.T, name string, data []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func complete(t *testing.T, binary string, args ...string) (map[string]any, string) {
	t.Helper()
	out := filepath.Join(t.TempDir(), "written.yaml")
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, append([]string{"--write-config-to=" + out, "--secure-port=0"}, args...)...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, err.Error() + "\n" + stderr.String()
	}
	raw, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	written := map[string]any{}
	if err := yaml.Unmarshal(raw, &written); err != nil {
		t.Fatal(err)
	}
	return written, ""
}

func scoringStrategy(written map[string]any) any {
	profiles, _ := written["profiles"].([]any)
	for _, p := range profiles {
		profile, _ := p.(map[string]any)
		if profile["schedulerName"] != "default-scheduler" {
			continue
		}
		configs, _ := profile["pluginConfig"].([]any)
		for _, c := range configs {
			config, _ := c.(map[string]any)
			if args, ok := config["args"].(map[string]any); ok && config["name"] == "NodeResourcesFit" {
				return args["scoringStrategy"]
			}
		}
	}
	return nil
}

func TestTheSchedulerModulesAreTheMinorsLodiaRunsEachAtItsPatchOfTheTable(t *testing.T) {
	entries, err := os.ReadDir(schedulerModules)
	if err != nil {
		t.Fatal(err)
	}
	var found []string
	for _, e := range entries {
		if e.IsDir() {
			found = append(found, e.Name())
		}
	}
	if !slices.Equal(found, versions.Minors()) {
		t.Fatalf("test/schedulerconfig holds the modules %v, want one for each minor Lodia runs, %v", found, versions.Minors())
	}
	for _, minor := range found {
		dir := filepath.Join(schedulerModules, minor)
		raw, err := os.ReadFile(filepath.Join(dir, "go.mod"))
		if err != nil {
			t.Fatal(err)
		}
		file, err := modfile.Parse("go.mod", raw, nil)
		if err != nil {
			t.Fatal(err)
		}
		if want := "go.lodia.io/lodia/test/schedulerconfig/" + minor; file.Module.Mod.Path != want {
			t.Errorf("%s is the module %s, want %s", dir, file.Module.Mod.Path, want)
		}
		latest, _ := versions.Latest(minor)
		kubernetes := ""
		for _, r := range file.Require {
			if strings.HasPrefix(r.Mod.Path, "go.lodia.io/") {
				t.Errorf("%s requires %s", dir, r.Mod.Path)
			}
			if r.Mod.Path == "k8s.io/kubernetes" {
				kubernetes = r.Mod.Version
			}
		}
		if kubernetes != latest {
			t.Errorf("%s requires k8s.io/kubernetes %q, want the table's patch of %s, %s", dir, kubernetes, minor, latest)
		}
		staging := "v0." + strings.TrimPrefix(latest, "v1.")
		want := map[string]string{}
		for path := range upstreamStaging(t, latest) {
			want[path] = path + " " + staging
		}
		got := map[string]string{}
		for _, r := range file.Replace {
			got[r.Old.Path+" "+r.Old.Version] = r.New.Path + " " + r.New.Version
		}
		for path, replacement := range want {
			if got[path+" "] != replacement {
				t.Errorf("%s replaces %s with %q, want %s, as k8s.io/kubernetes %s replaces it with its staging copy", dir, path, got[path+" "], replacement, latest)
			}
		}
		for old, replacement := range got {
			if path, version, _ := strings.Cut(old, " "); version != "" || want[path] == "" {
				t.Errorf("%s replaces %s with %s, a module k8s.io/kubernetes %s does not replace with its staging copy", dir, old, replacement, latest)
			}
		}
	}
}

func upstreamStaging(t *testing.T, version string) map[string]bool {
	t.Helper()
	list := exec.CommandContext(t.Context(), "go", "list", "-m", "-json", "k8s.io/kubernetes@"+version)
	list.Dir = t.TempDir()
	out, err := list.Output()
	if err != nil {
		t.Fatalf("go list k8s.io/kubernetes@%s: %v", version, err)
	}
	var module struct{ GoMod string }
	if err := json.Unmarshal(out, &module); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(module.GoMod)
	if err != nil {
		t.Fatal(err)
	}
	file, err := modfile.Parse(module.GoMod, raw, nil)
	if err != nil {
		t.Fatal(err)
	}
	staging := map[string]bool{}
	for _, r := range file.Replace {
		if r.New.Path == "./staging/src/"+r.Old.Path {
			staging[r.Old.Path] = true
		}
	}
	if len(staging) == 0 {
		t.Fatalf("k8s.io/kubernetes %s replaces no module with its staging copy", version)
	}
	return staging
}

func TestEachSchedulerBinaryNamesEveryModuleAtTheVersionItsModuleGivesIt(t *testing.T) {
	binaries := schedulers(t)
	for _, minor := range versions.Minors() {
		mod, err := os.ReadFile(filepath.Join(schedulerModules, minor, "go.mod"))
		if err != nil {
			t.Fatal(err)
		}
		mismatch, err := schedulerbinary.Mismatch(binaries[minor], mod)
		if err != nil {
			t.Errorf("kube-scheduler of %s: %v", minor, err)
		} else if mismatch != "" {
			t.Errorf("kube-scheduler of %s names %s: make kube-scheduler builds it again", minor, mismatch)
		}
	}
}

func TestEveryMinorCompletesTheFileOfAControlPlaneAsItCompletedTheFlagsItReplaces(t *testing.T) {
	binaries := schedulers(t)
	kubeconfig := closedKubeconfig(t)
	data, err := schedulerconfig.File(kubeconfig)
	if err != nil {
		t.Fatal(err)
	}
	file := writtenFile(t, "scheduler-config.json", data)
	var least any
	if err := json.Unmarshal([]byte(`{"type":"LeastAllocated","resources":[{"name":"cpu","weight":1},{"name":"memory","weight":1}]}`), &least); err != nil {
		t.Fatal(err)
	}
	for _, minor := range versions.Minors() {
		got, failure := complete(t, binaries[minor], append([]string{"--config=" + file}, leaderElection...)...)
		if got == nil {
			t.Errorf("%s refuses the file %s: %s", minor, data, failure)
			continue
		}
		flags, failure := complete(t, binaries[minor], append([]string{"--kubeconfig=" + kubeconfig}, leaderElection...)...)
		if flags == nil {
			t.Fatalf("%s refuses the flags: %s", minor, failure)
		}
		if !reflect.DeepEqual(got, flags) {
			t.Errorf("%s completes the file to\n%v\nand the flags it replaces to\n%v", minor, got, flags)
		}
		if connection, _ := got["clientConnection"].(map[string]any); connection["kubeconfig"] != kubeconfig {
			t.Errorf("%s reads the kubeconfig at %v, want %s", minor, connection["kubeconfig"], kubeconfig)
		}
		if strategy := scoringStrategy(got); !reflect.DeepEqual(strategy, least) {
			t.Errorf("%s scores nodes by %v, want %v", minor, strategy, least)
		}
	}
}

func TestEveryMinorIgnoresTheSixFlagsTheSchemaRefusesBesideTheFileAndAppliesTheLeaderElectionFlags(t *testing.T) {
	binaries := schedulers(t)
	data, err := schedulerconfig.File(closedKubeconfig(t))
	if err != nil {
		t.Fatal(err)
	}
	base := append([]string{"--config=" + writtenFile(t, "scheduler-config.json", data)}, leaderElection...)
	for _, minor := range versions.Minors() {
		want, failure := complete(t, binaries[minor], base...)
		if want == nil {
			t.Fatalf("%s refuses the file: %s", minor, failure)
		}
		for _, flag := range []string{
			"--kubeconfig=/nonexistent/kubeconfig", "--profiling=false", "--contention-profiling=false",
			"--kube-api-qps=7", "--kube-api-burst=9", "--kube-api-content-type=application/json",
		} {
			if got, failure := complete(t, binaries[minor], append(slices.Clone(base), flag)...); !reflect.DeepEqual(got, want) {
				t.Errorf("%s with %s writes\n%v\nwant\n%v\n%s", minor, flag, got, want, failure)
			}
		}
		if got, _ := complete(t, binaries[minor], append(slices.Clone(base), "--leader-elect-resource-name=lodia-x")...); reflect.DeepEqual(got, want) {
			t.Errorf("%s with --leader-elect-resource-name=lodia-x writes the configuration it writes without it", minor)
		}
	}
}
