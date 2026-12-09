// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/mod/modfile"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/version"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/discovery"
	watchtools "k8s.io/client-go/tools/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/yaml"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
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
	data, err := schedulerconfig.File(kubeconfig, lodiav1alpha1.NodeResourcesFit{})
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
	data, err := schedulerconfig.File(closedKubeconfig(t), lodiav1alpha1.NodeResourcesFit{})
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
		got, failure := complete(t, binaries[minor], append(slices.Clone(base), "--leader-elect-resource-name=lodia-x")...)
		if got == nil {
			t.Errorf("%s refuses --leader-elect-resource-name=lodia-x: %s", minor, failure)
		} else if election, _ := got["leaderElection"].(map[string]any); election["resourceName"] != "lodia-x" {
			t.Errorf("%s with --leader-elect-resource-name=lodia-x writes the leader election %v", minor, got["leaderElection"])
		}
	}
}

const (
	weightOfZero       = "a weight of 0"
	emptyResources     = "an empty list of resources"
	noQualifiedName    = "a name that is no qualified name"
	nameTwice          = "a name twice"
	moreThanThirtyTwo  = "more than 32 resources"
	requestedToCapRate = "RequestedToCapacityRatio"
	noScoringStrategy  = "nodeResourcesFit without a scoring strategy"
)

type strategyCase struct {
	name  string
	fit   map[string]any
	field string
	own   string
}

func strategyCases() []strategyCase {
	prefix := strings.Repeat("a", 63) + "." + strings.Repeat("a", 63) + "." + strings.Repeat("a", 63) + "." + strings.Repeat("a", 61)
	strategy := func(kind string, resources ...any) map[string]any {
		s := map[string]any{"type": kind}
		if resources != nil {
			s["resources"] = resources
		}
		return nodeResourcesFit(s)
	}
	cpu := func(weight int64) any { return scoredResource("cpu", weight) }
	named := func(name string) map[string]any { return strategy("MostAllocated", scoredResource(name, 1)) }
	const (
		kind   = "scoringStrategy.type"
		weight = "scoringStrategy.resources[0].weight"
	)
	out := []strategyCase{
		{name: "MostAllocated on cpu and memory", fit: strategy("MostAllocated", cpu(1), scoredResource("memory", 1))},
		{name: "LeastAllocated on a GPU at 100", fit: strategy("LeastAllocated", scoredResource("nvidia.com/gpu", 100), cpu(1))},
		{name: "MostAllocated without resources", fit: strategy("MostAllocated")},
		{name: "LeastAllocated without resources", fit: strategy("LeastAllocated")},
		{name: "no weight", fit: strategy("MostAllocated", map[string]any{"name": "cpu"})},
		{name: "a weight of 1", fit: strategy("MostAllocated", cpu(1))},
		{name: "a weight of 100", fit: strategy("MostAllocated", cpu(100))},
		{name: "weights apart", fit: strategy("LeastAllocated", scoredResource("memory", 7), scoredResource("example.com/gpu", 100), map[string]any{"name": "cpu"})},
		{name: "ephemeral-storage and a huge page", fit: strategy("MostAllocated", scoredResource("ephemeral-storage", 3), scoredResource("hugepages-2Mi", 2))},
		{name: "32 resources", fit: nodeResourcesFit(map[string]any{"type": "MostAllocated", "resources": manyResources(32)})},
		{name: "a name of 317 characters", fit: named(prefix + "/" + strings.Repeat("b", 63))},
		{name: "a name with a prefix", fit: named("example.com/gpu")},
		{name: "a name with a dot, an underscore and a dash", fit: named("a.b_c-d")},
		{name: "a name part in capitals", fit: named("example.com/GPU")},
		{name: "no type", fit: nodeResourcesFit(map[string]any{"resources": []any{cpu(1)}}), field: kind},
		{name: "an empty type", fit: strategy("", cpu(1)), field: kind},
		{name: "a type that is no strategy", fit: strategy("Bogus", cpu(1)), field: kind},
		{name: "a type in lower case", fit: strategy("mostallocated", cpu(1)), field: kind},
		{name: "a weight of 101", fit: strategy("MostAllocated", cpu(101)), field: weight},
		{name: "a weight of -1", fit: strategy("MostAllocated", cpu(-1)), field: weight},
		{name: "a weight of 101 on the second resource", fit: strategy("MostAllocated", cpu(1), scoredResource("memory", 101)), field: "scoringStrategy.resources[1].weight"},
		{name: "a weight of 0", fit: strategy("MostAllocated", cpu(0)), field: weight, own: weightOfZero},
		{name: "a weight of 0 on the second resource", fit: strategy("MostAllocated", cpu(1), scoredResource("memory", 0)), field: "scoringStrategy.resources[1].weight", own: weightOfZero},
		{name: "an empty list of resources", fit: strategy("MostAllocated", []any{}...), field: "scoringStrategy.resources", own: emptyResources},
		{name: "an empty name", fit: named(""), field: "scoringStrategy.resources[0].name", own: noQualifiedName},
		{name: "no name", fit: strategy("MostAllocated", map[string]any{"weight": int64(1)}), field: "scoringStrategy.resources[0].name", own: noQualifiedName},
		{name: "a name no resource can have", fit: named("not a/valid//name!"), field: "scoringStrategy.resources[0].name", own: noQualifiedName},
		{name: "a name with a line break", fit: named("a\nb"), field: "scoringStrategy.resources[0].name", own: noQualifiedName},
		{name: "a name with a capital in its prefix", fit: named("Example.com/gpu"), field: "scoringStrategy.resources[0].name", own: noQualifiedName},
		{name: "a name of 318 characters", fit: named(prefix + "/" + strings.Repeat("b", 64)), field: "scoringStrategy.resources[0].name", own: noQualifiedName},
		{name: "a name twice", fit: strategy("MostAllocated", cpu(1), cpu(2)), field: "scoringStrategy.resources", own: nameTwice},
		{name: "33 resources", fit: nodeResourcesFit(map[string]any{"type": "MostAllocated", "resources": manyResources(33)}), field: "scoringStrategy.resources", own: moreThanThirtyTwo},
		{name: "200 resources", fit: nodeResourcesFit(map[string]any{"type": "MostAllocated", "resources": manyResources(200)}), field: "scoringStrategy.resources", own: moreThanThirtyTwo},
		{name: "RequestedToCapacityRatio without its shape", fit: strategy("RequestedToCapacityRatio", cpu(1)), field: kind, own: requestedToCapRate},
		{name: "RequestedToCapacityRatio on the defaults", fit: strategy("RequestedToCapacityRatio"), field: kind, own: requestedToCapRate},
		{name: "no scoring strategy", fit: map[string]any{}, field: "scoringStrategy", own: noScoringStrategy},
	}
	return out
}

func TestEveryMinorLoadsWhatTheSchemaAdmitsAsTheStrategyItHoldsAndRefusesTheRestAtItsFieldBesideTheSevenOfLodiasOwn(t *testing.T) {
	needsEnvtest(t)
	ensureNamespaces(t, "team-a")
	binaries := schedulers(t)
	kubeconfig := closedKubeconfig(t)
	own := map[string]int{}
	for _, c := range strategyCases() {
		t.Run(c.name, func(t *testing.T) {
			obj := example(t, "controlplane-single.yaml", "differential")
			set(t, obj, c.fit, "spec", "scheduler", "nodeResourcesFit")
			sent := obj.DeepCopy()
			admitted := k8s.Create(context.Background(), obj, client.DryRunAll) == nil
			if !admitted {
				obj = sent
			}
			var cp lodiav1alpha1.ControlPlane
			if err := runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, &cp); err != nil {
				t.Fatal(err)
			}
			data, err := schedulerconfig.File(kubeconfig, cp.Spec.Scheduler.NodeResourcesFit)
			if err != nil {
				t.Fatal(err)
			}
			held, _, err := unstructured.NestedMap(obj.Object, "spec", "scheduler", "nodeResourcesFit", "scoringStrategy")
			if err != nil {
				t.Fatal(err)
			}
			want := map[string]any{}
			if raw, err := json.Marshal(held); err != nil {
				t.Fatal(err)
			} else if err := json.Unmarshal(raw, &want); err != nil {
				t.Fatal(err)
			}
			file := writtenFile(t, "scheduler-config.json", data)
			refusedAtItsField := 0
			for _, minor := range versions.Minors() {
				got, failure := complete(t, binaries[minor], append([]string{"--config=" + file}, leaderElection...)...)
				switch {
				case admitted && got == nil:
					t.Errorf("the schema admits it, kube-scheduler %s refuses the file\n%s\n%s", minor, data, failure)
				case admitted && !reflect.DeepEqual(scoringStrategy(got), any(want)):
					t.Errorf("the schema admits it as %v, kube-scheduler %s scores nodes by %v\n%s", want, minor, scoringStrategy(got), data)
				case !admitted && got == nil && strings.Contains(failure, c.field):
					refusedAtItsField++
				case !admitted && c.own == "":
					t.Errorf("the schema refuses it, kube-scheduler %s does not refuse it at %s\n%s\n%s", minor, c.field, data, failure)
				}
			}
			if c.own == "" {
				return
			}
			if admitted {
				t.Fatalf("the case is one of Lodia's own, %q, and the schema admits it", c.own)
			}
			if refusedAtItsField == len(versions.Minors()) {
				t.Errorf("the case is one of Lodia's own, %q, and every minor refuses it at %s", c.own, c.field)
			}
			own[c.own]++
		})
	}
	if want := slices.Sorted(slices.Values([]string{emptyResources, moreThanThirtyTwo, nameTwice, noQualifiedName, noScoringStrategy, requestedToCapRate, weightOfZero})); !slices.Equal(slices.Sorted(maps.Keys(own)), want) {
		t.Errorf("the schema refuses what kube-scheduler of some minor does not refuse at the field in %v, want the seven of Lodia's own, %v", own, want)
	}
}

const (
	placementLabel    = "lodia.io/placement-test"
	placementDeadline = time.Minute
)

type schedulerProcess struct {
	cancel context.CancelFunc
	exited chan struct{}
	stderr bytes.Buffer
}

func startScheduler(t *testing.T, binary string, args ...string) *schedulerProcess {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	s := &schedulerProcess{cancel: cancel, exited: make(chan struct{})}
	cmd := exec.CommandContext(ctx, binary, args...)
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = 10 * time.Second
	cmd.Stderr = &s.stderr
	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatal(err)
	}
	go func() {
		_ = cmd.Wait()
		close(s.exited)
	}()
	t.Cleanup(s.stop)
	return s
}

func (s *schedulerProcess) stop() {
	s.cancel()
	<-s.exited
}

func (s *schedulerProcess) place(t *testing.T, c client.WithWatch, pod *corev1.Pod) string {
	t.Helper()
	if err := c.Create(t.Context(), pod); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), placementDeadline)
	defer cancel()
	go func() {
		select {
		case <-s.exited:
			cancel()
		case <-ctx.Done():
		}
	}()
	pods, err := c.Watch(ctx, &corev1.PodList{}, client.InNamespace(pod.Namespace), client.MatchingFields{"metadata.name": pod.Name})
	if err != nil {
		t.Fatal(err)
	}
	event, err := watchtools.UntilWithoutRetry(ctx, pods, func(e watch.Event) (bool, error) {
		p, ok := e.Object.(*corev1.Pod)
		return ok && p.Spec.NodeName != "", nil
	})
	if err != nil {
		reason := "had not bound it within " + placementDeadline.String()
		select {
		case <-s.exited:
			reason = "exited before it bound it"
		default:
		}
		s.stop()
		t.Fatalf("kube-scheduler %s (%s): %v\nits stderr:\n%s", reason, pod.Name, err, s.stderr.String())
	}
	return event.Object.(*corev1.Pod).Spec.NodeName
}

func placementSetup(t *testing.T) (namespace string, nodes []string) {
	t.Helper()
	ctx := context.WithoutCancel(t.Context())
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "placement-"}}
	if err := k8s.Create(ctx, ns); err != nil {
		t.Fatal(err)
	}
	group := client.MatchingLabels{placementLabel: ns.Name}
	t.Cleanup(func() {
		if err := k8s.DeleteAllOf(ctx, &corev1.Pod{}, client.InNamespace(ns.Name), client.GracePeriodSeconds(0)); err != nil {
			t.Errorf("remove the pods of %s: %v", ns.Name, err)
		}
		if err := k8s.DeleteAllOf(ctx, &corev1.Node{}, group); err != nil {
			t.Errorf("remove the nodes of %s: %v", ns.Name, err)
		}
		if err := k8s.Delete(ctx, ns); err != nil {
			t.Errorf("remove %s: %v", ns.Name, err)
		}
		if err := k8s.Get(ctx, client.ObjectKeyFromObject(ns), ns); err != nil {
			t.Errorf("read %s: %v", ns.Name, err)
		}
		ns.Spec.Finalizers = nil
		if err := k8s.SubResource("finalize").Update(ctx, ns); err != nil {
			t.Errorf("finalize %s: %v", ns.Name, err)
		}
		var left corev1.NodeList
		if err := k8s.List(ctx, &left, group); err != nil || len(left.Items) != 0 {
			t.Errorf("the nodes of %s that are left: %d, %v", ns.Name, len(left.Items), err)
		}
		if err := k8s.Get(ctx, client.ObjectKeyFromObject(ns), &corev1.Namespace{}); !apierrors.IsNotFound(err) {
			t.Errorf("%s is left: %v", ns.Name, err)
		}
	})
	for _, suffix := range []string{"a", "b"} {
		node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: ns.Name + "-" + suffix, Labels: map[string]string{placementLabel: ns.Name}}}
		if err := k8s.Create(ctx, node); err != nil {
			t.Fatal(err)
		}
		node.Spec.Taints = nil
		if err := k8s.Update(ctx, node); err != nil {
			t.Fatal(err)
		}
		capacity := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("8"), corev1.ResourceMemory: resource.MustParse("32Gi"), corev1.ResourcePods: resource.MustParse("110")}
		node.Status = corev1.NodeStatus{Capacity: capacity, Allocatable: capacity, Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}}
		if err := k8s.Status().Update(ctx, node); err != nil {
			t.Fatal(err)
		}
		nodes = append(nodes, node.Name)
	}
	return ns.Name, nodes
}

func placementPod(namespace, name string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name},
		Spec: corev1.PodSpec{
			NodeSelector: map[string]string{placementLabel: namespace},
			Containers: []corev1.Container{{
				Name:      "c",
				Image:     "registry.k8s.io/pause:3.10",
				Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("4Gi")}},
			}},
		},
	}
}

func TestTheStrategyInTheFileReachesKubeSchedulerWhichPlacesAPodWithAnotherUnderMostAllocatedAndApartOtherwise(t *testing.T) {
	needsEnvtest(t)
	discovered, err := discovery.NewDiscoveryClientForConfig(env.Config)
	if err != nil {
		t.Fatal(err)
	}
	info, err := discovered.ServerVersion()
	if err != nil {
		t.Fatal(err)
	}
	served, err := version.ParseSemantic(info.GitVersion)
	if err != nil {
		t.Fatal(err)
	}
	minor := fmt.Sprintf("%d.%d", served.Major(), served.Minor())
	binary, ok := schedulers(t)[minor]
	if !ok {
		t.Fatalf("the suite's API server is %s, whose minor Lodia does not run: %v", info.GitVersion, versions.Minors())
	}
	t.Logf("kube-scheduler %s against the API server %s", minor, info.GitVersion)
	user, err := env.AddUser(envtest.User{Name: "system:kube-scheduler"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	kubeconfig, err := user.KubeConfig()
	if err != nil {
		t.Fatal(err)
	}
	kubeconfigFile := writtenFile(t, "kubeconfig", kubeconfig)
	watcher, err := client.NewWithWatch(env.Config, client.Options{})
	if err != nil {
		t.Fatal(err)
	}
	strategy := func(kind lodiav1alpha1.ScoringStrategyType) lodiav1alpha1.NodeResourcesFit {
		return lodiav1alpha1.NodeResourcesFit{ScoringStrategy: lodiav1alpha1.ScoringStrategy{Type: kind, Resources: []lodiav1alpha1.ScoringResource{{Name: "cpu", Weight: 1}, {Name: "memory", Weight: 1}}}}
	}
	for _, c := range []struct {
		name     string
		fit      lodiav1alpha1.NodeResourcesFit
		together bool
	}{
		{"MostAllocated", strategy("MostAllocated"), true},
		{"LeastAllocated", strategy("LeastAllocated"), false},
		{"no strategy", lodiav1alpha1.NodeResourcesFit{}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			namespace, nodes := placementSetup(t)
			data, err := schedulerconfig.File(kubeconfigFile, c.fit)
			if err != nil {
				t.Fatal(err)
			}
			s := startScheduler(t, binary, append([]string{"--config=" + writtenFile(t, "scheduler-config.json", data), "--secure-port=0"}, leaderElection...)...)
			first := s.place(t, watcher, placementPod(namespace, "first"))
			second := s.place(t, watcher, placementPod(namespace, "second"))
			if !slices.Contains(nodes, first) || !slices.Contains(nodes, second) {
				t.Fatalf("the pods are bound to %s and %s, want two of %v", first, second, nodes)
			}
			if together := first == second; together != c.together {
				t.Errorf("the second pod is on %s beside the first's %s: %t, want %t", second, first, together, c.together)
			}
		})
	}
}
