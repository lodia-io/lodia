// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package fleet

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/controller/datastore"
	"go.lodia.io/lodia/internal/controller/health"
	"go.lodia.io/lodia/internal/controller/tenant"
	"go.lodia.io/lodia/internal/etcd/members"
	"go.lodia.io/lodia/internal/operator"
	"go.lodia.io/lodia/internal/testetcd"
)

const (
	tenantsEnv = "LODIA_FLEET_TENANTS"
	hangingEnv = "LODIA_FLEET_HANGING"
	delayEnv   = "LODIA_FLEET_DELAY"
	reportEnv  = "LODIA_FLEET_REPORT"

	nodesPerTenant = 3
	restWindow     = time.Minute
	hangWindow     = 60 * time.Second
	boundsWindow   = 30 * time.Second
	settledFor     = 5 * time.Second
	firstVersion   = "v0.0.0-fleet"
	nextVersion    = "v0.0.1-fleet"
	thirdVersion   = "v0.0.2-fleet"
	defaultWave    = 10 * time.Minute

	createRequestsPerTenant   = 160
	idleRequests              = 30
	healthPassP99             = 10 * time.Second
	liveHeap                  = 32 << 20
	liveHeapPerTenant         = 1 << 20
	updateAllTime             = 20 * time.Second
	waveRequestsPerTenant     = 45
	waveStatusWritesPerTenant = 8
	boundedRSS                = 1536 << 20
	delayedCreateTime         = 25 * time.Second
	statusWritesPerConflict   = 50

	untilAKeyIsFiveMinutesOld = "list pods"
)

var periodic = []string{health.Name, health.NodesName, datastore.SampleName, datastore.EncryptionName, members.Name, tenant.Name}

func TestMain(m *testing.M) {
	if settings := os.Getenv(operatorEnv); settings != "" {
		os.Exit(runOperator(settings))
	}
	os.Exit(m.Run())
}

type fleet struct {
	t        *testing.T
	cfg      *rest.Config
	admin    client.Client
	cache    cache.Cache
	platform *platform
	tenants  *tenantServer
	settings operatorSettings
	dir      string
	op       *operatorProcess
	size     int
	lines    []string
}

func (f *fleet) report(format string, args ...any) {
	line := fmt.Sprintf(format, args...)
	f.lines = append(f.lines, line)
	f.t.Log(line)
}

func TestFleet(t *testing.T) {
	size, hanging, delay := knobs(t)
	dir := t.TempDir()
	if keep := os.Getenv(reportEnv); keep != "" {
		dir = filepath.Dir(keep)
	}
	f := startFleet(t, dir)
	f.report("fleet of %d gateway tenants on one Gateway, %d nodes each, %.0f%% of them hanging in their phase; GOMAXPROCS %s, %s", size, nodesPerTenant, hanging*100, os.Getenv("GOMAXPROCS"), runtimeVersion())
	f.settings.Delay = delay
	f.op = startOperator(t, dir, f.cfg, f.settings)

	f.create(1, size)
	if delay > 0 {
		f.report("each request of the operator to the API server but a watch waited %s to %s before it was sent, and only the creation was measured", delay/2, delay/2+delay)
		f.write()
		return
	}
	f.rest()
	f.idleConnections()
	f.objectSize()
	f.updateOne()
	f.updateAll()
	f.batch()
	f.op.stop(t)
	f.restart()
	f.wave()
	f.hang(hanging)
	f.bound()
	f.defaultWave()
	f.write()
}

func TestASmallFleetComesToRest(t *testing.T) {
	const size = 40
	dir := t.TempDir()
	f := startFleet(t, dir)
	f.op = startOperator(t, dir, f.cfg, f.settings)
	f.createOnly(1, size)
	f.waitFor("every ControlPlane Ready, its nodes counted", time.Now(), 2*time.Minute, func(cp *lodiav1alpha1.ControlPlane) bool {
		return readyAt(cp) && cp.Status.Nodes != (lodiav1alpha1.NodesStatus{}) && ptr.Deref(cp.Status.Nodes.Total, 0) == nodesPerTenant
	})
	f.waitFor("every tenant's encryption keys followed", time.Now(), 2*time.Minute, func(cp *lodiav1alpha1.ControlPlane) bool {
		return cp.Status.Encryption.Complete != "" && cp.Status.Encryption.WaitsFor == ""
	})
	var passes map[string]float64
	for range 8 {
		before, _ := f.settle(time.Minute)
		time.Sleep(10 * time.Second)
		after, _ := f.settle(time.Minute)
		if passes = only(diff(before, after).reconciles); len(passes) == 0 {
			break
		}
	}
	f.wantNone(passes)
	f.etcdPodsAsTheirTemplates(size)
	f.atRest(untilAKeyIsFiveMinutesOld)
	f.write()
}

func (f *fleet) etcdPodsAsTheirTemplates(tenants int) {
	sets, pods := &appsv1.StatefulSetList{}, &corev1.PodList{}
	if err := errors.Join(f.admin.List(f.t.Context(), sets), f.admin.List(f.t.Context(), pods, client.MatchingLabels{lodiav1alpha1.ComponentLabel: lodiav1alpha1.EtcdComponent})); err != nil {
		f.t.Fatal(err)
	}
	if len(pods.Items) != tenants {
		f.t.Errorf("%d pods of etcd stand, want one for each of %d tenants", len(pods.Items), tenants)
	}
	for _, pod := range pods.Items {
		i := slices.IndexFunc(sets.Items, func(set appsv1.StatefulSet) bool { return metav1.IsControlledBy(&pod, &set) })
		if i < 0 {
			f.t.Errorf("Pod %s/%s is of no StatefulSet", pod.Namespace, pod.Name)
			continue
		}
		if want := sets.Items[i].Spec.Template.Annotations; !maps.Equal(pod.Annotations, want) {
			f.t.Errorf("at rest Pod %s/%s has the annotations %v, want its template's %v", pod.Namespace, pod.Name, pod.Annotations, want)
		}
	}
}

func startFleet(t *testing.T, dir string) *fleet {
	t.Helper()
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("KUBEBUILDER_ASSETS is not set; run make fleet")
	}
	logs, err := os.Create(filepath.Join(dir, "platform.log"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = logs.Close() })
	ctrl.SetLogger(logger(logs))
	cfg, admin := startManagement(t)
	grantOperator(t, admin)
	f := &fleet{t: t, cfg: cfg, admin: admin, dir: dir}
	f.tenants = startTenants(t, admin, cfg, nodesPerTenant, testetcd.Start(t, testetcd.Config{}).ClientURL)
	f.platform = startPlatform(t, cfg, admin, f.tenants, logs)
	f.cache = f.platform.mgr.GetCache()
	f.settings = operatorSettings{Tenants: f.tenants.address(), Helpers: f.tenants.pages.Addr().String(), Version: firstVersion, MaxConcurrentRollouts: operator.DefaultConfig().Fleet.MaxConcurrentRollouts}
	return f
}

func knobs(t *testing.T) (int, float64, time.Duration) {
	raw := os.Getenv(tenantsEnv)
	if raw == "" {
		t.Skip(tenantsEnv + " is not set; run make fleet")
	}
	size, err := strconv.Atoi(raw)
	if err != nil || size < 1 {
		t.Fatalf("%s is %q, want a positive number", tenantsEnv, raw)
	}
	hanging := 0.1
	if raw := os.Getenv(hangingEnv); raw != "" {
		if hanging, err = strconv.ParseFloat(raw, 64); err != nil || hanging < 0 || hanging >= 1 {
			t.Fatalf("%s is %q, want a share from 0 to below 1", hangingEnv, raw)
		}
	}
	var delay time.Duration
	if raw := os.Getenv(delayEnv); raw != "" {
		if delay, err = time.ParseDuration(raw); err != nil || delay < 0 {
			t.Fatalf("%s is %q, want a duration such as 80ms", delayEnv, raw)
		}
	}
	return size, hanging, delay
}

func runtimeVersion() string {
	return fmt.Sprintf("%d CPUs, %s %s/%s", runtime.NumCPU(), runtime.Version(), runtime.GOOS, runtime.GOARCH)
}

func (f *fleet) create(from, to int) {
	n := to - from + 1
	before, _ := f.settle(time.Minute)
	s := sample(f.op)
	start := time.Now()
	created := f.createOnly(from, to)
	times := f.waitFor("every ControlPlane Ready", start, max(10*time.Minute, time.Duration(n)*2*time.Second), readyAt)
	ready := time.Since(start)
	after, changed := f.settle(10 * time.Minute)
	took := changed.Sub(start)
	peak, _, busiest := s.end()
	d := diff(before, after)
	f.report("create %d tenants: created in %s, all Ready %s after the first; each Ready after the start: %s; peak %s",
		n, created.Round(time.Second), ready.Round(time.Second), quantiles(since(times, from)), peak)
	f.report("the creation, from the first ControlPlane until the fleet settled %s after it: requests %d, %.1f a tenant: %s",
		took.Round(time.Second), total(d.requests), float64(total(d.requests))/float64(n), counts(d.requests, 0))
	f.report("the creation: passes %s; status writes %d, %.1f a tenant, %.1f/s, at most %d in a second; the status writes that conflicted: %s",
		counts(d.reconciles, 0), d.requests[statusWrites], float64(d.requests[statusWrites])/float64(n), float64(d.requests[statusWrites])/took.Seconds(), busiest, counts(d.conflicts, 0))
	if f.settings.Delay > 0 {
		if ready > delayedCreateTime {
			f.t.Errorf("with a delay the last tenant was Ready %s after the start, want at most %s, the bound for 40 tenants at 80ms: passes wait for one another", ready.Round(time.Second), delayedCreateTime)
		}
		if refused := total(d.conflicts); refused*statusWritesPerConflict > d.requests[statusWrites] {
			f.t.Errorf("with a delay the API server refused %d of %d status writes, want at most one in %d: %s", refused, d.requests[statusWrites], statusWritesPerConflict, counts(d.conflicts, 0))
		}
		return
	}
	if most := int64(createRequestsPerTenant * n); total(d.requests) > most {
		f.t.Errorf("the creation took %d requests, want at most %d, %d a tenant: %s", total(d.requests), most, createRequestsPerTenant, counts(d.requests, 0))
	}
}

func since(times map[string]time.Duration, from int) []time.Duration {
	var out []time.Duration
	for ns, d := range times {
		if i, _ := strconv.Atoi(strings.TrimPrefix(ns, "fleet-")); i >= from {
			out = append(out, d)
		}
	}
	return out
}

func (f *fleet) createOnly(from, to int) time.Duration {
	start := time.Now()
	indices := make(chan int)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var failed error
	for range 16 {
		wg.Go(func() {
			for i := range indices {
				ns := namespaceOf(i)
				f.tenants.add(ns)
				err := f.admin.Create(f.t.Context(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}})
				if err == nil {
					err = f.admin.Create(f.t.Context(), controlPlane(i))
				}
				if err != nil {
					mu.Lock()
					failed = err
					mu.Unlock()
				}
			}
		})
	}
	for i := from; i <= to; i++ {
		indices <- i
	}
	close(indices)
	wg.Wait()
	if failed != nil {
		f.t.Fatal(failed)
	}
	f.size = to
	return time.Since(start)
}

func (f *fleet) list() []lodiav1alpha1.ControlPlane {
	list := &lodiav1alpha1.ControlPlaneList{}
	if err := f.cache.List(f.t.Context(), list); err != nil {
		f.t.Fatal(err)
	}
	return list.Items
}

func readyAt(cp *lodiav1alpha1.ControlPlane) bool {
	c := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionReady)
	return c != nil && c.Status == metav1.ConditionTrue && c.ObservedGeneration == cp.Generation
}

func (f *fleet) waitReady(start time.Time, timeout time.Duration) {
	f.t.Helper()
	f.waitFor("every ControlPlane Ready", start, timeout, readyAt)
}

func (f *fleet) waitFor(what string, start time.Time, timeout time.Duration, done func(*lodiav1alpha1.ControlPlane) bool) map[string]time.Duration {
	f.t.Helper()
	deadline, said := start.Add(timeout), time.Now()
	seen := map[string]time.Duration{}
	for {
		items := f.list()
		waiting := map[string]int{}
		for i := range items {
			if !done(&items[i]) {
				waiting[waitsFor(&items[i])]++
			} else if _, ok := seen[items[i].Namespace]; !ok {
				seen[items[i].Namespace] = time.Since(start)
			}
		}
		if len(items) == f.size && len(waiting) == 0 {
			return seen
		}
		if time.Since(said) > 30*time.Second {
			said = time.Now()
			f.t.Logf("waiting for %s, %s in: %d of %d ControlPlanes wait: %s", what, time.Since(start).Round(time.Second), total(intCounts(waiting)), f.size, counts(intCounts(waiting), 0))
		}
		if time.Now().After(deadline) {
			f.t.Fatalf("not %s within %s: %s", what, timeout, counts(intCounts(waiting), 0))
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func intCounts(m map[string]int) map[string]int64 {
	out := make(map[string]int64, len(m))
	for k, v := range m {
		out[k] = int64(v)
	}
	return out
}

func waitsFor(cp *lodiav1alpha1.ControlPlane) string {
	c := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionReady)
	if c == nil {
		return "no Ready"
	}
	reason := c.Reason
	if first, _, ok := strings.Cut(c.Message, ":"); ok && c.Status != metav1.ConditionTrue {
		reason = first + " " + reason
	}
	keys := cp.Status.Encryption
	return fmt.Sprintf("Ready %s %s at %d of %d, encryption keys complete %t and waiting for %q", c.Status, reason, c.ObservedGeneration, cp.Generation, keys.Complete != "", keys.WaitsFor)
}

func (f *fleet) settle(timeout time.Duration) (operatorStats, time.Time) {
	f.t.Helper()
	deadline := time.Now().Add(timeout)
	var last operatorStats
	var changed time.Time
	for {
		s, err := f.op.read(f.t.Context())
		if err != nil {
			f.t.Fatal(err)
		}
		if why := busy(last, s); !changed.IsZero() && why == "" {
			if time.Since(changed) >= settledFor {
				return s, changed
			}
		} else {
			if time.Now().After(deadline) {
				f.t.Fatalf("the operator did not settle within %s: %s", timeout, why)
			}
			last, changed = s, time.Now()
		}
		time.Sleep(time.Second)
	}
}

func busy(a, b operatorStats) string {
	writes := map[string]int64{}
	for k, v := range b.Requests {
		if verb, _, _ := strings.Cut(k, " "); slices.Contains([]string{"create", "update", "patch", "delete"}, verb) && v != a.Requests[k] {
			writes[k] = v - a.Requests[k]
		}
	}
	queued := map[string]float64{}
	for name, n := range b.Depth {
		if n > 0 && !slices.Contains(periodic, name) {
			queued[name] = n
		}
	}
	if len(writes) == 0 && len(queued) == 0 {
		return ""
	}
	return fmt.Sprintf("writes %s; queued %s", counts(writes, 0), counts(queued, 0))
}

func (f *fleet) rest() {
	f.waitFor("every tenant's own copies of the CAs looked at, and its encryption key in use, five minutes after they were made", time.Now(), 10*time.Minute, func(cp *lodiav1alpha1.ControlPlane) bool {
		return cp.Status.Addons != nil && cp.Status.Addons.TrustTime != nil && cp.Status.Encryption.Rewritten != ""
	})
	f.settle(10 * time.Minute)
	f.atRest("")
}

func (f *fleet) atRest(besides string) {
	before, err := f.op.read(f.t.Context())
	if err != nil {
		f.t.Fatal(err)
	}
	f.tenants.record.reset()
	s := sample(f.op)
	time.Sleep(restWindow)
	peak, last, _ := s.end()
	after, err := f.op.read(f.t.Context())
	if err != nil {
		f.t.Fatal(err)
	}
	intervals, asked := f.tenants.record.take()
	d := diff(before, after)
	secrets := float64(d.requests["get secrets"]) / restWindow.Seconds()
	f.report("at rest, %d tenants, over %s: %.1f requests/s to the API server: %s", f.size, restWindow, float64(total(d.requests))/restWindow.Seconds(), counts(d.requests, restWindow))
	f.report("at rest: uncached Secret reads %.1f/s, %.2f per tenant per 5 s; status writes %.2f/s",
		secrets, secrets*5/float64(f.size), float64(d.requests[statusWrites])/restWindow.Seconds())
	if n := d.requests["get secrets"]; n > 0 {
		f.t.Errorf("at rest the operator sent %d reads of Secrets in %s, want none: Tenant, health, health-nodes and the etcd sampler read them from memory", n, restWindow)
	}
	if n := d.requests[statusWrites]; n > 0 {
		f.t.Errorf("at rest the operator wrote a status %d times in %s, want never", n, restWindow)
	}
	delete(d.requests, besides)
	if n := total(d.requests); n > idleRequests {
		f.t.Errorf("at rest the operator sent %d requests in %s, want at most %d for the watches that it opens again, however many tenants it has: %s", n, restWindow, idleRequests, counts(d.requests, restWindow))
	}
	f.healthWithin("at rest", intervals[kindProbe+"/"+classHonest])
	if most := uint64(liveHeap + f.size*liveHeapPerTenant); last.HeapLive > most {
		f.t.Errorf("at rest the operator holds %s of live heap, want at most %s: %s, and %s a tenant", mib(last.HeapLive), mib(most), mib(liveHeap), mib(liveHeapPerTenant))
	}
	f.wantNone(only(d.reconciles))
	f.report("at rest: passes %s; errors %s; the status writes that conflicted: %s", counts(d.reconciles, restWindow), counts(d.errors, 0), counts(d.conflicts, 0))
	f.report("at rest: health passes a tenant every %s; health-nodes every %s", quantiles(intervals[kindProbe+"/"+classHonest]), quantiles(intervals[kindNodeLeases+"/"+classHonest]))
	f.report("at rest: what the etcds of %d tenants were asked in %s, each but the page on a connection of its own: %s", f.size, restWindow, counts(asked, 0))
	f.report("at rest: memory at the end %s; peak %s; %s a tenant by RSS, %s by heap in use", last, peak, kib(last.RSS, f.size), kib(last.HeapInuse, f.size))
}

func (f *fleet) wantNone(passes map[string]float64) {
	f.t.Helper()
	if len(passes) > 0 {
		f.t.Errorf("%d tenants at rest still have passes: %s; have the stand-ins answer what the reconciler waits for, or name it in periodic if it comes back by design", f.size, counts(passes, 0))
	}
}

func (f *fleet) healthWithin(step string, intervals []time.Duration) {
	f.t.Helper()
	switch {
	case len(intervals) == 0:
		f.t.Errorf("%s no pass of Health over an honest tenant was seen", step)
	case quantile(intervals, 0.99) > healthPassP99:
		f.t.Errorf("%s Health passes an honest tenant every %s at the p99, want at most %s", step, quantile(intervals, 0.99).Round(10*time.Millisecond), healthPassP99)
	}
}

func (f *fleet) idleConnections() {
	type reading struct {
		held       uint64
		rss        uint64
		cpu        float64
		handshakes int64
		idle       int
		by         map[string]int64
	}
	measure := func() reading {
		var r reading
		start, err := f.op.read(f.t.Context())
		if err != nil {
			f.t.Fatal(err)
		}
		shook := f.tenants.handshakes.Load()
		var idle []int
		for range 3 {
			time.Sleep(5 * time.Second)
			r.by = f.tenants.idle()
			idle = append(idle, int(total(r.by)))
			var s operatorStats
			if err := f.op.get(f.t.Context(), "/stats?gc", &s); err != nil {
				f.t.Fatal(err)
			}
			rss, err := f.op.rss(f.t.Context())
			if err != nil {
				f.t.Fatal(err)
			}
			r.held, r.rss = r.held+(s.HeapAlloc+s.Stacks)/3, r.rss+rss/3
		}
		end, err := f.op.read(f.t.Context())
		if err != nil {
			f.t.Fatal(err)
		}
		slices.Sort(idle)
		r.cpu, r.handshakes, r.idle = (end.CPU-start.CPU)/15, (f.tenants.handshakes.Load()-shook)/15, idle[1]
		return r
	}
	f.settle(5 * time.Minute)
	kept := measure()
	f.tenants.closing.Store(true)
	time.Sleep(2 * settledFor)
	closed := measure()
	f.tenants.closing.Store(false)
	conns := float64(kept.idle - closed.idle)
	f.report("idle connections by the client that last used them: kept alive %s; closing %s", counts(kept.by, 0), counts(closed.by, 0))
	f.report("idle connections: kept alive, the tenants hold %d idle, see %d handshakes/s, and the operator holds %s of live heap and stacks, %s RSS, spending %.2f CPU; with every answer closing its connection %d idle, %d handshakes/s, %s, %s, %.2f CPU",
		kept.idle, kept.handshakes, mib(kept.held), mib(kept.rss), kept.cpu, closed.idle, closed.handshakes, mib(closed.held), mib(closed.rss), closed.cpu)
	f.report("idle connections: %.0f KiB of live heap and stacks and %.0f KiB of RSS for each idle connection; %.2f ms of CPU for each handshake more",
		(float64(kept.held)-float64(closed.held))/conns/1024, (float64(kept.rss)-float64(closed.rss))/conns/1024, (closed.cpu-kept.cpu)*1000/float64(closed.handshakes-kept.handshakes))
}

func kib(b uint64, tenants int) string {
	return fmt.Sprintf("%.0f KiB", float64(b)/1024/float64(tenants))
}

func (f *fleet) objectSize() {
	var whole, status, managed []int
	for i := 1; i <= min(f.size, 20); i++ {
		u := &unstructured.Unstructured{}
		u.SetGroupVersionKind(lodiav1alpha1.GroupVersion.WithKind("ControlPlane"))
		if err := f.admin.Get(f.t.Context(), types.NamespacedName{Namespace: namespaceOf(i), Name: controlPlaneName}, u); err != nil {
			f.t.Fatal(err)
		}
		size := func(v any) int {
			out, err := json.Marshal(v)
			if err != nil {
				f.t.Fatal(err)
			}
			return len(out)
		}
		whole, status, managed = append(whole, size(u.Object)), append(status, size(u.Object["status"])), append(managed, size(u.GetManagedFields()))
	}
	median := func(xs []int) int { slices.Sort(xs); return xs[len(xs)/2] }
	f.report("a ControlPlane at rest: %d bytes of JSON (most %d), of which status %d and managedFields %d", median(whole), slices.Max(whole), median(status), median(managed))
}

func (f *fleet) updateOne() {
	ns := namespaceOf(1)
	base, _ := f.settle(5 * time.Minute)
	if err := f.op.get(f.t.Context(), "/track?namespace="+ns, nil); err != nil {
		f.t.Fatal(err)
	}
	time.Sleep(settledFor)
	quiet, err := f.op.read(f.t.Context())
	if err != nil {
		f.t.Fatal(err)
	}
	background := diff(base, quiet)
	f.label(1, "one")
	after, _ := f.settle(time.Minute)
	d := diff(quiet, after)
	f.report("one ControlPlane updated (a label): passes %s (beside the fleet's %s in as long before it); its namespace's requests in the %s it took to settle: %s; the status writes that conflicted: %s",
		counts(only(d.reconciles), 0), counts(only(background.reconciles), 0), after.at.Sub(quiet.at).Round(time.Second), counts(d.tracked, 0), counts(d.conflicts, 0))
}

func only(m map[string]float64) map[string]float64 {
	out := map[string]float64{}
	for k, v := range m {
		if !slices.Contains(periodic, k) {
			out[k] = v
		}
	}
	return out
}

func (f *fleet) label(i int, value string) {
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Namespace: namespaceOf(i), Name: controlPlaneName}}
	patch := []byte(`{"metadata":{"labels":{"fleet.test/touched":"` + value + `"}}}`)
	if err := f.admin.Patch(f.t.Context(), cp, client.RawPatch(types.MergePatchType, patch)); err != nil {
		f.t.Fatal(err)
	}
}

func (f *fleet) updateAll() {
	before, _ := f.settle(5 * time.Minute)
	s := sample(f.op)
	start := time.Now()
	f.each(1, f.size, func(i int) { f.label(i, "all") })
	after, changed := f.settle(10 * time.Minute)
	took := changed.Sub(start)
	peak, _, _ := s.end()
	d := diff(before, after)
	f.report("every ControlPlane updated at once: settled in %s; passes %s; requests %d over %s: %s; the status writes that conflicted: %s; peak %s",
		took.Round(time.Second), counts(only(d.reconciles), 0), total(d.requests), after.at.Sub(before.at).Round(time.Second), counts(d.requests, 0), counts(d.conflicts, 0), peak)
	if n := total(d.requests); n > idleRequests {
		f.t.Errorf("an update of every ControlPlane that changes nothing took %d requests, want at most %d: %s", n, idleRequests, counts(d.requests, 0))
	}
	if took > updateAllTime {
		f.t.Errorf("an update of every ControlPlane settled in %s, want at most %s", took.Round(time.Second), updateAllTime)
	}
}

func (f *fleet) each(from, to int, do func(int)) {
	indices := make(chan int)
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			for i := range indices {
				do(i)
			}
		})
	}
	for i := from; i <= to; i++ {
		indices <- i
	}
	close(indices)
	wg.Wait()
}

func (f *fleet) batch() {
	f.settle(5 * time.Minute)
	n := max(5, f.size/20)
	routes := &gatewayv1.TLSRouteList{}
	if err := f.admin.List(f.t.Context(), routes); err != nil {
		f.t.Fatal(err)
	}
	start := time.Now()
	from := f.size + 1
	f.createOnly(from, f.size+n)
	accepted := f.waitFor("every route Accepted", start, 10*time.Minute, func(cp *lodiav1alpha1.ControlPlane) bool {
		return meta.IsStatusConditionTrue(cp.Status.Conditions, lodiav1alpha1.ConditionRoutesReady)
	})
	ready := f.waitFor("every ControlPlane Ready", start, 10*time.Minute, readyAt)
	f.report("a batch of %d gateway tenants beside %d routes: RoutesReady after the batch's start %s; Ready %s", n, len(routes.Items), quantiles(since(accepted, from)), quantiles(since(ready, from)))
}

func (f *fleet) restart() {
	s := f.start(f.settings)
	f.waitReady(f.op.started, 10*time.Minute)
	after, changed := f.settle(30 * time.Minute)
	took := changed.Sub(f.op.started)
	peak, last, _ := s.end()
	f.report("a restart over %d tenants: settled in %s; passes %s; requests %d over %s: %s", f.size, took.Round(time.Second), counts(after.Reconciles, 0), total(after.Requests),
		after.at.Sub(f.op.started).Round(time.Second), counts(after.Requests, 0))
	f.report("a restart: the status writes that conflicted: %s; peak %s; after it %s", counts(after.Conflicts, 0), peak, last)
}

func (f *fleet) start(settings operatorSettings) *sampler {
	f.op = startOperator(f.t, f.dir, f.cfg, settings)
	return sample(f.op)
}

func (f *fleet) wave() {
	f.op.stop(f.t)
	settings := f.settings
	settings.Version, settings.MaxConcurrentRollouts = nextVersion, f.size
	s := f.start(settings)
	revision, err := operator.Inputs{Config: operator.DefaultConfig(), Version: nextVersion, SignerImage: "registry.example/lodia-signer:fleet", ExecImage: "registry.example/lodia-exec:fleet",
		EtcdHelperImage: helperImage, OperatorNamespace: operatorNamespace}.Revision()
	if err != nil {
		f.t.Fatal(err)
	}
	f.waitFor("every tenant on the next revision", f.op.started, 30*time.Minute, func(cp *lodiav1alpha1.ControlPlane) bool { return rolled(cp, revision) && readyAt(cp) })
	rolledIn := time.Since(f.op.started)
	f.waitFor("every slot free", f.op.started, 30*time.Minute, func(cp *lodiav1alpha1.ControlPlane) bool {
		return readyAt(cp) && (cp.Status.Maintenance == nil || cp.Status.Maintenance.SlotAcquireTime == nil)
	})
	freed := time.Since(f.op.started) - rolledIn
	after, changed := f.settle(30 * time.Minute)
	took := max(changed.Sub(f.op.started), rolledIn+freed)
	peak, _, busiest := s.end()
	f.report("a wave over %d tenants with %d slots: every tenant on the new revision and Ready in %s, settled in %s; status writes %d, %.1f/s, at most %d in a second",
		f.size, f.size, rolledIn.Round(time.Second), took.Round(time.Second), after.Requests[statusWrites], float64(after.Requests[statusWrites])/took.Seconds(), busiest)
	f.report("a wave: passes %s; requests %d: %s; the status writes that conflicted: %s; peak %s", counts(after.Reconciles, 0), total(after.Requests), counts(after.Requests, 0), counts(after.Conflicts, 0), peak)
	if most := int64(waveRequestsPerTenant * f.size); total(after.Requests) > most {
		f.t.Errorf("a wave sent %d requests, want at most %d, %d a tenant: %s", total(after.Requests), most, waveRequestsPerTenant, counts(after.Requests, 0))
	}
	if most := int64(waveStatusWritesPerTenant * f.size); after.Requests[statusWrites] > most {
		f.t.Errorf("a wave wrote a status %d times, want at most %d, %d a tenant", after.Requests[statusWrites], most, waveStatusWritesPerTenant)
	}
}

func rolled(cp *lodiav1alpha1.ControlPlane, revision string) bool {
	s := cp.Status
	return s.Target != nil && s.Target.OperatorRevision == revision && s.OperatorRevision == revision
}

func (f *fleet) pick(n int) []int {
	var out []int
	for k := range n {
		out = append(out, 1+k*f.size/n)
	}
	return out
}

func (f *fleet) hang(share float64) {
	n := int(math.Round(share * float64(f.size)))
	if n == 0 {
		return
	}
	f.settle(5 * time.Minute)
	picked := f.pick(n)
	for _, i := range picked {
		classes.Store(namespaceOf(i), classHanging)
		f.tenants.tenant(namespaceOf(i)).hanging.Store(true)
	}
	before, err := f.op.read(f.t.Context())
	if err != nil {
		f.t.Fatal(err)
	}
	f.tenants.record.reset()
	s := sample(f.op)
	time.Sleep(hangWindow)
	peak, _, _ := s.end()
	after, err := f.op.read(f.t.Context())
	if err != nil {
		f.t.Fatal(err)
	}
	intervals, _ := f.tenants.record.take()
	for _, i := range picked {
		f.tenants.tenant(namespaceOf(i)).hanging.Store(false)
		classes.Delete(namespaceOf(i))
	}
	d := diff(before, after)
	f.report("%d of %d tenants hanging, over %s: health passes an honest tenant every %s; health-nodes every %s; passes %s; peak %s",
		n, f.size, hangWindow, quantiles(intervals[kindProbe+"/"+classHonest]), quantiles(intervals[kindNodeLeases+"/"+classHonest]), counts(d.reconciles, hangWindow), peak)
	f.healthWithin("beside hanging tenants", intervals[kindProbe+"/"+classHonest])
	f.waitReady(time.Now(), 10*time.Minute)
}

func (f *fleet) bound() {
	n := max(1, min(100, f.size/10))
	f.settle(5 * time.Minute)
	picked := f.pick(n)
	for _, i := range picked {
		classes.Store(namespaceOf(i), classBounded)
		f.tenants.tenant(namespaceOf(i)).bounded.Store(true)
	}
	f.tenants.record.reset()
	s := sample(f.op)
	time.Sleep(boundsWindow)
	peak, last, _ := s.end()
	intervals, _ := f.tenants.record.take()
	for _, i := range picked {
		f.tenants.tenant(namespaceOf(i)).bounded.Store(false)
		classes.Delete(namespaceOf(i))
	}
	f.report("%d of %d tenants answering at Health's bounds, over %s: peak %s; at the end %s; health-nodes passes an honest tenant every %s, a bounded one every %s",
		n, f.size, boundsWindow, peak, last, quantiles(intervals[kindNodeLeases+"/"+classHonest]), quantiles(intervals[kindNodeLeases+"/"+classBounded]))
	if peak.RSS > boundedRSS {
		f.t.Errorf("at Health's bounds the operator's RSS peaked at %s, want at most %s", mib(peak.RSS), mib(boundedRSS))
	}
}

func (f *fleet) defaultWave() {
	f.op.stop(f.t)
	settings := f.settings
	settings.Version = thirdVersion
	s := f.start(settings)
	revision, err := operator.Inputs{Config: operator.DefaultConfig(), Version: thirdVersion, SignerImage: "registry.example/lodia-signer:fleet", ExecImage: "registry.example/lodia-exec:fleet",
		EtcdHelperImage: helperImage, OperatorNamespace: operatorNamespace}.Revision()
	if err != nil {
		f.t.Fatal(err)
	}
	granted := func() (int, int) {
		g, waiting := 0, 0
		for _, cp := range f.list() {
			switch {
			case cp.Status.Target != nil && cp.Status.Target.OperatorRevision == revision:
				g++
			case cp.Status.Target != nil && cp.Status.Target.ScheduleTime != nil:
				waiting++
			}
		}
		return g, waiting
	}
	time.Sleep(time.Minute)
	from, err := f.op.read(f.t.Context())
	if err != nil {
		f.t.Fatal(err)
	}
	before, _ := granted()
	time.Sleep(defaultWave - time.Minute)
	to, err := f.op.read(f.t.Context())
	if err != nil {
		f.t.Fatal(err)
	}
	after, waiting := granted()
	peak, _, _ := s.end()
	window := to.at.Sub(from.at)
	d := diff(from, to)
	f.report("a wave at the default %d slots, from its second minute to its %s: %.1f tenants granted a minute, %d granted and %d queued at the end; passes %s; requests %.1f/s: %s; the status writes that conflicted: %s; peak %s",
		settings.MaxConcurrentRollouts, defaultWave, float64(after-before)/window.Minutes(), after, waiting, counts(only(d.reconciles), window), float64(total(d.requests))/window.Seconds(), counts(d.requests, window), counts(d.conflicts, 0), peak)
}

func (f *fleet) write() {
	if path := os.Getenv(reportEnv); path != "" {
		if err := os.WriteFile(path, []byte(strings.Join(f.lines, "\n")+"\n"), 0o600); err != nil {
			f.t.Error(err)
		}
	}
	if n := f.tenants.unexpected.Load(); n > 0 {
		f.t.Errorf("the stand-in tenants answered %d requests they do not serve; the operator's log is in %s", n, f.dir)
	}
}
