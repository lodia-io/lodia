// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package health

import (
	"cmp"
	"context"
	"errors"
	"hash/fnv"
	"io"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/version"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/clock"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/faillog"
	"go.lodia.io/lodia/internal/jsonscan"
	"go.lodia.io/lodia/internal/statuswrite"
	"go.lodia.io/lodia/internal/tenantclient"
	"go.lodia.io/lodia/internal/wake"
)

const (
	NodesName         = "health-nodes"
	NodesFieldManager = "lodia/" + NodesName

	// Nodes are large objects, and the set that the hold counts changes slowly.
	nodesEvery = 30 * time.Second

	// The lists go one after the other, so that a pass holds one answer at a time.
	nodesReads = 1

	leasePage = 500
	// A Node is larger than a Lease.
	nodePage = 100

	unknownGrace = 5 * time.Minute

	// The schema's bound of status.nodes.oldestKubeletVersion.
	maxKubeletVersion = 64

	// The raw bytes of a continue token.
	// An invalid one is decoded to three, and the next request's query escapes each of those as three: 36,883 bytes of query at the bound.
	maxContinue = 4096
)

// NodesReconciler has a queue of its own, so that a public endpoint that does not answer, which holds a worker of Reconciler for Timeout, delays no sample
// (docs/decisions/controller-manager-hold.md).
type NodesReconciler struct {
	client.Client
	// Reader reads past the cache.
	Reader client.Reader
	Record *consistency.Record
	// Secrets reads copies (internal/secretcache), since the cache drops the data.
	Secrets         client.Reader
	Events          events.EventRecorder
	Period, Timeout time.Duration
	// A tenant with more than MaxNodes Nodes, or node Leases, is not counted.
	MaxNodes    int
	SilentAfter time.Duration
	// NodeLeaseFailureFraction is in thousandths.
	NodeLeaseFailureFraction int
	ReleaseAfter             time.Duration
	Clock                    clock.PassiveClock
	SampleLag                prometheus.Histogram
	// DialContext is for tests, as Reconciler's is.
	DialContext func(ctx context.Context, network, address string) (net.Conn, error)

	mu      sync.Mutex
	samples map[types.NamespacedName]*sampling
	clients *tenantclient.Clients
	// counts is for Counts: a pass writes its sampling without mu.
	counts map[types.NamespacedName]nodeCount
	// logs is of the passes that end before their sampling.
	logs faillog.Logs
}

type nodeCount struct {
	uid             types.UID
	silent, counted int
}

// sampling is what the passes of one control plane remember, and nobody else touches.
// All that comes from the tenant is bounded in number and in bytes, since its administrator can have any server answer (docs/review-checklist.md, item 10).
type sampling struct {
	uid    types.UID
	leases map[string]renewal
	nodes  []node
	// nodesStop and leasesStop say why the last list that did not fail ended early, if it did.
	nodesStop, leasesStop string
	listedAt              time.Time
	// unlisted is why the last list of the Nodes failed, if it did.
	unlisted error
	// restarted is when the clock of the node Leases last started.
	restarted time.Time
	// below is when a held pass first found too few nodes silent for the hold, once the clock had run SilentAfter: before that no node can be silent.
	// Enough silent nodes, a restart of the clock or a failed read of a Secret make it zero again, and the release does not.
	below time.Time
	// leader is of the controller manager's Lease.
	leader renewal
	// due is zero before the first pass.
	due time.Time
	// count is nil where this pass counted nothing, or no node can be silent yet.
	count *nodeCount
	// ranOut says that a read of this pass ran into its Timeout.
	ranOut bool
	// listsEnd is when the one Timeout that the lists of this pass share runs out.
	listsEnd time.Time
	log      faillog.Log
}

// restart is for a pass without a list of the Leases, and while the last list of them or of the Nodes stopped at its bound.
// Where the list failed, the kubelets could not renew them, either.
func (s *sampling) restart() {
	s.leases, s.below = nil, time.Time{}
}

func (s *sampling) stopped() string {
	return cmp.Or(s.leasesStop, s.nodesStop)
}

func (s *sampling) observe(leases []leaseVersion, now time.Time) {
	if s.leases == nil {
		s.restarted = now
	}
	s.leases = seen(s.leases, leases, now)
}

type node struct {
	name    string
	ready   corev1.ConditionStatus
	since   time.Time
	kubelet string
	// leaving holds for a node that is cordoned or being deleted: what removes a machine by order marks it so first
	// (docs/decisions/controller-manager-hold.md).
	leaving bool
}

func (r *NodesReconciler) SetupWithManager(mgr ctrl.Manager, workers int) error {
	r.Events = mgr.GetEventRecorder("lodia.io/" + NodesName)
	return ctrl.NewControllerManagedBy(mgr).
		Named(NodesName).
		WithOptions(controller.Options{MaxConcurrentReconciles: workers, ReconciliationTimeout: time.Minute, RateLimiter: consistency.BackOff()}).
		For(&lodiav1alpha1.ControlPlane{}, builder.WithPredicates(nodesWatch)).
		Complete(r)
}

var nodesWatch = wake.On(nodesPassReads, nodesPassWakes)

func nodesPassReads(cp *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	c := wake.Copy(cp)
	if k := cp.Status.Kubernetes; k != nil {
		c.Status.Kubernetes = &lodiav1alpha1.KubernetesStatus{Version: k.Version}
	}
	c.Status.Conditions = wake.Conditions(cp, map[string]wake.Part{lodiav1alpha1.ConditionAccessReady: wake.Status})
	return c
}

// nodesPassWakes leaves status.kubernetes.version to the next pass, due within the Period.
func nodesPassWakes(c *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	wake.Clear(c)
	c.Status.Kubernetes = nil
	c.Status.Conditions = wake.Conditions(c, map[string]wake.Part{lodiav1alpha1.ConditionAccessReady: wake.True})
	return c
}

// +kubebuilder:rbac:groups=lodia.io,resources=controlplanes,verbs=get;list;watch
// +kubebuilder:rbac:groups=lodia.io,resources=controlplanes/status,verbs=patch
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=pods,verbs=list
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

func (r *NodesReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	now := r.Clock.Now()
	// No path returns an error, as again says.
	unread := func() (ctrl.Result, error) {
		r.unread(req.NamespacedName)
		result, _ := r.again(now, false)
		return result, nil
	}
	log := r.logs.Of(req.NamespacedName)
	ctx, begins, err := r.Record.Begin(ctx, req.NamespacedName)
	log.Error(ctx, now, "begin the pass", err)
	if err != nil {
		return unread()
	}
	if !begins {
		return ctrl.Result{RequeueAfter: consistency.Stale}, nil
	}
	stored := &lodiav1alpha1.ControlPlane{}
	err = r.Get(ctx, req.NamespacedName, stored)
	log.Error(ctx, now, "read the ControlPlane", client.IgnoreNotFound(err))
	if err != nil {
		if apierrors.IsNotFound(err) {
			r.forget(req.NamespacedName)
			return ctrl.Result{}, nil
		}
		return unread()
	}
	cp := nodesPassReads(stored)
	if !cp.DeletionTimestamp.IsZero() || ptr.Deref(cp.Spec.Paused, false) {
		r.forget(req.NamespacedName)
		return ctrl.Result{}, nil
	}
	s := r.sampling(req.NamespacedName, cp.UID)
	if !s.due.IsZero() && r.SampleLag != nil {
		r.SampleLag.Observe(max(now.Sub(s.due), 0).Seconds())
	}
	s.count, s.ranOut = nil, false
	sampleErr := r.sample(ctx, cp, stored, s, now)
	r.publish(req.NamespacedName, s)
	result, due := r.again(now, s.ranOut)
	s.due = due
	consistency.ComeBack(&result, &sampleErr)
	s.log.Error(ctx, now, "sample the tenant's nodes", sampleErr)
	return result, nil
}

// again also returns when the next pass is due.
// For an error the pass would come back by the back-off, and for a RequeueAfter that is not positive not at all
// (https://github.com/kubernetes-sigs/controller-runtime/blob/v0.25.2/pkg/internal/controller/controller.go#L498-L516).
func (r *NodesReconciler) again(now time.Time, ranOut bool) (ctrl.Result, time.Time) {
	end := r.Clock.Now()
	after := max(r.Period-end.Sub(now), time.Second)
	// Counted from the end of the pass, so that a tenant that does not answer holds a worker for one Timeout in every Timeout and Period.
	if ranOut {
		after = r.Period
	}
	return ctrl.Result{RequeueAfter: after}, end.Add(after)
}

// within bounds a read by Timeout, and until by end. The cancel of either notes whether that ran out.
func (r *NodesReconciler) within(ctx context.Context, s *sampling) (context.Context, context.CancelFunc) {
	return s.until(ctx, time.Now().Add(r.Timeout))
}

func (s *sampling) until(ctx context.Context, end time.Time) (context.Context, context.CancelFunc) {
	bounded, cancel := context.WithDeadline(ctx, end)
	return bounded, func() {
		if errors.Is(bounded.Err(), context.DeadlineExceeded) {
			s.ranOut = true
		}
		cancel()
	}
}

func (r *NodesReconciler) sample(ctx context.Context, cp, stored *lodiav1alpha1.ControlPlane, s *sampling, now time.Time) error {
	kubeconfig, waiting, err := lodiaKubeconfig(ctx, r.Secrets, r.Reader, cp)
	if err != nil {
		// A failed read of a management Secret says nothing about the kubelets, so the clock runs on, and only the count towards the release starts again.
		s.below = time.Time{}
		return err
	}
	if waiting != "" {
		s.restart()
		return r.report(ctx, stored, s.status(cp), nil, held(cp, lodiav1alpha1.ReasonWaitingForAccess, waiting))
	}
	tenant, err := r.tenant(client.ObjectKeyFromObject(cp), kubeconfig)
	if err != nil {
		s.restart()
		return err
	}
	return r.holdOrRelease(ctx, cp, stored, tenant, s, now)
}

func (r *NodesReconciler) list(ctx context.Context, tenant *tenant, s *sampling, now time.Time) ([]leaseVersion, error) {
	s.listsEnd = time.Now().Add(r.Timeout)
	listing, cancel := s.until(ctx, s.listsEnd)
	defer cancel()
	leases, leaseStop, leaseErr := r.listLeases(listing, tenant)
	if s.listedAt.IsZero() || now.Sub(s.listedAt) >= nodesEvery {
		r.refreshNodes(listing, tenant, s, now)
	}
	if leaseErr != nil {
		return nil, leaseErr
	}
	s.leasesStop = leaseStop
	return leases, nil
}

// listNodesAgain has what the lists before it left of their Timeout.
func (r *NodesReconciler) listNodesAgain(ctx context.Context, tenant *tenant, s *sampling, now time.Time) bool {
	listing, cancel := s.until(ctx, s.listsEnd)
	defer cancel()
	return r.refreshNodes(listing, tenant, s, now)
}

func (r *NodesReconciler) refreshNodes(ctx context.Context, tenant *tenant, s *sampling, now time.Time) bool {
	nodes, stop, err := r.listNodes(ctx, tenant)
	s.unlisted = err
	s.log.Info(ctx, now, "list the tenant's Nodes", err)
	if err != nil {
		return false
	}
	// A count of this pass was of the last list.
	s.nodes, s.nodesStop, s.listedAt, s.count = nodes, stop, now, nil
	return true
}

func (r *NodesReconciler) listLeases(ctx context.Context, tenant *tenant) ([]leaseVersion, string, error) {
	leases, end, err := listPages(ctx, leasePage, r.MaxNodes, func(ctx context.Context, options metav1.ListOptions) ([]leaseVersion, string, listEnd, error) {
		page, err := tenant.leasePage(ctx, options)
		if page == nil {
			return nil, "", listEnded, err
		}
		end := listEnded
		if page.Items.Over {
			end = pageTooLong
		}
		return leaseVersions(page.Items.Items), page.Metadata.Continue, end, err
	})
	stop, err := r.stop("Leases of "+corev1.NamespaceNodeLease, leasePage, end, err)
	return leases, stop, err
}

func (r *NodesReconciler) listNodes(ctx context.Context, tenant *tenant) ([]node, string, error) {
	nodes, end, err := listPages(ctx, nodePage, r.MaxNodes, func(ctx context.Context, options metav1.ListOptions) ([]node, string, listEnd, error) {
		page, err := tenant.nodePage(ctx, options)
		if page == nil {
			return nil, "", listEnded, err
		}
		nodes, end := summarize(page.Items.Items)
		if end == listEnded && page.Items.Over {
			end = pageTooLong
		}
		return nodes, page.Metadata.Continue, end, err
	})
	stop, err := r.stop("Nodes", nodePage, end, err)
	return nodes, stop, err
}

type listEnd int

const (
	listEnded listEnd = iota
	tooManyItems
	tooManyPages
	pageTooLong
	nodeTooLarge
)

func maxPages(size int64, most int) int {
	// One more than most items fill. An API server fills every page, so a list that goes on after that has too many.
	return (most+int(size)-1)/int(size) + 1
}

// listPages holds one decoded page at a time.
// pager.ListPager would hold two: its EachListItem fetches the next page while it hands over the last, even unbuffered.
func listPages[T any](ctx context.Context, size int64, most int, page func(context.Context, metav1.ListOptions) ([]T, string, listEnd, error)) (kept []T, end listEnd, err error) {
	// Without a resourceVersion every page is a consistent read.
	options := metav1.ListOptions{Limit: size}
	for read := 1; ; read++ {
		items, next, end, err := page(ctx, options)
		// Of a page that failed, too: a list that stopped at a bound counts what it read.
		kept = append(kept, items...)
		if err != nil {
			return kept[:min(len(kept), most)], listEnded, err
		}
		switch {
		case len(kept) > most:
			return kept[:most], tooManyItems, nil
		case end != listEnded:
			return kept, end, nil
		case next == "":
			return kept, listEnded, nil
		// The administrator of a tenant can serve pages without items, and no end.
		case read == maxPages(size, most):
			return kept, tooManyPages, nil
		}
		options.Continue = next
	}
}

func (r *NodesReconciler) stop(what string, size int64, end listEnd, err error) (string, error) {
	var tooLong *jsonscan.TooLong
	switch {
	case errors.Is(err, tenantclient.ErrResponseTooLong):
		return "a response listing the " + what + " is longer than " + strconv.Itoa(tenantclient.MaxResponseBytes) + " bytes", nil
	case errors.As(err, &tooLong):
		return tooLong.Field + " in the " + what + " is longer than " + strconv.Itoa(tooLong.Most) + " bytes", nil
	case err != nil:
		return "", err
	case end == tooManyItems:
		return "more than " + strconv.Itoa(r.MaxNodes) + " " + what + " (health.maxNodes)", nil
	case end == tooManyPages:
		return "more than " + strconv.Itoa(maxPages(size, r.MaxNodes)) + " pages of " + what + " (health.maxNodes)", nil
	case end == pageTooLong:
		return "a page of the " + what + " holds more than " + strconv.FormatInt(size, 10) + " items", nil
	case end == nodeTooLarge:
		return "a Node has more than " + strconv.Itoa(maxConditions) + " conditions", nil
	}
	return "", nil
}

type leaseVersion struct {
	name    string
	version uint64
}

// versionOf keeps 8 bytes of a resourceVersion in any format, of which the clock only asks whether it changed.
func versionOf(resourceVersion string) uint64 {
	h := fnv.New64a()
	_, _ = io.WriteString(h, resourceVersion)
	return h.Sum64()
}

func leaseVersions(leases []leaseItem) []leaseVersion {
	out := make([]leaseVersion, 0, len(leases))
	for _, l := range leases {
		if len(l.Metadata.Name) <= tenantclient.MaxName {
			out = append(out, leaseVersion{l.Metadata.Name, versionOf(l.Metadata.ResourceVersion)})
		}
	}
	return out
}

func seen(previous map[string]renewal, leases []leaseVersion, now time.Time) map[string]renewal {
	next := make(map[string]renewal, len(leases))
	for _, l := range leases {
		if p, ok := previous[l.name]; ok && p.version == l.version {
			next[l.name] = p
		} else {
			next[l.name] = renewal{version: l.version, at: now}
		}
	}
	return next
}

func summarize(nodes []nodeObject) ([]node, listEnd) {
	out := make([]node, 0, len(nodes))
	for _, n := range nodes {
		if n.Status.Conditions.Over {
			return out, nodeTooLarge
		}
		if len(n.Metadata.Name) > tenantclient.MaxName {
			continue
		}
		summary := node{name: n.Metadata.Name, leaving: !n.Metadata.DeletionTimestamp.IsZero() || ptr.Deref(n.Spec.Unschedulable, false)}
		if len(n.Status.NodeInfo.KubeletVersion) <= maxKubeletVersion {
			summary.kubelet = n.Status.NodeInfo.KubeletVersion
		}
		for _, c := range n.Status.Conditions.Items {
			if c.Type == corev1.NodeReady {
				summary.ready, summary.since = conditionStatus(c.Status), c.LastTransitionTime.Time
			}
		}
		out = append(out, summary)
	}
	return out, listEnded
}

func conditionStatus(status corev1.ConditionStatus) corev1.ConditionStatus {
	switch status {
	case corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionUnknown:
		return status
	}
	return ""
}

// counts holds for a node that its kubelet reports Ready, or that the controller manager marked Unknown less than unknownGrace before began.
// It does not for one that its kubelet reports NotReady.
func (n node) counts(began time.Time) bool {
	return n.ready == corev1.ConditionTrue || n.ready == corev1.ConditionUnknown && began.Sub(n.since) < unknownGrace
}

// silence takes as began when the hold began, or now without one.
// A node that is leaving counts until it goes silent: its renewals show that the link works, and its silence says nothing about it.
func (r *NodesReconciler) silence(s *sampling, now, began time.Time) (silent, counted int) {
	for _, n := range s.nodes {
		lease, ok := s.leases[n.name]
		if !ok || !n.counts(began) {
			continue
		}
		quiet := now.Sub(lease.at) >= r.SilentAfter
		if quiet && n.leaving {
			continue
		}
		counted++
		if quiet {
			silent++
		}
	}
	return silent, counted
}

func held(cp *lodiav1alpha1.ControlPlane, reason, message string) *metav1.Condition {
	return newCondition(cp, lodiav1alpha1.ConditionControllerManagerHeld, metav1.ConditionFalse, reason, message)
}

func (s *sampling) status(cp *lodiav1alpha1.ControlPlane) *lodiav1alpha1.NodesStatus {
	if s.listedAt.IsZero() {
		return nil
	}
	running := ""
	if cp.Status.Kubernetes != nil {
		running = cp.Status.Kubernetes.Version
	}
	return nodesStatus(s.nodes, running, s.nodesStop != "")
}

func nodesStatus(nodes []node, running string, truncated bool) *lodiav1alpha1.NodesStatus {
	ready := int32(0)
	status := &lodiav1alpha1.NodesStatus{Count: lodiav1alpha1.Count{Total: new(int32(len(nodes))), Ready: &ready}}
	if truncated {
		status.Truncated = new(true)
	} else {
		status.OutdatedKubelets = new(int32(0))
	}
	floor, _ := version.ParseSemantic(running)
	var oldest *version.Version
	for _, n := range nodes {
		if n.ready == corev1.ConditionTrue {
			ready++
		}
		if truncated {
			continue
		}
		kubelet := kubeletVersion(n.kubelet)
		if kubelet == nil {
			continue
		}
		if oldest == nil || kubelet.LessThan(oldest) {
			oldest, status.OldestKubeletVersion = kubelet, n.kubelet
		}
		if floor != nil && (kubelet.Major() < floor.Major() || kubelet.Major() == floor.Major() && kubelet.Minor() < floor.Minor()) {
			*status.OutdatedKubelets++
		}
	}
	return status
}

func kubeletVersion(reported string) *version.Version {
	v, err := version.ParseSemantic(reported)
	if err != nil {
		return nil
	}
	return v
}

// report takes no nodes without a list of this run, and no condition where the pass found nothing: then what stands stays.
// No health beside a condition means no hold: the record of one goes.
func (r *NodesReconciler) report(ctx context.Context, stored *lodiav1alpha1.ControlPlane, nodes *lodiav1alpha1.NodesStatus, health *lodiav1alpha1.HealthStatus, c *metav1.Condition) error {
	w := statuswrite.Writer{Client: r.Client, Manager: NodesFieldManager, Events: r.Events}
	_, err := statuswrite.Write(ctx, w, stored, func(next *lodiav1alpha1.ControlPlane) {
		if c == nil {
			if meta.FindStatusCondition(next.Status.Conditions, lodiav1alpha1.ConditionControllerManagerHeld) == nil {
				meta.SetStatusCondition(&next.Status.Conditions, statuswrite.FirstPass(next, lodiav1alpha1.ConditionControllerManagerHeld))
			}
			return
		}
		meta.SetStatusCondition(&next.Status.Conditions, *c)
		next.Status.Health = health
		if nodes != nil {
			next.Status.Nodes = *nodes
		}
	})
	return err
}

func (r *NodesReconciler) sampling(key types.NamespacedName, uid types.UID) *sampling {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.samples == nil {
		r.samples = map[types.NamespacedName]*sampling{}
	}
	if s := r.samples[key]; s != nil && s.uid == uid {
		return s
	}
	r.samples[key] = &sampling{uid: uid}
	return r.samples[key]
}

func (r *NodesReconciler) tenant(key types.NamespacedName, kubeconfig []byte) (*tenant, error) {
	r.mu.Lock()
	if r.clients == nil {
		r.clients = tenantclient.NewClients(tenantclient.Options{Connections: nodesReads, Timeout: r.Timeout, Dial: r.DialContext})
	}
	clients := r.clients
	r.mu.Unlock()
	client, err := clients.Of(key, kubeconfig)
	if err != nil {
		return nil, err
	}
	return newTenant(client), nil
}

func (r *NodesReconciler) publish(key types.NamespacedName, s *sampling) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if s.count == nil {
		delete(r.counts, key)
		return
	}
	if r.counts == nil {
		r.counts = map[types.NamespacedName]nodeCount{}
	}
	r.counts[key] = *s.count
}

// unread is for a pass that could not read the ControlPlane.
// Its due time stays, so the next one that can tells how long nobody checked the nodes.
func (r *NodesReconciler) unread(key types.NamespacedName) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.counts, key)
}

func (r *NodesReconciler) Counts(key types.NamespacedName, uid types.UID) (silent, counted int, ok bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	c, ok := r.counts[key]
	if !ok || c.uid != uid {
		return 0, 0, false
	}
	return c.silent, c.counted, true
}

func (r *NodesReconciler) forget(key types.NamespacedName) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.samples, key)
	delete(r.counts, key)
	r.logs.Forget(key)
	if r.clients != nil {
		r.clients.Forget(key)
	}
}
