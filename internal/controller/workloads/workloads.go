// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package workloads writes the objects of a control plane, but for its certificates and its etcd, for the builder in internal/controller/controlplane.
// The rehearsal of a minor step is a controller of its own.
package workloads

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"regexp"
	"slices"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	apiserverv1 "k8s.io/apiserver/pkg/apis/apiserver/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/authnconfig"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/controller/pki"
	"go.lodia.io/lodia/internal/egress"
	"go.lodia.io/lodia/internal/faillog"
	"go.lodia.io/lodia/internal/fence"
	"go.lodia.io/lodia/internal/objectwrite"
	"go.lodia.io/lodia/internal/ownership"
	"go.lodia.io/lodia/internal/podstatus"
	"go.lodia.io/lodia/internal/restore"
	"go.lodia.io/lodia/internal/statuswrite"
	"go.lodia.io/lodia/internal/versions"
)

const (
	// timedOutReason is the Deployment controller's reason for a rollout past its progress deadline
	// (https://github.com/kubernetes/kubernetes/blob/v1.37.1/pkg/controller/deployment/util/deployment_util.go#L85-L86).
	timedOutReason = "ProgressDeadlineExceeded"

	// failedCreateReason is the ReplicaSet controller's reason for a pod that the API server refused
	// (https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/controller/replicaset/replica_set_utils.go#L124-L136).
	failedCreateReason = "FailedCreate"

	// nodesEvery is how often the nodes are listed for a ControlPlane whose endpoint is one of theirs.
	nodesEvery = time.Minute

	// componentPods is more than a template can have: five replicas, and five that a scale-down still deletes.
	componentPods = 16

	// slowStart is how long a start may take before it is named.
	// The scheduler of a new control plane may take longer than podstatus.First, since it waits for the API server.
	slowStart = 2 * podstatus.First

	// exitedOnError is the reason that a container runtime gives an exit with an error, but not one at the memory limit
	// (https://github.com/containerd/containerd/blob/v2.4.2/internal/cri/server/helpers.go#L52-L59).
	exitedOnError = "Error"
)

var (
	// fatalLine is klog's at level F (https://github.com/kubernetes/klog/blob/v2.140.0/internal/buffer/buffer.go#L132-L153).
	fatalLine = regexp.MustCompile(`^F[0-9]{4} [0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{6} +[0-9]+ [^ ]+:[0-9]+\] `)
	// goFatal is how Go's runtime begins a panic or a fatal error
	// (https://github.com/golang/go/blob/go1.27.4/src/runtime/panic.go#L734-L755, https://github.com/golang/go/blob/go1.27.4/src/runtime/panic.go#L1236-L1270).
	goFatal = regexp.MustCompile(`^(panic|fatal error): `)
)

// Parts are those of a pass that write a ControlPlane's workloads: Expose, and then Deploy with what that found, or End for one that is being deleted.
// A part that waits or fails stops nothing but itself.
// A message quotes an error through apistatus.
// One that differs at each try is written at each, and wakes no pass (internal/wake), so the queue's back-off bounds the writes.
type Parts struct {
	client.Client
	// Reader reads past the cache, which holds of most kinds only what carries Lodia's label.
	Reader      client.Reader
	SignerImage string
	ExecImage   string
	// GatewayAPI and BackendTrafficPolicy say whether the management cluster served these kinds when the operator started.
	GatewayAPI           bool
	BackendTrafficPolicy bool
	// Revision is the running operator's.
	// It renders over what is stored once it is granted (docs/decisions/release-by-grant.md).
	Revision           string
	Network            egress.Network
	Resources          map[string]lodiav1alpha1.Resources
	DiscoveryURL       string
	DiscoveryNamespace string

	fences fence.ByName
}

// Memory is what the passes over one ControlPlane, of which there is one at a time, leave the next.
// Nothing in it is needed to go on.
type Memory struct {
	validations []validation
	nodes       nodesLook
	exits       map[string]exitLook
	// replaceAfter is until when a document that came too early stays, so that an API server's slow clock does not have it replaced on every pass.
	replaceAfter time.Time
	log          faillog.Log
}

type validation struct {
	key string
	err error
}

// finding is what a part found of one condition.
type finding struct {
	conditionType string
	found         statuswrite.Found
	// first is the reason that comes before those of a higher rank.
	first string
}

// report reads the refusals as the last dry run of the pass has left them.
func (f *finding) report(next *lodiav1alpha1.ControlPlane, generation int64, writes *objectwrite.Pass) {
	if f == nil {
		return
	}
	found := f.found
	standing, untold := writes.Refusals(f.conditionType)
	found.Refused, found.Untold = append(standing, found.Refused...), untold
	place := func(c metav1.Condition) int {
		if c.Reason == f.first {
			return -2
		}
		return rank(c.Reason)
	}
	slices.SortStableFunc(found.Refused, func(a, b metav1.Condition) int { return cmp.Compare(place(a), place(b)) })
	if c := statuswrite.Report(meta.FindStatusCondition(next.Status.Conditions, f.conditionType), generation, found); c != nil {
		c.Type = f.conditionType
		meta.SetStatusCondition(&next.Status.Conditions, *c)
	}
}

// rank puts a hostname that is taken before every refusal.
func rank(reason string) int { return slices.Index(contract.Refusals(), reason) }

// Exposed is what the Services and the routes leave.
type Exposed struct {
	// Err holds the refusals, too, and Again is when the part wants to come back.
	Err   error
	Again time.Duration
	// Tries are what a held pass has yet to try.
	Tries []objectwrite.Object

	generation int64
	// endpoint is the one published, or the one to publish, and nil while there is none.
	endpoint *lodiav1alpha1.EndpointStatus
	// awaited is what the Deployments wait for while there is no endpoint for them.
	awaited *metav1.Condition
	// missing says that a Service that APIServerReady reports is not there.
	missing bool
	// failed says that something else that it reports got no answer.
	failed bool
	// balancer and routes are nil in the other modes.
	balancer, routes *finding
}

// Lay puts what was found over next, a copy of the ControlPlane.
func (e *Exposed) Lay(next *lodiav1alpha1.ControlPlane, writes *objectwrite.Pass) {
	if e.endpoint != nil {
		next.Status.Endpoint = *e.endpoint
	}
	e.balancer.report(next, e.generation, writes)
	e.routes.report(next, e.generation, writes)
}

// Endpoint is the one that the pass found, or else the one on record, and empty while there is none.
func (e *Exposed) Endpoint() lodiav1alpha1.EndpointStatus {
	return ptr.Deref(e.endpoint, lodiav1alpha1.EndpointStatus{})
}

// Expose writes the Services and the routes, and finds the endpoint.
// It waits for nothing, since the certificates need the endpoint, and the Deployments the certificates.
func (p *Parts) Expose(ctx context.Context, cp *lodiav1alpha1.ControlPlane, writes *objectwrite.Pass, memory *Memory) *Exposed {
	out := &Exposed{generation: cp.Generation}
	reported := lodiav1alpha1.ConditionAPIServerReady
	if cp.Spec.Endpoint.LoadBalancer != nil {
		reported = lodiav1alpha1.ConditionLoadBalancerReady
	}
	services := parts(cp)
	for _, s := range services {
		out.Tries = append(out.Tries, objectwrite.Object{Render: s.svc, Condition: reported})
	}
	stored := true
	results := writes.Apply(ctx, out.Tries...)
	for i, result := range results {
		// Not there either is one that nobody controls and whose adoption failed: its address would be published for good.
		// A held pass sends nothing over such a one, and goes by it as it serves.
		if result.Stored == nil || result.Err() != nil && !metav1.IsControlledBy(result.Stored, cp) {
			stored = false
			continue
		}
		services[i].svc = result.Stored.(*corev1.Service)
	}
	refusals, failed := objectwrite.Errors(results)
	var routed error
	switch {
	case cp.Spec.Endpoint.LoadBalancer != nil:
		writes.Whole(reported)
		out.balancer = &finding{conditionType: reported, found: statuswrite.Found{Behind: p.Held(cp) || failed != nil}}
		var balancer metav1.Condition
		out.endpoint, balancer, out.awaited = loadBalancer(cp, services)
		if stored {
			out.balancer.found.Counted = &balancer
		}
	case cp.Spec.Endpoint.NodePort != nil:
		out.missing = !stored
		if stored {
			failed = errors.Join(failed, p.nodePortEndpoint(ctx, cp, services[0].svc, services[1].svc, memory, out))
		}
	default:
		out.missing = !stored
		routed = p.gateway(ctx, cp, writes, out)
	}
	if out.endpoint == nil && cp.Status.Endpoint != (lodiav1alpha1.EndpointStatus{}) {
		out.endpoint = new(cp.Status.Endpoint)
	}
	out.failed = failed != nil && out.balancer == nil
	out.Err = errors.Join(refusals, failed, routed)
	return out
}

// Deployed is what the Deployments leave, with all that they need of their own.
type Deployed struct {
	// Err holds the refusals, too, and Again is when the part wants to come back.
	Err   error
	Again time.Duration
	// Tries are what a pass that is held or waits has yet to try.
	Tries []objectwrite.Object

	generation int64
	// known says that the part got to what follows.
	known      bool
	apiServer  finding
	rollouts   map[string]Rollout
	components *lodiav1alpha1.ComponentsStatus
	issuers    []lodiav1alpha1.ServiceAccountIssuer
	// restarted is status.memberRestore once every component has restarted for it, and nil until then.
	restarted *lodiav1alpha1.MemberRestoreStatus
}

// Rollouts are of the Deployments as the part left them, and those of before while it failed too soon to tell.
func (d *Deployed) Rollouts(before map[string]Rollout) map[string]Rollout {
	if d.known {
		return d.rollouts
	}
	return before
}

// Lay puts what was found over next, a copy of the ControlPlane, and nothing where the part failed too soon to look.
func (d *Deployed) Lay(next *lodiav1alpha1.ControlPlane, writes *objectwrite.Pass) {
	if !d.known {
		return
	}
	next.Status.Components, next.Status.ServiceAccount.Issuers = d.components, d.issuers
	// The copy may have the next record by now.
	if d.restarted != nil && next.Status.MemberRestore.DetectionTime.Equal(&d.restarted.DetectionTime) {
		next.Status.MemberRestore = *d.restarted
	}
	d.apiServer.report(next, d.generation, writes)
}

// Deploy writes the rest: the public documents, the files, the NetworkPolicies, the Deployments and their budgets.
// The Deployments wait for the certificates, but for the repairs, and until the datastore is open.
func (p *Parts) Deploy(ctx context.Context, cp *lodiav1alpha1.ControlPlane, writes *objectwrite.Pass, memory *Memory, exposed *Exposed, certificates *pki.Answered, open bool) *Deployed {
	out := &Deployed{generation: cp.Generation, apiServer: finding{conditionType: lodiav1alpha1.ConditionAPIServerReady}}
	out.Err = p.deploy(ctx, cp, writes, memory, exposed, certificates, open, out)
	return out
}

// Rollout is what the Deployment of a component says of itself.
type Rollout struct {
	// Revision is the operator revision that rendered it.
	Revision string
	Count    lodiav1alpha1.RolloutCount
	// Whole says that no pod of an older template is left, one that terminates included, which Count does not tell.
	Whole bool
	// RestartTime is the template's contract.RestartTime.
	RestartTime time.Time
	// AdvertiseAddress is the API server's alone.
	AdvertiseAddress string
}

// Rollouts are by component, as the cache has the Deployments, and leave out one that has none.
func (p *Parts) Rollouts(ctx context.Context, cp *lodiav1alpha1.ControlPlane) (map[string]Rollout, error) {
	deployments, err := p.controlled(ctx, cp)
	if err != nil {
		return nil, err
	}
	return rolloutsOf(deployments), nil
}

func rolloutsOf(deployments map[string]*appsv1.Deployment) map[string]Rollout {
	out := map[string]Rollout{}
	for component, d := range deployments {
		rollout := Rollout{Revision: d.Annotations[lodiav1alpha1.OperatorRevisionAnnotation], Count: rolloutCount(d), Whole: rolledOutWhole(d), RestartTime: contract.RestartTime(d.Spec.Template.Annotations)}
		if component == apiServer {
			if addresses := flagsOf(d, advertiseFlag); len(addresses) > 0 {
				rollout.AdvertiseAddress = addresses[0]
			}
		}
		out[component] = rollout
	}
	return out
}

// flagsOf are the values that the API server's Deployment gives a flag.
func flagsOf(d *appsv1.Deployment, flag string) []string {
	var out []string
	for _, c := range d.Spec.Template.Spec.Containers {
		if c.Name != apiServer {
			continue
		}
		for _, arg := range c.Command {
			if value, ok := strings.CutPrefix(arg, "--"+flag+"="); ok {
				out = append(out, value)
			}
		}
	}
	return out
}

// inputs are what the Deployments go by, as the cache has it.
type inputs struct {
	deployments map[string]*appsv1.Deployment
	issuers     issuerInputs
	images      versions.Images
	// target says why there is no version to render, and report that the API server runs none that Lodia knows (imagesOf).
	target, report string
	// certificates is nil where this process has no answer yet, for which unread is the reason.
	certificates *pki.Answer
	unread       error
	// unreleased says what the release of a restored ControlPlane waits for, and note what the count says of its controller manager.
	unreleased []string
	note       string
}

func (p *Parts) read(ctx context.Context, cp *lodiav1alpha1.ControlPlane, certificates *pki.Answered, now time.Time) (*inputs, error) {
	in := &inputs{certificates: certificates.Answer, unread: certificates.Err}
	var err error
	if in.deployments, err = p.controlled(ctx, cp); err != nil {
		return nil, err
	}
	in.issuers = p.issuerInputs(cp, in.deployments[apiServer], now)
	in.images, in.target, in.report = imagesOf(cp)
	if a := cp.Spec.Addons; in.target == "" && a != nil && a.Konnectivity != nil {
		in.images = versions.PinKonnectivity(in.images, a.Konnectivity.Version)
	}
	in.unreleased, in.note, err = p.release(ctx, cp)
	return in, err
}

// awaited is what keeps the Deployments from being written, and nil where nothing does.
func (in *inputs) awaited(cp *lodiav1alpha1.ControlPlane, exposed *Exposed, open bool) *metav1.Condition {
	waiting := func(reason, message string) *metav1.Condition {
		return new(newCondition(metav1.ConditionFalse, reason, message))
	}
	switch {
	case exposed.awaited != nil:
		return exposed.awaited
	case in.target != "":
		return waiting(lodiav1alpha1.ReasonWaitingForTarget, in.target)
	case in.certificates == nil:
		return waiting(lodiav1alpha1.ReasonWaitingForCertificates, "the certificates of this ControlPlane could not be checked: "+apistatus.Failure(in.unread))
	case in.certificates.Certificates.Status != metav1.ConditionTrue || in.certificates.Certificates.ObservedGeneration != cp.Generation:
		return waiting(lodiav1alpha1.ReasonWaitingForCertificates, fmt.Sprintf("%s is not True for generation %d", lodiav1alpha1.ConditionCertificatesReady, cp.Generation))
	case !open:
		return waiting(lodiav1alpha1.ReasonWaitingForDatastore, "etcd has not served yet, or its restore is not complete; see "+lodiav1alpha1.ConditionDatastoreReady)
	}
	return nil
}

// restartTimes are by component the newest of its Secrets' times and of its template's, so that no answer moves the template back.
func (in *inputs) restartTimes() map[string]time.Time {
	out := map[string]time.Time{}
	for component, secrets := range restartsFor(in.images) {
		if d := in.deployments[component]; d != nil {
			out[component] = contract.RestartTime(d.Spec.Template.Annotations)
		}
		for _, s := range secrets {
			if at := in.certificates.RestartTimes[s]; at.After(out[component]) {
				out[component] = at
			}
		}
	}
	return out
}

// secretTimes are the times of the Secrets, and for a serving certificate without one the time that the pods ask for.
// One that was lost comes back without its time, since nobody restarts for it, and another annotation would restart them all.
func (in *inputs) secretTimes() map[lodiav1alpha1.Secret]time.Time {
	out := maps.Clone(in.certificates.RestartTimes)
	if d := in.deployments[apiServer]; d != nil && out[lodiav1alpha1.APIServerServingSecret].IsZero() {
		for asked := range strings.SplitSeq(d.Spec.Template.Annotations[secretTimesAnnotation], ",") {
			if at, ok := strings.CutPrefix(asked, "tls-cert-file="); ok {
				out[lodiav1alpha1.APIServerServingSecret], _ = time.Parse(time.RFC3339, at)
			}
		}
	}
	return out
}

func (p *Parts) deploy(ctx context.Context, cp *lodiav1alpha1.ControlPlane, writes *objectwrite.Pass, memory *Memory, exposed *Exposed, certificates *pki.Answered, open bool, out *Deployed) error {
	found, held := &out.apiServer.found, p.Held(cp)
	in, err := p.read(ctx, cp, certificates, time.Now())
	if err != nil {
		return err
	}
	// Decided before anything that can wait, since a wait reports them, too.
	pub, pubErr := p.publish(ctx, cp, writes, memory, in.certificates, in.issuers.wanted, in.issuers.list(), in.issuers.now)
	in.issuers.unpublished, in.issuers.documents = pub.waits, pub.unserved
	plan := planIssuers(in.issuers)
	awaited := in.awaited(cp, exposed, open)
	files, filesErr := p.files(ctx, cp, plan, memory, awaited == nil && !held)

	rendered := filesErr == nil && exposed.endpoint != nil && in.target == "" && in.certificates != nil
	policies := objects(networkPolicies(cp, p.Network))
	config := files.written
	if in.report != "" && filesErr == nil {
		config, err = withoutStoredSchedulerFile(ctx, cp, writes, config)
	}
	rest := objects(config)
	if rendered {
		rest = append(rest, p.deployments(cp, in, plan, files, exposed.endpoint)...)
	}
	rest = append(rest, objects(podDisruptionBudgets(cp))...)
	out.Tries = slices.Concat(policies, rest)
	var results []objectwrite.Result
	blocked := awaited != nil || !rendered
	switch {
	case !blocked:
		results = writes.Apply(ctx, out.Tries...)
	case open:
		results = append(writes.Apply(ctx, policies...), writes.Repair(ctx, rest...)...)
	default:
		results = append(writes.Apply(ctx, policies...), writes.Look(ctx, rest...)...)
	}
	// Without an endpoint no Deployment has ever been sent, so nothing stands against one.
	if filesErr == nil && in.report == "" && (rendered || exposed.endpoint == nil) {
		writes.Whole(out.apiServer.conditionType)
	}
	refusals, failed := objectwrite.Errors(results)
	failed = errors.Join(failed, err, filesErr)

	applied := false
	for i, result := range results {
		d, ok := out.Tries[i].Render.(*appsv1.Deployment)
		if !ok || result.Failed != nil {
			continue
		}
		component := d.Labels[lodiav1alpha1.ComponentLabel]
		if stored, ok := result.Stored.(*appsv1.Deployment); ok && metav1.IsControlledBy(stored, cp) {
			in.deployments[component] = stored
			applied = applied || component == apiServer && result.Applied
			continue
		}
		delete(in.deployments, component)
	}
	if !blocked && cp.Spec.HighAvailability == (lodiav1alpha1.HighAvailability{}) {
		failed = errors.Join(failed, deletePodDisruptionBudgets(ctx, cp, writes))
	}
	if !blocked && applied {
		failed = errors.Join(failed, deleteOptionalFiles(ctx, cp, writes, files.hashed, in.deployments[apiServer]))
	}

	stored := in.deployments[apiServer]
	out.known, out.issuers = true, plan.left(stored)
	stepping := len(SteppingIssuers(out.issuers)) > 0
	out.rollouts = rolloutsOf(in.deployments)
	out.components = componentReports(cp, in.deployments, in.issuers.now)
	out.restarted = restarted(cp.Status.MemberRestore, in.deployments, in.issuers.now)
	exits, look := p.exits(ctx, cp, in.deployments, memory, time.Now())
	out.Again = consistency.Soonest(plan.requeue, pub.requeue, look)
	for _, d := range in.deployments {
		out.Again = consistency.Soonest(out.Again, endsIn(d, in.issuers.now))
	}

	if len(in.deployments) == len(components) && !exposed.missing {
		found.Counted = new(availability(in.deployments, in.note, controllerManagerHeld(cp), exits))
	}
	if in.report != "" && awaited == nil {
		awaited = new(newCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForTarget, in.report))
	}
	found.Awaited = awaited
	if files.refused != "" {
		found.Refused = []metav1.Condition{{Reason: lodiav1alpha1.ReasonAuthenticationInvalid, Message: files.refused}}
	}
	found.Notes = append(plan.notes(cp, out.issuers, stored, files.pending), lingering(in.deployments, out.components, in.issuers.now)...)
	unpublished := pubErr != nil && pub.unserved == ""
	// Until its last step an edit of the issuers must not read as taken up.
	found.Behind = held || failed != nil || exposed.failed || unpublished || stepping || len(files.pending) > 0
	return errors.Join(pubErr, refusals, failed)
}

func objects[T client.Object](rendered []T) []objectwrite.Object {
	out := make([]objectwrite.Object, 0, len(rendered))
	for _, obj := range rendered {
		out = append(out, objectwrite.Object{Render: obj, Condition: lodiav1alpha1.ConditionAPIServerReady})
	}
	return out
}

// deployments leave the controller manager and the scheduler where they are while the API server runs a version that Lodia does not know.
func (p *Parts) deployments(cp *lodiav1alpha1.ControlPlane, in *inputs, plan *issuers, files *files, endpoint *lodiav1alpha1.EndpointStatus) []objectwrite.Object {
	manager := in.deployments[controllerManager]
	// A Deployment that asks for replicas records the release for good.
	released := len(in.unreleased) == 0 || manager != nil && ptr.Deref(manager.Spec.Replicas, 1) > 0
	r := rendering{
		cp:           cp,
		images:       in.images,
		signerImage:  p.SignerImage,
		execImage:    p.ExecImage,
		revision:     p.Revision,
		endpoint:     endpoint,
		hashes:       restartHashes(cp.Name, files.hashed),
		restarts:     restarts(cp, in.deployments, in.issuers.now),
		restartTimes: in.restartTimes(),
		secretTimes:  in.secretTimes(),
		defaults:     p.Resources,
		issuers:      plan.render,
		held:         !released,
	}
	rendered := r.deployments()
	if in.report != "" {
		rendered = []*appsv1.Deployment{r.apiServer()}
	}
	out := objects(rendered)
	for i, d := range rendered {
		out[i].Repair = repairing(d, in.certificates.Unusable)
		out[i].Held = func(ctx context.Context) (client.Object, error) {
			stored, err := p.storedFiles(ctx, cp, files.hashed)
			if err != nil {
				return nil, err
			}
			created := r
			created.hashes = restartHashes(cp.Name, stored)
			return created.deployments()[i], nil
		}
		if i == 0 && !slices.Equal(plan.checked, plan.render) {
			granted := r
			granted.issuers = plan.checked
			out[i].Grant = granted.apiServer()
		}
	}
	return out
}

// files are the ConfigMaps of a pass: those to write, those that the restart hashes go by, and what keeps the spec's authentication file out.
type files struct {
	written, hashed []*corev1.ConfigMap
	refused         string
	pending         []string
}

// files returns what is known beside an error.
func (p *Parts) files(ctx context.Context, cp *lodiav1alpha1.ControlPlane, plan *issuers, memory *Memory, writes bool) (*files, error) {
	out := &files{}
	config, hashed, err := configMaps(cp)
	if err != nil {
		return out, err
	}
	out.hashed = hashed
	out.refused = memory.refusal(cp, plan.checked, config)
	out.pending = pendingIssuers(plan, out.refused)
	if out.refused == "" && len(out.pending) == 0 {
		out.written = config
		return out, nil
	}
	written, served, err := p.validated(ctx, cp, plan, memory, out, config, writes)
	out.written = written
	out.refused += served
	return out, err
}

// configMapData is the most bytes the API server takes in a ConfigMap's data
// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/apis/core/validation/validation.go#L8215-L8217).
const configMapData = 1 << 20

func (m *Memory) refusal(cp *lodiav1alpha1.ControlPlane, issuers []string, config []*corev1.ConfigMap) string {
	file := named(config, cp, "authentication-config").Data[authenticationFile]
	// The refusal of a ConfigMap would keep the Deployment that mounts it from being written.
	if size := len(file); size > configMapData {
		return notWritten + fmt.Sprintf("its file of %d bytes does not fit the %d a ConfigMap holds", size, configMapData)
	}
	if err := m.validate(file, issuers); err != nil {
		return notWritten + err.Error()
	}
	return ""
}

// pendingIssuers are named by a JWT authenticator while some replica may still accept them for ServiceAccounts, and kube-apiserver refuses that
// (https://github.com/kubernetes/apiserver/blob/v0.37.3/pkg/apis/apiserver/validation/validation.go#L151-L156).
// They wait until a template without them has rolled out.
func pendingIssuers(plan *issuers, refused string) []string {
	if refused != "" {
		return nil
	}
	var out []string
	for _, url := range plan.accepted() {
		if !slices.Contains(plan.checked, url) && slices.Contains(plan.in.jwt, url) {
			out = append(out, url)
		}
	}
	return out
}

const (
	notWritten = "the authentication configuration of spec.apiServer.authentication is not written: "
	servesLast = "; the API server serves its last valid configuration"
	servesNone = "; the API server serves no JWT authenticator"
)

// validated is config with the authentication file that the pass writes.
// When the spec's is refused or has to wait, the stored one stays if it passes authnconfig.Validate under every issuer that a replica may accept.
// Else one is written without any JWT authenticator, or without those that wait.
// The string says what the API server then serves.
func (p *Parts) validated(ctx context.Context, cp *lodiav1alpha1.ControlPlane, plan *issuers, memory *Memory, out *files, config []*corev1.ConfigMap, writes bool) ([]*corev1.ConfigMap, string, error) {
	replacement := named(out.hashed, cp, "authentication-config")
	if len(out.pending) > 0 {
		jwt, err := jwtAuthenticators(cp)
		if err != nil {
			return nil, "", err
		}
		data, err := authentication(slices.DeleteFunc(jwt, func(a apiserverv1.JWTAuthenticator) bool { return slices.Contains(out.pending, a.Issuer.URL) }))
		if err != nil {
			return nil, "", err
		}
		replacement = configMap(cp, "authentication-config", authenticationFile, data)
	}
	written := slices.Clone(config)
	written[slices.IndexFunc(written, func(c *corev1.ConfigMap) bool { return c.Name == replacement.Name })] = replacement
	kept := slices.DeleteFunc(slices.Clone(config), func(c *corev1.ConfigMap) bool { return c.Name == replacement.Name })
	serves := servesNone
	if out.refused == "" {
		serves = ""
	}
	stored := &corev1.ConfigMap{}
	err := p.Reader.Get(ctx, client.ObjectKeyFromObject(replacement), stored)
	switch {
	case apierrors.IsNotFound(err):
		return written, serves, nil
	case err != nil:
		return nil, "", fmt.Errorf("read ConfigMap %s: %w", replacement.Name, err)
	case metav1.IsControlledBy(stored, cp):
		if memory.validate(stored.Data[authenticationFile], plan.accepted()) != nil {
			break
		}
		if file, err := authnconfig.Decode([]byte(stored.Data[authenticationFile])); err == nil && len(file.JWT) > 0 && serves != "" {
			serves = servesLast
		}
		return kept, serves, nil
	}
	// A pass that does not write it cannot tell what is served.
	if !writes {
		serves = ""
	}
	return written, serves, nil
}

// storedFiles are hashed as stored: a Deployment that a held pass creates mounts those, and the grant's write has to roll it.
// The authentication file is hashed without its JWT authenticators, as in configMaps, or whole where it does not decode.
func (p *Parts) storedFiles(ctx context.Context, cp *lodiav1alpha1.ControlPlane, hashed []*corev1.ConfigMap) ([]*corev1.ConfigMap, error) {
	out := slices.Clone(hashed)
	for i, file := range hashed {
		stored := &corev1.ConfigMap{}
		switch err := p.Reader.Get(ctx, client.ObjectKeyFromObject(file), stored); {
		case apierrors.IsNotFound(err):
		case err != nil:
			return nil, fmt.Errorf("read ConfigMap %s: %w", file.Name, err)
		case ownership.ControlledElsewhere(stored, cp) == nil:
			if data, ok := stored.Data[authenticationFile]; ok {
				if bare, err := withoutAuthenticators(data); err == nil {
					stored.Data[authenticationFile] = string(bare)
				}
			}
			out[i] = stored
		}
	}
	return out, nil
}

// withoutStoredSchedulerFile is for a pass that leaves the scheduler where it is: that one would read a changed file at its next restart, and nothing checks that its version can.
// A held pass must not try the write either, or a refusal would hold the grant for nothing.
func withoutStoredSchedulerFile(ctx context.Context, cp *lodiav1alpha1.ControlPlane, pass *objectwrite.Pass, config []*corev1.ConfigMap) ([]*corev1.ConfigMap, error) {
	file := named(config, cp, "scheduler-config")
	found := pass.Look(ctx, objectwrite.Object{Render: file})[0]
	if found.Failed != nil {
		return nil, found.Failed
	}
	if found.Stored == nil {
		return config, nil
	}
	return slices.DeleteFunc(slices.Clone(config), func(c *corev1.ConfigMap) bool { return c == file }), nil
}

func (m *Memory) validate(data string, issuers []string) error {
	key := fmt.Sprintf("%x %q", sha256.Sum256([]byte(data)), issuers)
	if i := slices.IndexFunc(m.validations, func(v validation) bool { return v.key == key }); i >= 0 {
		return m.validations[i].err
	}
	err := authnconfig.Validate([]byte(data), issuers)
	// The last two: a pass asks for the spec's file and, when that is refused, for the stored one.
	m.validations = append([]validation{{key: key, err: err}}, m.validations[:min(len(m.validations), 1)]...)
	return err
}

// imagesOf has the controller manager and the scheduler follow what the API server runs (docs/decisions/upgrade-order.md).
// The first message says that there is nothing to render.
// The second is about a version outside the table: only the API server then rolls, since nothing else can move that report.
func imagesOf(cp *lodiav1alpha1.ControlPlane) (versions.Images, string, string) {
	target := ""
	if cp.Status.Target != nil {
		target = cp.Status.Target.Version
	}
	images, ok := versions.For(target)
	if !ok {
		if target == "" {
			return versions.Images{}, "status.target names no version, since this Lodia cannot run the one of the spec", ""
		}
		return versions.Images{}, "status.target.version " + target + " is not a version Lodia runs", ""
	}
	running := target
	if c := cp.Status.Components; c != nil && c.APIServer.Version != "" {
		running = c.APIServer.Version
	}
	followed, ok := versions.For(running)
	if !ok {
		return images, "", "status.components.apiServer.version " + running + " is not a version Lodia runs"
	}
	images.ControllerManager, images.Scheduler = followed.ControllerManager, followed.Scheduler
	return images, "", ""
}

// deleteOptionalFiles waits until every replica runs a template that mounts none of them: one of an older template would not start without its file.
func deleteOptionalFiles(ctx context.Context, cp *lodiav1alpha1.ControlPlane, pass *objectwrite.Pass, rendered []*corev1.ConfigMap, d *appsv1.Deployment) error {
	if !complete(d) {
		return nil
	}
	var failed error
	for _, name := range optionalFiles {
		if named(rendered, cp, name) == nil {
			failed = errors.Join(failed, pass.Delete(ctx, configMap(cp, name, "", nil)))
		}
	}
	return failed
}

// release returns what the release of a restored ControlPlane still waits for, and what availability says of its controller manager at 0 replicas.
func (p *Parts) release(ctx context.Context, cp *lodiav1alpha1.ControlPlane) ([]string, string, error) {
	if cp.Spec.RestoreFrom == (lodiav1alpha1.RestoreFrom{}) {
		return nil, "", nil
	}
	unmet, err := restore.Unreleased(ctx, p.Client, cp)
	if err != nil {
		return nil, "", err
	}
	if !statuswrite.TrueAt(cp, lodiav1alpha1.ConditionAddonsApplied) {
		unmet = append(unmet, fmt.Sprintf("%s is not True for generation %d", lodiav1alpha1.ConditionAddonsApplied, cp.Generation))
	}
	if len(unmet) == 0 {
		return nil, controllerManager + " has 0 of 0 replicas ready", nil
	}
	return unmet, controllerManager + " is held at 0 replicas until the restore is released: " + strings.Join(unmet, "; "), nil
}

func newReplicaUnavailable(d *appsv1.Deployment) bool {
	count := rolloutCount(d)
	return count.UpdatedReplicas != nil && *count.UpdatedReplicas < d.Status.UpdatedReplicas
}

// exitLook is the last look at the pods of a component that is short of a new replica.
type exitLook struct {
	// generation is the Deployment's, and available how many of its new replicas are.
	generation int64
	available  int32
	// since is from when that many of them have been, and zero where a new process has found it so.
	since, at time.Time
	line      string
}

// exitDue is when to look at a new replica that is not available.
func exitDue(d *appsv1.Deployment, last exitLook) time.Time {
	since, next := last.since, podstatus.First
	if i := slices.IndexFunc(d.Status.Conditions, func(c appsv1.DeploymentCondition) bool { return c.Type == appsv1.DeploymentProgressing }); i >= 0 {
		// Past its deadline, by default ten minutes
		// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/apis/apps/v1/defaults.go#L69-L72),
		// a rollout has waited long enough for this.
		next = podstatus.Most
		// lastUpdateTime is when the rollout last progressed, and a pod replaced after its end leaves it as it is
		// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/controller/deployment/progress.go#L63-L84).
		if c := d.Status.Conditions[i]; c.Reason != timedOutReason {
			if c.LastUpdateTime.After(since) {
				since = c.LastUpdateTime.Time
			}
			next = podstatus.Again(last.at.Sub(since))
		}
	}
	// A new process looks at once at what has stood still.
	if last.at.IsZero() {
		return since.Add(podstatus.First)
	}
	return last.at.Add(next)
}

// exits say by component why its new replicas are not available, and the time is until the next look.
// Between two looks the line of the last one stands, and it goes once another number of them is available: the pod that it names may be among them.
func (p *Parts) exits(ctx context.Context, cp *lodiav1alpha1.ControlPlane, deployments map[string]*appsv1.Deployment, memory *Memory, now time.Time) (map[string]string, time.Duration) {
	looks, out := map[string]exitLook{}, map[string]string{}
	var again time.Duration
	for component, d := range deployments {
		if !newReplicaUnavailable(d) {
			continue
		}
		last, seen := memory.exits[component]
		available := *rolloutCount(d).UpdatedReplicas
		if memory.exits != nil && (!seen || last.generation != d.Generation || last.available != available) {
			last = exitLook{since: now}
		}
		last.generation, last.available = d.Generation, available
		if !now.Before(exitDue(d, last)) {
			last.at = now
			pods, err := p.currentPods(ctx, cp, d, component)
			memory.log.Info(ctx, now, "could not read the pods of a component that is not ready", err, "component", component)
			if err == nil {
				said := []string{newestExit(pods, component), newestUnstarted(pods, component, now)}
				last.line = strings.Join(slices.DeleteFunc(said, func(line string) bool { return line == "" }), "; ")
			}
		}
		looks[component] = last
		if last.line != "" {
			out[component] = last.line
		}
		again = consistency.Soonest(again, exitDue(d, last).Sub(now))
	}
	memory.exits = looks
	return out, again
}

// currentPods reads live, since the cache holds no pod of a component.
func (p *Parts) currentPods(ctx context.Context, cp *lodiav1alpha1.ControlPlane, d *appsv1.Deployment, component string) ([]corev1.Pod, error) {
	sets := &appsv1.ReplicaSetList{}
	if err := p.Reader.List(ctx, sets, client.InNamespace(cp.Namespace), client.MatchingLabels(podLabels(cp.Name, component))); err != nil {
		return nil, err
	}
	// Of two with d's template the Deployment controller keeps the oldest
	// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/controller/deployment/util/deployment_util.go#L624-L638, https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/controller/controller_utils.go#L1228-L1237).
	slices.SortFunc(sets.Items, func(a, b appsv1.ReplicaSet) int {
		return cmp.Or(a.CreationTimestamp.Compare(b.CreationTimestamp.Time), strings.Compare(a.Name, b.Name))
	})
	i := slices.IndexFunc(sets.Items, func(rs appsv1.ReplicaSet) bool {
		return metav1.IsControlledBy(&rs, d) && sameTemplate(rs.Spec.Template, d.Spec.Template)
	})
	if i < 0 {
		return nil, nil
	}
	labels := podLabels(cp.Name, component)
	labels[appsv1.DefaultDeploymentUniqueLabelKey] = sets.Items[i].Labels[appsv1.DefaultDeploymentUniqueLabelKey]
	pods := &corev1.PodList{}
	// An evicted pod is Failed, and stays.
	if err := p.Reader.List(ctx, pods, client.InNamespace(cp.Namespace), client.MatchingLabels(labels),
		client.MatchingFieldsSelector{Selector: fields.OneTermNotEqualSelector("status.phase", string(corev1.PodFailed))}, client.Limit(componentPods)); err != nil {
		return nil, err
	}
	return pods.Items, nil
}

func sameTemplate(a, b corev1.PodTemplateSpec) bool {
	a.Labels, b.Labels = maps.Clone(a.Labels), maps.Clone(b.Labels)
	delete(a.Labels, appsv1.DefaultDeploymentUniqueLabelKey)
	delete(b.Labels, appsv1.DefaultDeploymentUniqueLabelKey)
	return equality.Semantic.DeepEqual(a, b)
}

func newestExit(pods []corev1.Pod, component string) string {
	var newest *corev1.Pod
	var container string
	var ended *corev1.ContainerStateTerminated
	for i := range pods {
		pod := &pods[i]
		name, t := lastExit(pod, component)
		if t == nil || !pod.DeletionTimestamp.IsZero() || podstatus.Ready(pod) || newest != nil && !newer(pod, newest) {
			continue
		}
		newest, container, ended = pod, name, t
	}
	if newest == nil {
		return ""
	}
	exited := "pod " + newest.Name
	if container != component {
		exited += "'s " + container
	}
	exit := fmt.Sprintf("%s last exited %d (%s)", exited, ended.ExitCode, ended.Reason)
	// Never quoted, since a tenant can forge a klog line in their logs.
	if slices.Contains(tenantsLogged, container) {
		// The log has the cause of an error, and not of an exit at the memory limit or on the SIGTERM after a failed probe.
		if ended.Reason == exitedOnError {
			exit += "; the reason is in the previous log of its " + container + " container"
		}
		return exit
	}
	if line := exitLine(ended.Message); line != "" {
		exit += ": " + apistatus.Line(line)
	}
	return exit
}

// newestUnstarted leaves the exits to newestExit.
func newestUnstarted(pods []corev1.Pod, component string, now time.Time) string {
	var newest *corev1.Pod
	var said string
	for i := range pods {
		pod := &pods[i]
		if !pod.DeletionTimestamp.IsZero() || newest != nil && !newer(pod, newest) {
			continue
		}
		why := ""
		if startsSlowly(containerStatus(pod.Status.ContainerStatuses, component), now) {
			why = "runs and has not started up; the reason is in the log of its " + component + " container"
		} else if _, t := lastExit(pod, component); t == nil {
			why = podstatus.Unstarted(pod)
		}
		if why != "" {
			newest, said = pod, "pod "+pod.Name+" "+why
		}
	}
	return said
}

func startsSlowly(c *corev1.ContainerStatus, now time.Time) bool {
	return c != nil && c.State.Running != nil && !ptr.Deref(c.Started, true) && now.Sub(c.State.Running.StartedAt.Time) > slowStart
}

func lastExit(pod *corev1.Pod, component string) (string, *corev1.ContainerStateTerminated) {
	var name string
	var last *corev1.ContainerStateTerminated
	if t := terminated(containerStatus(pod.Status.ContainerStatuses, component)); t != nil {
		name, last = component, t
	}
	for i := range pod.Status.InitContainerStatuses {
		status := &pod.Status.InitContainerStatuses[i]
		t := terminated(status)
		j := slices.IndexFunc(pod.Spec.InitContainers, func(c corev1.Container) bool { return c.Name == status.Name })
		sidecar := j >= 0 && ptr.Deref(pod.Spec.InitContainers[j].RestartPolicy, "") == corev1.ContainerRestartPolicyAlways
		// The gate and install end with 0 in every pod that got past them, but a sidecar does so on the SIGTERM after a failed probe.
		if t == nil || !sidecar && t.ExitCode == 0 || last != nil && !t.FinishedAt.After(last.FinishedAt.Time) {
			continue
		}
		name, last = status.Name, t
	}
	return name, last
}

func newer(a, b *corev1.Pod) bool {
	if !a.CreationTimestamp.Equal(&b.CreationTimestamp) {
		return b.CreationTimestamp.Before(&a.CreationTimestamp)
	}
	return a.Name > b.Name
}

// exitLine looks for a fatal line first, such as kube-apiserver prints when a post-start hook fails
// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/server/hooks.go#L201-L204).
// Other goroutines may log after it, and stacks follow a panic.
// Without one it is the last line, where the components print the error that they exit on
// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/component-base/cli/run.go#L96-L111).
func exitLine(message string) string {
	lines := strings.Split(strings.TrimRight(message, " \t\r\n"), "\n")
	for _, first := range []*regexp.Regexp{fatalLine, goFatal} {
		if i := slices.IndexFunc(lines, first.MatchString); i >= 0 {
			return strings.TrimSpace(lines[i])
		}
	}
	return strings.TrimSpace(lines[len(lines)-1])
}

// Held says whether cp's writes wait for the grant of the running revision (docs/decisions/release-by-grant.md).
func (p *Parts) Held(cp *lodiav1alpha1.ControlPlane) bool {
	return cp.Status.Target == nil || cp.Status.Target.OperatorRevision != p.Revision
}

type part struct {
	svc *corev1.Service
	// The host that the spec names, the one published, and the spec's field that names it.
	named, published, field string
}

// parts are the API server's Service and then konnectivity's.
func parts(cp *lodiav1alpha1.ControlPlane) []part {
	var api, konnectivity string
	if lb := cp.Spec.Endpoint.LoadBalancer; lb != nil {
		api, konnectivity = string(lb.Host), string(lb.KonnectivityHost())
	}
	return []part{
		{svc: service(cp), named: api, published: cp.Status.Endpoint.APIServer.Host, field: "endpoint.loadBalancer"},
		{svc: konnectivityService(cp), named: konnectivity, published: cp.Status.Endpoint.Konnectivity.Host, field: "endpoint.loadBalancer.konnectivity"},
	}
}

func atHosts(cp *lodiav1alpha1.ControlPlane, api, konnectivity string) *lodiav1alpha1.EndpointStatus {
	inCluster := lodiav1alpha1.HostPort{Host: api, Port: lodiav1alpha1.APIServerServicePort}
	if cp.Spec.Endpoint.NodeProxy() {
		inCluster = lodiav1alpha1.HostPort{Host: cp.Spec.AdvertiseAddress(), Port: kubernetesPort}
	}
	return &lodiav1alpha1.EndpointStatus{
		APIServer:    lodiav1alpha1.HostPort{Host: api, Port: lodiav1alpha1.APIServerServicePort},
		Konnectivity: lodiav1alpha1.HostPort{Host: konnectivity, Port: konnectivityPort},
		InCluster:    inCluster,
	}
}

// loadBalancer returns nil for an endpoint without the address of each load balancer, and then what the Deployments wait for.
func loadBalancer(cp *lodiav1alpha1.ControlPlane, services []part) (*lodiav1alpha1.EndpointStatus, metav1.Condition, *metav1.Condition) {
	var hosts, unknown []string
	var each []metav1.Condition
	for _, p := range services {
		host := discovered(p.named, p.published, p.svc.Status.LoadBalancer.Ingress)
		if host == "" {
			unknown = append(unknown, p.svc.Name)
		}
		hosts = append(hosts, host)
		each = append(each, balancerReady(p.svc, p.named, p.field))
	}
	ready := balancersReady(each)
	switch len(unknown) {
	case 0:
		return atHosts(cp, hosts[0], hosts[1]), ready, nil
	case 1:
		return nil, ready, new(newCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForEndpoint, "waiting for an address of the load balancer of Service "+unknown[0]+", which LoadBalancerReady says"))
	}
	return nil, ready, new(newCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForEndpoint, "waiting for addresses of the load balancers of Services "+strings.Join(unknown, ", ")+", which LoadBalancerReady says"))
}

// discovered keeps the published host while the load balancer reports it, or reports none: certificates, kubeconfigs and every joined kubelet and agent name it.
// A new one is rather a host name than an IP address, since a name outlives its addresses.
func discovered(named, published string, ingress []corev1.LoadBalancerIngress) string {
	if named != "" {
		return named
	}
	first := slices.IndexFunc(ingress, func(in corev1.LoadBalancerIngress) bool { return in.Hostname != "" || in.IP != "" })
	reports := func(in corev1.LoadBalancerIngress) bool { return in.Hostname == published || sameIP(in.IP, published) }
	if first < 0 || published != "" && slices.ContainsFunc(ingress, reports) {
		return published
	}
	return cmp.Or(ingress[first].Hostname, ingress[first].IP)
}

var balancerRank = []string{lodiav1alpha1.ReasonWaitingForLoadBalancer, lodiav1alpha1.ReasonAddressMismatch, lodiav1alpha1.ReasonUnverified, lodiav1alpha1.ReasonReady}

func balancersReady(each []metav1.Condition) metav1.Condition {
	ranked := slices.Clone(each)
	slices.SortStableFunc(ranked, func(a, b metav1.Condition) int {
		return cmp.Compare(slices.Index(balancerRank, a.Reason), slices.Index(balancerRank, b.Reason))
	})
	var messages []string
	for _, c := range ranked {
		if c.Status == ranked[0].Status {
			messages = append(messages, c.Message)
		}
	}
	return balancerCondition(ranked[0].Status, ranked[0].Reason, strings.Join(messages, "; "))
}

func balancerReady(svc *corev1.Service, host, field string) metav1.Condition {
	var ips, addresses []string
	for _, in := range svc.Status.LoadBalancer.Ingress {
		if in.Hostname != "" {
			addresses = append(addresses, in.Hostname)
		}
		if in.IP != "" {
			ips, addresses = append(ips, in.IP), append(addresses, in.IP)
		}
	}
	_, notIP := netip.ParseAddr(host)
	of := "the load balancer of Service " + svc.Name
	switch {
	case len(addresses) == 0:
		return balancerCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForLoadBalancer, of+" reports no address yet")
	case notIP != nil:
		return balancerCondition(metav1.ConditionTrue, lodiav1alpha1.ReasonReady, of+" reports "+listed(addresses))
	case len(ips) == 0:
		return balancerCondition(metav1.ConditionTrue, lodiav1alpha1.ReasonUnverified,
			fmt.Sprintf("%s reports the host names %s and no IP address, so %s.host %s cannot be compared with them", of, listed(addresses), field, host))
	case slices.ContainsFunc(ips, func(ip string) bool { return sameIP(ip, host) }):
		return balancerCondition(metav1.ConditionTrue, lodiav1alpha1.ReasonReady, of+" reports "+field+".host "+host)
	}
	return balancerCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonAddressMismatch,
		fmt.Sprintf("%s reports %s, not %s.host %s: the annotation of %s.annotations that asks the load balancer for it is missing or was ignored", of, listed(ips), field, host, field))
}

// sameIP parses both, since an ingress entry may spell an IP address in a form that is not canonical.
func sameIP(a, b string) bool {
	x, errX := netip.ParseAddr(a)
	y, errY := netip.ParseAddr(b)
	return errX == nil && errY == nil && x == y
}

// maxListed keeps a message short: nothing but the object's size bounds a Service's ingress.
const maxListed = 10

func listed(addresses []string) string {
	if len(addresses) > maxListed {
		return fmt.Sprintf("%s and %d more", strings.Join(addresses[:maxListed], ", "), len(addresses)-maxListed)
	}
	return strings.Join(addresses, ", ")
}

// nodePortEndpoint keeps the published address while any node still has it, Ready or not: the serving certificate, the kubeconfigs and every joined kubelet name it.
func (p *Parts) nodePortEndpoint(ctx context.Context, cp *lodiav1alpha1.ControlPlane, api, konnectivity *corev1.Service, memory *Memory, out *Exposed) error {
	range0, err := netip.ParsePrefix(string(cp.Spec.Networking.ServiceCIDRs[0]))
	if err != nil {
		return err
	}
	ipv6, now := range0.Addr().Is6(), time.Now()
	if !now.Before(memory.nodes.at.Add(nodesEvery)) {
		host, err := p.nodeAddress(ctx, cp.Status.Endpoint.APIServer.Host, ipv6)
		if err != nil {
			return err
		}
		memory.nodes = nodesLook{at: now, host: host}
	}
	// No event tells of a node.
	out.Again = memory.nodes.at.Add(nodesEvery).Sub(now)
	host := memory.nodes.host
	if host == "" {
		family := "IPv4"
		if ipv6 {
			family = "IPv6"
		}
		out.awaited = new(newCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForEndpoint,
			"no Ready node of the management cluster has an "+family+" InternalIP, the family of networking.serviceCIDRs[0]"))
		return nil
	}
	out.endpoint = &lodiav1alpha1.EndpointStatus{
		APIServer:    lodiav1alpha1.HostPort{Host: host, Port: nodePort(api, lodiav1alpha1.APIServerServicePort)},
		Konnectivity: lodiav1alpha1.HostPort{Host: host, Port: nodePort(konnectivity, konnectivityPort)},
		InCluster:    lodiav1alpha1.HostPort{Host: host, Port: nodePort(api, lodiav1alpha1.APIServerServicePort)},
	}
	return nil
}

// nodesLook is the last look at the nodes, and the address that it gave.
type nodesLook struct {
	at   time.Time
	host string
}

func (p *Parts) nodeAddress(ctx context.Context, published string, ipv6 bool) (string, error) {
	nodes := &corev1.NodeList{}
	if err := p.Reader.List(ctx, nodes); err != nil {
		return "", err
	}
	slices.SortFunc(nodes.Items, func(a, b corev1.Node) int { return strings.Compare(a.Name, b.Name) })
	first := ""
	for _, node := range nodes.Items {
		var internal []string
		for _, a := range node.Status.Addresses {
			if address, err := netip.ParseAddr(a.Address); a.Type == corev1.NodeInternalIP && err == nil && address.Is6() == ipv6 {
				internal = append(internal, a.Address)
			}
		}
		if published != "" && slices.Contains(internal, published) {
			return published, nil
		}
		ready := slices.ContainsFunc(node.Status.Conditions, func(c corev1.NodeCondition) bool {
			return c.Type == corev1.NodeReady && c.Status == corev1.ConditionTrue
		})
		if first == "" && ready && len(internal) > 0 {
			first = internal[0]
		}
	}
	return first, nil
}

func nodePort(svc *corev1.Service, port int32) int32 {
	if i := slices.IndexFunc(svc.Spec.Ports, func(p corev1.ServicePort) bool { return p.Port == port }); i >= 0 {
		return svc.Spec.Ports[i].NodePort
	}
	return 0
}

// restartHashes are by component, so that a change rolls only the one that mounts it.
func restartHashes(cp string, config []*corev1.ConfigMap) map[string]string {
	out := map[string]string{}
	for _, c := range config {
		for _, key := range slices.Sorted(maps.Keys(c.Data)) {
			sum := sha256.Sum256([]byte(c.Data[key]))
			out[mountedBy(cp, c)] += c.Name + "/" + key + "=" + hex.EncodeToString(sum[:]) + "\n"
		}
	}
	for component, lines := range out {
		sum := sha256.Sum256([]byte(lines))
		out[component] = hex.EncodeToString(sum[:])
	}
	return out
}

// controllerManagerHeld says that Health stops the controller manager on purpose
// (docs/decisions/controller-manager-hold.md).
func controllerManagerHeld(cp *lodiav1alpha1.ControlPlane) bool {
	return meta.IsStatusConditionTrue(cp.Status.Conditions, lodiav1alpha1.ConditionControllerManagerHeld)
}

// availability counts as available what Lodia stops on purpose (docs/decisions/conditions-report-availability.md).
// It takes a Deployment of each component.
func availability(deployments map[string]*appsv1.Deployment, held string, leaseHeld bool, exits map[string]string) metav1.Condition {
	var short, stalled []string
	unavailable := false
	for _, component := range components {
		d := deployments[component]
		want := ptr.Deref(d.Spec.Replicas, 1)
		if want == 0 && component == controllerManager && held != "" {
			short = append(short, held)
			continue
		}
		stopped := leaseHeld && component == controllerManager && d.Status.ReadyReplicas == 0
		refused := refusedReplica(d)
		switch {
		case stopped:
			short = append(short, fmt.Sprintf("%s has 0 of %d replicas ready while Lodia holds its leader Lease%s", component, want, refused))
		case d.Status.ReadyReplicas < want:
			short = append(short, fmt.Sprintf("%s has %d of %d replicas ready%s", component, d.Status.ReadyReplicas, want, refused))
		case refused != "":
			short = append(short, component+"'s next pod is refused"+refused)
		}
		if exit, ok := exits[component]; ok {
			short = append(short, component+"'s "+exit)
		}
		if stopped {
			continue
		}
		unavailable = unavailable || d.Status.ReadyReplicas == 0
		if d.Status.ObservedGeneration == d.Generation && slices.ContainsFunc(d.Status.Conditions, func(c appsv1.DeploymentCondition) bool {
			return c.Type == appsv1.DeploymentProgressing && c.Status == corev1.ConditionFalse && c.Reason == timedOutReason
		}) {
			stalled = append(stalled, "the rollout of Deployment "+d.Name+" passed its progress deadline")
		}
	}
	switch {
	// Also while every component serves: a change that is under way fails on this reason.
	case len(stalled) > 0:
		status := metav1.ConditionTrue
		if unavailable {
			status = metav1.ConditionFalse
		}
		return newCondition(status, lodiav1alpha1.ReasonProgressDeadlineExceeded, strings.Join(append(stalled, short...), "; "))
	case unavailable:
		return newCondition(metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable, strings.Join(short, "; "))
	case len(short) > 0:
		return newCondition(metav1.ConditionTrue, lodiav1alpha1.ReasonReady, strings.Join(short, "; "))
	}
	return newCondition(metav1.ConditionTrue, lodiav1alpha1.ReasonReady, "every replica of kube-apiserver, kube-controller-manager and kube-scheduler is ready")
}

// refusedReplica is what the API server says of a pod of d that it refuses, after a colon, and empty once it takes one.
func refusedReplica(d *appsv1.Deployment) string {
	for _, c := range d.Status.Conditions {
		if c.Type == appsv1.DeploymentReplicaFailure && c.Status == corev1.ConditionTrue && c.Reason == failedCreateReason {
			return ": " + apistatus.Line(c.Message)
		}
	}
	return ""
}

// controlled are the Deployments of the ControlPlane by component, as the cache has them.
func (p *Parts) controlled(ctx context.Context, cp *lodiav1alpha1.ControlPlane) (map[string]*appsv1.Deployment, error) {
	out := map[string]*appsv1.Deployment{}
	for _, component := range components {
		d, err := p.deployment(ctx, cp, component)
		if err != nil {
			return nil, err
		}
		if d != nil {
			out[component] = d
		}
	}
	return out, nil
}

// deployment is nil where the cache has none of the ControlPlane's.
func (p *Parts) deployment(ctx context.Context, cp *lodiav1alpha1.ControlPlane, component string) (*appsv1.Deployment, error) {
	d := &appsv1.Deployment{}
	if err := p.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: deploymentName(cp.Name, component)}, d); err != nil {
		return nil, client.IgnoreNotFound(err)
	}
	if !metav1.IsControlledBy(d, cp) {
		return nil, nil
	}
	return d, nil
}

// componentReports starts from the previous reports, also for a Deployment that is gone.
func componentReports(cp *lodiav1alpha1.ControlPlane, controlled map[string]*appsv1.Deployment, now time.Time) *lodiav1alpha1.ComponentsStatus {
	var previous lodiav1alpha1.ComponentsStatus
	if cp.Status.Components != nil {
		previous = *cp.Status.Components
	}
	out := &lodiav1alpha1.ComponentsStatus{}
	for _, component := range components {
		*slot(out, component) = rolledOut(controlled[component], component, *slot(&previous, component), now)
	}
	if *out == (lodiav1alpha1.ComponentsStatus{}) {
		return nil
	}
	return out
}

func slot(c *lodiav1alpha1.ComponentsStatus, component string) *lodiav1alpha1.ComponentStatus {
	switch component {
	case apiServer:
		return &c.APIServer
	case controllerManager:
		return &c.ControllerManager
	}
	return &c.Scheduler
}

// rolledOut reports the version once no pod of an older template takes a new connection, since other parts follow the API server's (docs/decisions/upgrade-order.md).
// restartTime waits for the last of them to be gone, since one that terminates still holds its connections.
func rolledOut(d *appsv1.Deployment, component string, previous lodiav1alpha1.ComponentStatus, now time.Time) lodiav1alpha1.ComponentStatus {
	status := lodiav1alpha1.ComponentStatus{Version: previous.Version, RestartTime: previous.RestartTime}
	if d == nil {
		if status != (lodiav1alpha1.ComponentStatus{}) {
			status.RolloutCount = lodiav1alpha1.RolloutCount{DesiredReplicas: new(int32(0)), ReadyReplicas: new(int32(0))}
		}
		return status
	}
	status.RolloutCount = rolloutCount(d)
	if complete(d) && endsIn(d, now) == 0 {
		status.Version = imageVersion(d, component)
	}
	at := contract.RestartTime(d.Spec.Template.Annotations)
	if rolledOutWhole(d) && d.Status.Replicas > 0 && at.After(ptr.Deref(previous.RestartTime, metav1.Time{}).Time) {
		status.RestartTime = new(metav1.NewTime(at))
	}
	return status
}

const lostNode = "https://docs.lodia.io/operate/troubleshooting/#a-node-of-the-management-cluster-is-lost"

// lingering notes each restart that waits for a pod past its time to end, since on a lost node one never goes.
// No rotation waits for the scheduler's.
func lingering(deployments map[string]*appsv1.Deployment, reported *lodiav1alpha1.ComponentsStatus, now time.Time) []metav1.Condition {
	var notes []metav1.Condition
	for _, component := range []string{apiServer, controllerManager} {
		d := deployments[component]
		if d == nil || !complete(d) || rolledOutWhole(d) || endsIn(d, now) > 0 {
			continue
		}
		if at := slot(reported, component).RestartTime; contract.RestartTime(d.Spec.Template.Annotations).After(ptr.Deref(at, metav1.Time{}).Time) {
			notes = append(notes, metav1.Condition{Message: "a rotation that restarts " + component + " waits for every pod of it" + terminating(d) + ": if their node is lost, see " + lostNode})
		}
	}
	return notes
}

// restarted is record with its completionTime, once no pod of an older template is left in any component.
func restarted(record lodiav1alpha1.MemberRestoreStatus, deployments map[string]*appsv1.Deployment, now time.Time) *lodiav1alpha1.MemberRestoreStatus {
	if record == (lodiav1alpha1.MemberRestoreStatus{}) || record.CompletionTime != nil {
		return nil
	}
	for _, component := range components {
		if d := deployments[component]; d == nil || !rolledOutWhole(d) || restartedFor(d) != annotated(record.DetectionTime) {
			return nil
		}
	}
	record.CompletionTime = &metav1.Time{Time: now}
	return &record
}

// imageVersion is the tag of the component's image, which versions.For makes of a Kubernetes version.
func imageVersion(d *appsv1.Deployment, component string) string {
	for _, c := range d.Spec.Template.Spec.Containers {
		if c.Name == component {
			_, version, _ := strings.Cut(c.Image, ":")
			return version
		}
	}
	return ""
}

// rolloutCount counts as updated the available replicas of the template.
// The older ones are taken off, since a surge keeps them available until the new ones are.
func rolloutCount(d *appsv1.Deployment) lodiav1alpha1.RolloutCount {
	s, total := d.Status, ptr.Deref(d.Spec.Replicas, 1)
	count := lodiav1alpha1.RolloutCount{DesiredReplicas: new(total), ReadyReplicas: new(min(s.ReadyReplicas, total))}
	if s.ObservedGeneration == d.Generation {
		count.UpdatedReplicas = new(max(0, min(s.UpdatedReplicas, s.AvailableReplicas-(s.Replicas-s.UpdatedReplicas))))
	}
	return count
}

func deletePodDisruptionBudgets(ctx context.Context, cp *lodiav1alpha1.ControlPlane, pass *objectwrite.Pass) error {
	for _, component := range components {
		if err := pass.Delete(ctx, &policyv1.PodDisruptionBudget{
			TypeMeta:   metav1.TypeMeta{APIVersion: "policy/v1", Kind: "PodDisruptionBudget"},
			ObjectMeta: metav1.ObjectMeta{Namespace: cp.Namespace, Name: deploymentName(cp.Name, component)},
		}); err != nil {
			return err
		}
	}
	return nil
}

// repairs are the annotations of a pod template that restart a component on a held tenant, past a refused write and beside a lost key, too
// (docs/decisions/upgrades-and-maintenance-windows.md).
var repairs = []string{lodiav1alpha1.MemberRestoreDetectionTimeAnnotation, lodiav1alpha1.RestartTimeAnnotation, secretTimesAnnotation}

// repairing patches those annotations alone: an apply of a part of the object would remove its other fields.
// It leaves out a Deployment whose pods mount one of the Secrets unusable.
func repairing(render *appsv1.Deployment, unusable []string) func(client.Object) ([]byte, error) {
	return func(stored client.Object) ([]byte, error) {
		template := stored.(*appsv1.Deployment).Spec.Template
		if slices.ContainsFunc(template.Spec.Volumes, func(v corev1.Volume) bool { return v.Secret != nil && slices.Contains(unusable, v.Secret.SecretName) }) {
			return nil, nil
		}
		values := map[string]string{}
		for _, a := range repairs {
			if v := render.Spec.Template.Annotations[a]; v != "" && template.Annotations[a] != v {
				values[a] = v
			}
		}
		// Which Secrets the pods ask for is a part of the render, and alone it restarts nobody before the rest of that goes out.
		if values[lodiav1alpha1.RestartTimeAnnotation] == "" && sameTimes(render.Spec.Template.Annotations[secretTimesAnnotation], template.Annotations[secretTimesAnnotation]) {
			delete(values, secretTimesAnnotation)
		}
		if len(values) == 0 {
			return nil, nil
		}
		return json.Marshal(map[string]any{"spec": map[string]any{"template": map[string]any{"metadata": map[string]any{"annotations": values}}}})
	}
}

// sameTimes says that next asks for no Secret of asked as of another time.
func sameTimes(next, asked string) bool {
	before := strings.Split(asked, ",")
	return !slices.ContainsFunc(strings.Split(next, ","), func(each string) bool {
		flag, _, _ := strings.Cut(each, "=")
		return !slices.Contains(before, each) && strings.Contains(","+asked, ","+flag+"=")
	})
}

func newCondition(status metav1.ConditionStatus, reason, message string) metav1.Condition {
	return metav1.Condition{Type: lodiav1alpha1.ConditionAPIServerReady, Status: status, Reason: reason, Message: message}
}

func balancerCondition(status metav1.ConditionStatus, reason, message string) metav1.Condition {
	return metav1.Condition{Type: lodiav1alpha1.ConditionLoadBalancerReady, Status: status, Reason: reason, Message: message}
}
