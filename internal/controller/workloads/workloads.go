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
	"sync"
	"time"

	"github.com/distribution/reference"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/types"
	apiserverv1 "k8s.io/apiserver/pkg/apis/apiserver/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/authnconfig"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/egress"
	"go.lodia.io/lodia/internal/fence"
	"go.lodia.io/lodia/internal/objectwrite"
	"go.lodia.io/lodia/internal/ownership"
	"go.lodia.io/lodia/internal/restore"
	"go.lodia.io/lodia/internal/statuswrite"
	"go.lodia.io/lodia/internal/versions"
)

const (
	// timedOutReason is the Deployment controller's reason for a rollout past its progress deadline
	// (https://github.com/kubernetes/kubernetes/blob/v1.37.1/pkg/controller/deployment/util/deployment_util.go#L85-L86).
	timedOutReason = "ProgressDeadlineExceeded"

	// maxVersion is the MaxLength of version in status.components.
	maxVersion = 16

	// nodesEvery is how often the nodes are listed for a ControlPlane whose endpoint is one of theirs.
	nodesEvery = time.Minute

	// componentPods is more than a template can have: five replicas, and five that a scale-down still deletes.
	componentPods = 16
	exitsAgain    = 15 * time.Second
	exitsAtMost   = 5 * time.Minute

	// exitedOnError is the reason that a container runtime gives an exit with an error, but not one at the memory limit
	// (https://github.com/containerd/containerd/blob/v2.4.2/internal/cri/server/helpers.go#L52-L59).
	exitedOnError = "Error"
)

var (
	releaseTag = regexp.MustCompile(`^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$`)
	// fatalLine is klog's at level F (https://github.com/kubernetes/klog/blob/v2.140.0/internal/buffer/buffer.go#L132-L153).
	fatalLine = regexp.MustCompile(`^F[0-9]{4} [0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{6} +[0-9]+ [^ ]+:[0-9]+\] `)
	// goFatal is how Go's runtime begins a panic or a fatal error
	// (https://github.com/golang/go/blob/go1.27.4/src/runtime/panic.go#L734-L755, https://github.com/golang/go/blob/go1.27.4/src/runtime/panic.go#L1236-L1270).
	goFatal = regexp.MustCompile(`^(panic|fatal error): `)
)

// Parts are the two parts of a pass that build a ControlPlane's workloads: Expose, and then Deploy with what that found.
// A part that waits or fails stops nothing but itself.
// Messages are built from the state alone, never from an error, so a pass that changes nothing writes nothing.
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
	// Secrets gives the data of a Secret, which the cache leaves out.
	Secrets client.Reader
	// Manager is the field manager of every write.
	Manager string

	writes   sync.Mutex
	gateways map[types.NamespacedName]*fence.Fence
}

// Memory is what the passes over one ControlPlane, of which there is one at a time, leave the next.
// Nothing in it is needed to go on.
type Memory struct {
	validations []validation
	nodes       nodesLook
	exits       map[string]exitLook
	// replaceAfter is until when a document that came too early stays, so that an API server's slow clock does not have it replaced on every pass.
	replaceAfter time.Time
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
	standing, complete := writes.Refusals(f.conditionType)
	found.Refused, found.Untold = append(standing, found.Refused...), !complete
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

// refused says whether the pass has to come back for a refusal, whose end no event tells of.
func (f *finding) refused(writes *objectwrite.Pass) bool {
	if f == nil {
		return false
	}
	standing, _ := writes.Refusals(f.conditionType)
	return len(standing) > 0
}

// soonest takes 0 for no time.
func soonest(each ...time.Duration) time.Duration {
	var least time.Duration
	for _, d := range each {
		if d > 0 && (least == 0 || d < least) {
			least = d
		}
	}
	return least
}

// Exposed is what the Services and the routes leave.
type Exposed struct {
	// Err holds the refusals, too, and Again is when the part wants to come back.
	Err   error
	Again time.Duration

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
	// tries are what a held pass has yet to try.
	tries []objectwrite.Object
}

// Lay puts what was found over next, a copy of the ControlPlane.
func (e *Exposed) Lay(next *lodiav1alpha1.ControlPlane, writes *objectwrite.Pass) {
	if e.endpoint != nil {
		next.Status.Endpoint = *e.endpoint
	}
	e.balancer.report(next, e.generation, writes)
	e.routes.report(next, e.generation, writes)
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
		out.tries = append(out.tries, objectwrite.Object{Render: s.svc, Condition: reported})
	}
	stored := true
	results := writes.Apply(ctx, out.tries...)
	for i, result := range results {
		if result.Stored == nil {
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
	// Err holds the refusals, too, and Again is when either part wants to come back.
	Err   error
	Again time.Duration

	generation int64
	apiServer  finding
	// known says that the part got to what follows.
	known      bool
	rollouts   map[string]Rollout
	components *lodiav1alpha1.ComponentsStatus
	issuers    []lodiav1alpha1.ServiceAccountIssuer
}

// Rollouts are of the Deployments as the part left them, and those of before while it failed too soon to tell.
func (d *Deployed) Rollouts(before map[string]Rollout) map[string]Rollout {
	if d.known {
		return d.rollouts
	}
	return before
}

// Lay puts what was found over next, a copy of the ControlPlane.
func (d *Deployed) Lay(next *lodiav1alpha1.ControlPlane, writes *objectwrite.Pass) {
	if d.known {
		next.Status.Components, next.Status.ServiceAccount.Issuers = d.components, d.issuers
	}
	d.apiServer.report(next, d.generation, writes)
}

// Deploy writes the rest: the public documents, the files, the NetworkPolicies, the Deployments and their budgets.
// It ends with the dry runs of both parts.
func (p *Parts) Deploy(ctx context.Context, cp *lodiav1alpha1.ControlPlane, writes *objectwrite.Pass, memory *Memory, exposed *Exposed) *Deployed {
	out := &Deployed{generation: cp.Generation, apiServer: finding{conditionType: lodiav1alpha1.ConditionAPIServerReady}}
	tries, err := p.deploy(ctx, cp, writes, memory, exposed, out)
	var tried objectwrite.Trial
	unanswered := writes.Try(ctx, &tried, append(slices.Clone(exposed.tries), tries...)...)
	out.Err = errors.Join(err, unanswered, tried.Refusals)
	out.apiServer.found.Behind = out.apiServer.found.Behind || p.Held(cp) || unanswered != nil
	out.Again = soonest(out.Again, exposed.Again)
	if out.apiServer.refused(writes) || exposed.balancer.refused(writes) || exposed.routes.refused(writes) {
		out.Again = soonest(out.Again, time.Minute)
	}
	return out
}

// Rollout is what the Deployment of a component says of itself.
type Rollout struct {
	// Revision is the operator revision that rendered it.
	Revision string
	Count    lodiav1alpha1.RolloutCount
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
		rollout := Rollout{Revision: d.Annotations[lodiav1alpha1.OperatorRevisionAnnotation], Count: rolloutCount(d)}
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
	// data are the data hashes of the Secrets that a component reads once, and unhashed those that lack one.
	data     map[string]string
	unhashed []string
	// reduction is the time of the last loss of client trust.
	reduction *metav1.Time
	// unreleased says what the release of a restored ControlPlane waits for, and note what the count says of its controller manager.
	unreleased []string
	note       string
}

func (p *Parts) read(ctx context.Context, cp *lodiav1alpha1.ControlPlane, now time.Time) (*inputs, error) {
	in := &inputs{}
	var err error
	if in.deployments, err = p.controlled(ctx, cp); err != nil {
		return nil, err
	}
	in.issuers = p.issuerInputs(cp, in.deployments[apiServer], now)
	in.images, in.target, in.report = imagesOf(cp)
	if a := cp.Spec.Addons; in.target == "" && a != nil && a.Konnectivity != nil {
		if in.images, err = versions.PinKonnectivity(in.images, a.Konnectivity.Version); err != nil {
			return nil, err
		}
	}
	if in.data, in.unhashed, err = p.dataHashes(ctx, cp); err != nil {
		return nil, err
	}
	if in.reduction, err = p.trustReduction(ctx, cp, in.deployments[apiServer]); err != nil {
		return nil, err
	}
	in.unreleased, in.note, err = p.release(ctx, cp)
	return in, err
}

// awaited is what keeps the Deployments from being written, and nil where nothing does.
func (in *inputs) awaited(cp *lodiav1alpha1.ControlPlane, exposed *Exposed) *metav1.Condition {
	waiting := func(reason, message string) *metav1.Condition {
		return new(newCondition(metav1.ConditionFalse, reason, message))
	}
	notTrue := func(conditionType string) string {
		return fmt.Sprintf("%s is not True for generation %d", conditionType, cp.Generation)
	}
	switch {
	case exposed.awaited != nil:
		return exposed.awaited
	case in.target != "":
		return waiting(lodiav1alpha1.ReasonWaitingForTarget, in.target)
	case !statuswrite.TrueAt(cp, lodiav1alpha1.ConditionCertificatesReady):
		return waiting(lodiav1alpha1.ReasonWaitingForCertificates, notTrue(lodiav1alpha1.ConditionCertificatesReady))
	case !statuswrite.TrueAt(cp, lodiav1alpha1.ConditionDatastoreReady):
		return waiting(lodiav1alpha1.ReasonWaitingForDatastore, notTrue(lodiav1alpha1.ConditionDatastoreReady))
	case len(cp.Status.Datastore.EtcdServers) == 0:
		return waiting(lodiav1alpha1.ReasonWaitingForDatastore, "status.datastore.etcdServers names no etcd server yet")
	case len(in.unhashed) > 0:
		return waiting(lodiav1alpha1.ReasonWaitingForCertificates, "the Secrets that the control plane reads once are missing or have no data hash yet: "+strings.Join(in.unhashed, ", "))
	}
	return nil
}

// deploy returns what a held pass has yet to try.
func (p *Parts) deploy(ctx context.Context, cp *lodiav1alpha1.ControlPlane, writes *objectwrite.Pass, memory *Memory, exposed *Exposed, out *Deployed) ([]objectwrite.Object, error) {
	found, held := &out.apiServer.found, p.Held(cp)
	in, err := p.read(ctx, cp, time.Now())
	if err != nil {
		found.Behind = true
		return nil, err
	}
	// Decided before anything that can wait, since a wait reports them, too.
	pub, pubErr := p.publish(ctx, cp, writes, memory, in.issuers.wanted, in.issuers.list(), in.issuers.now)
	in.issuers.unpublished, in.issuers.documents = pub.waits, pub.unserved
	plan := planIssuers(in.issuers)
	awaited := in.awaited(cp, exposed)
	files, filesErr := p.files(ctx, cp, plan, memory, awaited == nil && !held)

	rendered := filesErr == nil && exposed.endpoint != nil && in.target == "" && len(cp.Status.Datastore.EtcdServers) > 0 && len(in.unhashed) == 0
	policies := objects(networkPolicies(cp, p.Network))
	config := files.written
	if in.report != "" {
		config, err = withoutStoredSchedulerFile(ctx, cp, writes, config)
	}
	rest := objects(config)
	if rendered {
		rest = append(rest, p.deployments(cp, in, plan, files, exposed.endpoint)...)
	}
	rest = append(rest, objects(podDisruptionBudgets(cp))...)
	tries := slices.Concat(policies, rest)
	var results []objectwrite.Result
	blocked := awaited != nil || !rendered
	if blocked {
		results = append(writes.Apply(ctx, policies...), writes.Look(ctx, rest...)...)
	} else {
		results = writes.Apply(ctx, tries...)
	}
	if rendered && in.report == "" {
		writes.Whole(out.apiServer.conditionType)
	}
	refusals, failed := objectwrite.Errors(results)
	failed = errors.Join(failed, err, filesErr)

	applied := false
	for i, result := range results {
		d, ok := tries[i].Render.(*appsv1.Deployment)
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
	if !blocked && !held && !audited(cp) && applied {
		failed = errors.Join(failed, deleteAuditPolicy(ctx, cp, writes, in.deployments[apiServer]))
	}

	stored := in.deployments[apiServer]
	out.known, out.issuers = true, plan.left(stored)
	stepping := len(contract.SteppingIssuers(out.issuers)) > 0
	out.rollouts = rolloutsOf(in.deployments)
	out.components = componentReports(cp, in.deployments, in.reduction, stepping)
	exits, look := p.exits(ctx, cp, in.deployments, memory, time.Now())
	out.Again = soonest(plan.requeue, pub.requeue, look)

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
	found.Notes = plan.notes(cp, out.issuers, stored, files.pending)
	unpublished := pubErr != nil && pub.unserved == ""
	// Until its last step an edit of the issuers must not read as taken up.
	found.Behind = failed != nil || exposed.failed || unpublished || stepping || len(files.pending) > 0
	return tries, errors.Join(pubErr, refusals, failed)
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
	// A Deployment that asks for replicas records the release for good, whoever scaled it.
	released := len(in.unreleased) == 0 || manager != nil && ptr.Deref(manager.Spec.Replicas, 1) > 0
	r := rendering{
		cp:          cp,
		images:      in.images,
		signerImage: p.SignerImage,
		execImage:   p.ExecImage,
		revision:    p.Revision,
		endpoint:    endpoint,
		etcd:        cp.Status.Datastore.EtcdServers,
		hashes:      restartHashes(cp.Name, in.data, files.hashed),
		network:     p.Network,
		defaults:    p.Resources,
		issuers:     plan.render,
		held:        !released,
		reduction:   in.reduction,
	}
	rendered := r.deployments()
	if in.report != "" {
		rendered = []*appsv1.Deployment{r.apiServer()}
	}
	out := objects(rendered)
	for i, d := range rendered {
		out[i].Repair = repairing(d)
		out[i].Held = func(ctx context.Context) (client.Object, error) {
			stored, err := p.storedFiles(ctx, cp, files.hashed)
			if err != nil {
				return nil, err
			}
			created := r
			created.hashes = restartHashes(cp.Name, in.data, stored)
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
	if out.refused, err = memory.refusal(cp, plan.checked, config); err != nil {
		return out, err
	}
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

func (m *Memory) refusal(cp *lodiav1alpha1.ControlPlane, issuers []string, config []*corev1.ConfigMap) (string, error) {
	file := named(config, cp, "authentication-config").Data[authenticationFile]
	// The refusal of a ConfigMap would keep the Deployment that mounts it from being written.
	if size := len(file); size > configMapData {
		return notWritten + fmt.Sprintf("its file of %d bytes does not fit the %d a ConfigMap holds", size, configMapData), nil
	}
	err := m.validate(file, issuers, named(config, cp, "egress-selector").Data[egressFile])
	var invalid *authnconfig.Invalid
	if !errors.As(err, &invalid) {
		return "", err
	}
	return notWritten + invalid.Error(), nil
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
	keeps      = "another owner keeps "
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
		err := memory.validate(stored.Data[authenticationFile], plan.accepted(), named(config, cp, "egress-selector").Data[egressFile])
		if _, invalid := errors.AsType[*authnconfig.Invalid](err); invalid {
			break
		}
		if err != nil {
			return nil, "", err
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

// storedFiles are hashed with these two files as stored: a Deployment that a held pass creates mounts those, and the grant's write has to roll it.
func (p *Parts) storedFiles(ctx context.Context, cp *lodiav1alpha1.ControlPlane, hashed []*corev1.ConfigMap) ([]*corev1.ConfigMap, error) {
	out := slices.Clone(hashed)
	for _, suffix := range []string{"audit-policy", "scheduler-config"} {
		file := named(out, cp, suffix)
		if file == nil {
			continue
		}
		stored := &corev1.ConfigMap{}
		switch err := p.Reader.Get(ctx, client.ObjectKeyFromObject(file), stored); {
		case apierrors.IsNotFound(err):
		case err != nil:
			return nil, fmt.Errorf("read ConfigMap %s: %w", file.Name, err)
		case ownership.ControlledElsewhere(stored, cp) == nil:
			out[slices.Index(out, file)] = stored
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

func (m *Memory) validate(data string, issuers []string, egress string) error {
	listed, err := json.Marshal(issuers)
	if err != nil {
		return err
	}
	sum, egressSum := sha256.Sum256([]byte(data)), sha256.Sum256([]byte(egress))
	key := hex.EncodeToString(sum[:]) + "/" + string(listed) + "/" + hex.EncodeToString(egressSum[:])
	if i := slices.IndexFunc(m.validations, func(v validation) bool { return v.key == key }); i >= 0 {
		return m.validations[i].err
	}
	err = authnconfig.Validate([]byte(data), issuers, []byte(egress))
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

// deleteAuditPolicy waits until every replica runs a template that does not mount the policy: one of an older template would not start without it.
func deleteAuditPolicy(ctx context.Context, cp *lodiav1alpha1.ControlPlane, pass *objectwrite.Pass, d *appsv1.Deployment) error {
	if count := rolloutCount(d); count.UpdatedReplicas == nil || *count.UpdatedReplicas != *count.DesiredReplicas {
		return nil
	}
	return pass.Delete(ctx, &corev1.ConfigMap{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"}, ObjectMeta: metav1.ObjectMeta{Namespace: cp.Namespace, Name: cp.Name + "-audit-policy"}})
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

// exitLook is the last look at the pods of a component.
type exitLook struct {
	at time.Time
	// generation is the Deployment's.
	generation int64
	line       string
}

// exitDue is when to look for the exit of a new replica that is not available.
// The time doubles with each look, as the kubelet's does between restarts, from 10 seconds to five minutes
// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/kubelet/kubelet.go#L172-L173, https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/kubelet/apis/config/v1beta1/defaults.go#L45).
func exitDue(d *appsv1.Deployment, last exitLook) time.Time {
	var progressed time.Time
	next := exitsAgain
	if i := slices.IndexFunc(d.Status.Conditions, func(c appsv1.DeploymentCondition) bool { return c.Type == appsv1.DeploymentProgressing }); i >= 0 {
		// Past its deadline, by default ten minutes
		// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/apis/apps/v1/defaults.go#L69-L72),
		// a rollout has waited long enough for this.
		next = exitsAtMost
		// lastUpdateTime is when the rollout last progressed
		// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/controller/deployment/progress.go#L63-L84).
		if c := d.Status.Conditions[i]; c.Reason != timedOutReason {
			progressed = c.LastUpdateTime.Time
			next = min(exitsAtMost, max(exitsAgain, last.at.Sub(progressed)+exitsAgain))
		}
	}
	// A new process looks at once at what has stood still.
	if last.at.IsZero() || last.generation != d.Generation {
		return progressed.Add(exitsAgain)
	}
	return last.at.Add(next)
}

// exits are by component, and the time is until the next look.
// Between two looks the line of the last one stands, and it goes once the component is whole.
func (p *Parts) exits(ctx context.Context, cp *lodiav1alpha1.ControlPlane, deployments map[string]*appsv1.Deployment, memory *Memory, now time.Time) (map[string]string, time.Duration) {
	looks, out := map[string]exitLook{}, map[string]string{}
	var again time.Duration
	for component, d := range deployments {
		if !newReplicaUnavailable(d) {
			continue
		}
		last := memory.exits[component]
		if !now.Before(exitDue(d, last)) {
			last.at, last.generation = now, d.Generation
			pods, err := p.currentPods(ctx, cp, d, component)
			if err != nil {
				// The next look reads them again.
				logf.FromContext(ctx).Error(err, "read the pods of a new replica not available", "component", component)
			} else {
				last.line = newestExit(pods, component)
			}
		}
		looks[component] = last
		if last.line != "" {
			out[component] = last.line
		}
		again = soonest(again, exitDue(d, last).Sub(now))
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
		if t == nil || !pod.DeletionTimestamp.IsZero() || podReady(pod) || newest != nil && !newer(pod, newest) {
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
	// Never quoted, since a pod that an older Lodia rendered without the policy File has its log as its message.
	if slices.Contains(tenantsLogged, container) {
		// The log has the cause of an error, and not of an exit at the memory limit or on the SIGTERM after a failed probe.
		if ended.Reason == exitedOnError {
			exit += "; the reason is in the previous log of its " + container + " container"
		}
		return exit
	}
	if line := exitLine(ended.Message); line != "" {
		exit += ": " + quoted(line)
	}
	return exit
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
		// The gate and the scheduler's install end with 0 in every pod that got past them, but a sidecar does so on the SIGTERM after a failed probe.
		if t == nil || !sidecar && t.ExitCode == 0 || last != nil && !t.FinishedAt.After(last.FinishedAt.Time) {
			continue
		}
		name, last = status.Name, t
	}
	return name, last
}

func podReady(pod *corev1.Pod) bool {
	return slices.ContainsFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool {
		return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue
	})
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

// dataHashes are those of the Secrets that a component reads once, and the names of those that lack one.
func (p *Parts) dataHashes(ctx context.Context, cp *lodiav1alpha1.ControlPlane) (map[string]string, []string, error) {
	data := map[string]string{}
	var unhashed []string
	for _, name := range restartOnlyNames(cp.Name) {
		secret := &metav1.PartialObjectMetadata{}
		secret.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Secret"))
		if err := client.IgnoreNotFound(p.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: name}, secret)); err != nil {
			return nil, nil, err
		}
		data[name] = secret.Annotations[lodiav1alpha1.DataHashAnnotation]
		if data[name] == "" && !slices.Contains(unhashed, name) {
			unhashed = append(unhashed, name)
		}
	}
	slices.Sort(unhashed)
	return data, unhashed, nil
}

// trustReduction is the latest of three times, so that a bundle that is gone never moves the template back.
func (p *Parts) trustReduction(ctx context.Context, cp *lodiav1alpha1.ControlPlane, stored *appsv1.Deployment) (*metav1.Time, error) {
	var latest *metav1.Time
	if c := cp.Status.Components; c != nil {
		latest = c.APIServer.ClientTrustReductionTime
	}
	bundle := &metav1.PartialObjectMetadata{}
	bundle.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Secret"))
	err := p.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: lodiav1alpha1.ClientCASecret.Name(cp.Name)}, bundle)
	if client.IgnoreNotFound(err) != nil {
		return nil, err
	}
	values := []string{bundle.Annotations[lodiav1alpha1.ClientTrustReductionTimeAnnotation]}
	if stored != nil {
		values = append(values, stored.Spec.Template.Annotations[lodiav1alpha1.ClientTrustReductionTimeAnnotation])
	}
	for _, value := range values {
		if at, err := time.Parse(time.RFC3339, value); err == nil && (latest == nil || at.After(latest.Time)) {
			latest = &metav1.Time{Time: at}
		}
	}
	return latest, nil
}

// restartHashes are by component, so that a change rolls only the one that mounts it.
func restartHashes(cp string, data map[string]string, config []*corev1.ConfigMap) map[string]string {
	out := map[string]string{}
	for _, component := range components {
		h := sha256.New()
		for _, c := range config {
			if mountedBy(cp, c) != component {
				continue
			}
			for _, key := range slices.Sorted(maps.Keys(c.Data)) {
				sum := sha256.Sum256([]byte(c.Data[key]))
				h.Write([]byte(c.Name + "/" + key + "=" + hex.EncodeToString(sum[:]) + "\n"))
			}
		}
		for _, s := range restartOnly[component] {
			h.Write([]byte(s.Name(cp) + "=" + data[s.Name(cp)] + "\n"))
		}
		out[component] = hex.EncodeToString(h.Sum(nil))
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
		exit, exited := exits[component]
		if leaseHeld && component == controllerManager && d.Status.ReadyReplicas == 0 {
			short = append(short, fmt.Sprintf("%s has 0 of %d replicas ready while Lodia holds its leader Lease", component, want))
			if exited {
				short = append(short, component+"'s "+exit)
			}
			continue
		}
		if d.Status.ReadyReplicas < want {
			short = append(short, fmt.Sprintf("%s has %d of %d replicas ready", component, d.Status.ReadyReplicas, want))
		}
		if exited {
			short = append(short, component+"'s "+exit)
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

// controlled are the Deployments of the ControlPlane by component, as the cache has them.
func (p *Parts) controlled(ctx context.Context, cp *lodiav1alpha1.ControlPlane) (map[string]*appsv1.Deployment, error) {
	out := map[string]*appsv1.Deployment{}
	for _, component := range components {
		d := &appsv1.Deployment{}
		if err := p.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: deploymentName(cp.Name, component)}, d); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return nil, err
		}
		if metav1.IsControlledBy(d, cp) {
			out[component] = d
		}
	}
	return out, nil
}

// componentReports starts from the previous reports, also for a Deployment that is gone.
func componentReports(cp *lodiav1alpha1.ControlPlane, controlled map[string]*appsv1.Deployment, reduction *metav1.Time, stepping bool) *lodiav1alpha1.ComponentsStatus {
	var previous lodiav1alpha1.ComponentsStatus
	if cp.Status.Components != nil {
		previous = *cp.Status.Components
	}
	out := &lodiav1alpha1.ComponentsStatus{}
	for _, component := range components {
		d := controlled[component]
		report := rolledOut(d, component, *slot(&previous, component), rollsFor(cp, component))
		if stepping && component == apiServer && d != nil && report.UpdatedReplicas != nil {
			// The step waits for every older pod, also one that terminates, which a ReplicaSet does not count
			// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/controller/replicaset/replica_set_utils.go#L138).
			// A surge reports the new replicas updated beside the old ones
			// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/controller/deployment/rolling.go#L38-L56).
			s := d.Status
			report.UpdatedReplicas = new(max(0, *report.UpdatedReplicas-ptr.Deref(s.TerminatingReplicas, 0)-(s.Replicas-s.UpdatedReplicas)))
		}
		*slot(out, component) = report
		if component == apiServer {
			out.APIServer.ClientTrustReductionTime = rolledOutFor(d, previous.APIServer.ClientTrustReductionTime, reduction)
		}
	}
	if *out == (lodiav1alpha1.ComponentsStatus{}) {
		return nil
	}
	return out
}

func slot(c *lodiav1alpha1.ComponentsStatus, component string) *lodiav1alpha1.ComponentStatus {
	switch component {
	case apiServer:
		return &c.APIServer.ComponentStatus
	case controllerManager:
		return &c.ControllerManager
	}
	return &c.Scheduler
}

// rolledOut reports the version once every replica runs the template.
// Like `kubectl rollout status` it does not wait for old pods that still terminate.
func rolledOut(d *appsv1.Deployment, component string, previous lodiav1alpha1.ComponentStatus, rendered *metav1.Time) lodiav1alpha1.ComponentStatus {
	if d == nil {
		if previous.Version == "" && previous.MemberRestoreDetectionTime == nil {
			return lodiav1alpha1.ComponentStatus{}
		}
		none := lodiav1alpha1.RolloutCount{DesiredReplicas: new(int32(0)), ReadyReplicas: new(int32(0))}
		return lodiav1alpha1.ComponentStatus{RolloutCount: none, Version: previous.Version, MemberRestoreDetectionTime: previous.MemberRestoreDetectionTime}
	}
	status := lodiav1alpha1.ComponentStatus{RolloutCount: rolloutCount(d), Version: previous.Version, MemberRestoreDetectionTime: previous.MemberRestoreDetectionTime}
	if status.UpdatedReplicas != nil && *status.UpdatedReplicas == *status.DesiredReplicas {
		if version := imageVersion(d, component); version != "" {
			status.Version = version
		}
		// @todo: stop this roll for a member restored from snapshots once etcd-backup-restore restores with RevisionBump and MarkCompacted; a member that starts empty keeps it (todo.md).
		if rendered != nil && d.Spec.Template.Annotations[lodiav1alpha1.MemberRestoreDetectionTimeAnnotation] == annotated(*rendered) {
			status.MemberRestoreDetectionTime = rendered
		}
	}
	return status
}

// rolledOutFor waits for the last older pod to be gone, since one that terminates still holds its connections.
func rolledOutFor(d *appsv1.Deployment, previous, rendered *metav1.Time) *metav1.Time {
	if d != nil && rendered != nil && rolledOutWhole(d) && d.Spec.Template.Annotations[lodiav1alpha1.ClientTrustReductionTimeAnnotation] == annotated(*rendered) {
		return rendered
	}
	return previous
}

// imageVersion takes only a tag that fits the field, or an image edited by hand would have the whole status write refused.
func imageVersion(d *appsv1.Deployment, component string) string {
	i := slices.IndexFunc(d.Spec.Template.Spec.Containers, func(c corev1.Container) bool { return c.Name == component })
	if i < 0 {
		return ""
	}
	named, err := reference.ParseNormalizedNamed(d.Spec.Template.Spec.Containers[i].Image)
	if err != nil {
		return ""
	}
	if tagged, ok := named.(reference.Tagged); ok && len(tagged.Tag()) <= maxVersion && releaseTag.MatchString(tagged.Tag()) {
		return tagged.Tag()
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

// repairs are the annotations of a pod template that restart a component on a held tenant, too
// (docs/decisions/upgrades-and-maintenance-windows.md).
var repairs = []string{lodiav1alpha1.MemberRestoreDetectionTimeAnnotation, lodiav1alpha1.ClientTrustReductionTimeAnnotation}

// repairing patches those annotations alone: an apply of a part of the object would remove its other fields.
func repairing(render *appsv1.Deployment) func(client.Object) ([]byte, error) {
	return func(stored client.Object) ([]byte, error) {
		values := map[string]string{}
		for _, a := range repairs {
			if v := render.Spec.Template.Annotations[a]; v != "" && stored.(*appsv1.Deployment).Spec.Template.Annotations[a] != v {
				values[a] = v
			}
		}
		if len(values) == 0 {
			return nil, nil
		}
		return json.Marshal(map[string]any{"spec": map[string]any{"template": map[string]any{"metadata": map[string]any{"annotations": values}}}})
	}
}

func newCondition(status metav1.ConditionStatus, reason, message string) metav1.Condition {
	return metav1.Condition{Type: lodiav1alpha1.ConditionAPIServerReady, Status: status, Reason: reason, Message: message}
}

func balancerCondition(status metav1.ConditionStatus, reason, message string) metav1.Condition {
	return metav1.Condition{Type: lodiav1alpha1.ConditionLoadBalancerReady, Status: status, Reason: reason, Message: message}
}
