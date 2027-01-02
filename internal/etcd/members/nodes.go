// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package members

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/podstatus"
)

// nodeState is what the cluster says of a pod's Node.
type nodeState int

const (
	// nodeUnknown is of a Node that was not read, and of one that could not be: no row takes it for lost.
	nodeUnknown nodeState = iota
	nodeReady
	nodeUnready
	nodeAbsent
)

// node is what the operator keeps of one that the cluster has.
type node struct {
	name string
	// open is one that is Ready and schedulable.
	open   bool
	labels map[string]string
	taints []corev1.Taint
}

// noProvisioner is of a class that makes no volume
// (https://github.com/kubernetes/kubernetes/blob/v1.38.0/staging/src/k8s.io/component-helpers/storage/volume/pv_helpers.go#L54-L56).
const noProvisioner = "kubernetes.io/no-provisioner"

// judgesNode says that a row may go by the Node of the member's pod, and so costs a tenant at rest no request.
// The node controller takes Ready from the pods of a Node that is silent
// (https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/controller/nodelifecycle/node_lifecycle_controller.go#L766-L785).
func (r *reading) judgesNode(i int) bool {
	pod := r.members[i].pod
	switch {
	case pod == nil || pod.Spec.NodeName == "":
		return false
	case r.outdated(i):
		return true
	case r.serves(i) && r.live(i) && podstatus.Ready(pod):
		return false
	}
	return r.answered() || r.quorum == nil && r.onRecord(i) && len(r.which(r.outdated)) > 0
}

// judgesVolume says that a row may go by the nodes to which the member's volume is bound, beside what weigh reads.
func (r *reading) judgesVolume(i int) bool {
	m := r.members[i]
	return r.answered() && r.isWanted(i) && r.claimStays(i) && m.claim.Spec.VolumeName != "" && m.pod != nil && m.pod.Spec.NodeName == ""
}

// survey reads live what the rows judge of the members' Nodes and volumes.
// Of what it cannot read nothing is known, and the next pass tries again.
func (r *Reconciler) survey(ctx context.Context, read *reading, i int) {
	log, now, m := r.logs.Of(client.ObjectKeyFromObject(read.cp)), r.Clock.Now(), &read.members[i]
	m.node, m.volume, m.unbacked, m.expires = nodeUnknown, nil, false, time.Time{}
	if read.judgesNode(i) {
		on, name := &corev1.Node{}, m.pod.Spec.NodeName
		err := r.Reader.Get(ctx, client.ObjectKey{Name: name}, on)
		log.Info(ctx, now, "read the Node of the etcd member", client.IgnoreNotFound(err), "node", name)
		switch {
		case apierrors.IsNotFound(err):
			m.node = nodeAbsent
		case err != nil:
		case isReady(on):
			m.node = nodeReady
		default:
			m.node = nodeUnready
		}
	}
	if read.judgesVolume(i) {
		r.readVolume(ctx, read, i)
	}
	if read.replaceable(i) {
		m.expires = r.expiry(ctx, read, m.pod)
	}
}

func (r *Reconciler) readVolume(ctx context.Context, read *reading, i int) {
	m, volume := &read.members[i], &corev1.PersistentVolume{}
	m.volume, m.unbacked = nil, false
	if m.claim == nil || m.claim.Spec.VolumeName == "" {
		return
	}
	err := r.Reader.Get(ctx, client.ObjectKey{Name: m.claim.Spec.VolumeName}, volume)
	r.logs.Of(client.ObjectKeyFromObject(read.cp)).Info(ctx, r.Clock.Now(), "read the PersistentVolume of the etcd member", client.IgnoreNotFound(err), "volume", m.claim.Spec.VolumeName)
	switch {
	case apierrors.IsNotFound(err):
		m.unbacked = true
	case err == nil:
		m.volume = volume
	}
}

// weigh reads the voters' volumes where one of them is to leave, since the last one with the tenant's data is not given up.
func (r *Reconciler) weigh(ctx context.Context, read *reading, m memory, now time.Time) {
	leaves := func(i int) bool { return read.votes(i) && (!read.isWanted(i) || read.anew(i, m, now) != "") }
	if len(read.which(leaves)) == 0 {
		return
	}
	for _, i := range read.which(read.votes) {
		r.readVolume(ctx, read, i)
	}
}

func isReady(on *corev1.Node) bool {
	return slices.ContainsFunc(on.Status.Conditions, func(c corev1.NodeCondition) bool {
		return c.Type == corev1.NodeReady && c.Status == corev1.ConditionTrue
	})
}

// seek reads what says whether a node takes the next pod of a member that has lost its own or its volume, where there is such a member.
// The list of the nodes is the operator's, for all its tenants, and a minute old at most.
func (r *Reconciler) seek(ctx context.Context, read *reading, m memory, now time.Time, anew bool) {
	log := r.logs.Of(client.ObjectKeyFromObject(read.cp))
	bereft := read.which(func(i int) bool {
		return read.bereft(i, m, now) != "" || read.unplaced(i, now) && len(hostsOf(read.members[i].volume)) > 0
	})
	if len(bereft) == 0 {
		return
	}
	var err error
	read.nodes, err = r.nodes(ctx, now, anew)
	log.Info(ctx, now, "list the Nodes", err)
	for _, i := range bereft {
		class, name := &storagev1.StorageClass{}, read.members[i].claim.Spec.StorageClassName
		read.members[i].class = nil
		if name == nil || *name == "" {
			continue
		}
		err := r.Reader.Get(ctx, client.ObjectKey{Name: *name}, class)
		log.Info(ctx, now, "read the StorageClass of the etcd member", err, "class", *name)
		if err == nil {
			read.members[i].class = class
		}
	}
}

func (r *Reconciler) nodes(ctx context.Context, now time.Time, anew bool) ([]node, error) {
	r.mu.Lock()
	nodes, listed := r.listed, r.listedAt
	r.mu.Unlock()
	if !anew && nodes != nil && now.Sub(listed) < listing {
		return nodes, nil
	}
	list := &corev1.NodeList{}
	if err := r.Reader.List(ctx, list); err != nil {
		return nil, fmt.Errorf("list the Nodes: %w", err)
	}
	nodes = make([]node, 0, len(list.Items))
	for i := range list.Items {
		on := &list.Items[i]
		nodes = append(nodes, node{name: on.Name, open: isReady(on) && !on.Spec.Unschedulable, labels: on.Labels, taints: on.Spec.Taints})
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.listed, r.listedAt = nodes, now
	return nodes, nil
}

// astray is what keeps the kubelet of the pod's Node from ending the pod, and empty where nothing does or the pod has no Node.
func (r *reading) astray(i int) string {
	pod := r.members[i].pod
	if pod == nil || pod.Spec.NodeName == "" {
		return ""
	}
	switch r.members[i].node {
	case nodeReady:
		return ""
	case nodeUnready:
		return fmt.Sprintf("its Node %s is not Ready", pod.Spec.NodeName)
	case nodeAbsent:
		return fmt.Sprintf("its Node %s is gone", pod.Spec.NodeName)
	default:
		return fmt.Sprintf("its Node %s cannot be read", pod.Spec.NodeName)
	}
}

// unfit is what keeps a member from a vote, its Node beside what it misses, and empty where nothing does.
func (r *reading) unfit(i int) string { return cmp.Or(r.missing(i), r.astray(i)) }

// unready says that the pod's Node is not Ready, or not there.
func (r *reading) unready(i int) bool {
	return r.members[i].node == nodeUnready || r.members[i].node == nodeAbsent
}

// cutOff says that nobody is left on the pod's Node to end it.
func (r *reading) cutOff(i int, m memory, now time.Time) bool {
	return r.members[i].node == nodeAbsent || r.unready(i) && lasts(m.members[i].unready, unreachable, now)
}

// unplaced is a pod that has had no node for a while.
func (r *reading) unplaced(i int, now time.Time) bool {
	return r.live(i) && r.members[i].pod.Spec.NodeName == "" && lasts(r.members[i].pod.CreationTimestamp.Time, vanished, now)
}

// bereft is why a wanted member has lost its node or its volume, and empty where it has both.
func (r *reading) bereft(i int, m memory, now time.Time) reason {
	switch {
	case !r.answered() || !r.isWanted(i) || !r.claimStays(i):
	case r.unready(i) && lasts(m.members[i].unready, unreachable, now):
		return nodeLost
	case r.unplaced(i, now) && r.tied(i):
		return nodeGone
	case r.volumeGone(i) && lasts(m.members[i].volumeGone, vanished, now):
		return volumeLost
	}
	return ""
}

// away is a pod that answers nothing beside a lost Node or volume, and so cannot join on them.
func (r *reading) away(i int, m memory, now time.Time) bool {
	return r.members[i].page == nil && (r.unready(i) || r.volumeGone(i) || r.bereft(i, m, now) != "")
}

// hostsOf are the host names to which a volume is bound, and none where any node without one of them can have it.
// Drivers that bind by labels of their own cannot be told from those that bind to a zone.
func hostsOf(volume *corev1.PersistentVolume) []string {
	if volume == nil || volume.Spec.NodeAffinity == nil || volume.Spec.NodeAffinity.Required == nil {
		return nil
	}
	var hosts []string
	for _, term := range volume.Spec.NodeAffinity.Required.NodeSelectorTerms {
		at := slices.IndexFunc(term.MatchExpressions, func(e corev1.NodeSelectorRequirement) bool {
			return e.Key == corev1.LabelHostname && e.Operator == corev1.NodeSelectorOpIn
		})
		if at < 0 {
			return nil
		}
		hosts = append(hosts, term.MatchExpressions[at].Values...)
	}
	return hosts
}

// tied says that the member's volume is bound to nodes that the cluster does not have.
func (r *reading) tied(i int) bool {
	hosts := hostsOf(r.members[i].volume)
	return r.nodes != nil && len(hosts) > 0 && !slices.ContainsFunc(r.nodes, func(n node) bool { return slices.Contains(hosts, n.labels[corev1.LabelHostname]) })
}

// taken says that a node would take the member's next pod with a new volume.
// It is an estimate, and where it is wrong the others have to do until a node comes.
func (r *reading) taken(i int) bool {
	class, template := r.members[i].class, r.set.Spec.Template.Spec
	if class == nil || class.Provisioner == "" || class.Provisioner == noProvisioner {
		return false
	}
	return slices.ContainsFunc(r.nodes, func(n node) bool {
		return n.open && tolerated(n.taints, template.Tolerations) && labels.SelectorFromSet(template.NodeSelector).Matches(labels.Set(n.labels)) &&
			within(n.labels, class.AllowedTopologies) &&
			!slices.ContainsFunc(template.TopologySpreadConstraints, func(c corev1.TopologySpreadConstraint) bool { return r.shared(i, n, c.TopologyKey) })
	})
}

func tolerated(taints []corev1.Taint, tolerations []corev1.Toleration) bool {
	return !slices.ContainsFunc(taints, func(taint corev1.Taint) bool {
		return (taint.Effect == corev1.TaintEffectNoSchedule || taint.Effect == corev1.TaintEffectNoExecute) &&
			!slices.ContainsFunc(tolerations, func(t corev1.Toleration) bool { return t.ToleratesTaint(logr.Discard(), &taint, false) })
	})
}

func within(has map[string]string, topologies []corev1.TopologySelectorTerm) bool {
	return len(topologies) == 0 || slices.ContainsFunc(topologies, func(term corev1.TopologySelectorTerm) bool {
		return !slices.ContainsFunc(term.MatchLabelExpressions, func(e corev1.TopologySelectorLabelRequirement) bool { return !slices.Contains(e.Values, has[e.Key]) })
	})
}

// shared says that the node cannot have the member's pod beside those of the others, by one label of the spread.
// The scheduler gives no pod to a node without that label
// (https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/scheduler/framework/plugins/podtopologyspread/filtering.go#L320-L328).
func (r *reading) shared(i int, n node, key string) bool {
	value, has := n.labels[key]
	if !has {
		return true
	}
	return slices.ContainsFunc(r.nodes, func(other node) bool {
		return other.labels[key] == value && len(r.which(func(j int) bool {
			return j != i && r.members[j].pod != nil && r.members[j].pod.Spec.NodeName == other.name
		})) > 0
	})
}

// expiry is when the first of the certificates ends that the pod reads from its Secrets, and zero where none can be read.
// The CA's own end is not among them.
func (r *Reconciler) expiry(ctx context.Context, read *reading, pod *corev1.Pod) time.Time {
	log, now := r.logs.Of(client.ObjectKeyFromObject(read.cp)), r.Clock.Now()
	var ends time.Time
	for _, volume := range pod.Spec.Volumes {
		if volume.Secret == nil {
			continue
		}
		secret := &corev1.Secret{}
		err := r.Etcd.Secrets.Get(ctx, client.ObjectKey{Namespace: pod.Namespace, Name: volume.Secret.SecretName}, secret)
		log.Info(ctx, now, "read the certificates of the etcd member", err, "secret", volume.Secret.SecretName)
		if err != nil {
			continue
		}
		if leaf, err := certs.ParseCerts(secret.Data[lodiav1alpha1.TLSCertKey]); err == nil && (ends.IsZero() || leaf[0].NotAfter.Before(ends)) {
			ends = leaf[0].NotAfter
		}
	}
	return ends
}
