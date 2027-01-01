// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/sakeys"
)

// Answered is what a pass gets of the part.
type Answered struct {
	// Err is what failed, and Again is when the part wants to come back.
	Err   error
	Again time.Duration
	// Answer is the last one that this process has, and nil while it has none.
	Answer *Answer
	// Fresh says that the answer is of this pass's own run, so that the cache may lack some of what it names.
	Fresh bool

	// stands says that the answer is of what is there, and not the last one before a run that could not look.
	stands bool
}

// Answer is what a run has found of a ControlPlane's certificates and keys once it has written them.
// It stays in memory, so it holds no private key and no Secret.
type Answer struct {
	Generation   int64
	Certificates metav1.Condition
	// EtcdGeneration is the newest complete one of the etcd certificates, and 0 while there is none.
	EtcdGeneration int
	// ClusterCAIssued is zero while the CA's key is not there or cannot be read, and while a write that the run needed has failed.
	ClusterCAIssued time.Time
	// RestartTimes are of the Secrets for which a component restarts, as far as they are there, and zero for one without a time.
	RestartTimes map[lodiav1alpha1.Secret]time.Time
	// Unusable are the names of the Secrets that no pod can start on.
	Unusable []string
	// ServiceAccountKeys are the public ones, and KeysUnloaded says why there are none.
	// It is empty, too, while no Secret holds any.
	ServiceAccountKeys []sakeys.Key
	KeysUnloaded       string

	notAfter *metav1.Time
	// blocked says that another owner has a Secret of the part's: the run has written none, and certificatesNotAfter stays as on record.
	blocked bool
}

// Lay puts the answer over next, a copy of the ControlPlane, and nothing where the part could not look.
func (a *Answered) Lay(next *lodiav1alpha1.ControlPlane) {
	if !a.stands {
		return
	}
	meta.SetStatusCondition(&next.Status.Conditions, a.Answer.Certificates)
	if !a.Answer.blocked {
		next.Status.CertificatesNotAfter = a.Answer.notAfter
	}
}

// Seen is what the pass has found of a ControlPlane before its run.
type Seen struct {
	// Secrets are those with the ControlPlane's label, as the cache has them.
	Secrets []metav1.PartialObjectMetadata
	// NoEtcdYet says that the ControlPlane has neither an Etcd nor a claim or snapshots of one, so that its cluster can have no node.
	NoEtcdYet bool
	// Etcd is what its engine says of its members.
	Etcd    contract.EtcdMembers
	Issuers Issuers
	// TemplateTime is the newest contract.RestartTime of its Deployments, and RolledOut when its controller manager's last rolled out.
	// They date a write and a message, so a change of one brings no run.
	TemplateTime, RolledOut time.Time
}

// Memory is what the runs over one ControlPlane leave the next pass.
// Without it a pass runs.
type Memory struct {
	answer *Answer
	// inputs are what the last run went by, ran is when it did, and due when the next one has to come by the time alone.
	inputs   inputs
	ran, due time.Time
	// settled says that the last run ended without an error and with CertificatesReady True.
	settled bool
}

// inputs are what a run goes by.
type inputs struct {
	controlPlane *lodiav1alpha1.ControlPlane
	noEtcdYet    bool
	etcd         contract.EtcdMembers
	backup       version
	rotations    map[string]version
	secrets      map[string]version
	// issuers are nil where the run went by none, so that a change of them brings no other.
	issuers *Issuers
}

type version struct {
	uid             types.UID
	resourceVersion string
}

func versionOf(obj metav1.Object) version {
	return version{uid: obj.GetUID(), resourceVersion: obj.GetResourceVersion()}
}

func (i inputs) equal(other inputs) bool {
	return equality.Semantic.DeepEqual(i.controlPlane, other.controlPlane) && i.noEtcdYet == other.noEtcdYet && i.etcd == other.etcd && (i.issuers == nil || equality.Semantic.DeepEqual(i.issuers, other.issuers)) && i.backup == other.backup &&
		maps.Equal(i.rotations, other.rotations) && maps.Equal(i.secrets, other.secrets)
}

// reads is all that a run takes from the ControlPlane, with the hosts of endpoint.
func reads(cp *lodiav1alpha1.ControlPlane, endpoint lodiav1alpha1.EndpointStatus) *lodiav1alpha1.ControlPlane {
	c := &lodiav1alpha1.ControlPlane{
		ObjectMeta: metav1.ObjectMeta{Namespace: cp.Namespace, Name: cp.Name, UID: cp.UID, Generation: cp.Generation, CreationTimestamp: cp.CreationTimestamp},
		Spec:       *cp.Spec.DeepCopy(),
	}
	c.Status.Endpoint = lodiav1alpha1.EndpointStatus{
		APIServer: lodiav1alpha1.HostPort{Host: endpoint.APIServer.Host}, Konnectivity: lodiav1alpha1.HostPort{Host: endpoint.Konnectivity.Host},
		InCluster: lodiav1alpha1.HostPort{Host: endpoint.InCluster.Host}, Tunnel: lodiav1alpha1.HostPort{Host: endpoint.Tunnel.Host},
	}
	if addons := cp.Status.Addons; addons != nil {
		c.Status.Addons = &lodiav1alpha1.AddonsStatus{TrustTime: addons.TrustTime.DeepCopy(), ClusterCATime: addons.ClusterCATime.DeepCopy(), TunnelClient: *addons.TunnelClient.DeepCopy()}
	}
	if components := cp.Status.Components; components != nil {
		c.Status.Components = &lodiav1alpha1.ComponentsStatus{
			APIServer:         lodiav1alpha1.ComponentStatus{Version: components.APIServer.Version, RestartTime: components.APIServer.RestartTime.DeepCopy()},
			ControllerManager: lodiav1alpha1.ComponentStatus{RestartTime: components.ControllerManager.RestartTime.DeepCopy()},
		}
	}
	if held := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionControllerManagerHeld); held != nil {
		c.Status.Conditions = []metav1.Condition{{Type: held.Type, Status: held.Status}}
	}
	if applied := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionAddonsApplied); applied != nil && slices.Contains(contract.Refusals(), applied.Reason) {
		c.Status.Conditions = append(c.Status.Conditions, metav1.Condition{Type: applied.Type})
	}
	if own := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionCertificatesReady); own != nil {
		c.Status.Conditions = append(c.Status.Conditions, metav1.Condition{Type: own.Type, Status: own.Status, LastTransitionTime: own.LastTransitionTime})
	}
	c.Status.Restore, c.Status.Encryption = cp.Status.Restore, cp.Status.Encryption
	c.Status.Encryption.Complete = ""
	return c
}

// Answer has a run write what is missing or due, for the hosts of endpoint, which may have none yet.
// While nothing that the last run went by has changed, and no time has come, it gives the last answer instead
// (docs/decisions/one-controller-builds-a-control-plane.md).
func (r *Part) Answer(ctx context.Context, cp *lodiav1alpha1.ControlPlane, endpoint lodiav1alpha1.EndpointStatus, seen Seen, memory *Memory) *Answered {
	// Everything in the run is issued and verified at this one time.
	// It is the wall clock's, since that can be set back.
	now := r.Clock.Now().Round(0)
	t := newTenant(reads(cp, endpoint), now)
	t.seen = seen
	objects, err := rotationsIn(ctx, r.Client, cp.Namespace, cp.Name)
	if err != nil {
		return &Answered{Err: err, Answer: memory.answer}
	}
	if from := cp.Spec.RestoreFrom; from != (lodiav1alpha1.RestoreFrom{}) {
		if err := client.IgnoreNotFound(r.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: from.BackupRef.Name}, t.backup)); err != nil {
			return &Answered{Err: fmt.Errorf("read Backup %s: %w", from.BackupRef.Name, err), Answer: memory.answer}
		}
	}
	found := inputs{controlPlane: t.cp, noEtcdYet: seen.NoEtcdYet, etcd: seen.Etcd, issuers: &seen.Issuers, backup: versionOf(t.backup), rotations: map[string]version{}, secrets: map[string]version{}}
	for i := range objects {
		found.rotations[objects[i].Name] = versionOf(&objects[i])
	}
	for i := range seen.Secrets {
		s := &seen.Secrets[i]
		if _, ok := t.reserved(s.Name); ok {
			found.secrets[s.Name] = versionOf(s)
		}
	}
	// A Secret that comes without Lodia's label under a name that is free brings no run: the next one that is due finds it.
	if memory.settled && memory.inputs.equal(found) && !now.Before(memory.ran) && now.Before(memory.due) {
		return &Answered{Again: until(now, memory.due), Answer: memory.answer, stands: true}
	}
	answer, err := r.run(ctx, t, objects)
	// As the run has read them, so that a change since, its own writes among them, brings the next one.
	found.secrets = t.labelled
	if !t.issuersCount {
		found.issuers = nil
	}
	memory.inputs, memory.ran, memory.due = found, now, t.wake
	memory.settled = err == nil && answer.Certificates.Status == metav1.ConditionTrue
	if answer == nil {
		return &Answered{Err: err, Answer: memory.answer}
	}
	memory.answer = answer
	return &Answered{Err: err, Again: until(now, t.wake), Answer: answer, Fresh: true, stands: true}
}

// until rounds up, so that no pass that a time brings starts before it.
func until(now, due time.Time) time.Duration {
	return (due.Sub(now) + time.Second - 1).Truncate(time.Second)
}

func (t *tenant) answer(certificates metav1.Condition) *Answer {
	certificates.ObservedGeneration, certificates.LastTransitionTime = t.cp.Generation, metav1.NewTime(t.now)
	if certificates.Status != metav1.ConditionTrue {
		// A Secret that somebody puts back without Lodia's label brings no event.
		t.wakeAt(t.now.Add(time.Minute))
	}
	out := &Answer{
		Generation: t.cp.Generation, Certificates: certificates, RestartTimes: map[lodiav1alpha1.Secret]time.Time{},
		EtcdGeneration: t.completeEtcdGeneration(),
	}
	if ca := readRecord(t.existing[t.name("cakey-"+clusterCA)]).own; ca != nil && len(t.pending) == 0 {
		out.ClusterCAIssued = ca.Cert.NotBefore.Add(certs.Backdate)
	}
	for _, s := range timed {
		if stored := t.existing[t.secret(s)]; stored != nil {
			out.RestartTimes[s] = contract.RestartTime(stored.Annotations)
		}
	}
	out.Unusable = t.unusable()
	out.ServiceAccountKeys, out.KeysUnloaded = t.serviceAccountKeys()
	return out
}

// unusable has a Secret that is missing, and one that is there and has nothing that serves (signer.content).
func (t *tenant) unusable() []string {
	out := slices.Clone(t.unreadable)
	for _, suffix := range names(t.cp.Spec.Endpoint.Gateway != (lodiav1alpha1.GatewayEndpoint{})) {
		s := t.existing[t.name(suffix)]
		if s == nil {
			out = append(out, t.name(suffix))
		} else if certificate, holds := s.Data[lodiav1alpha1.TLSCertKey]; holds && len(certificate) == 0 {
			out = append(out, s.Name)
		}
	}
	if t.lackedKey != "" {
		out = append(out, t.secret(lodiav1alpha1.EncryptionConfigSecret))
	}
	if t.etcdPairAwaited {
		out = append(out, t.secret(lodiav1alpha1.APIServerEtcdClientSecret))
	}
	return out
}

func (t *tenant) serviceAccountKeys() ([]sakeys.Key, string) {
	name := t.secret(lodiav1alpha1.ServiceAccountKeysSecret)
	if slices.Contains(t.unadopted, name) || slices.ContainsFunc(t.foreign, func(f foreign) bool { return f.name == name }) {
		return nil, "Secret " + name + " is not this ControlPlane's, as CertificatesReady says"
	}
	s := t.existing[name]
	if s == nil {
		return nil, ""
	}
	set, err := sakeys.Load(s.Data)
	if err != nil {
		return nil, fmt.Sprintf("Secret %s does not load: %v", name, err)
	}
	return set.Keys, ""
}
