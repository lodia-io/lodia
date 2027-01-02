// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"context"
	"fmt"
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
	// ServiceAccountKeys are the public ones, and none while their Secret is lost or another owner's.
	ServiceAccountKeys []sakeys.Key

	notAfter *metav1.Time
}

// Lay puts the answer over next, a copy of the ControlPlane, and nothing where the part could not look.
func (a *Answered) Lay(next *lodiav1alpha1.ControlPlane) {
	if !a.stands {
		return
	}
	meta.SetStatusCondition(&next.Status.Conditions, a.Answer.Certificates)
	next.Status.CertificatesNotAfter = a.Answer.notAfter
}

// Seen is what the pass has found of a ControlPlane before its run.
type Seen struct {
	// Secrets are those with the ControlPlane's label, as the cache has them.
	Secrets []metav1.PartialObjectMetadata
	// NoEtcdYet says that the ControlPlane has neither an etcd nor a claim of one, so that its cluster can have no node.
	NoEtcdYet bool
	// Etcd is what the builder's part for etcd says of its members.
	Etcd    contract.EtcdMembers
	Issuers Issuers
	// TemplateTime is the newest contract.RestartTime of its Deployments.
	// It dates a write, so a change of it brings no run.
	TemplateTime time.Time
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
	ControlPlane       *lodiav1alpha1.ControlPlane
	NoEtcdYet          bool
	Etcd               contract.EtcdMembers
	Issuers            Issuers
	Backup             version
	Rotations, Secrets map[string]version
}

type version struct {
	UID             types.UID
	ResourceVersion string
}

func versionOf(obj metav1.Object) version {
	return version{UID: obj.GetUID(), ResourceVersion: obj.GetResourceVersion()}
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
		c.Status.Addons = &lodiav1alpha1.AddonsStatus{TrustTime: addons.TrustTime.DeepCopy(), ClusterCATime: addons.ClusterCATime.DeepCopy()}
	}
	if components := cp.Status.Components; components != nil {
		c.Status.Components = &lodiav1alpha1.ComponentsStatus{APIServer: lodiav1alpha1.ComponentStatus{
			Version: components.APIServer.Version, RestartTime: components.APIServer.RestartTime.DeepCopy(),
		}}
	}
	if own := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionCertificatesReady); own != nil {
		c.Status.Conditions = []metav1.Condition{{Type: own.Type, Status: own.Status, LastTransitionTime: own.LastTransitionTime}}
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
	found := inputs{ControlPlane: t.cp, NoEtcdYet: seen.NoEtcdYet, Etcd: seen.Etcd, Issuers: seen.Issuers, Backup: versionOf(t.backup), Rotations: map[string]version{}, Secrets: map[string]version{}}
	for i := range objects {
		found.Rotations[objects[i].Name] = versionOf(&objects[i])
	}
	for i := range seen.Secrets {
		s := &seen.Secrets[i]
		if _, ok := t.reserved(s.Name); ok {
			found.Secrets[s.Name] = versionOf(s)
		}
	}
	// A Secret that comes without Lodia's label under a name that is free brings no run: the next one that is due finds it.
	if memory.settled && equality.Semantic.DeepEqual(memory.inputs, found) && !now.Before(memory.ran) && now.Before(memory.due) {
		return &Answered{Again: until(now, memory.due), Answer: memory.answer, stands: true}
	}
	answer, err := r.run(ctx, t, objects)
	// As the run has read them, so that a change since, its own writes among them, brings the next one.
	found.Secrets = t.labelled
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
		// A Secret without Lodia's label comes and goes without an event.
		t.wakeAt(t.now.Add(time.Minute))
	}
	out := &Answer{
		Generation: t.cp.Generation, Certificates: certificates, RestartTimes: map[lodiav1alpha1.Secret]time.Time{},
		EtcdGeneration: t.completeEtcdGeneration(), notAfter: t.notAfter(),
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
	if keys := t.existing[t.secret(lodiav1alpha1.ServiceAccountKeysSecret)]; keys != nil {
		if set, err := sakeys.Load(keys.Data); err == nil {
			out.ServiceAccountKeys = set.Keys
		}
	}
	return out
}

// unusable has a Secret that is missing, and one that is there and has nothing that serves (signer.content).
func (t *tenant) unusable() []string {
	var out []string
	for _, c := range rotatables {
		if t.lost[c.name] != "" {
			out = append(out, t.secret(c.secret))
		}
	}
	for _, suffix := range names(t.cp.Spec.Endpoint.Gateway != (lodiav1alpha1.GatewayEndpoint{})) {
		s := t.existing[t.name(suffix)]
		if s == nil {
			out = append(out, t.name(suffix))
		} else if certificate, holds := s.Data[lodiav1alpha1.TLSCertKey]; holds && len(certificate) == 0 {
			out = append(out, s.Name)
		}
	}
	if t.etcdPairAwaited {
		out = append(out, t.secret(lodiav1alpha1.APIServerEtcdClientSecret))
	}
	return out
}
