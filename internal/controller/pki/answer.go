// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"context"
	"fmt"
	"slices"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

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
	// Answer is nil where the part could not look.
	Answer *Answer
	// Fresh says that the answer is of this pass's own run, so that the cache may lack some of what it names.
	Fresh bool
}

// Answer is what a run has found of a ControlPlane's certificates and keys once it has written them.
// It stays in memory, so it holds no private key and no Secret.
type Answer struct {
	Generation   int64
	Certificates metav1.Condition
	// EtcdGeneration is the newest complete one of the etcd certificates, and 0 while there is none.
	EtcdGeneration int
	// ClusterCA is nil while its key is not there or cannot be read.
	ClusterCA *ClusterCA
	// Hashes are of the data of each Secret but the etcd generations', by its name.
	Hashes map[string]string
	// ClientTrustReductionTime is the client CA bundle's, and nil without one.
	ClientTrustReductionTime *metav1.Time
	// ServiceAccountKeys are the public ones, and KeysUnloaded says why there are none.
	// It is empty, too, while no Secret holds any.
	ServiceAccountKeys []sakeys.Key
	KeysUnloaded       string

	// validity is nil where the condition on record stays.
	validity *metav1.Condition
	notAfter *metav1.Time
	// blocked says that another owner has a Secret of the part's: the run has written none, and certificatesNotAfter stays as on record.
	blocked bool
}

type ClusterCA struct {
	Subject string
	Issued  time.Time
}

// Lay puts the answer over next, a copy of the ControlPlane, and nothing where the part could not look.
func (a *Answered) Lay(next *lodiav1alpha1.ControlPlane) {
	if a.Answer == nil {
		return
	}
	for _, c := range []*metav1.Condition{&a.Answer.Certificates, a.Answer.validity} {
		if c != nil {
			meta.SetStatusCondition(&next.Status.Conditions, *c)
		}
	}
	if !a.Answer.blocked {
		next.Status.CertificatesNotAfter = a.Answer.notAfter
	}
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
	if addons := cp.Status.Addons; addons != nil && addons.ClientTrustReductionTime != nil {
		c.Status.Addons = &lodiav1alpha1.AddonsStatus{ClientTrustReductionTime: addons.ClientTrustReductionTime.DeepCopy()}
	}
	c.Status.Restore = cp.Status.Restore
	return c
}

// Answer has a run write what is missing or due, for the hosts of endpoint, which may have none yet.
func (r *Part) Answer(ctx context.Context, cp *lodiav1alpha1.ControlPlane, endpoint lodiav1alpha1.EndpointStatus) *Answered {
	objects, err := rotationsIn(ctx, r.Client, cp.Namespace, cp.Name)
	if err != nil {
		return &Answered{Err: err}
	}
	// Everything in the run is issued and verified at this one time.
	t := newTenant(reads(cp, endpoint), r.Clock.Now(), r.Manager)
	answer, err := r.run(ctx, t, objects)
	return &Answered{Err: err, Again: t.requeueAfter(), Answer: answer, Fresh: answer != nil}
}

func (t *tenant) answer(certificates metav1.Condition) *Answer {
	certificates.ObservedGeneration = t.cp.Generation
	if certificates.Status != metav1.ConditionTrue {
		// A Secret that somebody puts back without Lodia's label brings no event.
		t.wakeAt(t.now.Add(time.Minute))
	}
	out := &Answer{Generation: t.cp.Generation, Certificates: certificates, EtcdGeneration: t.completeEtcdGeneration(), Hashes: map[string]string{}}
	if ca := readCA(t.existing[t.name("cakey-"+clusterCA)]); ca != nil {
		out.ClusterCA = &ClusterCA{Subject: ca.Cert.Subject.String(), Issued: ca.Cert.NotBefore.Add(certs.Backdate)}
	}
	for name, s := range t.existing {
		if _, _, ok := contract.ParseEtcdCertificateSecretName(t.cp.Name, name); !ok {
			out.Hashes[name] = lodiav1alpha1.DataHash(s.Data)
		}
	}
	if bundle := t.existing[t.secret(lodiav1alpha1.ClientCASecret)]; bundle != nil {
		if at, err := time.Parse(time.RFC3339, bundle.Annotations[lodiav1alpha1.ClientTrustReductionTimeAnnotation]); err == nil {
			out.ClientTrustReductionTime = &metav1.Time{Time: at}
		}
	}
	out.ServiceAccountKeys, out.KeysUnloaded = t.serviceAccountKeys()
	return out
}

// serviceAccountKeys goes by the Secret alone, since the API server loads more kinds of a key than the run makes.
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
