// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenant

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	rbacv1ac "k8s.io/client-go/applyconfigurations/rbac/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/statusapply"
	"go.lodia.io/lodia/internal/tenantclient"
)

const (
	// accessTimeout bounds each exchange over the access to the tenant, so that one which never answers leaves the pass the time to write its status.
	accessTimeout = 10 * time.Second
	// bootstrapLifetime is for a certificate in system:masters, which exists in memory only
	// (docs/decisions/no-system-masters.md).
	bootstrapLifetime = 10 * time.Minute
)

// bindings are named as whom they bind.
var bindings = []struct {
	name, kind, role string
}{
	{contract.OperatorUser, rbacv1.UserKind, "cluster-admin"},
	{contract.ClusterAdminsGroup, rbacv1.GroupKind, "cluster-admin"},
	{contract.KubeletAPIAdminsGroup, rbacv1.GroupKind, "system:kubelet-api-admin"},
}

// access gives lodia:operator and the administrators their rights in the tenant, and then makes its own copy of the client CAs hold trust.
// It returns AccessReady, what it found of that copy, and what the tenant refused.
// The error is of a request without an answer, which ends what the pass asks of the tenant.
// A True stays then: whether the tenant can be reached is Health's to report.
func (r *Reconciler) access(ctx context.Context, cp *lodiav1alpha1.ControlPlane, tenant tenantAPI, kubeconfig []byte, trust *clientTrust) (metav1.Condition, trustLook, []*failure, error) {
	kept := previous(cp, lodiav1alpha1.ConditionAccessReady)
	stands := kept.Status == metav1.ConditionTrue
	unbound, err := r.bind(ctx, cp, tenant, kubeconfig)
	refused, confirmed := unbound, err == nil
	var look trustLook
	if confirmed {
		look, err = r.look(ctx, cp, tenant, trust)
		if look.refused != nil {
			refused = append(slices.Clone(unbound), look.refused)
		}
	}
	bound := newCondition(cp, kept.Type, metav1.ConditionTrue, lodiav1alpha1.ReasonBound, contract.OperatorUser+", "+contract.ClusterAdminsGroup+" and "+contract.KubeletAPIAdminsGroup+" are bound")
	switch {
	case err != nil && stands:
		return kept, look, refused, err
	case !confirmed && len(refused) == 0:
		return newCondition(cp, kept.Type, metav1.ConditionFalse, lodiav1alpha1.ReasonBinding, "the tenant has not confirmed the bindings since its API server became ready; the error is in the log"), look, nil, err
	case len(refused) == 0 && look.waits && stands && kept.Reason == lodiav1alpha1.ReasonRefused:
		// Only an answer to the look ends a refusal of it, and the reason does not tell that from the refusal of a binding.
		return at(kept, cp.Generation), look, nil, nil
	case len(refused) == 0:
		return bound, look, nil, err
	}
	c := refusal(cp, kept.Type, refused, nil, nil)
	switch {
	case len(unbound) == 0:
		return statusapply.Refusing(bound, c), look, refused, nil
	case !stands:
		return c, look, refused, err
	}
	// True only while lodia:operator can read each binding that was refused.
	for _, f := range unbound {
		switch held, err := bindingHeld(ctx, tenant, f.entry); {
		case err != nil:
			return kept, look, refused, err
		case !held:
			return c, look, refused, nil
		}
	}
	return at(statusapply.Refusing(bound, c), kept.ObservedGeneration), look, refused, nil
}

// bind applies the bindings as lodia:operator and, where that is forbidden, with a certificate that is never stored
// (docs/decisions/no-system-masters.md).
func (r *Reconciler) bind(ctx context.Context, cp *lodiav1alpha1.ControlPlane, tenant tenantAPI, kubeconfig []byte) ([]*failure, error) {
	refused, err := applyBindings(ctx, tenant, true)
	// A Forbidden ended the apply, so it is the last one.
	last := len(refused) - 1
	if last < 0 || !apierrors.IsForbidden(refused[last]) {
		return refused, err
	}
	once, err := r.bootstrap(ctx, cp, kubeconfig)
	if err != nil {
		refused[last].err = errors.Join(refused[last].err, fmt.Errorf("lodia:operator is forbidden, and no bootstrap certificate can be issued: %w", err))
		return refused, nil
	}
	defer once.client.Close()
	again, err := applyBindings(ctx, once, false)
	switch {
	// Without an answer the refusals of lodia:operator stand.
	case err != nil && len(again) == 0:
		return refused, err
	case err != nil:
		return again, err
	}
	return again, settle(ctx, tenant)
}

// bootstrap leaves it to PKI to report a client CA that has expired or is none: the tenant refuses what it signs.
func (r *Reconciler) bootstrap(ctx context.Context, cp *lodiav1alpha1.ControlPlane, kubeconfig []byte) (tenantAPI, error) {
	pair := &corev1.Secret{}
	name := contract.ClientCAKeySecret.Name(cp.Name)
	if err := r.Reader.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: name}, pair); err != nil {
		return tenantAPI{}, err
	}
	if message := keptApart(pair, cp); message != "" {
		return tenantAPI{}, errors.New(message)
	}
	ca, err := certs.Parse(pair.Data[corev1.TLSCertKey], pair.Data[corev1.TLSPrivateKeyKey])
	if err != nil {
		return tenantAPI{}, fmt.Errorf("secret %s: %w", name, err)
	}
	issued, err := ca.Issue(certs.Profile{CommonName: "lodia:bootstrap", Organizations: []string{"system:masters"}, Usages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}, r.Clock.Now(), bootstrapLifetime)
	if err != nil {
		return tenantAPI{}, err
	}
	cfg, err := tenantclient.Config(kubeconfig)
	if err != nil {
		return tenantAPI{}, err
	}
	cfg = rest.AnonymousClientConfig(cfg)
	if cfg.CertData, err = certs.CertPEM(issued.Cert); err != nil {
		return tenantAPI{}, err
	}
	if cfg.KeyData, err = certs.KeyPEM(issued.Key); err != nil {
		return tenantAPI{}, err
	}
	c, err := tenantclient.New(cfg, r.options())
	return tenantAPI{client: c, timeout: accessTimeout}, err
}

// applyBindings goes on past a binding that the tenant refuses, and stops at one without an answer.
func applyBindings(ctx context.Context, a tenantAPI, forbiddenStops bool) ([]*failure, error) {
	ctx, cancel := context.WithTimeout(ctx, accessTimeout)
	defer cancel()
	var refused []*failure
	for _, b := range bindings {
		body, err := json.Marshal(rbacv1ac.ClusterRoleBinding(b.name).
			WithLabels(map[string]string{lodiav1alpha1.ManagedByLabel: lodiav1alpha1.ManagedBy}).
			WithSubjects(rbacv1ac.Subject().WithKind(b.kind).WithAPIGroup(rbacv1.GroupName).WithName(b.name)).
			WithRoleRef(rbacv1ac.RoleRef().WithAPIGroup(rbacv1.GroupName).WithKind("ClusterRole").WithName(b.role)))
		if err != nil {
			return refused, err
		}
		e := bindingEntry(b.name)
		if err = a.apply(ctx, e, body); err == nil {
			continue
		}
		f := failed(e, err)
		if f.verdict == "" {
			return refused, f
		}
		refused = append(refused, f)
		// lodia:operator gets it for every binding once its own is gone.
		if forbiddenStops && apierrors.IsForbidden(err) {
			break
		}
	}
	return refused, nil
}

// settle waits for the tenant's authorizer, which learns of a new binding by a watch and refuses lodia:operator until then.
// After a second the pass goes on, and its next request says what is wrong.
func settle(ctx context.Context, a tenantAPI) error {
	err := wait.PollUntilContextTimeout(ctx, 50*time.Millisecond, time.Second, true, func(ctx context.Context) (bool, error) {
		return bindingHeld(ctx, a, bindingEntry(contract.OperatorUser))
	})
	if wait.Interrupted(err) {
		return nil
	}
	return err
}

// bindingHeld says whether a binding stands in the tenant, whatever became of a write of it.
// No admission policy or webhook judges a read, and lodia:operator can read only while its own binding stands.
func bindingHeld(ctx context.Context, a tenantAPI, e entry) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, accessTimeout)
	defer cancel()
	body, err := a.read(ctx, e)
	if err != nil {
		if f := failed(e, err); f.verdict == "" {
			return false, f
		}
	}
	return err == nil && body != nil, nil
}

func bindingEntry(name string) entry {
	return entry{Group: rbacv1.GroupName, Version: "v1", Kind: "ClusterRoleBinding", Name: name}
}

func isBinding(e entry) bool {
	for _, b := range bindings {
		if compareEntries(bindingEntry(b.name), e) == 0 {
			return true
		}
	}
	return false
}
