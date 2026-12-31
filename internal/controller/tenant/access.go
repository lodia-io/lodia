// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenant

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	rbacv1ac "k8s.io/client-go/applyconfigurations/rbac/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/statuswrite"
	"go.lodia.io/lodia/internal/tenantclient"
)

// bootstrapLifetime is for a certificate in system:masters, which exists in memory only
// (docs/decisions/no-system-masters.md).
const bootstrapLifetime = 10 * time.Minute

// binding is named as whom it binds.
type binding struct {
	name, kind, role string
}

var bindings = []binding{
	{contract.OperatorUser, rbacv1.UserKind, "cluster-admin"},
	{contract.ClusterAdminsGroup, rbacv1.GroupKind, "cluster-admin"},
	{contract.KubeletAPIAdminsGroup, rbacv1.GroupKind, "system:kubelet-api-admin"},
}

// access gives lodia:operator and the administrators their rights in the tenant, and then makes its own copies of its clients' CAs hold trust.
// It returns AccessReady, what it found of those copies, and the refusals.
// The error is of a request without an answer, which ends what the pass asks of the tenant.
// Where the tenant refused nothing, a True AccessReady is nil then, and so stays: whether the tenant can be reached is Health's to report.
func (r *Reconciler) access(ctx context.Context, cp *lodiav1alpha1.ControlPlane, tenant tenantAPI, kubeconfig []byte, trust *trust) (*metav1.Condition, trustLook, []*failure, error) {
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
	case err != nil && len(refused) == 0 && stands:
		return nil, look, nil, err
	case !confirmed && len(refused) == 0:
		return new(newCondition(cp, kept.Type, metav1.ConditionFalse, lodiav1alpha1.ReasonBinding, "the tenant has not confirmed the bindings since its API server became ready: "+apistatus.Failure(err))), look, nil, err
	case len(refused) == 0:
		return &bound, look, nil, err
	}
	c := refusal(cp, kept.Type, refused, nil, nil)
	switch {
	case len(unbound) == 0:
		return new(statuswrite.Refusing(bound, c)), look, refused, nil
	// Another binding got no answer then, so nothing says that all are bound.
	case !confirmed && !stands:
		return &c, look, refused, err
	}
	// True only while lodia:operator can read each binding that was refused.
	// No admission policy or webhook judges a read, and lodia:operator can read only while its own binding stands.
	for _, f := range unbound {
		existing, unread := tenant.look(ctx, f.entry, nil)
		switch _, _, answered := outcome(unread); {
		case unread != nil && !answered:
			return nil, look, refused, errors.Join(err, unread)
		case existing == nil:
			return &c, look, refused, err
		}
	}
	if stands {
		bound.ObservedGeneration = kept.ObservedGeneration
	}
	return new(statuswrite.Refusing(bound, c)), look, refused, err
}

// bind applies the bindings as lodia:operator and, where that is forbidden, with a certificate that is never stored
// (docs/decisions/no-system-masters.md).
// Without an error each has been asked for, so none is missing without a refusal.
func (r *Reconciler) bind(ctx context.Context, cp *lodiav1alpha1.ControlPlane, tenant tenantAPI, kubeconfig []byte) ([]*failure, error) {
	refused, unasked, err := applyBindings(ctx, tenant, bindings, true)
	// A Forbidden ended the apply, so it is the last one.
	last := len(refused) - 1
	if last < 0 || !apierrors.IsForbidden(refused[last]) {
		return refused, err
	}
	masters, err := r.bootstrap(ctx, cp, kubeconfig)
	if err != nil {
		refused[last].err = errors.Join(refused[last].err, fmt.Errorf("lodia:operator is forbidden, and no bootstrap certificate can be issued: %w", err))
		refused[last].verdict += "; no bootstrap certificate can be issued: " + apistatus.Failure(err)
		more, _, err := applyBindings(ctx, tenant, unasked, false)
		return append(refused, more...), err
	}
	defer masters.Close()
	again, _, err := applyBindings(ctx, tenantAPI{client: masters, seen: map[entry]*object{}, kept: tenant.kept}, bindings, false)
	switch {
	// Without an answer the refusals of lodia:operator stand.
	case err != nil && len(again) == 0:
		return refused, err
	case err != nil:
		return again, err
	}
	return again, settle(ctx, tenant)
}

// bootstrap leaves it to CertificatesReady to report a client CA that is none: the tenant refuses what it signs.
func (r *Reconciler) bootstrap(ctx context.Context, cp *lodiav1alpha1.ControlPlane, kubeconfig []byte) (*tenantclient.Client, error) {
	pair := &corev1.Secret{}
	name := contract.ClientCAKeySecret.Name(cp.Name)
	if err := r.Reader.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: name}, pair); err != nil {
		return nil, fmt.Errorf("read Secret %s: %w", name, err)
	}
	if message := keptApart(pair, cp); message != "" {
		return nil, errors.New(message)
	}
	ca, err := certs.Parse(pair.Data[corev1.TLSCertKey], pair.Data[corev1.TLSPrivateKeyKey])
	if err != nil {
		return nil, fmt.Errorf("read Secret %s: %w", name, err)
	}
	ca.Links, _ = certs.ParseCerts(pair.Data[contract.LinksKey])
	issued, err := ca.Issue(certs.Profile{CommonName: "lodia:bootstrap", Organizations: []string{"system:masters"}, Usages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}, r.Clock.Now(), bootstrapLifetime)
	if err != nil {
		return nil, err
	}
	cfg, err := tenantclient.Config(kubeconfig)
	if err != nil {
		return nil, err
	}
	cfg = rest.AnonymousClientConfig(cfg)
	if cfg.CertData, err = certs.CertPEM(issued.Cert, issued.Links...); err != nil {
		return nil, err
	}
	if cfg.KeyData, err = certs.KeyPEM(issued.Key); err != nil {
		return nil, err
	}
	return tenantclient.New(cfg, r.options())
}

// applyBindings goes on past a binding that the tenant refuses, and stops at one without an answer.
// Where a Forbidden stops it, too, it returns those that it has not asked for: lodia:operator gets one for every binding once its own is gone.
func applyBindings(ctx context.Context, a tenantAPI, wanted []binding, forbiddenStops bool) ([]*failure, []binding, error) {
	var refused []*failure
	for i, b := range wanted {
		rendered, err := runtime.DefaultUnstructuredConverter.ToUnstructured(rbacv1ac.ClusterRoleBinding(b.name).
			WithLabels(map[string]string{lodiav1alpha1.ManagedByLabel: lodiav1alpha1.ManagedBy}).
			WithSubjects(rbacv1ac.Subject().WithKind(b.kind).WithAPIGroup(rbacv1.GroupName).WithName(b.name)).
			WithRoleRef(rbacv1ac.RoleRef().WithAPIGroup(rbacv1.GroupName).WithKind("ClusterRole").WithName(b.role)))
		if err != nil {
			return refused, nil, err
		}
		if err = a.apply(ctx, &unstructured.Unstructured{Object: rendered}, true); err == nil {
			continue
		}
		f, ok := errors.AsType[*failure](err)
		if !ok || f.verdict == "" {
			return refused, nil, err
		}
		refused = append(refused, f)
		if forbiddenStops && apierrors.IsForbidden(err) {
			return refused, wanted[i+1:], nil
		}
	}
	return refused, nil, nil
}

// settle waits for the tenant's authorizer, which learns of a new binding by a watch and refuses lodia:operator until then.
// After a second the pass goes on, and its next request says what is wrong.
func settle(ctx context.Context, a tenantAPI) error {
	err := wait.PollUntilContextTimeout(ctx, 50*time.Millisecond, time.Second, true, func(ctx context.Context) (bool, error) {
		existing, err := a.look(ctx, bindingEntry(contract.OperatorUser), nil)
		if _, _, answered := outcome(err); answered {
			return false, nil
		}
		return existing != nil, err
	})
	if wait.Interrupted(err) {
		return nil
	}
	return err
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
