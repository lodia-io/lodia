// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/duration"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/admissionpolicy"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/statuswrite"
	"go.lodia.io/lodia/internal/wake"
)

const (
	kubeconfigRequestName         = "kubeconfigrequest"
	kubeconfigRequestFieldManager = "lodia/" + kubeconfigRequestName
	controlPlaneRefField          = "spec.controlPlaneRef.name"

	// The prefixes keep a requested name apart from Kubernetes' and Lodia's own.
	// View has one for itself, or RBAC would add what the tenant binds to the person's lodia:user: name.
	userPrefix   = "lodia:user:"
	viewerPrefix = "lodia:viewer:"
)

// KubeconfigRequestReconciler answers KubeconfigRequests (docs/decisions/short-lived-kubeconfigs.md).
type KubeconfigRequestReconciler struct {
	client.Client
	// Reader must not be a cache: the manager's has no data of a Secret, and not this admission policy.
	Reader client.Reader
	Events events.EventRecorder
	Clock  clock.PassiveClock
	// PolicyGrace and SignerPropagation are as in Part.
	PolicyGrace       time.Duration
	SignerPropagation time.Duration
}

func (r *KubeconfigRequestReconciler) SetupWithManager(mgr ctrl.Manager, workers int) error {
	r.Events = mgr.GetEventRecorder("lodia.io/" + kubeconfigRequestName)
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &lodiav1alpha1.KubeconfigRequest{}, controlPlaneRefField, func(obj client.Object) []string {
		return []string{obj.(*lodiav1alpha1.KubeconfigRequest).Spec.ControlPlaneRef.Name}
	}); err != nil {
		return err
	}
	inputs := predicate.NewPredicateFuncs(func(secret client.Object) bool {
		cp, ok := secret.GetLabels()[lodiav1alpha1.ControlPlaneLabel]
		return ok && slices.Contains([]string{cp + "-cakey-" + requestCA, lodiav1alpha1.ClientCASecret.Name(cp), lodiav1alpha1.CABundleSecret.Name(cp)}, secret.GetName())
	})
	return ctrl.NewControllerManagedBy(mgr).
		Named(kubeconfigRequestName).
		For(&lodiav1alpha1.KubeconfigRequest{}).
		Watches(&lodiav1alpha1.ControlPlane{}, handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, cp client.Object) []reconcile.Request {
			return r.requestsOf(ctx, cp.GetNamespace(), cp.GetName())
		}), builder.WithPredicates(requestWatch)).
		WatchesMetadata(&corev1.Secret{}, handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, secret client.Object) []reconcile.Request {
			return r.requestsOf(ctx, secret.GetNamespace(), secret.GetLabels()[lodiav1alpha1.ControlPlaneLabel])
		}), builder.WithPredicates(inputs)).
		WithOptions(controller.Options{MaxConcurrentReconciles: workers, ReconciliationTimeout: time.Minute, RateLimiter: consistency.BackOff()}).
		Complete(r)
}

var requestWatch = wake.On(requestReads, requestWakes)

func requestReads(cp *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	c := wake.Copy(cp)
	c.Status.Endpoint = cp.Status.Endpoint
	return c
}

func requestWakes(c *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	wake.Clear(c)
	wake.Endpoint(c)
	return c
}

func (r *KubeconfigRequestReconciler) requestsOf(ctx context.Context, namespace, controlPlane string) []reconcile.Request {
	var list lodiav1alpha1.KubeconfigRequestList
	if err := r.List(ctx, &list, client.InNamespace(namespace), client.MatchingFields{controlPlaneRefField: controlPlane}); err != nil {
		logf.FromContext(ctx).Error(err, "could not list the KubeconfigRequests of a ControlPlane", "controller", kubeconfigRequestName, "controlPlane", client.ObjectKey{Namespace: namespace, Name: controlPlane})
		return nil
	}
	requests := make([]reconcile.Request, 0, len(list.Items))
	for i := range list.Items {
		requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&list.Items[i])})
	}
	return requests
}

// +kubebuilder:rbac:groups=lodia.io,resources=kubeconfigrequests,verbs=list;watch;delete
// +kubebuilder:rbac:groups=lodia.io,resources=kubeconfigrequests/status,verbs=patch
// +kubebuilder:rbac:groups=lodia.io,resources=controlplanes,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch
// +kubebuilder:rbac:groups=admissionregistration.k8s.io,resources=validatingadmissionpolicies;validatingadmissionpolicybindings,verbs=get,resourceNames=kubeconfigrequests.lodia.io
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

// Reconcile answers a request once.
// Its status write conflicts where what it would change has changed since the pass read it, so that a pass on a stale cache hands out no second certificate.
func (r *KubeconfigRequestReconciler) Reconcile(ctx context.Context, req ctrl.Request) (result ctrl.Result, err error) {
	defer consistency.ComeBack(&result, &err)
	kr := &lodiav1alpha1.KubeconfigRequest{}
	if err := r.Get(ctx, req.NamespacedName, kr); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	now := r.Clock.Now()
	deadline := kr.CreationTimestamp.Add(time.Duration(kr.Spec.ExpirationSeconds) * time.Second)
	if !now.Before(deadline) {
		err := r.Delete(ctx, kr, client.Preconditions{UID: &kr.UID})
		if apierrors.IsNotFound(err) || consistency.Overtaken(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}
	wait := ctrl.Result{RequeueAfter: (deadline.Sub(now) + time.Second - 1).Truncate(time.Second)}
	if ready := meta.FindStatusCondition(kr.Status.Conditions, lodiav1alpha1.ConditionReady); ready != nil &&
		(ready.Status == metav1.ConditionTrue || ready.Reason == lodiav1alpha1.ReasonRequestInvalid || ready.Reason == lodiav1alpha1.ReasonPolicyNotEnforced) {
		return wait, nil
	}

	notReady := func(reason, message string) (ctrl.Result, error) {
		condition := metav1.Condition{Type: lodiav1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: reason, Message: message}
		if err := r.applyStatus(ctx, kr, now, condition, nil, nil); err != nil {
			return ctrl.Result{}, err
		}
		return wait, nil
	}
	if why, err := unenforced(ctx, r.Reader, lodiav1alpha1.KubeconfigRequestPolicy, "the request", kr.CreationTimestamp.Time, r.PolicyGrace); err != nil {
		return ctrl.Result{}, err
	} else if why != "" {
		return notReady(lodiav1alpha1.ReasonPolicyNotEnforced, "Lodia cannot tell whether the admission policy "+lodiav1alpha1.KubeconfigRequestPolicy+" checked this request: "+why+"; nothing is issued for it, create another once the policy is in place")
	}
	csr, why := parseRequest(kr.Spec.Request)
	if why != "" {
		return notReady(lodiav1alpha1.ReasonRequestInvalid, "spec.request "+why+"; create another request")
	}
	cp := &lodiav1alpha1.ControlPlane{}
	if err := r.Get(ctx, types.NamespacedName{Namespace: kr.Namespace, Name: kr.Spec.ControlPlaneRef.Name}, cp); apierrors.IsNotFound(err) {
		return notReady(lodiav1alpha1.ReasonControlPlaneNotFound, "no ControlPlane "+kr.Spec.ControlPlaneRef.Name+" in this namespace")
	} else if err != nil {
		return ctrl.Result{}, err
	}
	cp = requestReads(cp)
	if cp.Status.Endpoint == (lodiav1alpha1.EndpointStatus{}) {
		return notReady(lodiav1alpha1.ReasonWaitingForEndpoint, "status.endpoint of ControlPlane "+cp.Name+" is not published yet")
	}
	ca, err := r.input(ctx, cp, cp.Name+"-cakey-"+requestCA)
	if err != nil {
		return ctrl.Result{}, err
	}
	trusted, err := r.input(ctx, cp, lodiav1alpha1.ClientCASecret.Name(cp.Name))
	if err != nil {
		return ctrl.Result{}, err
	}
	bundle, err := r.input(ctx, cp, lodiav1alpha1.CABundleSecret.Name(cp.Name))
	if err != nil {
		return ctrl.Result{}, err
	}
	told := readTold(trusted).requests
	signer, taken := readRecord(ca).beside(told), takenAt(trusted, r.SignerPropagation)
	var missing []string
	if signer.own == nil || !now.Before(signer.own.Cert.NotAfter) {
		missing = append(missing, "a valid request CA in Secret "+cp.Name+"-cakey-"+requestCA)
	} else if !signer.signs(told, come(taken, now), now) {
		trust := "every API server to trust the request CA"
		if taken.After(now) && told.has(signer.own.Cert) {
			trust += ", at " + rfc3339(taken)
			wait.RequeueAfter = min(wait.RequeueAfter, taken.Sub(now))
		}
		missing = append(missing, trust)
	}
	if len(data(bundle, lodiav1alpha1.CACertKey)) == 0 {
		missing = append(missing, "the CA bundle in Secret "+lodiav1alpha1.CABundleSecret.Name(cp.Name))
	}
	if len(missing) > 0 {
		return notReady(lodiav1alpha1.ReasonWaitingForCertificates, "waiting for "+strings.Join(missing, " and "))
	}

	user := userPrefix + kr.Spec.Username
	var groups []string
	switch kr.Spec.Access {
	case lodiav1alpha1.KubeconfigAccessClusterAdmin:
		groups = []string{contract.ClusterAdminsGroup}
	case lodiav1alpha1.KubeconfigAccessView:
		user = viewerPrefix + kr.Spec.Username
		groups = []string{lodiav1alpha1.KubeconfigViewersGroup}
	}
	cert, err := signer.own.Sign(certs.Profile{CommonName: user, Organizations: groups, Usages: clientAuth}, csr.PublicKey, now, deadline.Sub(now))
	if err != nil {
		return ctrl.Result{}, err
	}
	kubeconfig, err := requestKubeconfig(cp.Name, cp.Status.Endpoint.APIServer, bundle.Data[lodiav1alpha1.CACertKey], user, cert, signer.own.Links)
	if err != nil {
		return ctrl.Result{}, err
	}
	condition := metav1.Condition{Type: lodiav1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonIssued, Message: "status.kubeconfig holds a certificate for " + user + " until " + cert.NotAfter.UTC().Format(time.RFC3339)}
	fingerprint := sha256.Sum256(cert.Raw)
	credential := "X509SHA256=" + hex.EncodeToString(fingerprint[:])
	if err := r.applyStatus(ctx, kr, now, condition, kubeconfig, new(metav1.NewTime(cert.NotAfter))); err != nil {
		// An API server's 4xx answer, a conflict included, stored nothing.
		var status apierrors.APIStatus
		if errors.As(err, &status) && status.Status().Code >= 400 && status.Status().Code < 500 {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, fmt.Errorf("%w; the write may have stored credential-id %s", err, credential)
	}
	logf.FromContext(ctx).Info("issued a certificate", "uid", kr.UID, "user", user, "access", kr.Spec.Access,
		"credentialID", credential, "notAfter", cert.NotAfter.UTC().Format(time.RFC3339))
	return wait, nil
}

// unenforced says why the admission policy name may not have checked what, created at created.
// A policy that was made again since tells nothing of what the one before it checked.
func unenforced(ctx context.Context, reader client.Reader, name, what string, created time.Time, grace time.Duration) (string, error) {
	key := client.ObjectKey{Name: name}
	policy := &admissionregistrationv1.ValidatingAdmissionPolicy{}
	if err := reader.Get(ctx, key, policy); apierrors.IsNotFound(err) {
		return admissionpolicy.Unenforced(nil, nil), nil
	} else if err != nil {
		return "", fmt.Errorf("read the admission policy %s: %w", name, err)
	}
	binding := &admissionregistrationv1.ValidatingAdmissionPolicyBinding{}
	if err := reader.Get(ctx, key, binding); apierrors.IsNotFound(err) {
		binding = nil
	} else if err != nil {
		return "", fmt.Errorf("read the binding of the admission policy %s: %w", name, err)
	}
	if why := admissionpolicy.Unenforced(policy, binding); why != "" {
		return why, nil
	}
	switch {
	case created.Before(policy.CreationTimestamp.Add(grace)):
		return what + " was created less than " + duration.HumanDuration(grace) + " after the policy as it stands, or before it", nil
	case created.Before(binding.CreationTimestamp.Add(grace)):
		return what + " was created less than " + duration.HumanDuration(grace) + " after its binding as it stands, or before it", nil
	}
	return "", nil
}

func parseRequest(request []byte) (*x509.CertificateRequest, string) {
	block, _ := pem.Decode(request)
	if block == nil {
		return nil, "is not a PEM certificate request"
	}
	csr, err := x509.ParseCertificateRequest(block.Bytes)
	if err != nil {
		return nil, "does not parse: " + err.Error()
	}
	if err := csr.CheckSignature(); err != nil {
		return nil, "is not signed by the key it carries: " + err.Error()
	}
	switch key := csr.PublicKey.(type) {
	case *rsa.PublicKey:
		// crypto/tls refuses a client certificate of more than 8192 bits (go1.26.10 src/crypto/tls/handshake_server.go#L955-L960).
		if bits := key.N.BitLen(); bits < 2048 || bits > 8192 {
			return nil, "carries an RSA key of " + strconv.Itoa(bits) + " bits, not 2048 to 8192"
		}
	case *ecdsa.PublicKey:
		if key.Curve != elliptic.P256() && key.Curve != elliptic.P384() && key.Curve != elliptic.P521() {
			return nil, "carries an ECDSA key on " + key.Curve.Params().Name + ", not P-256, P-384 or P-521"
		}
	case ed25519.PublicKey:
	default:
		return nil, fmt.Sprintf("carries a %T, not an RSA, ECDSA or Ed25519 key", key)
	}
	return csr, ""
}

func (r *KubeconfigRequestReconciler) input(ctx context.Context, cp *lodiav1alpha1.ControlPlane, name string) (*corev1.Secret, error) {
	s := &corev1.Secret{}
	if err := r.Reader.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: name}, s); apierrors.IsNotFound(err) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	// A predecessor's of the same name holds other CAs.
	if !metav1.IsControlledBy(s, cp) {
		return nil, nil
	}
	return s, nil
}

// requestKubeconfig has no key: its holder adds theirs.
func requestKubeconfig(controlPlane string, api lodiav1alpha1.HostPort, caBundle []byte, user string, cert *x509.Certificate, links []*x509.Certificate) ([]byte, error) {
	certPEM, err := certs.CertPEM(cert, links...)
	if err != nil {
		return nil, err
	}
	return certs.Kubeconfig(controlPlane, "https://"+net.JoinHostPort(api.Host, strconv.Itoa(int(api.Port))), user, caBundle, certPEM, nil, true)
}

func (r *KubeconfigRequestReconciler) applyStatus(ctx context.Context, kr *lodiav1alpha1.KubeconfigRequest, now time.Time, c metav1.Condition, kubeconfig []byte, expiration *metav1.Time) error {
	c.ObservedGeneration, c.LastTransitionTime = kr.Generation, metav1.NewTime(now)
	w := statuswrite.Writer{Client: r.Client, Manager: kubeconfigRequestFieldManager, Events: r.Events}
	if _, err := statuswrite.Write(ctx, w, kr, func(next *lodiav1alpha1.KubeconfigRequest) {
		next.Status.Kubeconfig, next.Status.ExpirationTime = kubeconfig, expiration
		meta.SetStatusCondition(&next.Status.Conditions, c)
	}); err != nil {
		return fmt.Errorf("write the status of KubeconfigRequest %s: %w", kr.Name, err)
	}
	return nil
}
