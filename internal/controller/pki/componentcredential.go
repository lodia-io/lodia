// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/go-jose/go-jose/v4"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	corev1ac "k8s.io/client-go/applyconfigurations/core/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	rbacv1ac "k8s.io/client-go/applyconfigurations/rbac/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/jsonscan"
	"go.lodia.io/lodia/internal/ownership"
	"go.lodia.io/lodia/internal/restore"
	"go.lodia.io/lodia/internal/sakeys"
	"go.lodia.io/lodia/internal/statuswrite"
	"go.lodia.io/lodia/internal/tenantclient"
)

const (
	componentCredentialName         = "componentcredential"
	componentCredentialFieldManager = "lodia/" + componentCredentialName
	credentialControlPlaneField     = "metadata.name.controlPlane"

	tokenSeconds = 7 * 24 * 60 * 60
	// maxToken bounds what Lodia stores twice, and Cluster API a third time.
	maxToken = 16 << 10
	// The floor is half the shortest service-account-max-token-expiration that a ControlPlane admits.
	minRenewal = 30 * time.Minute
	maxRenewal = 24 * time.Hour

	// credentialTimeout bounds each request to the tenant.
	credentialTimeout = 10 * time.Second
	credentialRetry   = time.Minute
	credentialRecheck = 10 * time.Minute
)

// bearerToken is RFC 6750's b64token, the only token a bearer header carries (https://www.rfc-editor.org/rfc/rfc6750#section-2.1).
var bearerToken = regexp.MustCompile(`^[-A-Za-z0-9._~+/]+=*$`)

// ComponentCredentialReconciler keeps a token of a component's ServiceAccount in the tenant (docs/decisions/a-credential-per-component.md).
type ComponentCredentialReconciler struct {
	client.Client
	// Reader must not be a cache: the manager's has no data of a Secret.
	Reader  client.Reader
	Secrets client.Reader
	Events  events.EventRecorder
	Clock   clock.PassiveClock
	// Dial is for tests: envtest has no DNS for the tenant's Service.
	Dial func(ctx context.Context, network, address string) (net.Conn, error)

	workers int
	mu      sync.Mutex
	clients *tenantclient.Clients
}

func (r *ComponentCredentialReconciler) SetupWithManager(mgr ctrl.Manager, workers int) error {
	r.Events = mgr.GetEventRecorder("lodia.io/" + componentCredentialName)
	r.workers = workers
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &lodiav1alpha1.ComponentCredential{}, credentialControlPlaneField, credentialControlPlane); err != nil {
		return err
	}
	read := predicate.NewPredicateFuncs(func(secret client.Object) bool {
		cp, ok := secret.GetLabels()[lodiav1alpha1.ControlPlaneLabel]
		return ok && (secret.GetName() == lodiav1alpha1.CABundleSecret.Name(cp) || secret.GetName() == lodiav1alpha1.ServiceAccountKeysSecret.Name(cp))
	})
	return ctrl.NewControllerManagedBy(mgr).
		Named(componentCredentialName).
		For(&lodiav1alpha1.ComponentCredential{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Watches(&lodiav1alpha1.ControlPlane{}, r.controlPlaneEvents()).
		WatchesMetadata(&corev1.Secret{}, handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, secret client.Object) []reconcile.Request {
			var requests []reconcile.Request
			for _, cc := range r.credentialsOf(ctx, client.ObjectKey{Namespace: secret.GetNamespace(), Name: secret.GetLabels()[lodiav1alpha1.ControlPlaneLabel]}) {
				requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&cc)})
			}
			return requests
		}), builder.WithPredicates(read)).
		WithOptions(controller.Options{MaxConcurrentReconciles: workers, ReconciliationTimeout: time.Minute, RateLimiter: consistency.BackOff()}).
		Complete(r)
}

func credentialControlPlane(obj client.Object) []string {
	controlPlane, _, _ := strings.Cut(obj.GetName(), ".")
	return []string{controlPlane}
}

func (r *ComponentCredentialReconciler) controlPlaneEvents() handler.Funcs {
	return handler.Funcs{
		CreateFunc: func(ctx context.Context, e event.CreateEvent, queue workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			r.wake(ctx, e.Object, queue, false)
		},
		UpdateFunc: func(ctx context.Context, e event.UpdateEvent, queue workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			before, after := e.ObjectOld.(*lodiav1alpha1.ControlPlane), e.ObjectNew.(*lodiav1alpha1.ControlPlane)
			switch {
			case before.Generation != after.Generation || before.UID != after.UID:
				r.wake(ctx, after, queue, false)
			case !accessReady(before) && accessReady(after):
				// A tenant can make AccessReady alternate, so this wakes no credential that has reached it, nor one that the gate holds.
				// A pass meets an error of the gate again and returns it.
				if unmet, _ := restore.Unreleased(ctx, r.Client, after); len(unmet) == 0 {
					r.wake(ctx, after, queue, true)
				}
			}
		},
		DeleteFunc: func(ctx context.Context, e event.DeleteEvent, queue workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			r.forget(client.ObjectKeyFromObject(e.Object))
			r.wake(ctx, e.Object, queue, false)
		},
	}
}

// wake queues the credentials of a ControlPlane, with unreached only those without the finalizer, which the first pass into the tenant sets.
func (r *ComponentCredentialReconciler) wake(ctx context.Context, cp client.Object, queue workqueue.TypedRateLimitingInterface[reconcile.Request], unreached bool) {
	for _, cc := range r.credentialsOf(ctx, client.ObjectKeyFromObject(cp)) {
		if unreached && controllerutil.ContainsFinalizer(&cc, lodiav1alpha1.ComponentCredentialFinalizer) {
			continue
		}
		queue.Add(reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&cc)})
	}
}

func (r *ComponentCredentialReconciler) credentialsOf(ctx context.Context, cp client.ObjectKey) []lodiav1alpha1.ComponentCredential {
	var list lodiav1alpha1.ComponentCredentialList
	if err := r.List(ctx, &list, client.InNamespace(cp.Namespace), client.MatchingFields{credentialControlPlaneField: cp.Name}); err != nil {
		logf.FromContext(ctx).Error(err, "could not list the ComponentCredentials of a ControlPlane", "controller", componentCredentialName, "controlPlane", cp)
		return nil
	}
	return list.Items
}

type credential struct {
	cc             *lodiav1alpha1.ComponentCredential
	cp             *lodiav1alpha1.ControlPlane
	secret         string
	serviceAccount string
	binding        string
	now            time.Time

	// stored is the Secret as the pass read it, nil if there is none.
	stored *corev1.Secret
	// ours says whether this ControlPlane controls the Secret.
	ours bool
	// signingKey is the id of the key that signs the tenant's tokens, empty while <cp>-sa-keys does not say it.
	signingKey string

	tenant     *tenantclient.Client
	problems   []string
	unanswered bool
	// applied says that the tenant took the ServiceAccount and the binding.
	applied bool
	// works is the verdict on the token that the Secret holds, nil without one.
	works *bool
	// renewal is when the token the pass ends with is due, zero if it ends with none.
	renewal time.Time
}

func (c *credential) identity() string {
	return metav1.NamespaceSystem + "/" + c.serviceAccount
}

// +kubebuilder:rbac:groups=lodia.io,resources=componentcredentials,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups=lodia.io,resources=componentcredentials/status,verbs=patch
// +kubebuilder:rbac:groups=lodia.io,resources=controlplanes,verbs=get;list;watch
// +kubebuilder:rbac:groups=lodia.io,resources=controlplanes/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

func (r *ComponentCredentialReconciler) Reconcile(ctx context.Context, req ctrl.Request) (result ctrl.Result, err error) {
	defer consistency.ComeBack(&result, &err)
	cc := &lodiav1alpha1.ComponentCredential{}
	if err := r.Get(ctx, req.NamespacedName, cc); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	controlPlane, component, _ := strings.Cut(cc.Name, ".")
	c := &credential{
		cc:             cc,
		secret:         lodiav1alpha1.ComponentCredentialSecretName(cc.Name),
		serviceAccount: lodiav1alpha1.ComponentServiceAccountName(component),
		binding:        lodiav1alpha1.ComponentClusterRoleBindingName(component),
		now:            r.Clock.Now(),
	}
	key := types.NamespacedName{Namespace: cc.Namespace, Name: controlPlane}
	if cc.DeletionTimestamp != nil {
		return r.delete(ctx, c, key)
	}
	c.cp = &lodiav1alpha1.ControlPlane{}
	if err := r.Get(ctx, key, c.cp); apierrors.IsNotFound(err) {
		r.forget(key)
		c.problems = append(c.problems, "no ControlPlane "+controlPlane+" in this namespace")
		// The finalizer stands for one tenant, and a ControlPlane that takes the name later is another.
		if err := r.setFinalizer(ctx, cc, false); err != nil {
			return ctrl.Result{}, r.failed(ctx, c, lodiav1alpha1.ReasonControlPlaneNotFound, err)
		}
		return ctrl.Result{}, r.report(ctx, c, lodiav1alpha1.ReasonControlPlaneNotFound, c.told())
	} else if err != nil {
		return ctrl.Result{}, err
	}
	c.stored = &corev1.Secret{}
	if err := r.Reader.Get(ctx, client.ObjectKey{Namespace: cc.Namespace, Name: c.secret}, c.stored); apierrors.IsNotFound(err) {
		c.stored = nil
	} else if err != nil {
		return ctrl.Result{}, err
	}
	if c.stored != nil {
		if ref := ownership.ControlledElsewhere(c.stored, c.cp); ref != nil {
			return r.retry(ctx, c, lodiav1alpha1.ReasonObjectsControlledElsewhere, ownership.ControlledBy("Secret "+c.secret, ref))
		}
		c.ours = metav1.IsControlledBy(c.stored, c.cp)
	}
	unmet, err := restore.Unreleased(ctx, r.Client, c.cp)
	if err != nil {
		return ctrl.Result{}, err
	}
	if len(unmet) > 0 {
		return r.retry(ctx, c, lodiav1alpha1.ReasonAwaitingRelease, "nothing is issued while "+strings.Join(unmet, "; "))
	}
	kubeconfig, err := r.input(ctx, c.cp, lodiav1alpha1.LodiaKubeconfigSecret.Name(c.cp.Name))
	if err != nil {
		return ctrl.Result{}, err
	}
	bundle, err := r.input(ctx, c.cp, lodiav1alpha1.CABundleSecret.Name(c.cp.Name))
	if err != nil {
		return ctrl.Result{}, err
	}
	if kubeconfig == nil || bundle == nil {
		return r.retry(ctx, c, lodiav1alpha1.ReasonWaitingForAccess, "waiting for Lodia's kubeconfig, Secret "+lodiav1alpha1.LodiaKubeconfigSecret.Name(c.cp.Name)+", and the CA bundle, Secret "+lodiav1alpha1.CABundleSecret.Name(c.cp.Name))
	}
	if c.signingKey, err = r.signingKey(ctx, c.cp); err != nil {
		return ctrl.Result{}, err
	}
	// A renewal does not wait: AccessReady is also False while only the scheduler has no ready replica.
	if !c.ours && !accessReady(c.cp) {
		return r.retry(ctx, c, lodiav1alpha1.ReasonWaitingForAccess, "AccessReady is not True")
	}
	if c.tenant, err = r.clientOf(key, kubeconfig.Data[lodiav1alpha1.KubeconfigKey]); err != nil {
		return ctrl.Result{}, err
	}

	if err := r.setFinalizer(ctx, cc, true); err != nil {
		return ctrl.Result{}, r.failed(ctx, c, "", err)
	}
	if err := c.apply(ctx); err != nil {
		return ctrl.Result{}, err
	}
	var token []byte
	if !c.unanswered {
		if token, err = c.review(ctx); err != nil {
			return ctrl.Result{}, err
		}
	}
	fresh := false
	// A refusal withholds only a first token.
	if token == nil && !c.unanswered && (c.applied || c.ours) {
		if token, err = c.request(ctx); err != nil {
			return ctrl.Result{}, err
		}
		fresh = token != nil
	}
	if token != nil {
		if err := r.store(ctx, c, token, bundle.Data[lodiav1alpha1.CACertKey]); err != nil {
			return ctrl.Result{}, r.failed(ctx, c, "", err)
		}
		if fresh {
			c.works = new(true)
		}
	}
	switch {
	case c.unanswered:
		return r.retry(ctx, c, lodiav1alpha1.ReasonWaitingForAccess, c.told())
	case len(c.problems) > 0:
		return r.retry(ctx, c, lodiav1alpha1.ReasonRefused, c.told())
	}
	return r.retry(ctx, c, lodiav1alpha1.ReasonIssued, "")
}

func accessReady(cp *lodiav1alpha1.ControlPlane) bool {
	c := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionAccessReady)
	return c != nil && c.Status == metav1.ConditionTrue
}

// input is a Secret of the builder's that this ControlPlane controls, nil if there is none.
func (r *ComponentCredentialReconciler) input(ctx context.Context, cp *lodiav1alpha1.ControlPlane, name string) (*corev1.Secret, error) {
	key := client.ObjectKey{Namespace: cp.Namespace, Name: name}
	s := &corev1.Secret{}
	err := r.Secrets.Get(ctx, key, s)
	if err == nil && !metav1.IsControlledBy(s, cp) {
		// A wait is never decided on a copy, which may be out of date.
		s = &corev1.Secret{}
		err = r.Reader.Get(ctx, key, s)
	}
	if apierrors.IsNotFound(err) || err == nil && !metav1.IsControlledBy(s, cp) {
		return nil, nil
	}
	return s, err
}

func (r *ComponentCredentialReconciler) signingKey(ctx context.Context, cp *lodiav1alpha1.ControlPlane) (string, error) {
	keys := &metav1.PartialObjectMetadata{}
	keys.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Secret"))
	err := r.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: lodiav1alpha1.ServiceAccountKeysSecret.Name(cp.Name)}, keys)
	return keys.Annotations[signingKeyIDAnnotation], client.IgnoreNotFound(err)
}

func (r *ComponentCredentialReconciler) setFinalizer(ctx context.Context, cc *lodiav1alpha1.ComponentCredential, held bool) error {
	if controllerutil.ContainsFinalizer(cc, lodiav1alpha1.ComponentCredentialFinalizer) == held {
		return nil
	}
	patch := client.MergeFromWithOptions(cc.DeepCopy(), client.MergeFromWithOptimisticLock{})
	if held {
		controllerutil.AddFinalizer(cc, lodiav1alpha1.ComponentCredentialFinalizer)
	} else {
		controllerutil.RemoveFinalizer(cc, lodiav1alpha1.ComponentCredentialFinalizer)
	}
	if err := consistency.Locked(r.Patch(ctx, cc, patch, client.FieldOwner(componentCredentialFieldManager))); err != nil {
		return fmt.Errorf("write the finalizers of ComponentCredential %s: %w", cc.Name, err)
	}
	return nil
}

// tokenReview is the request that carries a token.
const tokenReview = "the TokenReview"

// do sends one request to the tenant, and says whether the tenant took it.
// Under gone a 404 counts as taken, as a delete's does.
func (c *credential) do(ctx context.Context, what string, request *rest.Request, gone bool) ([]byte, bool) {
	ctx, cancel := context.WithTimeout(ctx, credentialTimeout)
	defer cancel()
	body, err := c.tenant.Do(ctx, request)
	if what == tokenReview {
		err = apistatus.OfSecret(err)
	}
	switch {
	case err == nil:
		return body, true
	case gone && apierrors.IsNotFound(err):
		return nil, true
	}
	logf.FromContext(ctx).V(1).Info("the tenant did not take a request", "object", what, "error", err)
	switch {
	case errors.Is(err, tenantclient.ErrResponseTooLong):
		c.problems = append(c.problems, fmt.Sprintf("the tenant's answer to %s is longer than %d bytes", what, tenantclient.MaxResponseBytes))
	case apistatus.Refused(err):
		c.problems = append(c.problems, what+" "+tenantclient.Refused(err))
	default:
		c.unanswered = true
		c.problems = append(c.problems, "the request to the tenant's API server for "+what+" failed: "+apistatus.Why(err))
	}
	return nil, false
}

func (c *credential) refuse(ctx context.Context, problem string) {
	logf.FromContext(ctx).V(1).Info("Lodia refuses the tenant's answer", "problem", problem)
	c.problems = append(c.problems, problem)
}

func (c *credential) told() string {
	return strings.Join(c.problems, "; ")
}

func (c *credential) applyRequest(name string, configuration any) (*rest.Request, error) {
	body, err := json.Marshal(configuration)
	if err != nil {
		return nil, err
	}
	return c.tenant.Patch(types.ApplyPatchType).Name(name).
		VersionedParams(&metav1.PatchOptions{FieldManager: componentCredentialFieldManager, Force: new(true)}, metav1.ParameterCodec).Body(body), nil
}

func (c *credential) apply(ctx context.Context) error {
	managed := map[string]string{lodiav1alpha1.ManagedByLabel: lodiav1alpha1.ManagedBy}
	request, err := c.applyRequest(c.serviceAccount, corev1ac.ServiceAccount(c.serviceAccount, metav1.NamespaceSystem).WithLabels(managed))
	if err != nil {
		return err
	}
	_, took := c.do(ctx, "ServiceAccount "+c.identity(), request.Prefix("api", "v1").Namespace(metav1.NamespaceSystem).Resource("serviceaccounts"), false)
	if c.unanswered {
		return nil
	}
	clusterAdmin := c.cc.Spec != nil && c.cc.Spec.Access == lodiav1alpha1.ComponentAccessClusterAdmin
	request = c.tenant.Delete().Name(c.binding)
	if clusterAdmin {
		request, err = c.applyRequest(c.binding, rbacv1ac.ClusterRoleBinding(c.binding).
			WithLabels(managed).
			WithSubjects(rbacv1ac.Subject().WithKind(rbacv1.ServiceAccountKind).WithNamespace(metav1.NamespaceSystem).WithName(c.serviceAccount)).
			WithRoleRef(rbacv1ac.RoleRef().WithAPIGroup(rbacv1.GroupName).WithKind("ClusterRole").WithName("cluster-admin")))
		if err != nil {
			return err
		}
	}
	_, bound := c.do(ctx, "ClusterRoleBinding "+c.binding, request.Prefix("apis", rbacv1.GroupName, "v1").Resource("clusterrolebindings"), !clusterAdmin)
	c.applied = took && bound
	return nil
}

// ofAnotherKey says whether token stops working with a key that <cp>-sa-keys no longer signs with.
func (c *credential) ofAnotherKey(token string) bool {
	if c.signingKey == "" {
		return false
	}
	parsed, err := jose.ParseSignedCompact(token, []jose.SignatureAlgorithm{sakeys.Algorithm})
	return err != nil || parsed.Signatures[0].Header.KeyID != c.signingKey
}

// review returns the stored token while the tenant takes it and it is not due.
func (c *credential) review(ctx context.Context) ([]byte, error) {
	if c.stored == nil || len(c.stored.Data[lodiav1alpha1.TokenKey]) == 0 {
		return nil, nil
	}
	token := c.stored.Data[lodiav1alpha1.TokenKey]
	body, err := json.Marshal(&authenticationv1.TokenReview{
		TypeMeta: metav1.TypeMeta{APIVersion: authenticationv1.SchemeGroupVersion.String(), Kind: "TokenReview"},
		Spec:     authenticationv1.TokenReviewSpec{Token: string(token)},
	})
	if err != nil {
		return nil, err
	}
	answer, took := c.do(ctx, tokenReview, c.tenant.Post().Prefix("apis", authenticationv1.GroupName, "v1").Resource("tokenreviews").Body(body), false)
	if !took {
		return nil, nil
	}
	works, err := tenantclient.Decode(answer, nil, authenticated)
	if err != nil {
		c.refuse(ctx, "Lodia cannot read the tenant's answer to "+tokenReview+": "+apistatus.Why(err))
		return nil, nil
	}
	c.works = works
	if due, err := time.Parse(time.RFC3339, c.stored.Annotations[lodiav1alpha1.TokenRenewalTimeAnnotation]); err == nil && *works && due.After(c.now) && !c.ofAnotherKey(string(token)) {
		c.renewal = due
		return token, nil
	}
	return nil, nil
}

func authenticated(data []byte) (*bool, error) {
	works := new(false)
	err := jsonscan.Walk("the TokenReview", data, func(key, value []byte) error {
		if string(key) != "status" {
			return nil
		}
		return jsonscan.Walk("status", value, func(key, value []byte) error {
			if string(key) != "authenticated" {
				return nil
			}
			b, err := jsonscan.Boolean("status.authenticated", value)
			if b != nil {
				works = b
			}
			return err
		})
	})
	return works, err
}

func (c *credential) request(ctx context.Context) ([]byte, error) {
	body, err := json.Marshal(&authenticationv1.TokenRequest{
		TypeMeta: metav1.TypeMeta{APIVersion: authenticationv1.SchemeGroupVersion.String(), Kind: "TokenRequest"},
		Spec:     authenticationv1.TokenRequestSpec{ExpirationSeconds: new(int64(tokenSeconds))},
	})
	if err != nil {
		return nil, err
	}
	what := "a token of " + c.identity()
	answer, took := c.do(ctx, what, c.tenant.Post().Prefix("api", "v1").Namespace(metav1.NamespaceSystem).Resource("serviceaccounts").Name(c.serviceAccount).SubResource("token").Body(body), false)
	if !took {
		return nil, nil
	}
	issued, err := tenantclient.Decode(answer, nil, tokenOf)
	switch {
	case err != nil:
		c.refuse(ctx, "Lodia cannot read the tenant's answer to "+what+": "+apistatus.Why(err))
		return nil, nil
	case issued.token == "":
		c.refuse(ctx, "the tenant's answer to "+what+" holds an empty token")
		return nil, nil
	case len(issued.token) > maxToken:
		c.refuse(ctx, fmt.Sprintf("the tenant's answer to %s holds a token of more than %d bytes", what, maxToken))
		return nil, nil
	case !bearerToken.MatchString(issued.token):
		c.refuse(ctx, "the tenant's answer to "+what+" holds a token with a character that a bearer token cannot carry")
		return nil, nil
	}
	c.renewal = c.now.Add(min(max(issued.expiration.Sub(c.now)/2, minRenewal), maxRenewal))
	if c.ofAnotherKey(issued.token) {
		// The replica that signed it has not read the new key yet.
		c.renewal = c.now.Add(credentialRetry)
	}
	return []byte(issued.token), nil
}

type issuedToken struct {
	token      string
	expiration time.Time
}

// maxTimeRaw bounds a timestamp, with room for escapes.
const maxTimeRaw = 64

func tokenOf(data []byte) (*issuedToken, error) {
	issued := &issuedToken{}
	var expiration string
	err := jsonscan.Walk("the TokenRequest", data, func(key, value []byte) error {
		if string(key) != "status" {
			return nil
		}
		return jsonscan.Walk("status", value, func(key, value []byte) (err error) {
			switch string(key) {
			case "token":
				// Each byte may come as a six-byte escape.
				issued.token, err = jsonscan.Text("status.token", value, 6*maxToken)
			case "expirationTimestamp":
				expiration, err = jsonscan.Text("status.expirationTimestamp", value, maxTimeRaw)
			}
			return err
		})
	})
	if err != nil {
		return nil, err
	}
	if issued.expiration, err = time.Parse(time.RFC3339, expiration); err != nil {
		return nil, jsonscan.NotA("status.expirationTimestamp", "an RFC 3339 time")
	}
	return issued, nil
}

// store writes the Secret with the resourceVersion that the pass read, so that a stale read puts no older token back.
func (r *ComponentCredentialReconciler) store(ctx context.Context, c *credential, token, ca []byte) error {
	server := lodiav1alpha1.APIServerServiceURL(c.cp.Namespace, c.cp.Name)
	mounted, err := certs.TokenKubeconfig(c.cp.Name, server, c.serviceAccount, ca, token, false)
	if err != nil {
		return err
	}
	value, err := certs.TokenKubeconfig(c.cp.Name, server, c.serviceAccount, ca, token, true)
	if err != nil {
		return err
	}
	data := map[string][]byte{lodiav1alpha1.KubeconfigKey: mounted, lodiav1alpha1.ValueKey: value, lodiav1alpha1.TokenKey: token, lodiav1alpha1.CACertKey: ca}
	labels := map[string]string{lodiav1alpha1.ControlPlaneLabel: c.cp.Name}
	annotations := map[string]string{lodiav1alpha1.TokenRenewalTimeAnnotation: c.renewal.UTC().Format(time.RFC3339)}
	if s := c.stored; s != nil && c.ours && holds(s.Labels, labels) && holds(s.Annotations, annotations) && holdsData(s.Data, data) {
		return nil
	}
	if c.stored == nil {
		secret := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: c.secret, Namespace: c.cp.Namespace, Labels: labels, Annotations: annotations, OwnerReferences: []metav1.OwnerReference{{
				APIVersion: lodiav1alpha1.GroupVersion.String(), Kind: kind, Name: c.cp.Name, UID: c.cp.UID, Controller: new(true), BlockOwnerDeletion: new(true),
			}}},
			Data: data,
		}
		if err := r.Create(ctx, secret, client.FieldOwner(componentCredentialFieldManager)); err != nil {
			return fmt.Errorf("create Secret %s: %w", c.secret, err)
		}
	} else {
		owner := metav1ac.OwnerReference().WithAPIVersion(lodiav1alpha1.GroupVersion.String()).WithKind(kind).WithName(c.cp.Name).WithUID(c.cp.UID).WithController(true).WithBlockOwnerDeletion(true)
		secret := corev1ac.Secret(c.secret, c.cp.Namespace).WithResourceVersion(c.stored.ResourceVersion).
			WithLabels(labels).WithAnnotations(annotations).WithOwnerReferences(owner).WithData(data)
		if err := consistency.Locked(r.Apply(ctx, secret, client.FieldOwner(componentCredentialFieldManager), client.ForceOwnership)); err != nil {
			return fmt.Errorf("apply Secret %s: %w", c.secret, err)
		}
	}
	c.ours = true
	return nil
}

func holdsData(stored, data map[string][]byte) bool {
	for k, v := range data {
		if got, ok := stored[k]; !ok || !bytes.Equal(got, v) {
			return false
		}
	}
	return true
}

func (r *ComponentCredentialReconciler) retry(ctx context.Context, c *credential, reason, detail string) (ctrl.Result, error) {
	if err := r.report(ctx, c, reason, detail); err != nil {
		return ctrl.Result{}, err
	}
	if c.renewal.IsZero() {
		return ctrl.Result{RequeueAfter: credentialRetry}, nil
	}
	return ctrl.Result{RequeueAfter: min(c.renewal.Sub(c.now), credentialRecheck)}, nil
}

// failed has Ready quote why a write failed, and returns the error, which has it tried again.
func (r *ComponentCredentialReconciler) failed(ctx context.Context, c *credential, reason string, err error) error {
	if err == nil || consistency.Overtaken(err) {
		return err
	}
	if reason == "" && apistatus.Refused(err) {
		reason = lodiav1alpha1.ReasonRefused
	}
	c.problems = append(c.problems, "the next step failed and is tried again: "+apistatus.Failure(err))
	return errors.Join(err, r.report(ctx, c, reason, c.told()))
}

// report writes Ready, which only a verdict on the token moves while the Secret is this ControlPlane's.
// Without a reason it keeps the one that stands, but Issued only under True.
// It decides on the credential read live, since the watch drops its status updates: a pass on a cache that lags the last write would see nothing to change.
func (r *ComponentCredentialReconciler) report(ctx context.Context, c *credential, reason, detail string) error {
	cc := &lodiav1alpha1.ComponentCredential{}
	if err := r.Reader.Get(ctx, client.ObjectKeyFromObject(c.cc), cc); apierrors.IsNotFound(err) {
		return nil
	} else if err != nil {
		return err
	}
	if cc.UID != c.cc.UID {
		return nil
	}
	kept := meta.FindStatusCondition(cc.Status.Conditions, lodiav1alpha1.ConditionReady)
	status := metav1.ConditionFalse
	switch {
	case !c.ours:
	case c.works != nil && *c.works:
		status = metav1.ConditionTrue
	case c.works == nil && kept != nil:
		status = kept.Status
	}
	switch {
	case reason != "":
	case kept != nil && (kept.Reason != lodiav1alpha1.ReasonIssued || status == metav1.ConditionTrue):
		reason = kept.Reason
	default:
		reason = lodiav1alpha1.ReasonWaitingForAccess
	}
	message := "Secret " + c.secret + " holds no working token of " + c.identity()
	if status == metav1.ConditionTrue {
		message = "Secret " + c.secret + " holds a token of " + c.identity()
	}
	if detail != "" {
		message += "; " + detail
	}
	// A refused change leaves Ready describing the generation it had.
	generation := c.cc.Generation
	if !c.applied && kept != nil {
		generation = kept.ObservedGeneration
	}
	condition := metav1.Condition{Type: lodiav1alpha1.ConditionReady, Status: status, Reason: reason, Message: message, ObservedGeneration: generation, LastTransitionTime: metav1.NewTime(c.now)}
	w := statuswrite.Writer{Client: r.Client, Manager: componentCredentialFieldManager, Events: r.Events}
	if _, err := statuswrite.Write(ctx, w, cc, func(next *lodiav1alpha1.ComponentCredential) {
		meta.SetStatusCondition(&next.Status.Conditions, condition)
	}); err != nil {
		return fmt.Errorf("write the status of ComponentCredential %s: %w", cc.Name, err)
	}
	return nil
}

// delete takes the ServiceAccount first, which ends its tokens, then the binding and the Secret.
func (r *ComponentCredentialReconciler) delete(ctx context.Context, c *credential, key types.NamespacedName) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(c.cc, lodiav1alpha1.ComponentCredentialFinalizer) {
		return ctrl.Result{}, nil
	}
	c.cp = &lodiav1alpha1.ControlPlane{}
	if err := r.Get(ctx, key, c.cp); apierrors.IsNotFound(err) {
		r.forget(key)
		return ctrl.Result{}, r.failed(ctx, c, lodiav1alpha1.ReasonDeleting, r.setFinalizer(ctx, c.cc, false))
	} else if err != nil {
		return ctrl.Result{}, err
	}
	c.stored = &corev1.Secret{}
	if err := r.Reader.Get(ctx, client.ObjectKey{Namespace: c.cc.Namespace, Name: c.secret}, c.stored); apierrors.IsNotFound(err) {
		c.stored = nil
	} else if err != nil {
		return ctrl.Result{}, err
	}
	c.ours = c.stored != nil && metav1.IsControlledBy(c.stored, c.cp)
	kubeconfig, err := r.input(ctx, c.cp, lodiav1alpha1.LodiaKubeconfigSecret.Name(c.cp.Name))
	if err != nil {
		return ctrl.Result{}, err
	}
	if kubeconfig == nil {
		return r.retry(ctx, c, lodiav1alpha1.ReasonDeleting, "waiting for Lodia's kubeconfig, Secret "+lodiav1alpha1.LodiaKubeconfigSecret.Name(c.cp.Name)+", to reach the tenant")
	}
	if c.tenant, err = r.clientOf(key, kubeconfig.Data[lodiav1alpha1.KubeconfigKey]); err != nil {
		return ctrl.Result{}, err
	}
	if _, done := c.do(ctx, "ServiceAccount "+c.identity(), c.tenant.Delete().Prefix("api", "v1").Namespace(metav1.NamespaceSystem).Resource("serviceaccounts").Name(c.serviceAccount), true); !done {
		return r.retry(ctx, c, lodiav1alpha1.ReasonDeleting, c.told())
	}
	if _, done := c.do(ctx, "ClusterRoleBinding "+c.binding, c.tenant.Delete().Prefix("apis", rbacv1.GroupName, "v1").Resource("clusterrolebindings").Name(c.binding), true); !done {
		return r.retry(ctx, c, lodiav1alpha1.ReasonDeleting, c.told())
	}
	if c.ours {
		if err := client.IgnoreNotFound(r.Delete(ctx, c.stored, client.Preconditions{UID: &c.stored.UID})); err != nil {
			return ctrl.Result{}, r.failed(ctx, c, lodiav1alpha1.ReasonDeleting, fmt.Errorf("delete Secret %s: %w", c.secret, err))
		}
	}
	return ctrl.Result{}, r.failed(ctx, c, lodiav1alpha1.ReasonDeleting, r.setFinalizer(ctx, c.cc, false))
}

func (r *ComponentCredentialReconciler) clientOf(key types.NamespacedName, kubeconfig []byte) (*tenantclient.Client, error) {
	r.mu.Lock()
	if r.clients == nil {
		r.clients = tenantclient.NewClients(tenantclient.Options{Connections: r.workers, Timeout: credentialTimeout, Dial: r.dial})
	}
	clients := r.clients
	r.mu.Unlock()
	return clients.Of(key, kubeconfig)
}

func (r *ComponentCredentialReconciler) forget(key types.NamespacedName) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.clients != nil {
		r.clients.Forget(key)
	}
}

func (r *ComponentCredentialReconciler) dial(ctx context.Context, network, address string) (net.Conn, error) {
	if r.Dial != nil {
		return r.Dial(ctx, network, address)
	}
	return (&net.Dialer{}).DialContext(ctx, network, address)
}
