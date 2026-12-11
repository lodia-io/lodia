// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package pki is the PKI controller.
package pki

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/clock"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/live"
	"go.lodia.io/lodia/internal/restore"
	"go.lodia.io/lodia/internal/statusapply"
	"go.lodia.io/lodia/internal/tenantclient"
)

const (
	fieldManager = "lodia/pki"
	kind         = "ControlPlane"
	// bindingsPeriod is the Tenant controller's apply period.
	bindingsPeriod = 10 * time.Minute
)

type Reconciler struct {
	client.Client
	// Reader reads Secrets whole, since the manager's cache holds their
	// metadata only, and PKI's conditions and status.credentials at the start
	// of a pass.
	Reader client.Reader
	// Events records the transitions of the conditions it writes;
	// SetupWithManager sets it.
	Events events.EventRecorder
	// The kubelet signer and the request CA live LeafLifetime, the cluster CA
	// TrustAnchorLifetime, every other CA CALifetime.
	LeafLifetime        time.Duration
	CALifetime          time.Duration
	TrustAnchorLifetime time.Duration
	// CAExpiryNotice is how long before a CA expires CAValidityAcceptable
	// turns False.
	CAExpiryNotice time.Duration
	// SignerPropagation is how long the client CA bundle holds a new kubelet
	// signer, unchanged, before the controller manager gets it: the kubelet's
	// update of the mounted bundle and the API server's reload.
	SignerPropagation time.Duration
	// PolicyGrace is how long after the admission policy and its binding a
	// CredentialRotation must have been created to start a rotation or take
	// one over: each API server enforces a binding only once it has loaded it.
	PolicyGrace time.Duration
	// Clock is the time of a pass, which issues and verifies everything at it.
	Clock clock.PassiveClock
	// Dial, when set, opens every connection to a tenant's API server; tests
	// set it, since envtest has no DNS for the tenant's Service.
	Dial func(ctx context.Context, network, address string) (net.Conn, error)

	mu      sync.Mutex
	clients *tenantclient.Clients
}

func (r *Reconciler) SetupWithManager(mgr ctrl.Manager, workers int) error {
	r.Events = mgr.GetEventRecorder("lodia.io/pki")
	return ctrl.NewControllerManagedBy(mgr).
		Named("pki").
		For(&lodiav1alpha1.ControlPlane{}).
		Owns(&corev1.Secret{}, builder.OnlyMetadata).
		// A Backup turns Completed only once its <backup>.encryption-config is
		// written, so its own events are the ones a restore waits for.
		Watches(&lodiav1alpha1.Backup{}, handler.EnqueueRequestsFromMapFunc(restore.RestoresOf(r.Client))).
		Watches(&lodiav1alpha1.CredentialRotation{}, handler.EnqueueRequestsFromMapFunc(func(_ context.Context, o client.Object) []reconcile.Request {
			return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: o.GetNamespace(), Name: o.(*lodiav1alpha1.CredentialRotation).Spec.ControlPlaneRef.Name}}}
		})).
		WithOptions(controller.Options{MaxConcurrentReconciles: workers, ReconciliationTimeout: time.Minute}).
		Complete(r)
}

// +kubebuilder:rbac:groups=lodia.io,resources=controlplanes,verbs=get;list;watch
// +kubebuilder:rbac:groups=lodia.io,resources=controlplanes/status,verbs=patch
// +kubebuilder:rbac:groups=lodia.io,resources=controlplanes/finalizers,verbs=update
// +kubebuilder:rbac:groups=lodia.io,resources=backups,verbs=get;list;watch
// +kubebuilder:rbac:groups=lodia.io,resources=credentialrotations,verbs=list;watch;patch
// +kubebuilder:rbac:groups=lodia.io,resources=credentialrotations/status,verbs=patch
// +kubebuilder:rbac:groups=admissionregistration.k8s.io,resources=validatingadmissionpolicies;validatingadmissionpolicybindings,verbs=get,resourceNames=credentialrotations.lodia.io
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	cp := &lodiav1alpha1.ControlPlane{}
	if err := r.Get(ctx, req.NamespacedName, cp); err != nil {
		if apierrors.IsNotFound(err) {
			r.forget(req.NamespacedName)
			return ctrl.Result{}, r.controlPlaneGone(ctx, req.NamespacedName)
		}
		return ctrl.Result{}, err
	}
	objects, err := rotationsIn(ctx, r.Client, cp.Namespace, cp.Name)
	if err != nil {
		return ctrl.Result{}, err
	}
	switch {
	case cp.DeletionTimestamp != nil:
		return ctrl.Result{}, r.waitRotations(ctx, cp, objects, lodiav1alpha1.ReasonControlPlaneNotFound, "ControlPlane "+cp.Name+" is being deleted, and its Secrets with it")
	case ptr.Deref(cp.Spec.Paused, false):
		return ctrl.Result{}, r.waitRotations(ctx, cp, objects, lodiav1alpha1.ReasonPaused, "ControlPlane "+cp.Name+" is paused: PKI writes none of its Secrets, and the rotation goes on once spec.paused is false")
	}
	now := r.Clock.Now()
	owned := []string{lodiav1alpha1.ConditionCertificatesReady, lodiav1alpha1.ConditionCAValidityAcceptable, lodiav1alpha1.ConditionAccessReady}
	if err := live.Credentials(ctx, r.Reader, cp, owned...); err != nil {
		return ctrl.Result{}, err
	}
	if slices.ContainsFunc(owned, func(c string) bool { return meta.FindStatusCondition(cp.Status.Conditions, c) == nil }) {
		conditions := make([]metav1.Condition, 0, len(owned))
		for _, c := range owned {
			conditions = append(conditions, previous(cp, c))
		}
		if err := r.applyStatus(ctx, cp, now, credentialRefs(cp.Status.Credentials), conditions...); err != nil {
			return ctrl.Result{}, err
		}
	}
	t := newTenant(cp, now)
	if err := r.read(ctx, t); err != nil {
		return ctrl.Result{}, err
	}
	if len(t.foreign) > 0 || len(t.unadopted) > 0 {
		blocked := t.controlledElsewhere()
		if len(t.foreign) == 0 {
			blocked = t.secretsExist()
		}
		if err := r.applyStatus(ctx, cp, now, credentialRefs(cp.Status.Credentials), blocked, previous(cp, lodiav1alpha1.ConditionCAValidityAcceptable), previous(cp, lodiav1alpha1.ConditionAccessReady)); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: t.foreignRequeue()}, r.waitRotations(ctx, cp, objects, lodiav1alpha1.ReasonWaitingForCertificates, "PKI writes none of ControlPlane "+cp.Name+"'s Secrets: CertificatesReady is "+blocked.Reason)
	}
	t.readRotation()
	for _, rot := range t.rotations() {
		if err := r.decide(ctx, t, rot, objects); err != nil {
			return ctrl.Result{}, err
		}
	}

	if err := r.backupKeys(ctx, t); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.issue(ctx, t); err != nil {
		return ctrl.Result{}, err
	}
	certificates := t.certificatesReady()
	validity, read := t.caValidity(r.CAExpiryNotice)
	if !read {
		validity = previous(cp, lodiav1alpha1.ConditionCAValidityAcceptable)
	}
	access, bindErr := r.access(ctx, t)
	if err := r.applyStatus(ctx, cp, now, t.credentials(), certificates, validity, access); err != nil {
		return ctrl.Result{}, err
	}
	if err := errors.Join(t.writeErr, bindErr, r.reportRotations(ctx, t)); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: t.requeueAfter()}, nil
}

func previous(cp *lodiav1alpha1.ControlPlane, conditionType string) metav1.Condition {
	if c := meta.FindStatusCondition(cp.Status.Conditions, conditionType); c != nil {
		return *c
	}
	return statusapply.FirstPass(cp, conditionType)
}

// trustedBy says who trusts each CA, which a new CA in place of a lost one
// would cut off.
var trustedBy = map[string]string{
	clusterCA:    "which every node and every kubeconfig handed out trusts",
	clientCA:     "whose certificates every kubelet and every copy of the admin kubeconfig present",
	frontProxyCA: "which the tenant's aggregated API servers trust",
	etcdCA:       "whose members trust only that CA",
	tunnelCA:     "whose certificate apiserver-proxy presents on every node",
}

// missingCAMessage names the CAs that cannot be read, and what to restore for
// each one lost with its bundle; with signer, also the kubelet signer lost
// with the client CA bundle, which CAValidityAcceptable leaves out.
func (t *tenant) missingCAMessage(signer bool) string {
	missing := t.missingCAs
	signer = signer && t.signerWithoutBundle > 0
	if signer {
		missing = append(slices.Clone(missing), "kubelet-signer")
	}
	var message strings.Builder
	message.WriteString("missing or unreadable CA key: " + strings.Join(missing, ", ") + "; restore it, nothing it signs is written")
	if slices.Contains(t.missingCAs, clientCA) {
		message.WriteString(t.clientCAWay(true) + ", and a copy of " + t.name("cakey-"+clientCA) + " taken before its last rotation is not the way back")
	}
	for _, ca := range t.bareCAs {
		key := t.name("cakey-" + ca.ca)
		fmt.Fprintf(&message, "; %s and %s are gone while etcd generation %d exists, %s: restore %s from a copy", key, t.secret(ca.bundle), t.bareGeneration, trustedBy[ca.ca], key)
		if ca.ca == clientCA {
			message.WriteString(", and PKI then writes " + t.secret(lodiav1alpha1.ClientCASecret) + " again from its records or names what it needs")
		}
	}
	if signer {
		bundle := t.secret(lodiav1alpha1.ClientCASecret)
		fmt.Fprintf(&message, "; %s holds no usable signer and %s is gone or holds no certificate while etcd generation %d exists, whose certificates every kubelet presents: restore %s from the tenant's client-ca-file, or, for a client CA of one's own, write that CA's certificate into it",
			t.secret(lodiav1alpha1.KubeletSignerSecret), bundle, t.signerWithoutBundle, bundle)
	}
	return message.String()
}

// clientCAWay is what mends the client CA whose key is lost, or that has
// expired or is about to, read from the rotation as the pass leaves it: while
// none is under way and no object drives one, a CredentialRotation of the
// client CA, the one CA of those CertificatesReady and CAValidityAcceptable
// name that a rotation replaces, which stages nothing while <cp>-client-ca is
// gone or holds no certificate; the rotation whose staged
// CA replaces it; past that rotation's promotion, for its new CA's lost key,
// the copy of <cp>-cakey-client taken once it held replaced.crt, or, once the
// old CA has left while an object still drives the rotation, the copy taken
// then, since a new object would be refused beside it; and otherwise another
// rotation once that one has ended.
func (t *tenant) clientCAWay(lost bool) string {
	left := t.rotated(&t.clientRotation)
	back := ""
	if !t.bundleStored() {
		back = " once " + t.secret(lodiav1alpha1.ClientCASecret) + " is back"
	}
	driver := slices.IndexFunc(t.clientRotation.objects, func(o lodiav1alpha1.CredentialRotation) bool {
		return o.UID == left.request.uid && !final(&o, t.cp)
	})
	switch {
	case left.staged != nil:
		return "; the rotation of the client CA under way replaces it" + back
	case len(left.replaced) > 0 && lost:
		return "; the rotation of the client CA under way waits for the copy of " + t.name("cakey-"+clientCA) + " taken once it held replaced.crt, when the rotation read Prepared: put that copy back"
	case driver >= 0 && lost:
		return "; the rotation of the client CA, which CredentialRotation " + t.clientRotation.objects[driver].Name + " drives, waits for the copy of " + t.name("cakey-"+clientCA) + " taken once it held the new client CA and no replaced.crt, when the rotation read Completing: put that copy back"
	case len(left.replaced) > 0 || driver >= 0:
		return "; a CredentialRotation of the client CA replaces it once the rotation under way has ended"
	}
	return "; a CredentialRotation of the client CA replaces it" + back
}

func (t *tenant) unreadableMessage() string {
	return "missing or unreadable: " + strings.Join(t.unreadable, ", ") + "; restore it, PKI never replaces a key it cannot read nor makes one beside an etcd generation"
}

// putBack is the one way a Secret of this ControlPlane's goes back, for a
// restored ControlPlane too, which adopts no Secret it does not control.
func (t *tenant) putBack() string {
	return fmt.Sprintf("; put a Secret of this ControlPlane's back labelled %s=%s, with metadata.ownerReferences naming it, UID %s, as its controller", lodiav1alpha1.ControlPlaneLabel, t.cp.Name, t.cp.UID)
}

// certificatesReady reads the state the pass leaves: a write that failed
// counts as what it would have changed, never as the error.
func (t *tenant) certificatesReady() metav1.Condition {
	c := metav1.Condition{Type: lodiav1alpha1.ConditionCertificatesReady, Status: metav1.ConditionFalse}
	switch {
	case len(t.missingCAs) > 0 || t.signerWithoutBundle > 0:
		c.Reason, c.Message = lodiav1alpha1.ReasonCAMissing, t.missingCAMessage(true)
		if len(t.unreadable) > 0 {
			c.Message += "; " + t.unreadableMessage()
		}
		c.Message += t.putBack()
	case len(t.expiredCAs) > 0:
		c.Reason, c.Message = lodiav1alpha1.ReasonCAExpired, "expired CA: "+strings.Join(t.expiredCAs, ", ")+"; nothing it signs is written"
		if slices.Contains(t.expiredCAs, clientCA) {
			c.Message += t.clientCAWay(false) + ", and every node joins again"
		}
	case len(t.unreadable) > 0:
		c.Reason, c.Message = lodiav1alpha1.ReasonSecretUnreadable, t.unreadableMessage()+t.putBack()
	case len(t.pending) > 0 || t.signerLost:
		var issuing []string
		if len(t.pending) > 0 {
			issuing = append(issuing, "not written yet: "+listed(t.pending)+"; the error is in the log")
		}
		if t.signerLost {
			issuing = append(issuing, t.stagedSigner())
		}
		c.Reason, c.Message = lodiav1alpha1.ReasonIssuing, strings.Join(issuing, "; ")
	case t.restoreFailed != "":
		c.Reason, c.Message = lodiav1alpha1.ReasonRestoreFailed, t.restoreFailed
	case t.endpoint == nil || t.cp.Spec.Endpoint.Gateway != (lodiav1alpha1.GatewayEndpoint{}) && t.tunnelHost == "":
		c.Reason, c.Message = lodiav1alpha1.ReasonWaitingForEndpoint, "waiting for Workloads to publish status.endpoint"
	case t.waitingForBackup != "":
		c.Reason, c.Message = lodiav1alpha1.ReasonWaitingForBackup, t.waitingForBackup
	default:
		c.Status, c.Reason, c.Message = metav1.ConditionTrue, lodiav1alpha1.ReasonIssued, "every certificate verifies and is valid beyond its renewal time"+t.rotationNote()
	}
	return c
}

// caValidity also reports whether every CA was read: a pass that failed
// before keeps the condition it had.
func (t *tenant) caValidity(notice time.Duration) (metav1.Condition, bool) {
	c := metav1.Condition{Type: lodiav1alpha1.ConditionCAValidityAcceptable, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonValid, Message: "no CA expires within " + notice.String()}
	if t.gated {
		c.Status, c.Reason, c.Message = metav1.ConditionUnknown, lodiav1alpha1.ReasonWaitingForBackup, "the restore issues no CA until it has the keys of Backup "+t.cp.Spec.RestoreFrom.BackupRef.Name+"; CertificatesReady says why it has none"
		return c, true
	}
	var expiring []string
	way := ""
	bundles := caBundles(t.cp)
	for _, ca := range bundles {
		if cert := t.caCerts[ca.ca]; cert != nil && cert.NotAfter.Sub(t.now) <= notice {
			expiring = append(expiring, ca.ca+" CA at "+cert.NotAfter.UTC().Format(time.RFC3339))
			if ca.ca == clientCA {
				way = t.clientCAWay(false)
			}
		}
	}
	switch {
	case len(expiring) > 0:
		c.Status, c.Reason, c.Message = metav1.ConditionFalse, lodiav1alpha1.ReasonCAExpiring, "expiring within "+notice.String()+": "+strings.Join(expiring, ", ")+way
	case len(t.missingCAs) > 0:
		c.Status, c.Reason, c.Message = metav1.ConditionUnknown, lodiav1alpha1.ReasonCAMissing, t.missingCAMessage(false)
	}
	return c, len(t.caCerts)+len(t.missingCAs) == len(bundles)
}

// stagedSigner names the time a signer replacing one that cannot sign is
// written, once its pass has found it in the client CA bundle.
func (t *tenant) stagedSigner() string {
	if t.promotion.IsZero() {
		return t.secret(lodiav1alpha1.KubeletSignerSecret) + " holds no usable signer; its successor is written once " + t.secret(lodiav1alpha1.ClientCASecret) + " trusts it"
	}
	return t.secret(lodiav1alpha1.KubeletSignerSecret) + " holds no usable signer; its successor is written at " + t.promotion.UTC().Format(time.RFC3339)
}

func (t *tenant) controlledElsewhere() metav1.Condition {
	held := make([]string, 0, len(t.foreign))
	for _, f := range t.foreign {
		held = append(held, fmt.Sprintf("%s by %s %s (UID %s)", f.name, f.owner.Kind, f.owner.Name, f.owner.UID))
	}
	return metav1.Condition{
		Type:    lodiav1alpha1.ConditionCertificatesReady,
		Status:  metav1.ConditionFalse,
		Reason:  lodiav1alpha1.ReasonSecretsControlledElsewhere,
		Message: "another owner keeps " + listed(held) + "; nothing is written until they are gone: the garbage collector deletes a previous ControlPlane's, any other owner's need a person",
	}
}

func (t *tenant) secretsExist() metav1.Condition {
	message := "a restored ControlPlane adopts no Secret it does not control: " + listed(t.unadopted) + "; nothing is written until they are deleted"
	if g := t.controlledEtcdGeneration(); g > 0 {
		message += fmt.Sprintf(", or, for a Secret of this ControlPlane's own put back beside its etcd generation %d, until its metadata.ownerReferences name this ControlPlane, UID %s, as its controller", g, t.cp.UID)
	}
	return metav1.Condition{
		Type:    lodiav1alpha1.ConditionCertificatesReady,
		Status:  metav1.ConditionFalse,
		Reason:  lodiav1alpha1.ReasonSecretsExist,
		Message: message,
	}
}

func listed(items []string) string {
	items = slices.Sorted(slices.Values(items))
	if len(items) <= 5 {
		return strings.Join(items, ", ")
	}
	return strings.Join(items[:5], ", ") + " and " + strconv.Itoa(len(items)-5) + " more"
}

// access counts a refusal from the tenant as an answer: Refused, naming every
// binding refused and then the check of its ConfigMap (trust), which a tenant
// that answered the bindings gets; True over a True AccessReady while
// lodia:operator reads each binding refused, at the generation the condition
// describes, False while one is not read, and True over the bindings, at the
// generation they are applied at, while the check alone is refused; a pass
// whose check waits, for a later stamp's roll, SignerPropagation or a later
// restore's roll, keeps a True Refused as it was, at that generation, while no
// binding is refused, since only an answer to the check ends a refusal of it
// and the reason does not tell a binding's refusal from the check's; a False
// AccessReady in between, a binding refused and missing or the API server not
// ready, leaves nothing to keep until the check is tried again. No
// answer keeps a True, since whether the tenant can be reached is Health's to
// report, and leaves anything else Binding; a read of a refused binding or a
// check that gets none keeps a True AccessReady as it was. While it waits it
// keeps AccessReady at an older generation.
func (r *Reconciler) access(ctx context.Context, t *tenant) (metav1.Condition, error) {
	c := metav1.Condition{Type: lodiav1alpha1.ConditionAccessReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonWaitingForAPIServer, Message: "APIServerReady is not True for this generation"}
	kept := meta.FindStatusCondition(t.cp.Status.Conditions, c.Type)
	if !statusapply.TrueAt(t.cp, lodiav1alpha1.ConditionAPIServerReady) {
		return statusapply.Wait(t.cp, kept, c), nil
	}
	if kubeconfig := t.secret(lodiav1alpha1.LodiaKubeconfigSecret); t.existing[kubeconfig] == nil {
		c.Message = kubeconfig + " is not written yet"
		return statusapply.Wait(t.cp, kept, c), nil
	}
	refused, err := r.bind(ctx, t)
	if err != nil && len(refused) == 0 {
		if kept != nil && kept.Status == metav1.ConditionTrue {
			return *kept, err
		}
		c.Reason, c.Message = lodiav1alpha1.ReasonBinding, "the tenant has not confirmed the bindings since its API server became ready; the error is in the log"
		return c, err
	}
	distrusted, answered, waiting, trustErr := r.trust(ctx, t)
	err = errors.Join(err, trustErr)
	if !answered && kept != nil && kept.Status == metav1.ConditionTrue {
		return *kept, err
	}
	messages := make([]string, 0, len(refused)+1)
	for _, f := range refused {
		messages = append(messages, "ClusterRoleBinding "+f.name+" "+tenantclient.Refused(f.err))
	}
	if distrusted != "" {
		messages = append(messages, "ConfigMap "+metav1.NamespaceSystem+"/"+trustConfigMap+" "+distrusted)
	}
	bound := metav1.Condition{Type: c.Type, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonBound, Message: "lodia:operator, lodia:cluster-admins and lodia:kubelet-api-admins are bound"}
	if len(messages) == 0 {
		if waiting && kept != nil && kept.Status == metav1.ConditionTrue && kept.Reason == lodiav1alpha1.ReasonRefused {
			return metav1.Condition{Type: c.Type, Status: kept.Status, Reason: kept.Reason, Message: kept.Message}, err
		}
		return bound, err
	}
	c.Reason, c.Message = lodiav1alpha1.ReasonRefused, strings.Join(messages, "; ")+"; the reason is in Lodia's log"
	if len(refused) == 0 {
		return statusapply.Refusing(bound, c), err
	}
	if kept == nil || kept.Status != metav1.ConditionTrue {
		return c, err
	}
	for _, f := range refused {
		held, answered, readErr := r.held(ctx, t, f.name)
		switch {
		case !answered:
			return *kept, errors.Join(err, readErr)
		case !held:
			return c, errors.Join(err, readErr)
		}
	}
	c = statusapply.Refusing(bound, c)
	c.ObservedGeneration = kept.ObservedGeneration
	return c, err
}

// applyStatus writes only on a change, always with the credentials it is
// given, since an apply that leaves out a field PKI owns removes it. A
// condition carried from an earlier pass keeps its observedGeneration, and
// now is its transition time when its status changes.
func (r *Reconciler) applyStatus(ctx context.Context, cp *lodiav1alpha1.ControlPlane, now time.Time, credentials *lodiav1alpha1.CredentialsStatus, conditions ...metav1.Condition) error {
	for i := range conditions {
		if conditions[i].ObservedGeneration == 0 {
			conditions[i].ObservedGeneration = cp.Generation
		}
		conditions[i].LastTransitionTime = metav1.NewTime(now)
	}
	changed := !equality.Semantic.DeepEqual(credentialRefs(cp.Status.Credentials), credentials)
	if err := (statusapply.Writer{Client: r.Client, Reader: r.Reader, Manager: fieldManager, Events: r.Events}).Apply(ctx, cp, lodiav1alpha1.ControlPlaneStatus{Conditions: conditions, Credentials: credentials}, changed); err != nil {
		return fmt.Errorf("apply the status of %s: %w", cp.Name, err)
	}
	return nil
}

// credentialRefs is the part of status.credentials PKI writes, nil when it
// holds nothing.
func credentialRefs(c *lodiav1alpha1.CredentialsStatus) *lodiav1alpha1.CredentialsStatus {
	if c == nil || c.AdminKubeconfigSecretRef == (lodiav1alpha1.LocalReference{}) && c.CABundleSecretRef == (lodiav1alpha1.LocalReference{}) && c.NotAfter == nil {
		return nil
	}
	return &lodiav1alpha1.CredentialsStatus{AdminKubeconfigSecretRef: c.AdminKubeconfigSecretRef, CABundleSecretRef: c.CABundleSecretRef, NotAfter: c.NotAfter}
}
