// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/admissionpolicy"
	"go.lodia.io/lodia/internal/apistatus"
	publicdiscovery "go.lodia.io/lodia/internal/discovery"
	"go.lodia.io/lodia/internal/ownership"
	"go.lodia.io/lodia/internal/sakeys"
)

// publication is what a pass did of the discovery documents of its
// ControlPlane's public issuer.
type publication struct {
	// waits says that the spec wants the public issuer and the discovery
	// server does not serve its documents, so that a first step to it waits.
	waits bool
	// unserved says why the documents are not served, empty while they are,
	// while the issuer is neither wanted nor listed and while PKI has not
	// written the key set.
	unserved string
	// requeue is how soon the write policy's grace ends, 0 for none.
	requeue time.Duration
}

// publish writes the discovery documents of cp's public issuer,
// <discovery URL>/<UID>, while it is the wanted issuer or list holds it, from the
// key set lodia-signer loads, as the ConfigMap named by cp's UID in the
// discovery namespace, and deletes every other document labelled with cp: a
// namesake predecessor's, and its own once the issuer is neither wanted nor
// listed. While the write policy of the documents is not in place for its
// grace it writes none, and one the API server created before that grace
// ended, which the discovery server does not serve, it deletes and writes
// again; when the answer is still early, by an API server's clock behind the
// operator's, it replaces none before the time that answer left to the grace
// has passed. A document being deleted is not written: every finalizer of one it
// deletes or finds being deleted is removed, so that no other writer's keeps
// it unserved, and the watch brings the pass that writes it once it is gone.
// A key set that does not load keeps the stored document, as the signer keeps
// its last good set, served only while it holds the documents of issuer, which
// another URL's do not. An answer of the API server to a write is in unserved,
// with the error for the backoff; a write without an answer returns no
// publication and stops the pass.
func (r *Reconciler) publish(ctx context.Context, cp *lodiav1alpha1.ControlPlane, wanted string, list []lodiav1alpha1.ServiceAccountIssuer, now time.Time) (*publication, error) {
	if r.DiscoveryURL == "" {
		return &publication{}, nil
	}
	issuer := publicdiscovery.Issuer(r.DiscoveryURL, string(cp.UID))
	unpublished := issuerNote + " " + issuer + " has no public discovery documents"
	pub := &publication{waits: wanted == issuer}
	listed := pub.waits || slices.ContainsFunc(list, func(e lodiav1alpha1.ServiceAccountIssuer) bool { return e.URL == issuer })
	docs, err := r.documents(ctx, client.ObjectKeyFromObject(cp))
	if err != nil {
		return nil, err
	}
	var stored *metav1.PartialObjectMetadata
	for i := range docs {
		doc := &docs[i]
		switch {
		case doc.Name != string(cp.UID) || !listed:
			err = r.discard(ctx, doc)
		case doc.DeletionTimestamp != nil:
			stored, err = doc, r.dropFinalizers(ctx, doc)
		default:
			stored = doc
		}
		if err != nil {
			return r.failed(pub, unpublished, doc.Name, err)
		}
	}
	if !listed {
		return &publication{}, nil
	}
	policy, binding, err := r.documentsPolicy(ctx)
	if err != nil {
		return nil, err
	}
	name := publicdiscovery.PolicyName(r.DiscoveryNamespace)
	if why := admissionpolicy.Unenforced(policy, binding); why != "" {
		pub.unserved = fmt.Sprintf("%s until the ValidatingAdmissionPolicy %s, which guards their writes, is in place: %s", unpublished, name, why)
		return pub, nil
	}
	from := metav1.NewTime(publicdiscovery.EnforcedFrom(policy, binding))
	if now.Before(from.Time) {
		pub.unserved = fmt.Sprintf("%s until %s, %s after the ValidatingAdmissionPolicy %s, which guards their writes, and its binding were created",
			unpublished, from.UTC().Format(time.RFC3339), publicdiscovery.PolicyGrace, name)
		pub.requeue = from.Sub(now)
		return pub, nil
	}
	if stored != nil && stored.DeletionTimestamp != nil {
		pub.unserved = r.beingDeleted(unpublished, stored.Name)
		return pub, nil
	}
	set, unloaded, err := r.keySet(ctx, cp)
	switch {
	case err != nil:
		return nil, err
	case set == nil && unloaded == "":
		return pub, nil
	case set == nil:
		pub.unserved = unpublished + ": " + unloaded
		return r.kept(ctx, pub, stored, unpublished, &from)
	}
	data, err := publicdiscovery.Render(issuer, set)
	if err != nil {
		return nil, err
	}
	if err := publicdiscovery.Check(data, issuer); err != nil {
		pub.unserved = fmt.Sprintf("%s: Workloads refuses the documents it renders from Secret %s: %v", unpublished, lodiav1alpha1.ServiceAccountKeysSecret.Name(cp.Name), err)
		return pub, nil
	}
	doc := &corev1.ConfigMap{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
		ObjectMeta: metav1.ObjectMeta{Namespace: r.DiscoveryNamespace, Name: string(cp.UID), Labels: map[string]string{
			lodiav1alpha1.ControlPlaneLabel: cp.Name, publicdiscovery.ControlPlaneNamespaceLabel: cp.Namespace, lodiav1alpha1.ControlPlaneUIDLabel: string(cp.UID),
		}},
		Data: data,
	}
	key := client.ObjectKeyFromObject(cp)
	paced := r.replacesAfter(key).Sub(now)
	written, err := r.writeDocuments(ctx, doc)
	if again, discardErr := r.replaced(ctx, doc, written, err, &from, paced > 0); discardErr != nil {
		err = discardErr
	} else if again {
		written, err = r.writeDocuments(ctx, doc)
		if err == nil && written.CreationTimestamp.Before(&from) {
			paced = from.Sub(written.CreationTimestamp.Time)
			r.pace(key, time.Now().Add(paced))
		}
	}
	switch {
	case err != nil:
		return r.failed(pub, unpublished, doc.Name, err)
	case written.DeletionTimestamp != nil:
		if err := r.dropFinalizers(ctx, written); err != nil {
			return r.failed(pub, unpublished, doc.Name, err)
		}
		pub.unserved = r.beingDeleted(unpublished, doc.Name)
	case written.CreationTimestamp.Before(&from):
		pub.unserved = fmt.Sprintf("%s until ConfigMap %s/%s is written again after %s, %s after the ValidatingAdmissionPolicy %s, which guards their writes, and its binding were created",
			unpublished, doc.Namespace, doc.Name, from.UTC().Format(time.RFC3339), publicdiscovery.PolicyGrace, name)
		pub.requeue = paced
	default:
		pub.waits = false
	}
	return pub, nil
}

// kept is pub with the documents stored in doc's ConfigMap, which a key set
// that does not load keeps, read live and counted served when the API server
// created them after from, they are not being deleted, and the discovery
// server's rule takes them.
func (r *Reconciler) kept(ctx context.Context, pub *publication, doc *metav1.PartialObjectMetadata, unpublished string, from *metav1.Time) (*publication, error) {
	if doc == nil {
		return pub, nil
	}
	stored := &corev1.ConfigMap{}
	switch err := r.Reader.Get(ctx, client.ObjectKeyFromObject(doc), stored); {
	case apierrors.IsNotFound(err):
		return pub, nil
	case err != nil:
		return nil, fmt.Errorf("read ConfigMap %s/%s: %w", doc.Namespace, doc.Name, err)
	}
	switch why := publicdiscovery.Refusal(stored, r.DiscoveryURL); {
	case stored.DeletionTimestamp != nil:
		pub.unserved = r.beingDeleted(unpublished, stored.Name)
	case stored.CreationTimestamp.Before(from):
	case why != "":
		pub.unserved += fmt.Sprintf(", and the discovery server does not serve the documents ConfigMap %s/%s keeps: %s", stored.Namespace, stored.Name, why)
	default:
		pub.waits, pub.unserved = false, ""
	}
	return pub, nil
}

// replaced deletes doc's ConfigMap as a write left it, written, or as it
// stands when the write met err, when the discovery server would not serve
// it: one the API server created before from, the end of the write policy's
// grace, unless paced, or one made immutable, which no apply changes, and
// says whether it did, so that the write is sent again.
func (r *Reconciler) replaced(ctx context.Context, doc, written *corev1.ConfigMap, err error, from *metav1.Time, paced bool) (bool, error) {
	stale := written
	switch {
	case err == nil && written.DeletionTimestamp == nil && written.CreationTimestamp.Before(from) && !paced:
	case apierrors.IsInvalid(err):
		stale = &corev1.ConfigMap{}
		if readErr := r.Reader.Get(ctx, client.ObjectKeyFromObject(doc), stale); readErr != nil {
			return false, client.IgnoreNotFound(readErr)
		}
		if !ptr.Deref(stale.Immutable, false) {
			return false, nil
		}
	default:
		return false, nil
	}
	if err := r.discard(ctx, stale); err != nil {
		return false, err
	}
	return true, nil
}

func (r *Reconciler) beingDeleted(unpublished, name string) string {
	return fmt.Sprintf("%s while ConfigMap %s/%s is being deleted: Workloads writes it again once it is gone", unpublished, r.DiscoveryNamespace, name)
}

// failed is pub after a write to the documents' ConfigMap named name met err:
// with err's answer after unpublished, or nil when err is no answer, which
// stops the pass.
func (r *Reconciler) failed(pub *publication, unpublished, name string, err error) (*publication, error) {
	switch {
	case apierrors.IsNotFound(err):
		pub.unserved = fmt.Sprintf("%s: the namespace %s does not exist", unpublished, r.DiscoveryNamespace)
	case apierrors.HasStatusCause(err, corev1.NamespaceTerminatingCause):
		pub.unserved = fmt.Sprintf("%s: the namespace %s is being deleted", unpublished, r.DiscoveryNamespace)
	case apistatus.Refused(err):
		pub.unserved = fmt.Sprintf("%s: %sConfigMap %s/%s%s", unpublished, refuses, r.DiscoveryNamespace, name, inTheLog)
	default:
		return nil, err
	}
	return pub, err
}

// documents are the documents' ConfigMaps labelled with the ControlPlane of
// key, as the cache holds them.
func (r *Reconciler) documents(ctx context.Context, key types.NamespacedName) ([]metav1.PartialObjectMetadata, error) {
	list := &metav1.PartialObjectMetadataList{}
	list.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("ConfigMapList"))
	if err := r.List(ctx, list, client.InNamespace(r.DiscoveryNamespace),
		client.MatchingLabels{lodiav1alpha1.ControlPlaneLabel: key.Name, publicdiscovery.ControlPlaneNamespaceLabel: key.Namespace}); err != nil {
		return nil, err
	}
	return list.Items, nil
}

// unpublish deletes every document of the ControlPlane of key, which is gone.
func (r *Reconciler) unpublish(ctx context.Context, key types.NamespacedName) error {
	if r.DiscoveryURL == "" {
		return nil
	}
	r.pace(key, time.Time{})
	docs, err := r.documents(ctx, key)
	if err != nil {
		return err
	}
	var errs []error
	for i := range docs {
		errs = append(errs, r.discard(ctx, &docs[i]))
	}
	return errors.Join(errs...)
}

// replacesAfter is the operator's time before which the early document of
// the ControlPlane of key is left as it is, zero for none.
func (r *Reconciler) replacesAfter(key types.NamespacedName) time.Time {
	r.replacing.Lock()
	defer r.replacing.Unlock()
	return r.replaceAfter[key]
}

func (r *Reconciler) pace(key types.NamespacedName, after time.Time) {
	r.replacing.Lock()
	defer r.replacing.Unlock()
	if after.IsZero() {
		delete(r.replaceAfter, key)
		return
	}
	if r.replaceAfter == nil {
		r.replaceAfter = map[types.NamespacedName]time.Time{}
	}
	r.replaceAfter[key] = after
}

// discard deletes obj, a documents' ConfigMap, by its UID once its
// finalizers are removed; one already gone or replaced is no error.
func (r *Reconciler) discard(ctx context.Context, obj client.Object) error {
	if err := r.dropFinalizers(ctx, obj); err != nil {
		return err
	}
	err := r.Delete(ctx, documentMetadata(obj), client.Preconditions{UID: new(obj.GetUID())})
	if client.IgnoreNotFound(err) != nil && !apierrors.IsConflict(err) {
		return fmt.Errorf("delete ConfigMap %s/%s: %w", obj.GetNamespace(), obj.GetName(), err)
	}
	return nil
}

// dropFinalizers removes every finalizer of obj, a documents' ConfigMap, at
// the resourceVersion it was read at; one gone or changed since is no error,
// since the watch brings the next pass.
func (r *Reconciler) dropFinalizers(ctx context.Context, obj client.Object) error {
	if len(obj.GetFinalizers()) == 0 {
		return nil
	}
	patch := fmt.Appendf(nil, `{"metadata":{"finalizers":null,"resourceVersion":%q}}`, obj.GetResourceVersion())
	err := r.Patch(ctx, documentMetadata(obj), client.RawPatch(types.MergePatchType, patch), client.FieldOwner(FieldManager))
	if client.IgnoreNotFound(err) != nil && !apierrors.IsConflict(err) {
		return fmt.Errorf("remove the finalizers of ConfigMap %s/%s: %w", obj.GetNamespace(), obj.GetName(), err)
	}
	return nil
}

func documentMetadata(obj client.Object) *metav1.PartialObjectMetadata {
	doc := &metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{Namespace: obj.GetNamespace(), Name: obj.GetName()}}
	doc.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("ConfigMap"))
	return doc
}

// documentsPolicy are the write policy of the documents and its binding as the
// cache holds them, nil for one that does not exist.
func (r *Reconciler) documentsPolicy(ctx context.Context) (*admissionregistrationv1.ValidatingAdmissionPolicy, *admissionregistrationv1.ValidatingAdmissionPolicyBinding, error) {
	key := client.ObjectKey{Name: publicdiscovery.PolicyName(r.DiscoveryNamespace)}
	policy, binding := &admissionregistrationv1.ValidatingAdmissionPolicy{}, &admissionregistrationv1.ValidatingAdmissionPolicyBinding{}
	policyErr, bindingErr := r.Get(ctx, key, policy), r.Get(ctx, key, binding)
	if err := errors.Join(client.IgnoreNotFound(policyErr), client.IgnoreNotFound(bindingErr)); err != nil {
		return nil, nil, err
	}
	if policyErr != nil {
		policy = nil
	}
	if bindingErr != nil {
		binding = nil
	}
	return policy, binding, nil
}

// keySet is the key set of <cp>-sa-keys, or, with none, why there is none,
// empty while PKI has not written it. A copy that does not load, or that
// another owner keeps, is read again live, so that no copy decides it.
func (r *Reconciler) keySet(ctx context.Context, cp *lodiav1alpha1.ControlPlane) (*sakeys.Set, string, error) {
	key := client.ObjectKey{Namespace: cp.Namespace, Name: lodiav1alpha1.ServiceAccountKeysSecret.Name(cp.Name)}
	secret := &corev1.Secret{}
	if err := r.Secrets.Get(ctx, key, secret); err != nil {
		return nil, "", client.IgnoreNotFound(err)
	}
	if set, err := sakeys.Load(secret.Data); err == nil && ownership.ControlledElsewhere(secret, cp) == nil {
		return set, "", nil
	}
	secret = &corev1.Secret{}
	if err := r.Reader.Get(ctx, key, secret); err != nil {
		return nil, "", client.IgnoreNotFound(err)
	}
	if owner := ownership.ControlledElsewhere(secret, cp); owner != nil {
		return nil, fmt.Sprintf("%sSecret %s: %s %s (UID %s)", keeps, key.Name, owner.Kind, owner.Name, owner.UID), nil
	}
	set, err := sakeys.Load(secret.Data)
	if err != nil {
		return nil, fmt.Sprintf("Secret %s does not load: %v", key.Name, err), nil
	}
	return set, "", nil
}

// writeDocuments applies doc, on a held pass too, and returns the ConfigMap
// the API server stores.
func (r *Reconciler) writeDocuments(ctx context.Context, doc *corev1.ConfigMap) (*corev1.ConfigMap, error) {
	applied, err := r.applied(ctx, doc)
	if err != nil {
		return nil, err
	}
	written := &corev1.ConfigMap{}
	return written, runtime.DefaultUnstructuredConverter.FromUnstructured(applied.Object, written)
}

func (r *Reconciler) documentsOf(_ context.Context, doc client.Object) []reconcile.Request {
	name, namespace := doc.GetLabels()[lodiav1alpha1.ControlPlaneLabel], doc.GetLabels()[publicdiscovery.ControlPlaneNamespaceLabel]
	if doc.GetNamespace() != r.DiscoveryNamespace || name == "" || namespace == "" {
		return nil
	}
	return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: namespace, Name: name}}}
}

// publishing maps an event of the write policy or its binding to every
// ControlPlane whose public issuer the spec wants or status lists.
func (r *Reconciler) publishing(ctx context.Context, _ client.Object) []reconcile.Request {
	list := &lodiav1alpha1.ControlPlaneList{}
	if err := r.List(ctx, list, client.UnsafeDisableDeepCopy); err != nil {
		logf.FromContext(ctx).Error(err, "list the ControlPlanes whose discovery documents the write policy guards")
		return nil
	}
	var out []reconcile.Request
	for i := range list.Items {
		cp := &list.Items[i]
		issuer := publicdiscovery.Issuer(r.DiscoveryURL, string(cp.UID))
		if wantedIssuer(cp, r.DiscoveryURL) == issuer || slices.ContainsFunc(cp.Status.ServiceAccount.Issuers, func(e lodiav1alpha1.ServiceAccountIssuer) bool { return e.URL == issuer }) {
			out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
		}
	}
	return out
}

// mappedOnce enqueues what fn maps an event's object to, an update's new
// object alone.
func mappedOnce(fn handler.MapFunc) handler.EventHandler {
	enqueue := func(ctx context.Context, obj client.Object, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
		for _, req := range fn(ctx, obj) {
			q.Add(req)
		}
	}
	return handler.Funcs{
		CreateFunc: func(ctx context.Context, e event.CreateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			enqueue(ctx, e.Object, q)
		},
		UpdateFunc: func(ctx context.Context, e event.UpdateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			enqueue(ctx, e.ObjectNew, q)
		},
		DeleteFunc: func(ctx context.Context, e event.DeleteEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			enqueue(ctx, e.Object, q)
		},
	}
}
