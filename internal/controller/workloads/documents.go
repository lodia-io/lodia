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
	"go.lodia.io/lodia/internal/objectwrite"
	"go.lodia.io/lodia/internal/ownership"
	"go.lodia.io/lodia/internal/sakeys"
)

type publication struct {
	// waits says that the public issuer is wanted and its documents are not served, so that no change to it begins.
	waits bool
	// unserved says why the documents are not served. It is empty, too, while PKI has not written the keys.
	unserved string
	// requeue is how soon the write policy's grace ends.
	requeue time.Duration
}

// publish writes the documents while the public issuer is wanted or still accepted, on a held pass, too
// (docs/decisions/public-discovery.md).
// A nil publication stops the pass.
func (r *Reconciler) publish(ctx context.Context, cp *lodiav1alpha1.ControlPlane, pass *objectwrite.Pass, wanted string, list []lodiav1alpha1.ServiceAccountIssuer, now time.Time) (*publication, error) {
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
		// A predecessor's of the same name, or one that nobody needs any more.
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
	result := pass.Apply(ctx, objectwrite.Object{Render: doc, Always: true})[0]
	if result.Owner != nil {
		pub.unserved = unpublished + ": " + objectwrite.Foreign("Workloads", result)
		return pub, nil
	}
	written, err := result.Stored, result.Err()
	if again, discardErr := r.replaced(ctx, doc, written, err, &from, paced > 0); discardErr != nil {
		err = discardErr
	} else if again {
		// The cache may still show the one deleted.
		written, err = pass.Send(ctx, doc)
		// By the API server's clock, which is behind, it still came too early.
		if err == nil && created(written).Before(&from) {
			paced = from.Sub(created(written).Time)
			r.pace(key, time.Now().Add(paced))
		}
	}
	switch {
	case err != nil:
		return r.failed(pub, unpublished, doc.Name, err)
	case written.GetDeletionTimestamp() != nil:
		if err := r.dropFinalizers(ctx, written); err != nil {
			return r.failed(pub, unpublished, doc.Name, err)
		}
		pub.unserved = r.beingDeleted(unpublished, doc.Name)
	case created(written).Before(&from):
		pub.unserved = fmt.Sprintf("%s until ConfigMap %s/%s is written again after %s, %s after the ValidatingAdmissionPolicy %s, which guards their writes, and its binding were created",
			unpublished, doc.Namespace, doc.Name, from.UTC().Format(time.RFC3339), publicdiscovery.PolicyGrace, name)
		pub.requeue = paced
	default:
		pub.waits = false
	}
	return pub, nil
}

// kept is for a key set that does not load.
// The stored documents stay, as the signer goes on with its last good set, and count as served by the discovery server's own rule.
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

// replaced deletes a ConfigMap that no apply can make right, and says whether it did.
// That is one from before the end of the write policy's grace, or one that somebody made immutable.
func (r *Reconciler) replaced(ctx context.Context, doc, written client.Object, err error, from *metav1.Time, paced bool) (bool, error) {
	stale := written
	switch {
	case err == nil && written.GetDeletionTimestamp() == nil && created(written).Before(from) && !paced:
	case apierrors.IsInvalid(err):
		live := &corev1.ConfigMap{}
		if readErr := r.Reader.Get(ctx, client.ObjectKeyFromObject(doc), live); readErr != nil {
			return false, client.IgnoreNotFound(readErr)
		}
		if !ptr.Deref(live.Immutable, false) {
			return false, nil
		}
		stale = live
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

func (r *Reconciler) documents(ctx context.Context, key types.NamespacedName) ([]metav1.PartialObjectMetadata, error) {
	list := &metav1.PartialObjectMetadataList{}
	list.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("ConfigMapList"))
	if err := r.List(ctx, list, client.InNamespace(r.DiscoveryNamespace),
		client.MatchingLabels{lodiav1alpha1.ControlPlaneLabel: key.Name, publicdiscovery.ControlPlaneNamespaceLabel: key.Namespace}); err != nil {
		return nil, err
	}
	return list.Items, nil
}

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

// replacesAfter is until when a document that came too early stays, so that an API server's slow clock does not have it replaced on every pass.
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

// dropFinalizers keeps a finalizer of somebody else's from holding an old document in the place of the new one.
// One that changed meanwhile is no error: the watch brings the next pass.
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

// keySet gives the keys, or why there are none, and neither while PKI has not written them.
func (r *Reconciler) keySet(ctx context.Context, cp *lodiav1alpha1.ControlPlane) (*sakeys.Set, string, error) {
	key := client.ObjectKey{Namespace: cp.Namespace, Name: lodiav1alpha1.ServiceAccountKeysSecret.Name(cp.Name)}
	secret := &corev1.Secret{}
	if err := r.Secrets.Get(ctx, key, secret); err != nil {
		return nil, "", client.IgnoreNotFound(err)
	}
	if set, err := sakeys.Load(secret.Data); err == nil && ownership.ControlledElsewhere(secret, cp) == nil {
		return set, "", nil
	}
	// Read live, since the cache never decides that the keys are of no use.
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

func created(obj client.Object) *metav1.Time { return new(obj.GetCreationTimestamp()) }

func (r *Reconciler) documentsOf(_ context.Context, doc client.Object) []reconcile.Request {
	name, namespace := doc.GetLabels()[lodiav1alpha1.ControlPlaneLabel], doc.GetLabels()[publicdiscovery.ControlPlaneNamespaceLabel]
	if doc.GetNamespace() != r.DiscoveryNamespace || name == "" || namespace == "" {
		return nil
	}
	return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: namespace, Name: name}}}
}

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

// mappedOnce maps an update once.
// handler.EnqueueRequestsFromMapFunc maps the old object, too, and publishing lists every ControlPlane each time.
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
