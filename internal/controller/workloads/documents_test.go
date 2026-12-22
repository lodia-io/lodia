// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads_test

import (
	"context"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/controller/workloads"
	"go.lodia.io/lodia/internal/discovery"
	"go.lodia.io/lodia/internal/sakeys"
	"go.lodia.io/lodia/internal/sakeys/sakeystest"
	"go.lodia.io/lodia/internal/testenv"
)

const (
	discoveryURL       = "https://discovery.example.com/lodia"
	discoveryNamespace = "lodia-discovery"
	keeper             = "example.com/keep"
)

func writePolicyFor(ns string) (*admissionregistrationv1.ValidatingAdmissionPolicy, *admissionregistrationv1.ValidatingAdmissionPolicyBinding) {
	name := discovery.PolicyName(ns)
	return &admissionregistrationv1.ValidatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicySpec{
			MatchConstraints: &admissionregistrationv1.MatchResources{
				NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{corev1.LabelMetadataName: ns}},
				ResourceRules: []admissionregistrationv1.NamedRuleWithOperations{{RuleWithOperations: admissionregistrationv1.RuleWithOperations{
					Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Create},
					Rule:       admissionregistrationv1.Rule{APIGroups: []string{""}, APIVersions: []string{"v1"}, Resources: []string{"configmaps"}},
				}}},
			},
			Validations: []admissionregistrationv1.Validation{{Expression: "true"}},
		},
	}, &admissionregistrationv1.ValidatingAdmissionPolicyBinding{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec{
			PolicyName:        name,
			ValidationActions: []admissionregistrationv1.ValidationAction{admissionregistrationv1.Deny},
		},
	}
}

func enforce(ctx context.Context, ns string) (time.Time, error) {
	policy, binding := writePolicyFor(ns)
	for _, obj := range []client.Object{policy, binding} {
		if err := k8s.Create(ctx, obj); err != nil {
			return time.Time{}, err
		}
	}
	return discovery.EnforcedFrom(policy, binding), nil
}

func readsThePolicy(ctx context.Context, user string) error {
	role := &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{Name: user + "-discovery-policy"},
		Rules: []rbacv1.PolicyRule{{
			APIGroups:     []string{admissionregistrationv1.GroupName},
			Resources:     []string{"validatingadmissionpolicies", "validatingadmissionpolicybindings"},
			ResourceNames: []string{discovery.PolicyName(discoveryNamespace)},
			Verbs:         []string{"get", "list", "watch"},
		}},
	}
	binding := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: role.Name},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: role.Name},
		Subjects:   []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: rbacv1.UserKind, Name: user}},
	}
	for _, obj := range []client.Object{role, binding} {
		if err := k8s.Create(ctx, obj); err != nil {
			return err
		}
	}
	return nil
}

func freshDiscoveryNamespace(t *testing.T) string {
	t.Helper()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "discovery-"}}
	if err := k8s.Create(t.Context(), ns); err != nil {
		t.Fatal(err)
	}
	return ns.Name
}

func enforcedIn(t *testing.T, ns string) {
	t.Helper()
	from, err := enforce(t.Context(), ns)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Until(from))
}

func publishingIn(ns string) *workloads.Reconciler {
	r := publishing(discoveryURL)
	r.DiscoveryNamespace = ns
	return r
}

func p256(t *testing.T) []byte {
	t.Helper()
	return sakeystest.PrivatePEM(t, sakeystest.ECDSAKey(elliptic.P256()))
}

func publicKey(t *testing.T) []byte {
	t.Helper()
	return sakeystest.PublicPEM(t, sakeystest.ECDSAKey(elliptic.P384()))
}

func setSigningKey(t *testing.T, cp *lodiav1alpha1.ControlPlane, signing []byte, verify ...[]byte) {
	t.Helper()
	data := map[string][]byte{"signing.key": signing}
	for i, v := range verify {
		data[fmt.Sprintf("verify-%d.pub", i)] = v
	}
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
		Name: lodiav1alpha1.ServiceAccountKeysSecret.Name(cp.Name), Namespace: cp.Namespace, Labels: map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name},
	}}
	err := k8s.Get(t.Context(), client.ObjectKeyFromObject(secret), secret)
	secret.Data = data
	switch {
	case apierrors.IsNotFound(err):
		err = k8s.Create(t.Context(), secret)
	case err == nil:
		err = k8s.Update(t.Context(), secret)
	}
	if err != nil {
		t.Fatal(err)
	}
}

func documentIn(t *testing.T, cp *lodiav1alpha1.ControlPlane, ns string) *corev1.ConfigMap {
	t.Helper()
	doc := &corev1.ConfigMap{}
	err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: string(cp.UID)}, doc)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	return doc
}

func expectedDocuments(cp *lodiav1alpha1.ControlPlane, ns, issuer string) error {
	ctx := context.Background()
	doc, secret := &corev1.ConfigMap{}, &corev1.Secret{}
	if err := k8s.Get(ctx, client.ObjectKey{Namespace: ns, Name: string(cp.UID)}, doc); err != nil {
		return err
	}
	if err := k8s.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: lodiav1alpha1.ServiceAccountKeysSecret.Name(cp.Name)}, secret); err != nil {
		return err
	}
	set, err := sakeys.Load(secret.Data)
	if err != nil {
		return err
	}
	want, err := discovery.Render(issuer, set)
	if err != nil {
		return err
	}
	labels := map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name, discovery.ControlPlaneNamespaceLabel: cp.Namespace, lodiav1alpha1.ControlPlaneUIDLabel: string(cp.UID)}
	switch {
	case doc.DeletionTimestamp != nil:
		return fmt.Errorf("ConfigMap %s/%s is being deleted", ns, doc.Name)
	case !maps.Equal(doc.Labels, labels):
		return fmt.Errorf("ConfigMap %s/%s is labelled %v, want %v", ns, doc.Name, doc.Labels, labels)
	case !maps.Equal(doc.Data, want):
		return fmt.Errorf("ConfigMap %s/%s holds %v, want %v", ns, doc.Name, doc.Data, want)
	case doc.Immutable != nil && *doc.Immutable:
		return fmt.Errorf("ConfigMap %s/%s is immutable", ns, doc.Name)
	}
	return discovery.Check(doc.Data, issuer)
}

func unpublishedNote(issuer string) string {
	return "the ServiceAccount issuer " + issuer + " has no public discovery documents"
}

func published(t *testing.T) (*lodiav1alpha1.ControlPlane, *workloads.Reconciler, string) {
	t.Helper()
	cp := running(t)
	pause(t, cp)
	issuer := publishedAt(t, cp, discoveryURL)
	if err := expectedDocuments(cp, discoveryNamespace, issuer); err != nil {
		t.Fatal(err)
	}
	return cp, publishing(discoveryURL), issuer
}

func plantDocuments(t *testing.T, cp *lodiav1alpha1.ControlPlane, ns string, change ...func(*corev1.ConfigMap)) {
	t.Helper()
	set, err := sakeys.Load(map[string][]byte{"signing.key": p256(t)})
	if err != nil {
		t.Fatal(err)
	}
	data, err := discovery.Render(discoveryURL+"/"+string(cp.UID), set)
	if err != nil {
		t.Fatal(err)
	}
	planted := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: string(cp.UID), Labels: map[string]string{
			lodiav1alpha1.ControlPlaneLabel: cp.Name, discovery.ControlPlaneNamespaceLabel: cp.Namespace, lodiav1alpha1.ControlPlaneUIDLabel: string(cp.UID),
		}},
		Data: data,
	}
	for _, c := range change {
		c(planted)
	}
	if err := k8s.Create(t.Context(), planted); err != nil {
		t.Fatal(err)
	}
}

func deleteDocument(t *testing.T, doc *corev1.ConfigMap) {
	t.Helper()
	if err := k8s.Delete(t.Context(), doc); err != nil {
		t.Fatal(err)
	}
}

func keptBy(t *testing.T, doc *corev1.ConfigMap, finalizer string) {
	t.Helper()
	doc.Finalizers = append(doc.Finalizers, finalizer)
	if err := k8s.Update(t.Context(), doc); err != nil {
		t.Fatal(err)
	}
}

func TestThePublicIssuersDocumentsAreWrittenAndKeptThroughTheirWatch(t *testing.T) {
	cp := running(t)
	signing := p256(t)
	setSigningKey(t, cp, signing)
	issuer := discoveryURL + "/" + string(cp.UID)
	update(t, cp, public)
	testenv.Eventually(t, func() error { return expectedDocuments(cp, discoveryNamespace, issuer) })
	expectIssuers(t, cp, []string{defaultIssuer, issuer}, defaultIssuer+", "+issuer)
	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	expectIssuers(t, cp, []string{issuer, defaultIssuer}, issuer+", "+defaultIssuer)
	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	expectIssuers(t, cp, []string{issuer, defaultIssuer}, issuer+", "+defaultIssuer+" stopped")

	written := documentIn(t, cp, discoveryNamespace)
	deleteDocument(t, written)
	testenv.Eventually(t, func() error {
		if doc := documentIn(t, cp, discoveryNamespace); doc == nil || doc.UID == written.UID {
			return errors.New("the deleted document is not written again")
		}
		return expectedDocuments(cp, discoveryNamespace, issuer)
	})
	edited := documentIn(t, cp, discoveryNamespace)
	edited.Data[discovery.JWKSKey] = `{"keys":[]}`
	if err := k8s.Update(t.Context(), edited, client.FieldOwner("kubectl-edit")); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error { return expectedDocuments(cp, discoveryNamespace, issuer) })
	setSigningKey(t, cp, signing, publicKey(t))
	testenv.Eventually(t, func() error {
		var set struct {
			Keys []json.RawMessage `json:"keys"`
		}
		if err := json.Unmarshal([]byte(documentIn(t, cp, discoveryNamespace).Data[discovery.JWKSKey]), &set); err != nil || len(set.Keys) != 2 {
			return fmt.Errorf("the key set holds %d keys, %w, want the signing key and the new verification key", len(set.Keys), err)
		}
		return expectedDocuments(cp, discoveryNamespace, issuer)
	})
}

func TestAFirstStepToThePublicIssuerWaitsForDocumentsTheServerServes(t *testing.T) {
	cp := running(t)
	pause(t, cp)
	ns := freshDiscoveryNamespace(t)
	r := publishingIn(ns)
	issuer := discoveryURL + "/" + string(cp.UID)
	policyName := discovery.PolicyName(ns)
	update(t, cp, public)
	g := get(t, cp).Generation
	passOf(t, r, cp)
	inPlace := unpublishedNote(issuer) + " until the ValidatingAdmissionPolicy " + policyName + ", which guards their writes, is in place: "
	if err := expectAt(cp, g, metav1.ConditionTrue, lodiav1alpha1.ReasonDiscoveryUnsupported, allReady+inPlace+"the ValidatingAdmissionPolicy does not exist"); err != nil {
		t.Fatal(err)
	}
	expectIssuers(t, cp, []string{defaultIssuer}, defaultIssuer)

	policy, binding := writePolicyFor(ns)
	if err := k8s.Create(t.Context(), policy); err != nil {
		t.Fatal(err)
	}
	passOf(t, r, cp)
	if err := expectAt(cp, g, metav1.ConditionTrue, lodiav1alpha1.ReasonDiscoveryUnsupported, allReady+inPlace+"its binding does not exist"); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Create(t.Context(), binding); err != nil {
		t.Fatal(err)
	}
	from := discovery.EnforcedFrom(policy, binding)
	result, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
	if err != nil {
		t.Fatal(err)
	}
	grace := unpublishedNote(issuer) + " until " + from.UTC().Format(time.RFC3339) + ", 10s after the ValidatingAdmissionPolicy " + policyName + ", which guards their writes, and its binding were created"
	if err := expectAt(cp, g, metav1.ConditionTrue, lodiav1alpha1.ReasonDiscoveryUnsupported, allReady+grace); err != nil {
		t.Fatal(err)
	}
	if result.RequeueAfter <= 0 || result.RequeueAfter > time.Until(from)+time.Second {
		t.Errorf("the pass comes again after %s, want when the grace ends, in %s", result.RequeueAfter, time.Until(from))
	}
	expectIssuers(t, cp, []string{defaultIssuer}, defaultIssuer)
	if doc := documentIn(t, cp, ns); doc != nil {
		t.Fatalf("a document was written within the grace: %+v", doc.ObjectMeta)
	}

	time.Sleep(time.Until(from))
	passOf(t, r, cp)
	if err := expectAt(cp, g, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, strings.TrimSuffix(allReady, "; ")); err != nil {
		t.Fatalf("without the key set: %v", err)
	}
	expectIssuers(t, cp, []string{defaultIssuer}, defaultIssuer)
	if doc := documentIn(t, cp, ns); doc != nil {
		t.Fatalf("a document was written without the key set: %+v", doc.ObjectMeta)
	}

	setSigningKey(t, cp, p256(t))
	passOf(t, r, cp)
	if err := expectedDocuments(cp, ns, issuer); err != nil {
		t.Fatal(err)
	}
	expectIssuers(t, cp, []string{defaultIssuer, issuer}, defaultIssuer+", "+issuer)
}

func TestADocumentTheAPIServerCreatedBeforeTheGraceIsWrittenAgain(t *testing.T) {
	for name, immutable := range map[string]bool{"one another writer can change": false, "an immutable one": true} {
		t.Run(name, func(t *testing.T) {
			cp := running(t)
			pause(t, cp)
			setSigningKey(t, cp, p256(t))
			ns := freshDiscoveryNamespace(t)
			planted := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: string(cp.UID), Finalizers: []string{keeper}, Labels: map[string]string{
					lodiav1alpha1.ControlPlaneLabel: cp.Name, discovery.ControlPlaneNamespaceLabel: cp.Namespace, lodiav1alpha1.ControlPlaneUIDLabel: string(cp.UID),
				}},
				Data:      map[string]string{discovery.ConfigurationKey: "planted", discovery.JWKSKey: "planted"},
				Immutable: new(immutable),
			}
			if err := k8s.Create(t.Context(), planted); err != nil {
				t.Fatal(err)
			}
			enforcedIn(t, ns)
			update(t, cp, public)
			passOf(t, publishingIn(ns), cp)
			issuer := discoveryURL + "/" + string(cp.UID)
			if doc := documentIn(t, cp, ns); doc == nil || doc.UID == planted.UID {
				t.Fatalf("the document created before the grace is not written again: %+v", doc)
			}
			if err := expectedDocuments(cp, ns, issuer); err != nil {
				t.Fatal(err)
			}
			expectIssuers(t, cp, []string{defaultIssuer, issuer}, defaultIssuer+", "+issuer)
		})
	}
}

func TestADocumentBeingDeletedIsWrittenAgainOnlyOnceItIsGone(t *testing.T) {
	staleList := func(cp *lodiav1alpha1.ControlPlane) client.WithWatch {
		return interceptor.NewClient(unpaused(), interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if err := c.List(ctx, list, opts...); err != nil {
				return err
			}
			if docs, ok := list.(*metav1.PartialObjectMetadataList); ok {
				for i := range docs.Items {
					docs.Items[i].DeletionTimestamp = nil
				}
			}
			return nil
		}})
	}
	for name, reader := range map[string]func(*lodiav1alpha1.ControlPlane) client.WithWatch{
		"as the cache shows it":      func(*lodiav1alpha1.ControlPlane) client.WithWatch { return unpaused() },
		"as only the write finds it": staleList,
	} {
		t.Run(name, func(t *testing.T) {
			cp, r, issuer := published(t)
			g := get(t, cp).Generation
			doc := documentIn(t, cp, discoveryNamespace)
			keptBy(t, doc, keeper)
			deleteDocument(t, doc)
			r.Client = reader(cp)
			passOf(t, r, cp)
			note := unpublishedNote(issuer) + " while ConfigMap " + discoveryNamespace + "/" + string(cp.UID) + " is being deleted: Workloads writes it again once it is gone"
			if err := expectAt(cp, g, metav1.ConditionTrue, lodiav1alpha1.ReasonDiscoveryUnsupported, allReady+note); err != nil {
				t.Error(err)
			}
			if gone := documentIn(t, cp, discoveryNamespace); gone != nil {
				t.Errorf("the document being deleted kept its finalizers %v", gone.Finalizers)
			}
			r.Client = unpaused()
			passOf(t, r, cp)
			if err := expectedDocuments(cp, discoveryNamespace, issuer); err != nil {
				t.Error(err)
			}
			if err := expectAt(cp, g, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, strings.TrimSuffix(allReady, "; ")); err != nil {
				t.Error(err)
			}
		})
	}
}

func TestEveryOtherDocumentOfAControlPlaneIsDeleted(t *testing.T) {
	cp, r, issuer := published(t)
	labels := map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name, discovery.ControlPlaneNamespaceLabel: cp.Namespace, lodiav1alpha1.ControlPlaneUIDLabel: "3f0c2d1e-0000-4000-8000-000000000001"}
	predecessor := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: discoveryNamespace, Name: labels[lodiav1alpha1.ControlPlaneUIDLabel], Labels: labels, Finalizers: []string{keeper}}}
	if err := k8s.Create(t.Context(), predecessor); err != nil {
		t.Fatal(err)
	}
	passOf(t, r, cp)
	if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(predecessor), &corev1.ConfigMap{}); !apierrors.IsNotFound(err) {
		t.Errorf("a predecessor's document with a finalizer is still there: %v", err)
	}

	gone := map[string]string{lodiav1alpha1.ControlPlaneLabel: "gone", discovery.ControlPlaneNamespaceLabel: cp.Namespace, lodiav1alpha1.ControlPlaneUIDLabel: "3f0c2d1e-0000-4000-8000-000000000002"}
	orphan := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: discoveryNamespace, Name: gone[lodiav1alpha1.ControlPlaneUIDLabel], Labels: gone, Finalizers: []string{keeper}}}
	if err := k8s.Create(t.Context(), orphan); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: cp.Namespace, Name: "gone"}}); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(orphan), &corev1.ConfigMap{}); !apierrors.IsNotFound(err) {
		t.Errorf("the document of a ControlPlane that is gone is still there: %v", err)
	}

	update(t, cp, func(s *lodiav1alpha1.ControlPlaneSpec) { s.ServiceAccount = nil })
	for range 2 {
		passOf(t, r, cp)
		markAvailable(t, deployment(t, cp, "kube-apiserver"))
	}
	passOf(t, r, cp)
	expectIssuers(t, cp, []string{defaultIssuer, issuer}, defaultIssuer+", "+issuer+" stopped")
	if err := expectedDocuments(cp, discoveryNamespace, issuer); err != nil {
		t.Errorf("the documents of an issuer still listed: %v", err)
	}
	passOf(t, publishing("https://moved.example.com/lodia"), cp)
	if doc := documentIn(t, cp, discoveryNamespace); doc != nil {
		t.Errorf("the documents of an issuer neither wanted nor listed under the operator's URL are still there: %+v", doc.ObjectMeta)
	}
}

func TestAHeldPassWritesTheDocumentsAndAPausedTenantNone(t *testing.T) {
	t.Run("a held pass", func(t *testing.T) {
		cp, _, issuer := published(t)
		deleteDocument(t, documentIn(t, cp, discoveryNamespace))
		held := publishing(discoveryURL)
		held.Revision = next
		passOf(t, held, cp)
		if err := expectedDocuments(cp, discoveryNamespace, issuer); err != nil {
			t.Error(err)
		}
	})
	t.Run("a paused tenant", func(t *testing.T) {
		cp := running(t)
		setSigningKey(t, cp, p256(t))
		issuer := discoveryURL + "/" + string(cp.UID)
		update(t, cp, public)
		testenv.Eventually(t, func() error { return expectedDocuments(cp, discoveryNamespace, issuer) })
		pause(t, cp)
		deleteDocument(t, documentIn(t, cp, discoveryNamespace))
		_, binding := writePolicyFor(discoveryNamespace)
		touched := map[string]any{"metadata": map[string]any{"annotations": map[string]string{"example.com/touched": time.Now().Format(time.RFC3339Nano)}}}
		raw, err := json.Marshal(touched)
		if err != nil {
			t.Fatal(err)
		}
		if err := k8s.Patch(t.Context(), binding, client.RawPatch(types.MergePatchType, raw)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(3 * time.Second)
		if doc := documentIn(t, cp, discoveryNamespace); doc != nil {
			t.Fatalf("a paused tenant's document was written: %+v", doc.ObjectMeta)
		}
		update(t, cp, func(s *lodiav1alpha1.ControlPlaneSpec) { s.Paused = new(false) })
		testenv.Eventually(t, func() error { return expectedDocuments(cp, discoveryNamespace, issuer) })
	})
}

func TestTheWritePolicyIsWatchedAndADocumentCreatedBeforeItsGraceIsWrittenAgain(t *testing.T) {
	cp := running(t)
	setSigningKey(t, cp, p256(t))
	issuer := discoveryURL + "/" + string(cp.UID)
	update(t, cp, public)
	testenv.Eventually(t, func() error { return expectedDocuments(cp, discoveryNamespace, issuer) })
	back, r, stopped := published(t)
	update(t, back, func(s *lodiav1alpha1.ControlPlaneSpec) { s.ServiceAccount = nil })
	for range 2 {
		passOf(t, r, back)
		markAvailable(t, deployment(t, back, "kube-apiserver"))
	}
	passOf(t, r, back)
	expectIssuers(t, back, []string{defaultIssuer, stopped}, defaultIssuer+", "+stopped+" stopped")
	update(t, back, func(s *lodiav1alpha1.ControlPlaneSpec) { s.Paused = new(false) })
	tenants := []struct {
		cp      *lodiav1alpha1.ControlPlane
		issuer  string
		written types.UID
	}{
		{cp, issuer, documentIn(t, cp, discoveryNamespace).UID},
		{back, stopped, documentIn(t, back, discoveryNamespace).UID},
	}
	t.Cleanup(func() {
		_, binding := writePolicyFor(discoveryNamespace)
		err := k8s.Create(context.Background(), binding)
		if client.IgnoreAlreadyExists(err) != nil {
			t.Error(err)
		}
	})
	_, binding := writePolicyFor(discoveryNamespace)
	if err := k8s.Delete(t.Context(), binding); err != nil {
		t.Fatal(err)
	}
	for _, tenant := range tenants {
		inPlace := unpublishedNote(tenant.issuer) + " until the ValidatingAdmissionPolicy " + discovery.PolicyName(discoveryNamespace) + ", which guards their writes, is in place: its binding does not exist"
		testenv.Eventually(t, func() error {
			if c := condition(t, tenant.cp); c == nil || c.Reason != lodiav1alpha1.ReasonDiscoveryUnsupported || !strings.HasSuffix(c.Message, inPlace) {
				return fmt.Errorf("APIServerReady of %s is %+v, want DiscoveryUnsupported ending with %q", tenant.cp.Namespace, c, inPlace)
			}
			return nil
		})
	}
	_, binding = writePolicyFor(discoveryNamespace)
	if err := k8s.Create(t.Context(), binding); err != nil {
		t.Fatal(err)
	}
	for _, tenant := range tenants {
		testenv.Eventually(t, func() error {
			if doc := documentIn(t, tenant.cp, discoveryNamespace); doc == nil || doc.UID == tenant.written {
				return fmt.Errorf("the document of %s created before the binding's grace is not written again", tenant.issuer)
			}
			if c := condition(t, tenant.cp); c == nil || c.Reason == lodiav1alpha1.ReasonDiscoveryUnsupported || strings.Contains(c.Message, unpublishedNote(tenant.issuer)) {
				return fmt.Errorf("APIServerReady of %s is %+v once the grace is over", tenant.cp.Namespace, c)
			}
			return expectedDocuments(tenant.cp, discoveryNamespace, tenant.issuer)
		})
	}
}

func TestAFailedWriteOfTheDocumentsIsDiscoveryUnsupportedAndTriedAgain(t *testing.T) {
	cp, r, issuer := published(t)
	g := get(t, cp).Generation
	deleteDocument(t, documentIn(t, cp, discoveryNamespace))
	written := func(fail func() error) client.WithWatch {
		return interceptor.NewClient(unpaused(), interceptor.Funcs{Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
			if kindOf(t, obj) == "ConfigMap" && keyOf(t, obj).Namespace == discoveryNamespace {
				return fail()
			}
			return c.Apply(ctx, obj, opts...)
		}})
	}

	refused := publishing(discoveryURL)
	refused.Client = written(func() error {
		return apierrors.NewForbidden(corev1.Resource("configmaps"), string(cp.UID), errors.New("exceeded quota"))
	})
	if err := heldPass(t, refused, cp); !apistatus.Refused(err) {
		t.Fatalf("a pass whose documents are refused returned %v", err)
	}
	note := unpublishedNote(issuer) + ": the API server refuses ConfigMap " + discoveryNamespace + "/" + string(cp.UID) + "; the reason is in Lodia's log"
	if err := expectAt(cp, g, metav1.ConditionTrue, lodiav1alpha1.ReasonDiscoveryUnsupported, allReady+note); err != nil {
		t.Error(err)
	}

	before := get(t, cp)
	unanswered := publishing(discoveryURL)
	unanswered.Client = written(func() error { return apierrors.NewServiceUnavailable("the API server is starting") })
	if err := heldPass(t, unanswered, cp); err == nil || apistatus.Refused(err) {
		t.Fatalf("a pass whose write of the documents gets no answer returned %v", err)
	}
	if after := get(t, cp); after.ResourceVersion != before.ResourceVersion {
		t.Errorf("a pass whose write of the documents got no answer wrote the ControlPlane: resourceVersion %s, then %s", before.ResourceVersion, after.ResourceVersion)
	}

	absent := "absent-" + strings.ToLower(rand.Text()[:8])
	enforcedIn(t, absent)
	missing := publishingIn(absent)
	if err := heldPass(t, missing, cp); !apierrors.IsNotFound(err) {
		t.Fatalf("a pass whose namespace of the documents does not exist returned %v", err)
	}
	if err := expectAt(cp, g, metav1.ConditionTrue, lodiav1alpha1.ReasonDiscoveryUnsupported, allReady+unpublishedNote(issuer)+": the namespace "+absent+" does not exist"); err != nil {
		t.Error(err)
	}

	terminating := freshDiscoveryNamespace(t)
	enforcedIn(t, terminating)
	if err := k8s.Delete(t.Context(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: terminating}}); err != nil {
		t.Fatal(err)
	}
	if err := heldPass(t, publishingIn(terminating), cp); !apierrors.HasStatusCause(err, corev1.NamespaceTerminatingCause) {
		t.Fatalf("a pass whose namespace of the documents is being deleted returned %v", err)
	}
	if err := expectAt(cp, g, metav1.ConditionTrue, lodiav1alpha1.ReasonDiscoveryUnsupported, allReady+unpublishedNote(issuer)+": the namespace "+terminating+" is being deleted"); err != nil {
		t.Error(err)
	}

	passOf(t, r, cp)
	if err := expectedDocuments(cp, discoveryNamespace, issuer); err != nil {
		t.Error(err)
	}
	if err := expectAt(cp, g, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, strings.TrimSuffix(allReady, "; ")); err != nil {
		t.Error(err)
	}
}

func TestTheDocumentsAreWrittenBeforeTheServices(t *testing.T) {
	cp, r, issuer := published(t)
	for name, answer := range map[string]error{
		"a refused Service":        apierrors.NewForbidden(corev1.Resource("services"), "dev", errors.New("denied by a policy")),
		"a Service with no answer": apierrors.NewServiceUnavailable("the API server is starting"),
	} {
		t.Run(name, func(t *testing.T) {
			deleteDocument(t, documentIn(t, cp, discoveryNamespace))
			r.Client = interceptor.NewClient(unpaused(), interceptor.Funcs{Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
				if kindOf(t, obj) == "Service" {
					return answer
				}
				return c.Apply(ctx, obj, opts...)
			}})
			if err := heldPass(t, r, cp); !errors.Is(err, answer) {
				t.Fatalf("a pass whose Services meet %v returned %v", answer, err)
			}
			if err := expectedDocuments(cp, discoveryNamespace, issuer); err != nil {
				t.Error(err)
			}
		})
	}
}

func TestAKeySetThatDoesNotLoadKeepsTheStoredDocumentsAndARefusedRenderIsNamed(t *testing.T) {
	cp, r, issuer := published(t)
	g := get(t, cp).Generation
	stored := documentIn(t, cp, discoveryNamespace)
	setSigningKey(t, cp, []byte("not a key"))
	passOf(t, r, cp)
	if kept := documentIn(t, cp, discoveryNamespace); kept == nil || kept.ResourceVersion != stored.ResourceVersion {
		t.Errorf("a key set that does not load changed the stored documents: %+v", kept)
	}
	if err := expectAt(cp, g, metav1.ConditionTrue, lodiav1alpha1.ReasonReady, strings.TrimSuffix(allReady, "; ")); err != nil {
		t.Error(err)
	}

	deleteDocument(t, stored)
	passOf(t, r, cp)
	unloaded := allReady + unpublishedNote(issuer) + ": Secret dev-sa-keys does not load: "
	if c := condition(t, cp); c.Reason != lodiav1alpha1.ReasonDiscoveryUnsupported || !strings.HasPrefix(c.Message, unloaded) {
		t.Errorf("APIServerReady is %+v, want DiscoveryUnsupported starting with %q", c, unloaded)
	}

	setSigningKey(t, cp, sakeystest.PrivatePEM(t, sakeystest.RSAKey(4160)))
	passOf(t, r, cp)
	refused := allReady + unpublishedNote(issuer) + ": Workloads refuses the documents it renders from Secret dev-sa-keys: jwks: "
	if c := condition(t, cp); c.Reason != lodiav1alpha1.ReasonDiscoveryUnsupported || !strings.HasPrefix(c.Message, refused) {
		t.Errorf("APIServerReady is %+v, want DiscoveryUnsupported starting with %q", c, refused)
	}
	if doc := documentIn(t, cp, discoveryNamespace); doc != nil {
		t.Errorf("documents the checks refuse were written: %+v", doc.ObjectMeta)
	}

	setSigningKey(t, cp, p256(t))
	passOf(t, r, cp)
	if err := expectedDocuments(cp, discoveryNamespace, issuer); err != nil {
		t.Error(err)
	}
	if c := meta.FindStatusCondition(get(t, cp).Status.Conditions, lodiav1alpha1.ConditionAPIServerReady); c.Reason != lodiav1alpha1.ReasonReady {
		t.Errorf("APIServerReady is %+v once the key set renders", c)
	}

	t.Run("stored documents created before the grace", func(t *testing.T) {
		cp := running(t)
		pause(t, cp)
		ns := freshDiscoveryNamespace(t)
		issuer := discoveryURL + "/" + string(cp.UID)
		plantDocuments(t, cp, ns)
		enforcedIn(t, ns)
		setSigningKey(t, cp, []byte("not a key"))
		update(t, cp, public)
		passOf(t, publishingIn(ns), cp)
		if got := apiServerIssuers(t, cp); !slices.Equal(got, []string{defaultIssuer}) {
			t.Errorf("the API server accepts %v, want no step to %s, whose only documents the server does not serve", got, issuer)
		}
		unloaded := allReady + unpublishedNote(issuer) + ": Secret dev-sa-keys does not load: "
		if c := condition(t, cp); c.Reason != lodiav1alpha1.ReasonDiscoveryUnsupported || !strings.HasPrefix(c.Message, unloaded) {
			t.Errorf("APIServerReady is %+v, want DiscoveryUnsupported starting with %q", c, unloaded)
		}
	})

	t.Run("stored documents being deleted", func(t *testing.T) {
		cp, r, issuer := published(t)
		g := get(t, cp).Generation
		doc := documentIn(t, cp, discoveryNamespace)
		keptBy(t, doc, keeper)
		setSigningKey(t, cp, []byte("not a key"))
		deleteDocument(t, doc)
		r.Client = interceptor.NewClient(unpaused(), interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if err := c.List(ctx, list, opts...); err != nil {
				return err
			}
			if docs, ok := list.(*metav1.PartialObjectMetadataList); ok {
				for i := range docs.Items {
					docs.Items[i].DeletionTimestamp = nil
				}
			}
			return nil
		}})
		passOf(t, r, cp)
		note := unpublishedNote(issuer) + " while ConfigMap " + discoveryNamespace + "/" + string(cp.UID) + " is being deleted: Workloads writes it again once it is gone"
		if err := expectAt(cp, g, metav1.ConditionTrue, lodiav1alpha1.ReasonDiscoveryUnsupported, allReady+note); err != nil {
			t.Error(err)
		}
		r.Client = unpaused()
		passOf(t, r, cp)
		if gone := documentIn(t, cp, discoveryNamespace); gone != nil {
			t.Errorf("the document being deleted kept its finalizers %v", gone.Finalizers)
		}
	})
}

func TestAKeySetAnotherOwnerKeepsIsNotPublished(t *testing.T) {
	cp := running(t)
	pause(t, cp)
	setSigningKey(t, cp, p256(t))
	keys := &corev1.Secret{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: lodiav1alpha1.ServiceAccountKeysSecret.Name(cp.Name)}, keys); err != nil {
		t.Fatal(err)
	}
	predecessor := metav1.OwnerReference{
		APIVersion: lodiav1alpha1.GroupVersion.String(), Kind: "ControlPlane", Name: cp.Name, UID: "6a0f3c2d-1e4b-4d7a-9c85-2f1e0d3b4a69", Controller: new(true),
	}
	keys.OwnerReferences = []metav1.OwnerReference{predecessor}
	if err := k8s.Update(t.Context(), keys); err != nil {
		t.Fatal(err)
	}
	update(t, cp, public)
	r, issuer := publishing(discoveryURL), discoveryURL+"/"+string(cp.UID)
	passOf(t, r, cp)
	if doc := documentIn(t, cp, discoveryNamespace); doc != nil {
		t.Errorf("a predecessor's key set is published under %s: %v", issuer, doc.Data)
	}
	if got := apiServerIssuers(t, cp); !slices.Equal(got, []string{defaultIssuer}) {
		t.Errorf("the API server accepts %v, want no step to %s, which has no documents", got, issuer)
	}
	held := allReady + unpublishedNote(issuer) + ": another owner keeps Secret dev-sa-keys: ControlPlane dev (UID 6a0f3c2d-1e4b-4d7a-9c85-2f1e0d3b4a69)"
	if c := condition(t, cp); c.Reason != lodiav1alpha1.ReasonDiscoveryUnsupported || c.Message != held {
		t.Errorf("APIServerReady is %+v, want DiscoveryUnsupported saying %q", c, held)
	}

	if err := k8s.Delete(t.Context(), keys); err != nil {
		t.Fatal(err)
	}
	setSigningKey(t, cp, p256(t))
	passOf(t, r, cp)
	if err := expectedDocuments(cp, discoveryNamespace, issuer); err != nil {
		t.Error(err)
	}
}

func TestKeptDocumentsOfAnotherURLAreNotTakenForServed(t *testing.T) {
	const moved = "https://moved.example.com/lodia"
	cp, _, issuer := published(t)
	stored := documentIn(t, cp, discoveryNamespace)
	setSigningKey(t, cp, []byte("not a key"))
	passOf(t, publishing(moved), cp)
	if kept := documentIn(t, cp, discoveryNamespace); kept == nil || kept.ResourceVersion != stored.ResourceVersion {
		t.Errorf("a key set that does not load changed the stored documents: %+v", kept)
	}
	wanted := moved + "/" + string(cp.UID)
	if got := apiServerIssuers(t, cp); !slices.Equal(got, []string{issuer, defaultIssuer}) {
		t.Errorf("the API server accepts %v, want no step to %s, whose documents the server does not serve", got, wanted)
	}
	note := unpublishedNote(wanted) + ": Secret dev-sa-keys does not load: "
	unserved := ", and the discovery server does not serve the documents ConfigMap " + discoveryNamespace + "/" + string(cp.UID) + " keeps: openid-configuration names the issuer"
	if c := condition(t, cp); c.Reason != lodiav1alpha1.ReasonDiscoveryUnsupported || !strings.Contains(c.Message, note) || !strings.Contains(c.Message, unserved) {
		t.Errorf("APIServerReady is %+v, want DiscoveryUnsupported holding %q and %q", c, note, unserved)
	}
}

func TestKeptDocumentsWithLabelsTheServerRefusesAreNotTakenForServed(t *testing.T) {
	for _, row := range []struct {
		name, refusal string
		stored, read  func(*corev1.ConfigMap)
	}{
		{name: "the UID label edited", refusal: "its label " + lodiav1alpha1.ControlPlaneUIDLabel + " is not its name", stored: func(cm *corev1.ConfigMap) {
			cm.Labels[lodiav1alpha1.ControlPlaneUIDLabel] = "edited"
		}},
		{name: "the namespace label dropped after the list", refusal: "it lacks the label " + discovery.ControlPlaneNamespaceLabel, stored: func(*corev1.ConfigMap) {}, read: func(cm *corev1.ConfigMap) {
			delete(cm.Labels, discovery.ControlPlaneNamespaceLabel)
		}},
	} {
		t.Run(row.name, func(t *testing.T) {
			cp := running(t)
			pause(t, cp)
			issuer := discoveryURL + "/" + string(cp.UID)
			plantDocuments(t, cp, discoveryNamespace, row.stored)
			setSigningKey(t, cp, []byte("not a key"))
			update(t, cp, public)
			r := publishing(discoveryURL)
			if row.read != nil {
				r.Reader = interceptor.NewClient(k8s, interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if err := c.Get(ctx, key, obj, opts...); err != nil {
						return err
					}
					if cm, ok := obj.(*corev1.ConfigMap); ok && key.Namespace == discoveryNamespace {
						row.read(cm)
					}
					return nil
				}})
			}
			passOf(t, r, cp)
			if got := apiServerIssuers(t, cp); !slices.Equal(got, []string{defaultIssuer}) {
				t.Errorf("the API server accepts %v, want no step to %s, whose only documents the server does not serve", got, issuer)
			}
			unloaded := allReady + unpublishedNote(issuer) + ": Secret dev-sa-keys does not load: "
			unserved := ", and the discovery server does not serve the documents ConfigMap " + discoveryNamespace + "/" + string(cp.UID) + " keeps: " + row.refusal
			if c := condition(t, cp); c.Reason != lodiav1alpha1.ReasonDiscoveryUnsupported || !strings.HasPrefix(c.Message, unloaded) || !strings.HasSuffix(c.Message, unserved) {
				t.Errorf("APIServerReady is %+v, want DiscoveryUnsupported starting with %q and ending with %q", c, unloaded, unserved)
			}
		})
	}
}

func TestDocumentsTheAPIServerTimesBeforeTheGraceAreNotTakenForServed(t *testing.T) {
	cp, r, issuer := published(t)
	g := get(t, cp).Generation
	policy, binding := &admissionregistrationv1.ValidatingAdmissionPolicy{}, &admissionregistrationv1.ValidatingAdmissionPolicyBinding{}
	for _, obj := range []client.Object{policy, binding} {
		if err := k8s.Get(t.Context(), client.ObjectKey{Name: discovery.PolicyName(discoveryNamespace)}, obj); err != nil {
			t.Fatal(err)
		}
	}
	from := discovery.EnforcedFrom(policy, binding)
	const skew = 2 * time.Second
	early := metav1.NewTime(from.Add(-skew))
	deletes := 0
	r.Client = interceptor.NewClient(unpaused(), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if err := c.Get(ctx, key, obj, opts...); err != nil {
				return err
			}
			if key.Namespace == discoveryNamespace {
				obj.SetCreationTimestamp(early)
			}
			return nil
		},
		Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
			if err := c.Apply(ctx, obj, opts...); err != nil {
				return err
			}
			if kindOf(t, obj) == "ConfigMap" && keyOf(t, obj).Namespace == discoveryNamespace {
				obj.(interface{ SetCreationTimestamp(metav1.Time) }).SetCreationTimestamp(early)
			}
			return nil
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if obj.GetNamespace() == discoveryNamespace {
				deletes++
			}
			return c.Delete(ctx, obj, opts...)
		},
	})
	pass := func() ctrl.Result {
		t.Helper()
		result, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	result := pass()
	note := unpublishedNote(issuer) + " until ConfigMap " + discoveryNamespace + "/" + string(cp.UID) + " is written again after " + from.UTC().Format(time.RFC3339) +
		", 10s after the ValidatingAdmissionPolicy " + discovery.PolicyName(discoveryNamespace) + ", which guards their writes, and its binding were created"
	if err := expectAt(cp, g, metav1.ConditionTrue, lodiav1alpha1.ReasonDiscoveryUnsupported, allReady+note); err != nil {
		t.Error(err)
	}
	if result.RequeueAfter != skew {
		t.Errorf("the pass comes again after %s, want the %s the documents are early by", result.RequeueAfter, skew)
	}
	if err := expectedDocuments(cp, discoveryNamespace, issuer); err != nil {
		t.Error(err)
	}

	again := pass()
	if deletes != 1 {
		t.Errorf("two passes in a row deleted %d early documents, want 1", deletes)
	}
	if again.RequeueAfter <= 0 || again.RequeueAfter > skew {
		t.Errorf("the second pass comes again after %s, want within the %s the documents are early by", again.RequeueAfter, skew)
	}
	if err := expectAt(cp, g, metav1.ConditionTrue, lodiav1alpha1.ReasonDiscoveryUnsupported, allReady+note); err != nil {
		t.Error(err)
	}
	time.Sleep(again.RequeueAfter)
	pass()
	if deletes != 2 {
		t.Errorf("the pass once the time the documents are early by has passed deleted %d early documents in all, want 2", deletes)
	}
}
