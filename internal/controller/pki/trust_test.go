// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki_test

import (
	"bytes"
	"crypto/x509"
	"maps"
	"slices"
	"testing"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/kubernetes"
	clocktesting "k8s.io/utils/clock/testing"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/controller/pki"
)

const (
	trustConfigMap = "extension-apiserver-authentication"
	clientCAFile   = "client-ca-file"
)

func owingTenant(t *testing.T, namespace string) (*lodiav1alpha1.ControlPlane, *kubernetes.Clientset, *pki.Reconciler, *clocktesting.FakePassiveClock, time.Time, []*x509.Certificate, *x509.Certificate) {
	t.Helper()
	start := time.Now().Add(-time.Minute).Truncate(time.Second)
	now := clocktesting.NewFakePassiveClock(start)
	r := longLived()
	r.Clock, r.SignerPropagation = now, 5*time.Minute
	cp := controlPlane(t, namespace)
	publishEndpoint(t, cp)
	reconcile(t, r, cp)
	bundle := certificatesIn(t, cp, "dev-client-ca", lodiav1alpha1.CACertKey)
	dropped := newCA(t, "client-ca@1", start, 24*time.Hour)
	storeBundle(t, cp, append(slices.Clone(bundle), dropped)...)
	stamp := start.Add(time.Minute)
	now.SetTime(stamp)
	reconcileOnce(t, r, cp)
	expectBundle(t, cp, bundle...)
	if got := reductionOf(t, cp); got != stampOf(stamp) {
		t.Fatalf("the bundle that dropped a root carries %q, want %q", got, stampOf(stamp))
	}
	cfg, admin := tenantFrom(t, secretsOf(t, cp))
	keepInTheConfigMap(t, admin, dropped)
	setAPIServerReady(t, cp)
	r.Dial = dialer(t, cfg.Host)
	reconcileOnce(t, r, cp)
	expectCondition(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonBound)
	return cp, admin, r, now, stamp, bundle, dropped
}

func trustConfigMapOf(t *testing.T, admin *kubernetes.Clientset) (*corev1.ConfigMap, []*x509.Certificate) {
	t.Helper()
	var cm *corev1.ConfigMap
	waitFor(t, 30*time.Second, func() bool {
		var err error
		cm, err = admin.CoreV1().ConfigMaps(metav1.NamespaceSystem).Get(t.Context(), trustConfigMap, metav1.GetOptions{})
		return err == nil && cm.Data[clientCAFile] != ""
	})
	held, err := certs.ParseCerts([]byte(cm.Data[clientCAFile]))
	if err != nil {
		t.Fatal(err)
	}
	return cm, held
}

func keepInTheConfigMap(t *testing.T, admin *kubernetes.Clientset, c *x509.Certificate) {
	t.Helper()
	waitFor(t, 30*time.Second, func() bool {
		cm, held := trustConfigMapOf(t, admin)
		cm.Data[clientCAFile] = string(mustBundle(t, append(slices.Clone(held), c)...))
		_, err := admin.CoreV1().ConfigMaps(metav1.NamespaceSystem).Update(t.Context(), cm, metav1.UpdateOptions{})
		return err == nil
	})
}

func expectTheConfigMapHolds(t *testing.T, admin *kubernetes.Clientset, want ...*x509.Certificate) *corev1.ConfigMap {
	t.Helper()
	cm, held := trustConfigMapOf(t, admin)
	if !bytes.Equal(mustBundle(t, held...), mustBundle(t, want...)) {
		t.Errorf("the tenant's %s holds %v, want %v", clientCAFile, subjects(held), subjects(want))
	}
	return cm
}

func publishedOf(t *testing.T, cp *lodiav1alpha1.ControlPlane) string {
	t.Helper()
	return secretOf(t, cp, "dev-client-ca").Annotations[lodiav1alpha1.ClientTrustPublishedTimeAnnotation]
}

func reportRolledFor(t *testing.T, cp *lodiav1alpha1.ControlPlane, reduction time.Time, restore *time.Time) {
	t.Helper()
	apiServer := map[string]any{"desiredReplicas": int64(1), "readyReplicas": int64(1), "clientTrustReductionTime": stampOf(reduction)}
	if restore != nil {
		apiServer["memberRestoreDetectionTime"] = stampOf(*restore)
	}
	applyStatusAs(t, cp, "test/workloads", map[string]any{"components": map[string]any{"apiServer": apiServer}})
}

func recordMemberRestore(t *testing.T, cp *lodiav1alpha1.ControlPlane, at time.Time) {
	t.Helper()
	applyStatusAs(t, cp, "test/datastore", map[string]any{"memberRestore": map[string]any{"member": "dev-etcd-0", "detectionTime": stampOf(at), "from": "Snapshots"}})
}

func applyStatusAs(t *testing.T, cp *lodiav1alpha1.ControlPlane, manager string, status map[string]any) {
	t.Helper()
	u := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": lodiav1alpha1.GroupVersion.String(),
		"kind":       "ControlPlane",
		"metadata":   map[string]any{"name": cp.Name, "namespace": cp.Namespace},
		"status":     status,
	}}
	if err := k8s.Status().Apply(t.Context(), client.ApplyConfigurationFromUnstructured(u), client.FieldOwner(manager), client.ForceOwnership); err != nil {
		t.Fatal(err)
	}
}

func setPublished(t *testing.T, cp *lodiav1alpha1.ControlPlane, value string) {
	t.Helper()
	s := secretOf(t, cp, "dev-client-ca")
	s.Annotations[lodiav1alpha1.ClientTrustPublishedTimeAnnotation] = value
	if err := k8s.Update(t.Context(), s); err != nil {
		t.Fatal(err)
	}
}

func TestTheTenantsConfigMapEndsHoldingTheBundleAlone(t *testing.T) {
	cp, admin, r, now, stamp, bundle, dropped := owingTenant(t, "pki-trust-end")
	before, _ := trustConfigMapOf(t, admin)
	unchecked := func(when string) {
		t.Helper()
		if cm, _ := trustConfigMapOf(t, admin); cm.ResourceVersion != before.ResourceVersion {
			t.Errorf("%s the ConfigMap was written", when)
		}
		if got := publishedOf(t, cp); got != "" {
			t.Errorf("%s the bundle carries the published time %q", when, got)
		}
	}
	reconcileOnce(t, r, cp)
	unchecked("without a report")
	reportRolledFor(t, cp, stamp, nil)
	if result := reconcileOnce(t, r, cp); result.RequeueAfter != 5*time.Minute {
		t.Errorf("a check that waits for the propagation requeues after %s, want 5m0s", result.RequeueAfter)
	}
	unchecked("before the propagation passed")

	at := stamp.Add(time.Hour)
	now.SetTime(at)
	reconcileOnce(t, r, cp)
	after := expectTheConfigMapHolds(t, admin, bundle...)
	if after.UID != before.UID {
		t.Errorf("the ConfigMap was made again: UID %s, then %s", before.UID, after.UID)
	}
	others := func(cm *corev1.ConfigMap) map[string]string {
		out := maps.Clone(cm.Data)
		delete(out, clientCAFile)
		return out
	}
	if !maps.Equal(others(after), others(before)) || len(others(before)) == 0 {
		t.Errorf("the check changed the ConfigMap's other keys from %v to %v", others(before), others(after))
	}
	if got := publishedOf(t, cp); got != stampOf(at) {
		t.Errorf("the bundle carries the published time %q, want %q", got, stampOf(at))
	}
	expectCondition(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonBound)
	version := secretOf(t, cp, "dev-client-ca").ResourceVersion
	now.SetTime(at.Add(time.Minute))
	reconcileOnce(t, r, cp)
	if cm, _ := trustConfigMapOf(t, admin); cm.ResourceVersion != after.ResourceVersion || secretOf(t, cp, "dev-client-ca").ResourceVersion != version {
		t.Error("a pass that owes no check wrote the ConfigMap or the bundle")
	}

	second := newCA(t, "client-ca@2", stamp, 24*time.Hour)
	storeBundle(t, cp, append(slices.Clone(bundle), second)...)
	keepInTheConfigMap(t, admin, second)
	reduced := at.Add(2 * time.Minute)
	now.SetTime(reduced)
	reconcileOnce(t, r, cp)
	expectBundle(t, cp, bundle...)
	if got := reductionOf(t, cp); got != stampOf(reduced) {
		t.Fatalf("the bundle that dropped a second root carries %q, want %q", got, stampOf(reduced))
	}
	now.SetTime(reduced.Add(time.Hour))
	reconcileOnce(t, r, cp)
	expectTheConfigMapHolds(t, admin, append(slices.Clone(bundle), second)...)
	if got := publishedOf(t, cp); got != stampOf(at) {
		t.Errorf("with the report behind the stamp the published time is %q, want %q", got, stampOf(at))
	}
	reportRolledFor(t, cp, reduced, nil)
	reconcileOnce(t, r, cp)
	expectTheConfigMapHolds(t, admin, bundle...)
	checked := reduced.Add(time.Hour)
	if got := publishedOf(t, cp); got != stampOf(checked) {
		t.Errorf("once the report reached the second stamp the published time is %q, want %q", got, stampOf(checked))
	}

	setPublished(t, cp, stampOf(reduced))
	keepInTheConfigMap(t, admin, dropped)
	now.SetTime(checked.Add(time.Minute))
	reconcileOnce(t, r, cp)
	expectTheConfigMapHolds(t, admin, bundle...)
	if got := publishedOf(t, cp); got != stampOf(checked.Add(time.Minute)) {
		t.Errorf("a published time equal to the stamp left %q, want a check at %q", got, stampOf(checked.Add(time.Minute)))
	}

	restore := checked.Add(time.Hour)
	now.SetTime(restore.Add(time.Minute))
	recordMemberRestore(t, cp, restore)
	reconcileOnce(t, r, cp)
	if got := publishedOf(t, cp); got != stampOf(checked.Add(time.Minute)) {
		t.Errorf("a member restore the API server has not rolled for brought a check at %q", got)
	}
	reportRolledFor(t, cp, reduced, &restore)
	equal, _ := trustConfigMapOf(t, admin)
	reconcileOnce(t, r, cp)
	if got := publishedOf(t, cp); got != stampOf(restore.Add(time.Minute)) {
		t.Errorf("a member restore the API server rolled for left the published time %q, want %q", got, stampOf(restore.Add(time.Minute)))
	}
	if cm, _ := trustConfigMapOf(t, admin); cm.ResourceVersion != equal.ResourceVersion {
		t.Error("a check that found the ConfigMap holding the bundle wrote it")
	}

	setPublished(t, cp, stampOf(reduced))
	keepInTheConfigMap(t, admin, dropped)
	r.Client = failingApply{Client: controller, secret: "dev-client-ca"}
	reconcileFails(t, r, cp)
	patched := expectTheConfigMapHolds(t, admin, bundle...)
	if got := publishedOf(t, cp); got != stampOf(reduced) {
		t.Errorf("a refused write of the published time left %q", got)
	}
	restarted := longLived()
	restarted.Clock, restarted.SignerPropagation, restarted.Dial = clocktesting.NewFakePassiveClock(restore.Add(2*time.Minute)), r.SignerPropagation, r.Dial
	reconcileOnce(t, restarted, cp)
	if cm, _ := trustConfigMapOf(t, admin); cm.ResourceVersion != patched.ResourceVersion {
		t.Error("the check after a restart wrote the ConfigMap that holds the bundle again")
	}
	if got := publishedOf(t, cp); got != stampOf(restore.Add(2*time.Minute)) {
		t.Errorf("the check after a restart left the published time %q, want %q", got, stampOf(restore.Add(2*time.Minute)))
	}
}

func refuseTheConfigMap(t *testing.T, admin *kubernetes.Clientset) string {
	t.Helper()
	ctx := t.Context()
	policy := &admissionregistrationv1.ValidatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "no-updates-of-the-trust"},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicySpec{
			MatchConstraints: &admissionregistrationv1.MatchResources{ResourceRules: []admissionregistrationv1.NamedRuleWithOperations{{
				RuleWithOperations: admissionregistrationv1.RuleWithOperations{
					Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Update},
					Rule:       admissionregistrationv1.Rule{APIGroups: []string{""}, APIVersions: []string{"v1"}, Resources: []string{"configmaps"}},
				},
			}}},
			Validations: []admissionregistrationv1.Validation{{Expression: "object.metadata.name != '" + trustConfigMap + "'"}},
		},
	}
	if _, err := admin.AdmissionregistrationV1().ValidatingAdmissionPolicies().Create(ctx, policy, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.AdmissionregistrationV1().ValidatingAdmissionPolicyBindings().Create(ctx, &admissionregistrationv1.ValidatingAdmissionPolicyBinding{
		ObjectMeta: metav1.ObjectMeta{Name: policy.Name},
		Spec:       admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec{PolicyName: policy.Name, ValidationActions: []admissionregistrationv1.ValidationAction{admissionregistrationv1.Deny}},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 10*time.Second, func() bool {
		cm, _ := trustConfigMapOf(t, admin)
		_, err := admin.CoreV1().ConfigMaps(metav1.NamespaceSystem).Update(ctx, cm, metav1.UpdateOptions{DryRun: []string{metav1.DryRunAll}})
		return err != nil
	})
	return policy.Name
}

func TestARefusedCheckOfTheConfigMapIsRefusedAccessUntilItPasses(t *testing.T) {
	ctx := t.Context()
	cp, admin, r, now, stamp, bundle, dropped := owingTenant(t, "pki-trust-refused")
	reportRolledFor(t, cp, stamp, nil)
	now.SetTime(stamp.Add(time.Hour))
	binding := refuseTheConfigMap(t, admin)
	const want = "lodia:operator, lodia:cluster-admins and lodia:kubelet-api-admins are bound; ConfigMap kube-system/extension-apiserver-authentication is refused by the tenant's API server; the reason is in Lodia's log"
	for range 2 {
		reconcileFails(t, r, cp)
		expectCondition(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused)
		if c := condition(t, cp, lodiav1alpha1.ConditionAccessReady); c.Message != want {
			t.Errorf("AccessReady says %q, want %q", c.Message, want)
		}
		expectTheConfigMapHolds(t, admin, append(slices.Clone(bundle), dropped)...)
		if got := publishedOf(t, cp); got != "" {
			t.Errorf("a refused write left the published time %q", got)
		}
	}

	if err := k8s.Get(ctx, client.ObjectKeyFromObject(cp), cp); err != nil {
		t.Fatal(err)
	}
	cp.Spec.Placement = &lodiav1alpha1.Placement{PriorityClassName: "system-cluster-critical"}
	if err := k8s.Update(ctx, cp); err != nil {
		t.Fatal(err)
	}
	setAPIServerReady(t, cp)
	reconcileFails(t, r, cp)
	expectCondition(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonRefused)

	refused := condition(t, cp, lodiav1alpha1.ConditionAccessReady)
	dial := r.Dial
	r.Dial = unreachable
	reconcileFails(t, r, cp)
	if got := condition(t, cp, lodiav1alpha1.ConditionAccessReady); !equality.Semantic.DeepEqual(got, refused) {
		t.Errorf("a tenant that does not answer turned AccessReady from %+v to %+v", refused, got)
	}

	if err := admin.AdmissionregistrationV1().ValidatingAdmissionPolicyBindings().Delete(ctx, binding, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	r.Dial = dial
	waitFor(t, 10*time.Second, func() bool {
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)})
		return err == nil
	})
	expectCondition(t, cp, lodiav1alpha1.ConditionAccessReady, metav1.ConditionTrue, lodiav1alpha1.ReasonBound)
	expectTheConfigMapHolds(t, admin, bundle...)
	if got := publishedOf(t, cp); got != stampOf(stamp.Add(time.Hour)) {
		t.Errorf("the check once the refusal ended left the published time %q", got)
	}
}

func TestACheckOwedToATimeAheadOfTheClockEnds(t *testing.T) {
	cp, admin, r, now, stamp, bundle, _ := owingTenant(t, "pki-trust-ahead")
	ahead := stamp.Add(time.Hour)
	s := secretOf(t, cp, "dev-client-ca")
	s.Annotations[lodiav1alpha1.ClientTrustReductionTimeAnnotation] = stampOf(ahead)
	if err := k8s.Update(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	reportRolledFor(t, cp, ahead, nil)
	reconcileOnce(t, r, cp)
	if got := publishedOf(t, cp); got != "" {
		t.Errorf("a check owed to a stamp ahead of the clock was made at %q", got)
	}
	now.SetTime(ahead.Add(5 * time.Minute))
	reconcileOnce(t, r, cp)
	expectTheConfigMapHolds(t, admin, bundle...)
	if got := publishedOf(t, cp); got != stampOf(ahead.Add(5*time.Minute)) {
		t.Errorf("the check once the propagation passed the stamp left %q", got)
	}

	restore := ahead.Add(time.Hour)
	recordMemberRestore(t, cp, restore)
	reportRolledFor(t, cp, ahead, &restore)
	var published []string
	for _, at := range []time.Time{ahead.Add(10 * time.Minute), ahead.Add(20 * time.Minute), restore.Add(time.Second), restore.Add(2 * time.Minute)} {
		now.SetTime(at)
		reconcileOnce(t, r, cp)
		published = append(published, publishedOf(t, cp))
	}
	want := []string{stampOf(ahead.Add(10 * time.Minute)), stampOf(ahead.Add(20 * time.Minute)), stampOf(restore.Add(time.Second)), stampOf(restore.Add(time.Second))}
	if !slices.Equal(published, want) {
		t.Errorf("the checks owed to a member restore ahead of the clock left %v, want %v", published, want)
	}
}

func TestNoCheckIsMadeForABundleGoneOrWithoutACertificate(t *testing.T) {
	cp, admin, r, now, stamp, bundle, _ := owingTenant(t, "pki-trust-no-bundle")
	reportRolledFor(t, cp, stamp, nil)
	now.SetTime(stamp.Add(time.Hour))
	r.Client = failingApply{Client: controller, secret: "dev-client-ca"}
	before, _ := trustConfigMapOf(t, admin)
	for _, c := range []struct {
		name   string
		change func()
	}{
		{"a bundle whose certificates do not all parse", func() {
			s := secretOf(t, cp, "dev-client-ca")
			s.Data = map[string][]byte{lodiav1alpha1.CACertKey: append(mustBundle(t, bundle...), "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n"...)}
			if err := k8s.Update(t.Context(), s); err != nil {
				t.Fatal(err)
			}
		}},
		{"a bundle without a certificate", func() {
			s := secretOf(t, cp, "dev-client-ca")
			s.Data = map[string][]byte{lodiav1alpha1.CACertKey: nil}
			if err := k8s.Update(t.Context(), s); err != nil {
				t.Fatal(err)
			}
		}},
		{"a bundle gone", func() { deleteSecrets(t, cp, "dev-client-ca") }},
	} {
		c.change()
		reconcileFails(t, r, cp)
		if cm, _ := trustConfigMapOf(t, admin); cm.ResourceVersion != before.ResourceVersion {
			t.Errorf("with %s the ConfigMap was written", c.name)
		}
	}
}
