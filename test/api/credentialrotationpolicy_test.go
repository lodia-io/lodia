// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"strings"
	"testing"
	"time"

	authorizationv1 "k8s.io/api/authorization/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

func TestCredentialRotationPolicy(t *testing.T) {
	needsEnvtest(t)
	ensureNamespaces(t, "team-a")
	ctx := context.Background()
	group := lodiav1alpha1.GroupVersion.Group
	const rotationName = "prod-eu-client-ca-2026-12"
	longName := strings.Repeat("a", 253)

	onKind := func(verbs ...string) rbacv1.PolicyRule {
		return rbacv1.PolicyRule{APIGroups: []string{group}, Resources: []string{"credentialrotations"}, Verbs: verbs}
	}
	onStatus := rbacv1.PolicyRule{APIGroups: []string{group}, Resources: []string{"credentialrotations/status"}, Verbs: []string{"get", "update", "patch"}}
	right := func(resource string, names []string, verbs ...string) rbacv1.PolicyRule {
		return rbacv1.PolicyRule{APIGroups: []string{group}, Resources: []string{resource}, ResourceNames: names, Verbs: verbs}
	}
	const subresource = "controlplanes/credentialrotation"
	people := map[string][]rbacv1.PolicyRule{
		"alice": {onKind("create", "get", "update", "patch"), onStatus, right(subresource, []string{"prod-eu", longName}, "create", "update")},
		"bob":   {onKind("create", "get", "update", "patch"), onStatus, right(subresource, []string{"prod-eu"}, "create")},
		"carol": {onKind("create", "get", "update", "patch"), onStatus, right(subresource, []string{"prod-eu"}, "update")},
		"dave":  {onKind("create", "get", "update", "patch"), onStatus},
		"erin":  {onKind("create", "get", "update", "patch"), onStatus, right(subresource, []string{"prod-us"}, "create", "update")},
		"frank": {onKind("create", "get", "update", "patch"), onStatus, right("controlplanes", []string{"prod-eu"}, "create", "update")},
		"grace": {onKind("create", "get", "update", "patch"), onStatus, right(subresource, []string{rotationName}, "create", "update")},
		"heidi": nil,
		"pki":   {onKind("get", "update", "patch"), onStatus},
	}
	clients := map[string]client.Client{}
	for name, rules := range people {
		authenticated, err := env.AddUser(envtest.User{Name: name}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if clients[name], err = client.New(authenticated.Config(), client.Options{}); err != nil {
			t.Fatal(err)
		}
		if rules == nil {
			continue
		}
		for _, obj := range []client.Object{
			&rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "team-a"}, Rules: rules},
			&rbacv1.RoleBinding{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "team-a"},
				RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: name},
				Subjects:   []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: rbacv1.UserKind, Name: name}},
			},
		} {
			if err := k8s.Create(ctx, obj); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = k8s.Delete(context.Background(), obj) })
		}
	}
	for _, c := range []struct {
		user       string
		attributes authorizationv1.ResourceAttributes
	}{
		{"alice", authorizationv1.ResourceAttributes{Namespace: "team-a", Group: group, Resource: "controlplanes", Subresource: "credentialrotation", Name: "prod-eu", Verb: "update"}},
		{"bob", authorizationv1.ResourceAttributes{Namespace: "team-a", Group: group, Resource: "controlplanes", Subresource: "credentialrotation", Name: "prod-eu", Verb: "create"}},
		{"carol", authorizationv1.ResourceAttributes{Namespace: "team-a", Group: group, Resource: "controlplanes", Subresource: "credentialrotation", Name: "prod-eu", Verb: "update"}},
		{"erin", authorizationv1.ResourceAttributes{Namespace: "team-a", Group: group, Resource: "controlplanes", Subresource: "credentialrotation", Name: "prod-us", Verb: "update"}},
		{"frank", authorizationv1.ResourceAttributes{Namespace: "team-a", Group: group, Resource: "controlplanes", Name: "prod-eu", Verb: "update"}},
		{"grace", authorizationv1.ResourceAttributes{Namespace: "team-a", Group: group, Resource: "controlplanes", Subresource: "credentialrotation", Name: rotationName, Verb: "update"}},
		{"dave", authorizationv1.ResourceAttributes{Namespace: "team-a", Group: group, Resource: "credentialrotations", Verb: "patch"}},
		{"pki", authorizationv1.ResourceAttributes{Namespace: "team-a", Group: group, Resource: "credentialrotations", Verb: "patch"}},
	} {
		err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
			review := &authorizationv1.SubjectAccessReview{Spec: authorizationv1.SubjectAccessReviewSpec{User: c.user, ResourceAttributes: &c.attributes}}
			if err := k8s.Create(ctx, review); err != nil {
				return false, err
			}
			return review.Status.Allowed, nil
		})
		if err != nil {
			t.Fatalf("%s's Role never took effect: %v", c.user, err)
		}
	}

	request := func(name, requestedBy, controlPlane string) *unstructured.Unstructured {
		obj := example(t, "credentialrotation.yaml", name)
		set(t, obj, requestedBy, "spec", "requestedBy")
		set(t, obj, controlPlane, "spec", "controlPlaneRef", "name")
		return obj
	}
	patch := func(as, name, body string) error {
		obj := &unstructured.Unstructured{}
		obj.SetGroupVersionKind(lodiav1alpha1.GroupVersion.WithKind("CredentialRotation"))
		obj.SetNamespace("team-a")
		obj.SetName(name)
		return clients[as].Patch(ctx, obj, client.RawPatch(types.MergePatchType, []byte(body)))
	}
	apply := func(as string, obj *unstructured.Unstructured) error {
		return clients[as].Apply(ctx, client.ApplyConfigurationFromUnstructured(obj), client.FieldOwner(as), client.ForceOwnership)
	}
	stored := func(t *testing.T, name string, conditions ...any) *unstructured.Unstructured {
		t.Helper()
		obj := request(name, "alice", "prod-eu")
		if err := clients["alice"].Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = k8s.Delete(context.Background(), obj) })
		if len(conditions) > 0 {
			set(t, obj, map[string]any{"conditions": conditions}, "status")
			if err := k8s.Status().Update(ctx, obj); err != nil {
				t.Fatal(err)
			}
		}
		return obj
	}
	outcome := func(t *testing.T, err error, want string) {
		t.Helper()
		switch {
		case want == "" && err != nil:
			t.Fatalf("want admitted, got %v", err)
		case want != "" && !apierrors.IsForbidden(err):
			t.Fatalf("want Forbidden with %q, got %v", want, err)
		case want != "" && !strings.Contains(err.Error(), want):
			t.Fatalf("want %q in the error, got %v", want, err)
		}
	}

	orphan := request("orphan", "bob", "prod-eu")
	if err := clients["dave"].Create(ctx, orphan); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = k8s.Delete(context.Background(), orphan) })

	for _, obj := range policies(t, "credentialrotations.yaml", lodiav1alpha1.CredentialRotationPolicy) {
		if err := k8s.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		ctx := context.Background()
		for _, obj := range policies(t, "credentialrotations.yaml", lodiav1alpha1.CredentialRotationPolicy) {
			if err := k8s.Delete(ctx, obj); err != nil {
				t.Error(err)
			}
		}
		err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
			return clients["dave"].Create(ctx, request("gone", "bob", "prod-eu"), client.DryRunAll) == nil, nil
		})
		if err != nil {
			t.Errorf("dave's request in bob's name is still refused after the policy was deleted: %v", err)
		}
	})
	err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		err := clients["dave"].Create(ctx, request("wait", "bob", "prod-eu"), client.DryRunAll)
		return err != nil && strings.Contains(err.Error(), "spec.requestedBy must be the requester, dave"), nil
	})
	if err != nil {
		t.Fatalf("the policy never refused dave asking in bob's name: %v", err)
	}

	t.Run("an object created in another's name while the policy was absent", func(t *testing.T) {
		outcome(t, patch("dave", "orphan", `{"spec":{"gracePeriodSeconds":3600}}`), "dave may not update controlplanes/credentialrotation for prod-eu")
		outcome(t, patch("dave", "orphan", `{"metadata":{"labels":{"owner":"team-a"}}}`), "")
		outcome(t, patch("carol", "orphan", `{"spec":{"gracePeriodSeconds":3600}}`), "")
	})

	t.Run("create", func(t *testing.T) {
		for _, c := range []struct{ name, as, requestedBy, controlPlane, want string }{
			{"alice for alice", "alice", "alice", "prod-eu", ""},
			{"alice for bob", "alice", "bob", "prod-eu", "spec.requestedBy must be the requester, alice"},
			{"alice for Alice", "alice", "Alice", "prod-eu", "spec.requestedBy must be the requester, alice"},
			{"alice for alice2", "alice", "alice2", "prod-eu", "spec.requestedBy must be the requester, alice"},
			{"alice for ali", "alice", "ali", "prod-eu", "spec.requestedBy must be the requester, alice"},
			{"alice for the ControlPlane named in 253 characters", "alice", "alice", longName, ""},
			{"alice for a name no ControlPlane can have", "alice", "alice", "Not A Name/with spaces", "alice may not create controlplanes/credentialrotation for Not A Name/with spaces"},
			{"bob for bob, who may only create", "bob", "bob", "prod-eu", ""},
			{"bob for alice", "bob", "alice", "prod-eu", "spec.requestedBy must be the requester, bob"},
			{"carol for carol, who may only update", "carol", "carol", "prod-eu", "carol may not create controlplanes/credentialrotation for prod-eu"},
			{"dave for dave, who holds no right on a ControlPlane", "dave", "dave", "prod-eu", "dave may not create controlplanes/credentialrotation for prod-eu"},
			{"erin for erin on another ControlPlane's right", "erin", "erin", "prod-eu", "erin may not create controlplanes/credentialrotation for prod-eu"},
			{"erin for erin on prod-us, which does not exist", "erin", "erin", "prod-us", ""},
			{"frank for frank, who holds the right on controlplanes", "frank", "frank", "prod-eu", "frank may not create controlplanes/credentialrotation for prod-eu"},
			{"grace for grace, whose right names the rotation", "grace", "grace", "prod-eu", "grace may not create controlplanes/credentialrotation for prod-eu"},
			{"heidi for heidi", "heidi", "heidi", "prod-eu", `User "heidi" cannot create resource "credentialrotations" in API group "lodia.io" in the namespace "team-a"`},
		} {
			t.Run(c.name, func(t *testing.T) {
				outcome(t, clients[c.as].Create(ctx, request(rotationName, c.requestedBy, c.controlPlane), client.DryRunAll), c.want)
			})
		}
		for _, missing := range [][]string{{"spec", "requestedBy"}, {"spec", "controlPlaneRef"}} {
			t.Run("no "+missing[1]+", which the policy reads, is refused by the schema", func(t *testing.T) {
				obj := request(rotationName, "alice", "prod-eu")
				unstructured.RemoveNestedField(obj.Object, missing...)
				err := clients["alice"].Create(ctx, obj, client.DryRunAll)
				if !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), "Required value") {
					t.Fatalf("want the schema's Required value, got %v", err)
				}
			})
		}
		t.Run("a server-side apply that creates the object", func(t *testing.T) {
			outcome(t, clients["alice"].Apply(ctx, client.ApplyConfigurationFromUnstructured(request("applied", "alice", "prod-eu")), client.FieldOwner("alice"), client.DryRunAll), "")
			outcome(t, clients["dave"].Apply(ctx, client.ApplyConfigurationFromUnstructured(request("applied", "dave", "prod-eu")), client.FieldOwner("dave"), client.DryRunAll), "dave may not create controlplanes/credentialrotation for prod-eu")
			outcome(t, clients["alice"].Apply(ctx, client.ApplyConfigurationFromUnstructured(request("applied", "bob", "prod-eu")), client.FieldOwner("alice"), client.DryRunAll), "spec.requestedBy must be the requester, alice")
		})
		t.Run("an object that arrives with its mark, as a restore through the API brings it", func(t *testing.T) {
			obj := request("restored", "alice", "prod-eu")
			obj.SetAnnotations(map[string]string{lodiav1alpha1.DecidedUIDAnnotation: "5f1c0a1e-0000-4000-8000-000000000000"})
			outcome(t, clients["alice"].Create(ctx, obj, client.DryRunAll), "")
		})
	})

	t.Run("a change of spec", func(t *testing.T) {
		for _, c := range []struct{ as, want string }{
			{"alice", ""},
			{"bob", "bob may not update controlplanes/credentialrotation for prod-eu, so spec cannot change"},
			{"carol", ""},
			{"dave", "dave may not update controlplanes/credentialrotation for prod-eu, so spec cannot change"},
			{"erin", "erin may not update controlplanes/credentialrotation for prod-eu, so spec cannot change"},
			{"frank", "frank may not update controlplanes/credentialrotation for prod-eu, so spec cannot change"},
			{"grace", "grace may not update controlplanes/credentialrotation for prod-eu, so spec cannot change"},
		} {
			t.Run(c.as+" lowers the grace", func(t *testing.T) {
				stored(t, "grace-"+c.as)
				outcome(t, patch(c.as, "grace-"+c.as, `{"spec":{"gracePeriodSeconds":3600}}`), c.want)
			})
		}
		t.Run("dave updates with update on the kind and no right on a ControlPlane", func(t *testing.T) {
			stored(t, "put")
			obj := &unstructured.Unstructured{}
			obj.SetGroupVersionKind(lodiav1alpha1.GroupVersion.WithKind("CredentialRotation"))
			if err := clients["dave"].Get(ctx, client.ObjectKey{Namespace: "team-a", Name: "put"}, obj); err != nil {
				t.Fatal(err)
			}
			obj.SetLabels(map[string]string{"owner": "team-a"})
			outcome(t, clients["dave"].Update(ctx, obj), "")
			set(t, obj, int64(3600), "spec", "gracePeriodSeconds")
			outcome(t, clients["dave"].Update(ctx, obj), "dave may not update controlplanes/credentialrotation for prod-eu, so spec cannot change")
		})
		t.Run("a ControlPlane's name that the schema refuses to change is refused by the schema first", func(t *testing.T) {
			stored(t, "other-controlplane")
			err := patch("alice", "other-controlplane", `{"spec":{"controlPlaneRef":{"name":"prod-us"}}}`)
			if !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), "controlPlaneRef cannot change") {
				t.Fatalf("want the schema's refusal, got %v", err)
			}
		})
		t.Run("a status emptied by hand", func(t *testing.T) {
			obj := stored(t, "emptied", readyCondition("False", lodiav1alpha1.ReasonPrepared))
			unstructured.RemoveNestedField(obj.Object, "status")
			if err := k8s.Status().Update(ctx, obj); err != nil {
				t.Fatal(err)
			}
			outcome(t, patch("dave", "emptied", `{"spec":{"gracePeriodSeconds":3600}}`), "dave may not update controlplanes/credentialrotation for prod-eu, so spec cannot change")
			outcome(t, patch("alice", "emptied", `{"spec":{"gracePeriodSeconds":3600}}`), "")
		})
	})

	t.Run("an object of the request CA", func(t *testing.T) {
		ofRequestCA := func(t *testing.T, name, requestedBy string) *unstructured.Unstructured {
			obj := request(name, requestedBy, "prod-eu")
			set(t, obj, "KubeconfigRequestCA", "spec", "credential")
			set(t, obj, int64(86400), "spec", "gracePeriodSeconds")
			unstructured.RemoveNestedField(obj.Object, "spec", "kubeletCertificates")
			return obj
		}
		for _, c := range []struct{ name, as, requestedBy, want string }{
			{"alice for alice", "alice", "alice", ""},
			{"bob for bob, who may only create", "bob", "bob", ""},
			{"alice for bob", "alice", "bob", "spec.requestedBy must be the requester, alice"},
			{"carol for carol, who may only update", "carol", "carol", "carol may not create controlplanes/credentialrotation for prod-eu"},
			{"dave for dave, who holds no right on a ControlPlane", "dave", "dave", "dave may not create controlplanes/credentialrotation for prod-eu"},
			{"erin for erin on another ControlPlane's right", "erin", "erin", "erin may not create controlplanes/credentialrotation for prod-eu"},
		} {
			t.Run("created by "+c.name, func(t *testing.T) {
				outcome(t, clients[c.as].Create(ctx, ofRequestCA(t, "request-ca", c.requestedBy), client.DryRunAll), c.want)
			})
		}
		t.Run("its grace lowered", func(t *testing.T) {
			obj := ofRequestCA(t, "request-ca-grace", "alice")
			if err := clients["alice"].Create(ctx, obj); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = k8s.Delete(context.Background(), obj) })
			for _, c := range []struct{ as, want string }{
				{"bob", "bob may not update controlplanes/credentialrotation for prod-eu, so spec cannot change"},
				{"dave", "dave may not update controlplanes/credentialrotation for prod-eu, so spec cannot change"},
				{"carol", ""},
			} {
				outcome(t, patch(c.as, "request-ca-grace", `{"spec":{"gracePeriodSeconds":3600}}`), c.want)
			}
		})
	})

	t.Run("what changes no spec", func(t *testing.T) {
		t.Run("a label by someone with no right on a ControlPlane", func(t *testing.T) {
			stored(t, "label")
			outcome(t, patch("dave", "label", `{"metadata":{"labels":{"owner":"team-a"}}}`), "")
		})
		t.Run("a status by someone with no right on a ControlPlane", func(t *testing.T) {
			stored(t, "status")
			for _, as := range []string{"dave", "pki"} {
				obj := &unstructured.Unstructured{}
				obj.SetGroupVersionKind(lodiav1alpha1.GroupVersion.WithKind("CredentialRotation"))
				if err := clients[as].Get(ctx, client.ObjectKey{Namespace: "team-a", Name: "status"}, obj); err != nil {
					t.Fatal(err)
				}
				set(t, obj, map[string]any{"conditions": []any{readyCondition("False", lodiav1alpha1.ReasonPreparing)}}, "status")
				outcome(t, clients[as].Status().Update(ctx, obj), "")
			}
		})
		t.Run("an apply that repeats the stored spec", func(t *testing.T) {
			stored(t, "repeated")
			repeated := request("repeated", "alice", "prod-eu")
			repeated.SetLabels(map[string]string{"owner": "team-a"})
			outcome(t, apply("dave", repeated), "")
		})
		t.Run("an apply that lowers the grace", func(t *testing.T) {
			stored(t, "lowered")
			lowered := request("lowered", "alice", "prod-eu")
			set(t, lowered, int64(3600), "spec", "gracePeriodSeconds")
			outcome(t, apply("dave", lowered), "dave may not update controlplanes/credentialrotation for prod-eu, so spec cannot change")
			outcome(t, apply("alice", lowered), "")
		})
	})

	t.Run("the mark", func(t *testing.T) {
		const mark = `"lodia.io/decided-uid"`
		t.Run("its first write", func(t *testing.T) {
			stored(t, "first")
			outcome(t, patch("pki", "first", `{"metadata":{"annotations":{`+mark+`:"a"}}}`), "")
		})
		t.Run("the same value written again", func(t *testing.T) {
			stored(t, "again")
			outcome(t, patch("pki", "again", `{"metadata":{"annotations":{`+mark+`:"a"}}}`), "")
			outcome(t, patch("pki", "again", `{"metadata":{"annotations":{`+mark+`:"a"}}}`), "")
		})
		for _, as := range []string{"pki", "alice"} {
			t.Run("changed by "+as, func(t *testing.T) {
				stored(t, "changed-"+as)
				outcome(t, patch("pki", "changed-"+as, `{"metadata":{"annotations":{`+mark+`:"a"}}}`), "")
				outcome(t, patch(as, "changed-"+as, `{"metadata":{"annotations":{`+mark+`:"b"}}}`), "lodia.io/decided-uid is set and cannot change or be removed")
			})
			t.Run("removed by "+as, func(t *testing.T) {
				stored(t, "removed-"+as)
				outcome(t, patch("pki", "removed-"+as, `{"metadata":{"annotations":{`+mark+`:"a"}}}`), "")
				outcome(t, patch(as, "removed-"+as, `{"metadata":{"annotations":{`+mark+`:null}}}`), "lodia.io/decided-uid is set and cannot change or be removed")
			})
		}
		t.Run("changed beside a change of spec", func(t *testing.T) {
			stored(t, "beside")
			outcome(t, patch("pki", "beside", `{"metadata":{"annotations":{`+mark+`:"a"}}}`), "")
			outcome(t, patch("alice", "beside", `{"metadata":{"annotations":{`+mark+`:"b"}},"spec":{"gracePeriodSeconds":3600}}`), "lodia.io/decided-uid is set and cannot change or be removed")
		})
		t.Run("another annotation, a label and the spec of a marked object", func(t *testing.T) {
			stored(t, "marked")
			outcome(t, patch("pki", "marked", `{"metadata":{"annotations":{`+mark+`:"a"}}}`), "")
			outcome(t, patch("dave", "marked", `{"metadata":{"annotations":{"example.com/other":"x"},"labels":{"owner":"team-a"}}}`), "")
			outcome(t, patch("alice", "marked", `{"spec":{"gracePeriodSeconds":3600}}`), "")
			outcome(t, patch("dave", "marked", `{"spec":{"gracePeriodSeconds":60}}`), "dave may not update controlplanes/credentialrotation for prod-eu, so spec cannot change")
		})
		t.Run("an apply that leaves the mark out", func(t *testing.T) {
			stored(t, "applied")
			with := request("applied", "alice", "prod-eu")
			with.SetAnnotations(map[string]string{lodiav1alpha1.DecidedUIDAnnotation: "a"})
			outcome(t, apply("pki", with), "")
			without := request("applied", "alice", "prod-eu")
			outcome(t, apply("pki", without), "lodia.io/decided-uid is set and cannot change or be removed")
		})
		t.Run("a delete of a marked object", func(t *testing.T) {
			stored(t, "deleted")
			outcome(t, patch("pki", "deleted", `{"metadata":{"annotations":{`+mark+`:"a"}}}`), "")
			obj := &unstructured.Unstructured{}
			obj.SetGroupVersionKind(lodiav1alpha1.GroupVersion.WithKind("CredentialRotation"))
			obj.SetNamespace("team-a")
			obj.SetName("deleted")
			if err := k8s.Delete(ctx, obj); err != nil {
				t.Fatal(err)
			}
		})
	})
}
