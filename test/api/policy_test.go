// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

func TestKubeconfigRequestPolicy(t *testing.T) {
	needsEnvtest(t)
	ensureNamespaces(t, "team-a", "team-b")
	ctx := context.Background()
	user := func(name string) rbacv1.Subject {
		return rbacv1.Subject{APIGroup: rbacv1.GroupName, Kind: rbacv1.UserKind, Name: name}
	}
	role := func(name string) rbacv1.RoleRef {
		return rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: name}
	}
	for _, obj := range []client.Object{
		&rbacv1.Role{
			ObjectMeta: metav1.ObjectMeta{Name: "kubeconfig-requesters", Namespace: "team-a"},
			Rules:      []rbacv1.PolicyRule{{APIGroups: []string{lodiav1alpha1.GroupVersion.Group}, Resources: []string{"kubeconfigrequests"}, Verbs: []string{"create"}}},
		},
		&rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: "kubeconfig-requesters", Namespace: "team-a"},
			RoleRef:    role("kubeconfig-requesters"),
			Subjects:   []rbacv1.Subject{user("alice"), user("carol"), user("erin"), user("frank"), user("grace")},
		},
		&rbacv1.Role{
			ObjectMeta: metav1.ObjectMeta{Name: "kubeconfig-requesters", Namespace: "team-b"},
			Rules:      []rbacv1.PolicyRule{{APIGroups: []string{lodiav1alpha1.GroupVersion.Group}, Resources: []string{"kubeconfigrequests"}, Verbs: []string{"create"}}},
		},
		&rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: "kubeconfig-requesters", Namespace: "team-b"},
			RoleRef:    role("kubeconfig-requesters"),
			Subjects:   []rbacv1.Subject{user("carol")},
		},
		&rbacv1.Role{
			ObjectMeta: metav1.ObjectMeta{Name: "prod-eu-admins", Namespace: "team-a"},
			Rules:      []rbacv1.PolicyRule{{APIGroups: []string{lodiav1alpha1.GroupVersion.Group}, Resources: []string{"controlplanes/adminkubeconfig"}, ResourceNames: []string{"prod-eu"}, Verbs: []string{"create"}}},
		},
		&rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: "prod-eu-admins", Namespace: "team-a"},
			RoleRef:    role("prod-eu-admins"),
			Subjects:   []rbacv1.Subject{user("carol"), user("grace")},
		},
		&rbacv1.Role{
			ObjectMeta: metav1.ObjectMeta{Name: "prod-eu-viewers", Namespace: "team-a"},
			Rules:      []rbacv1.PolicyRule{{APIGroups: []string{lodiav1alpha1.GroupVersion.Group}, Resources: []string{"controlplanes/viewerkubeconfig"}, ResourceNames: []string{"prod-eu"}, Verbs: []string{"create"}}},
		},
		&rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: "prod-eu-viewers", Namespace: "team-a"},
			RoleRef:    role("prod-eu-viewers"),
			Subjects:   []rbacv1.Subject{user("erin"), user("grace")},
		},
		&rbacv1.Role{
			ObjectMeta: metav1.ObjectMeta{Name: "prod-eu-users", Namespace: "team-a"},
			Rules:      []rbacv1.PolicyRule{{APIGroups: []string{lodiav1alpha1.GroupVersion.Group}, Resources: []string{"controlplanes/userkubeconfig"}, ResourceNames: []string{"prod-eu"}, Verbs: []string{"create"}}},
		},
		&rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: "prod-eu-users", Namespace: "team-a"},
			RoleRef:    role("prod-eu-users"),
			Subjects:   []rbacv1.Subject{user("frank"), user("grace")},
		},
	} {
		if err := k8s.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = k8s.Delete(context.Background(), obj) })
	}

	clients := map[string]client.Client{}
	for _, name := range []string{"alice", "carol", "dave", "erin", "frank", "grace"} {
		authenticated, err := env.AddUser(envtest.User{Name: name}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if clients[name], err = client.New(authenticated.Config(), client.Options{}); err != nil {
			t.Fatal(err)
		}
	}
	request := func(namespace, user, controlPlane, access string) *unstructured.Unstructured {
		obj := example(t, "kubeconfigrequest.yaml", "policy")
		obj.SetNamespace(namespace)
		set(t, obj, user, "spec", "username")
		set(t, obj, controlPlane, "spec", "controlPlaneRef", "name")
		unstructured.RemoveNestedField(obj.Object, "spec", "access")
		if access != "" {
			set(t, obj, access, "spec", "access")
		}
		return obj
	}

	for _, obj := range policies(t, "kubeconfigrequests.yaml", lodiav1alpha1.KubeconfigRequestPolicy) {
		if err := k8s.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		ctx := context.Background()
		for _, obj := range policies(t, "kubeconfigrequests.yaml", lodiav1alpha1.KubeconfigRequestPolicy) {
			if err := k8s.Delete(ctx, obj); err != nil {
				t.Error(err)
			}
		}
		err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
			return clients["alice"].Create(ctx, request("team-a", "bob", "prod-eu", ""), client.DryRunAll) == nil, nil
		})
		if err != nil {
			t.Errorf("alice's request in bob's name is still refused after the policy was deleted: %v", err)
		}
	})
	err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		err := clients["alice"].Create(ctx, request("team-a", "bob", "prod-eu", ""), client.DryRunAll)
		return err != nil && strings.Contains(err.Error(), "spec.username must be the requester, alice, who may not create controlplanes/userkubeconfig for prod-eu"), nil
	})
	if err != nil {
		t.Fatalf("the policy never refused alice asking for bob: %v", err)
	}
	for _, c := range []struct {
		user       string
		attributes authorizationv1.ResourceAttributes
	}{
		{"carol", authorizationv1.ResourceAttributes{Namespace: "team-a", Group: lodiav1alpha1.GroupVersion.Group, Resource: "controlplanes", Subresource: "adminkubeconfig", Name: "prod-eu", Verb: "create"}},
		{"carol", authorizationv1.ResourceAttributes{Namespace: "team-b", Group: lodiav1alpha1.GroupVersion.Group, Resource: "kubeconfigrequests", Verb: "create"}},
		{"erin", authorizationv1.ResourceAttributes{Namespace: "team-a", Group: lodiav1alpha1.GroupVersion.Group, Resource: "controlplanes", Subresource: "viewerkubeconfig", Name: "prod-eu", Verb: "create"}},
		{"erin", authorizationv1.ResourceAttributes{Namespace: "team-a", Group: lodiav1alpha1.GroupVersion.Group, Resource: "kubeconfigrequests", Verb: "create"}},
		{"frank", authorizationv1.ResourceAttributes{Namespace: "team-a", Group: lodiav1alpha1.GroupVersion.Group, Resource: "controlplanes", Subresource: "userkubeconfig", Name: "prod-eu", Verb: "create"}},
		{"grace", authorizationv1.ResourceAttributes{Namespace: "team-a", Group: lodiav1alpha1.GroupVersion.Group, Resource: "controlplanes", Subresource: "userkubeconfig", Name: "prod-eu", Verb: "create"}},
		{"grace", authorizationv1.ResourceAttributes{Namespace: "team-a", Group: lodiav1alpha1.GroupVersion.Group, Resource: "controlplanes", Subresource: "adminkubeconfig", Name: "prod-eu", Verb: "create"}},
		{"grace", authorizationv1.ResourceAttributes{Namespace: "team-a", Group: lodiav1alpha1.GroupVersion.Group, Resource: "controlplanes", Subresource: "viewerkubeconfig", Name: "prod-eu", Verb: "create"}},
	} {
		err = wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
			review := &authorizationv1.SubjectAccessReview{Spec: authorizationv1.SubjectAccessReviewSpec{User: c.user, ResourceAttributes: &c.attributes}}
			if err := k8s.Create(ctx, review); err != nil {
				return false, err
			}
			return review.Status.Allowed, nil
		})
		if err != nil {
			t.Fatalf("%s's Role in %s never took effect: %v", c.user, c.attributes.Namespace, err)
		}
	}

	cases := []struct {
		name, as, namespace, user, controlPlane, access, want string
	}{
		{"alice for alice", "alice", "team-a", "alice", "prod-eu", "", ""},
		{"alice for bob", "alice", "team-a", "bob", "prod-eu", "", "spec.username must be the requester, alice, who may not create controlplanes/userkubeconfig for prod-eu"},
		{"alice for Alice", "alice", "team-a", "Alice", "prod-eu", "", "spec.username must be the requester, alice, who may not create controlplanes/userkubeconfig for prod-eu"},
		{"alice for alice2", "alice", "team-a", "alice2", "prod-eu", "", "spec.username must be the requester, alice, who may not create controlplanes/userkubeconfig for prod-eu"},
		{"alice for ali", "alice", "team-a", "ali", "prod-eu", "", "spec.username must be the requester, alice, who may not create controlplanes/userkubeconfig for prod-eu"},
		{"alice as a cluster admin of prod-eu", "alice", "team-a", "alice", "prod-eu", "ClusterAdmin", "alice may not create controlplanes/adminkubeconfig for prod-eu"},
		{"carol as a cluster admin of prod-eu", "carol", "team-a", "carol", "prod-eu", "ClusterAdmin", ""},
		{"carol as a cluster admin of prod-us", "carol", "team-a", "carol", "prod-us", "ClusterAdmin", "carol may not create controlplanes/adminkubeconfig for prod-us"},
		{"carol as a cluster admin of team-b's prod-eu", "carol", "team-b", "carol", "prod-eu", "ClusterAdmin", "carol may not create controlplanes/adminkubeconfig for prod-eu"},
		{"erin as a viewer of prod-eu", "erin", "team-a", "erin", "prod-eu", "View", ""},
		{"alice as a viewer of prod-eu", "alice", "team-a", "alice", "prod-eu", "View", "alice may not create controlplanes/viewerkubeconfig for prod-eu"},
		{"carol as a viewer of prod-eu", "carol", "team-a", "carol", "prod-eu", "View", "carol may not create controlplanes/viewerkubeconfig for prod-eu"},
		{"erin as a viewer of prod-us", "erin", "team-a", "erin", "prod-us", "View", "erin may not create controlplanes/viewerkubeconfig for prod-us"},
		{"erin as a cluster admin of prod-eu", "erin", "team-a", "erin", "prod-eu", "ClusterAdmin", "erin may not create controlplanes/adminkubeconfig for prod-eu"},
		{"frank for bob", "frank", "team-a", "bob", "prod-eu", "", ""},
		{"frank for bob of prod-us", "frank", "team-a", "bob", "prod-us", "", "spec.username must be the requester, frank, who may not create controlplanes/userkubeconfig for prod-us"},
		{"frank for bob as a cluster admin of prod-eu", "frank", "team-a", "bob", "prod-eu", "ClusterAdmin", "frank may not create controlplanes/adminkubeconfig for prod-eu"},
		{"frank for bob as a viewer of prod-eu", "frank", "team-a", "bob", "prod-eu", "View", "frank may not create controlplanes/viewerkubeconfig for prod-eu"},
		{"carol for bob as a cluster admin of prod-eu", "carol", "team-a", "bob", "prod-eu", "ClusterAdmin", "spec.username must be the requester, carol, who may not create controlplanes/userkubeconfig for prod-eu"},
		{"erin for bob as a viewer of prod-eu", "erin", "team-a", "bob", "prod-eu", "View", "spec.username must be the requester, erin, who may not create controlplanes/userkubeconfig for prod-eu"},
		{"grace for bob as a cluster admin of prod-eu", "grace", "team-a", "bob", "prod-eu", "ClusterAdmin", ""},
		{"grace for bob as a viewer of prod-eu", "grace", "team-a", "bob", "prod-eu", "View", ""},
		{"dave for dave", "dave", "team-a", "dave", "prod-eu", "", `User "dave" cannot create resource "kubeconfigrequests" in API group "lodia.io" in the namespace "team-a"`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := clients[c.as].Create(ctx, request(c.namespace, c.user, c.controlPlane, c.access), client.DryRunAll)
			switch {
			case c.want == "" && err != nil:
				t.Fatalf("want admitted, got %v", err)
			case c.want != "" && !apierrors.IsForbidden(err):
				t.Fatalf("want Forbidden with %q, got %v", c.want, err)
			case c.want != "" && !strings.Contains(err.Error(), c.want):
				t.Fatalf("want %q in the error, got %v", c.want, err)
			}
		})
	}
}

func policies(t *testing.T, file string, names ...string) []*unstructured.Unstructured {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "charts", "lodia", "files", "policies", file))
	if err != nil {
		t.Fatal(err)
	}
	var out []*unstructured.Unstructured
	docs := utilyaml.NewYAMLReader(bufio.NewReader(bytes.NewReader(raw)))
	for {
		doc, err := docs.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, decode(t, string(doc)))
	}
	if len(out) != 2*len(names) {
		t.Fatalf("want a policy and its binding for each of %v, got %d objects", names, len(out))
	}
	for i, name := range names {
		policy, binding := out[2*i], out[2*i+1]
		if policy.GetKind() != "ValidatingAdmissionPolicy" || policy.GetName() != name {
			t.Fatalf("object %d is the %s %s, want the ValidatingAdmissionPolicy %s", 2*i, policy.GetKind(), policy.GetName(), name)
		}
		if failure, _, _ := unstructured.NestedString(policy.Object, "spec", "failurePolicy"); failure != "Fail" {
			t.Fatalf("the policy %s has failurePolicy %q, want Fail", name, failure)
		}
		if binding.GetKind() != "ValidatingAdmissionPolicyBinding" || binding.GetName() != name {
			t.Fatalf("object %d is the %s %s, want the ValidatingAdmissionPolicyBinding %s", 2*i+1, binding.GetKind(), binding.GetName(), name)
		}
		if bound, _, _ := unstructured.NestedString(binding.Object, "spec", "policyName"); bound != name {
			t.Fatalf("the binding %s names the policy %s", name, bound)
		}
		if actions, _, _ := unstructured.NestedStringSlice(binding.Object, "spec", "validationActions"); !slices.Equal(actions, []string{"Deny"}) {
			t.Fatalf("the binding %s has validationActions %v, want [Deny]", name, actions)
		}
	}
	return out
}

func TestTheHostnamePolicyOfOperationsBindsHostnamesToTheirNamespace(t *testing.T) {
	needsEnvtest(t)
	ensureNamespaces(t, "lodia-system", "team-a")
	ctx := context.Background()
	objects := hostnamePolicy(t)
	zone, _, _ := unstructured.NestedString(objects[2].Object, "data", "zone")
	controlPlane := func(api, konnectivity, tunnel string) *unstructured.Unstructured {
		obj := example(t, "controlplane-ha.yaml", "hostnames")
		set(t, obj, map[string]any{"apiServer": api, "konnectivity": konnectivity, "tunnel": tunnel}, "spec", "endpoint", "gateway", "hostnames")
		return obj
	}
	own := ".prod-eu.team-a." + zone
	stored := controlPlane("api"+own, "konnectivity"+own, "tunnel.prod-eu.team-b."+zone)
	stored.SetName("stored")
	if err := k8s.Create(ctx, stored); err != nil {
		t.Fatal(err)
	}
	for _, obj := range objects {
		if err := k8s.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		ctx := context.Background()
		if err := k8s.Delete(ctx, stored); err != nil {
			t.Error(err)
		}
		for _, i := range []int{1, 0, 2} {
			if err := k8s.Delete(ctx, objects[i]); err != nil {
				t.Error(err)
			}
		}
		err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
			return k8s.Create(ctx, controlPlane("api.elsewhere.example.org", "konnectivity.elsewhere.example.org", "tunnel.elsewhere.example.org"), client.DryRunAll) == nil, nil
		})
		if err != nil {
			t.Errorf("a ControlPlane is still refused after the policy was deleted: %v", err)
		}
	})
	refused := "every hostname of endpoint.gateway must end in .team-a." + zone
	err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		err := k8s.Create(ctx, controlPlane("api"+own, "konnectivity"+own, "tunnel.prod-eu.team-b."+zone), client.DryRunAll)
		return err != nil && strings.Contains(err.Error(), refused), nil
	})
	if err != nil {
		t.Fatalf("the policy never refused a hostname of team-b: %v", err)
	}
	if err := k8s.Get(ctx, client.ObjectKeyFromObject(stored), stored); err != nil {
		t.Fatal(err)
	}
	stored.SetLabels(map[string]string{"example.com/team": "a"})
	if err := k8s.Update(ctx, stored); err != nil {
		t.Errorf("an update of a ControlPlane stored before the policy: %v, want admitted", err)
	}
	loadBalancer := example(t, "controlplane-ha.yaml", "hostnames")
	set(t, loadBalancer, map[string]any{"loadBalancer": map[string]any{}}, "spec", "endpoint")
	for _, c := range []struct {
		name string
		obj  *unstructured.Unstructured
		want string
	}{
		{"every hostname under its namespace", controlPlane("api"+own, "konnectivity"+own, "tunnel"+own), ""},
		{"a hostname under another namespace", controlPlane("api"+own, "konnectivity.prod-eu.team-b."+zone, "tunnel"+own), refused},
		{"the namespace's own name", controlPlane("team-a."+zone, "konnectivity"+own, "tunnel"+own), refused},
		{"the zone inside another domain", controlPlane("api"+own+".example.org", "konnectivity"+own, "tunnel"+own), refused},
		{"another mode", loadBalancer, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			err := k8s.Create(ctx, c.obj, client.DryRunAll)
			switch {
			case c.want == "" && err != nil:
				t.Fatalf("want admitted, got %v", err)
			case c.want != "" && (!apierrors.IsInvalid(err) || !strings.Contains(err.Error(), c.want)):
				t.Fatalf("want Invalid with %q, got %v", c.want, err)
			}
		})
	}
}

func hostnamePolicy(t *testing.T) []*unstructured.Unstructured {
	t.Helper()
	out := recipe(t, filepath.Join("operate", "namespaces.md"), "## Names behind a shared Gateway\n")
	var kinds []string
	for _, obj := range out {
		kinds = append(kinds, obj.GetKind())
	}
	if strings.Join(kinds, " ") != "ValidatingAdmissionPolicy ValidatingAdmissionPolicyBinding ConfigMap" {
		t.Fatalf("the block holds %v, want a policy, its binding and its ConfigMap", kinds)
	}
	return out
}

func recipe(t *testing.T, page, heading string) []*unstructured.Unstructured {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "docs", page))
	if err != nil {
		t.Fatal(err)
	}
	_, section, ok := strings.Cut(string(raw), heading)
	_, block, found := strings.Cut(section, "```yaml\n")
	block, _, closed := strings.Cut(block, "```")
	if !ok || !found || !closed {
		t.Fatalf("docs/%s has no YAML block under %s", page, strings.TrimSpace(heading))
	}
	var out []*unstructured.Unstructured
	docs := utilyaml.NewYAMLReader(bufio.NewReader(strings.NewReader(block)))
	for {
		doc, err := docs.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, decode(t, string(doc)))
	}
	return out
}

const (
	controlPlanePolicy    = "controlplanes.lodia.io"
	controlPlaneCRDPolicy = "controlplanes-crd.lodia.io"
)

func TestAControlPlaneIsDeletedOnlyOnceConfirmed(t *testing.T) {
	needsEnvtest(t)
	const live, ending, collection = "deletion-live", "deletion-ending", "deletion-collection"
	ensureNamespaces(t, live, collection)
	ctx := context.Background()
	confirmed := lodiav1alpha1.DeletionConfirmedAnnotation
	controlPlane := func(namespace, name string, annotations map[string]string) *unstructured.Unstructured {
		obj := example(t, "controlplane-single.yaml", name)
		obj.SetNamespace(namespace)
		obj.SetAnnotations(annotations)
		return obj
	}
	message := func(obj *unstructured.Unstructured) string {
		return "ControlPlane " + obj.GetNamespace() + "/" + obj.GetName() + " is deleted only once confirmed: kubectl annotate controlplane " + obj.GetName() + " --namespace " + obj.GetNamespace() + " --overwrite " + confirmed + "=true"
	}
	orphaning := func(obj *unstructured.Unstructured) string {
		return "ControlPlane " + obj.GetNamespace() + "/" + obj.GetName() + " is deleted only with its objects, since nothing can take them over: delete it without --cascade=orphan"
	}
	refusedWith := func(t *testing.T, err error, obj *unstructured.Unstructured, want string) {
		t.Helper()
		if !apierrors.IsForbidden(err) || !strings.Contains(err.Error(), want) {
			t.Fatalf("want Forbidden with %q, got %v", want, err)
		}
		left := obj.DeepCopy()
		if err := k8s.Get(ctx, client.ObjectKeyFromObject(obj), left); err != nil || !left.GetDeletionTimestamp().IsZero() {
			t.Fatalf("the refused ControlPlane is being deleted since %v: %v", left.GetDeletionTimestamp(), err)
		}
	}
	refused := func(t *testing.T, err error, obj *unstructured.Unstructured) {
		t.Helper()
		refusedWith(t, err, obj, message(obj))
	}
	deleted := func(t *testing.T, err error, obj *unstructured.Unstructured) {
		t.Helper()
		if err != nil {
			t.Fatalf("want admitted, got %v", err)
		}
		if err := k8s.Get(ctx, client.ObjectKeyFromObject(obj), obj.DeepCopy()); !apierrors.IsNotFound(err) {
			t.Fatalf("the deleted ControlPlane: %v", err)
		}
	}
	probe := controlPlane(live, "probe", nil)
	if err := k8s.Create(ctx, probe); err != nil {
		t.Fatal(err)
	}
	for _, obj := range policies(t, "controlplanes.yaml", controlPlanePolicy, controlPlaneCRDPolicy) {
		if err := k8s.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		ctx := context.Background()
		for _, obj := range policies(t, "controlplanes.yaml", controlPlanePolicy, controlPlaneCRDPolicy) {
			if err := k8s.Delete(ctx, obj); err != nil {
				t.Error(err)
			}
		}
		err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
			return k8s.Delete(ctx, probe, client.DryRunAll) == nil, nil
		})
		if err != nil {
			t.Errorf("a ControlPlane is still refused after the policy was deleted: %v", err)
		}
		for _, namespace := range []string{live, ending, collection} {
			if err := k8s.DeleteAllOf(ctx, probe, client.InNamespace(namespace)); err != nil {
				t.Error(err)
			}
		}
	})
	err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		return apierrors.IsForbidden(k8s.Delete(ctx, probe, client.DryRunAll)), nil
	})
	if err != nil {
		t.Fatalf("the policy never refused a delete: %v", err)
	}

	for i, c := range []struct {
		name               string
		annotations, label map[string]string
		admitted           bool
	}{
		{name: "no annotation"},
		{name: "other annotations", annotations: map[string]string{"example.com/other": "x"}},
		{name: "false", annotations: map[string]string{confirmed: "false"}},
		{name: "True", annotations: map[string]string{confirmed: "True"}},
		{name: "an empty value", annotations: map[string]string{confirmed: ""}},
		{name: "the key as a label", label: map[string]string{confirmed: "true"}},
		{name: "true", annotations: map[string]string{confirmed: "true"}, admitted: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			obj := controlPlane(live, fmt.Sprintf("delete-%d", i), c.annotations)
			obj.SetLabels(c.label)
			if err := k8s.Create(ctx, obj); err != nil {
				t.Fatal(err)
			}
			if c.admitted {
				deleted(t, k8s.Delete(ctx, obj), obj)
			} else {
				refused(t, k8s.Delete(ctx, obj), obj)
			}
		})
	}

	orphanDependents := func(orphan bool) client.DeleteOption {
		return &client.DeleteOptions{Raw: &metav1.DeleteOptions{OrphanDependents: &orphan}} //nolint:staticcheck // SA1019: deprecated, and an API server still acts on it
	}
	for i, c := range []struct {
		name     string
		option   client.DeleteOption
		admitted bool
	}{
		{name: "Orphan", option: client.PropagationPolicy(metav1.DeletePropagationOrphan)},
		{name: "orphanDependents", option: orphanDependents(true)},
		{name: "orphanDependents, false", option: orphanDependents(false), admitted: true},
		{name: "Background", option: client.PropagationPolicy(metav1.DeletePropagationBackground), admitted: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			obj := controlPlane(live, fmt.Sprintf("cascade-%d", i), map[string]string{confirmed: "true"})
			if err := k8s.Create(ctx, obj); err != nil {
				t.Fatal(err)
			}
			if c.admitted {
				deleted(t, k8s.Delete(ctx, obj, c.option), obj)
			} else {
				refusedWith(t, k8s.Delete(ctx, obj, c.option), obj, orphaning(obj))
			}
		})
	}

	t.Run("Foreground", func(t *testing.T) {
		obj := controlPlane(live, "cascade-foreground", map[string]string{confirmed: "true"})
		if err := k8s.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
		if err := k8s.Delete(ctx, obj, client.PropagationPolicy(metav1.DeletePropagationForeground)); err != nil {
			t.Fatalf("want admitted, got %v", err)
		}
		leaving := obj.DeepCopy()
		if err := k8s.Get(ctx, client.ObjectKeyFromObject(obj), leaving); err != nil || leaving.GetDeletionTimestamp().IsZero() {
			t.Fatalf("the ControlPlane is not being deleted: %v", err)
		}
		leaving.SetFinalizers(nil)
		deleted(t, k8s.Update(ctx, leaving), obj)
	})

	t.Run("a dry run", func(t *testing.T) {
		open, sealed := controlPlane(live, "dry-open", nil), controlPlane(live, "dry-confirmed", map[string]string{confirmed: "true"})
		for _, obj := range []*unstructured.Unstructured{open, sealed} {
			if err := k8s.Create(ctx, obj); err != nil {
				t.Fatal(err)
			}
		}
		refused(t, k8s.Delete(ctx, open, client.DryRunAll), open)
		if err := k8s.Delete(ctx, sealed, client.DryRunAll); err != nil {
			t.Fatalf("want admitted, got %v", err)
		}
		if err := k8s.Get(ctx, client.ObjectKeyFromObject(sealed), sealed.DeepCopy()); err != nil {
			t.Fatalf("the ControlPlane a dry run deleted: %v", err)
		}
	})

	t.Run("a namespace being deleted", func(t *testing.T) {
		if err := k8s.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ending}}); err != nil {
			t.Fatal(err)
		}
		obj, kept := controlPlane(ending, "left", nil), controlPlane(ending, "kept", nil)
		for _, left := range []*unstructured.Unstructured{obj, kept} {
			if err := k8s.Create(ctx, left); err != nil {
				t.Fatal(err)
			}
		}
		refused(t, k8s.Delete(ctx, obj, client.DryRunAll), obj)
		if err := k8s.Delete(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ending}}); err != nil {
			t.Fatal(err)
		}
		namespace := &corev1.Namespace{}
		if err := k8s.Get(ctx, client.ObjectKey{Name: ending}, namespace); err != nil || namespace.DeletionTimestamp.IsZero() {
			t.Fatalf("the namespace is not being deleted: %v", err)
		}
		err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
			return k8s.Delete(ctx, obj) == nil, nil
		})
		if err != nil {
			t.Fatalf("the policy refused a delete in a namespace being deleted: %v", err)
		}
		deleted(t, nil, obj)
		refusedWith(t, k8s.Delete(ctx, kept, client.PropagationPolicy(metav1.DeletePropagationOrphan)), kept, orphaning(kept))
	})

	t.Run("a collection", func(t *testing.T) {
		first, second := controlPlane(collection, "first", nil), controlPlane(collection, "second", nil)
		for _, obj := range []*unstructured.Unstructured{first, second} {
			if err := k8s.Create(ctx, obj); err != nil {
				t.Fatal(err)
			}
		}
		if err := k8s.DeleteAllOf(ctx, first, client.InNamespace(collection)); !apierrors.IsForbidden(err) || !strings.Contains(err.Error(), message(first)) {
			t.Fatalf("want Forbidden with %q, got %v", message(first), err)
		}
		for _, obj := range []*unstructured.Unstructured{first, second} {
			obj.SetAnnotations(map[string]string{confirmed: "true"})
			if err := k8s.Update(ctx, obj); err != nil {
				t.Fatal(err)
			}
		}
		refusedWith(t, k8s.DeleteAllOf(ctx, first, client.InNamespace(collection), client.PropagationPolicy(metav1.DeletePropagationOrphan)), first, orphaning(first))
		if err := k8s.DeleteAllOf(ctx, first, client.InNamespace(collection)); err != nil {
			t.Fatalf("want admitted, got %v", err)
		}
		for _, obj := range []*unstructured.Unstructured{first, second} {
			deleted(t, nil, obj)
		}
	})

	t.Run("a create and an update", func(t *testing.T) {
		obj := controlPlane(live, "written", nil)
		if err := k8s.Create(ctx, obj); err != nil {
			t.Fatalf("a create: %v", err)
		}
		for _, value := range []string{"true", "false", ""} {
			obj.SetAnnotations(map[string]string{confirmed: value})
			if err := k8s.Update(ctx, obj); err != nil {
				t.Fatalf("an update to %q: %v", value, err)
			}
		}
		obj.SetAnnotations(nil)
		if err := k8s.Update(ctx, obj); err != nil {
			t.Fatalf("an update that removes the annotation: %v", err)
		}
		refused(t, k8s.Delete(ctx, obj), obj)
	})
}

func TestTheControlPlaneCRDIsDeletedOnlyOnceConfirmed(t *testing.T) {
	needsEnvtest(t)
	ctx := context.Background()
	const crdName, otherCRD, otherAnnotation = "controlplanes.lodia.io", "kubeconfigrequests.lodia.io", "example.com/other"
	confirmed := lodiav1alpha1.DeletionConfirmedAnnotation
	crd := func(name string) *apiextensionsv1.CustomResourceDefinition {
		return &apiextensionsv1.CustomResourceDefinition{ObjectMeta: metav1.ObjectMeta{Name: name}}
	}
	annotate := func(t *testing.T, annotations map[string]string) {
		t.Helper()
		set := map[string]*string{confirmed: nil, otherAnnotation: nil}
		for key, value := range annotations {
			set[key] = &value
		}
		patch, err := json.Marshal(map[string]any{"metadata": map[string]any{"annotations": set}})
		if err != nil {
			t.Fatal(err)
		}
		if err := k8s.Patch(ctx, crd(crdName), client.RawPatch(types.MergePatchType, patch)); err != nil {
			t.Fatal(err)
		}
	}
	dryRun := func(name string) error {
		return k8s.Delete(ctx, crd(name), client.DryRunAll)
	}
	message := "CustomResourceDefinition " + crdName + " is deleted only once confirmed, and deleting it takes every ControlPlane with it: kubectl annotate customresourcedefinition " + crdName + " --overwrite " + confirmed + "=true"

	for _, obj := range policies(t, "controlplanes.yaml", controlPlanePolicy, controlPlaneCRDPolicy) {
		if err := k8s.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		annotate(t, nil)
		for _, obj := range policies(t, "controlplanes.yaml", controlPlanePolicy, controlPlaneCRDPolicy) {
			if err := k8s.Delete(ctx, obj); err != nil {
				t.Error(err)
			}
		}
		err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
			return dryRun(crdName) == nil, nil
		})
		if err != nil {
			t.Errorf("the CRD is still refused after the policy was deleted: %v", err)
		}
	})
	err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		return apierrors.IsForbidden(dryRun(crdName)), nil
	})
	if err != nil {
		t.Fatalf("the policy never refused a delete of the CRD: %v", err)
	}

	for _, c := range []struct {
		name        string
		annotations map[string]string
		admitted    bool
	}{
		{name: "no annotation"},
		{name: "other annotations", annotations: map[string]string{otherAnnotation: "x"}},
		{name: "false", annotations: map[string]string{confirmed: "false"}},
		{name: "True", annotations: map[string]string{confirmed: "True"}},
		{name: "an empty value", annotations: map[string]string{confirmed: ""}},
		{name: "true", annotations: map[string]string{confirmed: "true"}, admitted: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			annotate(t, c.annotations)
			err := dryRun(crdName)
			switch {
			case c.admitted && err != nil:
				t.Fatalf("want admitted, got %v", err)
			case !c.admitted && (!apierrors.IsForbidden(err) || !strings.Contains(err.Error(), message)):
				t.Fatalf("want Forbidden with %q, got %v", message, err)
			}
		})
	}

	t.Run("another CRD", func(t *testing.T) {
		annotate(t, nil)
		if err := dryRun(otherCRD); err != nil {
			t.Fatalf("want admitted, got %v", err)
		}
	})

	t.Run("a collection's delete", func(t *testing.T) {
		annotate(t, nil)
		collection := func(name string) error {
			return k8s.DeleteAllOf(ctx, &apiextensionsv1.CustomResourceDefinition{}, client.DryRunAll, client.MatchingFields{"metadata.name": name})
		}
		if err := collection(crdName); !apierrors.IsForbidden(err) || !strings.Contains(err.Error(), message) {
			t.Fatalf("want Forbidden with %q, got %v", message, err)
		}
		if err := collection(otherCRD); err != nil {
			t.Fatalf("want the collection of %s admitted, got %v", otherCRD, err)
		}
		annotate(t, map[string]string{confirmed: "true"})
		if err := collection(crdName); err != nil {
			t.Fatalf("want the confirmed collection admitted, got %v", err)
		}
	})
}

func TestTheNamespacePolicyOfOperationsRefusesTheDeletionOfATenantNamespaceUnlessConfirmed(t *testing.T) {
	needsEnvtest(t)
	ctx := context.Background()
	const tenant = "example.com/tenant"
	confirmed := lodiav1alpha1.DeletionConfirmedAnnotation
	objects := recipe(t, filepath.Join("guides", "delete.md"), "## Delete a namespace\n")
	namespace := func(name string, labels, annotations map[string]string) *corev1.Namespace {
		return &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels, Annotations: annotations}}
	}
	message := func(name string) string {
		return "namespace " + name + " holds tenants: kubectl annotate namespace " + name + " --overwrite " + confirmed + "=true"
	}
	probe := namespace("recipe-probe", map[string]string{tenant: "probe"}, nil)
	if err := k8s.Create(ctx, probe); err != nil {
		t.Fatal(err)
	}
	for _, obj := range objects {
		if err := k8s.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		ctx := context.Background()
		for _, i := range []int{1, 0} {
			if err := k8s.Delete(ctx, objects[i]); err != nil {
				t.Error(err)
			}
		}
		err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
			return k8s.Delete(ctx, probe, client.DryRunAll) == nil, nil
		})
		if err != nil {
			t.Errorf("a tenant namespace is still refused after the policy was deleted: %v", err)
		}
	})
	err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		return apierrors.IsForbidden(k8s.Delete(ctx, probe, client.DryRunAll)), nil
	})
	if err != nil {
		t.Fatalf("the policy never refused the deletion of a tenant namespace: %v", err)
	}

	for _, c := range []struct {
		name                string
		labels, annotations map[string]string
		admitted            bool
	}{
		{name: "a tenant namespace", labels: map[string]string{tenant: "team-a"}},
		{name: "a tenant namespace confirmed false", labels: map[string]string{tenant: "team-a"}, annotations: map[string]string{confirmed: "false"}},
		{name: "a tenant namespace confirmed", labels: map[string]string{tenant: "team-a"}, annotations: map[string]string{confirmed: "true"}, admitted: true},
		{name: "a namespace without the label", admitted: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			name := "recipe-" + strings.ReplaceAll(c.name, " ", "-")
			ns := namespace(name, c.labels, c.annotations)
			if err := k8s.Create(ctx, ns); err != nil {
				t.Fatal(err)
			}
			if c.admitted {
				if err := k8s.Delete(ctx, ns, client.DryRunAll); err != nil {
					t.Fatalf("a dry run: want admitted, got %v", err)
				}
				if err := k8s.Delete(ctx, ns); err != nil {
					t.Fatalf("want admitted, got %v", err)
				}
				return
			}
			for _, opts := range [][]client.DeleteOption{{client.DryRunAll}, nil} {
				if err := k8s.Delete(ctx, ns, opts...); !apierrors.IsForbidden(err) || !strings.Contains(err.Error(), message(name)) {
					t.Fatalf("want Forbidden with %q, got %v", message(name), err)
				}
			}
			if err := k8s.Get(ctx, client.ObjectKey{Name: name}, ns); err != nil || !ns.DeletionTimestamp.IsZero() {
				t.Fatalf("the namespace the policy refused: %v", err)
			}
		})
	}
}

const (
	backupPolicy    = "backups.lodia.io"
	backupCRDPolicy = "backups-crd.lodia.io"
)

func TestABackupARestoreCouldUseIsDeletedOnlyOnceConfirmed(t *testing.T) {
	needsEnvtest(t)
	const live, ending = "backup-deletion-live", "backup-deletion-ending"
	ensureNamespaces(t, live)
	ctx := context.Background()
	confirmed := lodiav1alpha1.DeletionConfirmedAnnotation
	backup := func(t *testing.T, namespace, name string, annotations map[string]string, ready *metav1.Condition, sealedAs func(*unstructured.Unstructured) string) *unstructured.Unstructured {
		t.Helper()
		obj := example(t, "backup.yaml", name)
		obj.SetNamespace(namespace)
		if err := k8s.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
		if sealedAs != nil {
			annotations[lodiav1alpha1.SealedUIDAnnotation] = sealedAs(obj)
		}
		obj.SetAnnotations(annotations)
		if err := k8s.Update(ctx, obj); err != nil {
			t.Fatal(err)
		}
		if ready != nil {
			ready.LastTransitionTime = metav1.Now()
			condition, err := conditionObject(ready)
			if err != nil {
				t.Fatal(err)
			}
			if err := unstructured.SetNestedSlice(obj.Object, []any{condition}, "status", "conditions"); err != nil {
				t.Fatal(err)
			}
			if err := k8s.Status().Update(ctx, obj); err != nil {
				t.Fatal(err)
			}
		}
		return obj
	}
	message := func(obj *unstructured.Unstructured) string {
		return "Backup " + obj.GetNamespace() + "/" + obj.GetName() + " is deleted only once confirmed, since a restore could use it and its copy in the store goes with it: kubectl annotate backup " + obj.GetName() + " --namespace " + obj.GetNamespace() + " --overwrite " + confirmed + "=true"
	}
	completed := func() *metav1.Condition {
		return &metav1.Condition{Type: lodiav1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: lodiav1alpha1.ReasonCompleted, Message: "sealed"}
	}
	own := func(obj *unstructured.Unstructured) string { return string(obj.GetUID()) }
	another := func(*unstructured.Unstructured) string { return "7d1f0a52-3c2b-4f0e-8a6d-5b9c4e2f1a30" }

	for _, obj := range policies(t, "backups.yaml", backupPolicy, backupCRDPolicy) {
		if err := k8s.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	probe := backup(t, live, "probe", map[string]string{}, completed(), own)
	t.Cleanup(func() {
		ctx := context.Background()
		for _, obj := range policies(t, "backups.yaml", backupPolicy, backupCRDPolicy) {
			if err := k8s.Delete(ctx, obj); err != nil {
				t.Error(err)
			}
		}
		err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
			return k8s.Delete(ctx, probe, client.DryRunAll) == nil, nil
		})
		if err != nil {
			t.Errorf("a Backup is still refused after the policy was deleted: %v", err)
		}
		for _, namespace := range []string{live, ending} {
			if err := k8s.DeleteAllOf(ctx, probe, client.InNamespace(namespace)); err != nil {
				t.Error(err)
			}
		}
	})
	err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		return apierrors.IsForbidden(k8s.Delete(ctx, probe, client.DryRunAll)), nil
	})
	if err != nil {
		t.Fatalf("the policy never refused a delete: %v", err)
	}

	for i, c := range []struct {
		name        string
		annotations map[string]string
		ready       *metav1.Condition
		sealedAs    func(*unstructured.Unstructured) string
		admitted    bool
	}{
		{name: "sealed, without the annotation", ready: completed(), sealedAs: own},
		{name: "sealed, false", annotations: map[string]string{confirmed: "false"}, ready: completed(), sealedAs: own},
		{name: "sealed, True", annotations: map[string]string{confirmed: "True"}, ready: completed(), sealedAs: own},
		{name: "Completed, not marked yet", ready: completed()},
		{name: "sealed and confirmed", annotations: map[string]string{confirmed: "true"}, ready: completed(), sealedAs: own, admitted: true},
		{name: "Completed and marked with another UID", ready: completed(), sealedAs: another, admitted: true},
		{name: "Failed", ready: &metav1.Condition{Type: lodiav1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonFailed, Message: "the copy failed"}, admitted: true},
		{name: "SealLost", ready: &metav1.Condition{Type: lodiav1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonSealLost, Message: "lost"}, sealedAs: own, admitted: true},
		{name: "copying", ready: &metav1.Condition{Type: lodiav1alpha1.ConditionReady, Status: metav1.ConditionUnknown, Reason: lodiav1alpha1.ReasonCopying, Message: "copying"}, admitted: true},
		{name: "storeless", ready: &metav1.Condition{Type: lodiav1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonNoBackupStore, Message: "no store"}, admitted: true},
		{name: "without a status", admitted: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			annotations := map[string]string{}
			maps.Copy(annotations, c.annotations)
			obj := backup(t, live, fmt.Sprintf("delete-%d", i), annotations, c.ready, c.sealedAs)
			err := k8s.Delete(ctx, obj)
			switch {
			case c.admitted && err != nil:
				t.Fatalf("want admitted, got %v", err)
			case !c.admitted && (!apierrors.IsForbidden(err) || !strings.Contains(err.Error(), message(obj))):
				t.Fatalf("want Forbidden with %q, got %v", message(obj), err)
			}
		})
	}

	t.Run("a namespace being deleted", func(t *testing.T) {
		if err := k8s.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ending}}); err != nil {
			t.Fatal(err)
		}
		obj := backup(t, ending, "left", map[string]string{}, completed(), own)
		if err := k8s.Delete(ctx, obj, client.DryRunAll); !apierrors.IsForbidden(err) {
			t.Fatalf("want Forbidden before the namespace's deletion, got %v", err)
		}
		if err := k8s.Delete(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ending}}); err != nil {
			t.Fatal(err)
		}
		err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
			return k8s.Delete(ctx, obj) == nil, nil
		})
		if err != nil {
			t.Fatalf("the policy refused a delete in a namespace being deleted: %v", err)
		}
	})

	t.Run("a collection", func(t *testing.T) {
		first := backup(t, live, "collected", map[string]string{}, completed(), own)
		if err := k8s.DeleteAllOf(ctx, first, client.InNamespace(live), client.DryRunAll); !apierrors.IsForbidden(err) {
			t.Fatalf("want a collection with a sealed Backup Forbidden, got %v", err)
		}
	})
}

func conditionObject(condition *metav1.Condition) (map[string]any, error) {
	raw, err := json.Marshal(condition)
	if err != nil {
		return nil, err
	}
	var out map[string]any
	err = json.Unmarshal(raw, &out)
	return out, err
}

func TestTheBackupCRDIsDeletedOnlyOnceConfirmed(t *testing.T) {
	needsEnvtest(t)
	ctx := context.Background()
	const crdName, otherCRD = "backups.lodia.io", "kubeconfigrequests.lodia.io"
	confirmed := lodiav1alpha1.DeletionConfirmedAnnotation
	crd := func(name string) *apiextensionsv1.CustomResourceDefinition {
		return &apiextensionsv1.CustomResourceDefinition{ObjectMeta: metav1.ObjectMeta{Name: name}}
	}
	annotate := func(t *testing.T, value *string) {
		t.Helper()
		patch, err := json.Marshal(map[string]any{"metadata": map[string]any{"annotations": map[string]*string{confirmed: value}}})
		if err != nil {
			t.Fatal(err)
		}
		if err := k8s.Patch(ctx, crd(crdName), client.RawPatch(types.MergePatchType, patch)); err != nil {
			t.Fatal(err)
		}
	}
	dryRun := func(name string) error {
		return k8s.Delete(ctx, crd(name), client.DryRunAll)
	}
	message := "CustomResourceDefinition " + crdName + " is deleted only once confirmed, and deleting it takes every Backup and its copy in the store with it: kubectl annotate customresourcedefinition " + crdName + " --overwrite " + confirmed + "=true"
	for _, obj := range policies(t, "backups.yaml", backupPolicy, backupCRDPolicy) {
		if err := k8s.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		annotate(t, nil)
		for _, obj := range policies(t, "backups.yaml", backupPolicy, backupCRDPolicy) {
			if err := k8s.Delete(ctx, obj); err != nil {
				t.Error(err)
			}
		}
	})
	err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		return apierrors.IsForbidden(dryRun(crdName)), nil
	})
	if err != nil {
		t.Fatalf("the policy never refused a delete of the CRD: %v", err)
	}
	if err := dryRun(crdName); !apierrors.IsForbidden(err) || !strings.Contains(err.Error(), message) {
		t.Fatalf("want Forbidden with %q, got %v", message, err)
	}
	if err := dryRun(otherCRD); err != nil {
		t.Fatalf("want the delete of %s admitted, got %v", otherCRD, err)
	}
	collection := func(name string) error {
		return k8s.DeleteAllOf(ctx, &apiextensionsv1.CustomResourceDefinition{}, client.DryRunAll, client.MatchingFields{"metadata.name": name})
	}
	if err := collection(crdName); !apierrors.IsForbidden(err) || !strings.Contains(err.Error(), message) {
		t.Fatalf("want a collection's delete Forbidden with %q, got %v", message, err)
	}
	annotate(t, new("true"))
	if err := dryRun(crdName); err != nil {
		t.Fatalf("want the confirmed delete admitted, got %v", err)
	}
}
