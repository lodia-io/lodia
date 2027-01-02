// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenant_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	appsv1ac "k8s.io/client-go/applyconfigurations/apps/v1"
	corev1ac "k8s.io/client-go/applyconfigurations/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"go.lodia.io/lodia/internal/controller/tenant"
	"go.lodia.io/lodia/internal/testenv"
)

func content(t *testing.T, admin *tenantClient, entry string) string {
	t.Helper()
	obj := objectOf(t, admin, entry).Object
	metadata := obj["metadata"].(map[string]any)
	for _, field := range []string{"managedFields", "resourceVersion", "generation"} {
		delete(metadata, field)
	}
	if annotations, ok := metadata["annotations"].(map[string]any); ok {
		delete(annotations, appsv1.DeprecatedTemplateGeneration)
	}
	out, err := json.Marshal(obj)
	if err != nil {
		t.Fatal(err)
	}
	return string(out)
}

func changing(name, group, resource, patch string) []client.Object {
	policy := &admissionregistrationv1.MutatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "changes-" + resource},
		Spec: admissionregistrationv1.MutatingAdmissionPolicySpec{
			MatchConstraints: &admissionregistrationv1.MatchResources{ResourceRules: []admissionregistrationv1.NamedRuleWithOperations{{
				RuleWithOperations: admissionregistrationv1.RuleWithOperations{
					Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Update},
					Rule:       admissionregistrationv1.Rule{APIGroups: []string{group}, APIVersions: []string{"v1"}, Resources: []string{resource}},
				},
			}}},
			MatchConditions:    []admissionregistrationv1.MatchCondition{{Name: "lodias", Expression: fmt.Sprintf("object.metadata.name == %q && request.userInfo.username == 'lodia:operator'", name)}},
			ReinvocationPolicy: admissionregistrationv1.NeverReinvocationPolicy,
			Mutations:          []admissionregistrationv1.Mutation{{PatchType: admissionregistrationv1.PatchTypeJSONPatch, JSONPatch: &admissionregistrationv1.JSONPatch{Expression: "[JSONPatch{" + patch + "}]"}}},
		},
	}
	return []client.Object{policy, &admissionregistrationv1.MutatingAdmissionPolicyBinding{ObjectMeta: metav1.ObjectMeta{Name: policy.Name}, Spec: admissionregistrationv1.MutatingAdmissionPolicyBindingSpec{PolicyName: policy.Name}}}
}

func TestWhatAPolicyChangedComesBackOnceThePolicyIsGone(t *testing.T) {
	t.Parallel()
	cp, admin, r := boundTenant(t, "tenant-mutated")
	var entries []string
	var policies []client.Object
	want := map[string]string{}
	for _, c := range []struct{ entry, name, group, resource, patch string }{
		{"DaemonSet kube-system/kube-proxy", "kube-proxy", "apps", "daemonsets", `op: "replace", path: "/spec/template/spec/containers/0/image", value: "mirror.example.com/kube-proxy:1"`},
		{"ClusterRole system:coredns", "system:coredns", "rbac.authorization.k8s.io", "clusterroles", `op: "add", path: "/rules/0/verbs/-", value: "delete"`},
		{"Service kube-system/kube-dns", "kube-dns", "", "services", `op: "add", path: "/spec/selector/theirs", value: "x"`},
	} {
		entries, want[c.entry] = append(entries, c.entry), content(t, admin, c.entry)
		policies = append(policies, changing(c.name, c.group, c.resource, c.patch)...)
	}
	for _, obj := range policies {
		if err := admin.Create(t.Context(), obj); err != nil {
			t.Fatal(err)
		}
	}
	testenv.Eventually(t, func() error {
		editByHand(t, admin, entries)
		if err := passWith(t, r, cp); err != nil {
			return err
		}
		for _, entry := range entries {
			if content(t, admin, entry) == want[entry] {
				return fmt.Errorf("the policy does not change %s yet", entry)
			}
		}
		return nil
	})
	for _, obj := range policies {
		if err := admin.Delete(t.Context(), obj); err != nil {
			t.Fatal(err)
		}
	}
	testenv.Eventually(t, func() error {
		if err := passWith(t, r, cp); err != nil {
			return err
		}
		var changed []error
		for _, entry := range entries {
			if got := content(t, admin, entry); got != want[entry] {
				changed = append(changed, fmt.Errorf("%s is still %s, want %s", entry, got, want[entry]))
			}
		}
		return errors.Join(changed...)
	})
}

func TestWhatOthersAddBringsNoWrite(t *testing.T) {
	t.Parallel()
	const entry = "DaemonSet kube-system/kube-proxy"
	cp, admin, r := tenantIn(t, "tenant-added", proxied)
	want := content(t, admin, entry)
	for _, obj := range changing("kube-proxy", "apps", "daemonsets", `op: "add", path: "/spec/template/spec/containers/0/env/0", value: Object.spec.template.spec.containers.env{name: "THEIRS", value: "x"}`) {
		if err := admin.Create(t.Context(), obj); err != nil {
			t.Fatal(err)
		}
	}
	testenv.Eventually(t, func() error {
		editByHand(t, admin, []string{entry})
		if err := passWith(t, r, cp); err != nil {
			return err
		}
		if content(t, admin, entry) == want {
			return errors.New("the policy adds nothing yet")
		}
		return nil
	})
	for workload, spec := range map[string]string{
		entry:                                   `{"containers":[{"name":"theirs","image":"theirs"}],"volumes":[{"name":"theirs","emptyDir":{}}]}`,
		"DaemonSet kube-system/apiserver-proxy": `{"volumes":[{"name":"run","emptyDir":{"sizeLimit":"1Mi"}}]}`,
	} {
		added := client.RawPatch(types.StrategicMergePatchType, []byte(`{"spec":{"template":{"spec":`+spec+`}}}`))
		if err := admin.Patch(t.Context(), objectOf(t, admin, workload), added, client.FieldOwner("test/hand")); err != nil {
			t.Fatal(err)
		}
	}
	refuseOperator(t, admin)
	if err := passWith(t, r, cp); err != nil {
		t.Errorf("an object with a policy's variable, or somebody's container, volume or limit of a directory, is sent again: %v", err)
	}
}

func TestWhatTheRenderHasDroppedGoesWithTheFirstPassOfANewOperator(t *testing.T) {
	t.Parallel()
	const entry = "DaemonSet kube-system/kube-proxy"
	cp, admin, _ := boundTenant(t, "tenant-dropped")
	want := content(t, admin, entry)
	for name, former := range map[string]func(*appsv1ac.DaemonSetApplyConfiguration){
		"a key of a map": func(d *appsv1ac.DaemonSetApplyConfiguration) { d.WithAnnotations(map[string]string{"former": "x"}) },
		"an element of a list by its key": func(d *appsv1ac.DaemonSetApplyConfiguration) {
			d.Spec.Template.Spec.Containers[0].WithEnv(corev1ac.EnvVar().WithName("FORMER").WithValue("x"))
		},
		"an element of a list that is taken whole": func(d *appsv1ac.DaemonSetApplyConfiguration) {
			d.Spec.Template.Spec.WithTolerations(corev1ac.Toleration().WithKey("former").WithOperator(corev1.TolerationOpExists))
		},
		"a field of an element": func(d *appsv1ac.DaemonSetApplyConfiguration) {
			d.Spec.Template.Spec.Containers[0].WithWorkingDir("/tmp")
		},
		"a port that leaves its protocol to the default": func(d *appsv1ac.DaemonSetApplyConfiguration) {
			d.Spec.Template.Spec.Containers[0].WithPorts(corev1ac.ContainerPort().WithContainerPort(9999))
		},
	} {
		t.Run(name, func(t *testing.T) {
			render, err := appsv1ac.ExtractDaemonSet(get(t, admin, &appsv1.DaemonSet{}, "kube-system", "kube-proxy"), tenant.FieldManager)
			if err != nil {
				t.Fatal(err)
			}
			former(render)
			if err := admin.Apply(t.Context(), render, client.FieldOwner(tenant.FieldManager), client.ForceOwnership); err != nil {
				t.Fatal(err)
			}
			if content(t, admin, entry) == want {
				t.Fatal("the former render left nothing of its own")
			}
			if err := passWith(t, restarted(t, admin), cp); err != nil {
				t.Fatal(err)
			}
			if got := content(t, admin, entry); got != want {
				t.Errorf("kube-proxy is\n%s, want\n%s", got, want)
			}
		})
	}
}
