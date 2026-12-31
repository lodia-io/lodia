// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

func rotation(t *testing.T, name string) *unstructured.Unstructured {
	t.Helper()
	return example(t, "credentialrotation.yaml", name)
}

func readyCondition(status, reason string) map[string]any {
	return map[string]any{"type": "Ready", "status": status, "reason": reason, "message": reason, "lastTransitionTime": "2026-12-09T10:05:00Z"}
}

func storedRotation(t *testing.T, obj *unstructured.Unstructured, conditions ...any) *unstructured.Unstructured {
	t.Helper()
	ctx := context.Background()
	if err := k8s.Create(ctx, obj); err != nil {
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

func requestCA(grace int64) func(*testing.T, *unstructured.Unstructured) {
	return func(t *testing.T, o *unstructured.Unstructured) {
		set(t, o, "KubeconfigRequestCA", "spec", "credential")
		set(t, o, grace, "spec", "gracePeriodSeconds")
		unstructured.RemoveNestedField(o.Object, "spec", "kubeletCertificates")
	}
}

func serviceAccountKey(t *testing.T, o *unstructured.Unstructured) {
	requestCA(3600)(t, o)
	set(t, o, "ServiceAccountKey", "spec", "credential")
}

func encryptionKey(t *testing.T, o *unstructured.Unstructured) {
	requestCA(3600)(t, o)
	set(t, o, "EncryptionKey", "spec", "credential")
}

func clusterCA(t *testing.T, o *unstructured.Unstructured) {
	set(t, o, "ClusterCA", "spec", "credential")
	noGrace(t, o)
	unstructured.RemoveNestedField(o.Object, "spec", "kubeletCertificates")
}

func ifLost(credential func(*testing.T, *unstructured.Unstructured), value string) func(*testing.T, *unstructured.Unstructured) {
	return func(t *testing.T, o *unstructured.Unstructured) {
		credential(t, o)
		if value == "" {
			unstructured.RemoveNestedField(o.Object, "spec", "ifLost")
			return
		}
		set(t, o, value, "spec", "ifLost")
	}
}

func unchanged(*testing.T, *unstructured.Unstructured) {}

func internalCAs(t *testing.T, o *unstructured.Unstructured) {
	clusterCA(t, o)
	set(t, o, "InternalCAs", "spec", "credential")
}

func noGrace(_ *testing.T, o *unstructured.Unstructured) {
	unstructured.RemoveNestedField(o.Object, "spec", "gracePeriodSeconds")
}

func TestCredentialRotationValidation(t *testing.T) {
	needsEnvtest(t)
	ensureNamespaces(t, "team-a")
	const (
		requestKubelet   = "kubeletCertificates is set only with ClientCA"
		keepGrace        = "gracePeriodSeconds is set only with ClusterCA, KubeconfigRequestCA, ServiceAccountKey or EncryptionKey, or with ClientCA and kubeletCertificates Revoke"
		graceWithReplace = "gracePeriodSeconds is set with ClusterCA only beside ifLost Replace"
		notLost          = "ifLost is set only with ClusterCA, InternalCAs, ClientCA or ServiceAccountKey"
	)
	clusterCAWithGrace := func(t *testing.T, o *unstructured.Unstructured) {
		clusterCA(t, o)
		set(t, o, int64(3600), "spec", "gracePeriodSeconds")
	}
	cases := []struct {
		name   string
		mutate func(*testing.T, *unstructured.Unstructured)
		want   string
	}{
		{"the example", func(t *testing.T, o *unstructured.Unstructured) {}, ""},
		{"a controlPlaneRef to a ControlPlane that does not exist", func(t *testing.T, o *unstructured.Unstructured) {
			set(t, o, "nowhere", "spec", "controlPlaneRef", "name")
		}, ""},
		{"no controlPlaneRef", func(t *testing.T, o *unstructured.Unstructured) {
			unstructured.RemoveNestedField(o.Object, "spec", "controlPlaneRef")
		}, "spec.controlPlaneRef: Required value"},
		{"an empty controlPlaneRef name", func(t *testing.T, o *unstructured.Unstructured) {
			set(t, o, "", "spec", "controlPlaneRef", "name")
		}, "spec.controlPlaneRef.name"},
		{"a controlPlaneRef name of 253 characters", func(t *testing.T, o *unstructured.Unstructured) {
			set(t, o, strings.Repeat("n", 253), "spec", "controlPlaneRef", "name")
		}, ""},
		{"a controlPlaneRef name of 254 characters", func(t *testing.T, o *unstructured.Unstructured) {
			set(t, o, strings.Repeat("n", 254), "spec", "controlPlaneRef", "name")
		}, "spec.controlPlaneRef.name"},
		{"no credential", func(t *testing.T, o *unstructured.Unstructured) {
			unstructured.RemoveNestedField(o.Object, "spec", "credential")
		}, "spec.credential: Required value"},
		{"an empty credential", func(t *testing.T, o *unstructured.Unstructured) {
			set(t, o, "", "spec", "credential")
		}, "spec.credential"},
		{"the cluster CA", clusterCA, ""},
		{"the cluster CA with a grace", clusterCAWithGrace, graceWithReplace},
		{"the cluster CA with a grace and ifLost Wait", ifLost(clusterCAWithGrace, "Wait"), graceWithReplace},
		{"the cluster CA with a grace and ifLost Replace", ifLost(clusterCAWithGrace, "Replace"), ""},
		{"the cluster CA with ifLost Wait", ifLost(clusterCA, "Wait"), ""},
		{"the cluster CA with ifLost Replace", ifLost(clusterCA, "Replace"), ""},
		{"the internal CAs with ifLost Replace", ifLost(internalCAs, "Replace"), ""},
		{"the client CA with ifLost Replace", ifLost(unchanged, "Replace"), ""},
		{"the ServiceAccount key with ifLost Replace", ifLost(serviceAccountKey, "Replace"), ""},
		{"the request CA with ifLost Replace", ifLost(requestCA(3600), "Replace"), notLost},
		{"the request CA with ifLost Wait", ifLost(requestCA(3600), "Wait"), notLost},
		{"the encryption key with ifLost Replace", ifLost(encryptionKey, "Replace"), notLost},
		{"another ifLost", ifLost(unchanged, "Make"), `spec.ifLost: Unsupported value: "Make"`},
		{"the cluster CA with kubeletCertificates", func(t *testing.T, o *unstructured.Unstructured) {
			clusterCA(t, o)
			set(t, o, "Revoke", "spec", "kubeletCertificates")
		}, requestKubelet},
		{"the internal CAs", internalCAs, ""},
		{"the internal CAs with a grace", func(t *testing.T, o *unstructured.Unstructured) {
			internalCAs(t, o)
			set(t, o, int64(3600), "spec", "gracePeriodSeconds")
		}, keepGrace},
		{"the internal CAs with kubeletCertificates", func(t *testing.T, o *unstructured.Unstructured) {
			internalCAs(t, o)
			set(t, o, "Keep", "spec", "kubeletCertificates")
		}, requestKubelet},
		{"the request CA", requestCA(3600), ""},
		{"the request CA with no grace", requestCA(0), ""},
		{"the request CA with a grace of 30 days", requestCA(2592000), ""},
		{"the request CA with kubeletCertificates Keep", func(t *testing.T, o *unstructured.Unstructured) {
			requestCA(3600)(t, o)
			set(t, o, "Keep", "spec", "kubeletCertificates")
		}, requestKubelet},
		{"the request CA with kubeletCertificates Revoke", func(t *testing.T, o *unstructured.Unstructured) {
			requestCA(3600)(t, o)
			set(t, o, "Revoke", "spec", "kubeletCertificates")
		}, requestKubelet},
		{"the ServiceAccount key with a grace", serviceAccountKey, ""},
		{"the ServiceAccount key with kubeletCertificates", func(t *testing.T, o *unstructured.Unstructured) {
			serviceAccountKey(t, o)
			set(t, o, "Keep", "spec", "kubeletCertificates")
		}, requestKubelet},
		{"the encryption key with a grace", encryptionKey, ""},
		{"the encryption key with kubeletCertificates", func(t *testing.T, o *unstructured.Unstructured) {
			encryptionKey(t, o)
			set(t, o, "Keep", "spec", "kubeletCertificates")
		}, requestKubelet},
		{"a credential in lower case", func(t *testing.T, o *unstructured.Unstructured) {
			set(t, o, "clientca", "spec", "credential")
		}, `spec.credential: Unsupported value: "clientca"`},
		{"no requester", func(t *testing.T, o *unstructured.Unstructured) {
			unstructured.RemoveNestedField(o.Object, "spec", "requestedBy")
		}, "spec.requestedBy: Required value"},
		{"an empty requester", func(t *testing.T, o *unstructured.Unstructured) {
			set(t, o, "", "spec", "requestedBy")
		}, "spec.requestedBy"},
		{"a requester of 512 characters", func(t *testing.T, o *unstructured.Unstructured) {
			set(t, o, strings.Repeat("u", 512), "spec", "requestedBy")
		}, ""},
		{"a requester of 513 characters", func(t *testing.T, o *unstructured.Unstructured) {
			set(t, o, strings.Repeat("u", 513), "spec", "requestedBy")
		}, "spec.requestedBy"},
		{"a grace of -1", func(t *testing.T, o *unstructured.Unstructured) {
			set(t, o, int64(-1), "spec", "gracePeriodSeconds")
		}, "spec.gracePeriodSeconds in body should be greater than or equal to 0"},
		{"a grace of 0", func(t *testing.T, o *unstructured.Unstructured) {
			set(t, o, int64(0), "spec", "gracePeriodSeconds")
		}, ""},
		{"a grace of 30 days", func(t *testing.T, o *unstructured.Unstructured) {
			set(t, o, int64(2592000), "spec", "gracePeriodSeconds")
		}, ""},
		{"a grace of 30 days and a second", func(t *testing.T, o *unstructured.Unstructured) {
			set(t, o, int64(2592001), "spec", "gracePeriodSeconds")
		}, "spec.gracePeriodSeconds in body should be less than or equal to 2592000"},
		{"kubeletCertificates Keep with a grace of 0", func(t *testing.T, o *unstructured.Unstructured) {
			set(t, o, "Keep", "spec", "kubeletCertificates")
			set(t, o, int64(0), "spec", "gracePeriodSeconds")
		}, keepGrace},
		{"kubeletCertificates left out with a grace of 0", func(t *testing.T, o *unstructured.Unstructured) {
			unstructured.RemoveNestedField(o.Object, "spec", "kubeletCertificates")
			set(t, o, int64(0), "spec", "gracePeriodSeconds")
		}, keepGrace},
		{"kubeletCertificates Keep with the grace left out", func(t *testing.T, o *unstructured.Unstructured) {
			set(t, o, "Keep", "spec", "kubeletCertificates")
			noGrace(t, o)
		}, ""},
		{"an empty kubeletCertificates", func(t *testing.T, o *unstructured.Unstructured) {
			set(t, o, "", "spec", "kubeletCertificates")
		}, "spec.kubeletCertificates"},
		{"kubeletCertificates in lower case", func(t *testing.T, o *unstructured.Unstructured) {
			set(t, o, "keep", "spec", "kubeletCertificates")
		}, `spec.kubeletCertificates: Unsupported value: "keep"`},
		{"another kubeletCertificates", func(t *testing.T, o *unstructured.Unstructured) {
			set(t, o, "Cut", "spec", "kubeletCertificates")
		}, `spec.kubeletCertificates: Unsupported value: "Cut"`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			obj := rotation(t, "validation")
			c.mutate(t, obj)
			expect(t, k8s.Create(context.Background(), obj, client.DryRunAll), c.want)
		})
	}
}

func TestCredentialRotationStatus(t *testing.T) {
	needsEnvtest(t)
	ensureNamespaces(t, "team-a")
	obj := storedRotation(t, rotation(t, "status"))
	conditions := func(n int) []any {
		var out []any
		for i := range n {
			out = append(out, map[string]any{"type": fmt.Sprintf("Condition%d", i), "status": "True", "reason": "Reason", "message": "", "lastTransitionTime": "2026-12-09T10:05:00Z"})
		}
		return out
	}
	for _, c := range []struct {
		name   string
		status map[string]any
		want   string
	}{
		{"the times of a rotation under way", map[string]any{
			"conditions":   []any{readyCondition("False", "Prepared")},
			"graceEndTime": "2026-12-16T10:05:00Z",
		}, ""},
		{"a completed rotation", map[string]any{
			"conditions":     []any{readyCondition("True", "Completed")},
			"graceEndTime":   "2026-12-16T10:05:00Z",
			"completionTime": "2026-12-16T10:30:00Z",
		}, ""},
		{"8 conditions", map[string]any{"conditions": conditions(8)}, ""},
		{"9 conditions", map[string]any{"conditions": conditions(9)}, "status.conditions: Too many"},
		{"a time that is no time", map[string]any{"graceEndTime": "tomorrow"}, "status.graceEndTime"},
		{"an empty status", map[string]any{}, "status: Too few: 0: must have at least 1 item"},
	} {
		t.Run(c.name, func(t *testing.T) {
			written := obj.DeepCopy()
			set(t, written, c.status, "status")
			expect(t, k8s.Status().Update(context.Background(), written, client.DryRunAll), c.want)
		})
	}
}

func TestCredentialRotationTransitions(t *testing.T) {
	needsEnvtest(t)
	ensureNamespaces(t, "team-a")
	const (
		kubelet = "kubeletCertificates cannot be set, unset or changed after creation"
		lowered = "gracePeriodSeconds can only be lowered"
		stays   = "ifLost stays Replace once it is"
	)
	kubeletAt := func(value string) func(*testing.T, *unstructured.Unstructured) {
		return func(t *testing.T, o *unstructured.Unstructured) {
			noGrace(t, o)
			if value == "" {
				unstructured.RemoveNestedField(o.Object, "spec", "kubeletCertificates")
				return
			}
			set(t, o, value, "spec", "kubeletCertificates")
		}
	}
	graceAt := func(seconds int64) func(*testing.T, *unstructured.Unstructured) {
		return func(t *testing.T, o *unstructured.Unstructured) { set(t, o, seconds, "spec", "gracePeriodSeconds") }
	}
	cases := []struct {
		name          string
		created, then func(*testing.T, *unstructured.Unstructured)
		want          string
	}{
		{"the control plane changed", nil, func(t *testing.T, o *unstructured.Unstructured) {
			set(t, o, "prod-us", "spec", "controlPlaneRef", "name")
		}, "controlPlaneRef cannot change"},
		{"the requester changed", nil, func(t *testing.T, o *unstructured.Unstructured) {
			set(t, o, "someone-else", "spec", "requestedBy")
		}, "requestedBy cannot change"},
		{"the grace lowered", nil, graceAt(3600), ""},
		{"the grace lowered to 0", nil, graceAt(0), ""},
		{"the grace kept beside a label", nil, func(t *testing.T, o *unstructured.Unstructured) {
			o.SetLabels(map[string]string{"owner": "team-a"})
		}, ""},
		{"the grace raised", nil, graceAt(604801), lowered},
		{"a grace of 25 hours set after it was left out", noGrace, graceAt(90000), ""},
		{"a grace of 25 hours and a second set after it was left out", noGrace, graceAt(90001), lowered},
		{"a grace of more than 25 hours left out", nil, noGrace, ""},
		{"a grace of 30 days set after it was left out with the cluster CA", ifLost(clusterCA, "Replace"), graceAt(2592000), ""},
		{"a grace of 30 days set beside ifLost Replace with the cluster CA", clusterCA, ifLost(graceAt(2592000), "Replace"), ""},
		{"a grace set with the cluster CA without ifLost", clusterCA, graceAt(3600), "gracePeriodSeconds is set with ClusterCA only beside ifLost Replace"},
		{"a grace of less than 30 days left out with the cluster CA", func(t *testing.T, o *unstructured.Unstructured) {
			ifLost(clusterCA, "Replace")(t, o)
			graceAt(2591999)(t, o)
		}, noGrace, lowered},
		{"ifLost set to Replace after it was left out", nil, ifLost(unchanged, "Replace"), ""},
		{"ifLost set to Wait after it was left out", nil, ifLost(unchanged, "Wait"), ""},
		{"ifLost changed from Wait to Replace", ifLost(unchanged, "Wait"), ifLost(unchanged, "Replace"), ""},
		{"ifLost unset from Wait", ifLost(unchanged, "Wait"), ifLost(unchanged, ""), ""},
		{"ifLost changed from Replace to Wait", ifLost(unchanged, "Replace"), ifLost(unchanged, "Wait"), stays},
		{"ifLost unset from Replace", ifLost(unchanged, "Replace"), ifLost(unchanged, ""), stays},
		{"ifLost kept at Replace beside a lowered grace", ifLost(unchanged, "Replace"), graceAt(3600), ""},
		{"ifLost set to Replace with the ServiceAccount key", serviceAccountKey, ifLost(serviceAccountKey, "Replace"), ""},
		{"ifLost set to Replace with the request CA", requestCA(3600), ifLost(requestCA(3600), "Replace"), "ifLost is set only with ClusterCA, InternalCAs, ClientCA or ServiceAccountKey"},
		{"a grace of less than 25 hours left out", graceAt(89999), noGrace, lowered},
		{"a grace of 25 hours and a second set after it was left out with the ServiceAccount key", func(t *testing.T, o *unstructured.Unstructured) {
			serviceAccountKey(t, o)
			noGrace(t, o)
		}, graceAt(90001), lowered},
		{"the grace kept at 0", graceAt(0), graceAt(0), ""},
		{"kubeletCertificates set after it was left out", kubeletAt(""), kubeletAt("Keep"), kubelet},
		{"kubeletCertificates set to Revoke after it was left out", kubeletAt(""), kubeletAt("Revoke"), kubelet},
		{"kubeletCertificates unset from Keep", kubeletAt("Keep"), kubeletAt(""), kubelet},
		{"kubeletCertificates unset from Revoke", kubeletAt("Revoke"), kubeletAt(""), kubelet},
		{"kubeletCertificates changed from Keep", kubeletAt("Keep"), kubeletAt("Revoke"), kubelet},
		{"kubeletCertificates changed from Revoke", kubeletAt("Revoke"), kubeletAt("Keep"), kubelet},
		{"kubeletCertificates left out beside a lowered grace", requestCA(7200), graceAt(3600), ""},
		{"kubeletCertificates left out beside a label", kubeletAt(""), func(t *testing.T, o *unstructured.Unstructured) {
			o.SetLabels(map[string]string{"owner": "team-a"})
		}, ""},
	}
	for i, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			obj := rotation(t, fmt.Sprintf("transition-%d", i))
			if c.created != nil {
				c.created(t, obj)
			}
			storedRotation(t, obj)
			c.then(t, obj)
			expect(t, k8s.Update(context.Background(), obj), c.want)
		})
	}
}

func TestCredentialRotationSpecIsFrozenOnceReadyOrEnded(t *testing.T) {
	needsEnvtest(t)
	ensureNamespaces(t, "team-a")
	const frozen = "spec can no longer change, and Ready says why"
	other := map[string]any{"type": "Other", "status": "True", "reason": lodiav1alpha1.ReasonCompleting, "message": "", "lastTransitionTime": "2026-12-09T10:05:00Z"}
	cases := []struct {
		name       string
		conditions []any
		want       string
	}{
		{"no status", nil, ""},
		{"only another condition, True under a freezing reason", []any{other}, ""},
		{"Preparing", []any{readyCondition("False", lodiav1alpha1.ReasonPreparing)}, ""},
		{"Prepared", []any{readyCondition("False", lodiav1alpha1.ReasonPrepared)}, ""},
		{"Paused", []any{readyCondition("False", lodiav1alpha1.ReasonPaused)}, ""},
		{"WaitingForCertificates", []any{readyCondition("False", lodiav1alpha1.ReasonWaitingForCertificates)}, ""},
		{"RotationInProgress", []any{readyCondition("False", lodiav1alpha1.ReasonRotationInProgress)}, ""},
		{"Unknown", []any{readyCondition("Unknown", lodiav1alpha1.ReasonReconciling)}, ""},
		{"Completed", []any{readyCondition("True", lodiav1alpha1.ReasonCompleted)}, frozen},
		{"True under a reason of no stage", []any{readyCondition("True", "Whatever")}, frozen},
		{"Completing", []any{readyCondition("False", lodiav1alpha1.ReasonCompleting)}, frozen},
		{"ControlPlaneNotFound", []any{readyCondition("False", lodiav1alpha1.ReasonControlPlaneNotFound)}, frozen},
		{"PolicyNotEnforced", []any{readyCondition("False", lodiav1alpha1.ReasonPolicyNotEnforced)}, frozen},
		{"RecordLost", []any{readyCondition("False", lodiav1alpha1.ReasonRecordLost)}, frozen},
		{"RecordLost beside another condition", []any{other, readyCondition("False", lodiav1alpha1.ReasonRecordLost)}, frozen},
	}
	for i, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			obj := storedRotation(t, rotation(t, fmt.Sprintf("frozen-%d", i)), c.conditions...)
			set(t, obj, int64(3600), "spec", "gracePeriodSeconds")
			expect(t, k8s.Update(context.Background(), obj), c.want)
		})
	}
}

func TestAFrozenCredentialRotationTakesWhatChangesNoSpec(t *testing.T) {
	needsEnvtest(t)
	ensureNamespaces(t, "team-a")
	ctx := context.Background()
	obj := storedRotation(t, rotation(t, "record"), readyCondition("True", lodiav1alpha1.ReasonCompleted))
	apply := func(grace int64) error {
		applied := rotation(t, "record")
		set(t, applied, grace, "spec", "gracePeriodSeconds")
		return k8s.Apply(ctx, client.ApplyConfigurationFromUnstructured(applied), client.FieldOwner("gitops"), client.ForceOwnership)
	}

	t.Run("a label", func(t *testing.T) {
		obj.SetLabels(map[string]string{"owner": "team-a"})
		expect(t, k8s.Update(ctx, obj), "")
	})
	t.Run("an annotation", func(t *testing.T) {
		obj.SetAnnotations(map[string]string{lodiav1alpha1.DecidedUIDAnnotation: string(obj.GetUID())})
		expect(t, k8s.Update(ctx, obj), "")
	})
	t.Run("a status", func(t *testing.T) {
		set(t, obj, map[string]any{"conditions": []any{readyCondition("True", lodiav1alpha1.ReasonCompleted)}, "completionTime": "2026-12-16T10:30:00Z"}, "status")
		expect(t, k8s.Status().Update(ctx, obj), "")
	})
	t.Run("an apply that repeats the stored spec", func(t *testing.T) {
		expect(t, apply(604800), "")
	})
	t.Run("an apply that lowers the grace", func(t *testing.T) {
		if err := apply(3600); err == nil || !strings.Contains(err.Error(), "spec can no longer change") {
			t.Fatalf("want the apply refused as a change of a frozen spec, got %v", err)
		}
	})
}

func TestACredentialRotationWhoseStatusIsEmptiedByHandIsNotFrozen(t *testing.T) {
	needsEnvtest(t)
	ensureNamespaces(t, "team-a")
	ctx := context.Background()
	obj := storedRotation(t, rotation(t, "emptied"), readyCondition("True", lodiav1alpha1.ReasonCompleted))
	unstructured.RemoveNestedField(obj.Object, "status")
	if err := k8s.Status().Update(ctx, obj); err != nil {
		t.Fatal(err)
	}
	if _, found, _ := unstructured.NestedFieldNoCopy(obj.Object, "status"); found {
		t.Fatalf("the status is still %v after it was emptied", obj.Object["status"])
	}
	set(t, obj, int64(3600), "spec", "gracePeriodSeconds")
	expect(t, k8s.Update(ctx, obj), "")
	set(t, obj, int64(3601), "spec", "gracePeriodSeconds")
	expect(t, k8s.Update(ctx, obj), "gracePeriodSeconds can only be lowered")
}

func TestACredentialRotationWithAStatusOfNoConditionsIsNotFrozen(t *testing.T) {
	needsEnvtest(t)
	ensureNamespaces(t, "team-a")
	ctx := context.Background()
	obj := storedRotation(t, rotation(t, "started"))
	set(t, obj, map[string]any{"graceEndTime": "2026-12-16T10:05:00Z"}, "status")
	if err := k8s.Status().Update(ctx, obj); err != nil {
		t.Fatal(err)
	}
	set(t, obj, int64(3600), "spec", "gracePeriodSeconds")
	expect(t, k8s.Update(ctx, obj), "")
}

func TestACredentialRotationsCredentialCannotChange(t *testing.T) {
	needsEnvtest(t)
	ensureNamespaces(t, "team-a")
	for _, c := range []struct{ from, to string }{{"ClientCA", "KubeconfigRequestCA"}, {"KubeconfigRequestCA", "ClientCA"}} {
		t.Run(c.from, func(t *testing.T) {
			obj := rotation(t, "credential-"+strings.ToLower(c.from))
			requestCA(0)(t, obj)
			noGrace(t, obj)
			set(t, obj, c.from, "spec", "credential")
			storedRotation(t, obj)
			set(t, obj, c.to, "spec", "credential")
			expect(t, k8s.Update(context.Background(), obj), "credential cannot change")
		})
	}
}
