// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"strings"
	"testing"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/controller/datastore"
)

func classTenant(t *testing.T, ns, name, class string) *datastore.Reconciler {
	t.Helper()
	cp := controlPlane(ns, name, class)
	cp.Spec.Paused = new(true)
	create(t, cp)
	writeGeneration(t, ns, name, 1)
	r := operatorAt(unpaused(k8s), revision)
	mustPass(t, r, ns, name)
	answer(t, ns, name)
	runStatefulSet(t, ns, name, 1)
	setEtcdStatus(t, ns, name)
	mustPass(t, r, ns, name)
	return r
}

func runsClass(t *testing.T, ns, cp, quota, generation string) {
	t.Helper()
	etcd := getEtcd(t, ns, cp)
	if got, recorded := quantity(etcd.Spec.Etcd.Quota), etcd.Annotations[lodiav1alpha1.DatastoreClassGenerationAnnotation]; got != quota || recorded != generation {
		t.Errorf("the Etcd runs quota %s of class generation %s, want %s of generation %s", got, recorded, quota, generation)
	}
	g, err := strconv.ParseInt(generation, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	want := lodiav1alpha1.DatastoreClassStatus{
		Name:                     etcd.Annotations[lodiav1alpha1.DatastoreClassAnnotation],
		DatastoreClassGeneration: lodiav1alpha1.DatastoreClassGeneration{UID: types.UID(etcd.Annotations[lodiav1alpha1.DatastoreClassUIDAnnotation]), Generation: g},
	}
	if status := getControlPlane(t, ns, cp).Status.Datastore; len(status.EtcdServers) == 0 || status.ClassRef == (lodiav1alpha1.DatastoreClassStatus{}) || status.ClassRef != want || want.UID == "" {
		t.Errorf("status.datastore is %+v, want class %+v", status, want)
	}
}

func rollOut(t *testing.T, r *datastore.Reconciler, ns, cp string) {
	t.Helper()
	answer(t, ns, cp)
	mustPass(t, r, ns, cp)
	answer(t, ns, cp)
	setEtcdStatus(t, ns, cp)
	mustPass(t, r, ns, cp)
}

func classAt(t *testing.T, name string, g int64) *lodiav1alpha1.DatastoreClassGeneration {
	t.Helper()
	class := &lodiav1alpha1.DatastoreClass{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Name: name}, class); err != nil {
		t.Fatal(err)
	}
	return &lodiav1alpha1.DatastoreClassGeneration{UID: class.UID, Generation: g}
}

func quota(q string) func(*lodiav1alpha1.DatastoreClass) {
	return func(class *lodiav1alpha1.DatastoreClass) {
		if class.Spec.Etcd == nil {
			class.Spec.Etcd = &lodiav1alpha1.EtcdSettings{}
		}
		class.Spec.Etcd.QuotaBackendBytes = new(resource.MustParse(q))
	}
}

func readyMessage(t *testing.T, ns, cp string) string {
	t.Helper()
	return trueWith(t, ns, cp, lodiav1alpha1.ReasonReady)
}

func trueWith(t *testing.T, ns, cp, reason string) string {
	t.Helper()
	c := meta.FindStatusCondition(getControlPlane(t, ns, cp).Status.Conditions, lodiav1alpha1.ConditionDatastoreReady)
	if c == nil || c.Status != metav1.ConditionTrue || c.Reason != reason {
		t.Fatalf("DatastoreReady is %+v, want True, %s", c, reason)
	}
	return c.Message
}

func TestAClassEditWaitsUntilItsGenerationIsGranted(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name, quota string
		class       func(name, credentialsNamespace string) *lodiav1alpha1.DatastoreClass
	}{
		{"with a backup store", "2Gi", fullClass},
		{"without a backup store", "4Gi", func(name, _ string) *lodiav1alpha1.DatastoreClass { return newClass(name, "Retain") }},
	} {
		t.Run(c.name, func(t *testing.T) {
			ns, credentialsNamespace := namespace(t), namespace(t)
			cp := "waits-" + strings.Fields(c.name)[0]
			create(t, credentials(credentialsNamespace))
			createClass(t, c.class(cp, credentialsNamespace))
			r := classTenant(t, ns, cp, cp)
			runsClass(t, ns, cp, c.quota, "1")
			waits := func(generation string) string {
				return "DatastoreClass " + cp + " generation " + generation + " waits for status.target.datastoreClass"
			}
			if message := readyMessage(t, ns, cp); strings.Contains(message, "waits for") {
				t.Errorf("a new Etcd notes %q", message)
			}

			editClass(t, cp, quota("3Gi"))
			mustPass(t, r, ns, cp)
			runsClass(t, ns, cp, c.quota, "1")
			if message := readyMessage(t, ns, cp); !strings.HasSuffix(message, "; "+waits("2")) {
				t.Errorf("DatastoreReady says %q, want it to end with %q", message, waits("2"))
			}

			writeGeneration(t, ns, cp, 2)
			mustPass(t, r, ns, cp)
			waitEtcd(t, ns, cp, namesGeneration(2))
			runsClass(t, ns, cp, c.quota, "1")

			applyTarget(t, getControlPlane(t, ns, cp), "v1.37.1", revision, classAt(t, cp, 1))
			mustPass(t, r, ns, cp)
			runsClass(t, ns, cp, c.quota, "1")

			editClass(t, cp, quota("1Gi"))
			mustPass(t, r, ns, cp)
			runsClass(t, ns, cp, c.quota, "1")
			if message := readyMessage(t, ns, cp); !strings.HasSuffix(message, "; "+waits("3")) {
				t.Errorf("DatastoreReady says %q, want it to end with %q", message, waits("3"))
			}

			grantClass(t, ns, cp, cp)
			mustPass(t, r, ns, cp)
			rollOut(t, r, ns, cp)
			runsClass(t, ns, cp, "1Gi", "3")
			if message := readyMessage(t, ns, cp); strings.Contains(message, "waits for") {
				t.Errorf("a granted class still notes %q", message)
			}
		})
	}
}

func TestAGrantedClassEditThatEmptiesAnObjectOfTheEtcdRemovesIt(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name, cp string
		edit     func(*lodiav1alpha1.DatastoreClassSpec)
		removed  func(*druidv1alpha1.Etcd) bool
	}{
		{"autoCompactionMode and autoCompactionRetention removed with etcd", "emptied-compaction",
			func(spec *lodiav1alpha1.DatastoreClassSpec) { spec.Etcd = nil },
			func(etcd *druidv1alpha1.Etcd) bool { return etcd.Spec.Common == druidv1alpha1.SharedConfig{} }},
		{"resources emptied", "emptied-resources",
			func(spec *lodiav1alpha1.DatastoreClassSpec) { spec.Etcd.Resources = &lodiav1alpha1.Resources{} },
			func(etcd *druidv1alpha1.Etcd) bool { return etcd.Spec.Etcd.Resources == nil }},
	} {
		t.Run(c.name, func(t *testing.T) {
			ns := namespace(t)
			class := newClass(c.cp, "Retain")
			class.Spec.Etcd = &lodiav1alpha1.EtcdSettings{
				AutoCompactionMode: "revision", AutoCompactionRetention: "1000",
				Resources: &lodiav1alpha1.Resources{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("30m")}},
			}
			createClass(t, class)
			r := withoutEtcdDefaults(classTenant(t, ns, c.cp, c.cp))
			if etcd := getEtcd(t, ns, c.cp); c.removed(etcd) {
				t.Fatalf("the Etcd of the class's first generation lacks the field: %+v", etcd.Spec)
			}

			editClass(t, c.cp, func(class *lodiav1alpha1.DatastoreClass) { c.edit(&class.Spec) })
			grantClass(t, ns, c.cp, c.cp)
			mustPass(t, r, ns, c.cp)
			rollOut(t, r, ns, c.cp)
			runsClass(t, ns, c.cp, "4Gi", "2")
			readyMessage(t, ns, c.cp)
			if etcd := getEtcd(t, ns, c.cp); !c.removed(etcd) {
				t.Errorf("the Etcd of the granted edit keeps the field: %+v", etcd.Spec)
			}
		})
	}
}

func withoutEtcdDefaults(r *datastore.Reconciler) *datastore.Reconciler {
	r.Resources = maps.Clone(defaultResources)
	r.Resources[contract.EtcdResources] = lodiav1alpha1.Resources{}
	return r
}

func withoutManagedFields(c client.WithWatch) client.WithWatch {
	return interceptor.NewClient(c, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if err := c.Get(ctx, key, obj, opts...); err != nil {
				return err
			}
			obj.SetManagedFields(nil)
			return nil
		},
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if err := c.List(ctx, list, opts...); err != nil {
				return err
			}
			return meta.EachListItem(list, func(obj runtime.Object) error {
				obj.(client.Object).SetManagedFields(nil)
				return nil
			})
		},
	})
}

func TestAnObjectTheClassEmptiesWhileAnotherManagerHoldsItNamesThatManager(t *testing.T) {
	t.Parallel()
	compaction := func(class *lodiav1alpha1.DatastoreClass) {
		class.Spec.Etcd = &lodiav1alpha1.EtcdSettings{AutoCompactionMode: "revision", AutoCompactionRetention: "1000"}
	}
	noCompaction := func(class *lodiav1alpha1.DatastoreClass) { class.Spec.Etcd = nil }
	cpu := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("30m")}
	for _, c := range []struct {
		cp, field, manager string
		update, other      bool
		fill, empty        func(*lodiav1alpha1.DatastoreClass)
	}{
		{"held-compaction", "spec.sharedConfig", "kubectl", false, false, compaction, noCompaction},
		{"patched-compaction", "spec.sharedConfig", "kubectl-patch", true, false, compaction, noCompaction},
		{"held-compaction-and-more", "spec.sharedConfig", "kubectl", false, true, compaction, noCompaction},
		{"held-resources", "spec.etcd.resources", "kubectl", false, false,
			func(class *lodiav1alpha1.DatastoreClass) {
				class.Spec.Etcd = &lodiav1alpha1.EtcdSettings{Resources: &lodiav1alpha1.Resources{Requests: cpu}}
			},
			func(class *lodiav1alpha1.DatastoreClass) { class.Spec.Etcd.Resources = &lodiav1alpha1.Resources{} }},
		{"held-requests", "spec.etcd.resources.requests", "kubectl", false, false,
			func(class *lodiav1alpha1.DatastoreClass) {
				class.Spec.Etcd = &lodiav1alpha1.EtcdSettings{Resources: &lodiav1alpha1.Resources{Requests: cpu, Limits: cpu}}
			},
			func(class *lodiav1alpha1.DatastoreClass) { class.Spec.Etcd.Resources.Requests = nil }},
		{"held-placement", "spec.schedulingConstraints", "kubectl", false, false,
			func(class *lodiav1alpha1.DatastoreClass) {
				class.Spec.Placement = &lodiav1alpha1.Placement{Tolerations: []lodiav1alpha1.Toleration{{Key: "control-planes", Operator: corev1.TolerationOpExists}}}
			},
			func(class *lodiav1alpha1.DatastoreClass) { class.Spec.Placement = nil }},
	} {
		t.Run(c.cp, func(t *testing.T) {
			t.Parallel()
			ns := namespace(t)
			createClass(t, newClass(c.cp, "Retain"))
			classTenant(t, ns, c.cp, c.cp)
			stripped := withoutManagedFields(unpaused(k8s))
			r := withoutEtcdDefaults(operatorAt(stripped, revision))
			names := strings.Split(c.field, ".")
			spec := map[string]any{}
			inner := spec
			for _, name := range names[1:] {
				inner[name] = map[string]any{}
				inner = inner[name].(map[string]any)
			}
			apply := func(spec map[string]any) {
				t.Helper()
				applied := &unstructured.Unstructured{Object: map[string]any{
					"apiVersion": druidv1alpha1.SchemeGroupVersion.String(),
					"kind":       "Etcd",
					"metadata":   map[string]any{"name": c.cp + "-etcd", "namespace": ns},
				}}
				if spec != nil {
					applied.Object["spec"] = spec
				}
				if err := k8s.Apply(t.Context(), client.ApplyConfigurationFromUnstructured(applied), client.FieldOwner(c.manager)); err != nil {
					t.Fatal(err)
				}
			}
			patch := func(patchType types.PatchType, patch string) {
				t.Helper()
				if err := k8s.Patch(t.Context(), getEtcd(t, ns, c.cp), client.RawPatch(patchType, []byte(patch)), client.FieldOwner(c.manager)); err != nil {
					t.Fatal(err)
				}
			}
			if c.update {
				held, err := json.Marshal(map[string]any{"spec": spec})
				if err != nil {
					t.Fatal(err)
				}
				patch(types.MergePatchType, string(held))
			} else {
				apply(spec)
			}
			editClass(t, c.cp, c.fill)
			grantClass(t, ns, c.cp, c.cp)
			mustPass(t, r, ns, c.cp)
			rollOut(t, r, ns, c.cp)

			editClass(t, c.cp, c.empty)
			grantClass(t, ns, c.cp, c.cp)
			if c.other {
				r = withoutEtcdDefaults(operatorAt(interceptor.NewClient(stripped, interceptor.Funcs{
					Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
						err := c.Apply(ctx, obj, opts...)
						if refused := (&apierrors.StatusError{}); errors.As(err, &refused) && refused.ErrStatus.Details != nil {
							refused.ErrStatus.Details.Causes = append(refused.ErrStatus.Details.Causes, metav1.StatusCause{Type: metav1.CauseTypeFieldValueInvalid, Field: "spec.etcd.defragmentationSchedule", Message: "does not match"})
						}
						return err
					},
				}), revision))
			}
			_, err := passOf(t, r, ns, c.cp)
			if err == nil {
				etcd := &unstructured.Unstructured{}
				etcd.SetGroupVersionKind(druidv1alpha1.SchemeGroupVersion.WithKind("Etcd"))
				if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: c.cp + "-etcd"}, etcd); err != nil {
					t.Fatal(err)
				}
				if kept, found, _ := unstructured.NestedMap(etcd.Object, names...); found && len(kept) == 0 {
					t.Skipf("this API server keeps %s as an empty object", c.field)
				}
			}
			if !apierrors.IsInvalid(err) {
				t.Fatalf("the pass that empties %s held by another manager returned %v, want the API server's refusal", c.field, err)
			}
			remove := `[{"op":"remove","path":"/` + strings.Join(names, "/") + `"}]`
			want := c.field + ", which the apply of field manager " + c.manager + " holds until " + c.manager + " applies without it"
			if c.update {
				want = c.field + ", which the update of field manager " + c.manager + " holds until the JSON patch " + remove + " removes it"
			}
			if c.other {
				want += "; the API server leaves an object emptied while another manager holds it null, or empty without the fields it requires, and the Etcd's schema refuses either; the rest of the refusal is in Lodia's log"
			}
			ready := meta.FindStatusCondition(getControlPlane(t, ns, c.cp).Status.Conditions, lodiav1alpha1.ConditionDatastoreReady)
			if ready == nil || ready.Reason != lodiav1alpha1.ReasonRefused || !strings.Contains(ready.Message, want) || strings.Count(ready.Message, "Lodia's log") != strings.Count(want, "Lodia's log") {
				t.Fatalf("DatastoreReady is %+v, want Refused naming %q", ready, want)
			}

			if c.update {
				patch(types.JSONPatchType, remove)
			} else {
				apply(nil)
			}
			mustPass(t, r, ns, c.cp)
			if message := readyMessage(t, ns, c.cp); strings.Contains(message, c.manager) {
				t.Errorf("once the manager released %s DatastoreReady says %q", c.field, message)
			}
		})
	}
}

func TestAStoreTheClassDropsWhileAnotherManagerHoldsItNamesThatManager(t *testing.T) {
	t.Parallel()
	const cp = "held-store"
	ns, credentialsNamespace := namespace(t), namespace(t)
	create(t, credentials(credentialsNamespace))
	createClass(t, fullClass(cp, credentialsNamespace))
	classTenant(t, ns, cp, cp)
	r := operatorAt(withoutManagedFields(unpaused(k8s)), revision)
	apply := func(spec map[string]any) {
		t.Helper()
		applied := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": druidv1alpha1.SchemeGroupVersion.String(),
			"kind":       "Etcd",
			"metadata":   map[string]any{"name": cp + "-etcd", "namespace": ns},
		}}
		if spec != nil {
			applied.Object["spec"] = spec
		}
		if err := k8s.Apply(t.Context(), client.ApplyConfigurationFromUnstructured(applied), client.FieldOwner("kubectl")); err != nil {
			t.Fatal(err)
		}
	}
	apply(map[string]any{"backup": map[string]any{"store": map[string]any{}}})

	editClass(t, cp, func(class *lodiav1alpha1.DatastoreClass) { class.Spec.Backup = lodiav1alpha1.EtcdBackup{} })
	grantClass(t, ns, cp, cp)
	if _, err := passOf(t, r, ns, cp); !apierrors.IsInvalid(err) {
		t.Fatalf("the pass that drops a store another manager holds returned %v, want the API server's refusal", err)
	}
	want := "the apply empties spec.backup.store, which the apply of field manager kubectl holds until kubectl applies without it; "
	ready := meta.FindStatusCondition(getControlPlane(t, ns, cp).Status.Conditions, lodiav1alpha1.ConditionDatastoreReady)
	if ready == nil || ready.Reason != lodiav1alpha1.ReasonRefused || !strings.Contains(ready.Message, want) || strings.Contains(ready.Message, "Lodia's log") {
		t.Fatalf("DatastoreReady is %+v, want Refused naming %q", ready, want)
	}

	apply(nil)
	mustPass(t, r, ns, cp)
	if message := readyMessage(t, ns, cp); strings.Contains(message, "kubectl") {
		t.Errorf("once kubectl released the store DatastoreReady says %q", message)
	}
	if store := getEtcd(t, ns, cp).Spec.Backup.Store; store != nil {
		t.Errorf("the Etcd keeps the store %+v", store)
	}
}

func classOf(name, quotaBytes string) *lodiav1alpha1.DatastoreClass {
	class := newClass(name, "Retain")
	quota(quotaBytes)(class)
	return class
}

func deleteClass(t *testing.T, name string) {
	t.Helper()
	if err := k8s.Delete(t.Context(), newClass(name, "Retain")); err != nil {
		t.Fatal(err)
	}
}

func recordsUID(t *testing.T, ns, cp string, class *lodiav1alpha1.DatastoreClass) {
	t.Helper()
	if got := getEtcd(t, ns, cp).Annotations[lodiav1alpha1.DatastoreClassUIDAnnotation]; got != string(class.UID) {
		t.Errorf("the Etcd records class UID %s, want %s", got, class.UID)
	}
}

func TestAClassCreatedAgainUnderItsNameWaitsForItsGrant(t *testing.T) {
	t.Parallel()
	t.Run("at the generation granted to the class it replaces", func(t *testing.T) {
		ns := namespace(t)
		const cp = "again-same"
		replaced := classOf(cp, "2Gi")
		createClass(t, replaced)
		r := classTenant(t, ns, cp, cp)
		grantClass(t, ns, cp, cp)
		deleteClass(t, cp)
		mustPass(t, r, ns, cp)
		runsClass(t, ns, cp, "2Gi", "1")

		again := classOf(cp, "3Gi")
		createClass(t, again)
		mustPass(t, r, ns, cp)
		runsClass(t, ns, cp, "2Gi", "1")
		recordsUID(t, ns, cp, replaced)
		if want := "; DatastoreClass " + cp + " generation 1 of UID " + string(again.UID) + " waits for status.target.datastoreClass"; !strings.HasSuffix(readyMessage(t, ns, cp), want) {
			t.Errorf("DatastoreReady says %q, want it to end with %q", readyMessage(t, ns, cp), want)
		}

		grantClass(t, ns, cp, cp)
		mustPass(t, r, ns, cp)
		recordsUID(t, ns, cp, again)
		if got := getControlPlane(t, ns, cp).Status.Datastore.ClassRef; got == (lodiav1alpha1.DatastoreClassStatus{}) || got.UID != replaced.UID {
			t.Errorf("while the class created again rolls status.datastore.classRef is %+v, want UID %s kept", got, replaced.UID)
		}
		rollOut(t, r, ns, cp)
		runsClass(t, ns, cp, "3Gi", "1")
		recordsUID(t, ns, cp, again)
	})
	t.Run("reaching the generation granted to the class it replaces", func(t *testing.T) {
		ns := namespace(t)
		const cp = "again-reaches"
		replaced := classOf(cp, "2Gi")
		createClass(t, replaced)
		r := classTenant(t, ns, cp, cp)
		editClass(t, cp, quota("1Gi"))
		grantClass(t, ns, cp, cp)
		mustPass(t, r, ns, cp)
		rollOut(t, r, ns, cp)
		runsClass(t, ns, cp, "1Gi", "2")

		deleteClass(t, cp)
		createClass(t, classOf(cp, "3Gi"))
		mustPass(t, r, ns, cp)
		runsClass(t, ns, cp, "1Gi", "2")

		editClass(t, cp, quota("4Gi"))
		mustPass(t, r, ns, cp)
		runsClass(t, ns, cp, "1Gi", "2")
		recordsUID(t, ns, cp, replaced)
	})
}

func TestANewEtcdTakesTheClassAsItIs(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "as-it-is"
	createClass(t, newClass(cp, "Retain"))
	editClass(t, cp, func(class *lodiav1alpha1.DatastoreClass) {
		class.Spec.Etcd = &lodiav1alpha1.EtcdSettings{QuotaBackendBytes: new(resource.MustParse("3Gi"))}
	})
	r := classTenant(t, ns, cp, cp)
	runsClass(t, ns, cp, "3Gi", "2")

	editClass(t, cp, func(class *lodiav1alpha1.DatastoreClass) {
		class.Spec.Etcd = &lodiav1alpha1.EtcdSettings{QuotaBackendBytes: new(resource.MustParse("1Gi"))}
	})
	mustPass(t, r, ns, cp)
	runsClass(t, ns, cp, "3Gi", "2")

	if err := k8s.Delete(t.Context(), getEtcd(t, ns, cp)); err != nil {
		t.Fatal(err)
	}
	mustPass(t, r, ns, cp)
	rollOut(t, r, ns, cp)
	runsClass(t, ns, cp, "1Gi", "3")
}

func TestAStoreMoveThatWaitsForItsGenerationKeepsTheCopyOfTheStoreTheEtcdNames(t *testing.T) {
	t.Parallel()
	ns, credentialsNamespace := namespace(t), namespace(t)
	const cp = "waits-store"
	create(t, credentials(credentialsNamespace))
	createClass(t, fullClass(cp, credentialsNamespace))
	r := classTenant(t, ns, cp, cp)
	copied := func(t *testing.T, bucket, accessKeyID, region string) {
		t.Helper()
		if got := getEtcd(t, ns, cp).Spec.Backup.Store.Container; *got != bucket {
			t.Errorf("the Etcd is on bucket %s, want %s", *got, bucket)
		}
		if secret := getCopy(t, ns, cp); string(secret.Data["accessKeyID"]) != accessKeyID || string(secret.Data["region"]) != region {
			t.Errorf("%s holds accessKeyID %s and region %s, want %s and %s", secret.Name, secret.Data["accessKeyID"], secret.Data["region"], accessKeyID, region)
		}
	}

	create(t, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "s3-rotated", Namespace: credentialsNamespace}, Data: map[string][]byte{"accessKeyID": []byte("rotated-access")}})
	editClass(t, cp, func(class *lodiav1alpha1.DatastoreClass) {
		class.Spec.Backup.Store.SecretRef.Name, class.Spec.Backup.Store.Region = "s3-rotated", "eu-west-1"
	})
	mustPass(t, r, ns, cp)
	copied(t, "lodia-backups", "rotated-access", "eu-west-1")

	create(t, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "s3-other", Namespace: credentialsNamespace}, Data: map[string][]byte{"accessKeyID": []byte("other-access")}})
	editClass(t, cp, func(class *lodiav1alpha1.DatastoreClass) {
		class.Spec.Backup.Store.Bucket, class.Spec.Backup.Store.SecretRef.Name = "other-bucket", "s3-other"
	})
	mustPass(t, r, ns, cp)
	copied(t, "lodia-backups", "rotated-access", "eu-west-1")

	grantClass(t, ns, cp, cp)
	mustPass(t, r, ns, cp)
	copied(t, "other-bucket", "other-access", "eu-west-1")
}

func TestAClassHeldForItsCredentialsAlsoNotesItsWait(t *testing.T) {
	t.Parallel()
	ns, credentialsNamespace := namespace(t), namespace(t)
	const cp = "waits-held"
	create(t, credentials(credentialsNamespace))
	createClass(t, fullClass(cp, credentialsNamespace))
	r := classTenant(t, ns, cp, cp)
	if err := k8s.Delete(t.Context(), credentials(credentialsNamespace)); err != nil {
		t.Fatal(err)
	}
	editClass(t, cp, func(class *lodiav1alpha1.DatastoreClass) {
		class.Spec.Etcd.QuotaBackendBytes = new(resource.MustParse("3Gi"))
	})
	mustPass(t, r, ns, cp)
	want := "; DatastoreClass " + cp + " generation 2 waits for status.target.datastoreClass; DatastoreClass " + cp + " is held: its credentials Secret " + credentialsNamespace + "/s3 is missing"
	if message := trueWith(t, ns, cp, lodiav1alpha1.ReasonSecretNotFound); !strings.HasSuffix(message, want) {
		t.Errorf("DatastoreReady says %q, want it to end with %q", message, want)
	}
	grantClass(t, ns, cp, cp)
	mustPass(t, r, ns, cp)
	runsClass(t, ns, cp, "2Gi", "1")
}

func TestAHeldPassGivesTheCredentialsHoldItsReason(t *testing.T) {
	t.Parallel()
	ns, credentialsNamespace := namespace(t), namespace(t)
	const cp = "held-reason"
	create(t, credentials(credentialsNamespace))
	createClass(t, fullClass(cp, credentialsNamespace))
	heldTenant(t, ns, cp, cp, nil)
	if err := k8s.Delete(t.Context(), credentials(credentialsNamespace)); err != nil {
		t.Fatal(err)
	}
	mustPass(t, operatorAt(unpaused(k8s), revision), ns, cp)
	want := "; DatastoreClass " + cp + " is held: its credentials Secret " + credentialsNamespace + "/s3 is missing"
	if message := trueWith(t, ns, cp, lodiav1alpha1.ReasonSecretNotFound); !strings.HasSuffix(message, want) {
		t.Errorf("under the operator hold DatastoreReady says %q, want it to end with %q", message, want)
	}
}

func TestTheClassIsReportedOnceEtcdDruidRolledItOut(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "reported-class"
	createClass(t, newClass(cp, "Retain"))
	r := classTenant(t, ns, cp, cp)
	editClass(t, cp, quota("3Gi"))
	grantClass(t, ns, cp, cp)
	keeps := func(t *testing.T, r *datastore.Reconciler) {
		t.Helper()
		mustPass(t, r, ns, cp)
		if got := getControlPlane(t, ns, cp).Status.Datastore.ClassRef; got == (lodiav1alpha1.DatastoreClassStatus{}) || got.Generation != 1 {
			t.Errorf("status.datastore.classRef is %+v, want generation 1 kept", got)
		}
	}

	t.Run("etcd-druid's annotation is there", func(t *testing.T) {
		keeps(t, r)
		etcd := getEtcd(t, ns, cp)
		if err := requestedAs(fmt.Sprintf("%d/%s", etcd.Generation, revision), true)(etcd); err != nil || etcd.Annotations[lodiav1alpha1.DatastoreClassGenerationAnnotation] != "2" {
			t.Fatalf("the grant's pass left the Etcd at class generation %s: %v", etcd.Annotations[lodiav1alpha1.DatastoreClassGenerationAnnotation], err)
		}
		keeps(t, r)
	})
	t.Run("the cache holds another report", func(t *testing.T) {
		other := interceptor.NewClient(unpaused(k8s), interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if err := c.Get(ctx, key, obj, opts...); err != nil {
					return err
				}
				if plane, ok := obj.(*lodiav1alpha1.ControlPlane); ok && len(plane.Status.Datastore.EtcdServers) > 0 {
					plane.Status.Datastore.ClassRef = lodiav1alpha1.DatastoreClassStatus{}
				}
				return nil
			},
		})
		keeps(t, operatorAt(other, revision))
	})
	answer(t, ns, cp)
	t.Run("etcd-druid has not observed the generation", func(t *testing.T) {
		keeps(t, r)
	})
	setEtcdStatus(t, ns, cp)
	t.Run("a member is not updated", func(t *testing.T) {
		setStatefulSetStatus(t, ns, cp, func(s *appsv1.StatefulSetStatus) { s.UpdatedReplicas = 0 })
		keeps(t, r)
	})
	setStatefulSetStatus(t, ns, cp, nil)
	mustPass(t, r, ns, cp)
	runsClass(t, ns, cp, "3Gi", "2")
}

func unrolledTenant(t *testing.T, ns, name string) *datastore.Reconciler {
	t.Helper()
	cp := controlPlane(ns, name, name)
	cp.Spec.Paused = new(true)
	create(t, cp)
	writeGeneration(t, ns, name, 1)
	r := operatorAt(unpaused(k8s), revision)
	mustPass(t, r, ns, name)
	answer(t, ns, name)
	runStatefulSet(t, ns, name, 1)
	setStatefulSetStatus(t, ns, name, func(s *appsv1.StatefulSetStatus) { s.AvailableReplicas, s.ReadyReplicas = 0, 0 })
	setEtcdStatus(t, ns, name)
	mustPass(t, r, ns, name)
	return r
}

func TestAnEtcdThatNeverRolledOutReportsTheClassItWasAppliedWith(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "never-rolled"
	createClass(t, newClass(cp, "Retain"))
	r := unrolledTenant(t, ns, cp)
	runsClass(t, ns, cp, "4Gi", "1")
	if got := reportedRevision(t, ns, cp); got != "" {
		t.Errorf("an Etcd that never rolled out reports operator revision %q", got)
	}

	editClass(t, cp, quota("3Gi"))
	mustPass(t, r, ns, cp)
	runsClass(t, ns, cp, "4Gi", "1")
	if want := "; DatastoreClass " + cp + " generation 2 waits for status.target.datastoreClass"; !strings.HasSuffix(readyMessage(t, ns, cp), want) {
		t.Errorf("DatastoreReady says %q, want it to end with %q", readyMessage(t, ns, cp), want)
	}

	grantClass(t, ns, cp, cp)
	mustPass(t, r, ns, cp)
	runsClass(t, ns, cp, "3Gi", "2")
}

func TestARefusedRequestReportsTheClassOfAnEtcdThatNeverRolledOut(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "refused-unrolled"
	createClass(t, newClass(cp, "Retain"))
	plane := controlPlane(ns, cp, cp)
	plane.Spec.Paused = new(true)
	create(t, plane)
	writeGeneration(t, ns, cp, 1)
	refusing, refused := refusingRequests(cp)
	if _, err := passOf(t, operatorAt(refusing, revision), ns, cp); !errors.Is(err, refused) {
		t.Fatalf("a pass whose request the API server refuses returned %v, want the refusal", err)
	}
	runsClass(t, ns, cp, "4Gi", "1")
}

func reportedClass(t *testing.T, ns, cp string) int64 {
	t.Helper()
	status := getControlPlane(t, ns, cp).Status.Datastore
	if len(status.EtcdServers) == 0 || status.ClassRef == (lodiav1alpha1.DatastoreClassStatus{}) {
		t.Fatalf("status.datastore is %+v, want a class", status)
	}
	return status.ClassRef.Generation
}

func TestAClassReportNeverMovesBackwardsAcrossARoll(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "report-forward"
	createClass(t, newClass(cp, "Retain"))
	r := unrolledTenant(t, ns, cp)
	before := getEtcd(t, ns, cp)
	editClass(t, cp, quota("3Gi"))
	grantClass(t, ns, cp, cp)
	mustPass(t, r, ns, cp)
	runsClass(t, ns, cp, "3Gi", "2")

	refused := apierrors.NewInvalid(schema.GroupKind{Group: druidv1alpha1.SchemeGroupVersion.Group, Kind: "Etcd"}, cp+"-etcd", field.ErrorList{field.Forbidden(field.NewPath("spec"), "refused by a policy")})
	stale := interceptor.NewClient(unpaused(k8s), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if etcd, ok := obj.(*druidv1alpha1.Etcd); ok {
				before.DeepCopyInto(etcd)
				return nil
			}
			return c.Get(ctx, key, obj, opts...)
		},
		Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
			if u, ok := obj.(interface{ GetKind() string }); ok && u.GetKind() == "Etcd" {
				return refused
			}
			return c.Apply(ctx, obj, opts...)
		},
	})
	if _, err := passOf(t, operatorAt(stale, revision), ns, cp); !errors.Is(err, refused) {
		t.Fatalf("a pass whose apply the API server refuses returned %v, want the refusal", err)
	}
	if got := reportedClass(t, ns, cp); got != 2 {
		t.Errorf("a pass on a cache that holds the Etcd before the grant reports class generation %d, want 2 kept", got)
	}

	answer(t, ns, cp)
	setEtcdStatus(t, ns, cp)
	setStatefulSetStatus(t, ns, cp, nil)
	mustPass(t, r, ns, cp)
	runsClass(t, ns, cp, "3Gi", "2")
	if got := reportedRevision(t, ns, cp); got != revision {
		t.Fatalf("status.datastore.operatorRevision is %q once the Etcd rolled out, want %s", got, revision)
	}

	editClass(t, cp, quota("1Gi"))
	grantClass(t, ns, cp, cp)
	mustPass(t, r, ns, cp)
	if etcd := getEtcd(t, ns, cp); etcd.Annotations[lodiav1alpha1.DatastoreClassGenerationAnnotation] != "3" {
		t.Fatalf("the grant's pass left the Etcd at class generation %s", etcd.Annotations[lodiav1alpha1.DatastoreClassGenerationAnnotation])
	}
	if got := reportedClass(t, ns, cp); got != 2 {
		t.Errorf("while generation 3 rolls status.datastore.classRef is at generation %d, want 2", got)
	}
	setStatefulSetStatus(t, ns, cp, func(s *appsv1.StatefulSetStatus) { s.UpdatedReplicas = 0 })
	rollOut(t, r, ns, cp)
	if got := reportedClass(t, ns, cp); got != 2 {
		t.Errorf("while a member is not updated status.datastore.classRef is at generation %d, want 2", got)
	}
	setStatefulSetStatus(t, ns, cp, nil)
	mustPass(t, r, ns, cp)
	runsClass(t, ns, cp, "1Gi", "3")
}

func TestADeletingPassKeepsTheClassReported(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "deleting-unrolled"
	createClass(t, newClass(cp, "Retain"))
	r := unrolledTenant(t, ns, cp)
	if err := k8s.Patch(t.Context(), getEtcd(t, ns, cp), client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"annotations":{"`+lodiav1alpha1.DatastoreClassGenerationAnnotation+`":"7"}}}`)), client.FieldOwner("kubectl-annotate")); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Delete(t.Context(), getControlPlane(t, ns, cp)); err != nil {
		t.Fatal(err)
	}
	mustPass(t, r, ns, cp)
	if got := reportedClass(t, ns, cp); got != 1 {
		t.Errorf("a deleting pass reports class generation %d, the Etcd's annotation, want 1 kept", got)
	}
}

func defaultClass(name string) *lodiav1alpha1.DatastoreClass {
	class := newClass(name, "Retain")
	class.Annotations = map[string]string{lodiav1alpha1.DefaultClassAnnotation: "true"}
	return class
}

func recreateEtcd(t *testing.T, r *datastore.Reconciler, ns, cp string) *druidv1alpha1.Etcd {
	t.Helper()
	predecessor := getEtcd(t, ns, cp)
	if err := k8s.Delete(t.Context(), predecessor); err != nil {
		t.Fatal(err)
	}
	setStatefulSetStatus(t, ns, cp, func(s *appsv1.StatefulSetStatus) { s.AvailableReplicas, s.ReadyReplicas = 0, 0 })
	mustPass(t, r, ns, cp)
	return predecessor
}

func TestAnEtcdCreatedAgainFromAnotherClassReportsItsOwnClass(t *testing.T) {
	ns := namespace(t)
	const cp = "recreated-other"
	first, second := defaultClass(cp+"-a"), defaultClass(cp+"-b")
	createClass(t, first)
	r := classTenant(t, ns, cp, "")
	grantClass(t, ns, cp, first.Name)
	mustPass(t, r, ns, cp)
	runsClass(t, ns, cp, "4Gi", "1")

	editClass(t, first.Name, func(class *lodiav1alpha1.DatastoreClass) {
		delete(class.Annotations, lodiav1alpha1.DefaultClassAnnotation)
	})
	createClass(t, second)
	predecessor := recreateEtcd(t, r, ns, cp)
	if got := getEtcd(t, ns, cp).Annotations[lodiav1alpha1.DatastoreClassAnnotation]; got != second.Name {
		t.Fatalf("the Etcd created again records class %s, want the default %s", got, second.Name)
	}
	runsClass(t, ns, cp, "4Gi", "1")
	if got := reportedRevision(t, ns, cp); got != revision {
		t.Errorf("the Etcd created again reports operator revision %q, want its predecessor's %s", got, revision)
	}

	refused := apierrors.NewInvalid(schema.GroupKind{Group: druidv1alpha1.SchemeGroupVersion.Group, Kind: "Etcd"}, cp+"-etcd", field.ErrorList{field.Forbidden(field.NewPath("spec"), "refused by a policy")})
	stale := interceptor.NewClient(unpaused(k8s), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if etcd, ok := obj.(*druidv1alpha1.Etcd); ok {
				predecessor.DeepCopyInto(etcd)
				return nil
			}
			return c.Get(ctx, key, obj, opts...)
		},
		Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
			if u, ok := obj.(interface{ GetKind() string }); ok && u.GetKind() == "Etcd" {
				return refused
			}
			return c.Apply(ctx, obj, opts...)
		},
	})
	if _, err := passOf(t, operatorAt(stale, revision), ns, cp); !errors.Is(err, refused) {
		t.Fatalf("a pass whose apply the API server refuses returned %v, want the refusal", err)
	}
	if got := getControlPlane(t, ns, cp).Status.Datastore.ClassRef; got == (lodiav1alpha1.DatastoreClassStatus{}) || got.Name != second.Name {
		t.Errorf("a refused pass on a cache that holds the Etcd's predecessor reports class %+v, want %s kept", got, second.Name)
	}

	answer(t, ns, cp)
	mustPass(t, r, ns, cp)
	editClass(t, second.Name, quota("3Gi"))
	mustPass(t, r, ns, cp)
	runsClass(t, ns, cp, "4Gi", "1")
	if c, want := meta.FindStatusCondition(getControlPlane(t, ns, cp).Status.Conditions, lodiav1alpha1.ConditionDatastoreReady), "; DatastoreClass "+second.Name+" generation 2 waits for status.target.datastoreClass"; c == nil || !strings.HasSuffix(c.Message, want) {
		t.Errorf("DatastoreReady is %+v, want its message to end with %q", c, want)
	}

	grantClass(t, ns, cp, second.Name)
	mustPass(t, r, ns, cp)
	if got := reportedClass(t, ns, cp); got != 1 {
		t.Errorf("while generation 2 of %s rolls status.datastore.classRef is at generation %d, want 1", second.Name, got)
	}
	answer(t, ns, cp)
	setEtcdStatus(t, ns, cp)
	setStatefulSetStatus(t, ns, cp, nil)
	mustPass(t, r, ns, cp)
	runsClass(t, ns, cp, "3Gi", "2")
}

func TestAnEtcdCreatedAgainOverAReportOfNoClassReportsItsClass(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "recreated-unreported"
	createClass(t, newClass(cp, "Retain"))
	r := classTenant(t, ns, cp, cp)
	if err := k8s.Patch(t.Context(), getEtcd(t, ns, cp), client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"annotations":{"`+lodiav1alpha1.DatastoreClassUIDAnnotation+`":null}}}`)), client.FieldOwner("kubectl-annotate")); err != nil {
		t.Fatal(err)
	}
	mustPass(t, r, ns, cp)
	if status := getControlPlane(t, ns, cp).Status.Datastore; len(status.EtcdServers) == 0 || status.ClassRef != (lodiav1alpha1.DatastoreClassStatus{}) || status.OperatorRevision != revision {
		t.Fatalf("an Etcd that rolled out without its class UID reports status.datastore %+v, want no class and operator revision %s", status, revision)
	}

	recreateEtcd(t, r, ns, cp)
	runsClass(t, ns, cp, "4Gi", "1")
	if got := reportedRevision(t, ns, cp); got != revision {
		t.Errorf("the Etcd created again reports operator revision %q, want its predecessor's %s", got, revision)
	}
}

func TestAPassThatKeepsTheClassFromAStaleCacheWritesNoOlderClassBack(t *testing.T) {
	t.Parallel()
	for i, row := range []struct {
		name string
		keep func(t *testing.T, class, credentialsNamespace string)
	}{
		{"its edit waits for the grant", func(t *testing.T, class, _ string) { editClass(t, class, quota("1Gi")) }},
		{"it is held for its credentials", func(t *testing.T, _, credentialsNamespace string) {
			if err := k8s.Delete(t.Context(), credentials(credentialsNamespace)); err != nil {
				t.Fatal(err)
			}
		}},
		{"it is gone", func(t *testing.T, class, _ string) { deleteClass(t, class) }},
	} {
		t.Run(row.name, func(t *testing.T) {
			ns, credentialsNamespace := namespace(t), namespace(t)
			cp := fmt.Sprintf("stale-keep-%d", i)
			create(t, credentials(credentialsNamespace))
			createClass(t, fullClass(cp, credentialsNamespace))
			r := unrolledTenant(t, ns, cp)
			before := getEtcd(t, ns, cp)
			editClass(t, cp, quota("3Gi"))
			grantClass(t, ns, cp, cp)
			mustPass(t, r, ns, cp)
			runsClass(t, ns, cp, "3Gi", "2")

			row.keep(t, cp, credentialsNamespace)
			current := getEtcd(t, ns, cp).ResourceVersion
			stale := interceptor.NewClient(unpaused(k8s), interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if etcd, ok := obj.(*druidv1alpha1.Etcd); ok {
						before.DeepCopyInto(etcd)
						return nil
					}
					return c.Get(ctx, key, obj, opts...)
				},
			})
			if _, err := passOf(t, operatorAt(stale, revision), ns, cp); !apierrors.IsConflict(err) {
				t.Errorf("a pass on a cache that holds the Etcd before the grant returned %v, want a conflict", err)
			}
			if got := getEtcd(t, ns, cp).ResourceVersion; got != current {
				t.Errorf("a pass on a cache that holds the Etcd before the grant moved it from resourceVersion %s to %s", current, got)
			}
			runsClass(t, ns, cp, "3Gi", "2")

			mustPass(t, r, ns, cp)
			runsClass(t, ns, cp, "3Gi", "2")
		})
	}
}

func TestAPassThatKeepsTheClassFromAStaleCacheKeepsTheCopyOfTheStoreTheEtcdNames(t *testing.T) {
	t.Parallel()
	const next = "v0.0.0-test+next"
	for i, row := range []struct {
		name          string
		operator      string
		hold, release func(t *testing.T, ns, cp string)
	}{
		{"its edit waits for the grant", revision,
			func(*testing.T, string, string) {},
			func(t *testing.T, ns, cp string) { grantClass(t, ns, cp, cp) }},
		{"the operator revision is held", next,
			func(t *testing.T, ns, cp string) { grantClass(t, ns, cp, cp) },
			func(t *testing.T, ns, cp string) { grant(t, getControlPlane(t, ns, cp), next) }},
	} {
		t.Run(row.name, func(t *testing.T) {
			ns, credentialsNamespace := namespace(t), namespace(t)
			cp := fmt.Sprintf("stale-copy-%d", i)
			create(t, credentials(credentialsNamespace))
			create(t, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "s3-other", Namespace: credentialsNamespace}, Data: map[string][]byte{"accessKeyID": []byte("other-access")}})
			createClass(t, fullClass(cp, credentialsNamespace))
			r := classTenant(t, ns, cp, cp)
			before := getEtcd(t, ns, cp)
			copied := func(t *testing.T, bucket, accessKeyID string) {
				t.Helper()
				if got := *getEtcd(t, ns, cp).Spec.Backup.Store.Container; got != bucket {
					t.Errorf("the Etcd is on bucket %s, want %s", got, bucket)
				}
				if got := string(getCopy(t, ns, cp).Data["accessKeyID"]); got != accessKeyID {
					t.Errorf("%s-etcd-backup holds accessKeyID %s, want %s", cp, got, accessKeyID)
				}
			}
			editClass(t, cp, func(class *lodiav1alpha1.DatastoreClass) {
				class.Spec.Backup.Store.Bucket, class.Spec.Backup.Store.SecretRef.Name = "other-bucket", "s3-other"
			})
			grantClass(t, ns, cp, cp)
			mustPass(t, r, ns, cp)
			copied(t, "other-bucket", "other-access")

			editClass(t, cp, func(class *lodiav1alpha1.DatastoreClass) {
				class.Spec.Backup.Store.Bucket, class.Spec.Backup.Store.SecretRef.Name = "lodia-backups", "s3"
			})
			row.hold(t, ns, cp)
			stale := interceptor.NewClient(unpaused(k8s), interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if etcd, ok := obj.(*druidv1alpha1.Etcd); ok {
						before.DeepCopyInto(etcd)
						return nil
					}
					return c.Get(ctx, key, obj, opts...)
				},
			})
			if _, err := passOf(t, operatorAt(stale, row.operator), ns, cp); !apierrors.IsConflict(err) {
				t.Errorf("a pass on a cache that holds the Etcd before the store move returned %v, want a conflict", err)
			}
			copied(t, "other-bucket", "other-access")

			injected := errors.New("injected: the API server did not answer")
			failing := operatorAt(unpaused(k8s), row.operator)
			failing.Reader = interceptor.NewClient(k8s, interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, ok := obj.(*druidv1alpha1.Etcd); ok {
						return injected
					}
					return c.Get(ctx, key, obj, opts...)
				},
			})
			if _, err := passOf(t, failing, ns, cp); !errors.Is(err, injected) {
				t.Errorf("a pass whose read of the Etcd failed returned %v, want %v", err, injected)
			}
			copied(t, "other-bucket", "other-access")

			mustPass(t, operatorAt(unpaused(k8s), row.operator), ns, cp)
			copied(t, "other-bucket", "other-access")

			row.release(t, ns, cp)
			mustPass(t, failing, ns, cp)
			copied(t, "lodia-backups", "spike-access")
		})
	}
}

func TestTheCapNoteStaysWhileAClassEditWaits(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "cap-waits"
	createClass(t, newClass(cp, "Retain"))
	r := classTenant(t, ns, cp, cp)
	editClass(t, cp, func(class *lodiav1alpha1.DatastoreClass) {
		class.Spec.Storage.Size = resource.MustParse("40Gi")
		class.Spec.Etcd = &lodiav1alpha1.EtcdSettings{QuotaBackendBytes: new(resource.MustParse("6Gi"))}
	})
	grantClass(t, ns, cp, cp)
	mustPass(t, r, ns, cp)
	const capped = "DatastoreClass " + cp + "'s quota 6Gi is capped at 4Gi: it needs 12Gi of volume and Etcd " + cp + "-etcd's is 8Gi"
	if message := readyMessage(t, ns, cp); !strings.HasSuffix(message, "; "+capped) {
		t.Fatalf("a granted class whose quota is capped notes %q", message)
	}

	editClass(t, cp, func(class *lodiav1alpha1.DatastoreClass) {
		class.Spec.Etcd.DefragmentationSchedule = "0 4 * * *"
	})
	mustPass(t, r, ns, cp)
	want := "; DatastoreClass " + cp + " generation 3 waits for status.target.datastoreClass; " + capped
	if message := readyMessage(t, ns, cp); !strings.HasSuffix(message, want) {
		t.Errorf("while an edit waits DatastoreReady says %q, want it to end with %q", message, want)
	}
	mustPass(t, operatorAt(unpaused(k8s), "v0.0.0-test+next"), ns, cp)
	if message := readyMessage(t, ns, cp); !strings.HasSuffix(message, want) {
		t.Errorf("while an edit waits under the operator hold DatastoreReady says %q, want it to end with %q", message, want)
	}
}

func TestAnEtcdWhoseClassAnnotationsAPersonEditedReportsNoClass(t *testing.T) {
	t.Parallel()
	tenants := []struct {
		name   string
		tenant func(t *testing.T, ns, cp string) *datastore.Reconciler
	}{
		{"rolled out", func(t *testing.T, ns, cp string) *datastore.Reconciler { return classTenant(t, ns, cp, cp) }},
		{"never rolled out", unrolledTenant},
	}
	for i, edit := range []string{
		`{"metadata":{"annotations":{"` + lodiav1alpha1.DatastoreClassAnnotation + `":null}}}`,
		`{"metadata":{"annotations":{"` + lodiav1alpha1.DatastoreClassUIDAnnotation + `":null}}}`,
		`{"metadata":{"annotations":{"` + lodiav1alpha1.DatastoreClassGenerationAnnotation + `":"x"}}}`,
		`{"metadata":{"annotations":{"` + lodiav1alpha1.DatastoreClassGenerationAnnotation + `":"0"}}}`,
		`{"metadata":{"annotations":{"` + lodiav1alpha1.DatastoreClassGenerationAnnotation + `":"-1"}}}`,
		`{"metadata":{"annotations":{"` + lodiav1alpha1.DatastoreClassGenerationAnnotation + `":"9223372036854775808"}}}`,
		`{"metadata":{"annotations":{"` + lodiav1alpha1.DatastoreClassUIDAnnotation + `":"` + strings.Repeat("u", 37) + `"}}}`,
		`{"metadata":{"annotations":{"` + lodiav1alpha1.DatastoreClassAnnotation + `":"` + strings.Repeat("n", 254) + `"}}}`,
	} {
		for j, tenant := range tenants {
			t.Run(tenant.name+" "+edit, func(t *testing.T) {
				ns := namespace(t)
				cp := fmt.Sprintf("annotated-%d-%d", i, j)
				createClass(t, newClass(cp, "Retain"))
				r := tenant.tenant(t, ns, cp)
				runsClass(t, ns, cp, "4Gi", "1")
				if err := k8s.Patch(t.Context(), getEtcd(t, ns, cp), client.RawPatch(types.MergePatchType, []byte(edit)), client.FieldOwner("kubectl-annotate")); err != nil {
					t.Fatal(err)
				}
				mustPass(t, r, ns, cp)
				if status := getControlPlane(t, ns, cp).Status.Datastore; len(status.EtcdServers) == 0 || status.ClassRef != (lodiav1alpha1.DatastoreClassStatus{}) {
					t.Errorf("an Etcd annotated %s reports status.datastore %+v, want no class", edit, status)
				}
			})
		}
	}
}

func TestAnEtcdAPersonAnnotatedWhileItRollsKeepsTheClassReportedUntilItRolledOut(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "annotated-rolling"
	createClass(t, newClass(cp, "Retain"))
	r := classTenant(t, ns, cp, cp)
	setStatefulSetStatus(t, ns, cp, func(s *appsv1.StatefulSetStatus) { s.UpdatedReplicas = 0 })
	if err := k8s.Patch(t.Context(), getEtcd(t, ns, cp), client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"annotations":{"`+lodiav1alpha1.DatastoreClassGenerationAnnotation+`":"x"}}}`)), client.FieldOwner("kubectl-annotate")); err != nil {
		t.Fatal(err)
	}
	mustPass(t, r, ns, cp)
	if got := reportedClass(t, ns, cp); got != 1 {
		t.Errorf("while a member is not updated an Etcd annotated by hand reports class generation %d, want 1 kept", got)
	}
	setStatefulSetStatus(t, ns, cp, nil)
	mustPass(t, r, ns, cp)
	if status := getControlPlane(t, ns, cp).Status.Datastore; len(status.EtcdServers) == 0 || status.ClassRef != (lodiav1alpha1.DatastoreClassStatus{}) {
		t.Errorf("once it rolled out an Etcd annotated by hand reports status.datastore %+v, want no class", status)
	}
}

func TestAClassNameAPersonEditsIsReportedAtOnce(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "renamed"
	first, second := newClass(cp+"-a", "Retain"), classOf(cp+"-b", "3Gi")
	createClass(t, first)
	createClass(t, second)
	r := classTenant(t, ns, cp, first.Name)
	grantClass(t, ns, cp, first.Name)
	mustPass(t, r, ns, cp)
	runsClass(t, ns, cp, "4Gi", "1")

	setStatefulSetStatus(t, ns, cp, func(s *appsv1.StatefulSetStatus) { s.UpdatedReplicas = 0 })
	if err := k8s.Patch(t.Context(), getEtcd(t, ns, cp), client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"annotations":{"`+lodiav1alpha1.DatastoreClassAnnotation+`":"`+second.Name+`"}}}`)), client.FieldOwner("kubectl-annotate")); err != nil {
		t.Fatal(err)
	}
	mustPass(t, r, ns, cp)
	want := lodiav1alpha1.DatastoreClassStatus{Name: second.Name, DatastoreClassGeneration: lodiav1alpha1.DatastoreClassGeneration{UID: first.UID, Generation: 1}}
	if got := getControlPlane(t, ns, cp).Status.Datastore.ClassRef; got == (lodiav1alpha1.DatastoreClassStatus{}) || got != want {
		t.Errorf("while a member is not updated an Etcd whose class name a person edited reports class %+v, want %+v", got, want)
	}

	grantClass(t, ns, cp, second.Name)
	mustPass(t, r, ns, cp)
	setStatefulSetStatus(t, ns, cp, nil)
	rollOut(t, r, ns, cp)
	runsClass(t, ns, cp, "3Gi", "1")
	recordsUID(t, ns, cp, second)
}

func TestAClassAnnotationTheSchemaTakesIsReportedAsItIs(t *testing.T) {
	t.Parallel()
	for i, row := range []struct{ annotation, value string }{
		{lodiav1alpha1.DatastoreClassAnnotation, strings.Repeat("ü", 253)},
		{lodiav1alpha1.DatastoreClassUIDAnnotation, strings.Repeat("ü", 36)},
	} {
		t.Run(row.annotation, func(t *testing.T) {
			ns := namespace(t)
			cp := fmt.Sprintf("annotated-wide-%d", i)
			createClass(t, newClass(cp, "Retain"))
			r := classTenant(t, ns, cp, cp)
			etcd := getEtcd(t, ns, cp)
			edit := client.MergeFrom(etcd.DeepCopy())
			metav1.SetMetaDataAnnotation(&etcd.ObjectMeta, row.annotation, row.value)
			if err := k8s.Patch(t.Context(), etcd, edit, client.FieldOwner("kubectl-annotate")); err != nil {
				t.Fatal(err)
			}
			mustPass(t, r, ns, cp)
			want := lodiav1alpha1.DatastoreClassStatus{
				Name:                     etcd.Annotations[lodiav1alpha1.DatastoreClassAnnotation],
				DatastoreClassGeneration: lodiav1alpha1.DatastoreClassGeneration{UID: types.UID(etcd.Annotations[lodiav1alpha1.DatastoreClassUIDAnnotation]), Generation: 1},
			}
			if status := getControlPlane(t, ns, cp).Status.Datastore; len(status.EtcdServers) == 0 || status.ClassRef == (lodiav1alpha1.DatastoreClassStatus{}) || status.ClassRef != want {
				t.Errorf("an Etcd whose %s holds %d characters of two bytes reports status.datastore %+v, want class %+v", row.annotation, len([]rune(row.value)), status, want)
			}
		})
	}
}

func TestAnEtcdAPersonTookTheQuotaFromNotesNoCap(t *testing.T) {
	t.Parallel()
	ns := namespace(t)
	const cp = "unquoted"
	createClass(t, newClass(cp, "Retain"))
	classTenant(t, ns, cp, cp)
	editClass(t, cp, func(class *lodiav1alpha1.DatastoreClass) {
		class.Spec.Storage.Size = resource.MustParse("40Gi")
		class.Spec.Etcd = &lodiav1alpha1.EtcdSettings{QuotaBackendBytes: new(resource.MustParse("6Gi"))}
	})
	if err := k8s.Patch(t.Context(), getEtcd(t, ns, cp), client.RawPatch(types.MergePatchType, []byte(`{"spec":{"etcd":{"quota":null}}}`)), client.FieldOwner("kubectl-edit")); err != nil {
		t.Fatal(err)
	}
	for _, operator := range []string{revision, "v0.0.0-test+next"} {
		mustPass(t, operatorAt(unpaused(k8s), operator), ns, cp)
		if message := readyMessage(t, ns, cp); strings.Contains(message, "capped") {
			t.Errorf("an Etcd without a quota under operator %s notes %q", operator, message)
		}
	}
}
