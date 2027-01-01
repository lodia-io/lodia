// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcd_test

import (
	"encoding/json"
	"maps"
	"os"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/egress"
	"go.lodia.io/lodia/internal/etcd"
	"go.lodia.io/lodia/internal/objectwrite"
	"go.lodia.io/lodia/internal/testenv"
)

var k8s client.Client

func TestMain(m *testing.M) {
	testenv.SkipUnlessAvailable("the etcd renders' tests")
	env := testenv.Start(testenv.Options{})
	k8s = env.Client
	os.Exit(env.Finish(m.Run()))
}

func namespace(t *testing.T, labels map[string]string) string {
	t.Helper()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "etcd-", Labels: labels}}
	if err := k8s.Create(t.Context(), ns); err != nil {
		t.Fatal(err)
	}
	return ns.Name
}

func tenant(t *testing.T, members int32) etcd.Inputs {
	t.Helper()
	in := inputs(members)
	in.ControlPlane.Namespace, in.ControlPlane.UID = namespace(t, nil), uuid.NewUUID()
	return in
}

func send(t *testing.T, cp *lodiav1alpha1.ControlPlane, obj client.Object) objectwrite.Result {
	t.Helper()
	pass := objectwrite.Writer{Client: k8s, Live: k8s, Manager: contract.BuilderFieldManager, Memory: &objectwrite.Memory{}}.Pass(cp, false)
	return pass.Apply(t.Context(), objectwrite.Object{Render: obj})[0]
}

func apply(t *testing.T, cp *lodiav1alpha1.ControlPlane, obj client.Object) client.Object {
	t.Helper()
	result := send(t, cp, obj)
	if err := result.Err(); err != nil || !result.Applied {
		t.Fatalf("%s is not applied: %v", result.Name, err)
	}
	return result.Stored
}

func live(t *testing.T, set *appsv1.StatefulSet) *appsv1.StatefulSet {
	t.Helper()
	stored := &appsv1.StatefulSet{}
	if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(set), stored); err != nil {
		t.Fatal(err)
	}
	return stored
}

func applySet(t *testing.T, cp *lodiav1alpha1.ControlPlane, set *appsv1.StatefulSet) *appsv1.StatefulSet {
	t.Helper()
	apply(t, cp, set)
	return live(t, set)
}

func applied(t *testing.T, in etcd.Inputs) *appsv1.StatefulSet {
	t.Helper()
	return applySet(t, in.ControlPlane, rendered(t, in))
}

func asMembersController(t *testing.T, set *appsv1.StatefulSet) *appsv1.StatefulSet {
	t.Helper()
	patch := `{"metadata":{"annotations":{"lodia.io/etcd-born":"b","lodia.io/etcd-formed":"f","lodia.io/etcd-seeding":"s","lodia.io/etcd-says":"y"}},"spec":{"replicas":3}}`
	patched := set.DeepCopy()
	if err := k8s.Patch(t.Context(), patched, client.RawPatch(types.MergePatchType, []byte(patch)), client.FieldOwner("lodia/members")); err != nil {
		t.Fatal(err)
	}
	return patched
}

var ofTheMembersController = []string{"lodia.io/etcd-born", "lodia.io/etcd-formed", "lodia.io/etcd-seeding", "lodia.io/etcd-says"}

func TestEveryObjectIsAcceptedAndASecondApplyChangesNone(t *testing.T) {
	for _, members := range []int32{1, 3} {
		in := tenant(t, members)
		in.Class.Spec.Etcd.QuotaBackendBytes = new(resource.MustParse("2500M"))
		first := applied(t, in)
		in.Stored = first
		if second := applied(t, in); second.ResourceVersion != first.ResourceVersion {
			t.Errorf("with %d members the apply of the render made from the stored StatefulSet changes it:\n%s", members, cmp.Diff(first, second))
		}
		in.Class = nil
		if third := applied(t, in); third.ResourceVersion != first.ResourceVersion {
			t.Errorf("with %d members the apply without a class changes the StatefulSet:\n%s", members, cmp.Diff(first, third))
		}

		for _, obj := range []client.Object{etcd.Services(in.ControlPlane)[0], etcd.Services(in.ControlPlane)[1], etcd.NetworkPolicy(in.ControlPlane, "lodia-system", egress.Default())} {
			first := apply(t, in.ControlPlane, obj)
			if second := apply(t, in.ControlPlane, obj); second.GetResourceVersion() != first.GetResourceVersion() {
				t.Errorf("a second apply of %T %s changes it:\n%s", obj, obj.GetName(), cmp.Diff(first, second))
			}
		}
	}
}

func TestTheReplicasAreTheAPIServersDefaultAndNotTheBuilders(t *testing.T) {
	in := tenant(t, 3)
	stored := applied(t, in)
	if *stored.Spec.Replicas != 1 {
		t.Errorf("a new StatefulSet has %d replicas, want 1", *stored.Spec.Replicas)
	}
	owned := 0
	for _, entry := range stored.ManagedFields {
		if entry.Manager != contract.BuilderFieldManager {
			continue
		}
		owned++
		var fields struct {
			Spec map[string]any `json:"f:spec"`
		}
		if err := json.Unmarshal(entry.FieldsV1.GetRawBytes(), &fields); err != nil {
			t.Fatal(err)
		}
		if _, ok := fields.Spec["f:template"]; !ok {
			t.Errorf("the builder's entry names no template: %s", entry.FieldsV1.GetRawBytes())
		}
		if _, ok := fields.Spec["f:replicas"]; ok {
			t.Error("the builder owns spec.replicas")
		}
	}
	if owned != 1 {
		t.Errorf("the builder has %d entries of managed fields, want 1", owned)
	}
}

func TestAnApplyOfTheBuildersLeavesWhatTheMembersControllerWrote(t *testing.T) {
	in := tenant(t, 1)
	in.Stored = asMembersController(t, applied(t, in))
	want := map[string]string{}
	for _, key := range ofTheMembersController {
		want[key] = in.Stored.Annotations[key]
	}
	in.Members, in.Generation = 3, 5
	for name, render := range map[string]func() *appsv1.StatefulSet{
		"the render":      func() *appsv1.StatefulSet { return rendered(t, in) },
		"the held render": func() *appsv1.StatefulSet { return etcd.HeldStatefulSet(in.ControlPlane, in.Stored, 6) },
		"the render without a class": func() *appsv1.StatefulSet {
			without := in
			without.Class = nil
			return rendered(t, without)
		},
	} {
		set := render()
		if set.Spec.Replicas != nil {
			t.Errorf("%s names %d replicas", name, *set.Spec.Replicas)
		}
		for _, key := range ofTheMembersController {
			if metav1.HasAnnotation(set.ObjectMeta, key) {
				t.Errorf("%s names %s", name, key)
			}
		}
		in.Stored = applySet(t, in.ControlPlane, set)
		got := map[string]string{}
		for _, key := range ofTheMembersController {
			got[key] = in.Stored.Annotations[key]
		}
		if !maps.Equal(got, want) || *in.Stored.Spec.Replicas != 3 {
			t.Errorf("after the apply of %s the StatefulSet has %v and %d replicas, want %v and 3", name, got, *in.Stored.Spec.Replicas, want)
		}
	}
}

func TestAHeldStatefulSetMovesToOtherCertificatesAndNothingElse(t *testing.T) {
	in := tenant(t, 3)
	before := asMembersController(t, applied(t, in))
	held := etcd.HeldStatefulSet(in.ControlPlane, before, 5)
	if held.UID != before.UID || held.ResourceVersion != before.ResourceVersion {
		t.Errorf("the held render names the UID %q and the version %q, want the stored %q and %q", held.UID, held.ResourceVersion, before.UID, before.ResourceVersion)
	}
	after := applySet(t, in.ControlPlane, held)

	want := before.DeepCopy()
	for i := range want.Spec.Template.Spec.Volumes {
		if secret := want.Spec.Template.Spec.Volumes[i].Secret; secret != nil {
			secret.SecretName = strings.TrimSuffix(secret.SecretName, "4") + "5"
		}
	}
	if diff := cmp.Diff(want, after, cmpopts.IgnoreFields(metav1.ObjectMeta{}, "ResourceVersion", "Generation", "ManagedFields")); diff != "" {
		t.Errorf("the held apply changes more than the names of the Secrets (-want +got):\n%s", diff)
	}
}

func TestAnotherClassLeavesTheClaimTemplateOfAStoredStatefulSet(t *testing.T) {
	in := tenant(t, 1)
	in.Stored = applied(t, in)
	in.Class.Spec.Storage = lodiav1alpha1.EtcdStorage{StorageClassName: "hdd", Size: resource.MustParse("100Gi")}
	in.Class.Name = "large"
	in.Class.Generation++
	after := applied(t, in)
	if got := etcd.RecordedClass(after); got.Name != in.Class.Name || got.Generation != in.Class.Generation {
		t.Errorf("the StatefulSet records generation %d of the class %s, want %d of %s", got.Generation, got.Name, in.Class.Generation, in.Class.Name)
	}
	if diff := cmp.Diff(in.Stored.Spec.VolumeClaimTemplates, after.Spec.VolumeClaimTemplates); diff != "" {
		t.Errorf("another class changes the claim template (-before +after):\n%s", diff)
	}
}

func TestAClaimOfTheStoredTemplateIsAdmittedAndRecordsItsClass(t *testing.T) {
	in := tenant(t, 1)
	claim := applied(t, in).Spec.VolumeClaimTemplates[0].DeepCopy()
	claim.Name, claim.Namespace = contract.EtcdClaimName("dev", 0), in.ControlPlane.Namespace
	if err := k8s.Create(t.Context(), claim); err != nil {
		t.Fatalf("a claim of the template is refused: %v", err)
	}
	if got := claim.Annotations["lodia.io/datastore-class"]; got != in.Class.Name {
		t.Errorf("a claim of the template records the class %q, want %q", got, in.Class.Name)
	}
}

func TestAStatefulSetCreatedOverAClaimNeverGetsABirth(t *testing.T) {
	in := tenant(t, 1)
	in.Claims = []corev1.PersistentVolumeClaim{{ObjectMeta: metav1.ObjectMeta{Name: "data-dev-etcd-0"}}}
	in.Stored = applied(t, in)
	in.Claims = nil
	if after := applied(t, in); metav1.HasAnnotation(after.ObjectMeta, lodiav1alpha1.EtcdBirthAnnotation) {
		t.Errorf("once its claim is gone the StatefulSet has the birth %s", after.Annotations[lodiav1alpha1.EtcdBirthAnnotation])
	}
}

func TestAStatefulSetCreatedBetweenTheTwoReadsOfAPassKeepsItsBirth(t *testing.T) {
	in := tenant(t, 1)
	applied(t, in)
	in.Claims = []corev1.PersistentVolumeClaim{{ObjectMeta: metav1.ObjectMeta{Name: contract.EtcdClaimName("dev", 0)}}}
	late := rendered(t, in)
	result := send(t, in.ControlPlane, late)
	in.Stored = live(t, late)
	if !metav1.HasAnnotation(in.Stored.ObjectMeta, lodiav1alpha1.EtcdBirthAnnotation) {
		t.Fatalf("a pass that read before the create and listed the claims after it has taken the birth away: %v", result.Err())
	}
	if next := applied(t, in); next.Annotations[lodiav1alpha1.EtcdBirthAnnotation] != in.Stored.Annotations[lodiav1alpha1.EtcdBirthAnnotation] {
		t.Errorf("the pass after it leaves the birth %q, want %q", next.Annotations[lodiav1alpha1.EtcdBirthAnnotation], in.Stored.Annotations[lodiav1alpha1.EtcdBirthAnnotation])
	}
}

func TestARenderForNoneStoredConflictsWithAStatefulSetThatStands(t *testing.T) {
	left := []corev1.PersistentVolumeClaim{{ObjectMeta: metav1.ObjectMeta{Name: contract.EtcdClaimName("dev", 0)}}}
	for _, c := range []struct {
		name       string
		then, now  []corev1.PersistentVolumeClaim
		generation int
	}{
		{"none stored, no claims, for a set made over a claim", left, nil, 5},
		{"none stored, a claim, for a set with a birth", nil, left, 5},
		{"the same render by a second operator", nil, nil, 4},
	} {
		in := tenant(t, 1)
		in.Claims = c.then
		before := applied(t, in)
		in.Claims, in.Generation = c.now, c.generation
		if err := send(t, in.ControlPlane, rendered(t, in)).Err(); !apierrors.IsConflict(err) {
			t.Errorf("%s: the apply is answered with %v, want a conflict", c.name, err)
		}
		if diff := cmp.Diff(before, live(t, before)); diff != "" {
			t.Errorf("%s: the apply changes the StatefulSet (-before +after):\n%s", c.name, diff)
		}
	}
}

func TestThePodIsAdmittedWhereTheNamespaceEnforcesRestricted(t *testing.T) {
	ns := namespace(t, map[string]string{"pod-security.kubernetes.io/enforce": "restricted"})
	for _, members := range []int32{1, 3} {
		template := rendered(t, inputs(members)).Spec.Template
		pod := &corev1.Pod{ObjectMeta: *template.ObjectMeta.DeepCopy(), Spec: template.Spec}
		pod.Namespace, pod.GenerateName = ns, "etcd-"
		pod.Spec.PriorityClassName = ""
		pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{Name: "data", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data-dev-etcd-0"}}})
		capable := pod.DeepCopy()
		capable.Spec.Containers[0].SecurityContext.Capabilities.Add = []corev1.Capability{"CHOWN"}
		if err := k8s.Create(t.Context(), pod); err != nil {
			t.Errorf("a pod of an etcd of %d members is refused: %v", members, err)
		}
		if err := k8s.Create(t.Context(), capable); !apierrors.IsForbidden(err) || !strings.Contains(err.Error(), "CHOWN") {
			t.Errorf("a pod with one capability more is answered with %v, want a refusal for it", err)
		}
	}
}
