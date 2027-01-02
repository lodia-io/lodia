// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcd_test

import (
	"bytes"
	"flag"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"

	"github.com/google/go-cmp/cmp"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/egress"
	"go.lodia.io/lodia/internal/etcd"
)

var updateGolden = flag.Bool("update-golden", false, "write testdata/render from the render instead of comparing with it")

func controlPlane(members int32) *lodiav1alpha1.ControlPlane {
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a", UID: "5e1f7c3a-0000-4000-8000-000000000001"}}
	if members == 3 {
		cp.Spec.HighAvailability.FailureTolerance = "Zone"
	}
	return cp
}

func wholeClass() *lodiav1alpha1.DatastoreClass {
	return &lodiav1alpha1.DatastoreClass{
		ObjectMeta: metav1.ObjectMeta{Name: "fast", UID: "c1a55000-0000-4000-8000-000000000001", Generation: 7},
		Spec: lodiav1alpha1.DatastoreClassSpec{
			Storage: lodiav1alpha1.EtcdStorage{StorageClassName: "ssd", Size: resource.MustParse("28Gi")},
			Etcd: &lodiav1alpha1.EtcdSettings{
				QuotaBackendBytes: new(resource.MustParse("8Gi")),
				Resources: &lodiav1alpha1.Resources{
					Requests: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("2Gi")},
					Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("16Gi")},
				},
			},
			Placement: &lodiav1alpha1.Placement{
				NodeSelector:      map[string]lodiav1alpha1.LabelValue{"example.com/pool": "etcd"},
				Tolerations:       []lodiav1alpha1.Toleration{{Key: "example.com/etcd", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule}},
				PriorityClassName: "tenants",
			},
		},
	}
}

func figures(cpu, memoryLimit string) map[string]lodiav1alpha1.Resources {
	return map[string]lodiav1alpha1.Resources{"etcd": {
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourceMemory: resource.MustParse("128Mi")},
		Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse(memoryLimit)},
	}}
}

func inputs(members int32) etcd.Inputs {
	return etcd.Inputs{
		ControlPlane: controlPlane(members),
		Class:        wholeClass(),
		Defaults:     figures("50m", "8Gi"),
		Generation:   4,
		Members:      members,
		HelperImage:  "registry.example/lodia-etcd:test",
		EtcdImage:    "registry.example/etcd:test",
		Revision:     "v0.0.0-test+golden",
	}
}

func rendered(t *testing.T, in etcd.Inputs) *appsv1.StatefulSet {
	t.Helper()
	set, err := etcd.StatefulSet(in)
	if err != nil {
		t.Fatal(err)
	}
	return set
}

func TestTheRenderIsPinned(t *testing.T) {
	single := inputs(1)
	single.Class.Spec.Etcd, single.Class.Spec.Placement = nil, nil
	for name, objects := range map[string][]client.Object{
		"one-member": {
			rendered(t, single), etcd.Services(single.ControlPlane)[0], etcd.Services(single.ControlPlane)[1],
			etcd.NetworkPolicy(single.ControlPlane, "lodia-system", egress.Default()),
		},
		"three-members": {rendered(t, inputs(3))},
	} {
		var pinned bytes.Buffer
		for _, obj := range objects {
			doc, err := yaml.Marshal(obj)
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			pinned.WriteString("---\n")
			pinned.Write(doc)
		}
		path := filepath.Join("testdata", "render", name+".yaml")
		if *updateGolden {
			if err := os.WriteFile(path, pinned.Bytes(), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		want, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if diff := cmp.Diff(string(want), pinned.String()); diff != "" {
			t.Errorf("the etcd of %s renders other bytes than %s, which would roll every tenant of its size (-want +got):\n%s", name, path, diff)
		}
	}
}

func TestEveryContainerRunsRestrictedOnAReadOnlyRoot(t *testing.T) {
	pod := rendered(t, inputs(1)).Spec.Template.Spec
	wantPod := &corev1.PodSecurityContext{
		RunAsUser: new(int64(65532)), RunAsGroup: new(int64(65532)), RunAsNonRoot: new(true),
		SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
		FSGroup:        new(int64(65532)), FSGroupChangePolicy: new(corev1.FSGroupChangeOnRootMismatch),
	}
	if !equality.Semantic.DeepEqual(pod.SecurityContext, wantPod) {
		t.Errorf("the pod runs in the context %+v, want %+v", pod.SecurityContext, wantPod)
	}
	var names []string
	for _, c := range slices.Concat(pod.InitContainers, pod.Containers) {
		names = append(names, c.Name)
		want := &corev1.SecurityContext{AllowPrivilegeEscalation: new(false), ReadOnlyRootFilesystem: new(true), Capabilities: &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}}}
		if !equality.Semantic.DeepEqual(c.SecurityContext, want) {
			t.Errorf("%s runs in the context %+v, want %+v", c.Name, c.SecurityContext, want)
		}
	}
	if want := []string{"install", "etcd"}; !slices.Equal(names, want) {
		t.Errorf("the pod holds the containers %v, want %v", names, want)
	}
}

func TestWithoutAClassTheStatefulSetKeepsAllThatTheClassAndTheDefaultsGave(t *testing.T) {
	in := inputs(3)
	from := reflect.ValueOf(etcd.GivenBy(in.Class, in.Defaults))
	for i := range from.NumField() {
		if from.Field(i).IsZero() {
			t.Errorf("the class of this test gives no %s, so nothing shows whether it is kept", from.Type().Field(i).Name)
		}
	}
	in.Stored = rendered(t, in)
	in.Stored.UID, in.Stored.ResourceVersion = "stored", "41"
	if again := rendered(t, in); again.UID != "stored" || again.ResourceVersion != "41" {
		t.Errorf("with a class the render names the UID %q and the version %q, want the stored ones", again.UID, again.ResourceVersion)
	}

	in.Class, in.Defaults = nil, figures("70m", "9Gi")
	if diff := cmp.Diff(in.Stored, rendered(t, in)); diff != "" {
		t.Errorf("without a class the render differs from the stored StatefulSet (-stored +rendered):\n%s", diff)
	}
}

func TestOfAStoredStatefulSetTheRenderKeepsTheUIDTheVersionTheBirthAndTheClaimTemplateAlone(t *testing.T) {
	in := inputs(1)
	in.Stored = rendered(t, in)
	in.Stored.UID, in.Stored.ResourceVersion = "stored", "41"
	in.ControlPlane, in.Members, in.Generation = controlPlane(3), 3, 5
	in.HelperImage, in.EtcdImage, in.Revision = "registry.example/lodia-etcd:next", "registry.example/etcd:next", "v0.0.1-test"
	in.Class.Name = "large"
	in.Class.Generation++
	in.Class.Spec.Storage = lodiav1alpha1.EtcdStorage{StorageClassName: "hdd", Size: resource.MustParse("100Gi")}
	in.Class.Spec.Etcd, in.Class.Spec.Placement = &lodiav1alpha1.EtcdSettings{QuotaBackendBytes: new(resource.MustParse("2Gi"))}, nil
	in.Defaults = figures("70m", "9Gi")
	anew := in
	anew.Stored = nil
	want := rendered(t, anew)
	want.UID, want.ResourceVersion, want.Spec.VolumeClaimTemplates = in.Stored.UID, in.Stored.ResourceVersion, in.Stored.Spec.VolumeClaimTemplates
	if diff := cmp.Diff(want, rendered(t, in)); diff != "" {
		t.Errorf("a change does not reach a stored StatefulSet (-want +got):\n%s", diff)
	}
}

func TestTheClaimTakesItsSizeItsStorageClassAndItsRecordFromTheClass(t *testing.T) {
	in := inputs(1)
	in.Class.Name = "large"
	in.Class.Spec.Storage = lodiav1alpha1.EtcdStorage{Size: resource.MustParse("40Gi")}
	claim := rendered(t, in).Spec.VolumeClaimTemplates[0]
	if class := claim.Spec.StorageClassName; class != nil {
		t.Errorf("a class that names no storage class gives the claim %q, want none, which is the cluster's default", *class)
	}
	if got := claim.Spec.Resources.Requests.Storage(); got.String() != "40Gi" {
		t.Errorf("the claim asks for %s, want 40Gi", got)
	}
	if got := claim.Annotations["lodia.io/datastore-class"]; got != "large" {
		t.Errorf("the claim records the class %q, want large", got)
	}
}

func TestEachReaderReturnsWhatTheRenderWasGiven(t *testing.T) {
	for _, members := range []int32{1, 3} {
		set := rendered(t, inputs(members))
		if got := etcd.CertificateGeneration("dev", set); got != 4 {
			t.Errorf("with %d members the template names the certificates' generation %d, want 4", members, got)
		}
		if got, want := etcd.Secrets(set), []string{"dev-etcd-ca-4", "dev-etcd-peer-4", "dev-etcd-server-4"}; !slices.Equal(got, want) {
			t.Errorf("with %d members the template mounts %v, want %v", members, got, want)
		}
		if got := etcd.Quota(set); got == nil || got.String() != "8Gi" {
			t.Errorf("with %d members the quota is %v, want 8Gi", members, got)
		}
		want := corev1.ResourceRequirements{
			Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("50m"), corev1.ResourceMemory: resource.MustParse("2Gi")},
			Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("16Gi")},
		}
		if got := etcd.Resources(set); !equality.Semantic.DeepEqual(got, want) {
			t.Errorf("with %d members etcd's resources are %v, want %v", members, got, want)
		}
		if got, err := etcd.WantedMembers(set); got != members || err != nil {
			t.Errorf("with %d members the wanted number is %d: %v", members, got, err)
		}
		if got, err := etcd.BirthOf(set); got == nil || got.From != "empty" || err != nil {
			t.Errorf("with %d members the birth is %+v: %v, want one from empty", members, got, err)
		}
		if got, want := etcd.RecordedClass(set), (lodiav1alpha1.DatastoreClassStatus{
			Name: "fast", DatastoreClassGeneration: lodiav1alpha1.DatastoreClassGeneration{UID: "c1a55000-0000-4000-8000-000000000001", Generation: 7},
		}); got != want {
			t.Errorf("with %d members the class on record is %+v, want %+v", members, got, want)
		}
		if got := etcd.Revision(set); got != "v0.0.0-test+golden" {
			t.Errorf("with %d members the operator's revision is %q", members, got)
		}
	}
}

func TestABirthIsDecidedOnceAndNeverOverAClaim(t *testing.T) {
	left := []corev1.PersistentVolumeClaim{{ObjectMeta: metav1.ObjectMeta{Name: "data-dev-etcd-0"}}}
	going := []corev1.PersistentVolumeClaim{{ObjectMeta: metav1.ObjectMeta{Name: "data-dev-etcd-0", DeletionTimestamp: new(metav1.Now()), Finalizers: []string{"kubernetes.io/pvc-protection"}}}}
	stored := func(birth map[string]string) *appsv1.StatefulSet {
		set := rendered(t, inputs(1))
		delete(set.Annotations, lodiav1alpha1.EtcdBirthAnnotation)
		maps.Copy(set.Annotations, birth)
		return set
	}
	recorded := map[string]string{lodiav1alpha1.EtcdBirthAnnotation: `{"from":"empty","at":"first"}`}
	for _, c := range []struct {
		name   string
		stored *appsv1.StatefulSet
		claims []corev1.PersistentVolumeClaim
		want   string
		birth  bool
	}{
		{"nothing stored, no claim", nil, nil, `{"from":"empty"}`, true},
		{"nothing stored, a claim", nil, left, "", false},
		{"nothing stored, a claim that is being deleted", nil, going, "", false},
		{"stored with a birth, no claim", stored(recorded), nil, `{"from":"empty","at":"first"}`, true},
		{"stored with a birth, a claim", stored(recorded), left, `{"from":"empty","at":"first"}`, true},
		{"stored without a birth, no claim", stored(nil), nil, "", false},
		{"stored without a birth, a claim", stored(nil), left, "", false},
	} {
		in := inputs(1)
		in.Stored, in.Claims = c.stored, c.claims
		if got, ok := rendered(t, in).Annotations[lodiav1alpha1.EtcdBirthAnnotation]; got != c.want || ok != c.birth {
			t.Errorf("%s: the birth is %q, there %t, want %q, there %t", c.name, got, ok, c.want, c.birth)
		}
	}
}

func TestThreeMembersAreSpreadOverNodesAndOverZonesWhereTheLossOfOneIsToBeSurvived(t *testing.T) {
	for tolerance, want := range map[lodiav1alpha1.FailureTolerance][]string{
		"Node": {"kubernetes.io/hostname"},
		"Zone": {"kubernetes.io/hostname", "topology.kubernetes.io/zone"},
	} {
		in := inputs(3)
		in.ControlPlane.Spec.HighAvailability.FailureTolerance = tolerance
		var keys []string
		for _, constraint := range rendered(t, in).Spec.Template.Spec.TopologySpreadConstraints {
			keys = append(keys, constraint.TopologyKey)
		}
		if !slices.Equal(keys, want) {
			t.Errorf("with failureTolerance %s the members are spread over %v, want %v", tolerance, keys, want)
		}
	}
}

func TestTheAPIServersDialTheServiceOfTheSingleMember(t *testing.T) {
	if got, want := etcd.Servers(controlPlane(1)), "https://dev-etcd-client:2379"; got != want {
		t.Errorf("--etcd-servers is %s, want %s", got, want)
	}
}
