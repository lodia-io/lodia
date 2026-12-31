// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcddruid

import (
	"slices"
	"testing"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

func figures(memory, limit string) lodiav1alpha1.Resources {
	return lodiav1alpha1.Resources{
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("50m"), corev1.ResourceMemory: resource.MustParse(memory)},
		Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse(limit)},
	}
}

func TestAnEmptySidecarResourcesIsAppliedWithout(t *testing.T) {
	etcd := &druidv1alpha1.Etcd{ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd", Namespace: "team-a"}}
	etcd.Spec.Backup.Resources = &corev1.ResourceRequirements{}
	etcd.Spec.Etcd.Resources = &corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("2Gi")}}
	got, err := (&Store{etcd: etcd}).Content()
	if err != nil {
		t.Fatal(err)
	}
	if _, found, _ := unstructured.NestedFieldNoCopy(got.Object, "spec", "backup", "resources"); found {
		t.Errorf("the apply holds spec.backup.resources: %v", got.Object["spec"])
	}
	if _, found, _ := unstructured.NestedFieldNoCopy(got.Object, "spec", "etcd", "resources"); !found {
		t.Errorf("the apply lost spec.etcd.resources: %v", got.Object["spec"])
	}
}

func TestAWaitingClassKeepsTheEtcdsResourcesAndItsGoRuntime(t *testing.T) {
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a", UID: "5e1f7c3a-0000-4000-8000-000000000001"}}
	class := &lodiav1alpha1.DatastoreClass{
		ObjectMeta: metav1.ObjectMeta{Name: "standard", UID: "c1a55000-0000-4000-8000-000000000001", Generation: 1},
		Spec: lodiav1alpha1.DatastoreClassSpec{
			Storage: lodiav1alpha1.EtcdStorage{Size: resource.MustParse("20Gi")},
			Etcd:    &lodiav1alpha1.EtcdSettings{SidecarResources: &lodiav1alpha1.Resources{Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("3Gi")}}},
		},
	}
	e := &Engine{}
	defaults := map[string]lodiav1alpha1.Resources{"etcd": figures("128Mi", "2Gi"), "etcd-backup-restore": figures("128Mi", "1Gi")}
	rendered, _ := e.Render(cp, class, "", 1, nil, nil, nil, 1, defaults)
	current := &Store{etcd: rendered.etcd.DeepCopy()}
	current.etcd.UID, current.etcd.ResourceVersion = "e7cd0000-0000-4000-8000-000000000001", "7"
	if want := []corev1.EnvVar{{Name: "GOMEMLIMIT", Value: "1932735276"}}; !slices.Equal(current.etcd.Spec.Etcd.EnvVar, want) {
		t.Fatalf("the Etcd's etcd runs with %v, want %v", current.etcd.Spec.Etcd.EnvVar, want)
	}
	raised := map[string]lodiav1alpha1.Resources{"etcd": figures("256Mi", "8Gi"), "etcd-backup-restore": figures("256Mi", "4Gi")}
	for name, edit := range map[string]map[string]lodiav1alpha1.Resources{"a class edit": defaults, "a configuration edit": raised, "both defaults emptied": nil} {
		t.Run(name, func(t *testing.T) {
			kept, _ := e.Render(cp, nil, "", 1, current, nil, nil, 1, edit)
			if !equality.Semantic.DeepEqual(kept.etcd.Spec, current.etcd.Spec) {
				t.Errorf("while its class waits the Etcd's spec becomes %+v, want %+v", kept.etcd.Spec, current.etcd.Spec)
			}
		})
	}
}

func TestACopyOfTheStoredEtcdTakesNoneOfItsManagedFields(t *testing.T) {
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a"}}
	current := &druidv1alpha1.Etcd{ObjectMeta: metav1.ObjectMeta{Name: "dev-etcd", Namespace: "team-a", ManagedFields: []metav1.ManagedFieldsEntry{
		{Manager: "lodia/controlplane", Operation: metav1.ManagedFieldsOperationApply, FieldsV1: metav1.NewFieldsV1(`"a digest"`)},
	}}}
	current.Spec.Etcd.ClientUrlTLS, current.Spec.Etcd.PeerUrlTLS, current.Spec.Backup.TLS = &druidv1alpha1.TLSConfig{}, &druidv1alpha1.PeerTLSConfig{}, &druidv1alpha1.TLSConfig{}
	content, err := (&Engine{}).Copy(cp, &Store{etcd: current}, nil, 1).Content()
	if err != nil {
		t.Fatal(err)
	}
	if kept := content.GetManagedFields(); len(kept) > 0 {
		t.Errorf("the apply of a copy carries the managed fields %+v", kept)
	}
}

func TestTheEtcdsResourcesMergeOverTheDefaultsAndItsGoRuntimeFollowsItsLimit(t *testing.T) {
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team-a", UID: "5e1f7c3a-0000-4000-8000-000000000001"}}
	defaults := map[string]lodiav1alpha1.Resources{"etcd": figures("128Mi", "2Gi"), "etcd-backup-restore": figures("96Mi", "1Gi")}
	requirements := func(cpu, memory, limit string) *corev1.ResourceRequirements {
		r := &corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu)}, Limits: corev1.ResourceList{}}
		if memory != "" {
			r.Requests[corev1.ResourceMemory] = resource.MustParse(memory)
		}
		if limit != "" {
			r.Limits[corev1.ResourceMemory] = resource.MustParse(limit)
		}
		return r
	}
	for _, c := range []struct {
		name         string
		settings     *lodiav1alpha1.EtcdSettings
		defaults     map[string]lodiav1alpha1.Resources
		etcd, backup *corev1.ResourceRequirements
		env          []corev1.EnvVar
	}{
		{"a class without spec.etcd takes the defaults", nil, defaults, requirements("50m", "128Mi", "2Gi"), requirements("50m", "96Mi", "1Gi"), []corev1.EnvVar{{Name: "GOMEMLIMIT", Value: "1932735276"}}},
		{
			"a class naming a memory limit alone drops the default's memory request",
			&lodiav1alpha1.EtcdSettings{Resources: &lodiav1alpha1.Resources{Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("4Gi")}}},
			defaults, requirements("50m", "", "4Gi"), requirements("50m", "96Mi", "1Gi"), []corev1.EnvVar{{Name: "GOMEMLIMIT", Value: "3865470561"}},
		},
		{
			"the sidecar's figures come from sidecarResources alone",
			&lodiav1alpha1.EtcdSettings{SidecarResources: &lodiav1alpha1.Resources{Requests: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("200Mi")}, Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("1536Mi")}}},
			defaults, requirements("50m", "128Mi", "2Gi"), requirements("50m", "200Mi", "1536Mi"), []corev1.EnvVar{{Name: "GOMEMLIMIT", Value: "1932735276"}},
		},
		{
			"a zero memory limit sets no GOMEMLIMIT",
			&lodiav1alpha1.EtcdSettings{Resources: &lodiav1alpha1.Resources{Requests: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("0")}, Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("0")}}},
			defaults, requirements("50m", "0", "0"), requirements("50m", "96Mi", "1Gi"), nil,
		},
		{"empty defaults set no resources and no GOMEMLIMIT", nil, map[string]lodiav1alpha1.Resources{"etcd": {}, "etcd-backup-restore": {}}, &corev1.ResourceRequirements{}, &corev1.ResourceRequirements{}, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			class := &lodiav1alpha1.DatastoreClass{
				ObjectMeta: metav1.ObjectMeta{Name: "standard", UID: "c1a55000-0000-4000-8000-000000000001", Generation: 1},
				Spec:       lodiav1alpha1.DatastoreClassSpec{Storage: lodiav1alpha1.EtcdStorage{Size: resource.MustParse("20Gi")}, Etcd: c.settings},
			}
			rendered, _ := (&Engine{}).Render(cp, class, "", 1, nil, nil, nil, 1, c.defaults)
			spec := rendered.etcd.Spec
			if !equality.Semantic.DeepEqual(spec.Etcd.Resources, c.etcd) {
				t.Errorf("spec.etcd.resources is %v, want %v", spec.Etcd.Resources, c.etcd)
			}
			if !equality.Semantic.DeepEqual(spec.Backup.Resources, c.backup) {
				t.Errorf("spec.backup.resources is %v, want %v", spec.Backup.Resources, c.backup)
			}
			if !slices.Equal(spec.Etcd.EnvVar, c.env) {
				t.Errorf("spec.etcd.env is %v, want %v", spec.Etcd.EnvVar, c.env)
			}
			if spec.Backup.EnvVar != nil {
				t.Errorf("spec.backup.env is %v, want none", spec.Backup.EnvVar)
			}
		})
	}
}
