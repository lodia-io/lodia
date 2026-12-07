// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads

import (
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
)

func auditedTenant(audit lodiav1alpha1.Audit) rendering {
	cp := &lodiav1alpha1.ControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "dev", Namespace: "team"},
		Spec: lodiav1alpha1.ControlPlaneSpec{
			Version:    "v1.37.1",
			Endpoint:   lodiav1alpha1.Endpoint{NodePort: &lodiav1alpha1.NodePortEndpoint{}},
			Networking: lodiav1alpha1.Networking{ServiceCIDRs: []lodiav1alpha1.CIDR{"10.96.0.0/16"}, PodCIDRs: []lodiav1alpha1.CIDR{"10.244.0.0/16"}},
			APIServer:  &lodiav1alpha1.APIServer{Audit: audit},
		},
	}
	return rendering{cp: cp, tunnelImage: "registry.example/lodia-tunnel:test", endpoint: &lodiav1alpha1.EndpointStatus{}, etcd: []lodiav1alpha1.HostPort{{Host: "dev-etcd-client.team.svc", Port: 2379}}, issuers: []string{defaultURL}}
}

func TestAnAuditedAPIServerWritesItsEventsToAFileTheLastSidecarCopies(t *testing.T) {
	r := auditedTenant(designsPolicy())
	r.defaults = map[string]lodiav1alpha1.Resources{"audit": {
		Requests: corev1.ResourceList{corev1.ResourceEphemeralStorage: resource.MustParse("1Gi")},
		Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("64Mi")},
	}}
	pod := r.apiServer().Spec.Template.Spec
	flags := flagsOf(pod.Containers[0].Command)
	for name, want := range map[string]string{
		"audit-policy-file":          "/etc/lodia/audit-policy/audit-policy.json",
		"audit-log-path":             "/var/log/kube-apiserver/audit.log",
		"audit-log-maxsize":          "100",
		"audit-log-maxbackup":        "4",
		"audit-log-maxage":           "0",
		"audit-log-truncate-enabled": "true",
	} {
		if flags[name] != want {
			t.Errorf("--%s is %q, want %q", name, flags[name], want)
		}
	}
	for name := range flags {
		if strings.HasPrefix(name, "audit-") && !slices.Contains([]string{"audit-policy-file", "audit-log-path", "audit-log-maxsize", "audit-log-maxbackup", "audit-log-maxage", "audit-log-truncate-enabled"}, name) {
			t.Errorf("kube-apiserver runs with --%s", name)
		}
	}
	mounts := map[string]corev1.VolumeMount{}
	for _, m := range pod.Containers[0].VolumeMounts {
		mounts[m.Name] = m
	}
	if m := mounts["audit-policy"]; m.MountPath != "/etc/lodia/audit-policy" || !m.ReadOnly {
		t.Errorf("kube-apiserver mounts the policy as %+v", m)
	}
	if m := mounts["audit-log"]; m.MountPath != "/var/log/kube-apiserver" || m.ReadOnly {
		t.Errorf("kube-apiserver mounts its log directory as %+v", m)
	}
	volumes := map[string]corev1.Volume{}
	for _, v := range pod.Volumes {
		volumes[v.Name] = v
	}
	if v := volumes["audit-log"]; v.EmptyDir == nil || v.EmptyDir.SizeLimit != nil {
		t.Errorf("the log directory is %+v, want an emptyDir without a sizeLimit", v)
	}
	if v := volumes["audit-policy"]; v.ConfigMap == nil || v.ConfigMap.Name != "dev-audit-policy" {
		t.Errorf("the policy is %+v, want the ConfigMap dev-audit-policy", v)
	}
	last := pod.InitContainers[len(pod.InitContainers)-1]
	want := corev1.Container{
		Name:                     "audit",
		Image:                    "registry.example/lodia-tunnel:test",
		RestartPolicy:            new(corev1.ContainerRestartPolicyAlways),
		Args:                     []string{"audit", "--file=/var/log/kube-apiserver/audit.log", "--position=/var/log/kube-apiserver/position.json"},
		TerminationMessagePolicy: corev1.TerminationMessageReadFile,
		Resources:                corev1.ResourceRequirements{Requests: r.defaults["audit"].Requests, Limits: r.defaults["audit"].Limits},
		VolumeMounts:             []corev1.VolumeMount{{Name: "audit-log", MountPath: "/var/log/kube-apiserver"}},
	}
	last.SecurityContext, last.Env = nil, nil
	if !equality.Semantic.DeepEqual(last, want) {
		t.Errorf("the last init container is\n%+v\nwant\n%+v", last, want)
	}
	for _, c := range pod.InitContainers[:len(pod.InitContainers)-1] {
		if c.Name == "audit" {
			t.Errorf("the audit container is not the last of %d init containers", len(pod.InitContainers))
		}
	}
}

func TestAnAPIServerWithoutAuditHasNoneOfIt(t *testing.T) {
	r := auditedTenant(lodiav1alpha1.Audit{})
	pod := r.apiServer().Spec.Template.Spec
	for name := range flagsOf(pod.Containers[0].Command) {
		if strings.HasPrefix(name, "audit-") {
			t.Errorf("kube-apiserver runs with --%s", name)
		}
	}
	for _, c := range pod.InitContainers {
		if c.Name == "audit" {
			t.Error("the pod runs the audit container")
		}
	}
	for _, v := range pod.Volumes {
		if strings.HasPrefix(v.Name, "audit") {
			t.Errorf("the pod has the volume %s", v.Name)
		}
	}
	written, hashed, err := configMaps(r.cp)
	if err != nil {
		t.Fatal(err)
	}
	if named(written, r.cp, "audit-policy") != nil || named(hashed, r.cp, "audit-policy") != nil {
		t.Error("Workloads renders the audit policy's ConfigMap")
	}
}

func TestThePolicyRollsTheAPIServerAlone(t *testing.T) {
	audited := auditedTenant(designsPolicy())
	_, with, err := configMaps(audited.cp)
	if err != nil {
		t.Fatal(err)
	}
	other := designsPolicy()
	other.Policy.Rules[2].Level = "Request"
	_, edited, err := configMaps(auditedTenant(other).cp)
	if err != nil {
		t.Fatal(err)
	}
	_, without, err := configMaps(auditedTenant(lodiav1alpha1.Audit{}).cp)
	if err != nil {
		t.Fatal(err)
	}
	before, after, none := restartHashes("dev", nil, with), restartHashes("dev", nil, edited), restartHashes("dev", nil, without)
	if after[apiServer] == before[apiServer] || none[apiServer] == before[apiServer] || after[controllerManager] != before[controllerManager] || none[controllerManager] != before[controllerManager] {
		t.Errorf("the restart hashes are %v with the policy, %v with another and %v without one: want the API server's alone to change", before, after, none)
	}
}

func TestTheAuditContainerTakesTheDefaultsOfItsName(t *testing.T) {
	if !slices.Contains(contract.ResourceContainers(), "audit") {
		t.Errorf("the defaults' containers are %v, without audit", contract.ResourceContainers())
	}
}

func TestTheRehearsalsCopyLoadsThePolicyAndRecordsNothing(t *testing.T) {
	r := copyRendering(t, auditedTenant(designsPolicy()).cp, lodiav1alpha1.EndpointStatus{})
	pod := r.rehearsalCopy("v1.37.1", 3, resource.MustParse("4Gi"), members(t)).Spec
	flags := flagsOf(pod.Containers[0].Command)
	if flags["audit-policy-file"] != "/etc/lodia/audit-policy/audit-policy.json" {
		t.Errorf("the copy's --audit-policy-file is %q", flags["audit-policy-file"])
	}
	for name := range flags {
		if strings.HasPrefix(name, "audit-log-") {
			t.Errorf("the copy runs with --%s", name)
		}
	}
	for _, c := range append(slices.Clone(pod.InitContainers), pod.Containers...) {
		if c.Name == "audit" {
			t.Error("the copy runs the audit container")
		}
	}
	var mounted, volumes []string
	for _, m := range pod.Containers[0].VolumeMounts {
		mounted = append(mounted, m.Name)
	}
	for _, v := range pod.Volumes {
		volumes = append(volumes, v.Name)
	}
	if !slices.Contains(mounted, "audit-policy") || slices.Contains(mounted, "audit-log") || !slices.Contains(volumes, "audit-policy") || slices.Contains(volumes, "audit-log") {
		t.Errorf("the copy's API server mounts %v of the volumes %v, want the policy and no log directory", mounted, volumes)
	}
}
