// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package etcd renders the objects of a tenant's etcd, and reads back what it has rendered.
package etcd

import (
	"fmt"
	"net"
	"path"
	"slices"
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/goruntime"
	"go.lodia.io/lodia/internal/podsecurity"
)

// ContainerName is for whoever reads how etcd runs in a member's pod.
const ContainerName = "etcd"

const (
	binaryVolume = "bin"
	ownVolume    = "own"
	wordVolume   = "word"

	binaryDir = "/run/lodia"
	claimDir  = "/var/lib/etcd"
	ownDir    = "/var/lib/lodia"
	filesDir  = "/etc/lodia"
	wordFile  = "start"

	quotaFlag = "--quota-backend-bytes="
)

// The Secrets that the pods mount, each under the name of its role.
var mounted = []contract.EtcdCertificateRole{contract.EtcdCARole, contract.EtcdServerRole, contract.EtcdPeerRole}

// Inputs are what the StatefulSet is rendered from.
type Inputs struct {
	ControlPlane *lodiav1alpha1.ControlPlane
	// Class may be nil beside a Stored StatefulSet alone, which then keeps what the class and Defaults gave it.
	Class *lodiav1alpha1.DatastoreClass
	// Defaults are the operator configuration's defaults.resources.
	Defaults map[string]lodiav1alpha1.Resources
	// Generation is of etcd's certificates.
	Generation int
	// Members is 1 or 3.
	Members int32
	// HelperImage has lodia-etcd, and EtcdImage is upstream's.
	HelperImage, EtcdImage string
	// Revision is the operator's.
	Revision string
	// Stored is nil where none was found, and the apply then creates one and changes none that stands after all.
	Stored *appsv1.StatefulSet
	// Claims are those that are left under the names of this etcd's, whosever they are.
	// One that is being deleted belongs among them, since it holds data until it is gone.
	Claims []corev1.PersistentVolumeClaim
}

// StatefulSet leaves out spec.replicas and the annotations that the members' controller writes.
// An apply that named one would take it over, and its next one could delete the pod of a member that votes.
func StatefulSet(in Inputs) (*appsv1.StatefulSet, error) {
	cp, stored := in.ControlPlane, in.Stored
	set := newStatefulSet(cp)
	var from given
	if in.Class != nil {
		from = givenBy(in.Class, in.Defaults)
	} else {
		from = keptBy(stored)
	}
	set.Annotations = map[string]string{
		lodiav1alpha1.EtcdMembersAnnotation:              strconv.Itoa(int(in.Members)),
		lodiav1alpha1.OperatorRevisionAnnotation:         in.Revision,
		lodiav1alpha1.DatastoreClassAnnotation:           from.class.Name,
		lodiav1alpha1.DatastoreClassUIDAnnotation:        string(from.class.UID),
		lodiav1alpha1.DatastoreClassGenerationAnnotation: strconv.FormatInt(from.class.Generation, 10),
	}
	set.Spec = appsv1.StatefulSetSpec{
		ServiceName: contract.EtcdName(cp.Name),
		Selector:    &metav1.LabelSelector{MatchLabels: PodLabels(cp.Name)},
		// Else a member that is not ready would keep those after it without a pod
		// (k8s.io/api@v0.37.4 apps/v1/types.go).
		PodManagementPolicy: appsv1.ParallelPodManagement,
		UpdateStrategy:      appsv1.StatefulSetUpdateStrategy{Type: appsv1.OnDeleteStatefulSetStrategyType},
		PersistentVolumeClaimRetentionPolicy: &appsv1.StatefulSetPersistentVolumeClaimRetentionPolicy{
			WhenDeleted: appsv1.RetainPersistentVolumeClaimRetentionPolicyType,
			WhenScaled:  appsv1.RetainPersistentVolumeClaimRetentionPolicyType,
		},
		Template: podTemplate(in, from),
	}
	if stored != nil {
		// An apply with a UID creates nothing, so a pass whose cache still holds a deleted one brings none back
		// (k8s.io/apiserver@v0.37.4 pkg/endpoints/handlers/patch.go#L608-L618).
		// With the version it conflicts once another has written, else it would put an older class back, or name certificates that are gone.
		set.UID, set.ResourceVersion = stored.UID, stored.ResourceVersion
		// An apply that leaves the birth out removes it, and one of another claim template is refused
		// (https://github.com/kubernetes/kubernetes/blob/v1.37.4/pkg/apis/apps/validation/validation.go#L262).
		copyAnnotation(set, stored, lodiav1alpha1.EtcdBirthAnnotation)
		set.Spec.VolumeClaimTemplates = stored.DeepCopy().Spec.VolumeClaimTemplates
		return set, nil
	}
	// The create of an earlier pass can land after this one has looked, and an apply over it would change its birth.
	// No stored object has version 1, so beside one the apply conflicts, and where none stands the API server ignores the version
	// (k8s.io/apiserver@v0.37.4 pkg/registry/generic/registry/store.go#L730-L810,
	// https://github.com/etcd-io/etcd/blob/v3.7.5/server/storage/mvcc/kvstore.go#L104).
	set.ResourceVersion = "1"
	set.Spec.VolumeClaimTemplates = []corev1.PersistentVolumeClaim{claimTemplate(cp, in.Class)}
	// On a claim that is left the members start, and no birth may put an empty cluster in the place of its data.
	if len(in.Claims) == 0 {
		birth, err := Birth{From: etcdpage.FromEmpty}.annotation()
		if err != nil {
			return nil, fmt.Errorf("write the annotation %s: %w", lodiav1alpha1.EtcdBirthAnnotation, err)
		}
		set.Annotations[lodiav1alpha1.EtcdBirthAnnotation] = birth
	}
	return set, nil
}

// HeldStatefulSet is stored on another generation of etcd's certificates, for a pass that may change nothing else.
func HeldStatefulSet(cp *lodiav1alpha1.ControlPlane, stored *appsv1.StatefulSet, generation int) *appsv1.StatefulSet {
	set := newStatefulSet(cp)
	// From a stale cache it conflicts, and writes no older spec back.
	set.UID, set.ResourceVersion = stored.UID, stored.ResourceVersion
	// An apply that leaves one of these out removes it.
	for _, key := range []string{
		lodiav1alpha1.EtcdBirthAnnotation, lodiav1alpha1.EtcdMembersAnnotation, lodiav1alpha1.OperatorRevisionAnnotation,
		lodiav1alpha1.DatastoreClassAnnotation, lodiav1alpha1.DatastoreClassUIDAnnotation, lodiav1alpha1.DatastoreClassGenerationAnnotation,
	} {
		copyAnnotation(set, stored, key)
	}
	set.Spec = stored.DeepCopy().Spec
	set.Spec.Replicas = nil
	volumes := set.Spec.Template.Spec.Volumes
	for i := range volumes {
		if secret := volumes[i].Secret; secret != nil {
			secret.SecretName = contract.EtcdCertificateSecretName(cp.Name, contract.EtcdCertificateRole(volumes[i].Name), generation)
		}
	}
	return set
}

func newStatefulSet(cp *lodiav1alpha1.ControlPlane) *appsv1.StatefulSet {
	return &appsv1.StatefulSet{
		TypeMeta:   metav1.TypeMeta{APIVersion: appsv1.SchemeGroupVersion.String(), Kind: "StatefulSet"},
		ObjectMeta: objectMeta(cp, contract.EtcdName(cp.Name)),
	}
}

func copyAnnotation(set, stored *appsv1.StatefulSet, key string) {
	if value, ok := stored.Annotations[key]; ok {
		metav1.SetMetaDataAnnotation(&set.ObjectMeta, key, value)
	}
}

func objectMeta(cp *lodiav1alpha1.ControlPlane, name string) metav1.ObjectMeta {
	return metav1.ObjectMeta{
		Name:            name,
		Namespace:       cp.Namespace,
		Labels:          map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name},
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(cp, lodiav1alpha1.GroupVersion.WithKind("ControlPlane"))},
	}
}

// PodLabels are for whoever lists the members' pods.
func PodLabels(cp string) map[string]string {
	return map[string]string{lodiav1alpha1.ControlPlaneLabel: cp, lodiav1alpha1.ComponentLabel: lodiav1alpha1.EtcdComponent}
}

func claimTemplate(cp *lodiav1alpha1.ControlPlane, class *lodiav1alpha1.DatastoreClass) corev1.PersistentVolumeClaim {
	storage := class.Spec.Storage
	claim := corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:        contract.EtcdClaimTemplate,
			Labels:      PodLabels(cp.Name),
			Annotations: map[string]string{lodiav1alpha1.DatastoreClassAnnotation: class.Name},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: storage.Size.DeepCopy()}},
		},
	}
	claim.Labels[lodiav1alpha1.ControlPlaneUIDLabel] = string(cp.UID)
	if storage.StorageClassName != "" {
		claim.Spec.StorageClassName = new(storage.StorageClassName)
	}
	return claim
}

// given is all that a class and the operator's defaults give a StatefulSet that stands, and what it keeps without a class.
type given struct {
	class             lodiav1alpha1.DatastoreClassStatus
	quota             resource.Quantity
	resources         corev1.ResourceRequirements
	nodeSelector      map[string]string
	tolerations       []corev1.Toleration
	priorityClassName string
}

func givenBy(class *lodiav1alpha1.DatastoreClass, defaults map[string]lodiav1alpha1.Resources) given {
	settings := ptr.Deref(class.Spec.Etcd, lodiav1alpha1.EtcdSettings{})
	placement := ptr.Deref(class.Spec.Placement, lodiav1alpha1.Placement{})
	return given{
		class: lodiav1alpha1.DatastoreClassStatus{
			Name:                     class.Name,
			DatastoreClassGeneration: lodiav1alpha1.DatastoreClassGeneration{UID: class.UID, Generation: class.Generation},
		},
		quota:             ptr.Deref(settings.QuotaBackendBytes, resource.MustParse(lodiav1alpha1.DefaultQuotaBackendBytes)),
		resources:         settings.Resources.Requirements(defaults[contract.EtcdResources]),
		nodeSelector:      placement.PodNodeSelector(),
		tolerations:       placement.PodTolerations(),
		priorityClassName: placement.PriorityClassName,
	}
}

func keptBy(stored *appsv1.StatefulSet) given {
	pod := stored.DeepCopy().Spec.Template.Spec
	return given{
		class:             RecordedClass(stored),
		quota:             *Quota(stored),
		resources:         Resources(stored),
		nodeSelector:      pod.NodeSelector,
		tolerations:       pod.Tolerations,
		priorityClassName: pod.PriorityClassName,
	}
}

// podTemplate holds nothing of the operator's revision, or a release that renders nothing new would roll every etcd.
func podTemplate(in Inputs, from given) corev1.PodTemplateSpec {
	cp := in.ControlPlane
	pod := corev1.PodSpec{
		InitContainers:               []corev1.Container{install(in.HelperImage)},
		Containers:                   []corev1.Container{etcd(cp, in.EtcdImage, from)},
		Volumes:                      volumes(cp.Name, in.Generation),
		AutomountServiceAccountToken: new(false),
		EnableServiceLinks:           new(false),
		// The helper has etcd serve on for 13.5 s of it, and then gives it 20 s to end.
		TerminationGracePeriodSeconds: new(int64(45)),
		NodeSelector:                  from.nodeSelector,
		Tolerations:                   from.tolerations,
		PriorityClassName:             from.priorityClassName,
	}
	podsecurity.Restricted(&pod)
	// By its default the kubelet opens etcd's private files to the group at every mount
	// (https://github.com/kubernetes/kubernetes/blob/v1.37.4/pkg/volume/volume_linux.go#L156-L189).
	pod.SecurityContext.FSGroup = new(int64(65532))
	pod.SecurityContext.FSGroupChangePolicy = new(corev1.FSGroupChangeOnRootMismatch)
	template := corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: PodLabels(cp.Name)}, Spec: pod}
	if in.Members == 1 {
		// An autoscaler that takes the node of a single member stops the tenant
		// (https://github.com/kubernetes/autoscaler/blob/cluster-autoscaler-1.35.0/cluster-autoscaler/FAQ.md,
		// https://github.com/kubernetes-sigs/karpenter/blob/v1.16.0/pkg/apis/v1/labels.go#L55).
		template.Annotations = map[string]string{
			"cluster-autoscaler.kubernetes.io/safe-to-evict": "false",
			"karpenter.sh/do-not-disrupt":                    "true",
		}
		return template
	}
	var emptyDirs []string
	for _, v := range pod.Volumes {
		if v.EmptyDir != nil {
			emptyDirs = append(emptyDirs, v.Name)
		}
	}
	// Without it cluster-autoscaler keeps the node of a pod with an emptyDir
	// (https://github.com/kubernetes/autoscaler/blob/cluster-autoscaler-1.35.0/cluster-autoscaler/FAQ.md).
	template.Annotations = map[string]string{"cluster-autoscaler.kubernetes.io/safe-to-evict-local-volumes": strings.Join(emptyDirs, ",")}
	template.Spec.TopologySpreadConstraints = spread(cp.Spec.HighAvailability.FailureTolerance, PodLabels(cp.Name))
	return template
}

func install(image string) corev1.Container {
	// What it writes stays in its memory until the disk has it, beside the program that it reads.
	resources := corev1.ResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("10m"), corev1.ResourceMemory: resource.MustParse("16Mi")},
		Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("128Mi")},
	}
	return corev1.Container{
		Name:                     "install",
		Image:                    image,
		Args:                     []string{"install", binaryDir},
		Env:                      goruntime.Env(resources),
		Resources:                resources,
		TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
		VolumeMounts:             []corev1.VolumeMount{{Name: binaryVolume, MountPath: binaryDir}},
	}
}

func etcd(cp *lodiav1alpha1.ControlPlane, image string, from given) corev1.Container {
	ownField := func(name, field string) corev1.EnvVar {
		return corev1.EnvVar{Name: name, ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: field}}}
	}
	mounts := []corev1.VolumeMount{
		{Name: contract.EtcdClaimTemplate, MountPath: claimDir},
		{Name: ownVolume, MountPath: ownDir},
		{Name: binaryVolume, MountPath: binaryDir, ReadOnly: true},
		// Never by subPath: a file that is mounted so gets no update
		// (https://kubernetes.io/docs/tasks/inject-data-application/downward-api-volume-expose-pod-information/).
		{Name: wordVolume, MountPath: path.Join(filesDir, wordVolume), ReadOnly: true},
	}
	for _, role := range mounted {
		mounts = append(mounts, corev1.VolumeMount{Name: string(role), MountPath: path.Join(filesDir, string(role)), ReadOnly: true})
	}
	helper := []string{
		path.Join(binaryDir, "lodia-etcd"), "start",
		"--control-plane=" + string(cp.UID),
		"--pod=$(POD_UID)",
		"--word=" + path.Join(filesDir, wordVolume, wordFile),
		"--own=" + ownDir,
		"--page=:" + strconv.Itoa(etcdpage.PortHelper),
		"--members=" + strings.Join(clients(cp), ","),
		"--", "/usr/local/bin/etcd",
	}
	// The helper answers for an etcd that still starts, so there is no startup probe.
	probe := func(path string, period, failures int32) *corev1.Probe {
		return &corev1.Probe{
			ProbeHandler:     corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: path, Port: intstr.FromInt32(etcdpage.PortHelper)}},
			PeriodSeconds:    period,
			TimeoutSeconds:   15,
			FailureThreshold: failures,
		}
	}
	return corev1.Container{
		Name:           ContainerName,
		Image:          image,
		Command:        append(helper, flags(cp, from.quota)...),
		Env:            append(goruntime.EtcdEnv(from.resources), ownField("POD_NAME", "metadata.name"), ownField("POD_UID", "metadata.uid")),
		Resources:      from.resources,
		ReadinessProbe: probe("/readyz", 1, 3),
		LivenessProbe:  probe("/livez", 10, 8),
		VolumeMounts:   mounts,
		Ports: []corev1.ContainerPort{
			{Name: clientPort, ContainerPort: etcdpage.PortClients},
			{Name: peerPort, ContainerPort: etcdpage.PortPeers},
			{Name: metricsPort, ContainerPort: etcdpage.PortHelper},
		},
	}
}

// flags lack --initial-cluster, its state and its token, which the helper adds.
func flags(cp *lodiav1alpha1.ControlPlane, quota resource.Quantity) []string {
	at := func(scheme, host string, port int) string {
		return scheme + "://" + net.JoinHostPort(host, strconv.Itoa(port))
	}
	file := func(role contract.EtcdCertificateRole, key string) string {
		return path.Join(filesDir, string(role), key)
	}
	ca := file(contract.EtcdCARole, lodiav1alpha1.CACertKey)
	return []string{
		"--name=$(POD_NAME)",
		"--data-dir=" + path.Join(claimDir, "data"),
		"--listen-client-urls=" + at("https", "0.0.0.0", etcdpage.PortClients),
		"--advertise-client-urls=" + clientOf(cp, "$(POD_NAME)"),
		// Without it the port of the clients serves HTTP beside gRPC
		// (https://github.com/etcd-io/etcd/blob/v3.7.5/server/embed/config.go#L612-L619).
		"--listen-client-http-urls=" + at("https", "127.0.0.1", etcdpage.PortHTTP),
		"--listen-peer-urls=" + at("https", "0.0.0.0", etcdpage.PortPeers),
		"--initial-advertise-peer-urls=" + at("https", contract.EtcdMemberHost(cp.Namespace, cp.Name, "$(POD_NAME)"), etcdpage.PortPeers),
		"--listen-metrics-urls=" + at("http", "127.0.0.1", etcdpage.PortMetrics),
		"--cert-file=" + file(contract.EtcdServerRole, lodiav1alpha1.TLSCertKey),
		"--key-file=" + file(contract.EtcdServerRole, lodiav1alpha1.TLSPrivateKeyKey),
		"--trusted-ca-file=" + ca,
		"--client-cert-auth=true",
		"--peer-cert-file=" + file(contract.EtcdPeerRole, lodiav1alpha1.TLSCertKey),
		"--peer-key-file=" + file(contract.EtcdPeerRole, lodiav1alpha1.TLSPrivateKeyKey),
		"--peer-trusted-ca-file=" + ca,
		"--peer-client-cert-auth=true",
		// Both count entries, whatever their size: those that etcd applies until its next snapshot on disk, and those that it keeps in memory
		// (https://github.com/etcd-io/etcd/blob/v3.7.5/server/etcdserver/server.go#L1233-L1235,
		// https://github.com/etcd-io/etcd/blob/v3.7.5/server/etcdserver/server.go#L2146-L2176).
		"--snapshot-count=1000",
		"--snapshot-catchup-entries=1000",
		"--feature-gates=InitialCorruptCheck=true",
		quotaFlag + strconv.FormatInt(quota.Value(), 10),
	}
}

func volumes(cp string, generation int) []corev1.Volume {
	out := []corev1.Volume{
		{Name: binaryVolume, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		// On the disk, since what it holds has to outlive a restart of the node.
		{Name: ownVolume, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		{Name: wordVolume, VolumeSource: corev1.VolumeSource{DownwardAPI: &corev1.DownwardAPIVolumeSource{Items: []corev1.DownwardAPIVolumeFile{{
			Path: wordFile, FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.annotations['" + lodiav1alpha1.EtcdStartAnnotation + "']"},
		}}}}},
	}
	for _, role := range mounted {
		out = append(out, corev1.Volume{Name: string(role), VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: contract.EtcdCertificateSecretName(cp, role, generation)}}})
	}
	return out
}

func spread(tolerance lodiav1alpha1.FailureTolerance, labels map[string]string) []corev1.TopologySpreadConstraint {
	keys := []string{corev1.LabelHostname}
	if tolerance == "Zone" {
		keys = append(keys, corev1.LabelTopologyZone)
	}
	var out []corev1.TopologySpreadConstraint
	for _, key := range keys {
		out = append(out, corev1.TopologySpreadConstraint{
			MaxSkew:           1,
			TopologyKey:       key,
			WhenUnsatisfiable: corev1.DoNotSchedule,
			LabelSelector:     &metav1.LabelSelector{MatchLabels: labels},
			// Else two domains could take all three members.
			MinDomains:       new(int32(3)),
			NodeTaintsPolicy: new(corev1.NodeInclusionPolicyHonor),
		})
	}
	return out
}

// CertificateGeneration is the one whose Secrets the template names, and 0 where it names none.
func CertificateGeneration(cp string, set *appsv1.StatefulSet) int {
	for _, name := range Secrets(set) {
		if generation, ok := contract.ParseEtcdCertificateSecretName(cp, name); ok {
			return generation
		}
	}
	return 0
}

// Secrets are those that the template mounts.
func Secrets(set *appsv1.StatefulSet) []string {
	var names []string
	for _, v := range set.Spec.Template.Spec.Volumes {
		if v.Secret != nil {
			names = append(names, v.Secret.SecretName)
		}
	}
	slices.Sort(names)
	return names
}

// Quota is nil where the template names none.
func Quota(set *appsv1.StatefulSet) *resource.Quantity { return QuotaOf(set.Spec.Template.Spec) }

// QuotaOf is nil where a member's pod names none.
func QuotaOf(pod corev1.PodSpec) *resource.Quantity {
	for _, arg := range container(pod).Command {
		if value, ok := strings.CutPrefix(arg, quotaFlag); ok {
			if n, err := strconv.ParseInt(value, 10, 64); err == nil {
				return resource.NewQuantity(n, resource.BinarySI)
			}
		}
	}
	return nil
}

// Resources are etcd's own.
func Resources(set *appsv1.StatefulSet) corev1.ResourceRequirements {
	resources := container(set.Spec.Template.Spec).Resources
	return *resources.DeepCopy()
}

func container(pod corev1.PodSpec) corev1.Container {
	for _, c := range pod.Containers {
		if c.Name == ContainerName {
			return c
		}
	}
	return corev1.Container{}
}
