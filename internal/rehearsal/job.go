// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package rehearsal

import (
	"slices"
	"strconv"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/goruntime"
	"go.lodia.io/lodia/internal/podsecurity"
	"go.lodia.io/lodia/internal/versions"
)

const (
	dir      = "/rehearsal"
	binary   = dir + "/lodia"
	data     = dir + "/data"
	fetchFor = 10 * time.Minute

	jobUIDEnv    = "JOB_UID"
	caVolume     = "etcd-ca"
	caDir        = "/etc/lodia/" + caVolume
	clientVolume = "etcd-client"
	clientDir    = "/etc/lodia/" + clientVolume

	// Deadline ends a Job that runs for long, also where the Job controller does not.
	Deadline = time.Hour
	// attempts are how often a pod that ends without an answer runs, and the ends with 4 that say that the copy does not start.
	attempts = 3
)

// Restore is a rehearsal of a restore from the copy at Place.
type Restore struct {
	Name, Namespace, ControlPlane string
	Owner                         metav1.OwnerReference
	OperatorImage                 string
	Sidecar                       *etcddruid.Sidecar
	Place                         lodiav1alpha1.SnapshotLocation
	MarkKey                       string
	// MarkValue is empty where Live is set: the mark's value is then the Job's own UID.
	MarkValue string
	// Live is the etcd that the copy is held against, and nil where the copy alone is checked.
	Live *etcddruid.Client
	// Database is the size of the sampled etcd, which the pod asks the node's disk for, if there is a sample.
	Database *int64
}

func Labels(cp string) map[string]string {
	return map[string]string{
		lodiav1alpha1.ControlPlaneLabel: cp,
		lodiav1alpha1.ComponentLabel:    lodiav1alpha1.RehearsalComponent,
		contract.RehearsalLabel:         contract.RestoreRehearsal,
	}
}

// Job is created suspended, and Places resumes it.
func (r Restore) Job() *batchv1.Job {
	volume := corev1.VolumeMount{Name: "rehearsal", MountPath: dir}
	install := corev1.Container{
		Name:         "install",
		Image:        r.OperatorImage,
		Args:         []string{"rehearse", "install", binary},
		Env:          goruntime.Env(r.Sidecar.Resources),
		Resources:    withoutDisk(r.Sidecar.Resources),
		VolumeMounts: []corev1.VolumeMount{volume},
	}
	fetch := corev1.Container{
		Name:  "fetch",
		Image: r.Sidecar.Image,
		Command: append([]string{binary, "rehearse", "fetch", "--data=" + data, "--for=" + fetchFor.String(), "--"},
			r.Sidecar.Restore(r.Place, data, dir+"/temp", "rehearsal", "http://127.0.0.1:2380")...),
		// The sidecar runs without GOMEMLIMIT for the compaction Job that copies its environment; this container keeps its limit, and nothing copies it.
		Env:          append(slices.Clone(r.Sidecar.Env), goruntime.Env(r.Sidecar.Resources)...),
		Resources:    withoutDisk(r.Sidecar.Resources),
		VolumeMounts: []corev1.VolumeMount{volume, r.Sidecar.Mount},
	}
	check := corev1.Container{
		Name:  "check",
		Image: versions.EtcdImage,
		Command: []string{
			binary, "rehearse", "check",
			"--data=" + data,
			"--quota=" + strconv.FormatInt(r.Sidecar.Quota, 10),
			"--mark-key=" + r.MarkKey,
		},
		Env:          goruntime.Env(r.Sidecar.EtcdResources),
		Resources:    withoutDisk(r.Sidecar.EtcdResources),
		VolumeMounts: []corev1.VolumeMount{volume},
	}
	volumes := []corev1.Volume{{Name: volume.Name, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}, r.Sidecar.Volume}
	if r.Live != nil {
		// A template cannot name the UID of its Job, and the API server labels it with that
		// (https://github.com/kubernetes/kubernetes/blob/v1.37.4/pkg/registry/batch/job/strategy.go#L209-L249).
		check.Env = append(check.Env, corev1.EnvVar{Name: jobUIDEnv, ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.labels['" + batchv1.ControllerUidLabel + "']"}}})
		check.Command = append(check.Command, "--mark-value=$("+jobUIDEnv+")",
			"--live="+r.Live.Endpoint,
			"--cacert="+caDir+"/"+lodiav1alpha1.CACertKey,
			"--cert="+clientDir+"/"+corev1.TLSCertKey,
			"--key="+clientDir+"/"+corev1.TLSPrivateKeyKey)
		check.VolumeMounts = append(check.VolumeMounts,
			corev1.VolumeMount{Name: caVolume, MountPath: caDir, ReadOnly: true},
			corev1.VolumeMount{Name: clientVolume, MountPath: clientDir, ReadOnly: true})
		volumes = append(volumes,
			corev1.Volume{Name: caVolume, VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{
				SecretName: r.Live.CASecret, Items: []corev1.KeyToPath{{Key: r.Live.CAKey, Path: lodiav1alpha1.CACertKey}},
			}}},
			corev1.Volume{Name: clientVolume, VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: r.Live.Certificate}}})
	} else {
		check.Command = append(check.Command, "--mark-value="+r.MarkValue, "--restore-cleanup")
	}
	// The pod is the first to go where a disk fills up, since it uses twice what it asks for: the snapshots, and the database restored from them.
	if r.Database != nil {
		if check.Resources.Requests == nil {
			check.Resources.Requests = corev1.ResourceList{}
		}
		check.Resources.Requests[corev1.ResourceEphemeralStorage] = *resource.NewQuantity(*r.Database, resource.BinarySI)
	}
	pod := corev1.PodSpec{
		RestartPolicy:                corev1.RestartPolicyNever,
		AutomountServiceAccountToken: new(false),
		EnableServiceLinks:           new(false),
		InitContainers:               []corev1.Container{install, fetch},
		Containers:                   []corev1.Container{check},
		Volumes:                      volumes,
		Tolerations:                  r.Sidecar.Tolerations,
		Affinity:                     r.Sidecar.Affinity,
	}
	podsecurity.Restricted(&pod)
	// The store's Secret is readable by its group alone, as Sidecar.Volume says.
	pod.SecurityContext.FSGroup = new(int64(65532))
	labels := Labels(r.ControlPlane)
	return &batchv1.Job{
		TypeMeta:   metav1.TypeMeta{APIVersion: "batch/v1", Kind: "Job"},
		ObjectMeta: metav1.ObjectMeta{Name: r.Name, Namespace: r.Namespace, Labels: labels, OwnerReferences: []metav1.OwnerReference{r.Owner}},
		Spec: batchv1.JobSpec{
			Suspend:               new(true),
			BackoffLimit:          new(int32(attempts - 1)),
			ActiveDeadlineSeconds: new(int64(Deadline / time.Second)),
			PodFailurePolicy: &batchv1.PodFailurePolicy{Rules: []batchv1.PodFailurePolicyRule{
				{Action: batchv1.PodFailurePolicyActionFailJob, OnExitCodes: &batchv1.PodFailurePolicyOnExitCodesRequirement{Operator: batchv1.PodFailurePolicyOnExitCodesOpIn, Values: []int32{exitFailed}}},
				{Action: batchv1.PodFailurePolicyActionIgnore, OnPodConditions: []batchv1.PodFailurePolicyOnPodConditionsPattern{{Type: corev1.DisruptionTarget, Status: corev1.ConditionTrue}}},
			}},
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels}, Spec: pod},
		},
	}
}

// Certificate is the Secret of the client certificate that the Job signs in to the live etcd with.
func Certificate(job *batchv1.Job) string {
	for _, volume := range job.Spec.Template.Spec.Volumes {
		if volume.Name == clientVolume && volume.Secret != nil {
			return volume.Secret.SecretName
		}
	}
	return ""
}

// withoutDisk leaves the pod without a limit on its disk: a limit would end a large restore, where a full disk ends the pod anyway.
func withoutDisk(resources corev1.ResourceRequirements) corev1.ResourceRequirements {
	out := *resources.DeepCopy()
	delete(out.Limits, corev1.ResourceEphemeralStorage)
	delete(out.Requests, corev1.ResourceEphemeralStorage)
	return out
}
