// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcddruid

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

// The names that etcd-druid gives the containers, the store's Secret volume and the store's variable
// (etcd-druid@v0.39.2 internal/common/constants.go#L43-L46, #L71-L72, #L152-L153).
const (
	etcdContainer          = "etcd"
	backupRestoreContainer = "backup-restore"
	storeSecretVolume      = "etcd-backup-secret"
	storageContainerEnv    = "STORAGE_CONTAINER"
)

// etcdbrctl is the entrypoint of the sidecar's image (etcd-backup-restore@v0.45.3 build/Dockerfile#L14-L16).
const etcdbrctl = "/etcdbrctl"

// Sidecar is what the StatefulSet's backup-restore container runs with, so that a Job can restore as a member does.
type Sidecar struct {
	Image string
	// Env reads the store's Secret where Volume and Mount put it.
	Env []corev1.EnvVar
	// Volume is readable by its group alone (etcd-druid@v0.39.2 internal/component/statefulset/builder.go#L885-L891).
	Volume corev1.Volume
	Mount  corev1.VolumeMount
	// Quota is the sidecar's --embedded-etcd-quota-bytes.
	Quota         int64
	Resources     corev1.ResourceRequirements
	EtcdResources corev1.ResourceRequirements
	Tolerations   []corev1.Toleration
	Affinity      *corev1.Affinity
}

// Sidecar is nil for a StatefulSet that does not exist yet, or whose sidecar has no store.
// The cache does not hold the StatefulSet, so reader must not be it.
func (e *Engine) Sidecar(ctx context.Context, reader client.Reader, cp *lodiav1alpha1.ControlPlane) (*Sidecar, error) {
	sts := &appsv1.StatefulSet{}
	if err := reader.Get(ctx, etcdKey(cp), sts); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read StatefulSet %s: %w", etcdKey(cp).Name, err)
	}
	pod := sts.Spec.Template.Spec
	sidecar, etcd := container(pod.Containers, backupRestoreContainer), container(pod.Containers, etcdContainer)
	volume := slices.IndexFunc(pod.Volumes, func(v corev1.Volume) bool { return v.Name == storeSecretVolume })
	if sidecar == nil || etcd == nil || volume < 0 {
		return nil, nil
	}
	mount := slices.IndexFunc(sidecar.VolumeMounts, func(m corev1.VolumeMount) bool { return m.Name == storeSecretVolume })
	if mount < 0 {
		return nil, nil
	}
	quota, err := strconv.ParseInt(flag(sidecar.Args, "embedded-etcd-quota-bytes"), 10, 64)
	if err != nil {
		return nil, fmt.Errorf("read the quota of StatefulSet %s's %s: %w", sts.Name, backupRestoreContainer, err)
	}
	return &Sidecar{
		Image: sidecar.Image,
		// POD_NAME and POD_NAMESPACE name the member, and the pod of a Job is none
		// (etcd-druid@v0.39.2 internal/utils/envvar.go#L54-L74).
		Env: slices.DeleteFunc(slices.Clone(sidecar.Env), func(v corev1.EnvVar) bool {
			return strings.HasPrefix(v.Name, "POD_")
		}),
		Volume:        *pod.Volumes[volume].DeepCopy(),
		Mount:         sidecar.VolumeMounts[mount],
		Quota:         quota,
		Resources:     *sidecar.Resources.DeepCopy(),
		EtcdResources: *etcd.Resources.DeepCopy(),
		Tolerations:   slices.Clone(pod.Tolerations),
		Affinity:      pod.Affinity.DeepCopy(),
	}, nil
}

// SidecarLog is where a person reads why no snapshot is saved.
func (s *Store) SidecarLog() string {
	return fmt.Sprintf("the log of container %s in the pods of StatefulSet %s", backupRestoreContainer, s.etcd.Name)
}

// Restore is the command that restores the snapshots at place into data, as a member called name at peer.
// The bucket is a flag: etcdbrctl reads the sidecar's variable only where no flag names one
// (etcd-backup-restore@v0.45.3 pkg/snapstore/utils.go#L37-L45).
func (s *Sidecar) Restore(place lodiav1alpha1.SnapshotLocation, data, temp, name, peer string) []string {
	command := []string{
		etcdbrctl, "restore",
		"--storage-provider=" + string(place.Provider),
		"--store-container=" + place.Bucket,
		"--store-prefix=" + place.Prefix,
	}
	if place.Endpoint != "" {
		command = append(command, "--store-endpoint-override="+place.Endpoint)
	}
	return append(command,
		"--embedded-etcd-quota-bytes="+strconv.FormatInt(s.Quota, 10),
		"--data-dir="+data,
		"--restoration-temp-snapshots-dir="+temp+"/restoration",
		"--snapstore-temp-directory="+temp+"/snapstore",
		"--name="+name,
		"--initial-cluster="+name+"="+peer,
		"--initial-advertise-peer-urls="+peer,
	)
}

// Elsewhere says which ready member's sidecar saves to another place than s names.
// A member that has not restarted since its store moved saves to the old one, and the leader's full snapshot goes there.
// The cache does not hold the members, so reader must not be it.
func (e *Engine) Elsewhere(ctx context.Context, reader client.Reader, s *Store) (string, error) {
	etcd := s.etcd
	store := etcd.Spec.Backup.Store
	if store == nil {
		return "Etcd " + etcd.Name + " names no store", nil
	}
	pods := &corev1.PodList{}
	if err := reader.List(ctx, pods, client.InNamespace(etcd.Namespace), client.MatchingLabels(memberLabels(etcd))); err != nil {
		return "", fmt.Errorf("list the members of Etcd %s: %w", etcd.Name, err)
	}
	want := place(string(ptr.Deref(store.Provider, "")), ptr.Deref(store.Container, ""), store.Prefix, ptr.Deref(store.EndpointOverride, ""))
	ready := 0
	for i := range pods.Items {
		pod := &pods.Items[i]
		if !pod.DeletionTimestamp.IsZero() || !podReady(pod) {
			continue
		}
		ready++
		sidecar := container(pod.Spec.Containers, backupRestoreContainer)
		if sidecar == nil {
			return fmt.Sprintf("member %s runs no %s container", pod.Name, backupRestoreContainer), nil
		}
		bucket := ""
		if i := slices.IndexFunc(sidecar.Env, func(v corev1.EnvVar) bool { return v.Name == storageContainerEnv }); i >= 0 {
			bucket = sidecar.Env[i].Value
		}
		if got := place(flag(sidecar.Args, "storage-provider"), bucket, flag(sidecar.Args, "store-prefix"), flag(sidecar.Args, "store-endpoint-override")); got != want {
			return fmt.Sprintf("member %s saves to %s, and Etcd %s names %s", pod.Name, got, etcd.Name, want), nil
		}
	}
	if ready == 0 {
		return fmt.Sprintf("no member of Etcd %s is ready", etcd.Name), nil
	}
	return "", nil
}

func place(provider, bucket, prefix, endpoint string) string {
	out := provider
	if endpoint != "" {
		out += " " + endpoint
	}
	return out + " " + bucket + "/" + prefix
}

func podReady(pod *corev1.Pod) bool {
	return slices.ContainsFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool {
		return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue
	})
}

func container(containers []corev1.Container, name string) *corev1.Container {
	if i := slices.IndexFunc(containers, func(c corev1.Container) bool { return c.Name == name }); i >= 0 {
		return &containers[i]
	}
	return nil
}

// flag is the value of --name=value, as etcd-druid writes each flag of the sidecar
// (etcd-druid@v0.39.2 internal/component/statefulset/builder.go#L509, #L543-L547).
func flag(args []string, name string) string {
	for _, arg := range args {
		if value, ok := strings.CutPrefix(arg, "--"+name+"="); ok {
			return value
		}
	}
	return ""
}
