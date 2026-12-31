// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads

import (
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/egress"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/goruntime"
	"go.lodia.io/lodia/internal/versions"
	"go.lodia.io/lodia/internal/volumewatch"
)

const (
	copyDeadline = contract.KubeconfigDrain
	copyGrace    = 5 * time.Second
	copyDir      = "/var/rehearsal"
	copyEtcd     = "http://127.0.0.1:2379"
	copyPeer     = "http://127.0.0.1:2380"

	versionAnnotation    = "lodia.io/rehearsal-version"
	generationAnnotation = "lodia.io/rehearsal-generation"
)

// webhookPlugins are off in the copy, which reaches no webhook: each call would wait for the webhook's whole timeout.
var webhookPlugins = []string{"MutatingAdmissionWebhook", "ValidatingAdmissionWebhook"}

func copyName(cp string) string { return cp + "-upgrade-rehearsal" }

// rehearsalCopy is the API server's render with only the changes that docs/decisions/rehearse-a-minor-step.md lists.
func (r rendering) rehearsalCopy(version string, generation int64, quota resource.Quantity, etcd corev1.ResourceRequirements) *corev1.Pod {
	cp := r.cp
	pod := r.apiServer().Spec.Template.Spec
	api := pod.Containers[0]
	api.Command = copyCommand(api.Command[slices.Index(api.Command, apiServer):])
	api.VolumeMounts = slices.DeleteFunc(api.VolumeMounts, func(m corev1.VolumeMount) bool {
		return slices.Contains([]string{"etcd-ca", "etcd-client", "audit-log", waitVolume}, m.Name)
	})
	asked := func(e corev1.EnvVar) bool { return e.Name == volumewatch.TimesEnv }
	api.Env = slices.DeleteFunc(api.Env, asked)
	api.ReadinessProbe = readinessProbe(contract.APIServerReadyPath, intstr.FromString("https"))
	api.LivenessProbe, api.StartupProbe, api.Lifecycle = nil, nil, nil
	api.TerminationMessagePolicy = corev1.TerminationMessageFallbackToLogsOnError
	pod.Containers = []corev1.Container{api}

	signer := pod.InitContainers[slices.IndexFunc(pod.InitContainers, func(c corev1.Container) bool { return c.Name == "lodia-signer" })]
	signer.Env = slices.DeleteFunc(signer.Env, asked)
	pod.InitContainers = []corev1.Container{copySnapshot(cp.Name, etcd), copyRestore(etcd), copyEtcdServer(quota, etcd), signer}
	dropped := []string{"konnectivity-server", "konnectivity-kubeconfig", "tunnel-serving", "tunnel-ca", "audit-log", waitVolume}
	pod.Volumes = slices.DeleteFunc(pod.Volumes, func(v corev1.Volume) bool { return slices.Contains(dropped, v.Name) })
	size := quota.DeepCopy()
	size.Add(quota)
	pod.Volumes = append(pod.Volumes, corev1.Volume{Name: "rehearsal", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{SizeLimit: &size}}})
	pod.TopologySpreadConstraints = nil
	pod.RestartPolicy = corev1.RestartPolicyOnFailure
	// So that the copy ends also when the operator is gone.
	pod.ActiveDeadlineSeconds = new(int64(copyDeadline / time.Second))
	pod.TerminationGracePeriodSeconds = new(int64(copyGrace / time.Second))
	restricted(&pod)
	for _, containers := range [][]corev1.Container{pod.InitContainers, pod.Containers} {
		for i := range containers {
			// The kubelet weighs all that the pod writes, the database in its volume too, against the sum of these limits.
			// The volume's sizeLimit bounds it.
			delete(containers[i].Resources.Limits, corev1.ResourceEphemeralStorage)
		}
	}

	meta := objectMeta(cp, "")
	meta.GenerateName = copyName(cp.Name) + "-"
	meta.Labels = podLabels(cp.Name, lodiav1alpha1.RehearsalComponent)
	meta.Annotations = map[string]string{versionAnnotation: version, generationAnnotation: strconv.FormatInt(generation, 10)}
	return &corev1.Pod{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"}, ObjectMeta: meta, Spec: pod}
}

func copyCommand(command []string) []string {
	flags := map[string][]string{}
	for _, arg := range command[1:] {
		name, value, _ := strings.Cut(strings.TrimPrefix(arg, "--"), "=")
		// No request of the copy is recorded as the tenant's.
		// The audit policy stays, since kube-apiserver loads it also without a log
		// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/server/options/audit.go#L282-L287).
		if strings.HasPrefix(name, "audit-log-") || slices.Contains([]string{"etcd-cafile", "etcd-certfile", "etcd-keyfile"}, name) {
			continue
		}
		flags[name] = append(flags[name], value)
	}
	flags["etcd-servers"] = []string{copyEtcd}
	// A sweep's continue tokens have to hold across its passes.
	flags["etcd-compaction-interval"] = []string{"0"}
	enabled := strings.Split(flags["enable-admission-plugins"][0], ",")
	flags["enable-admission-plugins"] = []string{strings.Join(slices.DeleteFunc(enabled, func(p string) bool { return slices.Contains(webhookPlugins, p) }), ",")}
	flags["disable-admission-plugins"] = []string{strings.Join(append(flags["disable-admission-plugins"], webhookPlugins...), ",")}
	out := []string{command[0]}
	for _, name := range slices.Sorted(maps.Keys(flags)) {
		for _, value := range flags[name] {
			out = append(out, "--"+name+"="+value)
		}
	}
	return out
}

func copySnapshot(cp string, resources corev1.ResourceRequirements) corev1.Container {
	return corev1.Container{
		Name:  "snapshot",
		Image: versions.EtcdImage,
		Command: []string{
			"etcdctl",
			"--endpoints=" + etcdURL(cp),
			"--cacert=/etc/lodia/etcd-ca/" + lodiav1alpha1.CACertKey,
			"--cert=/etc/lodia/etcd-client/" + lodiav1alpha1.TLSCertKey,
			"--key=/etc/lodia/etcd-client/" + lodiav1alpha1.TLSPrivateKeyKey,
			"--dial-timeout=10s",
			"--command-timeout=5m",
			"snapshot", "save", copyDir + "/snapshot.db",
		},
		Env:                      goruntime.Env(resources),
		Resources:                *resources.DeepCopy(),
		TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
		VolumeMounts:             append(mounts("etcd-ca", "etcd-client"), corev1.VolumeMount{Name: "rehearsal", MountPath: copyDir}),
	}
}

func copyRestore(resources corev1.ResourceRequirements) corev1.Container {
	return corev1.Container{
		Name:  "restore",
		Image: versions.EtcdImage,
		Command: []string{
			"etcdutl", "snapshot", "restore", copyDir + "/snapshot.db",
			"--data-dir=" + copyDir + "/data",
			"--name=rehearsal",
			"--initial-cluster=rehearsal=" + copyPeer,
			"--initial-advertise-peer-urls=" + copyPeer,
		},
		Env:                      goruntime.Env(resources),
		Resources:                *resources.DeepCopy(),
		TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
		VolumeMounts:             []corev1.VolumeMount{{Name: "rehearsal", MountPath: copyDir}},
	}
}

func copyEtcdServer(quota resource.Quantity, resources corev1.ResourceRequirements) corev1.Container {
	health := corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"etcdctl", "--endpoints=" + copyEtcd, "endpoint", "health"}}}
	return corev1.Container{
		Name:          "etcd",
		Image:         versions.EtcdImage,
		RestartPolicy: new(corev1.ContainerRestartPolicyAlways),
		Command: []string{
			"etcd",
			"--data-dir=" + copyDir + "/data",
			"--listen-client-urls=" + copyEtcd,
			"--advertise-client-urls=" + copyEtcd,
			"--listen-peer-urls=" + copyPeer,
			"--listen-metrics-urls=http://127.0.0.1:2381",
			"--name=rehearsal",
			"--initial-cluster=rehearsal=" + copyPeer,
			"--initial-advertise-peer-urls=" + copyPeer,
			"--quota-backend-bytes=" + strconv.FormatInt(quota.Value(), 10),
		},
		StartupProbe:             &corev1.Probe{ProbeHandler: health, PeriodSeconds: 1, FailureThreshold: 300},
		ReadinessProbe:           &corev1.Probe{ProbeHandler: *health.DeepCopy(), PeriodSeconds: 5},
		Env:                      goruntime.EtcdEnv(resources),
		Resources:                *resources.DeepCopy(),
		TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
		VolumeMounts:             []corev1.VolumeMount{{Name: "rehearsal", MountPath: copyDir}},
	}
}

func copyPolicy(cp *lodiav1alpha1.ControlPlane, operatorNamespace string, network egress.Network) *networkingv1.NetworkPolicy {
	return &networkingv1.NetworkPolicy{
		TypeMeta:   metav1.TypeMeta{APIVersion: "networking.k8s.io/v1", Kind: "NetworkPolicy"},
		ObjectMeta: objectMeta(cp, copyName(cp.Name)),
		Spec: networkingv1.NetworkPolicySpec{
			// The pods of a Job that rehearses a restore carry the component too, under a policy of their own.
			PodSelector: metav1.LabelSelector{
				MatchLabels:      podLabels(cp.Name, lodiav1alpha1.RehearsalComponent),
				MatchExpressions: []metav1.LabelSelectorRequirement{{Key: contract.RehearsalLabel, Operator: metav1.LabelSelectorOpDoesNotExist}},
			},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress},
			Ingress: []networkingv1.NetworkPolicyIngressRule{{
				From: []networkingv1.NetworkPolicyPeer{{
					NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{corev1.LabelMetadataName: operatorNamespace}},
					PodSelector:       &metav1.LabelSelector{MatchLabels: contract.OperatorPods()},
				}},
				Ports: []networkingv1.NetworkPolicyPort{{Protocol: new(corev1.ProtocolTCP), Port: new(intstr.FromInt32(kubernetesPort))}},
			}},
			// Nothing outside the control plane over TCP.
			// There kube-apiserver would fetch a JWT issuer
			// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/plugin/pkg/authenticator/token/oidc/oidc.go#L332-L338)
			// and log the answer raw
			// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/plugin/pkg/authenticator/token/oidc/oidc.go#L433),
			// and the verdict quotes that log.
			// Go's resolver needs TCP only after a truncated answer or with use-vc
			// (https://github.com/golang/go/blob/go1.24.13/src/net/dnsclient_unix.go#L175-L215).
			Egress: append(network.DNSOverUDP(), etcddruid.ClientEgress(cp)),
		},
	}
}
