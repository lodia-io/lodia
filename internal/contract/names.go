// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package contract holds the names and values that several of Lodia's packages share and that no importer relies on
// (docs/decisions/independent-controllers.md).
package contract

import (
	"net"
	"slices"
	"strconv"
	"strings"
	"time"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

// EtcdCertificateRole is a Secret of one generation of etcd certificates, which the builder writes, and names in the Etcd.
type EtcdCertificateRole string

const (
	EtcdCARole            EtcdCertificateRole = "ca"
	EtcdServerRole        EtcdCertificateRole = "server"
	EtcdClientRole        EtcdCertificateRole = "client"
	EtcdPeerRole          EtcdCertificateRole = "peer"
	EtcdBackupRestoreRole EtcdCertificateRole = "backup-restore"
)

// ClientCAKeySecret is the client CA with its key, a kubernetes.io/tls Secret that the builder writes.
// Tenant signs with it where the tenant forbids lodia:operator (docs/decisions/no-system-masters.md).
const ClientCAKeySecret lodiav1alpha1.Secret = "cakey-client"

// LinksKey holds, beside a CA in its Secret, the certificates that lead from it to the CAs before it, newest first.
// They stand behind each certificate that it signs, so that whoever trusts only one of those accepts it.
const LinksKey = "links.crt"

// Builder is the name of the controller that builds a control plane, and BuilderFieldManager the field manager of all its writes.
const (
	Builder             = "controlplane"
	BuilderFieldManager = "lodia/" + Builder
)

const etcdSuffix = "-etcd"

func EtcdCertificateRoles() []EtcdCertificateRole {
	return []EtcdCertificateRole{EtcdCARole, EtcdServerRole, EtcdClientRole, EtcdPeerRole, EtcdBackupRestoreRole}
}

func EtcdCertificateSecretName(controlPlane string, role EtcdCertificateRole, generation int) string {
	return controlPlane + "-etcd-" + string(role) + "-" + strconv.Itoa(generation)
}

func ParseEtcdCertificateSecretName(controlPlane, name string) (generation int, ok bool) {
	rest, ok := strings.CutPrefix(name, controlPlane+"-etcd-")
	if !ok {
		return 0, false
	}
	for _, role := range EtcdCertificateRoles() {
		if n, ok := strings.CutPrefix(rest, string(role)+"-"); ok {
			if g, err := strconv.Atoi(n); err == nil && g > 0 && strconv.Itoa(g) == n {
				return g, true
			}
			return 0, false
		}
	}
	return 0, false
}

func EtcdName(controlPlane string) string { return controlPlane + etcdSuffix }

func ControlPlaneOfEtcd(etcd string) (string, bool) { return strings.CutSuffix(etcd, etcdSuffix) }

// EtcdClientServiceName is the Service of an etcd of one member.
func EtcdClientServiceName(controlPlane string) string { return EtcdName(controlPlane) + "-client" }

func EtcdPodName(controlPlane string, ordinal int) string {
	return EtcdName(controlPlane) + "-" + strconv.Itoa(ordinal)
}

// EtcdClaimTemplate is the name of the volume in the members' pods, too.
const EtcdClaimTemplate = "data"

// EtcdClaimName is the name that the StatefulSet controller gives a member's claim
// (https://github.com/kubernetes/kubernetes/blob/v1.37.4/pkg/controller/statefulset/stateful_set_utils.go#L124-L129).
func EtcdClaimName(controlPlane string, ordinal int) string {
	return EtcdClaimTemplate + "-" + EtcdPodName(controlPlane, ordinal)
}

// EtcdClaimOrdinal is the member that a claim of this name belongs to.
func EtcdClaimOrdinal(controlPlane, claim string) (int, bool) {
	ordinal, err := strconv.Atoi(strings.TrimPrefix(claim, EtcdClaimTemplate+"-"+EtcdName(controlPlane)+"-"))
	return ordinal, err == nil && ordinal >= 0 && claim == EtcdClaimName(controlPlane, ordinal)
}

// EtcdMemberHost is the name of a member's pod under the etcd's headless Service.
func EtcdMemberHost(namespace, controlPlane, pod string) string {
	return pod + "." + ServiceHost(namespace, EtcdName(controlPlane))
}

func ServiceHost(namespace, service string) string { return service + "." + namespace + ".svc" }

// EtcdCertificateNames has each name in every form that the DNS of a pod completes, since an API server dials the shortest.
func EtcdCertificateNames(namespace, controlPlane string, role EtcdCertificateRole) ([]string, []net.IP) {
	forms := func(host string) []string {
		name := strings.TrimSuffix(host, ServiceHost(namespace, ""))
		return []string{name, name + "." + namespace, host, host + ".cluster.local"}
	}
	members := forms(EtcdMemberHost(namespace, controlPlane, "*"))
	switch role {
	case EtcdServerRole, EtcdBackupRestoreRole:
		client, headless := forms(ServiceHost(namespace, EtcdClientServiceName(controlPlane))), forms(ServiceHost(namespace, EtcdName(controlPlane)))
		return slices.Concat(client, headless, members, []string{"localhost"}), []net.IP{net.IPv4(127, 0, 0, 1)}
	case EtcdPeerRole:
		return members, nil
	default:
		return nil, nil
	}
}

// OperatorPods are the labels that the chart gives the operator's pods.
func OperatorPods() map[string]string { return map[string]string{"app.kubernetes.io/name": "lodia"} }

// RehearsalMarkKey holds the UID of the last Job that rehearses a restore of the ControlPlane's snapshots
// (docs/decisions/rehearse-a-restore.md).
const RehearsalMarkKey = "/lodia.io/rehearsal"

// A rehearsal of a restore labels its Jobs and their pods so: their NetworkPolicy selects them by it, and the places count the Jobs
// (docs/decisions/rehearse-a-restore.md).
const (
	RehearsalLabel   = "lodia.io/rehearsal"
	RestoreRehearsal = "restore"
)

// Lodia's own user in every tenant, the group of the administrators' kubeconfigs and that of the API servers' certificate for the kubelets.
// Lodia puts them into certificates, and Tenant binds them (docs/decisions/no-system-masters.md).
const (
	OperatorUser          = "lodia:operator"
	ClusterAdminsGroup    = "lodia:cluster-admins"
	KubeletAPIAdminsGroup = "lodia:kubelet-api-admins"
)

// RestartTime is the time that a Secret or a pod template carries as RestartTimeAnnotation, and zero where none parses.
func RestartTime(annotations map[string]string) time.Time {
	at, _ := time.Parse(time.RFC3339, annotations[lodiav1alpha1.RestartTimeAnnotation])
	return at
}

// Refusals are the reasons by which a condition, whatever its status, says that something is refused.
// On one of them the builder stops a change
// (docs/decisions/conditions-report-availability.md),
// and a held writer, or a builder that waits, tries its next writes
// (docs/decisions/held-writes-by-dry-run.md).
func Refusals() []string {
	return []string{
		lodiav1alpha1.ReasonRefused, lodiav1alpha1.ReasonObjectsControlledElsewhere, lodiav1alpha1.ReasonAuthenticationInvalid,
		lodiav1alpha1.ReasonSecretNotFound, lodiav1alpha1.ReasonRefusedBeforeHold,
	}
}

const (
	FrontProxyClientCommonName = "front-proxy-client"

	// APIServerPort is of each pod that runs the tenant's API server.
	APIServerPort       = 6443
	APIServerReadyzPath = "/readyz"
	// APIServerReadyPath leaves out the check etcd, whose ten seconds are for /livez and which repeats its last error for five
	// (https://github.com/kubernetes/kubernetes/blob/v1.38.0/staging/src/k8s.io/apiserver/pkg/storage/storagebackend/factory/etcd3.go#L197-L217).
	// etcd-readiness stays, which gives etcd two seconds.
	APIServerReadyPath = APIServerReadyzPath + "?exclude=etcd"

	// The components' leader Leases in the tenant: the builder names them in the flags, and Health reads them.
	ControllerManagerLease  = "kube-controller-manager"
	SchedulerLease          = "kube-scheduler"
	LeaderElectionNamespace = "kube-system"

	HoldHolderIdentity = "lodia"
)

// KubeconfigDrain is how long a client of Lodia's own may go on with a kubeconfig that the builder has replaced.
// The builder keeps a replaced client CA that long after the last change of one.
// A mounted kubeconfig is taken up within its SignerPropagation, and five minutes more until client-go reloads it.
// A rehearsal builds its clients once, so the rehearsal ends its copy after this time.
const KubeconfigDrain = 15 * time.Minute

// PodsEndWithin bounds a wait for pods of a control plane that were told to end, since on a lost node one never goes.
// An API server has a grace of 90 seconds, and the rest is for a slow kubelet and for clocks that differ.
const PodsEndWithin = 2 * time.Minute

// The controller manager's timings change only together, and Health's thresholds have to fit them
// (docs/decisions/controller-manager-hold.md).
const (
	NodeMonitorGracePeriod         = 60 * time.Second
	NodeMonitorPeriod              = 5 * time.Second
	ControllerManagerLeaseDuration = 15 * time.Second
	ControllerManagerRenewDeadline = 10 * time.Second
	ControllerManagerRetryPeriod   = 2 * time.Second
)

// These keys of the operator's defaults.resources name no container of a Deployment, but etcd and its backup-restore sidecar.
const (
	EtcdResources          = "etcd"
	BackupRestoreResources = "etcd-backup-restore"
)
