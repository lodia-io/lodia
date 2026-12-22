// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package contract holds the names and values that Lodia's controllers share and that no importer relies on
// (docs/decisions/independent-controllers.md).
package contract

import (
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/types"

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

const etcdSuffix = "-etcd"

func EtcdCertificateRoles() []EtcdCertificateRole {
	return []EtcdCertificateRole{EtcdCARole, EtcdServerRole, EtcdClientRole, EtcdPeerRole, EtcdBackupRestoreRole}
}

func EtcdCertificateSecretName(controlPlane string, role EtcdCertificateRole, generation int) string {
	return controlPlane + "-etcd-" + string(role) + "-" + strconv.Itoa(generation)
}

func ParseEtcdCertificateSecretName(controlPlane, name string) (EtcdCertificateRole, int, bool) {
	rest, ok := strings.CutPrefix(name, controlPlane+"-etcd-")
	if !ok {
		return "", 0, false
	}
	for _, role := range EtcdCertificateRoles() {
		if n, ok := strings.CutPrefix(rest, string(role)+"-"); ok {
			if g, err := strconv.Atoi(n); err == nil && g > 0 && strconv.Itoa(g) == n {
				return role, g, true
			}
			return "", 0, false
		}
	}
	return "", 0, false
}

func EtcdName(controlPlane string) string { return controlPlane + etcdSuffix }

func ControlPlaneOfEtcd(etcd string) (string, bool) { return strings.CutSuffix(etcd, etcdSuffix) }

// OperatorPods are the labels that the chart gives the operator's pods.
func OperatorPods() map[string]string { return map[string]string{"app.kubernetes.io/name": "lodia"} }

// BackupSealKey shows in a restored etcd whose data it holds (docs/decisions/backups-are-sealed.md).
func BackupSealKey(backup types.UID) string { return "/lodia.io/backups/" + string(backup) }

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

// Refusals are the reasons by which a condition, whatever its status, says that something is refused.
// On one of them the builder stops a change
// (docs/decisions/conditions-report-availability.md),
// and a held writer tries the grant's writes
// (docs/decisions/held-writes-by-dry-run.md).
func Refusals() []string {
	return []string{
		lodiav1alpha1.ReasonRefused, lodiav1alpha1.ReasonObjectsControlledElsewhere, lodiav1alpha1.ReasonAuthenticationInvalid,
		lodiav1alpha1.ReasonSecretNotFound, lodiav1alpha1.ReasonRefusedBeforeHold,
	}
}

// SteppingIssuers are the issuers that a change under way brings in, or takes the signing from
// (docs/decisions/service-account-issuer.md).
func SteppingIssuers(list []lodiav1alpha1.ServiceAccountIssuer) []string {
	var out []string
	for i := 1; i < len(list); i++ {
		if list[i].StoppedSigningTime == nil {
			out = append(out, list[i].URL)
		}
	}
	return out
}

const (
	FrontProxyClientCommonName = "front-proxy-client"

	APIServerReadyzPath = "/readyz"

	// The components' leader Leases in the tenant: the builder names them in the flags, and Health reads them.
	ControllerManagerLease  = "kube-controller-manager"
	SchedulerLease          = "kube-scheduler"
	LeaderElectionNamespace = "kube-system"

	HoldHolderIdentity = "lodia"
)

// ClockSkew is how far the operator's clock may be from the API server's, which gives a creationTimestamp.
const ClockSkew = time.Minute

// KubeconfigDrain is how long a client of Lodia's own may go on with a kubeconfig that the builder has replaced.
// The builder keeps a replaced client CA that long after it last wrote one.
// A mounted kubeconfig is taken up within its SignerPropagation, and five minutes more until client-go reloads it.
// A rehearsal builds its clients once, so the rehearsal ends its copy after this time.
const KubeconfigDrain = 15 * time.Minute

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

// ResourceContainers are the keys of the operator's defaults.resources.
func ResourceContainers() []string {
	return []string{
		lodiav1alpha1.APIServerComponent, lodiav1alpha1.ControllerManagerComponent, lodiav1alpha1.SchedulerComponent, "konnectivity-server", "tunnel", "lodia-signer", "konnectivity-gate", lodiav1alpha1.AuditContainer,
		EtcdResources, BackupRestoreResources,
	}
}
