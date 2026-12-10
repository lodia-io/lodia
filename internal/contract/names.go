// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package contract holds the names and values that more than one of Lodia's
// controllers share and no importer relies on, each with its writer; what an
// importer may rely on is in api/v1alpha1
// (docs/decisions/independent-controllers.md).
package contract

import (
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/types"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

// EtcdCertificateRole is a Secret of one generation of etcd certificates,
// which PKI writes and the Datastore controller names in the Etcd: the CA
// under v1alpha1.CACertKey, the others kubernetes.io/tls Secrets.
type EtcdCertificateRole string

const (
	EtcdCARole            EtcdCertificateRole = "ca"
	EtcdServerRole        EtcdCertificateRole = "server"
	EtcdClientRole        EtcdCertificateRole = "client"
	EtcdPeerRole          EtcdCertificateRole = "peer"
	EtcdBackupRestoreRole EtcdCertificateRole = "backup-restore"
)

// EtcdCertificateRoles are the Secrets of one generation.
func EtcdCertificateRoles() []EtcdCertificateRole {
	return []EtcdCertificateRole{EtcdCARole, EtcdServerRole, EtcdClientRole, EtcdPeerRole, EtcdBackupRestoreRole}
}

// EtcdCertificateSecretName is "<ControlPlane>-etcd-<role>-<generation>".
func EtcdCertificateSecretName(controlPlane string, role EtcdCertificateRole, generation int) string {
	return controlPlane + "-etcd-" + string(role) + "-" + strconv.Itoa(generation)
}

// ParseEtcdCertificateSecretName is the inverse of EtcdCertificateSecretName:
// a name of the ControlPlane's etcd certificates, with a generation above
// zero written without leading zeros, gives its role and generation.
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

// EtcdName is the Etcd the Datastore controller keeps, whose members PKI's
// etcd certificates name and whose samples the metrics collector serves.
func EtcdName(controlPlane string) string { return controlPlane + "-etcd" }

// OperatorPods are the labels the chart gives the operator's pods, which the
// etcd's NetworkPolicy and a rehearsal's copy's admit from the operator's
// namespace.
func OperatorPods() map[string]string { return map[string]string{"app.kubernetes.io/name": "lodia"} }

// BackupSealKey is the etcd key the backup reconciler puts into the
// source's etcd before it copies the Backup, and that the Datastore
// controller requires in the restored etcd.
func BackupSealKey(backup types.UID) string { return "/lodia.io/backups/" + string(backup) }

// Refusals are the reasons of a condition Ready is built from that say a
// refusal stands, whatever its status: an object refused or kept elsewhere,
// the authentication configuration, a class's credentials Secret missing, or
// a write of the grant no dry run can try. Lifecycle stops a change on one,
// and a writer held for the running operator revision tries the grant's
// writes by dry run while its condition holds one
// (docs/decisions/upgrades-and-maintenance-windows.md).
func Refusals() []string {
	return []string{
		lodiav1alpha1.ReasonRefused, lodiav1alpha1.ReasonObjectsControlledElsewhere, lodiav1alpha1.ReasonAuthenticationInvalid,
		lodiav1alpha1.ReasonSecretNotFound, lodiav1alpha1.ReasonRefusedBeforeHold,
	}
}

// SteppingIssuers are the ServiceAccount issuers of a change under way in
// list, status.serviceAccount.issuers, as Workloads writes it: each entry
// after the first without stoppedSigningTime, which Workloads takes in two
// rollouts of the API server and stamps once the second is done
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

// The values beside the names that one controller renders and another relies
// on.
const (
	// FrontProxyClientCommonName is the common name of the front-proxy client
	// certificate PKI issues, which the API server allows to set request
	// headers.
	FrontProxyClientCommonName = "front-proxy-client"

	// APIServerReadyzPath is the API server's readiness endpoint, which Health
	// probes and Workloads lets anonymous requests read.
	APIServerReadyzPath = "/readyz"

	// ControllerManagerLease and SchedulerLease are the components' leader
	// Leases in LeaderElectionNamespace inside the tenant: Workloads names
	// them in the components' flags, and Health reads them.
	ControllerManagerLease  = "kube-controller-manager"
	SchedulerLease          = "kube-scheduler"
	LeaderElectionNamespace = "kube-system"

	// HoldHolderIdentity is the holder Health writes into
	// ControllerManagerLease while it holds the controller manager.
	HoldHolderIdentity = "lodia"
)

// KubeconfigDrain is the longest a client of Lodia's own runs on a kubeconfig
// after PKI wrote another: a mounted one reaches its pod within PKI's
// SignerPropagation and client-go reloads it within five minutes more, and the
// clients a rehearsal's sweep builds once from <cp>-lodia-kubeconfig live as
// long as its copy, which Workloads ends this long after its creation. PKI
// keeps a replaced client CA trusted this long after it last wrote a
// kubeconfig.
const KubeconfigDrain = 15 * time.Minute

// The controller manager's timings, which Workloads renders as its flags and
// the operator checks Health's thresholds against when it starts.
const (
	NodeMonitorGracePeriod         = 60 * time.Second
	NodeMonitorPeriod              = 5 * time.Second
	ControllerManagerLeaseDuration = 15 * time.Second
	ControllerManagerRenewDeadline = 10 * time.Second
	ControllerManagerRetryPeriod   = 2 * time.Second
)

// The keys of the operator's defaults.resources that name no container
// Workloads renders: the Datastore controller's Etcd puts the first on etcd
// and the second on its backup-restore sidecar. Every other key is the name
// of a container of Workloads' Deployments.
const (
	EtcdResources          = "etcd"
	BackupRestoreResources = "etcd-backup-restore"
)

// ResourceContainers are the keys of the operator's defaults.resources: the
// containers it holds requests and limits for.
func ResourceContainers() []string {
	return []string{
		lodiav1alpha1.APIServerComponent, lodiav1alpha1.ControllerManagerComponent, lodiav1alpha1.SchedulerComponent, "konnectivity-server", "lodia-tunnel", "lodia-signer", "konnectivity-gate", lodiav1alpha1.AuditContainer,
		EtcdResources, BackupRestoreResources,
	}
}
