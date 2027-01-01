// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	"net/netip"
	"strconv"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// The names of the objects in a tenant namespace that an integrator reads, or that a platform keeps free and may back up: each is "<ControlPlane>-<suffix>".
// The names only Lodia's own packages share are in internal/contract, and a name only its writer uses stays in the writer's package.

// Secret is a Secret that the builder writes for a ControlPlane, by its suffix.
// The keys in each group below are those that its readers name.
type Secret string

// The CA bundles: their CAs' PEM certificates under CACertKey.
const (
	CABundleSecret     Secret = "ca-bundle"
	ClientCASecret     Secret = "client-ca"
	FrontProxyCASecret Secret = "front-proxy-ca"
	EtcdCASecret       Secret = "etcd-ca"

	CACertKey = "ca.crt"
)

// The certificates, kubernetes.io/tls Secrets: a PEM certificate under TLSCertKey and its key under TLSPrivateKeyKey.
const (
	KubeletSignerSecret          Secret = "kubelet-signer"
	APIServerServingSecret       Secret = "apiserver-serving"
	APIServerKubeletClientSecret Secret = "apiserver-kubelet-client"
	APIServerEtcdClientSecret    Secret = "apiserver-etcd-client"
	FrontProxyClientSecret       Secret = "front-proxy-client"
	KonnectivityServerSecret     Secret = "konnectivity-server"

	TLSCertKey       = corev1.TLSCertKey
	TLSPrivateKeyKey = corev1.TLSPrivateKeyKey
)

// The in-cluster tunnel's Secrets, written for a ControlPlane with endpoint.gateway only: TunnelServingSecret, from the cluster CA, which the tunnel sidecar in every API server pod serves; TunnelCASecret, the CA of the tunnel's clients under CACertKey, which the sidecar requires a client certificate of; TunnelClientSecret, that client certificate, which Tenant delivers to apiserver-proxy and Health presents.
const (
	TunnelServingSecret Secret = "tunnel-serving"
	TunnelCASecret      Secret = "tunnel-ca"
	TunnelClientSecret  Secret = "tunnel-client"
)

// The kubeconfigs, under KubeconfigKey.
// A component's names its certificate, key and CA as the files TLSCertKey, TLSPrivateKeyKey and CACertKey beside it in the same Secret, which is mounted whole; Lodia's embeds them.
// A component's names the API server by its Service alone, which only pods of the namespace resolve; Lodia's names the namespace, too.
const (
	KonnectivityKubeconfigSecret      Secret = "konnectivity-kubeconfig"
	ControllerManagerKubeconfigSecret Secret = "controller-manager-kubeconfig"
	SchedulerKubeconfigSecret         Secret = "scheduler-kubeconfig"
	LodiaKubeconfigSecret             Secret = "lodia-kubeconfig"

	KubeconfigKey = "kubeconfig"
)

// The ServiceAccount signing key, PEM under SigningKeyKey, which the lodia-signer sidecar reads.
const (
	ServiceAccountKeysSecret Secret = "sa-keys"

	SigningKeyKey = "signing.key"
)

// The API server's EncryptionConfiguration, under EncryptionConfigKey.
const (
	EncryptionConfigSecret Secret = "encryption-config"

	EncryptionConfigKey = "encryption-config.yaml"
)

const EtcdBackupSecret Secret = "etcd-backup"

// Name is the Secret's name for a ControlPlane.
func (s Secret) Name(controlPlane string) string { return controlPlane + "-" + string(s) }

// APIServerServiceName is the API server's in-namespace Service, which the builder writes, and names in certificates and kubeconfigs.
func APIServerServiceName(controlPlane string) string { return controlPlane + "-kube-apiserver" }

// KonnectivityServiceName is konnectivity-server's Service, which the builder writes and which publishes the API server's pods before they are ready, so that the agents reach a new pod's konnectivity-server before its kube-apiserver serves.
func KonnectivityServiceName(controlPlane string) string { return controlPlane + "-konnectivity" }

// APIServerServiceURL is the address of APIServerServiceName's Service for the pods of every namespace, which Lodia and a ComponentCredential's kubeconfig dial.
func APIServerServiceURL(namespace, controlPlane string) string {
	return "https://" + APIServerServiceName(controlPlane) + "." + namespace + ".svc:" + strconv.Itoa(APIServerServicePort)
}

// PreUpgradeBackupName is "<ControlPlane>-pre-upgrade-v<minor>-<UID>-<time>", the Backup Lodia takes before a minor step to minor (1.37).
// The time is the step's status.kubernetes.upgrade.startTime in UTC, 20261225103000: a step that was given up takes another Backup when it is taken again.
// A Backup outlives its source, so the UID keeps a predecessor's of the same name from standing in for this ControlPlane's.
func PreUpgradeBackupName(controlPlane, minor string, uid types.UID, started metav1.Time) string {
	return controlPlane + "-pre-upgrade-v" + minor + "-" + string(uid) + "-" + started.UTC().Format("20060102150405")
}

// BackupEncryptionConfigSecretName is "<Backup>.encryption-config": the union of the source's encryption keys once its data was copied, under EncryptionConfigKey, immutable and owned by the Backup, which the backup reconciler writes and the builder copies into each ControlPlane restored from it.
func BackupEncryptionConfigSecretName(backup string) string { return backup + ".encryption-config" }

// ComponentCredentialSecretName is "<ComponentCredential>.kubeconfig", which the component credential reconciler writes in the credential's namespace, controlled by its ControlPlane.
// KubeconfigKey names the API server's Service, with the CA and the token as the files CACertKey and TokenKey beside it, for a pod that mounts the Secret; ValueKey holds the same with both inline, for a reader through the API.
func ComponentCredentialSecretName(credential string) string { return credential + ".kubeconfig" }

// The keys of a ComponentCredential's Secret beside KubeconfigKey and CACertKey.
const (
	ValueKey = "value"
	TokenKey = "token"
)

// ComponentServiceAccountName is "lodia-<component>", a ComponentCredential's ServiceAccount in the tenant's kube-system, which the component credential reconciler writes.
func ComponentServiceAccountName(component string) string { return "lodia-" + component }

// ComponentClusterRoleBindingName is "lodia:component:<component>", the tenant's ClusterRoleBinding of a ComponentCredential with access ClusterAdmin, which the component credential reconciler writes.
func ComponentClusterRoleBindingName(component string) string { return "lodia:component:" + component }

// KubeconfigRequestPolicy names both the ValidatingAdmissionPolicy that decides who may create a KubeconfigRequest and its binding, which the chart writes and the kubeconfig request reconciler reads.
const KubeconfigRequestPolicy = "kubeconfigrequests.lodia.io"

// CredentialRotationPolicy names both the ValidatingAdmissionPolicy that decides who may create a CredentialRotation, who may change its spec and whether its DecidedUIDAnnotation may change, and its binding, which the chart writes.
const CredentialRotationPolicy = "credentialrotations.lodia.io"

// The values beside the names that several of Lodia's packages share or a platform relies on.
const (
	// APIServerServicePort is APIServerServiceName's port for the API server, which every kubeconfig that names the Service dials.
	APIServerServicePort = 443

	// APIServerComponent is the ComponentLabel of the API server's pods, which the builder writes and etcd's NetworkPolicy admits, and the name of the API server's container, which a platform's log collector selects the tenant's logs by.
	APIServerComponent = "kube-apiserver"

	// ControllerManagerComponent is the ComponentLabel of the controller manager's pods and Deployment and the name of its container, which the builder writes and a platform's log collector selects the tenant's logs by.
	ControllerManagerComponent = "kube-controller-manager"

	// SchedulerComponent is the ComponentLabel of the scheduler's pods and Deployment and the name of its container, which the builder writes and a platform's log collector selects the tenant's logs by.
	SchedulerComponent = "kube-scheduler"

	// AuditContainer is the name of the API server pod's sidecar that copies the audit log to its own stdout, which runs with apiServer.audit and carries the audit events and the copier's gap records; the builder writes it and a platform's log collector selects the tenant's audit events by it.
	AuditContainer = "audit"

	// RehearsalComponent is the ComponentLabel of the copy of the API server that rehearses a minor step, which the rehearsal of the step writes, and of the pods of a Job that rehearses a restore, which the backup reconciler and the rehearsal of backups write; etcd's NetworkPolicy admits both, and the copy's own NetworkPolicy selects the copy alone.
	RehearsalComponent = "rehearsal"

	// EtcdComponent is the ComponentLabel of the pods and the claims of a tenant's etcd, which the builder writes; the etcd's Services and NetworkPolicy select its pods by it.
	EtcdComponent = "etcd"

	// DefaultAdvertiseAddress is the API server's advertise address where apiserver-proxy runs, when apiServer.advertiseAddress names none and the first service range is IPv4, which the builder renders and publishes as status.endpoint.inCluster; the schema names it too.
	// It can never change: no spec records it, so loadBalancer tenants would move at once, and gateway tenants once their status is lost.
	DefaultAdvertiseAddress = "240.0.0.1"
)

// NodeProxy is whether apiserver-proxy runs on the tenant's nodes for its pods: in gateway mode, and in loadBalancer mode unless host is an IP address.
// The schema spells it from the spec in apiServer.advertiseAddress's rules.
func (e Endpoint) NodeProxy() bool {
	if e.Gateway != (GatewayEndpoint{}) {
		return true
	}
	if e.LoadBalancer == nil {
		return false
	}
	_, err := netip.ParseAddr(string(e.LoadBalancer.Host))
	return err != nil
}

// KonnectivityHost is konnectivity.host, empty when the spec names none.
func (lb LoadBalancerEndpoint) KonnectivityHost() EndpointHost {
	if lb.Konnectivity == nil {
		return ""
	}
	return lb.Konnectivity.Host
}

// AdvertiseAddress is the address apiserver-proxy owns on every node where it runs: apiServer.advertiseAddress, else DefaultAdvertiseAddress; empty where it does not run.
func (s ControlPlaneSpec) AdvertiseAddress() string {
	if !s.Endpoint.NodeProxy() {
		return ""
	}
	if s.APIServer != nil && s.APIServer.AdvertiseAddress != "" {
		return s.APIServer.AdvertiseAddress
	}
	return DefaultAdvertiseAddress
}
