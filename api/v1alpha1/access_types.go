// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// KubeconfigRequest asks for a short-lived kubeconfig in a user's name for the
// request's public key, whoever made it. Lodia answers in status and deletes
// the request at its deadline.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=kcr
// +kubebuilder:printcolumn:name="ControlPlane",type=string,JSONPath=".spec.controlPlaneRef.name"
// +kubebuilder:printcolumn:name="User",type=string,JSONPath=".spec.username"
// +kubebuilder:printcolumn:name="Access",type=string,JSONPath=".spec.access"
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=".status.conditions[?(@.type=='Ready')].status"
// +kubebuilder:printcolumn:name="Expires",type=string,JSONPath=".status.expirationTime"
type KubeconfigRequest struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is the standard object metadata.
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// spec is what the requester asks for.
	// +required
	Spec KubeconfigRequestSpec `json:"spec,omitzero"`

	// status is Lodia's answer.
	// +optional
	Status KubeconfigRequestStatus `json:"status,omitzero"`
}

// KubeconfigRequestList is a list of KubeconfigRequests.
// +kubebuilder:object:root=true
type KubeconfigRequestList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []KubeconfigRequest `json:"items"`
}

// KubeconfigRequestSpec is whose access to which ControlPlane is asked for,
// with which key, and for how long.
// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="a KubeconfigRequest cannot change; create another"
type KubeconfigRequestSpec struct {
	// controlPlaneRef names a ControlPlane in this namespace.
	// +required
	ControlPlaneRef LocalReference `json:"controlPlaneRef,omitzero"`

	// username is the requester's own username, or any user's for a requester
	// that may create controlplanes/userkubeconfig for the ControlPlane, as the
	// admission policy kubeconfigrequests.lodia.io requires; the certificate's
	// user is lodia:viewer:<username> with access View and lodia:user:<username>
	// otherwise.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	// +kubebuilder:validation:XValidation:rule="!self.matches(r'[\\p{Cc}\\x{FFFE}\\x{FFFF}]')",message="must hold no control character"
	Username string `json:"username,omitempty"`

	// access ClusterAdmin puts the certificate in lodia:cluster-admins, bound to
	// cluster-admin, for which the admission policy requires create on
	// controlplanes/adminkubeconfig for the ControlPlane; View makes its user
	// lodia:viewer:<username>, so that what the tenant binds to
	// lodia:user:<username> does not add to it, and puts it in lodia:viewers,
	// bound to a role that reads what upstream's view reads, and nodes,
	// persistent volumes, storage classes and CRDs, but no Secrets, and changes
	// nothing, for which the policy requires create on
	// controlplanes/viewerkubeconfig for the ControlPlane; without access the
	// certificate carries the user only.
	// +optional
	Access KubeconfigAccess `json:"access,omitempty"`

	// request is a PEM PKCS#10 certificate request, of which Lodia uses the
	// public key only.
	// +required
	// +kubebuilder:validation:MaxLength=5120
	// +kubebuilder:validation:XValidation:rule="string(self).matches(r'^-----BEGIN CERTIFICATE REQUEST-----\\r?\\n[A-Za-z0-9+/=\\r\\n]+-----END CERTIFICATE REQUEST-----[\\r\\n]*$')",message="must be one PEM certificate request"
	Request []byte `json:"request,omitempty"`

	// expirationSeconds counts from the request's creation.
	// +optional
	// +kubebuilder:default=3600
	// +kubebuilder:validation:Minimum=600
	// +kubebuilder:validation:Maximum=86400
	ExpirationSeconds int64 `json:"expirationSeconds,omitempty"`
}

// KubeconfigAccess is what a KubeconfigRequest's certificate carries beyond the
// user lodia:user:<username>: ClusterAdmin the group lodia:cluster-admins, for
// which the admission policy requires create on controlplanes/adminkubeconfig
// for the ControlPlane, and View the group lodia:viewers, with the user
// lodia:viewer:<username> instead, for which it requires create on
// controlplanes/viewerkubeconfig; neither permission admits the other level.
// +kubebuilder:validation:Enum=ClusterAdmin;View
type KubeconfigAccess string

const (
	// KubeconfigAccessClusterAdmin puts the certificate in lodia:cluster-admins.
	KubeconfigAccessClusterAdmin KubeconfigAccess = "ClusterAdmin"
	// KubeconfigAccessView puts the certificate in KubeconfigViewersGroup.
	KubeconfigAccessView KubeconfigAccess = "View"
)

// KubeconfigViewersGroup is the group of a View request's certificate, whose
// user is lodia:viewer:<username>, so that what the tenant binds to
// lodia:user:<username> does not add to it. Inside the tenant, Tenant binds the
// group to its ClusterRole lodia:viewer, which reads what upstream's view
// reads, and nodes, persistent volumes, storage classes and CRDs, but no
// Secrets, and changes nothing; a platform may bind it to more.
const KubeconfigViewersGroup = "lodia:viewers"

// KubeconfigRequestStatus is the issued kubeconfig. The kubeconfig request
// reconciler of the PKI controller writes it.
// +kubebuilder:validation:MinProperties=1
type KubeconfigRequestStatus struct {
	// conditions include Ready.
	// +optional
	// +listType=map
	// +listMapKey=type
	// +kubebuilder:validation:MaxItems=8
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// kubeconfig names the public endpoint and the cluster CA bundle and
	// embeds the certificate; it has no key.
	// +optional
	// +kubebuilder:validation:MaxLength=40960
	Kubeconfig []byte `json:"kubeconfig,omitempty"`

	// expirationTime is the certificate's NotAfter.
	// +optional
	ExpirationTime *metav1.Time `json:"expirationTime,omitempty"`
}

// Backup is a sealed copy of a ControlPlane's etcd, kept in the
// DatastoreClass's store under a prefix of its own that nothing writes again;
// a new ControlPlane can start from it, and replaces its source. It outlives
// its source.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:validation:XValidation:rule="self.metadata.name.size() <= 235",message="the name must be at most 235 characters, so that the Secret <name>.encryption-config fits"
// +kubebuilder:printcolumn:name="ControlPlane",type=string,JSONPath=".spec.controlPlaneRef.name"
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=".status.conditions[?(@.type=='Ready')].status"
// +kubebuilder:printcolumn:name="Reason",type=string,JSONPath=".status.conditions[?(@.type=='Ready')].reason"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=".metadata.creationTimestamp"
type Backup struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is the standard object metadata.
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// spec names the ControlPlane to snapshot.
	// +required
	Spec BackupSpec `json:"spec,omitzero"`

	// status is the copy's progress and where it is.
	// +optional
	Status BackupStatus `json:"status,omitzero"`
}

// BackupList is a list of Backups.
// +kubebuilder:object:root=true
type BackupList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Backup `json:"items"`
}

// BackupSpec names the ControlPlane to snapshot.
// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="a Backup cannot change; create another"
type BackupSpec struct {
	// controlPlaneRef names a ControlPlane in this namespace.
	// +required
	ControlPlaneRef LocalReference `json:"controlPlaneRef,omitzero"`
}

// BackupStatus is the copy's progress, what it was taken of, and where it
// is. The backup reconciler of the Datastore controller writes it.
// +kubebuilder:validation:MinProperties=1
type BackupStatus struct {
	// conditions include Ready.
	// +optional
	// +listType=map
	// +listMapKey=type
	// +kubebuilder:validation:MaxItems=8
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// sourceRef is the ControlPlane the Backup was taken of.
	// +optional
	SourceRef UIDReference `json:"sourceRef,omitzero"`

	// kubernetesVersion is the version the source ran when the Backup was
	// sealed: its status.kubernetes.version, or its status.target.version
	// until Lifecycle writes the former. A ControlPlane restored from the
	// Backup runs the same minor.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=16
	KubernetesVersion string `json:"kubernetesVersion,omitempty"`

	// networking is the source's networking, which a ControlPlane restored
	// from the Backup must have too.
	// +optional
	Networking Networking `json:"networking,omitzero"`

	// snapshots is where the copy is: the store it was sealed in and the
	// Backup's own prefix there.
	// +optional
	Snapshots BackupSnapshotLocation `json:"snapshots,omitzero"`

	// seal is the key the copy is checked by.
	// +optional
	Seal BackupSeal `json:"seal,omitzero"`

	// startTime is when the Backup started.
	// +optional
	StartTime *metav1.Time `json:"startTime,omitempty"`
	// completionTime is when the Backup was complete.
	// +optional
	CompletionTime *metav1.Time `json:"completionTime,omitempty"`
}

// BackupSnapshotLocation is where a Backup's copy is.
type BackupSnapshotLocation struct {
	SnapshotLocation `json:",inline"`

	// fromSecret is the part of the store that the provider reads from the
	// credentials Secret.
	// +optional
	FromSecret *StoreSecretFields `json:"fromSecret,omitempty"`
}

// StoreSecretFields are the keys of a store's credentials Secret that name
// the store rather than authenticate to it, as etcd-backup-restore reads
// them; an absent key stays unset. Each is one provider's.
type StoreSecretFields struct {
	// endpoint is S3's deprecated endpoint key.
	// +optional
	Endpoint *string `json:"endpoint,omitempty"`

	// region is S3's, which picks the partition, and with it the bucket of
	// that name.
	// +optional
	Region *string `json:"region,omitempty"`

	// storageAPIEndpoint is GCS's deprecated endpoint key.
	// +optional
	StorageAPIEndpoint *string `json:"storageAPIEndpoint,omitempty"`

	// storageAccount is the ABS account.
	// +optional
	StorageAccount *string `json:"storageAccount,omitempty"`

	// domain is ABS's deprecated domain key.
	// +optional
	Domain *string `json:"domain,omitempty"`

	// authURL is Swift's Keystone, whose catalog names the store.
	// +optional
	AuthURL *string `json:"authURL,omitempty"`

	// tenantName is the Swift project, whose account holds the containers.
	// +optional
	TenantName *string `json:"tenantName,omitempty"`

	// domainName is the Keystone domain of the Swift project.
	// +optional
	DomainName *string `json:"domainName,omitempty"`
}

// BackupSeal is the seal of a Backup: before the copy, the backup
// reconciler puts the key /lodia.io/backups/<Backup UID> into the source's
// etcd and copies only once a full snapshot reached its revision, and a
// restore proves it came from this Backup, and holds the source's data at
// least up to it, by finding the key.
type BackupSeal struct {
	// revision of the seal key in the source's etcd.
	// +required
	// +kubebuilder:validation:Minimum=1
	Revision int64 `json:"revision,omitempty"`

	// quotaBackendBytes is the source etcd's quota when it was sealed, the
	// one bound Lodia has on the size of the copy: a ControlPlane restored
	// from the Backup needs at least this quota.
	// +optional
	QuotaBackendBytes *resource.Quantity `json:"quotaBackendBytes,omitempty"`
}

// CredentialRotation asks for one credential of a ControlPlane to be replaced,
// and records how the replacement stands. The PKI controller replaces it from
// its own Secrets, which hold what was asked, so a replacement that has
// started runs to its end whatever becomes of the object.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:validation:XValidation:rule="self.spec == oldSelf.spec || !(has(oldSelf.status) && has(oldSelf.status.conditions) && oldSelf.status.conditions.exists(c, c.type == 'Ready' && (c.status == 'True' || c.reason in ['Completing', 'ControlPlaneNotFound', 'PolicyNotEnforced', 'RecordLost', 'RotationInProgress'])))",message="spec cannot change once Ready is True or its reason is Completing, ControlPlaneNotFound, PolicyNotEnforced, RecordLost or RotationInProgress",fieldPath=".spec"
// +kubebuilder:printcolumn:name="ControlPlane",type=string,JSONPath=".spec.controlPlaneRef.name"
// +kubebuilder:printcolumn:name="Credential",type=string,JSONPath=".spec.credential"
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=".status.conditions[?(@.type=='Ready')].status"
// +kubebuilder:printcolumn:name="Reason",type=string,JSONPath=".status.conditions[?(@.type=='Ready')].reason"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=".metadata.creationTimestamp"
type CredentialRotation struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is the standard object metadata.
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// spec is the credential to replace, who asked, and how long the old one
	// stays trusted.
	// +required
	Spec CredentialRotationSpec `json:"spec,omitzero"`

	// status is where the rotation stands.
	// +optional
	Status CredentialRotationStatus `json:"status,omitzero"`
}

// CredentialRotationList is a list of CredentialRotations.
// +kubebuilder:object:root=true
type CredentialRotationList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []CredentialRotation `json:"items"`
}

// CredentialRotationSpec is which credential of which ControlPlane is
// replaced, who asked, and how long the old credential stays trusted. Only the
// grace changes after creation, and only downwards; the whole spec stays as it
// is once Ready is True or its reason is Completing, ControlPlaneNotFound,
// PolicyNotEnforced, RecordLost or RotationInProgress.
// +kubebuilder:validation:XValidation:rule="has(self.kubeletCertificates) == has(oldSelf.kubeletCertificates) && (!has(self.kubeletCertificates) || self.kubeletCertificates == oldSelf.kubeletCertificates)",message="kubeletCertificates cannot be set, unset or changed after creation"
// +kubebuilder:validation:XValidation:rule="!has(self.credential) || self.credential != 'KubeconfigRequestCA' || !has(self.gracePeriodSeconds) || self.gracePeriodSeconds <= 86400",message="gracePeriodSeconds is at most 86400 for KubeconfigRequestCA, since no certificate the request CA signs lives longer"
// +kubebuilder:validation:XValidation:rule="!has(self.kubeletCertificates) || has(self.credential) && self.credential == 'ClientCA'",message="kubeletCertificates is set only with ClientCA"
type CredentialRotationSpec struct {
	// controlPlaneRef names a ControlPlane in this namespace.
	// +required
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="controlPlaneRef cannot change"
	ControlPlaneRef LocalReference `json:"controlPlaneRef,omitzero"`

	// credential is the credential to replace: ClientCA, the CA of the
	// identities the tenant's API server trusts, whose rotation issues Lodia's
	// kubeconfigs and the admin kubeconfig again under the new CA and touches
	// the nodes as kubeletCertificates says; or KubeconfigRequestCA, the CA
	// that signs the certificates of KubeconfigRequests and nothing else, whose
	// rotation ends every such certificate signed before it, and the streams
	// they opened with the API server's roll, and touches no node and no
	// kubeconfig Lodia writes.
	// +required
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="credential cannot change"
	Credential RotationCredential `json:"credential,omitempty"`

	// requestedBy is the username of whoever asks for the rotation, which the
	// admission policy credentialrotations.lodia.io requires to be the
	// requester's own, who must also be allowed to create
	// controlplanes/credentialrotation for the ControlPlane.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="requestedBy cannot change"
	RequestedBy string `json:"requestedBy,omitempty"`

	// gracePeriodSeconds is how long after the rotation's start the old
	// credential stays trusted: 0 to 30 days, and at most a day for
	// KubeconfigRequestCA, since no certificate the request CA signs lives
	// longer. It may only be lowered, which hurries the rotation; the old
	// client CA leaves no sooner than Lodia's own clients run on the new one.
	// +required
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=2592000
	// +kubebuilder:validation:XValidation:rule="self <= oldSelf",message="gracePeriodSeconds can only be lowered"
	GracePeriodSeconds *int64 `json:"gracePeriodSeconds,omitempty"`

	// kubeletCertificates is what becomes of the kubelet signers the old client
	// CA signed, and of the certificates of the nodes they signed: Keep, also
	// when absent, certifies each signer again under the new CA until thirty
	// days, an hour and five minutes after the promotion, or until the
	// signer's own end if that is sooner, so that the nodes keep working until
	// their kubelets renew; Revoke lets the signers leave with the old CA, and
	// every node whose certificate one of them signed is refused until it
	// joins again, by a token from kubeadm token create, then kubeadm reset
	// and kubeadm join on the node: its kubelet presents that certificate
	// until it expires, and then, restarted since its join, needs the
	// bootstrap kubeconfig kubeadm join deletes, while one not restarted since
	// asks with the join token it started with, so its node comes back by
	// itself while that token is valid, as one made with --ttl 0 stays, if
	// its new certificate is signed before the kubelet exits, about five
	// minutes after the expiry at the soonest. While those nodes are most of
	// the nodes, Health holds the controller manager, which signs the
	// certificates of the nodes that join: with Revoke, set the ControlPlane's
	// spec.health.holdControllerManager to false before the old CA leaves,
	// and back once the nodes have joined. It is set only with ClientCA, at
	// creation or never, since what it decides cannot be taken back.
	// +optional
	KubeletCertificates KubeletCertificates `json:"kubeletCertificates,omitempty"`
}

// RotationCredential is the credential a CredentialRotation replaces: ClientCA
// is the CA that signs the identities the tenant's API server trusts, the
// admin kubeconfig and Lodia's own clients among them; KubeconfigRequestCA is
// the CA that signs the certificates of KubeconfigRequests and nothing else.
// +kubebuilder:validation:Enum=ClientCA;KubeconfigRequestCA
type RotationCredential string

const (
	// RotationCredentialClientCA is the tenant's client CA.
	RotationCredentialClientCA RotationCredential = "ClientCA"
	// RotationCredentialKubeconfigRequestCA is the tenant's request CA, which
	// signs KubeconfigRequest certificates.
	RotationCredentialKubeconfigRequestCA RotationCredential = "KubeconfigRequestCA"
)

// KubeletCertificates says whether the kubelet signers of the old client CA
// are kept past it, certified again by the new one, or leave with it.
// +kubebuilder:validation:Enum=Keep;Revoke
type KubeletCertificates string

const (
	// KubeletCertificatesKeep certifies each old kubelet signer again.
	KubeletCertificatesKeep KubeletCertificates = "Keep"
	// KubeletCertificatesRevoke lets the old kubelet signers leave with the
	// old client CA.
	KubeletCertificatesRevoke KubeletCertificates = "Revoke"
)

// CredentialRotationStatus is where the rotation stands. The PKI controller
// writes it.
// +kubebuilder:validation:MinProperties=1
type CredentialRotationStatus struct {
	// conditions include Ready.
	// +optional
	// +listType=map
	// +listMapKey=type
	// +kubebuilder:validation:MaxItems=8
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// startTime is when the new credential was issued: its NotBefore plus the
	// backdate of Lodia's certificates. The grace counts from it.
	// +optional
	StartTime *metav1.Time `json:"startTime,omitempty"`

	// distrustTime is when the old credential leaves the bundle: while the
	// rotation is Prepared, the time its Secret records, or, for the client
	// CA, the end of the floor before which Lodia's own clients may not be
	// left on the old one where that is later; from then on, the time it
	// left.
	// +optional
	DistrustTime *metav1.Time `json:"distrustTime,omitempty"`

	// completionTime is when nothing trusted the old credential any more.
	// +optional
	CompletionTime *metav1.Time `json:"completionTime,omitempty"`
}
