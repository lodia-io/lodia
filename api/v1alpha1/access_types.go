// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// KubeconfigRequest asks for a short-lived kubeconfig in a user's name for the request's public key, whoever made it.
// Lodia answers in status and deletes the request at its deadline.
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

// KubeconfigRequestSpec is whose access to which ControlPlane is asked for, with which key, and for how long.
// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="a KubeconfigRequest cannot change; create another"
type KubeconfigRequestSpec struct {
	// controlPlaneRef names a ControlPlane in this namespace.
	// +required
	ControlPlaneRef LocalReference `json:"controlPlaneRef,omitzero"`

	// username is the requester's own username, or any user's for a requester that may create controlplanes/userkubeconfig for the ControlPlane, as the admission policy kubeconfigrequests.lodia.io requires; the certificate's user is lodia:viewer:<username> with access View and lodia:user:<username> otherwise.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	// +kubebuilder:validation:XValidation:rule="!self.matches(r'[\\p{Cc}\\x{FFFE}\\x{FFFF}]')",message="must hold no control character"
	Username string `json:"username,omitempty"`

	// access is what the kubeconfig may do: ClusterAdmin everything, View read most objects but no Secrets, and without it what the tenant's own RBAC gives the user lodia:user:<username>.
	// +optional
	Access KubeconfigAccess `json:"access,omitempty"`

	// request is a PEM PKCS#10 certificate request, in base64 in a manifest, of which Lodia uses the public key only: RSA of 2048 to 8192 bits, ECDSA P-256, P-384 or P-521, or Ed25519.
	// +required
	// +kubebuilder:validation:MaxLength=5120
	// +kubebuilder:validation:XValidation:rule="string(self).matches(r'^-----BEGIN CERTIFICATE REQUEST-----\\r?\\n[A-Za-z0-9+/=\\r\\n]+-----END CERTIFICATE REQUEST-----[\\r\\n]*$')",message="must be one PEM certificate request"
	Request []byte `json:"request,omitempty"`

	// expirationSeconds counts from the request's creation.
	// Nothing ends one certificate sooner, deleting the request included: a CredentialRotation of KubeconfigRequestCA with gracePeriodSeconds 0 ends them all.
	// +optional
	// +kubebuilder:default=3600
	// +kubebuilder:validation:Minimum=600
	// +kubebuilder:validation:Maximum=86400
	ExpirationSeconds int64 `json:"expirationSeconds,omitempty"`
}

// KubeconfigAccess is what a KubeconfigRequest's certificate carries beyond the user lodia:user:<username>: ClusterAdmin the group lodia:cluster-admins, for which the admission policy requires create on controlplanes/adminkubeconfig for the ControlPlane, and View the group lodia:viewers, with the user lodia:viewer:<username> instead, for which it requires create on controlplanes/viewerkubeconfig; neither permission admits the other level.
// +kubebuilder:validation:Enum=ClusterAdmin;View
type KubeconfigAccess string

const (
	// KubeconfigAccessClusterAdmin puts the certificate in lodia:cluster-admins.
	KubeconfigAccessClusterAdmin KubeconfigAccess = "ClusterAdmin"
	// KubeconfigAccessView puts the certificate in lodia:viewers.
	KubeconfigAccessView KubeconfigAccess = "View"
)

// KubeconfigViewersGroup is the group of a View request's certificate, whose user is lodia:viewer:<username>, so that what the tenant binds to lodia:user:<username> does not add to it.
// Inside the tenant, Tenant binds the group to its ClusterRole lodia:viewer, which reads what upstream's view reads, and nodes, persistent volumes, storage classes and CRDs, but no Secrets, and changes nothing; a platform may bind it to more.
const KubeconfigViewersGroup = "lodia:viewers"

// KubeconfigRequestStatus is the issued kubeconfig.
// +kubebuilder:validation:MinProperties=1
type KubeconfigRequestStatus struct {
	// conditions include Ready.
	// +optional
	// +listType=map
	// +listMapKey=type
	// +kubebuilder:validation:MaxItems=8
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// kubeconfig names the public endpoint and the cluster CA bundle and embeds the certificate, in base64 in a manifest.
	// It has no key: whoever holds the key of the request adds it.
	// +optional
	// +kubebuilder:validation:MaxLength=49152
	Kubeconfig []byte `json:"kubeconfig,omitempty"`

	// expirationTime is the certificate's NotAfter.
	// +optional
	ExpirationTime *metav1.Time `json:"expirationTime,omitempty"`
}

// ComponentCredential gives a component that runs beside a ControlPlane, such as Cluster API or a cloud controller, a ServiceAccount of its own in the tenant, kube-system/lodia-<component>.
// Its name is <ControlPlane>.<component>.
// Lodia keeps a token of the ServiceAccount in the Secret <name>.kubeconfig, controlled by the ControlPlane.
// It asks for seven days and replaces the token each day, or at half its life where the API server's service-account-max-token-expiration grants less than two days.
// Deleting the object deletes the ServiceAccount, which ends its tokens.
// A ControlPlane with spec.restoreFrom gets no token until its restore is complete, it is released and no ControlPlane with the Backup's source UID exists in the namespace.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z0-9]([-a-z0-9]{0,30}[a-z0-9])?[.][a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$')",message="the name must be <ControlPlane>.<component>, such as prod-eu.cluster-autoscaler, with no other dot"
// +kubebuilder:printcolumn:name="Access",type=string,JSONPath=".spec.access"
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=".status.conditions[?(@.type=='Ready')].status"
// +kubebuilder:printcolumn:name="Reason",type=string,JSONPath=".status.conditions[?(@.type=='Ready')].reason"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=".metadata.creationTimestamp"
type ComponentCredential struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is the standard object metadata.
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// spec is what the component may do in the tenant.
	// +optional
	Spec *ComponentCredentialSpec `json:"spec,omitempty"`

	// status says whether the Secret holds a token that works.
	// +optional
	Status ComponentCredentialStatus `json:"status,omitzero"`
}

// ComponentCredentialList is a list of ComponentCredentials.
// +kubebuilder:object:root=true
type ComponentCredentialList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ComponentCredential `json:"items"`
}

// ComponentCredentialSpec is what the component may do in the tenant.
type ComponentCredentialSpec struct {
	// access is what Lodia binds to the ServiceAccount: ClusterAdmin binds cluster-admin through the ClusterRoleBinding lodia:component:<component>.
	// Without it Lodia binds nothing and deletes a binding of that name, and the tenant's own RBAC decides.
	// Lowering it ends no request a token has open, such as a watch.
	// +optional
	Access ComponentAccess `json:"access,omitempty"`
}

// ComponentAccess is what Lodia binds to a component's ServiceAccount in the tenant.
// +kubebuilder:validation:Enum=ClusterAdmin
type ComponentAccess string

const (
	// ComponentAccessClusterAdmin binds the ServiceAccount to cluster-admin.
	ComponentAccessClusterAdmin ComponentAccess = "ClusterAdmin"
)

// ComponentCredentialStatus says whether the Secret holds a token that works.
// +kubebuilder:validation:MinProperties=1
type ComponentCredentialStatus struct {
	// conditions include Ready.
	// +optional
	// +listType=map
	// +listMapKey=type
	// +kubebuilder:validation:MaxItems=8
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// Backup is a sealed copy of a ControlPlane's etcd in the DatastoreClass's store, from which a new ControlPlane can start, and replace its source.
// A Job restores the copy, finds the seal in it, and runs the restore's cleanup on it.
// A Backup without that answer may be Ready all the same, and then says why it was not rehearsed. It outlives its source.
// The copy is restored only through this object, and goes with it from an S3-compatible store.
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

// BackupStatus is the copy's progress, what it was taken of, and where it is.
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

	// kubernetesVersion is the version of the source's API servers, which alone write its etcd, when the Backup started: its status.components.apiServer.version, or its status.target.version while there is none.
	// A ControlPlane restored from the Backup runs the same minor.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=16
	KubernetesVersion string `json:"kubernetesVersion,omitempty"`

	// networking is the source's networking, which a ControlPlane restored from the Backup must have too.
	// +optional
	Networking Networking `json:"networking,omitzero"`

	// snapshots is where the copy is: the store it was sealed in and the Backup's own prefix there.
	// +optional
	Snapshots BackupSnapshotLocation `json:"snapshots,omitzero"`

	// quotaBackendBytes is the source etcd's quota when the Backup started, the one bound Lodia has on the size of the copy: a ControlPlane restored from the Backup needs at least this quota.
	// +optional
	QuotaBackendBytes *resource.Quantity `json:"quotaBackendBytes,omitempty"`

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

	// fromSecret is the part of the store that the provider reads from the credentials Secret.
	// +optional
	FromSecret *StoreSecretFields `json:"fromSecret,omitempty"`
}

// StoreSecretFields are the keys of a store's credentials Secret that name the store rather than authenticate to it, as etcd-backup-restore reads them; an absent key stays unset.
// Each is one provider's.
type StoreSecretFields struct {
	// endpoint is S3's deprecated endpoint key.
	// +optional
	// +kubebuilder:validation:MaxLength=2048
	Endpoint *string `json:"endpoint,omitempty"`

	// region is S3's, which picks the partition, and with it the bucket of that name.
	// +optional
	// +kubebuilder:validation:MaxLength=2048
	Region *string `json:"region,omitempty"`

	// storageAPIEndpoint is GCS's deprecated endpoint key.
	// +optional
	// +kubebuilder:validation:MaxLength=2048
	StorageAPIEndpoint *string `json:"storageAPIEndpoint,omitempty"`

	// storageAccount is the ABS account.
	// +optional
	// +kubebuilder:validation:MaxLength=2048
	StorageAccount *string `json:"storageAccount,omitempty"`

	// domain is ABS's deprecated domain key.
	// +optional
	// +kubebuilder:validation:MaxLength=2048
	Domain *string `json:"domain,omitempty"`

	// authURL is Swift's Keystone, whose catalog names the store.
	// +optional
	// +kubebuilder:validation:MaxLength=2048
	AuthURL *string `json:"authURL,omitempty"`

	// tenantName is the Swift project, whose account holds the containers.
	// +optional
	// +kubebuilder:validation:MaxLength=2048
	TenantName *string `json:"tenantName,omitempty"`

	// domainName is the Keystone domain of the Swift project.
	// +optional
	// +kubebuilder:validation:MaxLength=2048
	DomainName *string `json:"domainName,omitempty"`
}

// CredentialRotation asks for one credential of a ControlPlane to be replaced, and records how the replacement stands.
// Lodia keeps what was asked in its own Secrets, so a replacement that has started runs to its end whatever becomes of the object.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:validation:XValidation:rule="self.spec == oldSelf.spec || !(has(oldSelf.status) && has(oldSelf.status.conditions) && oldSelf.status.conditions.exists(c, c.type == 'Ready' && (c.status == 'True' || c.reason in ['Completing', 'ControlPlaneNotFound', 'PolicyNotEnforced'])))",message="spec can no longer change, and Ready says why; another rotation needs a new CredentialRotation",fieldPath=".spec"
// +kubebuilder:printcolumn:name="ControlPlane",type=string,JSONPath=".spec.controlPlaneRef.name"
// +kubebuilder:printcolumn:name="Credential",type=string,JSONPath=".spec.credential"
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=".status.conditions[?(@.type=='Ready')].status"
// +kubebuilder:printcolumn:name="Reason",type=string,JSONPath=".status.conditions[?(@.type=='Ready')].reason"
// +kubebuilder:printcolumn:name="Grace ends",type=string,JSONPath=".status.graceEndTime"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=".metadata.creationTimestamp"
type CredentialRotation struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is the standard object metadata.
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// spec is the credential to replace, who asked, and how long the old one stays trusted.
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

// CredentialRotationSpec is which credential of which ControlPlane is replaced, who asked, and how long the old credential stays trusted.
// After creation gracePeriodSeconds can only be lowered and ifLost only become Replace; the whole spec stays as it is once Ready is True or its reason is Completing, ControlPlaneNotFound or PolicyNotEnforced.
// +kubebuilder:validation:XValidation:rule="!has(self.gracePeriodSeconds) || self.credential in ['ClusterCA', 'KubeletSigner', 'KubeconfigRequestCA', 'ServiceAccountKey', 'EncryptionKey']",message="gracePeriodSeconds is set only with ClusterCA, KubeletSigner, KubeconfigRequestCA, ServiceAccountKey or EncryptionKey"
// +kubebuilder:validation:XValidation:rule="!has(self.ifLost) || self.credential in ['ClusterCA', 'KubeletSigner', 'ClientCA', 'EtcdCA', 'FrontProxyCA', 'ServiceAccountKey']",message="ifLost is set only with ClusterCA, KubeletSigner, ClientCA, EtcdCA, FrontProxyCA or ServiceAccountKey"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.ifLost) || oldSelf.ifLost != 'Replace' || has(self.ifLost) && self.ifLost == 'Replace'",message="ifLost stays Replace once it is"
// +kubebuilder:validation:XValidation:rule="!has(self.gracePeriodSeconds) || self.credential != 'ClusterCA' || has(self.ifLost) && self.ifLost == 'Replace'",message="gracePeriodSeconds is set with ClusterCA only beside ifLost Replace"
// +kubebuilder:validation:XValidation:rule="self.credential != 'KubeletSigner' || !has(self.ifLost) || self.ifLost != 'Replace' || has(self.gracePeriodSeconds) && self.gracePeriodSeconds == 0",message="ifLost Replace is set with KubeletSigner only beside gracePeriodSeconds 0"
// +kubebuilder:validation:XValidation:rule="(has(self.gracePeriodSeconds) ? self.gracePeriodSeconds : self.credential in ['ClusterCA', 'KubeletSigner'] ? 2592000 : 90000) <= (has(oldSelf.gracePeriodSeconds) ? oldSelf.gracePeriodSeconds : oldSelf.credential in ['ClusterCA', 'KubeletSigner'] ? 2592000 : 90000)",message="gracePeriodSeconds can only be lowered, and left out it is 90000, or 2592000 with ClusterCA and KubeletSigner"
// +kubebuilder:validation:XValidation:rule="self.credential != 'KubeletSigner' || !has(self.gracePeriodSeconds) || self.gracePeriodSeconds > 0 || has(oldSelf.gracePeriodSeconds) && oldSelf.gracePeriodSeconds == 0",message="gracePeriodSeconds cannot be lowered to 0 with KubeletSigner, since an old certificate may have got one of the new signer by now: create another CredentialRotation with 0"
type CredentialRotationSpec struct {
	// controlPlaneRef names a ControlPlane in this namespace.
	// +required
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="controlPlaneRef cannot change"
	ControlPlaneRef LocalReference `json:"controlPlaneRef,omitzero"`

	// credential is the credential to replace: ClusterCA, which cuts nobody off while its key is there, and whose old certificate every node and every kubeconfig goes on trusting until it is replaced; KubeletSigner, which no node notices, unless gracePeriodSeconds ends their certificates sooner, and then they join again; ClientCA, which ends every copy of the kubeconfigs of Lodia and of the control plane's components, and which no node notices; EtcdCA, which restarts the members of etcd one after another, so that an etcd of one member, and the API with it, is away meanwhile; FrontProxyCA, which only an extension API server with a CA file of its own notices; KubeconfigRequestCA, which ends every kubeconfig of a KubeconfigRequest and nothing else; ServiceAccountKey, which ends every token of a ServiceAccount that the old key signed; or EncryptionKey, which has every Secret in etcd written again with a new key, while the old one stays in its file, for reading only.
	// +required
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="credential cannot change"
	Credential RotationCredential `json:"credential,omitempty"`

	// requestedBy is the username of whoever asks for the rotation, which the admission policy credentialrotations.lodia.io requires to be the requester's own, who must also be allowed to create controlplanes/credentialrotation for the ControlPlane.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="requestedBy cannot change"
	RequestedBy string `json:"requestedBy,omitempty"`

	// gracePeriodSeconds is how long the old credential stays trusted: with KubeconfigRequestCA from the rotation's start, with KubeletSigner from when the controller manager signs with the new one, and with ServiceAccountKey from when the new key signs.
	// Left out it is 25 hours, within which the last kubeconfig of the old request CA has expired, so that a longer one changes nothing there.
	// With ClusterCA it is set only beside ifLost Replace, and counts only where the key of the old CA is lost: nodes that joined before the grace, and kubeconfigs from before it, are cut off at its end, and left out it is 30 days.
	// With KubeletSigner left out it is 30 days, within which every node has renewed its certificate by itself.
	// A shorter one is for an end by a date when nothing has leaked: at its end each node that still has an old certificate is cut off until it joins again.
	// A 0 with KubeletSigner cuts every node off at once, before the new signer signs, so that nobody gets a certificate of it for an old one; it is set at creation, and never by lowering.
	// With ClientCA, EtcdCA and FrontProxyCA it is refused, since nothing waits for it.
	// After a leak of the request CA or the kubelet signer set 0: until the grace is over whoever has the old credential goes on using it, and with KubeletSigner gets a certificate of the new signer for it, which outlives the rotation.
	// With ServiceAccountKey every kubelet has renewed the tokens of its pods within 25 hours, while a 0 refuses every pod until its kubelet does, which takes up to an hour, and a day for a token made for longer.
	// With EncryptionKey it is how long the new key is there before it writes, so that a nightly copy of Secret <ControlPlane>-encryption-config has it first.
	// It begins anew after CertificatesReady was False for more than a minute, since nothing is copied then.
	// A 0 waits for no copy, so make one as soon as this object says so.
	// It may only be lowered, which hurries the rotation, and while this object waits for another rotation, that one too, where one of the kubelet signer takes only a 0.
	// +optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=2592000
	GracePeriodSeconds *int64 `json:"gracePeriodSeconds,omitempty"`

	// ifLost is what becomes of a credential whose Secret is lost: Wait, also when absent, and the rotation waits until a copy is put back; or Replace, and Lodia makes a new one without it.
	// Set Replace only if no copy will come: a new cluster CA cuts off every node and every kubeconfig that is not replaced within gracePeriodSeconds, and a new ServiceAccount key refuses every token of the old one at once.
	// A lost kubelet signer needs it only where <ControlPlane>-client-ca is lost, too, and it is set there only beside gracePeriodSeconds 0, since a new signer then cuts every node off at once: put the newest copy of the signer back, or without one <ControlPlane>-client-ca.
	// While the Secret is there it changes nothing, and it counts only until status.graceEndTime is set: what is lost after that waits for its copy, or for another object.
	// It can become Replace while the object waits, and never Wait again.
	// It is set only with ClusterCA, KubeletSigner, ClientCA, EtcdCA, FrontProxyCA and ServiceAccountKey: Lodia replaces a lost request CA by itself, and a lost encryption key never.
	// +optional
	IfLost IfLost `json:"ifLost,omitempty"`
}

// RotationCredential is the credential a CredentialRotation replaces: ClusterCA is the CA that signs what the API server, konnectivity-server and the tunnel serve with, and what the API server shows to kubelets, so every node and every kubeconfig trusts it; KubeletSigner is the CA that signs the certificates that the nodes sign in with; ClientCA is the CA that signs the certificates that Lodia and the control plane's components sign in with; EtcdCA is the CA of etcd's members and of whoever calls them, which only the control plane trusts; FrontProxyCA is the CA that signs what the API server shows to extension API servers, which trust it; KubeconfigRequestCA is the CA that signs the certificates of KubeconfigRequests and nothing else; ServiceAccountKey is the key that signs the tokens of the tenant's ServiceAccounts; EncryptionKey is the key that encrypts the tenant's Secrets in etcd.
// +kubebuilder:validation:Enum=ClusterCA;KubeletSigner;ClientCA;EtcdCA;FrontProxyCA;KubeconfigRequestCA;ServiceAccountKey;EncryptionKey
type RotationCredential string

const (
	// RotationCredentialClusterCA is the tenant's cluster CA.
	RotationCredentialClusterCA RotationCredential = "ClusterCA"
	// RotationCredentialKubeletSigner is the tenant's kubelet signer.
	RotationCredentialKubeletSigner RotationCredential = "KubeletSigner"
	// RotationCredentialClientCA is the tenant's client CA.
	RotationCredentialClientCA RotationCredential = "ClientCA"
	// RotationCredentialEtcdCA is the tenant's etcd CA.
	RotationCredentialEtcdCA RotationCredential = "EtcdCA"
	// RotationCredentialFrontProxyCA is the tenant's front-proxy CA.
	RotationCredentialFrontProxyCA RotationCredential = "FrontProxyCA"
	// RotationCredentialKubeconfigRequestCA is the tenant's request CA, which signs KubeconfigRequest certificates.
	RotationCredentialKubeconfigRequestCA RotationCredential = "KubeconfigRequestCA"
	// RotationCredentialServiceAccountKey is the key that signs the tokens of the tenant's ServiceAccounts.
	RotationCredentialServiceAccountKey RotationCredential = "ServiceAccountKey"
	// RotationCredentialEncryptionKey is the key that encrypts the tenant's Secrets in etcd.
	RotationCredentialEncryptionKey RotationCredential = "EncryptionKey"
)

// IfLost says whether a credential whose Secret is lost is waited for or replaced.
// +kubebuilder:validation:Enum=Wait;Replace
type IfLost string

const (
	// IfLostWait waits until a copy of the lost Secret is put back.
	IfLostWait IfLost = "Wait"
	// IfLostReplace makes a new credential without the lost Secret.
	IfLostReplace IfLost = "Replace"
)

// CredentialRotationStatus is where the rotation stands.
// +kubebuilder:validation:MinProperties=1
type CredentialRotationStatus struct {
	// conditions include Ready.
	// +optional
	// +listType=map
	// +listMapKey=type
	// +kubebuilder:validation:MaxItems=8
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// graceEndTime is when the grace of the old credential ends, once its beginning is known.
	// The old credential leaves after it, but no sooner than all that Lodia runs uses the new one.
	// For a cluster CA whose key is lost it is sooner where a certificate that nobody can renew ends before the grace.
	// A new encryption key writes from then on, and the old one stays for reading.
	// +optional
	GraceEndTime *metav1.Time `json:"graceEndTime,omitempty"`

	// completionTime is when Lodia found that nothing trusts the old credential any more, but for what the message of Ready names.
	// +optional
	CompletionTime *metav1.Time `json:"completionTime,omitempty"`
}
