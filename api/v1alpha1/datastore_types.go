// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// DatastoreClass is how a dedicated etcd is built.
// The class annotated lodia.io/is-default-class: "true" serves ControlPlanes that name none.
// An edit of etcd, backup or placement restarts the etcd of every ControlPlane on the class, each in its maintenance window.
// New credentials and a new region reach them at once and restart nothing.
// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster,shortName=dsc
// +kubebuilder:printcolumn:name="Storage",type=string,JSONPath=".spec.storage.storageClassName"
// +kubebuilder:printcolumn:name="Backups",type=string,JSONPath=".spec.backup.store.provider"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=".metadata.creationTimestamp"
type DatastoreClass struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is the standard object metadata.
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// spec is how the etcd is built.
	// +required
	Spec DatastoreClassSpec `json:"spec"`
}

// DatastoreClassList is a list of DatastoreClasses.
// +kubebuilder:object:root=true
type DatastoreClassList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []DatastoreClass `json:"items"`
}

// DefaultQuotaBackendBytes is the quota of a class that sets none.
const DefaultQuotaBackendBytes = "4Gi"

// DatastoreClassSpec describes a dedicated etcd. Members follow the ControlPlane: one, or three with high availability.
// +kubebuilder:validation:XValidation:rule="!quantity(string(self.storage.size)).isLessThan((has(self.etcd) ? quantity(string(self.etcd.quotaBackendBytes)) : quantity('4Gi')).add(has(self.etcd) ? quantity(string(self.etcd.quotaBackendBytes)) : quantity('4Gi')))",message="storage.size must be at least twice the etcd quota, etcd.quotaBackendBytes or 4Gi: defragmentation writes a copy of the database beside it"
type DatastoreClassSpec struct {
	// etcd configures the members.
	// +optional
	Etcd *EtcdSettings `json:"etcd,omitempty"`

	// storage is the members' volumes.
	// +required
	Storage EtcdStorage `json:"storage"`

	// backup is where and how often snapshots go; without it, no backups.
	// +optional
	Backup EtcdBackup `json:"backup,omitzero"`

	// placement says where members run.
	// +optional
	Placement *Placement `json:"placement,omitempty"`
}

// EtcdSettings configure etcd members.
// +kubebuilder:validation:XValidation:rule="self.autoCompactionMode == 'periodic' ? self.autoCompactionRetention.matches('^[0-9]{1,6}$') || duration(self.autoCompactionRetention) >= duration('0s') : self.autoCompactionRetention.matches('^[0-9]{1,18}$')",message="autoCompactionRetention must be a duration, or hours of at most 6 digits, in periodic mode, and a number of at most 18 digits in revision mode"
type EtcdSettings struct {
	// quotaBackendBytes is the database size past which etcd takes no writes but deletes until space is freed.
	// An existing etcd takes a larger one only up to half of its volume, which never grows.
	// +optional
	// +kubebuilder:default="4Gi"
	// +kubebuilder:validation:XValidation:rule="quantity(string(self)).isGreaterThan(quantity('0'))",message="must be greater than zero"
	QuotaBackendBytes *resource.Quantity `json:"quotaBackendBytes,omitempty"`

	// autoCompactionMode is etcd's own compaction's mode, periodic or revision.
	// +optional
	// +kubebuilder:default=periodic
	// +kubebuilder:validation:Enum=periodic;revision
	AutoCompactionMode string `json:"autoCompactionMode,omitempty"`

	// autoCompactionRetention is a number of hours or a duration in periodic mode, a revision count in revision mode; etcd refuses to start with anything else.
	// +optional
	// +kubebuilder:default="15m"
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=32
	AutoCompactionRetention string `json:"autoCompactionRetention,omitempty"`

	// defragmentationSchedule is a cron expression of five fields separated by single spaces, without lists, whose ranges ascend and whose days of the week run from 1 to 6, since etcd-druid refuses 0 and the backup sidecar 7; */7 selects Sunday.
	// Defragmentation runs followers first, the leader last.
	// Without a schedule it runs at midnight UTC every third day.
	// +optional
	// +kubebuilder:validation:MinLength=1
	DefragmentationSchedule CronSchedule `json:"defragmentationSchedule,omitempty"`

	// resources of each member's etcd, merged by name over the operator's defaults.resources.etcd.
	// +optional
	Resources *Resources `json:"resources,omitempty"`

	// sidecarResources of each member's backup-restore sidecar, which runs in every member, a class without a store included, merged by name over the operator's defaults.resources.etcd-backup-restore.
	// +optional
	SidecarResources *Resources `json:"sidecarResources,omitempty"`
}

// CronSchedule is a cron expression both etcd-druid and the backup sidecar accept.
// +kubebuilder:validation:MaxLength=64
// +kubebuilder:validation:Pattern=`^(\*|[1-5]?[0-9]|[1-5]?[0-9]-[1-5]?[0-9]|(?:[1-9]|[1-4][0-9]|5[0-9])\/(?:[1-9]|[1-4][0-9]|5[0-9]|60)|\*\/(?:[1-9]|[1-4][0-9]|5[0-9]|60))\s+(\*|[0-9]|1[0-9]|2[0-3]|[0-9]-(?:[0-9]|1[0-9]|2[0-3])|1[0-9]-(?:1[0-9]|2[0-3])|2[0-3]-2[0-3]|(?:[1-9]|1[0-9]|2[0-3])\/(?:[1-9]|1[0-9]|2[0-4])|\*\/(?:[1-9]|1[0-9]|2[0-4]))\s+(\*|[1-9]|[12][0-9]|3[01]|[1-9]-(?:[1-9]|[12][0-9]|3[01])|[12][0-9]-(?:[12][0-9]|3[01])|3[01]-3[01]|(?:[1-9]|[12][0-9]|30)\/(?:[1-9]|[12][0-9]|3[01])|\*\/(?:[1-9]|[12][0-9]|3[01]))\s+(\*|[1-9]|1[0-2]|[1-9]-(?:[1-9]|1[0-2])|1[0-2]-1[0-2]|(?:[1-9]|1[0-2])\/(?:[1-9]|1[0-2])|\*\/(?:[1-9]|1[0-2]))\s+(\*|[1-7]|[1-6]-[1-7]|[1-6]\/[1-7]|\*\/[1-7])$`
// +kubebuilder:validation:XValidation:rule="self.matches('^[^ ]+ [^ ]+ [^ ]+ [^ ]+ [^ ]+$')",message="must be five fields separated by single spaces"
// +kubebuilder:validation:XValidation:rule="self.split(' ').all(f, !f.split('/')[0].matches('^[0-9]+-[0-9]+$') || int(f.split('/')[0].split('-')[0]) <= int(f.split('/')[0].split('-')[1]))",message="every range must ascend"
// +kubebuilder:validation:XValidation:rule="self.split(' ').size() != 5 || !self.split(' ')[4].matches('^(7|[1-6]-7)$')",message="the day of the week cannot be 7"
type CronSchedule string

// EtcdStorage is the members' persistent volumes.
type EtcdStorage struct {
	// storageClassName is the StorageClass; absent means the cluster's default.
	// A change reaches only an etcd created after it.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	StorageClassName string `json:"storageClassName,omitempty"`

	// size of each member's volume. A change reaches only an etcd created after it: the volumes of a running one never grow.
	// +required
	Size resource.Quantity `json:"size"`

	// reclaimPolicy is what happens to the volumes and the continuous snapshots of a deleted ControlPlane: Delete deletes both, the snapshots on S3-compatible stores alone; Retain keeps both, and so does a class that is gone.
	// +optional
	// +kubebuilder:default=Retain
	// +kubebuilder:validation:Enum=Delete;Retain
	ReclaimPolicy string `json:"reclaimPolicy,omitempty"`
}

// EtcdBackup is continuous snapshots to object storage.
type EtcdBackup struct {
	// store is the bucket.
	// +required
	Store BackupStore `json:"store,omitzero"`

	// fullSnapshotSchedule is a cron expression as etcd.defragmentationSchedule takes it, of a day that comes.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:default="0 0 * * *"
	// +kubebuilder:validation:XValidation:rule="!self.matches('^[^ ]+ [^ ]+ (3[01](-3[01]|/[0-9]+)? 2(-2|/1[12])?|31(-31)? ([469]|4-4|6-6|9-9|11|11-11|2/[79]|4/([579]|1[0-2])|6/([5789]|1[0-2])|9/([24-9]|1[0-2])|11/([2-9]|1[0-2]))) [*](/1)?$')",message="this day never comes, and the backup sidecar would take one full snapshot after another"
	FullSnapshotSchedule CronSchedule `json:"fullSnapshotSchedule,omitempty"`

	// deltaSnapshotPeriodSeconds is how often a delta snapshot is taken: a member restored from the store loses the writes after the last one.
	// 0 takes none, so it loses all since the last full snapshot.
	// +optional
	// +kubebuilder:default=300
	// +kubebuilder:validation:Minimum=0
	DeltaSnapshotPeriodSeconds *int32 `json:"deltaSnapshotPeriodSeconds,omitempty"`

	// retention is how many full snapshots are kept; without it the newest 7, etcd-druid's default.
	// +optional
	Retention *BackupRetention `json:"retention,omitempty"`
}

// BackupStore is an object storage bucket.
// +kubebuilder:validation:XValidation:rule="self.provider != 'Swift' || !has(self.endpoint)",message="Swift's endpoint comes from authURL in the credentials Secret: the backup sidecar ignores this one"
type BackupStore struct {
	// provider is the object store's kind.
	// +required
	Provider StoreProvider `json:"provider,omitempty"`

	// bucket name.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-zA-Z0-9][a-zA-Z0-9._-]{1,61}[a-zA-Z0-9]$`
	Bucket string `json:"bucket,omitempty"`

	// @todo: refuses what etcd-backup-restore's parser misreads; remove with todo.md's v1/ prefix item.

	// prefix inside the bucket; each ControlPlane's snapshots go under <prefix>/<namespace UID>/controlplanes/<ControlPlane UID>.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:XValidation:rule="!(self + '/').contains('v1/')",message="must neither contain v1/ nor end in v1: etcd-backup-restore's snapshot parser takes the last v1/ in a key for its layout and would ignore every snapshot under this prefix"
	// +kubebuilder:validation:XValidation:rule="!self.startsWith('/')",message="must not begin with /: a store may keep a key without its leading slash while it lists a prefix as given, so neither a restore nor a deletion would find the snapshots under this prefix"
	// +kubebuilder:validation:XValidation:rule="!('/' + self + '/').contains('/../')",message="must not hold a .. segment: a store may refuse a key with one, so no snapshot would be written under this prefix and its deletion could not list it"
	// +kubebuilder:validation:XValidation:rule="!self.matches(r'[\\p{Cc}\\x{FFFE}\\x{FFFF}]')",message="must not hold a control character, U+FFFE or U+FFFF: a store may refuse a key with one, or fail a listing under it, and the API server refuses an apply of an Etcd that names most of them, so no snapshot would be written under this prefix and its deletion could not list it"
	Prefix string `json:"prefix,omitempty"`

	// region of the bucket.
	// An S3 store needs one, here or under the key region of the credentials Secret: the backup sidecar does not start without it.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	Region string `json:"region,omitempty"`

	// endpoint for S3-compatible stores.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	// +kubebuilder:validation:XValidation:rule="self.startsWith('https://') || self.startsWith('http://')",message="must be a URL"
	// +kubebuilder:validation:XValidation:rule="isURL(self)",message="must be a URL"
	Endpoint string `json:"endpoint,omitempty"`

	// secretRef names the Secret with the credentials, under etcd-backup-restore's keys: for S3 accessKeyID and secretAccessKey, and for most other S3-compatible stores s3ForcePathStyle: "true".
	// Lodia copies it into each tenant's namespace.
	// +required
	SecretRef SecretReference `json:"secretRef,omitzero"`
}

// StoreProvider is the kind of an object store: S3, GCS, ABS or Swift.
// +kubebuilder:validation:Enum=S3;GCS;ABS;Swift
type StoreProvider string

// BackupRetention is how many snapshots are kept.
type BackupRetention struct {
	// fullSnapshots is how many full snapshots a running ControlPlane keeps, the newest.
	// Each Backup takes one too, and so does a roll that changes an image or the number of members, so they span fewer days than the schedule.
	// Only the newest keeps the delta snapshots after it: an older one restores to its own revision.
	// +optional
	// +kubebuilder:default=30
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=3650
	FullSnapshots int32 `json:"fullSnapshots,omitempty"`
}
