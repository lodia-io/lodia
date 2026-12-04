// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// DatastoreClass is how a dedicated etcd is built. The class annotated
// lodia.io/is-default-class: "true" serves ControlPlanes that name none.
// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster,shortName=dsc
// +kubebuilder:printcolumn:name="Storage",type=string,JSONPath=".spec.storage.className"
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

// DatastoreClassSpec describes a dedicated etcd. Members follow the
// ControlPlane: one, or three with high availability.
// +kubebuilder:validation:XValidation:rule="!quantity(string(self.storage.size)).isLessThan((has(self.etcd) && has(self.etcd.quotaBackendBytes) ? quantity(string(self.etcd.quotaBackendBytes)) : quantity('4Gi')).add(has(self.etcd) && has(self.etcd.quotaBackendBytes) ? quantity(string(self.etcd.quotaBackendBytes)) : quantity('4Gi')))",message="storage.size must be at least twice the etcd quota, etcd.quotaBackendBytes or 4Gi: defragmentation writes a copy of the database beside it"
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
type EtcdSettings struct {
	// quotaBackendBytes is the database size limit, above zero: the backup
	// sidecar refuses to start with zero or less.
	// +optional
	// +kubebuilder:default="4Gi"
	// +kubebuilder:validation:XValidation:rule="quantity(string(self)).isGreaterThan(quantity('0'))",message="must be greater than zero"
	QuotaBackendBytes *resource.Quantity `json:"quotaBackendBytes,omitempty"`

	// autoCompaction is etcd's own compaction.
	// +optional
	AutoCompaction *AutoCompaction `json:"autoCompaction,omitempty"`

	// defragmentation runs followers first, the leader last.
	// +optional
	Defragmentation Defragmentation `json:"defragmentation,omitzero"`

	// resources of each member's etcd, merged by name over the operator's
	// defaults.resources.etcd.
	// +optional
	Resources *Resources `json:"resources,omitempty"`

	// sidecarResources of each member's backup-restore sidecar, which runs in
	// every member, a class without a store included, merged by name over the
	// operator's defaults.resources.etcd-backup-restore.
	// +optional
	SidecarResources *Resources `json:"sidecarResources,omitempty"`
}

// AutoCompaction is etcd's compaction mode and retention.
// +kubebuilder:validation:XValidation:rule="!has(self.retention) || self.retention.matches('^[0-9]+$') || ((!has(self.mode) || self.mode == 'periodic') && duration(self.retention) >= duration('0s'))",message="retention must be a number, or in periodic mode a duration"
type AutoCompaction struct {
	// mode is periodic or revision.
	// +optional
	// +kubebuilder:default=periodic
	// +kubebuilder:validation:Enum=periodic;revision
	Mode string `json:"mode,omitempty"`

	// retention is a number of hours or a duration in periodic mode, a
	// revision count in revision mode; etcd refuses to start with anything
	// else.
	// +optional
	// +kubebuilder:default="15m"
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=32
	Retention string `json:"retention,omitempty"`
}

// Defragmentation is a cron schedule.
type Defragmentation struct {
	// schedule is a cron expression of five fields separated by single
	// spaces, without lists, whose ranges ascend and whose days of the week
	// run from 1 to 6, since etcd-druid refuses 0 and the backup sidecar 7;
	// */7 selects Sunday.
	// +required
	// +kubebuilder:validation:MinLength=1
	Schedule CronSchedule `json:"schedule,omitempty"`
}

// CronSchedule is a cron expression both etcd-druid and the backup sidecar
// accept.
// +kubebuilder:validation:MaxLength=64
// +kubebuilder:validation:Pattern=`^(\*|[1-5]?[0-9]|[1-5]?[0-9]-[1-5]?[0-9]|(?:[1-9]|[1-4][0-9]|5[0-9])\/(?:[1-9]|[1-4][0-9]|5[0-9]|60)|\*\/(?:[1-9]|[1-4][0-9]|5[0-9]|60))\s+(\*|[0-9]|1[0-9]|2[0-3]|[0-9]-(?:[0-9]|1[0-9]|2[0-3])|1[0-9]-(?:1[0-9]|2[0-3])|2[0-3]-2[0-3]|(?:[1-9]|1[0-9]|2[0-3])\/(?:[1-9]|1[0-9]|2[0-4])|\*\/(?:[1-9]|1[0-9]|2[0-4]))\s+(\*|[1-9]|[12][0-9]|3[01]|[1-9]-(?:[1-9]|[12][0-9]|3[01])|[12][0-9]-(?:[12][0-9]|3[01])|3[01]-3[01]|(?:[1-9]|[12][0-9]|30)\/(?:[1-9]|[12][0-9]|3[01])|\*\/(?:[1-9]|[12][0-9]|3[01]))\s+(\*|[1-9]|1[0-2]|[1-9]-(?:[1-9]|1[0-2])|1[0-2]-1[0-2]|(?:[1-9]|1[0-2])\/(?:[1-9]|1[0-2])|\*\/(?:[1-9]|1[0-2]))\s+(\*|[1-7]|[1-6]-[1-7]|[1-6]\/[1-7]|\*\/[1-7])$`
// +kubebuilder:validation:XValidation:rule="self.matches('^[^ ]+ [^ ]+ [^ ]+ [^ ]+ [^ ]+$')",message="must be five fields separated by single spaces"
// +kubebuilder:validation:XValidation:rule="self.split(' ').all(f, !f.split('/')[0].matches('^[0-9]+-[0-9]+$') || int(f.split('/')[0].split('-')[0]) <= int(f.split('/')[0].split('-')[1]))",message="every range must ascend"
// +kubebuilder:validation:XValidation:rule="self.split(' ').size() != 5 || !self.split(' ')[4].matches('^(7|[1-6]-7)$')",message="the day of the week cannot be 7"
type CronSchedule string

// EtcdStorage is the members' persistent volumes.
type EtcdStorage struct {
	// className is the StorageClass; absent means the cluster's default.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	ClassName string `json:"className,omitempty"`

	// size of each member's volume.
	// +required
	Size resource.Quantity `json:"size"`

	// reclaimPolicy is what happens to the volumes and the continuous
	// snapshots of a deleted ControlPlane: Delete deletes both, Retain keeps
	// both, and a class that is gone keeps both.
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

	// fullSnapshotSchedule is a cron expression as defragmentation.schedule
	// takes it.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:default="0 0 * * *"
	FullSnapshotSchedule CronSchedule `json:"fullSnapshotSchedule,omitempty"`

	// deltaSnapshotPeriodSeconds is how often a delta snapshot is taken; 0
	// takes none.
	// +optional
	// +kubebuilder:default=300
	// +kubebuilder:validation:Minimum=0
	DeltaSnapshotPeriodSeconds *int32 `json:"deltaSnapshotPeriodSeconds,omitempty"`

	// retention is how long snapshots are kept.
	// +optional
	Retention *BackupRetention `json:"retention,omitempty"`
}

// BackupStore is an object storage bucket.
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

	// prefix inside the bucket; each ControlPlane's snapshots go under
	// <prefix>/<namespace UID>/controlplanes/<ControlPlane UID>. It neither
	// contains v1/ nor ends in v1, which etcd-backup-restore would misread,
	// does not begin with /, which a store may drop from a key while it
	// lists a prefix as given, and holds no .. segment, which a store may
	// refuse in a key, and no control character, U+FFFE or U+FFFF, which a
	// store may refuse in a key and the API server in an apply of the Etcd.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:XValidation:rule="!(self + '/').contains('v1/')",message="must neither contain v1/ nor end in v1: etcd-backup-restore's snapshot parser takes the last v1/ in a key for its layout and would ignore every snapshot under this prefix"
	// +kubebuilder:validation:XValidation:rule="!self.startsWith('/')",message="must not begin with /: a store may keep a key without its leading slash while it lists a prefix as given, so neither a restore nor a deletion would find the snapshots under this prefix"
	// +kubebuilder:validation:XValidation:rule="!('/' + self + '/').contains('/../')",message="must not hold a .. segment: a store may refuse a key with one, so no snapshot would be written under this prefix and its deletion could not list it"
	// +kubebuilder:validation:XValidation:rule="!self.matches(r'[\\p{Cc}\\x{FFFE}\\x{FFFF}]')",message="must not hold a control character, U+FFFE or U+FFFF: a store may refuse a key with one, or fail a listing under it, and the API server refuses an apply of an Etcd that names most of them, so no snapshot would be written under this prefix and its deletion could not list it"
	Prefix string `json:"prefix,omitempty"`

	// region of the bucket.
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

	// secretRef names the credentials.
	// +required
	SecretRef SecretReference `json:"secretRef,omitzero"`
}

// StoreProvider is the kind of an object store: S3, GCS, ABS or Swift.
// +kubebuilder:validation:Enum=S3;GCS;ABS;Swift
type StoreProvider string

// BackupRetention is how long snapshots live.
type BackupRetention struct {
	// fullSnapshots is how many full snapshots a running ControlPlane keeps,
	// the newest: days, at the default schedule. Only the newest keeps the
	// delta snapshots after it, since no delta retention period is set, so an
	// older one restores to its own revision.
	// +optional
	// +kubebuilder:default=30
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=3650
	FullSnapshots int32 `json:"fullSnapshots,omitempty"`
}
