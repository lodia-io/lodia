// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

// Condition types, each with its one writer.
const (
	ConditionCertificatesReady     = "CertificatesReady"     // the builder
	ConditionAccessReady           = "AccessReady"           // Tenant
	ConditionCAValidityAcceptable  = "CAValidityAcceptable"  // the builder
	ConditionDatastoreReady        = "DatastoreReady"        // the builder
	ConditionAPIServerReady        = "APIServerReady"        // the builder
	ConditionRoutesReady           = "RoutesReady"           // the builder, in gateway mode only
	ConditionLoadBalancerReady     = "LoadBalancerReady"     // the builder, in loadBalancer mode only
	ConditionAddonsApplied         = "AddonsApplied"         // Tenant
	ConditionAddonsAvailable       = "AddonsAvailable"       // Tenant
	ConditionReachable             = "Reachable"             // Health
	ConditionControllersLeading    = "ControllersLeading"    // Health
	ConditionControllerManagerHeld = "ControllerManagerHeld" // Health
	ConditionBackupReady           = "BackupReady"           // the rehearsal of backups
	ConditionRehearsed             = "Rehearsed"             // the rehearsal
	ConditionProgressing           = "Progressing"           // the builder
	ConditionReady                 = "Ready"                 // the builder
	ConditionCopyDeleted           = "CopyDeleted"           // backup reconciler
)

// Reasons several conditions share. Reconciling, Unknown, is that of a condition whose writer has not looked yet.
// WaitingFor<X> is an input awaited, False but on CAValidityAcceptable, which is Unknown, and on a ComponentCredential, whose Ready keeps its last word on the token: X is a condition type without "Ready", or Ready itself (WaitingForReady), a spec or status field (WaitingForWindow, WaitingForNodes), or the kind of a named object that is not ready yet.
// Unsupported is a Kubernetes version this release does not run, or a minor step it does not take, the version or the minor named in the message; <Capability>Unsupported is an environment that cannot serve the spec.
// <Kind>NotFound is a named object that does not exist.
// Refused is the API server a controller writes to refusing one of its objects, the object named in the message.
// ObjectsControlledElsewhere is an object under a writer's names that another owner keeps, the object and its owner named in the message.
// Under either, AuthenticationInvalid or SecretNotFound a readiness condition keeps the status of what exists and serves, True with the refusal's reason or False with its own, the refusal ending the message and the condition staying at the generation it describes, and is False with the refusal's while what it reports is missing.
// The exceptions: CertificatesReady is False as soon as one Secret cannot be written, and another owner's object turns it, DatastoreReady over the Etcd, APIServerReady over a Deployment or, outside loadBalancer mode, a Service, RoutesReady and LoadBalancerReady False.
// A writer held for the running operator revision tries the grant's writes by dry run while its condition is not True or holds a refusal: a dry run refused is Refused, and RefusedBeforeHold, True, is a refusal that no dry run can try, since an admission webhook does not support dry run, named in the message with the webhook.
// APIServerReady's DiscoveryUnsupported and TooManyIssuers are no refusals: they say why the API server keeps signing with an issuer the spec does not ask for, hold nothing, and are the reason, True, while the condition would read Ready, and the end of the message under any other.
const (
	ReasonReconciling                = "Reconciling"
	ReasonReady                      = "Ready"
	ReasonUnsupported                = "Unsupported"
	ReasonDeleting                   = "Deleting"
	ReasonRefused                    = "Refused"
	ReasonRefusedBeforeHold          = "RefusedBeforeHold"
	ReasonObjectsControlledElsewhere = "ObjectsControlledElsewhere"
	ReasonWaitingForEndpoint         = "WaitingForEndpoint"
	ReasonWaitingForTarget           = "WaitingForTarget"
	ReasonWaitingForCertificates     = "WaitingForCertificates"
	ReasonWaitingForDatastore        = "WaitingForDatastore"
	ReasonWaitingForAPIServer        = "WaitingForAPIServer"
	ReasonWaitingForAccess           = "WaitingForAccess"
	ReasonWaitingForBackup           = "WaitingForBackup"
	ReasonNoBackupStore              = "NoBackupStore"
	ReasonFailed                     = "Failed"
)

// CertificatesReady.
const (
	ReasonIssued                     = "Issued"
	ReasonIssuing                    = "Issuing"
	ReasonCAMissing                  = "CAMissing"
	ReasonCAExpired                  = "CAExpired"
	ReasonSecretsControlledElsewhere = "SecretsControlledElsewhere"
	ReasonSecretUnreadable           = "SecretUnreadable"
	ReasonSecretsExist               = "SecretsExist"
)

// CAValidityAcceptable.
const (
	ReasonValid      = "Valid"
	ReasonCAExpiring = "CAExpiring"
)

// AccessReady.
const (
	ReasonBound   = "Bound"
	ReasonBinding = "Binding"
)

// DatastoreReady.
const (
	ReasonProvisioning            = "Provisioning"
	ReasonDatastoreClassNotFound  = "DatastoreClassNotFound"
	ReasonDatastoreClassAmbiguous = "DatastoreClassAmbiguous"
	ReasonVolumesExist            = "VolumesExist"
	ReasonQuorumLost              = "QuorumLost"
	ReasonSpaceExceeded           = "SpaceExceeded"
	ReasonRestoring               = "Restoring"
	ReasonBackupNotFound          = "BackupNotFound"
	ReasonBackupIncompatible      = "BackupIncompatible"
	ReasonRestoreFailed           = "RestoreFailed"
	ReasonCAPredatesControlPlane  = "CAPredatesControlPlane"
	ReasonSecretNotFound          = "SecretNotFound"
	ReasonMemberRestored          = "MemberRestored"
)

// APIServerReady.
const (
	ReasonUnavailable              = "Unavailable"
	ReasonProgressDeadlineExceeded = "ProgressDeadlineExceeded"
	ReasonAuthenticationInvalid    = "AuthenticationInvalid"
	ReasonDiscoveryUnsupported     = "DiscoveryUnsupported"
	ReasonTooManyIssuers           = "TooManyIssuers"
)

// RoutesReady: Accepted, True, when every route of the ControlPlane is applied, Accepted and ResolvedRefs at its generation, a ResolvedRefs False with reason EndpointsNotFound counting as resolved; Refused and ObjectsControlledElsewhere as above.
const (
	ReasonAccepted           = "Accepted"
	ReasonGatewayNotFound    = "GatewayNotFound"
	ReasonGatewayUnsupported = "GatewayUnsupported"
	ReasonRouteNotAccepted   = "RouteNotAccepted"
	ReasonHostnameConflict   = "HostnameConflict"
)

// LoadBalancerReady, over the API server's Service and konnectivity's, each with its own host, endpoint.loadBalancer.host and endpoint.loadBalancer.konnectivity.host: Ready, True, when a Service's load balancer reports an address, and with an IP host, that address; Unverified, True, when its host is an IP address and the load balancer reports only host names, so the two cannot be compared; WaitingForLoadBalancer, False, while it reports none; AddressMismatch, False, when its host is an IP address its IP addresses do not include.
// The condition is False when either Service is, under the reason of the first in the order False before True, then WaitingForLoadBalancer, AddressMismatch, Unverified and Ready, the API server's Service first; Refused and ObjectsControlledElsewhere as above.
const (
	ReasonUnverified             = "Unverified"
	ReasonWaitingForLoadBalancer = "WaitingForLoadBalancer"
	ReasonAddressMismatch        = "AddressMismatch"
)

// AddonsApplied and AddonsAvailable.
const (
	ReasonApplied        = "Applied"
	ReasonApplying       = "Applying"
	ReasonAvailable      = "Available"
	ReasonRolloutPending = "RolloutPending"
)

// Reachable.
const (
	ReasonReachable           = "Reachable"
	ReasonExternalProbeFailed = "ExternalProbeFailed"
	ReasonInternalProbeFailed = "InternalProbeFailed"
)

// ControllersLeading.
const (
	ReasonLeading                     = "Leading"
	ReasonHeld                        = "Held"
	ReasonControllerManagerNotLeading = "ControllerManagerNotLeading"
	ReasonSchedulerNotLeading         = "SchedulerNotLeading"
	ReasonAwaitingRelease             = "AwaitingRelease"
	ReasonSourceExists                = "SourceExists"
)

// BackupReady: SnapshotsPending and Rehearsing, Unknown, before the first snapshot and before the first restore of them has ended; BackupFailed, False, while none arrives; RehearsalFailed, False, until a restore succeeds.
const (
	ReasonBackupSucceeded  = "BackupSucceeded"
	ReasonBackupFailed     = "BackupFailed"
	ReasonSnapshotsPending = "SnapshotsPending"
	ReasonStoreUnsupported = "StoreUnsupported"
	ReasonRehearsalFailed  = "RehearsalFailed"
)

// A Backup's Ready: Snapshotting, Copying and Rehearsing, Unknown, while it is taken, copied and restored by a Job; Completed, True, once the Job found the seal in the copy, or the message says why the copy was not rehearsed, or which ControlPlane still holds a deleted Backup; Failed, False, for good.
const (
	ReasonControlPlaneNotFound = "ControlPlaneNotFound"
	ReasonSnapshotting         = "Snapshotting"
	ReasonCopying              = "Copying"
	ReasonCompleted            = "Completed"
	ReasonSealLost             = "SealLost"
)

// A Backup's CopyDeleted: False Deleting while its deletion waits for the restores registered on it, its copy task or the store, the step in the message; False under a refusal while the store or its credentials hold it (Refused, SecretNotFound, DatastoreClassNotFound, StoreMoved: the class no longer names the store the copy is in); False Kept once lodia.io/keep-snapshots keeps the copy; True Deleted once the copy's prefix is found empty.
const (
	ReasonStoreMoved = "StoreMoved"
	ReasonKept       = "Kept"
	ReasonDeleted    = "Deleted"
)

// A ComponentCredential's Ready has no reason of its own: Issued is True, and ControlPlaneNotFound and ObjectsControlledElsewhere are False.
// Under WaitingForAccess, AwaitingRelease, Refused and Deleting it keeps the tenant's last answer about the token, and is False without a Secret.

// A KubeconfigRequest's Ready.
const (
	ReasonRequestInvalid    = "RequestInvalid"
	ReasonPolicyNotEnforced = "PolicyNotEnforced"
)

// A CredentialRotation's Ready: Preparing, Prepared and Completing are the stages, False, and Completed, True, is the end; Paused, WaitingForCertificates, ControlPlaneNotFound and PolicyNotEnforced as above; RotationInProgress is an object refused while another rotation of its credential is under way, and RecordLost one that was decided and that no Secret names any more.
const (
	ReasonPreparing          = "Preparing"
	ReasonPrepared           = "Prepared"
	ReasonCompleting         = "Completing"
	ReasonRotationInProgress = "RotationInProgress"
	ReasonRecordLost         = "RecordLost"
)

// ControllerManagerHeld.
const (
	ReasonNodesSilent  = "NodesSilent"
	ReasonNotHeld      = "NotHeld"
	ReasonHoldBlocked  = "HoldBlocked"
	ReasonDisabled     = "Disabled"
	ReasonTooManyNodes = "TooManyNodes"
)

// Rehearsed: Rehearsing and RehearsalLimit, Unknown, while a copy runs or waits for a place; Passed, True; APIServerFailed, ListFailed and CopyFailed, False; Refused and ObjectsControlledElsewhere as above.
const (
	ReasonRehearsing      = "Rehearsing"
	ReasonRehearsalLimit  = "RehearsalLimit"
	ReasonPassed          = "Passed"
	ReasonAPIServerFailed = "APIServerFailed"
	ReasonListFailed      = "ListFailed"
	ReasonCopyFailed      = "CopyFailed"
)

// Progressing and Ready.
const (
	ReasonIdle                        = "Idle"
	ReasonPaused                      = "Paused"
	ReasonRollingOut                  = "RollingOut"
	ReasonUpgrading                   = "Upgrading"
	ReasonMaintaining                 = "Maintaining"
	ReasonWaitingForWindow            = "WaitingForWindow"
	ReasonWaitingForReady             = "WaitingForReady"
	ReasonFleetLimit                  = "FleetLimit"
	ReasonWaitingForNodes             = "WaitingForNodes"
	ReasonControllerManagerHeld       = "ControllerManagerHeld"
	ReasonTimeZoneUnsupported         = "TimeZoneUnsupported"
	ReasonMaintenanceFailed           = "MaintenanceFailed"
	ReasonLatestGenerationNotObserved = "LatestGenerationNotObserved"
)

// WarningGroup is what a reason of WarningReasons reports.
type WarningGroup string

const (
	// WarningRefusal is a spec, or an object a controller finds, that it does not serve as it is.
	WarningRefusal WarningGroup = "Refusal"
	// WarningFailure is a change or an operation that did not complete, or writes the datastore acknowledged and lost.
	WarningFailure WarningGroup = "Failure"
	// WarningLoss is something that served and no longer does, or will not.
	WarningLoss WarningGroup = "Loss"
)

// WarningReasons are the reasons whose event can be Warning, by group; every other reason's event is Normal.
// A failure's event is Warning whatever it replaces; a refusal's or a loss's only when the condition it replaces is True, or has a reason that is neither a first pass, a wait nor another of these
// (docs/decisions/metrics-are-part-of-the-api.md).
var WarningReasons = map[string]WarningGroup{
	ReasonUnsupported:                WarningRefusal,
	ReasonGatewayUnsupported:         WarningRefusal,
	ReasonTimeZoneUnsupported:        WarningRefusal,
	ReasonRefused:                    WarningRefusal,
	ReasonRefusedBeforeHold:          WarningRefusal,
	ReasonObjectsControlledElsewhere: WarningRefusal,
	ReasonSecretsControlledElsewhere: WarningRefusal,
	ReasonSecretsExist:               WarningRefusal,
	ReasonDatastoreClassNotFound:     WarningRefusal,
	ReasonBackupNotFound:             WarningRefusal,
	ReasonGatewayNotFound:            WarningRefusal,
	ReasonControlPlaneNotFound:       WarningRefusal,
	ReasonSecretNotFound:             WarningRefusal,
	ReasonStoreMoved:                 WarningRefusal,
	ReasonDatastoreClassAmbiguous:    WarningRefusal,
	ReasonVolumesExist:               WarningRefusal,
	ReasonBackupIncompatible:         WarningRefusal,
	ReasonCAPredatesControlPlane:     WarningRefusal,
	ReasonRouteNotAccepted:           WarningRefusal,
	ReasonHostnameConflict:           WarningRefusal,
	ReasonTooManyNodes:               WarningRefusal,
	ReasonAuthenticationInvalid:      WarningRefusal,
	ReasonAddressMismatch:            WarningRefusal,
	ReasonStoreUnsupported:           WarningRefusal,
	ReasonDiscoveryUnsupported:       WarningRefusal,
	ReasonTooManyIssuers:             WarningRefusal,
	ReasonRotationInProgress:         WarningRefusal,

	ReasonFailed:                   WarningFailure,
	ReasonMaintenanceFailed:        WarningFailure,
	ReasonRestoreFailed:            WarningFailure,
	ReasonBackupFailed:             WarningFailure,
	ReasonRehearsalFailed:          WarningFailure,
	ReasonProgressDeadlineExceeded: WarningFailure,
	ReasonSealLost:                 WarningFailure,
	ReasonHoldBlocked:              WarningFailure,
	ReasonRequestInvalid:           WarningFailure,
	ReasonPolicyNotEnforced:        WarningFailure,
	ReasonAPIServerFailed:          WarningFailure,
	ReasonListFailed:               WarningFailure,
	ReasonCopyFailed:               WarningFailure,
	ReasonMemberRestored:           WarningFailure,

	ReasonQuorumLost:                  WarningLoss,
	ReasonSpaceExceeded:               WarningLoss,
	ReasonUnavailable:                 WarningLoss,
	ReasonControllerManagerNotLeading: WarningLoss,
	ReasonSchedulerNotLeading:         WarningLoss,
	ReasonNodesSilent:                 WarningLoss,
	ReasonExternalProbeFailed:         WarningLoss,
	ReasonInternalProbeFailed:         WarningLoss,
	ReasonCAMissing:                   WarningLoss,
	ReasonCAExpired:                   WarningLoss,
	ReasonSecretUnreadable:            WarningLoss,
	ReasonCAExpiring:                  WarningLoss,
	ReasonRecordLost:                  WarningLoss,
}
