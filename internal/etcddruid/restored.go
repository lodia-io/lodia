// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcddruid

// restoredClusterID is the cluster ID of every member that the sidecar restores
// from snapshots. It comes from the peer URLs of the members and the token
// alone
// (etcd@v3.5.27 server/etcdserver/api/membership/member.go#L52-L77,
// cluster.go#L86-L100). The sidecar gets neither from etcd-druid
// (etcd-druid@v0.39.2 internal/component/statefulset/builder.go#L430-L523), and
// restores under its own defaults
// (etcd-backup-restore@v0.45.3 pkg/types/restorer.go#L20-L23, #L69-L77).
const restoredClusterID = 0xcdf818194e3a8c32

// RestoredFromSnapshots is false for a member that started empty. Without a
// snapshot the sidecar only removes the data directory, and the member starts
// under etcd-druid's names
// (etcd-backup-restore@v0.45.3 pkg/initializer/initializer.go#L134-L145,
// #L201-L278).
func RestoredFromSnapshots(clusterID uint64) bool {
	return clusterID == restoredClusterID
}
