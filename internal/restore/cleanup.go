// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package restore

import (
	"context"
	"fmt"

	clientv3 "go.etcd.io/etcd/client/v3"
	"k8s.io/apimachinery/pkg/types"
)

// CleanupBound is the most operations that the sidecar replays of one revision, in one transaction
// (etcd-backup-restore@v0.46.0 pkg/types/restorer.go#L27).
// The cleanup and its marker have to fit, or no delta that holds them can be restored.
const CleanupBound = 10240

// What the cleanup deletes
// (docs/decisions/restore-replaces-the-source.md),
// under the API server's default prefix, which the builder keeps.
// VolumeAttachments stay: by them the restored cluster detaches the source's disks, which the cloud would keep attached otherwise.
var cleanupRanges = []string{
	"/registry/minions/",
	"/registry/leases/kube-system/",
	"/registry/leases/kube-node-lease/",
	"/registry/certificatesigningrequests/",
	"/registry/podcertificaterequests/",
	"/registry/secrets/kube-system/bootstrap-token-",
}

const cleanupKey = "/registry/configmaps/kube-system/extension-apiserver-authentication"

// MarkerKey says that the cleanup was done.
// It holds the UID because a Backup of this ControlPlane carries the key, and a restore from that Backup has to clean up again.
func MarkerKey(controlPlane types.UID) string {
	return "/lodia.io/restores/" + string(controlPlane)
}

// Cleanup returns how many keys it found to delete, and the revision of the marker.
// Once the marker exists it deletes nothing. With CleanupBound keys or more it sends nothing, and the revision is 0.
func Cleanup(ctx context.Context, kv clientv3.KV, controlPlane types.UID, value []byte) (int64, int64, error) {
	counts := make([]clientv3.Op, 0, len(cleanupRanges)+1)
	deletes := make([]clientv3.Op, 0, len(cleanupRanges)+2)
	for _, prefix := range cleanupRanges {
		counts = append(counts, clientv3.OpGet(prefix, clientv3.WithPrefix(), clientv3.WithCountOnly()))
		deletes = append(deletes, clientv3.OpDelete(prefix, clientv3.WithPrefix()))
	}
	counts = append(counts, clientv3.OpGet(cleanupKey, clientv3.WithCountOnly()))
	counted, err := kv.Txn(ctx).Then(counts...).Commit()
	if err != nil {
		return 0, 0, err
	}
	var keys int64
	for _, response := range counted.Responses {
		keys += response.GetResponseRange().GetCount()
	}
	if keys >= CleanupBound {
		return keys, 0, nil
	}
	marker := MarkerKey(controlPlane)
	deletes = append(deletes, clientv3.OpDelete(cleanupKey), clientv3.OpPut(marker, string(value)))
	response, err := kv.Txn(ctx).
		If(clientv3.Compare(clientv3.CreateRevision(marker), "=", 0)).
		Then(deletes...).
		Else(clientv3.OpGet(marker)).
		Commit()
	switch {
	case err != nil:
		return 0, 0, err
	case response.Succeeded:
		return keys, response.Header.GetRevision(), nil
	}
	kvs := response.Responses[0].GetResponseRange().GetKvs()
	if len(kvs) == 0 {
		return 0, 0, fmt.Errorf("the marker %s is neither absent nor present", marker)
	}
	return keys, kvs[0].GetCreateRevision(), nil
}
