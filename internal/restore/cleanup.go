// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package restore

import (
	"context"
	"fmt"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"k8s.io/apimachinery/pkg/types"
)

// cleanupPage is the most keys that one revision deletes.
// The sidecar replays a revision as one transaction, with an operation for each key and 10,240 operations at most
// (etcd-backup-restore@v0.46.0 pkg/snapshot/restorer/restorer.go#L598-L627, pkg/types/restorer.go#L27).
// A delta that holds a larger revision cannot be restored.
const cleanupPage = 1000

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

// Cleanup returns how many keys it deleted, and the revision of the marker, which it puts last.
// Once the marker exists it deletes nothing.
// Each request has the time within to be answered, and where one fails the next call goes on with what is left.
func Cleanup(ctx context.Context, kv clientv3.KV, within time.Duration, controlPlane types.UID, value []byte) (deleted, revision int64, err error) {
	c := cleaner{kv: kv, within: within, marker: MarkerKey(controlPlane)}
	// At its quota etcd refuses a transaction that holds a Put whichever branch it takes, so only a read finds the marker then
	// (etcd@v3.5.27 server/etcdserver/quota.go#L160-L173).
	marker, err := c.get(ctx, c.marker)
	if err != nil {
		return 0, 0, err
	}
	if len(marker.Kvs) > 0 {
		return 0, marker.Kvs[0].GetCreateRevision(), nil
	}
	for _, prefix := range cleanupRanges {
		for {
			page, err := c.get(ctx, prefix, clientv3.WithPrefix(), clientv3.WithKeysOnly(), clientv3.WithLimit(cleanupPage))
			if err != nil {
				return c.deleted, 0, err
			}
			if len(page.Kvs) == 0 {
				break
			}
			first, last := page.Kvs[0].GetKey(), page.Kvs[len(page.Kvs)-1].GetKey()
			if revision, marked, err := c.unlessMarked(ctx, clientv3.OpDelete(string(first), clientv3.WithRange(string(last)+"\x00"))); err != nil || marked {
				return c.deleted, revision, err
			}
		}
	}
	revision, _, err = c.unlessMarked(ctx, clientv3.OpDelete(cleanupKey), clientv3.OpPut(c.marker, string(value)))
	return c.deleted, revision, err
}

type cleaner struct {
	kv      clientv3.KV
	within  time.Duration
	marker  string
	deleted int64
}

func (c *cleaner) get(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, c.within)
	defer cancel()
	return c.kv.Get(ctx, key, opts...)
}

// unlessMarked sends ops in one transaction, which does nothing where the marker exists.
// A former leader that is late would delete the Nodes of a cluster whose API server runs already.
// It returns the revision of the transaction, or of the marker that it found.
func (c *cleaner) unlessMarked(ctx context.Context, ops ...clientv3.Op) (revision int64, marked bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, c.within)
	defer cancel()
	response, err := c.kv.Txn(ctx).
		If(clientv3.Compare(clientv3.CreateRevision(c.marker), "=", 0)).
		Then(ops...).
		Else(clientv3.OpGet(c.marker)).
		Commit()
	if err != nil {
		return 0, false, err
	}
	if response.Succeeded {
		for _, answer := range response.Responses {
			c.deleted += answer.GetResponseDeleteRange().GetDeleted()
		}
		return response.Header.GetRevision(), false, nil
	}
	kvs := response.Responses[0].GetResponseRange().GetKvs()
	if len(kvs) == 0 {
		return 0, false, fmt.Errorf("the marker %s is neither absent nor present", c.marker)
	}
	return kvs[0].GetCreateRevision(), true, nil
}
