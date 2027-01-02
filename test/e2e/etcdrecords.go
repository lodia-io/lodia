// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package e2e

import (
	"fmt"
	"slices"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/utils/ptr"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/etcd"
)

// etcdAtRest returns what set has on record.
// It fails unless each member is a voter on record, serves that cluster and runs on the newest template.
func etcdAtRest(set *appsv1.StatefulSet, members int) (etcd.Records, error) {
	// Under OnDelete a pod's revision is read against updateRevision alone.
	s, replicas := set.Status, int32(members)
	if s.ObservedGeneration != set.Generation || s.UpdatedReplicas != replicas || s.ReadyReplicas != replicas {
		return etcd.Records{}, fmt.Errorf("StatefulSet %s has generation %d observed %d, %d pods on revision %s, %d ready; want %d",
			set.Name, set.Generation, s.ObservedGeneration, s.UpdatedReplicas, s.UpdateRevision, s.ReadyReplicas, members)
	}
	records, err := etcd.RecordsOf(set)
	if err != nil {
		return etcd.Records{}, err
	}
	formed, says := records.Formed, records.Says
	why := ""
	switch {
	case formed == nil || records.Born == nil:
		why = "no cluster is on record"
	case says == nil || says.Waits != "":
		why = "the members' controller waits"
	case ptr.Deref(says.Cluster, 0) != formed.Cluster:
		why = "another cluster answers than the one on record"
	case len(formed.Voters) != members || len(says.Members) != members:
		why = fmt.Sprintf("%d members vote and %d say something, want %d", len(formed.Voters), len(says.Members), members)
	default:
		for i, member := range says.Members {
			onRecord := slices.Contains(formed.Voters, etcd.Voter{Name: member.Name, ID: ptr.Deref(member.ID, 0)})
			if !onRecord || !member.Serves || member.Revision != s.UpdateRevision {
				why = fmt.Sprintf("member %d is not the voter on record that serves on revision %s", i, s.UpdateRevision)
			}
		}
	}
	if why != "" {
		texts := make([]string, 0, 4)
		for _, key := range []string{lodiav1alpha1.EtcdBornAnnotation, lodiav1alpha1.EtcdFormedAnnotation, lodiav1alpha1.EtcdSeedingAnnotation, lodiav1alpha1.EtcdSaysAnnotation} {
			texts = append(texts, key+"="+set.Annotations[key])
		}
		return records, fmt.Errorf("%s: StatefulSet %s has %s", why, set.Name, strings.Join(texts, " "))
	}
	return records, nil
}
