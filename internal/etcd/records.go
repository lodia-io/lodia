// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcd

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"strconv"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/types"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/etcdpage"
)

// Birth is what the first cluster of a tenant's etcd begins from.
type Birth struct {
	From etcdpage.From `json:"from"`
}

func (b Birth) annotation() (string, error) {
	written, err := json.Marshal(b)
	return string(written), err
}

// BirthOf is nil where set records none, since a claim was left when it was created.
func BirthOf(set *appsv1.StatefulSet) (*Birth, error) {
	recorded, ok := set.Annotations[lodiav1alpha1.EtcdBirthAnnotation]
	if !ok {
		return nil, nil
	}
	birth := &Birth{}
	if json.Unmarshal([]byte(recorded), birth) != nil || birth.From == "" {
		// The library's own text names a Go type and differs from one process to the next
		// (https://github.com/golang/go/blob/go1.27.5/src/encoding/json/v2/errors.go#L349-L360).
		return nil, unread(set, lodiav1alpha1.EtcdBirthAnnotation, errors.New(`it is not a JSON object with one string as "from"`))
	}
	if birth.From != etcdpage.FromEmpty {
		return nil, unread(set, lodiav1alpha1.EtcdBirthAnnotation, fmt.Errorf("from is %q, which this version does not know", birth.From))
	}
	return birth, nil
}

// WantedMembers is how many members the builder wants, and not spec.replicas, which is the members' controller's.
func WantedMembers(set *appsv1.StatefulSet) (int32, error) {
	switch recorded := set.Annotations[lodiav1alpha1.EtcdMembersAnnotation]; recorded {
	case "1":
		return 1, nil
	case "3":
		return 3, nil
	default:
		return 0, unread(set, lodiav1alpha1.EtcdMembersAnnotation, fmt.Errorf("%q is neither 1 nor 3", recorded))
	}
}

func unread(set *appsv1.StatefulSet, key string, err error) error {
	return fmt.Errorf("read the annotation %s of StatefulSet %s: %w", key, set.Name, err)
}

func RecordedClass(set *appsv1.StatefulSet) lodiav1alpha1.DatastoreClassStatus {
	generation, _ := strconv.ParseInt(set.Annotations[lodiav1alpha1.DatastoreClassGenerationAnnotation], 10, 64)
	return lodiav1alpha1.DatastoreClassStatus{
		Name: set.Annotations[lodiav1alpha1.DatastoreClassAnnotation],
		DatastoreClassGeneration: lodiav1alpha1.DatastoreClassGeneration{
			UID:        types.UID(set.Annotations[lodiav1alpha1.DatastoreClassUIDAnnotation]),
			Generation: generation,
		},
	}
}

// Revision is the operator's that rendered set.
func Revision(set *appsv1.StatefulSet) string {
	return set.Annotations[lodiav1alpha1.OperatorRevisionAnnotation]
}
