// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcd

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/etcdpage"
)

// FromFound is of a cluster that answered where none was on record, and no word has it.
const FromFound etcdpage.From = "found"

// Records are what the members' controller alone writes on the StatefulSet, and each is nil where it is not there.
type Records struct {
	// Born is the first cluster that went on record.
	Born    *etcdpage.ID
	Formed  *Formed
	Seeding *Seeding
	Says    *Says
}

// Formed is the cluster on record.
type Formed struct {
	Cluster etcdpage.ID `json:"cluster"`
	// From is what it began from.
	From etcdpage.From `json:"from"`
	// Minor is etcd's, such as 3.7.
	Minor string `json:"minor"`
	// Voters are by ordinal, as etcd's list has them.
	Voters []Voter `json:"voters"`
	// Joins are the members that are on their way to vote, by ordinal.
	Joins []Join `json:"joins,omitempty"`
	// Ends is the pod that is to be deleted without the budget, and is there only until that is done or nothing asks for it any more.
	Ends *Ending `json:"ends,omitzero"`
}

type Voter struct {
	// Name is the pod's.
	Name string      `json:"name"`
	ID   etcdpage.ID `json:"id"`
}

// Join is a member that joins, and has an ID once etcd lists it as a learner.
type Join struct {
	// Name is the pod's.
	Name string      `json:"name"`
	ID   etcdpage.ID `json:"id,omitzero"`
	// Added is the time of the pass that wrote the ID.
	Added time.Time `json:"added,omitzero"`
}

type Ending struct {
	// Name is the pod's, and Pod its UID.
	Name string    `json:"name"`
	Pod  types.UID `json:"pod"`
}

// Seeding is a start that is under way.
type Seeding struct {
	From etcdpage.From `json:"from"`
	// Member is the name of the pod that is seeded.
	Member string `json:"member"`
	// Words has the ID of each word given in this start, the newest last.
	Words []string `json:"words"`
	// Go is the UID of the pod that was told to go.
	Go types.UID `json:"go,omitzero"`
}

// Says is what the members say, and a field of it changes only when something happens: each write wakes the builder.
type Says struct {
	// Members are by ordinal.
	Members []MemberSays `json:"members"`
	// Cluster is the one that answers.
	Cluster *etcdpage.ID `json:"cluster,omitzero"`
	// Alarms are by etcd's own names, such as NOSPACE.
	Alarms  []string `json:"alarms,omitempty"`
	Started *Started `json:"started,omitzero"`
	// Waits says what the members' controller waits for, in one line.
	Waits string `json:"waits,omitzero"`
}

type MemberSays struct {
	// Name is the pod's, and Pod its UID.
	Name  string         `json:"name"`
	Pod   types.UID      `json:"pod,omitzero"`
	State etcdpage.State `json:"state,omitzero"`
	ID    *etcdpage.ID   `json:"id,omitzero"`
	Votes bool           `json:"votes"`
	// Serves is of a member that answered a read through the quorum in the pass that wrote it.
	Serves bool `json:"serves"`
	// Revision is the pod's, as the StatefulSet controller labels it.
	Revision string `json:"revision,omitzero"`
	// Says is one line, empty while the member serves.
	Says string `json:"says,omitzero"`
}

// Started is how the last start ended.
type Started struct {
	Cluster etcdpage.ID   `json:"cluster"`
	From    etcdpage.From `json:"from"`
	Member  string        `json:"member"`
	Word    string        `json:"word"`
}

// RecordsOf fails for a record that cannot be read or lacks a field, and passes over the fields of a later version.
func RecordsOf(set *appsv1.StatefulSet) (Records, error) {
	var r Records
	var errs [4]error
	r.Born, errs[0] = born(set)
	r.Formed, errs[1] = record(set, lodiav1alpha1.EtcdFormedAnnotation, `"cluster", "from", "minor" and "voters", each with "name" and "id", and with the "name" of each of "joins" and both its "id" and "added" or neither, and with the "name" and the "pod" of "ends"`, func(f *Formed) bool {
		return f.Cluster != 0 && f.From != "" && f.Minor != "" && len(f.Voters) > 0 &&
			!slices.ContainsFunc(f.Voters, func(v Voter) bool { return v.Name == "" || v.ID == 0 }) &&
			!slices.ContainsFunc(f.Joins, func(j Join) bool { return j.Name == "" || (j.ID == 0) != j.Added.IsZero() }) &&
			(f.Ends == nil || f.Ends.Name != "" && f.Ends.Pod != "")
	})
	r.Seeding, errs[2] = record(set, lodiav1alpha1.EtcdSeedingAnnotation, `"from", "member" and "words"`, func(s *Seeding) bool {
		return s.From != "" && s.Member != "" && len(s.Words) > 0 && !slices.Contains(s.Words, "")
	})
	r.Says, errs[3] = record(set, lodiav1alpha1.EtcdSaysAnnotation, `"members", each with "name"`, func(s *Says) bool {
		return len(s.Members) > 0 && !slices.ContainsFunc(s.Members, func(m MemberSays) bool { return m.Name == "" })
	})
	if err := errors.Join(errs[:]...); err != nil {
		return Records{}, err
	}
	return r, nil
}

func born(set *appsv1.StatefulSet) (*etcdpage.ID, error) {
	recorded, ok := set.Annotations[lodiav1alpha1.EtcdBornAnnotation]
	if !ok {
		return nil, nil
	}
	id, err := etcdpage.ParseID(recorded)
	if err != nil {
		return nil, unread(set, lodiav1alpha1.EtcdBornAnnotation, err)
	}
	return &id, nil
}

func record[T any](set *appsv1.StatefulSet, key, fields string, whole func(*T) bool) (*T, error) {
	recorded, ok := set.Annotations[key]
	if !ok {
		return nil, nil
	}
	value := new(T)
	if json.Unmarshal([]byte(recorded), value) != nil || !whole(value) {
		return nil, unread(set, key, errors.New("it is not a JSON object with "+fields))
	}
	return value, nil
}

// Write puts r on set, and leaves each record that says the same as it is, with what a later version wrote into it.
// A record that RecordsOf fails for would stop the tenant for good, so r with such a one is refused, and set stays as it was.
func (r Records) Write(set *appsv1.StatefulSet) error {
	stored, err := RecordsOf(set)
	if err != nil {
		return err
	}
	written := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: set.Name, Annotations: maps.Clone(set.Annotations)}}
	if err := errors.Join(
		write(written, lodiav1alpha1.EtcdBornAnnotation, stored.Born, r.Born, func(id *etcdpage.ID) ([]byte, error) { return id.MarshalText() }),
		write(written, lodiav1alpha1.EtcdFormedAnnotation, stored.Formed, r.Formed, object),
		write(written, lodiav1alpha1.EtcdSeedingAnnotation, stored.Seeding, r.Seeding, object),
		write(written, lodiav1alpha1.EtcdSaysAnnotation, stored.Says, r.Says, object),
	); err != nil {
		return err
	}
	if _, err := RecordsOf(written); err != nil {
		return fmt.Errorf("write the records: %w", err)
	}
	set.Annotations = written.Annotations
	return nil
}

func object[T any](value *T) ([]byte, error) {
	return json.Marshal(value)
}

func write[T any](set *appsv1.StatefulSet, key string, stored, value *T, text func(*T) ([]byte, error)) error {
	if reflect.DeepEqual(stored, value) {
		return nil
	}
	if value == nil {
		delete(set.Annotations, key)
		return nil
	}
	written, err := text(value)
	if err != nil {
		return fmt.Errorf("write the annotation %s: %w", key, err)
	}
	metav1.SetMetaDataAnnotation(&set.ObjectMeta, key, string(written))
	return nil
}
