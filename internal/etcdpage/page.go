// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcdpage

const (
	StartPath = "/lodia/start"

	// Understands is the newest form of a word that this build knows.
	Understands = 1
)

// State is how a member stands, and one that its reader does not know is of a helper that is newer than the reader.
type State string

const (
	// StateForeign is a volume of another tenant or of another member.
	StateForeign State = "Foreign"
	// StateNotListed is also a learner that the cluster lists and no word names.
	StateNotListed State = "NotListed"
	// StateDataLost is a member that has run, without the data that it had.
	StateDataLost State = "DataLost"
	// StateNoData is a volume without data while no cluster answers.
	StateNoData State = "NoData"
	// StateUnwritable is a volume that shows nothing and cannot be written.
	StateUnwritable State = "Unwritable"
	// StateUnreadable is a volume of which nobody can tell what it holds.
	StateUnreadable State = "Unreadable"
	// StateTrying is also a member whose etcd is ended for a word.
	StateTrying State = "Trying"
	StateTried  State = "Tried"
	StateFailed State = "Failed"
	StateRuns   State = "Runs"
)

// Page is what the helper says at StartPath, and with Ended in its termination message.
type Page struct {
	// Pod is the pod's UID, since its address can be another pod's by the time that somebody asks.
	Pod string `json:"pod"`
	// State is empty until the helper's first decision after its start, and can be while it waits for an answer of the other members.
	State State `json:"state"`
	// Word is the ID of the word that the helper has seen last, also once its cluster runs.
	Word   string `json:"word,omitzero"`
	Tried  *Trial `json:"tried,omitzero"`
	Failed string `json:"failed,omitzero"`
	Waits  string `json:"waits,omitzero"`
	// Cluster is the one whose data lies on the volume, and while etcd runs it stands here only once the helper has written its notes.
	Cluster     *ID    `json:"cluster,omitzero"`
	Understands int    `json:"understands"`
	Ended       *Ended `json:"ended,omitzero"`
}

// Trial has Cluster alone for a word that needs no trial.
type Trial struct {
	// Cluster is the one that the word makes.
	Cluster ID `json:"cluster"`
	// Revision is the source's own, and the cluster begins Bump above it.
	Revision int64 `json:"revision,omitzero"`
	Bump     int64 `json:"bump,omitzero"`
	Keys     int64 `json:"keys,omitzero"`
	// Took is in seconds.
	Took int64 `json:"took,omitzero"`
	// Beyond counts the entries of a member's own log that lay beyond its commit index.
	Beyond int64 `json:"beyond,omitzero"`
	// Lacks says from which entry on a member's own data is not in the cluster, and why.
	Lacks string `json:"lacks,omitzero"`
}

const (
	EndedEtcd   = "etcd"
	EndedHelper = "helper"
)

// Ended has the Code or the Signal of an etcd that ended, or the Reason of the helper's own end.
type Ended struct {
	Who    string `json:"who"`
	Code   *int   `json:"code,omitzero"`
	Signal int    `json:"signal,omitzero"`
	Reason string `json:"reason,omitzero"`
}
