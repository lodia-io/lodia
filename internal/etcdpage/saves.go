// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package etcdpage

import "time"

const (
	// SavesPath is where the agent says what it has saved, and under which a PUT with an ID asks for a save.
	SavesPath = "/lodia/saves"

	// UnderstandsRequests is the newest form of a request that this build knows.
	UnderstandsRequests = 1

	// AsScheduled is the value of a request's parameter "as", and its save is kept as one of the schedule's.
	AsScheduled = "scheduled"
)

// Saves is what the agent says at SavesPath, its times in UTC and whole seconds.
type Saves struct {
	// Pod is the pod's UID, as on the helper's Page.
	Pod         string `json:"pod"`
	Understands int    `json:"understands"`
	// Leads, Member and Cluster are by the member's last answer.
	Leads   bool `json:"leads"`
	Member  *ID  `json:"member,omitzero"`
	Cluster *ID  `json:"cluster,omitzero"`
	// Silent is since when the member has not answered.
	Silent time.Time `json:"silent,omitzero"`
	Store  SavesIn   `json:"store"`
	// Read says whether the cluster's directory has been read since the member began to lead.
	Read   bool   `json:"read"`
	Newest *Saved `json:"newest,omitzero"`
	// Current is until when the newest save is known to hold everything.
	Current time.Time `json:"current,omitzero"`
	// Due is when the next save of the agent's own is due, and in the past for one that is late.
	Due    time.Time `json:"due,omitzero"`
	Saving *Saving   `json:"saving,omitzero"`
	Failed Failures  `json:"failed,omitzero"`
	// Asked is by the request's ID.
	Asked map[string]Asked `json:"asked,omitzero"`
	Waits string           `json:"waits,omitzero"`
}

// SavesIn is where the agent writes, with the ControlPlane's own prefix.
type SavesIn struct {
	Endpoint string `json:"endpoint"`
	Bucket   string `json:"bucket"`
	Prefix   string `json:"prefix"`
}

// Saved has the SHA-256, the size, the duration and the version only for a save that this agent made since its start.
type Saved struct {
	// Object is the key under the prefix of SavesIn.
	Object   string    `json:"object"`
	Revision int64     `json:"revision"`
	Time     time.Time `json:"time"`
	Cause    string    `json:"cause"`
	// SHA256 is etcd's own, of the database, which stands behind it in the save.
	SHA256 string `json:"sha256,omitzero"`
	// Bytes is the size unpacked.
	Bytes int64 `json:"bytes,omitzero"`
	// Took is in seconds.
	Took float64 `json:"took,omitzero"`
	// Version is etcd's storage version.
	Version string `json:"version,omitzero"`
}

type Saving struct {
	Revision int64     `json:"revision"`
	Cause    string    `json:"cause"`
	Since    time.Time `json:"since"`
	// ID is that of the request which asked for the save.
	ID string `json:"id,omitzero"`
}

// Failures are of what fails now, each until it succeeds, and that of the saves also until its pause is over and none is due.
type Failures struct {
	// Store is of the cluster's directory, without which nothing is saved.
	Store *Failure `json:"store,omitzero"`
	// Save is of all saves, whoever wants them: none is tried while the pause after a failed one runs.
	Save      *Failure `json:"save,omitzero"`
	Retention *Failure `json:"retention,omitzero"`
	// Uploads is of ending those that broke off.
	Uploads *Failure `json:"uploads,omitzero"`
}

type Failure struct {
	// Words are one line, of the last failure in the row.
	Words string    `json:"words"`
	Since time.Time `json:"since"`
	// Count is how many tries have failed in a row.
	Count int `json:"count"`
}

// Asked is a request, and one that failed is tried again.
type Asked struct {
	As     string    `json:"as,omitzero"`
	Taken  time.Time `json:"taken"`
	Saving bool      `json:"saving,omitzero"`
	Done   *Done     `json:"done,omitzero"`
	// Failed is, until the request is done, what fails now: the store, or else the saves.
	Failed *Failure `json:"failed,omitzero"`
}

type Done struct {
	Object string `json:"object"`
}

// ValidID says whether a request's ID has the form of a word's.
func ValidID(id string) bool {
	return wordID.MatchString(id)
}
