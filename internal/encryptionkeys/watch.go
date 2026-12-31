// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package encryptionkeys

import (
	"time"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

const (
	// settles is longer than a kubelet, a reload of the file and a write that an API server has on its way take together, which is under four minutes.
	settles = 5 * time.Minute
	// unasked is how long the API servers can go without a question until nobody knows any more what they had in between.
	unasked = time.Minute

	lookEvery        = 24 * time.Hour
	lookWhileMissing = 5 * time.Minute
)

// Watch is what one replica of the operator has seen of one version of the file.
type Watch struct {
	// Since is when the five minutes began in which every API server has to show the file, and zero while one does not.
	Since time.Time
	// Asked is when they were last asked, and Looked when the last look at the values in etcd began.
	Asked, Looked time.Time
	// Settled says that the last look came after the five minutes.
	Settled bool
}

// Shown takes the answers of the API servers, and whether each of them shows the file.
func (w *Watch) Shown(all bool, now time.Time) {
	if !all || now.Sub(w.Asked) > unasked {
		w.Since, w.Settled = time.Time{}, false
	}
	if all && w.Since.IsZero() {
		w.Since = now
	}
	w.Asked = now
}

// Due is when the next look has to begin.
// The first is made at once, and tells only whether a key is missing.
// The next one comes after the five minutes, for before them a server with the file of before can write one more Secret behind the look.
func (w Watch) Due(missing bool) time.Time {
	if w.Looked.IsZero() {
		return time.Time{}
	}
	next := w.Looked.Add(lookEvery)
	if missing {
		next = w.Looked.Add(lookWhileMissing)
	}
	if after := w.Since.Add(settles); !w.Since.IsZero() && !w.Settled && after.Before(next) {
		next = after
	}
	return next
}

// Look begins a look, and says whether it comes after the five minutes.
// Of a version that status names as loaded they begin with the first look, since status can have come back with the management cluster.
func (w *Watch) Look(loaded bool, now time.Time) bool {
	if loaded && w.Since.IsZero() {
		w.Since = now
	}
	w.Looked, w.Settled = now, !w.Since.IsZero() && !now.Before(w.Since.Add(settles))
	return w.Settled
}

// Found is the status after a look at the values with the file of version.
// It found missing, a key that a value needs and the file lacks, or none, and whether every value is on the first key.
func (w Watch) Found(status lodiav1alpha1.EncryptionStatus, version, missing string, all bool) lodiav1alpha1.EncryptionStatus {
	switch {
	case missing != "":
		return lodiav1alpha1.EncryptionStatus{MissingKey: missing}
	case w.Settled && all:
		return lodiav1alpha1.EncryptionStatus{Complete: version, Loaded: version, Rewritten: version}
	case w.Settled:
		return lodiav1alpha1.EncryptionStatus{Complete: version, Loaded: version, WaitsFor: status.WaitsFor}
	}
	status.Complete, status.MissingKey = version, ""
	return status
}
