// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package objectstore

import "time"

func SetBudget(d time.Duration) func() {
	was := budget
	budget = d
	return func() { budget = was }
}
