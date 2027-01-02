// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package objectstore_test

import (
	"net/url"
	"os"
	"strconv"
	"sync/atomic"
	"testing"

	"go.lodia.io/lodia/internal/objectstore/storetest"
)

func TestAServerOfOthersKeepsThePromises(t *testing.T) {
	const at = "LODIA_STORE_SERVER_GCS"
	given := os.Getenv(at)
	if given == "" {
		t.Skip(at + " names no server: make store-servers starts one and runs this test against it")
	}
	server, err := url.Parse(given)
	if err != nil {
		t.Fatal(err)
	}
	var buckets atomic.Int64
	served := ofGoogle
	served.noObject, served.noBucket = "404", "404"
	served.start = func(t *testing.T) *promising {
		t.Helper()
		return gcsOver(t, storetest.GCSBefore(t, server, "saves-"+strconv.FormatInt(buckets.Add(1), 10)))
	}
	served.keepsThePromises(t)
}
