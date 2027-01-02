// SPDX-FileCopyrightText: 2026 The Lodia Authors
// SPDX-License-Identifier: Apache-2.0

package tenant_test

import (
	"fmt"
	"os"
	"time"
)

func lab(name string, took time.Duration) {
	f, err := os.OpenFile(os.Getenv("LAB_FILE"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return
	}
	defer f.Close()
	fmt.Fprintf(f, "LAB %.2f %s\n", took.Seconds(), name)
}
