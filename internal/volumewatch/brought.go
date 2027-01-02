// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package volumewatch

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// A pod asks for its Secrets as of a time, since a kubelet can start it on older copies.
const (
	// TimeFile holds the time of a Secret beside its content: its RestartTimeAnnotation, or the issue of a serving certificate that restarted nobody.
	TimeFile = "restart-time"
	// TimesEnv has the times that a pod asks for, by the flag that names the Secret's file or directory.
	TimesEnv = "SECRET_TIMES"
)

// Brought says whether the kubelet has brought the Secret in dir as of the time that the pod asks for flag, or later.
// The times are of one form, so that they compare as text.
func Brought(flag, dir string) error {
	for asked := range strings.SplitSeq(os.Getenv(TimesEnv), ",") {
		since, ok := strings.CutPrefix(asked, flag+"=")
		if !ok {
			continue
		}
		at, err := os.ReadFile(filepath.Join(dir, TimeFile))
		if err == nil && string(at) < since {
			err = fmt.Errorf("the kubelet has yet to bring the --%s of %s, and the one here is of %s", flag, since, at)
		}
		return err
	}
	return nil
}
