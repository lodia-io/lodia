// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package schedulerconfig_test

import (
	"testing"

	"go.lodia.io/lodia/internal/schedulerconfig"
)

func TestTheFileOfNoStrategyNamesTheKubeconfigAlone(t *testing.T) {
	got, err := schedulerconfig.File("/etc/lodia/kubeconfig/kubeconfig")
	if err != nil {
		t.Fatal(err)
	}
	want := `{"apiVersion":"kubescheduler.config.k8s.io/v1","kind":"KubeSchedulerConfiguration","clientConnection":{"kubeconfig":"/etc/lodia/kubeconfig/kubeconfig"}}`
	if string(got) != want {
		t.Errorf("the file is\n%s\nwant\n%s", got, want)
	}
}
