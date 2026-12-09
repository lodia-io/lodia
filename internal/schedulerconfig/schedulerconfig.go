// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package schedulerconfig renders the file kube-scheduler loads with --config.
package schedulerconfig

import "go.lodia.io/lodia/internal/yamlsafe"

// The types are the package's own and hold only what Lodia writes: every
// minor's kube-scheduler decodes the file strictly
// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/scheduler/apis/config/scheme/scheme.go#L32),
// and upstream's types write fields an older minor does not know.
type configuration struct {
	APIVersion       string           `json:"apiVersion"`
	Kind             string           `json:"kind"`
	ClientConnection clientConnection `json:"clientConnection"`
}

type clientConnection struct {
	Kubeconfig string `json:"kubeconfig"`
}

// File is a kubescheduler.config.k8s.io/v1 KubeSchedulerConfiguration, as
// JSON, whose client reads the kubeconfig at kubeconfig.
func File(kubeconfig string) ([]byte, error) {
	return yamlsafe.JSON(configuration{
		APIVersion:       "kubescheduler.config.k8s.io/v1",
		Kind:             "KubeSchedulerConfiguration",
		ClientConnection: clientConnection{Kubeconfig: kubeconfig},
	})
}
