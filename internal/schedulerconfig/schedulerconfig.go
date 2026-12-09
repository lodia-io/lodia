// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package schedulerconfig renders the file kube-scheduler loads with --config.
package schedulerconfig

import (
	"reflect"

	corev1 "k8s.io/api/core/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/yamlsafe"
)

// The types are the package's own and hold only what Lodia writes: every
// minor's kube-scheduler decodes the file strictly
// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/scheduler/apis/config/scheme/scheme.go#L32),
// and upstream's types write fields an older minor does not know.
type configuration struct {
	APIVersion       string           `json:"apiVersion"`
	Kind             string           `json:"kind"`
	ClientConnection clientConnection `json:"clientConnection"`
	Profiles         []profile        `json:"profiles,omitempty"`
}

type clientConnection struct {
	Kubeconfig string `json:"kubeconfig"`
}

type profile struct {
	SchedulerName string         `json:"schedulerName"`
	PluginConfig  []pluginConfig `json:"pluginConfig"`
}

type pluginConfig struct {
	Name string               `json:"name"`
	Args nodeResourcesFitArgs `json:"args"`
}

type nodeResourcesFitArgs struct {
	ScoringStrategy scoringStrategy `json:"scoringStrategy"`
}

type scoringStrategy struct {
	Type      string     `json:"type"`
	Resources []resource `json:"resources,omitempty"`
}

type resource struct {
	Name   string `json:"name"`
	Weight int64  `json:"weight"`
}

// File is a kubescheduler.config.k8s.io/v1 KubeSchedulerConfiguration, as
// JSON, whose client reads the kubeconfig at kubeconfig and which, when fit is
// not its zero value, gives the default profile its scoring strategy as it
// stands.
func File(kubeconfig string, fit lodiav1alpha1.NodeResourcesFit) ([]byte, error) {
	file := configuration{
		APIVersion:       "kubescheduler.config.k8s.io/v1",
		Kind:             "KubeSchedulerConfiguration",
		ClientConnection: clientConnection{Kubeconfig: kubeconfig},
	}
	if !reflect.ValueOf(fit).IsZero() {
		strategy := scoringStrategy{Type: string(fit.ScoringStrategy.Type)}
		for _, r := range fit.ScoringStrategy.Resources {
			strategy.Resources = append(strategy.Resources, resource{Name: r.Name, Weight: r.Weight})
		}
		file.Profiles = []profile{{
			SchedulerName: corev1.DefaultSchedulerName,
			PluginConfig:  []pluginConfig{{Name: "NodeResourcesFit", Args: nodeResourcesFitArgs{ScoringStrategy: strategy}}},
		}}
	}
	return yamlsafe.JSON(file)
}
