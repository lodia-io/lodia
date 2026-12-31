// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package goruntime tells the Go runtime of a control plane container its memory limit
// (docs/decisions/control-plane-memory-limits.md).
package goruntime

import (
	"strconv"

	corev1 "k8s.io/api/core/v1"
)

func Env(resources corev1.ResourceRequirements) []corev1.EnvVar {
	return env(resources, 9, 10)
}

// EtcdEnv is for a container that runs etcd: its file is mapped into memory, which Go does not see and the limit counts.
func EtcdEnv(resources corev1.ResourceRequirements) []corev1.EnvVar {
	return env(resources, 3, 4)
}

func env(resources corev1.ResourceRequirements, parts, of int64) []corev1.EnvVar {
	limit := resources.Limits.Memory().Value()
	// To the kubelet a limit of zero is none, but to Go it is zero bytes.
	if limit <= 0 {
		return nil
	}
	// Plain bytes, since Go refuses a quantity such as 9Gi
	// (https://github.com/golang/go/blob/go1.27.4/src/runtime/mgcpacer.go#L1414-L1422).
	// Divided first, so that no limit overflows.
	return []corev1.EnvVar{{Name: "GOMEMLIMIT", Value: strconv.FormatInt(limit/of*parts, 10)}}
}
