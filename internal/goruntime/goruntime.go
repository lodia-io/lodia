// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package goruntime tells the Go runtime of a control plane container its
// memory limit (docs/decisions/control-plane-memory-limits.md).
package goruntime

import (
	"strconv"

	corev1 "k8s.io/api/core/v1"
)

func Env(resources corev1.ResourceRequirements, lowGC bool) []corev1.EnvVar {
	var env []corev1.EnvVar
	// To the kubelet a limit of zero is none, but to Go it is zero bytes.
	if limit := resources.Limits.Memory().Value(); limit > 0 {
		// Plain bytes, since Go refuses a quantity such as 9Gi
		// (https://github.com/golang/go/blob/go1.27.4/src/runtime/mgcpacer.go#L1414-L1422).
		// Divided first, so that no limit overflows.
		env = append(env, corev1.EnvVar{Name: "GOMEMLIMIT", Value: strconv.FormatInt(limit/10*9, 10)})
	}
	if lowGC {
		env = append(env, corev1.EnvVar{Name: "GOGC", Value: "50"})
	}
	return env
}
