// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package goruntime renders the Go runtime's settings of a control plane
// container from its requests and limits.
package goruntime

import (
	"strconv"

	corev1 "k8s.io/api/core/v1"
)

// Env is GOMEMLIMIT at nine tenths of resources' memory limit, and GOGC=50
// where lowGC is set. GOMEMLIMIT is decimal bytes, since Go refuses a
// Kubernetes quantity such as 9Gi
// (https://github.com/golang/go/blob/go1.27.4/src/runtime/mgcpacer.go#L1414-L1422),
// divided before it is multiplied so that no admitted limit overflows, and
// absent where the limit's Value is not above zero, which the kubelet takes
// as no limit and Go as a limit of nothing.
func Env(resources corev1.ResourceRequirements, lowGC bool) []corev1.EnvVar {
	var env []corev1.EnvVar
	if limit := resources.Limits.Memory().Value(); limit > 0 {
		env = append(env, corev1.EnvVar{Name: "GOMEMLIMIT", Value: strconv.FormatInt(limit/10*9, 10)})
	}
	if lowGC {
		env = append(env, corev1.EnvVar{Name: "GOGC", Value: "50"})
	}
	return env
}
