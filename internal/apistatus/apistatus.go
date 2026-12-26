// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package apistatus tells an API server's answer from no answer, and quotes either in a message.
package apistatus

import (
	"errors"
	"net/http"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
)

// What kube-apiserver answers, the same at the patches of 1.35, 1.36, 1.37 and 1.38 that Lodia runs.
const (
	// A 500, for a webhook that has to admit the request and cannot be called
	// (k8s.io/apiserver@v0.37.3 pkg/util/webhook/error.go#L34-L39, k8s.io/apimachinery@v0.37.3 pkg/api/errors/errors.go#L387-L397).
	uncalled = `Internal error occurred: failed calling webhook "`
	// A webhook's own denial, with the webhook's code, from 400 up
	// (k8s.io/apiserver@v0.37.3 pkg/admission/plugin/webhook/errors/statuserror.go#L28-L57).
	denying  = `admission webhook "`
	refusing = `" denied the request`
	// A 403, of an admission plugin whose sources have not synced
	// (k8s.io/apiserver@v0.37.3 pkg/admission/plugin/policy/generic/plugin.go#L323-L331).
	notReady = "forbidden: not yet ready to handle request"
)

// Refused says whether err is the API server's verdict on a request, which somebody has to mend, and not a failure that may go by itself.
// A webhook that cannot be called counts as a verdict, too: until it answers, every such request fails.
func Refused(err error) bool {
	var status apierrors.APIStatus
	if !errors.As(err, &status) || DryRunUnsupported(err) != "" {
		return false
	}
	s := status.Status()
	switch code := s.Code; {
	case byWebhook(s):
		return true
	case code < 400 || code > 499, code == http.StatusNotFound, code == http.StatusRequestTimeout, code == http.StatusConflict, code == http.StatusTooManyRequests:
		return false
	case code == http.StatusForbidden && strings.HasSuffix(s.Message, notReady):
		return false
	}
	return !apierrors.HasStatusCause(err, corev1.NamespaceTerminatingCause)
}

// byWebhook says that an admission webhook denied the request, or could not be called.
func byWebhook(s metav1.Status) bool {
	if rest, ok := strings.CutPrefix(s.Message, uncalled); ok {
		return s.Code == http.StatusInternalServerError && named(rest, `"`)
	}
	rest, ok := strings.CutPrefix(s.Message, denying)
	return ok && s.Code >= http.StatusBadRequest && named(rest, refusing)
}

// named says that rest begins with a webhook's name and end.
func named(rest, end string) bool {
	i := strings.Index(rest[:min(len(rest), validation.DNS1123SubdomainMaxLength+len(end))], end)
	return i >= 0 && len(validation.IsDNS1123Subdomain(rest[:i])) == 0
}
