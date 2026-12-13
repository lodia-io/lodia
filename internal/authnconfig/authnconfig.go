// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package authnconfig turns Lodia's copy of kube-apiserver's JWT authenticators
// into upstream's type, and checks a file as kube-apiserver loads it.
package authnconfig

import (
	"encoding/json"
	"errors"

	apiserverv1 "k8s.io/apiserver/pkg/apis/apiserver/v1"
	sigsjson "sigs.k8s.io/json"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

func Upstream(jwt []lodiav1alpha1.JWTAuthenticator) ([]apiserverv1.JWTAuthenticator, error) {
	data, err := json.Marshal(jwt)
	if err != nil {
		return nil, err
	}
	var out []apiserverv1.JWTAuthenticator
	// Strictly, or a field that upstream's type lacks would vanish unseen.
	strict, err := sigsjson.UnmarshalStrict(data, &out)
	if err != nil {
		return nil, err
	}
	if err := errors.Join(strict...); err != nil {
		return nil, err
	}
	return out, nil
}
