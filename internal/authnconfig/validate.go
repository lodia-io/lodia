// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package authnconfig

import (
	"fmt"
	"strings"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apiserver/pkg/apis/apiserver"
	"k8s.io/apiserver/pkg/apis/apiserver/install"
	"k8s.io/apiserver/pkg/apis/apiserver/validation"
	authenticationcel "k8s.io/apiserver/pkg/authentication/cel"
)

const (
	// minor is that of the k8s.io/apiserver that the operator links.
	minor = "1.37"
	shown = 3
	cut   = 256
)

var codecs = func() serializer.CodecFactory {
	scheme := runtime.NewScheme()
	install.Install(scheme)
	return serializer.NewCodecFactory(scheme, serializer.EnableStrict)
}()

type invalid struct {
	Minor  string
	Errors []string
}

func (i *invalid) Error() string {
	var parts []string
	for _, e := range i.Errors[:min(len(i.Errors), shown)] {
		if len(e) > cut {
			e = strings.ToValidUTF8(e[:cut], "") + "…"
		}
		parts = append(parts, e)
	}
	if more := len(i.Errors) - shown; more > 0 {
		parts = append(parts, fmt.Sprintf("and %d more", more))
	}
	if i.Minor == "" {
		return "it does not decode: " + strings.Join(parts, "; ")
	}
	return "kube-apiserver " + i.Minor + " refuses it: " + strings.Join(parts, "; ")
}

// Validate loads data as kube-apiserver of minor loads its --authentication-config.
// One of an older minor may still refuse it. No JWT authenticator may name one of issuers, the ServiceAccount issuers.
func Validate(data []byte, issuers []string) error {
	config, err := Decode(data)
	if err != nil {
		return err
	}
	// It reads the feature gates of this process, not those of the tenant.
	errs := validation.ValidateAuthenticationConfiguration(authenticationcel.NewDefaultCompiler(), config, issuers)
	if len(errs) == 0 {
		return nil
	}
	refused := &invalid{Minor: minor}
	for _, e := range errs {
		refused.Errors = append(refused.Errors, e.Error())
	}
	return refused
}

func Decode(data []byte) (*apiserver.AuthenticationConfiguration, error) {
	decoded, err := runtime.Decode(codecs.UniversalDecoder(), data)
	if err != nil {
		return nil, &invalid{Errors: []string{err.Error()}}
	}
	config, ok := decoded.(*apiserver.AuthenticationConfiguration)
	if !ok {
		return nil, &invalid{Errors: []string{fmt.Sprintf("it decodes as %T", decoded)}}
	}
	return config, nil
}
