// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package authnconfig

import (
	"fmt"
	"strings"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/apiserver/pkg/apis/apiserver"
	"k8s.io/apiserver/pkg/apis/apiserver/install"
	"k8s.io/apiserver/pkg/apis/apiserver/validation"
	authenticationcel "k8s.io/apiserver/pkg/authentication/cel"
	"k8s.io/apiserver/pkg/server/egressselector"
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

type Invalid struct {
	Minor  string
	Errors []string
}

func (i *Invalid) Error() string {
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

// Validate loads data as kube-apiserver of minor loads its
// --authentication-config beside egress, its --egress-selector-config-file. One
// of an older minor may still refuse it. No JWT authenticator may name one of
// issuers, the ServiceAccount issuers. An *Invalid refuses data, and any other
// error says nothing of it.
func Validate(data []byte, issuers []string, egress []byte) error {
	lookup, err := egressLookup(egress)
	if err != nil {
		return err
	}
	config, err := Decode(data)
	if err != nil {
		return err
	}
	// It reads the feature gates of this process, not those of the tenant.
	errs := validation.ValidateAuthenticationConfiguration(authenticationcel.NewDefaultCompiler(), config, issuers)
	// kube-apiserver looks the egress up only when it builds the authenticator.
	for i, a := range config.JWT {
		if refused := undialed(lookup, a.Issuer.EgressSelectorType); refused != "" {
			errs = append(errs, field.Invalid(field.NewPath("jwt").Index(i).Child("issuer", "egressSelectorType"), a.Issuer.EgressSelectorType, refused))
		}
	}
	if len(errs) == 0 {
		return nil
	}
	invalid := &Invalid{Minor: minor}
	for _, e := range errs {
		invalid.Errors = append(invalid.Errors, e.Error())
	}
	return invalid
}

func Decode(data []byte) (*apiserver.AuthenticationConfiguration, error) {
	decoded, err := runtime.Decode(codecs.UniversalDecoder(), data)
	if err != nil {
		return nil, &Invalid{Errors: []string{err.Error()}}
	}
	config, ok := decoded.(*apiserver.AuthenticationConfiguration)
	if !ok {
		return nil, &Invalid{Errors: []string{fmt.Sprintf("it decodes as %T", decoded)}}
	}
	return config, nil
}

func egressLookup(egress []byte) (egressselector.Lookup, error) {
	decoded, err := runtime.Decode(codecs.UniversalDecoder(), egress)
	if err != nil {
		return nil, fmt.Errorf("decode the egress selector configuration: %w", err)
	}
	config, ok := decoded.(*apiserver.EgressSelectorConfiguration)
	if !ok {
		return nil, fmt.Errorf("the egress selector configuration decodes as %T", decoded)
	}
	selector, err := egressselector.NewEgressSelector(config)
	// Without a selection kube-apiserver gives its authenticators no lookup
	// (kubernetes@v1.37.1 pkg/kubeapiserver/options/authentication.go#L737-L744).
	if selector == nil || err != nil {
		return nil, err
	}
	return selector.Lookup, nil
}

// undialed says why kube-apiserver would not build an authenticator with this
// egress selector type (k8s.io/apiserver@v0.37.1
// plugin/pkg/authenticator/token/oidc/oidc.go#L316-L330, #L473-L487).
func undialed(lookup egressselector.Lookup, selectorType apiserver.EgressSelectorType) string {
	var egress egressselector.EgressType
	switch selectorType {
	case apiserver.EgressSelectorControlPlane:
		egress = egressselector.ControlPlane
	case apiserver.EgressSelectorCluster:
		egress = egressselector.Cluster
	default:
		return ""
	}
	if lookup == nil {
		return fmt.Sprintf("egress lookup required with egress selector type %q", egress)
	}
	dial, err := lookup(egress.AsNetworkContext())
	switch {
	case err != nil:
		return fmt.Sprintf("egress lookup for %q failed: %v", egress, err)
	case dial == nil:
		return fmt.Sprintf("egress lookup for %q is not configured", egress)
	}
	return ""
}
