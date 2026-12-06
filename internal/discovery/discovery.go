// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package discovery holds what the operator and lodia-tunnel's discovery
// server share of a tenant's public OIDC discovery: the base URL its issuer is
// published under, the two documents rendered from its key set and checked
// before they are served, and the test of the admission policy that guards
// their writes. It links neither controller-runtime nor client-go's typed
// clients, which would grow lodia-tunnel.
package discovery

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"strings"

	"github.com/go-jose/go-jose/v4"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"

	"go.lodia.io/lodia/internal/sakeys"
)

const (
	// ConfigurationPath and JWKSPath are kube-apiserver's paths of the two
	// documents under an issuer
	// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/serviceaccount/openidmetadata.go#L37-L47).
	ConfigurationPath = "/.well-known/openid-configuration"
	JWKSPath          = "/openid/v1/jwks"

	// ConfigurationKey and JWKSKey hold the two documents in a ConfigMap.
	ConfigurationKey = "openid-configuration"
	JWKSKey          = "jwks"

	// ControlPlaneLabel and ControlPlaneUIDLabel are api/v1alpha1's, which a
	// test pins: lodia-tunnel does not import the API package.
	ControlPlaneLabel    = "lodia.io/control-plane"
	ControlPlaneUIDLabel = "lodia.io/control-plane-uid"
	// ControlPlaneNamespaceLabel on a documents' ConfigMap names the namespace
	// of its ControlPlane.
	ControlPlaneNamespaceLabel = "lodia.io/control-plane-namespace"

	// maxURLLength leaves room for "/" and a UID of 36 characters within the
	// 255 an AWS IAM OIDC provider's URL may hold.
	maxURLLength = 218
)

// ValidateURL says why raw is no base URL of the public discovery, nil when it
// is one: https, a lowercase DNS host without a port or userinfo, and a path,
// if any, of segments of unreserved characters that are neither empty, "." nor
// "..", so that path.Clean leaves it as it is and no query, fragment or
// trailing "/" follows.
func ValidateURL(raw string) error {
	if len(raw) > maxURLLength {
		return fmt.Errorf("%d characters, more than %d", len(raw), maxURLLength)
	}
	rest, ok := strings.CutPrefix(raw, "https://")
	if !ok {
		return errors.New("does not start with https://")
	}
	host, path, hasPath := strings.Cut(rest, "/")
	if errs := validation.IsDNS1123Subdomain(host); len(errs) > 0 {
		return fmt.Errorf("the host %q is not a lowercase DNS name: %s", host, strings.Join(errs, "; "))
	}
	if _, err := netip.ParseAddr(host); err == nil {
		return fmt.Errorf("the host %q is an IP address", host)
	}
	if !hasPath {
		return nil
	}
	for segment := range strings.SplitSeq(path, "/") {
		switch {
		case segment == "":
			return errors.New("the path has an empty segment or a trailing /")
		case segment == "." || segment == "..":
			return fmt.Errorf("the path has a %q segment", segment)
		case strings.ContainsFunc(segment, reserved):
			return fmt.Errorf("the path segment %q holds a character other than A-Z, a-z, 0-9, -, ., _ and ~", segment)
		}
	}
	return nil
}

// reserved reports a rune outside RFC 3986's unreserved characters.
func reserved(r rune) bool {
	switch {
	case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		return false
	default:
		return !strings.ContainsRune("-._~", r)
	}
}

// Issuer is the issuer of the ControlPlane of that UID under the base URL.
func Issuer(url, uid string) string {
	return url + "/" + uid
}

// JWKSURI is the URL of an issuer's key set, without the issuer's trailing /.
func JWKSURI(issuer string) string {
	return strings.TrimSuffix(issuer, "/") + JWKSPath
}

// configuration holds what kube-apiserver's discovery document holds
// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/serviceaccount/openidmetadata.go#L198-L235).
type configuration struct {
	Issuer        string   `json:"issuer"`
	JWKSURI       string   `json:"jwks_uri"`
	ResponseTypes []string `json:"response_types_supported"`
	SubjectTypes  []string `json:"subject_types_supported"`
	SigningAlgs   []string `json:"id_token_signing_alg_values_supported"`
}

// Render returns the ConfigMap data of the two documents kube-apiserver serves
// for the issuer and the set's keys.
func Render(issuer string, set *sakeys.Set) (map[string]string, error) {
	keys := jose.JSONWebKeySet{Keys: make([]jose.JSONWebKey, len(set.Keys))}
	var algs []string
	for i, k := range set.Keys {
		keys.Keys[i] = jose.JSONWebKey{Key: k.Public, KeyID: k.ID, Algorithm: string(k.Algorithm), Use: "sig"}
		algs = append(algs, string(k.Algorithm))
	}
	slices.Sort(algs)
	jwks, err := json.Marshal(keys)
	if err != nil {
		return nil, err
	}
	doc, err := json.Marshal(configuration{
		Issuer:        issuer,
		JWKSURI:       JWKSURI(issuer),
		ResponseTypes: []string{"id_token"},
		SubjectTypes:  []string{"public"},
		SigningAlgs:   slices.Compact(algs),
	})
	if err != nil {
		return nil, err
	}
	return map[string]string{ConfigurationKey: string(doc), JWKSKey: string(jwks)}, nil
}

// publicMembers are the members of a JWK of a public RSA or ECDSA key.
type publicMembers struct {
	Use string `json:"use"`
	Kty string `json:"kty"`
	Kid string `json:"kid"`
	Crv string `json:"crv"`
	Alg string `json:"alg"`
	X   string `json:"x"`
	Y   string `json:"y"`
	N   string `json:"n"`
	E   string `json:"e"`
}

// Refusal says why cm is no ConfigMap of documents to serve under the base
// URL url, empty when it may be one: one being deleted, one whose name, UID
// label and issuer disagree, one without the namespace label, and one whose
// documents fail the checks.
func Refusal(cm *corev1.ConfigMap, url string) string {
	switch {
	case cm.DeletionTimestamp != nil:
		return "it is being deleted"
	case cm.Labels[ControlPlaneUIDLabel] != cm.Name:
		return "its label " + ControlPlaneUIDLabel + " is not its name"
	case cm.Labels[ControlPlaneNamespaceLabel] == "":
		return "it lacks the label " + ControlPlaneNamespaceLabel
	}
	if err := Check(cm.Data, Issuer(url, cm.Name)); err != nil {
		return err.Error()
	}
	return ""
}

// Check says why the documents of data are not ones to serve for the issuer,
// nil when they are: the discovery document names the issuer and its key
// set's URL, and every key of the set is a public key the signer could sign
// with, under its algorithm.
func Check(data map[string]string, issuer string) error {
	var doc configuration
	if err := json.Unmarshal([]byte(data[ConfigurationKey]), &doc); err != nil {
		return fmt.Errorf("%s: %w", ConfigurationKey, err)
	}
	switch {
	case doc.Issuer != issuer:
		return fmt.Errorf("%s names the issuer %q, not %q", ConfigurationKey, doc.Issuer, issuer)
	case doc.JWKSURI != JWKSURI(issuer):
		return fmt.Errorf("%s names the key set %q, not %q", ConfigurationKey, doc.JWKSURI, JWKSURI(issuer))
	}

	strict := json.NewDecoder(bytes.NewReader([]byte(data[JWKSKey])))
	strict.DisallowUnknownFields()
	var members struct {
		Keys []publicMembers `json:"keys"`
	}
	if err := strict.Decode(&members); err != nil {
		return fmt.Errorf("%s holds more than public keys: %w", JWKSKey, err)
	}
	var set jose.JSONWebKeySet
	if err := json.Unmarshal([]byte(data[JWKSKey]), &set); err != nil {
		return fmt.Errorf("%s: %w", JWKSKey, err)
	}
	if len(set.Keys) == 0 {
		return fmt.Errorf("%s holds no key", JWKSKey)
	}
	for _, k := range set.Keys {
		alg, err := sakeys.Algorithm(k.Key)
		if err != nil {
			return fmt.Errorf("%s: the key %q: %w", JWKSKey, k.KeyID, err)
		}
		if k.Algorithm != string(alg) {
			return fmt.Errorf("%s: the key %q names the algorithm %q, not %q", JWKSKey, k.KeyID, k.Algorithm, alg)
		}
	}
	return nil
}
