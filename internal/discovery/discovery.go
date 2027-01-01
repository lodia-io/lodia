// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package discovery is what the operator and lodia-exec's discovery server share of a tenant's public OIDC discovery
// (docs/decisions/public-discovery.md).
// It links neither controller-runtime nor client-go's typed clients, which would grow lodia-exec.
package discovery

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"strings"
	"time"

	"github.com/go-jose/go-jose/v4"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"

	"go.lodia.io/lodia/internal/sakeys"
)

const (
	// The paths are kube-apiserver's
	// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/serviceaccount/openidmetadata.go#L37-L47).
	ConfigurationPath = "/.well-known/openid-configuration"
	JWKSPath          = "/openid/v1/jwks"

	// The keys of the two documents in a ConfigMap.
	ConfigurationKey = "openid-configuration"
	JWKSKey          = "jwks"

	// The first two are api/v1alpha1's, which lodia-exec does not import. A test holds them equal.
	ControlPlaneLabel          = "lodia.io/control-plane"
	ControlPlaneUIDLabel       = "lodia.io/control-plane-uid"
	ControlPlaneNamespaceLabel = "lodia.io/control-plane-namespace"
	// KeyIDsAnnotation has the ids of the keys that the documents hold.
	KeyIDsAnnotation = "lodia.io/key-ids"

	// KeptFor is how long a party outside may go on with documents that it has read.
	KeptFor = time.Hour

	// maxURLLength is the 255 characters that an AWS IAM OIDC provider's URL may have, less "/" and a UID.
	maxURLLength = 218
)

// ValidateURL takes https, a DNS name without a port, and only a path that neither path.Clean nor percent-encoding would change.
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

// reserved is all but RFC 3986's unreserved characters.
func reserved(r rune) bool {
	switch {
	case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		return false
	default:
		return !strings.ContainsRune("-._~", r)
	}
}

func Issuer(url, uid string) string {
	return url + "/" + uid
}

func JWKSURI(issuer string) string {
	return strings.TrimSuffix(issuer, "/") + JWKSPath
}

// configuration is kube-apiserver's discovery document
// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/serviceaccount/openidmetadata.go#L198-L235).
type configuration struct {
	Issuer        string   `json:"issuer"`
	JWKSURI       string   `json:"jwks_uri"`
	ResponseTypes []string `json:"response_types_supported"`
	SubjectTypes  []string `json:"subject_types_supported"`
	SigningAlgs   []string `json:"id_token_signing_alg_values_supported"`
}

func Render(issuer string, public []sakeys.Key) (map[string]string, error) {
	keys := jose.JSONWebKeySet{Keys: make([]jose.JSONWebKey, len(public))}
	for i, k := range public {
		keys.Keys[i] = jose.JSONWebKey{Key: k.Public, KeyID: k.ID, Algorithm: string(sakeys.Algorithm), Use: "sig"}
	}
	jwks, err := json.Marshal(keys)
	if err != nil {
		return nil, err
	}
	doc, err := json.Marshal(configuration{
		Issuer:        issuer,
		JWKSURI:       JWKSURI(issuer),
		ResponseTypes: []string{"id_token"},
		SubjectTypes:  []string{"public"},
		SigningAlgs:   []string{string(sakeys.Algorithm)},
	})
	if err != nil {
		return nil, err
	}
	return map[string]string{ConfigurationKey: string(doc), JWKSKey: string(jwks)}, nil
}

// publicMembers are those of a public RSA key's JWK. A private key is refused for a member that is not here.
type publicMembers struct {
	Use string `json:"use"`
	Kty string `json:"kty"`
	Kid string `json:"kid"`
	Alg string `json:"alg"`
	N   string `json:"n"`
	E   string `json:"e"`
}

// Refusal says why the discovery server does not serve cm, empty when it may.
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
		return fmt.Errorf("%s is not a set of public keys: %w", JWKSKey, err)
	}
	var set jose.JSONWebKeySet
	if err := json.Unmarshal([]byte(data[JWKSKey]), &set); err != nil {
		return fmt.Errorf("%s: %w", JWKSKey, err)
	}
	if len(set.Keys) == 0 {
		return fmt.Errorf("%s holds no key", JWKSKey)
	}
	for _, k := range set.Keys {
		if err := sakeys.Check(k.Key); err != nil {
			return fmt.Errorf("%s: the key %q: %w", JWKSKey, k.KeyID, err)
		}
		if k.Algorithm != string(sakeys.Algorithm) {
			return fmt.Errorf("%s: the key %q names the algorithm %q, not %q", JWKSKey, k.KeyID, k.Algorithm, sakeys.Algorithm)
		}
	}
	return nil
}
