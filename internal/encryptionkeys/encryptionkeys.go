// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package encryptionkeys reads and writes the file of the keys that encrypt a tenant's Secrets in etcd, and tells from a value which of them it is on
// (docs/decisions/no-encryption-key-ever-leaves.md).
package encryptionkeys

import (
	"bytes"
	"slices"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apiserver/pkg/apis/apiserver"
	apiserverv1 "k8s.io/apiserver/pkg/apis/apiserver/v1"
	"k8s.io/apiserver/pkg/apis/apiserver/validation"
	"sigs.k8s.io/yaml"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

const (
	Identity  lodiav1alpha1.EncryptionProvider = "identity"
	Secretbox lodiav1alpha1.EncryptionProvider = "secretbox"
	AESCBC    lodiav1alpha1.EncryptionProvider = "aescbc"
)

// The scheme and the codecs are kube-apiserver's own
// (k8s.io/apiserver@v0.37.3 pkg/server/options/encryptionconfig/config.go#L141-L145).
var scheme, codecs = func() (*runtime.Scheme, serializer.CodecFactory) {
	scheme := runtime.NewScheme()
	utilruntime.Must(apiserver.AddToScheme(scheme))
	utilruntime.Must(apiserverv1.AddToScheme(scheme))
	return scheme, serializer.NewCodecFactory(scheme, serializer.EnableStrict)
}()

// Read takes a file of Write's shape that kube-apiserver loads, which Lodia runs with reload on
// (k8s.io/apiserver@v0.37.3 pkg/server/options/encryptionconfig/config.go#L519-L535).
// The first provider writes, and all of them read.
func Read(file []byte) ([]apiserverv1.ProviderConfiguration, bool) {
	decoded, err := runtime.Decode(codecs.UniversalDecoder(), file)
	internal, ok := decoded.(*apiserver.EncryptionConfiguration)
	if err != nil || !ok || len(internal.Resources) != 1 || !slices.Equal(internal.Resources[0].Resources, []string{"secrets"}) ||
		len(validation.ValidateEncryptionConfiguration(internal, true)) > 0 {
		return nil, false
	}
	cfg := &apiserverv1.EncryptionConfiguration{}
	if err := scheme.Convert(internal, cfg, nil); err != nil {
		return nil, false
	}
	return cfg.Resources[0].Providers, true
}

func Write(providers []apiserverv1.ProviderConfiguration) ([]byte, error) {
	return yaml.Marshal(apiserverv1.EncryptionConfiguration{
		TypeMeta:  metav1.TypeMeta{APIVersion: apiserverv1.SchemeGroupVersion.String(), Kind: "EncryptionConfiguration"},
		Resources: []apiserverv1.ResourceConfiguration{{Resources: []string{"secrets"}, Providers: providers}},
	})
}

// Name is of the one key that each provider of the file has, and identity for that one, which has none.
func Name(p apiserverv1.ProviderConfiguration) (provider lodiav1alpha1.EncryptionProvider, key string) {
	switch {
	case p.Secretbox != nil:
		return Secretbox, p.Secretbox.Keys[0].Name
	case p.AESCBC != nil:
		return AESCBC, p.AESCBC.Keys[0].Name
	}
	return Identity, string(Identity)
}

func Has(providers []apiserverv1.ProviderConfiguration, key string) bool {
	return slices.ContainsFunc(providers, func(p apiserverv1.ProviderConfiguration) bool {
		_, name := Name(p)
		return name == key
	})
}

// Of is the name of the key that a value in etcd is on, by what the API server puts before the encrypted bytes: k8s:enc:<provider>:v1:<key>:
// (k8s.io/apiserver@v0.37.4 pkg/server/options/encryptionconfig/config.go#L60-L65, #L649, #L699).
func Of(value []byte) string {
	encrypted, ok := bytes.CutPrefix(value, []byte("k8s:enc:"))
	before := bytes.SplitN(encrypted, []byte(":"), 4)
	if !ok || len(before) < 4 {
		return string(Identity)
	}
	return string(before[2])
}
