// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package encryptionkeys_test

import (
	"bytes"
	"encoding/base64"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"k8s.io/apimachinery/pkg/runtime/schema"
	apiserverv1 "k8s.io/apiserver/pkg/apis/apiserver/v1"
	"k8s.io/apiserver/pkg/server/options/encryptionconfig"
	storagevalue "k8s.io/apiserver/pkg/storage/value"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/encryptionkeys"
)

func TestKubeAPIServerLoadsWhatIsWrittenAndItIsReadBack(t *testing.T) {
	for _, providers := range [][]apiserverv1.ProviderConfiguration{
		{secretboxKey("key-1")},
		{aescbcKey("key-1")},
		{identity},
		{aescbcKey("key-3"), secretboxKey("key-1"), secretboxKey("key-2"), identity},
	} {
		file := written(t, providers...)
		path := filepath.Join(t.TempDir(), lodiav1alpha1.EncryptionConfigKey)
		if err := os.WriteFile(path, []byte(file), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := encryptionconfig.LoadEncryptionConfig(t.Context(), path, true, "lodia"); err != nil {
			t.Errorf("kube-apiserver refuses %s: %v", file, err)
		}
		if read, ok := encryptionkeys.Read([]byte(file)); !ok || !reflect.DeepEqual(read, providers) {
			t.Errorf("%s is read as %+v: %t", file, read, ok)
		}
	}
	if _, ok := encryptionkeys.Read(nil); ok {
		t.Error("nothing is read as a file")
	}
}

var identity = apiserverv1.ProviderConfiguration{Identity: &apiserverv1.IdentityConfiguration{}}

func keys(name string) []apiserverv1.Key {
	return []apiserverv1.Key{{Name: name, Secret: base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{'k'}, 32))}}
}

func secretboxKey(name string) apiserverv1.ProviderConfiguration {
	return apiserverv1.ProviderConfiguration{Secretbox: &apiserverv1.SecretboxConfiguration{Keys: keys(name)}}
}

func aescbcKey(name string) apiserverv1.ProviderConfiguration {
	return apiserverv1.ProviderConfiguration{AESCBC: &apiserverv1.AESConfiguration{Keys: keys(name)}}
}

func written(t *testing.T, providers ...apiserverv1.ProviderConfiguration) string {
	t.Helper()
	file, err := encryptionkeys.Write(providers)
	if err != nil {
		t.Fatal(err)
	}
	return string(file)
}

func TestAValueNamesTheKeyThatEncryptedIt(t *testing.T) {
	plain := []byte("k8s\x00\n\x0c\n\x02v1\x12\x06Secret")
	for _, provider := range []apiserverv1.ProviderConfiguration{secretboxKey("key-1"), aescbcKey("key-2"), identity} {
		path := filepath.Join(t.TempDir(), lodiav1alpha1.EncryptionConfigKey)
		if err := os.WriteFile(path, []byte(written(t, provider)), 0o600); err != nil {
			t.Fatal(err)
		}
		loaded, err := encryptionconfig.LoadEncryptionConfig(t.Context(), path, true, "lodia")
		if err != nil {
			t.Fatal(err)
		}
		value, err := loaded.Transformers[schema.GroupResource{Resource: "secrets"}].TransformToStorage(t.Context(), plain, storagevalue.DefaultContext("/registry/secrets/web/db"))
		if err != nil {
			t.Fatal(err)
		}
		if _, want := encryptionkeys.Name(provider); encryptionkeys.Of(value) != want {
			t.Errorf("a value of %s names %q", want, encryptionkeys.Of(value))
		}
	}
}
