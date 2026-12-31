// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package encryptionkeys_test

import (
	"bytes"
	"encoding/base64"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/runtime/schema"
	apiserverv1 "k8s.io/apiserver/pkg/apis/apiserver/v1"
	"k8s.io/apiserver/pkg/server/options/encryptionconfig"
	storagevalue "k8s.io/apiserver/pkg/storage/value"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/encryptionkeys"
)

func TestAFileIsReadWhereItHasTheShapeThatIsWrittenAndKubeAPIServerLoadsIt(t *testing.T) {
	key := func(n int) string { return base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{'k'}, n)) }
	head := "apiVersion: apiserver.config.k8s.io/v1\nkind: EncryptionConfiguration\n"
	secrets := func(providers ...string) string {
		return "resources:\n- resources: [secrets]\n  providers:\n" + strings.Join(providers, "")
	}
	secretbox := func(name, secret string) string {
		return "  - secretbox:\n      keys:\n      - name: " + name + "\n        secret: " + secret + "\n"
	}
	for _, c := range []struct {
		name         string
		content      string
		shape, loads bool
	}{
		{"secretbox", written(t, secretboxKey("key-1")), true, true},
		{"aescbc", written(t, aescbcKey("key-1")), true, true},
		{"identity", written(t, identity), true, true},
		{"after a rotation and two changes of provider", written(t, aescbcKey("key-3"), secretboxKey("key-1"), secretboxKey("key-2"), identity), true, true},
		{"an unknown field", head + secrets(secretbox("key1", key(32))) + "unknown: true\n", true, false},
		{"an unknown field in a key", head + secrets(secretbox("key1", key(32))+"        unknown: true\n"), true, false},
		{"a repeated field", head + secrets(secretbox("key1", key(32))+"        secret: "+key(32)+"\n"), true, false},
		{"an unknown kind", "apiVersion: apiserver.config.k8s.io/v1\nkind: EncryptionConfig\n" + secrets(secretbox("key1", key(32))), true, false},
		{"another kind of the group", "apiVersion: apiserver.config.k8s.io/v1\nkind: AdmissionConfiguration\nplugins: []\n", true, false},
		{"the kind of core v1", "apiVersion: v1\nkind: EncryptionConfig\n" + secrets(secretbox("key1", key(32))), true, true},
		{"an unknown version", "apiVersion: apiserver.config.k8s.io/v2\nkind: EncryptionConfiguration\n" + secrets(secretbox("key1", key(32))), true, false},
		{"no kind", secrets(secretbox("key1", key(32))), true, false},
		{"nothing", "", true, false},
		{"a key that is not base64", head + secrets(secretbox("key1", "not base64")), true, false},
		{"a secretbox key of 16 bytes", head + secrets(secretbox("key1", key(16))), true, false},
		{"an aescbc key of 16 bytes", head + secrets("  - aescbc:\n      keys:\n      - name: key1\n        secret: "+key(16)+"\n"), true, true},
		{"a provider without keys", head + secrets("  - secretbox:\n      keys: []\n"), true, false},
		{"two providers in one element", head + secrets("  - identity: {}\n    secretbox:\n      keys:\n      - name: key1\n        secret: "+key(32)+"\n"), true, false},
		{"configmaps", head + "resources:\n- resources: [configmaps]\n  providers:\n  - identity: {}\n", false, true},
		{"secrets and configmaps in one entry", head + "resources:\n- resources: [secrets, configmaps]\n  providers:\n" + secretbox("key1", key(32)), false, true},
		{"two resource entries", head + secrets(secretbox("key1", key(32))) + "- resources: [configmaps]\n  providers:\n  - identity: {}\n", false, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			path := filepath.Join(t.TempDir(), lodiav1alpha1.EncryptionConfigKey)
			if err := os.WriteFile(path, []byte(c.content), 0o600); err != nil {
				t.Fatal(err)
			}
			_, err := encryptionconfig.LoadEncryptionConfig(t.Context(), path, true, "lodia")
			if loads := err == nil; loads != c.loads {
				t.Fatalf("kube-apiserver loads it with its reload on: %v (%v), want %v", loads, err, c.loads)
			}
			if _, read := encryptionkeys.Read([]byte(c.content)); read != (c.shape && c.loads) {
				t.Errorf("it is read: %v, want %v", read, c.shape && c.loads)
			}
		})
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
