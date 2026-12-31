// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki_test

import (
	"bytes"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/yaml"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/encryptionkeys"
)

func pageCommands(t *testing.T, cp *lodiav1alpha1.ControlPlane, page, heading string) string {
	t.Helper()
	content, err := os.ReadFile(filepath.Join("..", "..", "..", "docs", page))
	if err != nil {
		t.Fatal(err)
	}
	commands := regexp.MustCompile("(?s)\n## " + regexp.QuoteMeta(heading) + "\n.*?\n```sh\n(.*?\n)```\n").FindSubmatch(content)
	if commands == nil {
		t.Fatalf("docs/%s gives no commands under %q", page, heading)
	}
	return strings.NewReplacer("team-a", cp.Namespace, "prod-eu", cp.Name).Replace(string(commands[1]))
}

func shellFolder(t *testing.T) (dir string, run func(script string)) {
	t.Helper()
	dir = t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "kubeconfig"), kubeconfig, 0o600); err != nil {
		t.Fatal(err)
	}
	return dir, func(script string) {
		t.Helper()
		shell := exec.CommandContext(t.Context(), "bash", "-c", "set -euo pipefail\n"+script)
		shell.Dir, shell.Env = dir, append(os.Environ(), "KUBECONFIG="+filepath.Join(dir, "kubeconfig"), "PATH="+os.Getenv("KUBEBUILDER_ASSETS")+":"+os.Getenv("PATH"))
		if out, err := shell.CombinedOutput(); err != nil {
			t.Fatalf("the page's commands stopped: %v\n%s", err, out)
		}
	}
}

func dailyCopy(t *testing.T, cp *lodiav1alpha1.ControlPlane, timeout string) string {
	t.Helper()
	return strings.Replace(pageCommands(t, cp, "operate/ca-keys.md", "Copy them"), "--timeout=1m", "--timeout="+timeout, 1)
}

func TestTheDailyCopyIsMadeOfAPausedTenant(t *testing.T) {
	t.Parallel()
	cp := controlPlane(t, "daily-copy")
	publishEndpoint(t, cp)
	reconcile(t, newReconciler(time.Hour), cp)
	paused := freshControlPlane(t, cp)
	paused.Spec.Paused = new(true)
	if err := k8s.Update(t.Context(), paused); err != nil {
		t.Fatal(err)
	}
	dir, run := shellFolder(t)
	run(dailyCopy(t, cp, "10s"))
	if _, err := os.Stat(filepath.Join(dir, string(cp.UID), encryptionConfig+".yaml")); err != nil {
		t.Error(err)
	}
}

func TestTheDailyCopyKeepsEveryFileOfEncryptionKeys(t *testing.T) {
	e := encryptionTenant(t, "copy-every-file")
	e.pass(t)
	dir, run := shellFolder(t)
	of := func(file string) string {
		t.Helper()
		content, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		s := corev1.Secret{}
		if err := yaml.Unmarshal(content, &s); err != nil {
			t.Fatal(err)
		}
		return string(s.Data[lodiav1alpha1.EncryptionConfigKey])
	}
	var before []string
	copies := func(when string) {
		t.Helper()
		run(dailyCopy(t, e.cp, "10s"))
		stored := string(secretOf(t, e.cp, encryptionConfig).Data[lodiav1alpha1.EncryptionConfigKey])
		if of(filepath.Join(dir, string(e.cp.UID), encryptionConfig+".yaml")) != stored {
			t.Errorf("%s the newest copy is not the file that is there", when)
		}
		if !slices.Contains(before, stored) {
			before = append(before, stored)
		}
		files, err := filepath.Glob(filepath.Join(dir, string(e.cp.UID), "keys-*", encryptionConfig+".yaml"))
		if err != nil {
			t.Fatal(err)
		}
		var kept []string
		for _, file := range files {
			kept = append(kept, of(file))
		}
		slices.Sort(kept)
		if want := slices.Sorted(slices.Values(before)); !slices.Equal(kept, want) {
			t.Errorf("%s the folders keep %d files, want each of the %d that were there", when, len(kept), len(want))
		}
	}
	copies("on the first day")
	older := secretOf(t, e.cp, encryptionConfig).Data
	newRotation(t, e.cp, "rotate", 0, ofEncryptionKey)
	e.pass(t)
	copies("with a new key")
	updateSecret(t, e.cp, encryptionConfig, func(s *corev1.Secret) { s.Data = older })
	copies("once the management cluster is back from a copy of before")
	copies("a day later")
	encryptWith(t, e.cp, encryptionkeys.AESCBC)
	e.pass(t)
	copies("with the next key")
	if len(before) != 3 {
		t.Errorf("the file has had %d contents, want 3", len(before))
	}
}

func TestNothingIsCopiedWhileASecretIsDamaged(t *testing.T) {
	t.Parallel()
	cp := controlPlane(t, "copy-damaged")
	publishEndpoint(t, cp)
	r := newReconciler(time.Hour)
	reconcile(t, r, cp)
	dir, run := shellFolder(t)
	run(dailyCopy(t, cp, "10s"))
	copied := filepath.Join(dir, string(cp.UID), "dev-sa-keys.yaml")
	whole, err := os.ReadFile(copied)
	if err != nil {
		t.Fatal(err)
	}
	updateSecret(t, cp, "dev-sa-keys", func(s *corev1.Secret) { s.Data = map[string][]byte{"sa.key": []byte("damaged")} })
	_, _ = attempt(t, r, cp)
	if ready := certificatesReady(t, cp); ready.Status != metav1.ConditionFalse {
		t.Fatalf("with a damaged ServiceAccount key CertificatesReady is %s", ready.Status)
	}
	run("{\n" + dailyCopy(t, cp, "1s") + "} || true\n")
	if after, err := os.ReadFile(copied); err != nil || !bytes.Equal(after, whole) {
		t.Errorf("the damaged Secret has taken the place of its last good copy: %v", err)
	}
}

func TestTheRunbookPutsACopyInPlaceOfWhatIsThere(t *testing.T) {
	t.Parallel()
	cp := controlPlane(t, "runbook-put")
	publishEndpoint(t, cp)
	reconcile(t, newReconciler(time.Hour), cp)
	script := pageCommands(t, cp, "runbooks/ca-key.md", "Put a Secret back")
	dir, run := shellFolder(t)
	for _, name := range []string{encryptionConfig, "dev-sa-keys", "dev-cakey-cluster", "dev-cakey-client", "dev-cakey-kubeconfig-requests", "dev-kubelet-signer"} {
		copied := secretOf(t, cp, name)
		of := copied.DeepCopy()
		of.TypeMeta = metav1.TypeMeta{APIVersion: "v1", Kind: "Secret"}
		of.UID, of.OwnerReferences[0].UID = "a-lost-management-cluster", "a-lost-controlplane"
		content, err := yaml.Marshal(of)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, name+".yaml"), content, 0o600); err != nil {
			t.Fatal(err)
		}
		updateSecret(t, cp, name, func(s *corev1.Secret) { s.Data["rotation-uid"] = []byte("a-later-object") })
		for _, there := range []string{"in place of a later one", "where there is none"} {
			run(script + "put " + name + ".yaml\n")
			s := secretOf(t, cp, name)
			if !maps.EqualFunc(s.Data, copied.Data, bytes.Equal) || s.Type != copied.Type || !metav1.IsControlledBy(s, cp) || s.Labels[lodiav1alpha1.ControlPlaneLabel] != cp.Name {
				t.Errorf("put %s, %s, leaves %q of the type %s, labels %v, owners %v", name, there, s.Data, s.Type, s.Labels, s.OwnerReferences)
			}
			deleteSecrets(t, cp, name)
		}
	}
}
