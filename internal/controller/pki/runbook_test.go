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
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/yaml"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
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
	run(strings.Replace(pageCommands(t, cp, "operate/ca-keys.md", "Copy them"), "--timeout=1m", "--timeout=10s", 1))
	if _, err := os.Stat(filepath.Join(dir, string(cp.UID), encryptionConfig+".yaml")); err != nil {
		t.Error(err)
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
