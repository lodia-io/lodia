// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki_test

import (
	"bytes"
	"crypto/x509"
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
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/encryptionkeys"
)

func pageCommands(t *testing.T, cp *lodiav1alpha1.ControlPlane, page, heading string) string {
	t.Helper()
	return pageBlock(t, cp, page, heading, "sh")
}

func pageBlock(t *testing.T, cp *lodiav1alpha1.ControlPlane, page, heading, language string) string {
	t.Helper()
	return pageBlocks(t, cp, page, heading, language)[0]
}

func pageBlocks(t *testing.T, cp *lodiav1alpha1.ControlPlane, page, heading, language string) []string {
	t.Helper()
	content, err := os.ReadFile(filepath.Join("..", "..", "..", "docs", page))
	if err != nil {
		t.Fatal(err)
	}
	_, section, _ := strings.Cut(string(content), "# "+heading+"\n")
	section = regexp.MustCompile("\n##+ ").Split(section, 2)[0]
	var blocks []string
	for _, block := range regexp.MustCompile("(?s)\n( *)```"+language+"(\n.*?\n) *```\n").FindAllStringSubmatch(section, -1) {
		blocks = append(blocks, strings.NewReplacer("team-a", cp.Namespace, "prod-eu", cp.Name).Replace(strings.ReplaceAll(block[2], "\n"+block[1], "\n")))
	}
	if blocks == nil {
		t.Fatalf("docs/%s has no block of %s under %q", page, language, heading)
	}
	return blocks
}

func shellFolder(t *testing.T) (dir string, run func(script string) string) {
	t.Helper()
	dir = t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "kubeconfig"), kubeconfig, 0o600); err != nil {
		t.Fatal(err)
	}
	return dir, func(script string) string {
		t.Helper()
		shell := exec.CommandContext(t.Context(), "bash", "-c", "set -euo pipefail\n"+script)
		shell.Dir, shell.Env = dir, append(os.Environ(), "KUBECONFIG="+filepath.Join(dir, "kubeconfig"), "PATH="+os.Getenv("KUBEBUILDER_ASSETS")+":"+os.Getenv("PATH"))
		out, err := shell.CombinedOutput()
		if err != nil {
			t.Fatalf("the page's commands stopped: %v\n%s", err, out)
		}
		return string(out)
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

func TestTheRunbookPutsBackWhatItReadsFromARunningPod(t *testing.T) {
	t.Parallel()
	cp := controlPlane(t, "runbook-read")
	publishEndpoint(t, cp)
	reconcile(t, newReconciler(time.Hour), cp)
	put := pageCommands(t, cp, "runbooks/ca-key.md", "Put a Secret back")
	for _, c := range []struct {
		heading string
		volumes map[string]string
		put     string
	}{
		{"encryption-config and sa-keys", map[string]string{"encryption": encryptionConfig, "sa-keys": "dev-sa-keys"}, "put dev-encryption-config.yaml\nput dev-sa-keys.yaml\n"},
		{"cakey-cluster", map[string]string{"serving": "dev-apiserver-serving", "ca-bundle": "dev-ca-bundle"}, ""},
		{"client-ca, together with the kubelet signer", map[string]string{"client-ca": "dev-client-ca"}, ""},
	} {
		t.Run(c.heading, func(t *testing.T) {
			dir, run := shellFolder(t)
			before := map[string]*corev1.Secret{}
			for volume, name := range c.volumes {
				before[name] = secretOf(t, cp, name)
				if err := os.Mkdir(filepath.Join(dir, volume), 0o700); err != nil {
					t.Fatal(err)
				}
				for file, content := range before[name].Data {
					if err := os.WriteFile(filepath.Join(dir, volume, file), content, 0o600); err != nil {
						t.Fatal(err)
					}
				}
				deleteSecrets(t, cp, name)
			}
			blocks := pageBlocks(t, cp, "runbooks/ca-key.md", c.heading, "sh")
			run(put + blocks[len(blocks)-1] + c.put)
			for name, was := range before {
				if s := secretOf(t, cp, name); !maps.EqualFunc(s.Data, was.Data, bytes.Equal) || s.Type != was.Type {
					t.Errorf("%s holds %v of the type %s, want %v of the type %s", name, slices.Sorted(maps.Keys(s.Data)), s.Type, slices.Sorted(maps.Keys(was.Data)), was.Type)
				}
			}
		})
	}
}

func TestThePageOfTheSignerDeletesEveryJoinTokenAndNoOtherSecret(t *testing.T) {
	made := map[corev1.SecretType]*corev1.Secret{}
	for _, kind := range []corev1.SecretType{corev1.SecretTypeBootstrapToken, corev1.SecretTypeOpaque} {
		made[kind] = &corev1.Secret{ObjectMeta: metav1.ObjectMeta{GenerateName: "made-", Namespace: metav1.NamespaceSystem}, Type: kind, StringData: map[string]string{"token-id": "abcdef"}}
		if err := k8s.Create(t.Context(), made[kind]); err != nil {
			t.Fatal(err)
		}
	}
	dir, run := shellFolder(t)
	if err := os.WriteFile(filepath.Join(dir, "dev.kubeconfig"), kubeconfig, 0o600); err != nil {
		t.Fatal(err)
	}
	cp := &lodiav1alpha1.ControlPlane{ObjectMeta: metav1.ObjectMeta{Name: "dev"}}
	run(pageCommands(t, cp, "guides/rotate-kubelet-signer.md", "When the nodes have to join again"))
	for kind, s := range made {
		err := k8s.Get(t.Context(), client.ObjectKeyFromObject(s), s)
		if client.IgnoreNotFound(err) != nil || (err != nil) != (kind == corev1.SecretTypeBootstrapToken) {
			t.Errorf("after the page's command a Secret of the type %s: %v", kind, err)
		}
	}
}

func TestTheManifestForABreakInReplacesEveryCredentialInOneGo(t *testing.T) {
	w := newInternalWorld(t, "break-in", 1)
	enforceRotations(t)
	before, keys := secretsOf(t, w.cp), encryptionRotation{&keyRotation{cp: w.cp}}
	signed, encrypted := keys.keyRotation.keys(t).signing, keys.keys(t)[0]
	manifest := pageBlock(t, w.cp, "guides/rotate-credentials.md", "Everything leaked", "yaml")
	commands := pageBlocks(t, w.cp, "guides/rotate-credentials.md", "Everything leaked", "sh")
	_, run := shellFolder(t)
	run("kubectl create -f - <<'EOF'\n" + strings.ReplaceAll(manifest, "requestedBy: alice", "requestedBy: "+requesterName(t)) + "EOF\n")

	open := func() []string {
		t.Helper()
		var list lodiav1alpha1.CredentialRotationList
		if err := k8s.List(t.Context(), &list, client.InNamespace(w.cp.Namespace)); err != nil {
			t.Fatal(err)
		}
		if len(list.Items) != 8 {
			t.Fatalf("the manifest makes %d objects, want one for each of the eight credentials", len(list.Items))
		}
		var said []string
		for _, o := range list.Items {
			if !strings.HasPrefix(o.Name, w.cp.Name+"-") {
				t.Errorf("the name %s does not say of which cluster it is", o.Name)
			}
			if o.Status.CompletionTime == nil {
				said = append(said, string(o.Spec.Credential)+": "+meta.FindStatusCondition(o.Status.Conditions, lodiav1alpha1.ConditionReady).Message)
			}
		}
		return said
	}
	for p := 0; ; p++ {
		w.pass(p)
		reportClusterCATaken(t, w.cp)
		keys.finds(t, rewritten)
		said := open()
		if len(said) == 0 {
			break
		}
		if p == 20 {
			t.Fatalf("after %d runs these are not over:\n%s", p, strings.Join(said, "\n"))
		}
	}
	w.expectRefused()
	run(strings.NewReplacer("--timeout=2h", "--timeout=1s", "sleep 900", "true").Replace(commands[0]))
	if table := run(commands[1]); strings.Count(table, " Completed ") != 8 || !strings.Contains(table, "if its key leaked, replace them") {
		t.Errorf("at the end the page's command says\n%s", table)
	}

	after := secretsOf(t, w.cp)
	for _, name := range []string{"dev-cakey-cluster", "dev-cakey-client", "dev-cakey-etcd", "dev-cakey-front-proxy", "dev-cakey-kubeconfig-requests", "dev-kubelet-signer"} {
		if old := before[name].Data[lodiav1alpha1.TLSPrivateKeyKey]; len(old) == 0 || bytes.Equal(after[name].Data[lodiav1alpha1.TLSPrivateKeyKey], old) {
			t.Errorf("%s has the key from before", name)
		}
	}
	for _, name := range []string{"dev-ca-bundle", "dev-client-ca", "dev-etcd-ca", "dev-front-proxy-ca"} {
		old, err := certs.ParseCerts(before[name].Data[lodiav1alpha1.CACertKey])
		if err != nil {
			t.Fatal(err)
		}
		if now := certificatesIn(t, w.cp, name, lodiav1alpha1.CACertKey); slices.ContainsFunc(old, func(c *x509.Certificate) bool { return containsCert(now, c) }) {
			t.Errorf("%s holds %v, and had %v before", name, subjects(now), subjects(old))
		}
	}
	if now := keys.keyRotation.keys(t); now.signing == signed || slices.Contains(now.others, signed) {
		t.Errorf("dev-sa-keys still has the ServiceAccount key %s from before", signed)
	}
	if now := keys.keys(t); now[0] == encrypted {
		t.Errorf("the encryption key %s from before still writes", encrypted)
	}
}
