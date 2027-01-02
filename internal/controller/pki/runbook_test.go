// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	authenticationv1 "k8s.io/api/authentication/v1"
	batchv1 "k8s.io/api/batch/v1"
	certificatesv1 "k8s.io/api/certificates/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/rest"
	certutil "k8s.io/client-go/util/cert"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/controller/pki"
	"go.lodia.io/lodia/internal/encryptionkeys"
	"go.lodia.io/lodia/internal/volumewatch"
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
	commands := pageCommands(t, cp, "operate/ca-keys.md", "Copy them")
	waits := regexp.MustCompile(`--timeout=\S+`).FindString(commands)
	if wait, err := time.ParseDuration(strings.TrimPrefix(waits, "--timeout=")); err != nil || wait < pki.CopyWaits {
		t.Fatalf("the page's copy waits for CertificatesReady with %q, and the grace of a new encryption key begins anew only after %s without it", waits, pki.CopyWaits)
	}
	return strings.Replace(commands, waits, "--timeout="+timeout, 1)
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
	t.Parallel()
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

func TestACopyThatCannotBeWrittenLeavesTheLastOneAndFails(t *testing.T) {
	t.Parallel()
	cp := controlPlane(t, "copy-full-disk")
	publishEndpoint(t, cp)
	reconcile(t, newReconciler(time.Hour), cp)
	dir, run := shellFolder(t)
	run(dailyCopy(t, cp, "10s"))
	copies := func() map[string]string {
		t.Helper()
		of := map[string]string{}
		if err := filepath.WalkDir(filepath.Join(dir, string(cp.UID)), func(file string, d os.DirEntry, err error) error {
			if err != nil || d.IsDir() || strings.HasSuffix(d.Name(), "new") {
				return err
			}
			content, err := os.ReadFile(file)
			of[file] = string(content)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return of
	}
	before := copies()
	if len(before) != len(copiedNames)+1 {
		t.Fatalf("the copy holds %d files, want the %d Secrets and the encryption keys once more", len(before), len(copiedNames))
	}
	fails := func(script string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, "daily.sh"), []byte(script), 0o600); err != nil {
			t.Fatal(err)
		}
		run("if bash daily.sh; then echo 'the run says that all is well'; exit 1; fi\n")
	}
	fails("trap '' XFSZ\nulimit -f 0\n" + dailyCopy(t, cp, "10s"))
	after := copies()
	for file, content := range before {
		if after[file] != content {
			t.Errorf("a day on which nothing can be written leaves %d bytes of the last copy of %s, which had %d", len(after[file]), filepath.Base(file), len(content))
		}
	}
	deleteSecrets(t, cp, "dev-cakey-etcd")
	fails(dailyCopy(t, cp, "10s"))
	if !maps.Equal(copies(), before) {
		t.Error("a Secret that is not there has taken something from the last copy")
	}
}

func TestTwoDailyCopiesAtOnceKeepEachSecretUnderItsName(t *testing.T) {
	t.Parallel()
	cp := controlPlane(t, "copy-twice")
	publishEndpoint(t, cp)
	reconcile(t, newReconciler(time.Hour), cp)
	dir, run := shellFolder(t)
	slow := "kubectl() { sleep 0.3; command kubectl \"$@\"; }\n"
	if err := os.WriteFile(filepath.Join(dir, "daily.sh"), []byte(slow+dailyCopy(t, cp, "10s")), 0o600); err != nil {
		t.Fatal(err)
	}
	run("bash daily.sh &\nsleep 0.15\nbash daily.sh || true\nwait %1 || true\n")
	for _, name := range copiedNames {
		if s := copiedSecret(t, filepath.Join(dir, string(cp.UID), name+".yaml")); s.Name != name {
			t.Errorf("the copy %s.yaml holds the Secret %q", name, s.Name)
		}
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
			if serving := before["dev-apiserver-serving"]; serving != nil {
				delete(serving.Data, volumewatch.TimeFile)
			}
			for name, was := range before {
				if s := secretOf(t, cp, name); !maps.EqualFunc(s.Data, was.Data, bytes.Equal) || s.Type != was.Type {
					t.Errorf("%s holds %v of the type %s, want %v of the type %s", name, slices.Sorted(maps.Keys(s.Data)), s.Type, slices.Sorted(maps.Keys(was.Data)), was.Type)
				}
			}
		})
	}
}

func TestThePageOfTheSignerDeletesEveryJoinTokenAndNoOtherSecret(t *testing.T) {
	t.Parallel()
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

func TestTheBundleOfARunningPodSparesTheNodes(t *testing.T) {
	t.Parallel()
	cp, r, _ := rotatingTenant(t, "runbook-bundle")
	before := readClientCAs(t, cp)
	dir, run := shellFolder(t)
	if err := os.Mkdir(filepath.Join(dir, "client-ca"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "client-ca", "ca.crt"), secretOf(t, cp, "dev-client-ca").Data[lodiav1alpha1.CACertKey], 0o600); err != nil {
		t.Fatal(err)
	}
	deleteSecrets(t, cp, "dev-client-ca", "dev-kubelet-signer")
	reconcileOnce(t, r, cp)
	expectCertificatesReady(t, cp, metav1.ConditionFalse, lodiav1alpha1.ReasonKeyMissing)

	const page = "runbooks/ca-key.md"
	run(pageCommands(t, cp, page, "Put a Secret back") + pageCommands(t, cp, page, "client-ca, together with the kubelet signer"))
	reconcileOnce(t, r, cp)
	if after := readClientCAs(t, cp); !containsCert(after.bundle, before.signer) || after.signer.Equal(before.signer) {
		t.Errorf("the bundle holds %v, want the lost signer, which the nodes' certificates are of, beside a new one", subjects(after.bundle))
	}
}

func TestThePageNamesTheNewSignerOnceTheObjectIsPrepared(t *testing.T) {
	t.Parallel()
	cp, r, clock := rotatingTenant(t, "page-new-signer")
	before := readClientCAs(t, cp).signer
	signerPrepared(t, r, clock, cp, newRotation(t, cp, "week", 604800, ofSigner))
	after := readClientCAs(t, cp).signer
	_, run := shellFolder(t)
	named := run(pageBlocks(t, cp, "guides/rotate-kubelet-signer.md", "Which nodes still have the old certificate", "sh")[1])
	if after.Equal(before) || !strings.Contains(named, after.Subject.CommonName) {
		t.Errorf("the page's command names %q as the new signer, want %s and not %s", named, after.Subject.CommonName, before.Subject.CommonName)
	}
}

func (w *internalWorld) asksForEverything(run func(script string) string) {
	w.t.Helper()
	manifest := pageBlock(w.t, w.cp, "guides/rotate-credentials.md", "Everything leaked", "yaml")
	run("kubectl create -f - <<'EOF'\n" + strings.ReplaceAll(manifest, "requestedBy: alice", "requestedBy: "+requesterName(w.t)) + "EOF\n")
}

func (w *internalWorld) untilOver() {
	w.t.Helper()
	for p := 0; ; p++ {
		w.pass(p)
		reportClusterCATaken(w.t, w.cp)
		encryptionRotation{&keyRotation{cp: w.cp}}.finds(w.t, rewritten)
		var said []string
		for _, o := range rotationsOf(w.t, w.cp) {
			if o.Status.CompletionTime == nil {
				said = append(said, string(o.Spec.Credential)+": "+meta.FindStatusCondition(o.Status.Conditions, lodiav1alpha1.ConditionReady).Message)
			}
		}
		if len(said) == 0 {
			return
		}
		if p == 20 {
			w.t.Fatalf("after %d runs these are not over:\n%s", p, strings.Join(said, "\n"))
		}
	}
}

func rotationsOf(t *testing.T, cp *lodiav1alpha1.ControlPlane) []lodiav1alpha1.CredentialRotation {
	t.Helper()
	var list lodiav1alpha1.CredentialRotationList
	if err := k8s.List(t.Context(), &list, client.InNamespace(cp.Namespace)); err != nil {
		t.Fatal(err)
	}
	return list.Items
}

func (w *internalWorld) rotatesEverything(run func(script string) string) {
	w.t.Helper()
	w.asksForEverything(run)
	made := rotationsOf(w.t, w.cp)
	if len(made) != 8 {
		w.t.Fatalf("the manifest makes %d objects, want one for each of the eight credentials", len(made))
	}
	for _, o := range made {
		if !strings.HasPrefix(o.Name, w.cp.Name+"-") {
			w.t.Errorf("the name %s does not say of which cluster it is", o.Name)
		}
	}
	w.untilOver()
}

func TestTheManifestForABreakInReplacesEveryCredentialInOneGo(t *testing.T) {
	t.Parallel()
	w := newInternalWorld(t, "break-in", 1)
	enforceRotations(t)
	before := w.holds()
	_, run := shellFolder(t)
	w.rotatesEverything(run)
	w.expectRefused()
	w.expectNothingOf(before)

	ends := pageBlocks(t, w.cp, "guides/rotate-credentials.md", "Everything leaked", "sh")
	run(strings.NewReplacer("--timeout=2h", "--timeout=1s", "sleep 900", "true").Replace(ends[0]))
	if table := run(ends[1]); strings.Count(table, " Completed ") != 8 || !strings.Contains(table, "if its key or a certificate of it leaked, replace them") {
		t.Errorf("at the end the page's command says\n%s", table)
	}

	listed := run(pageCommands(t, w.cp, "runbooks/nodes-cut-off.md", "1. See what it is"))
	if signer := regexp.MustCompile(`(?m)^dev +20.+Z +Completed +nothing trusts the old kubelet signer: .+ is cut off until it joins again, see .+$`); !signer.MatchString(listed) {
		t.Errorf("the runbook of the hold shows nobody that the rotation of the signer has cut the nodes off:\n%s", listed)
	}
	run(pageBlocks(t, w.cp, "runbooks/nodes-cut-off.md", "If their certificates have ended", "sh")[1])
	if hold := freshControlPlane(t, w.cp).Spec.Health.HoldControllerManager; hold == nil || *hold {
		t.Error("its last command leaves the hold on")
	}
}

type heldKeys struct {
	secrets         map[string]*corev1.Secret
	signs, encrypts string
}

func (w *internalWorld) holds() heldKeys {
	w.t.Helper()
	keys := encryptionRotation{&keyRotation{cp: w.cp}}
	return heldKeys{secretsOf(w.t, w.cp), keys.keyRotation.keys(w.t).signing, keys.keys(w.t)[0]}
}

func (w *internalWorld) expectNothingOf(before heldKeys, but ...string) {
	t := w.t
	t.Helper()
	after := secretsOf(t, w.cp)
	for _, name := range []string{"dev-cakey-cluster", "dev-cakey-client", "dev-cakey-etcd", "dev-cakey-front-proxy", "dev-cakey-kubeconfig-requests", "dev-kubelet-signer"} {
		if old := before.secrets[name].Data[lodiav1alpha1.TLSPrivateKeyKey]; !slices.Contains(but, name) && (len(old) == 0 || bytes.Equal(after[name].Data[lodiav1alpha1.TLSPrivateKeyKey], old)) {
			t.Errorf("%s has the key from before", name)
		}
	}
	for _, name := range []string{"dev-ca-bundle", "dev-client-ca", "dev-etcd-ca", "dev-front-proxy-ca"} {
		old, err := certs.ParseCerts(before.secrets[name].Data[lodiav1alpha1.CACertKey])
		if err != nil {
			t.Fatal(err)
		}
		if now := certificatesIn(t, w.cp, name, lodiav1alpha1.CACertKey); !slices.Contains(but, name) && slices.ContainsFunc(old, func(c *x509.Certificate) bool { return containsCert(now, c) }) {
			t.Errorf("%s holds %v, and had %v before", name, subjects(now), subjects(old))
		}
	}
	if now := (&keyRotation{cp: w.cp}).keys(t); now.signing == before.signs || slices.Contains(now.others, before.signs) {
		t.Errorf("dev-sa-keys still has the ServiceAccount key %s from before", before.signs)
	}
	if now := w.holds(); now.encrypts == before.encrypts {
		t.Errorf("the encryption key %s from before still writes", before.encrypts)
	}
}

func TestTheYearlyRoundMayAskForItsRotationsAndForNothingElse(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cp := controlPlane(t, "yearly")
	enforceRotations(t)
	dir, run := shellFolder(t)
	manifest := pageBlock(t, cp, "guides/rotate-yearly.md", "What a CronJob can do", "yaml")
	run("kubectl apply -f - <<'EOF'\n" + manifest + "EOF\n")

	cron, rotations := &batchv1.CronJob{}, &corev1.ConfigMap{}
	if err := k8s.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: cp.Name + "-yearly"}, cron); err != nil {
		t.Fatal(err)
	}
	template := cron.Spec.JobTemplate.Spec.Template
	if err := k8s.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: template.Spec.Volumes[0].ConfigMap.Name}, rotations); err != nil {
		t.Fatal(err)
	}
	asked := rotations.Data["rotations.yaml"]
	for name, content := range map[string]string{"rotations.yaml": asked, "another.yaml": strings.ReplaceAll(asked, "{name: "+cp.Name+"}", "{name: another}")} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	container := template.Spec.Containers[0]
	as := "kubectl --as=system:serviceaccount:" + cp.Namespace + ":" + template.Spec.ServiceAccountName + " --as-group=system:serviceaccounts --as-group=system:authenticated -n " + cp.Namespace + " "
	create := as + strings.ReplaceAll(strings.Join(container.Args, " "), container.VolumeMounts[0].MountPath+"/", "")
	run(create + "\n")
	var made lodiav1alpha1.CredentialRotationList
	if err := k8s.List(ctx, &made, client.InNamespace(cp.Namespace)); err != nil {
		t.Fatal(err)
	}
	var credentials []string
	for _, o := range made.Items {
		credentials = append(credentials, string(o.Spec.Credential))
	}
	slices.Sort(credentials)
	if want := []string{"ClientCA", "EncryptionKey", "EtcdCA", "FrontProxyCA", "KubeconfigRequestCA", "KubeletSigner"}; !slices.Equal(credentials, want) {
		t.Errorf("the round asks for %v, want %v", credentials, want)
	}
	if listed := run(pageBlocks(t, cp, "guides/rotate-yearly.md", "What a CronJob can do", "sh")[1]); strings.Count(listed, "\n") != len(made.Items) {
		t.Errorf("of the %d objects of the round the page's command shows\n%s", len(made.Items), listed)
	}
	byNobody := &lodiav1alpha1.CredentialRotation{ObjectMeta: metav1.ObjectMeta{Name: "by-nobody", Namespace: cp.Namespace}, Spec: made.Items[0].Spec}
	byNobody.Spec.RequestedBy = "nobody"
	if err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		return k8s.Create(ctx, byNobody.DeepCopy(), client.DryRunAll) != nil, nil
	}); err != nil {
		t.Fatalf("the policy is not in force: %v", err)
	}
	for _, may := range []string{
		strings.ReplaceAll(create, "rotations.yaml", "another.yaml"),
		as + "get secrets", as + "get controlplanes", as + "get credentialrotations", as + "create secret generic loot",
		as + "patch credentialrotation " + made.Items[0].Name + ` --type merge -p '{"spec":{"gracePeriodSeconds":1}}'`,
	} {
		run("if " + may + "; then echo 'it may do this'; exit 1; fi\n")
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "yearly", Namespace: restrictedNamespace(t, "yearly-pod")}, Spec: template.Spec}
	if err := k8s.Create(ctx, pod, client.DryRunAll); err != nil {
		t.Errorf("a namespace with Pod Security restricted refuses its pod: %v", err)
	}
}

func restrictedNamespace(t *testing.T, name string) string {
	t.Helper()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"pod-security.kubernetes.io/enforce": "restricted"}}}
	if err := k8s.Create(t.Context(), ns); err != nil {
		t.Fatal(err)
	}
	return name
}

func TestTheGuideNamesEachNamespaceWithTheOldClusterCA(t *testing.T) {
	t.Parallel()
	cp := controlPlane(t, "behind-of-the-ca")
	for namespace, ca := range map[string]string{"kube-system": "old\nnew\n", "behind-shop": "old\n", "behind-blog": "old\nnew\n", "behind-wiki": "old\nnew\nown\n"} {
		if namespace != "kube-system" {
			if err := k8s.Create(t.Context(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}); err != nil {
				t.Fatal(err)
			}
		}
		if err := k8s.Create(t.Context(), &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "kube-root-ca.crt", Namespace: namespace}, Data: map[string]string{"ca.crt": ca}}); err != nil {
			t.Fatal(err)
		}
	}
	_, run := shellFolder(t)
	command := strings.Replace(pageBlocks(t, cp, "guides/rotate-cluster-ca.md", "After the rotation", "sh")[1], cp.Name+".kubeconfig", "kubeconfig", 1)
	if behind := run(strings.TrimSpace(command) + " | sort\n"); behind != "behind-shop\nbehind-wiki\n" {
		t.Errorf("the command names %q, want the two namespaces whose CA is another", behind)
	}
}

func TestThePolicyForARemovedNodeRefusesEachOfItsWritesAndNoneOfAnotherNode(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	as := func(user string) client.Client {
		t.Helper()
		cfg := rest.CopyConfig(componentTenant)
		cfg.Impersonate = rest.ImpersonationConfig{UserName: user, Groups: []string{"system:nodes", "system:masters"}}
		c, err := client.New(cfg, client.Options{Scheme: scheme})
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	admin, removed, other := as("admin"), as("system:node:n1"), as("system:node:n2")
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n1"}}
	account := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceDefault, Name: "of-a-pod"}}
	made := []client.Object{node, account}
	for document := range strings.SplitSeq(pageBlock(t, &lodiav1alpha1.ControlPlane{}, "operate/kubelet-certificates.md", "Remove a node", "yaml"), "\n---\n") {
		u := &unstructured.Unstructured{}
		if err := yaml.Unmarshal([]byte(document), u); err != nil {
			t.Fatal(err)
		}
		made = append(made, u)
	}
	for _, o := range made {
		if err := admin.Create(ctx, o); err != nil {
			t.Fatal(err)
		}
	}
	private, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	request, err := certutil.MakeCSR(private, &pkix.Name{CommonName: "system:node:n1", Organization: []string{"system:nodes"}}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	registers := func(c client.Client) error {
		return c.Create(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "joins-again"}}, client.DryRunAll)
	}
	if err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 30*time.Second, true, func(context.Context) (bool, error) {
		return registers(removed) != nil, nil
	}); err != nil {
		t.Fatalf("the page's policy refuses the removed node nothing: %v", err)
	}
	for what, write := range map[string]func(c client.Client) error{
		"register a Node": registers,
		"report the status of a Node": func(c client.Client) error {
			return c.Status().Patch(ctx, node.DeepCopy(), client.RawPatch(types.MergePatchType, []byte(`{"status":{"phase":"Running"}}`)), client.DryRunAll)
		},
		"delete a Node": func(c client.Client) error { return c.Delete(ctx, node.DeepCopy(), client.DryRunAll) },
		"ask for a certificate": func(c client.Client) error {
			return c.Create(ctx, &certificatesv1.CertificateSigningRequest{ObjectMeta: metav1.ObjectMeta{Name: "renewal"}, Spec: certificatesv1.CertificateSigningRequestSpec{
				Request: request, SignerName: certificatesv1.KubeAPIServerClientKubeletSignerName, Usages: []certificatesv1.KeyUsage{certificatesv1.UsageDigitalSignature, certificatesv1.UsageClientAuth},
			}}, client.DryRunAll)
		},
		"ask for the token of a pod": func(c client.Client) error {
			return c.SubResource("token").Create(ctx, account.DeepCopy(), &authenticationv1.TokenRequest{}, client.DryRunAll)
		},
	} {
		if write(removed) == nil {
			t.Errorf("the removed node may %s", what)
		}
		if err := write(other); err != nil {
			t.Errorf("another node may not %s: %v", what, err)
		}
	}
}
