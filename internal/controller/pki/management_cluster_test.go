// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki_test

import (
	"bytes"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/encryptionkeys"
)

var copiedNames = []string{
	"dev-ca-bundle", "dev-client-ca", "dev-front-proxy-ca",
	"dev-cakey-cluster", "dev-cakey-client", "dev-cakey-etcd", "dev-cakey-front-proxy", "dev-cakey-kubeconfig-requests", "dev-kubelet-signer", "dev-sa-keys", encryptionConfig,
}

type managementSnapshot struct {
	heldKeys
	status  lodiav1alpha1.ControlPlaneStatus
	objects map[string]lodiav1alpha1.CredentialRotationStatus
}

func (w *internalWorld) snapshot() managementSnapshot {
	w.t.Helper()
	s := managementSnapshot{w.holds(), freshControlPlane(w.t, w.cp).Status, map[string]lodiav1alpha1.CredentialRotationStatus{}}
	for _, o := range rotationsOf(w.t, w.cp) {
		s.objects[o.Name] = o.Status
	}
	return s
}

func (w *internalWorld) restore(s managementSnapshot) {
	t := w.t
	t.Helper()
	for name := range secretsOf(t, w.cp) {
		deleteSecrets(t, w.cp, name)
	}
	for _, secret := range s.secrets {
		putBack(t, w.cp, secret)
	}
	for _, o := range rotationsOf(t, w.cp) {
		status, there := s.objects[o.Name]
		if !there {
			if err := k8s.Delete(t.Context(), &o); err != nil {
				t.Fatal(err)
			}
			continue
		}
		o.Status = status
		if err := k8s.Status().Update(t.Context(), &o); err != nil {
			t.Fatal(err)
		}
	}
	cp := freshControlPlane(t, w.cp)
	cp.Status = s.status
	if err := k8s.Status().Update(t.Context(), cp); err != nil {
		t.Fatal(err)
	}
	w.named, w.members, w.api, w.copied = 0, make([]runningMember, len(w.members)), [2]runningAPIServer{}, nil
	w.follow()
	clear(w.refused)
}

func (w *internalWorld) lodiaRuns(passes int) {
	w.t.Helper()
	for p := range passes {
		w.pass(p)
		reportClusterCATaken(w.t, w.cp)
	}
}

func (w *internalWorld) newestCopiesGoBack(run func(script string)) {
	w.t.Helper()
	run(pageCommands(w.t, w.cp, "runbooks/ca-key.md", "Put a Secret back") + backSteps(w.t, w.cp)[1])
}

func backSteps(t *testing.T, cp *lodiav1alpha1.ControlPlane) []string {
	t.Helper()
	steps := pageBlocks(t, cp, "operate/ca-keys.md", "The management cluster itself", "sh")
	if len(steps) != 3 {
		t.Fatalf("the page has %d blocks, want Lodia stopped, the copies put back and Lodia started", len(steps))
	}
	return steps
}

func (w *internalWorld) yearlyRound(run func(script string)) {
	w.t.Helper()
	manifest := pageBlock(w.t, w.cp, "guides/rotate-yearly.md", "What a CronJob can do", "yaml")
	run("kubectl apply -f - <<'EOF'\n" + manifest + "EOF\n" +
		"kubectl -n " + w.cp.Namespace + " get configmap dev-yearly -o jsonpath='{.data.rotations\\.yaml}' | sed 's/\"system:[^\"]*\"/" + requesterName(w.t) + "/' | kubectl create -f -\n")
}

func TestThePageBringsTheNewestKeysBackWhateverLodiaHasBegun(t *testing.T) {
	enforceRotations(t)
	lodia := runningLodia(t)
	type step func(w *internalWorld, run func(script string))
	nothing := func(*internalWorld, func(string)) {}
	rotated := func(w *internalWorld, run func(string)) { w.rotatesEverything(run) }
	asked := func(w *internalWorld, run func(string)) { w.asksForEverything(run) }
	over := func(w *internalWorld, _ func(string)) { w.untilOver() }
	for _, c := range []struct {
		name                string
		passes              int
		before, since, then step
		refuses             []string
	}{
		{"nothing", 0, nothing, rotated, nothing, nil},
		{"waiting", 1, asked, over, nothing, nil},
		{"over", 0, asked, over, over, []string{extensionsApart}},
		{"yearly", 1, nothing, rotated, func(w *internalWorld, run func(string)) { w.yearlyRound(run) }, nil},
		{"renewal", 1, nothing, func(w *internalWorld, _ func(string)) {
			w.clock.SetTime(w.clock.Now().Add(41 * day))
			w.lodiaRuns(12)
		}, nothing, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := newInternalWorld(t, "yesterday-"+c.name, 3)
			_, run := shellFolder(t)
			c.before(w, run)
			yesterday := w.snapshot()
			c.since(w, run)
			run(dailyCopy(t, w.cp, "10s"))
			today, joined, node := w.holds(), certificatesIn(t, w.cp, "dev-ca-bundle", lodiav1alpha1.CACertKey), parseTLS(t, secretOf(t, w.cp, "dev-kubelet-signer")).Cert
			w.restore(yesterday)
			if containsCert(certificatesIn(t, w.cp, "dev-client-ca", lodiav1alpha1.CACertKey), node) {
				t.Fatal("with the keys of yesterday a node with a certificate of today is known, so this proves nothing")
			}

			c.then(w, run)
			w.lodiaRuns(c.passes)
			run(backSteps(t, w.cp)[0])
			if replicas := lodia(); replicas != 0 {
				t.Errorf("Lodia runs with %d replicas while the copies are put back", replicas)
			}
			w.newestCopiesGoBack(run)
			run(backSteps(t, w.cp)[2])
			if replicas := lodia(); replicas != 2 {
				t.Errorf("Lodia is started with %d replicas, and the chart has 2", replicas)
			}
			w.lodiaRuns(10)
			expectCertificatesReady(t, w.cp, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
			if !containsCert(certificatesIn(t, w.cp, "dev-client-ca", lodiav1alpha1.CACertKey), node) {
				t.Error("a node with a certificate of the newest signer is cut off")
			}
			if refused := refusedBy(t, w.cp, w.clock.Now(), joined...); len(refused) != 0 {
				t.Errorf("a machine that joined after the snapshot refuses %v", refused)
			}
			if now := w.holds(); now.signs != today.signs {
				t.Errorf("the ServiceAccount key %s signs, want the newest one, %s", now.signs, today.signs)
			}
			if keys := (encryptionRotation{&keyRotation{cp: w.cp}}).keys(t); !slices.Contains(keys, today.encrypts) {
				t.Errorf("the encryption key %s, which wrote the Secrets of today, is lost: the file has %v", today.encrypts, keys)
			}
			if c.name != "renewal" {
				w.expectNothingOf(yesterday.heldKeys, "dev-cakey-etcd", "dev-etcd-ca")
			}
			w.expectRefused(c.refuses...)
			clear(w.refused)
			w.look("at the end")
			w.expectRefused()
		})
	}
}

func TestTheStepsKeepWhatTheyReplace(t *testing.T) {
	t.Parallel()
	e := encryptionTenant(t, "yesterday-replaced")
	e.pass(t)
	w := &internalWorld{t: t, cp: e.cp}
	dir, run := shellFolder(t)
	run(dailyCopy(t, e.cp, "10s"))
	encryptWith(t, e.cp, encryptionkeys.AESCBC)
	e.pass(t)
	meanwhile := secretOf(t, e.cp, encryptionConfig).Data[lodiav1alpha1.EncryptionConfigKey]
	for range 2 {
		w.newestCopiesGoBack(run)
	}
	if bytes.Equal(secretOf(t, e.cp, encryptionConfig).Data[lodiav1alpha1.EncryptionConfigKey], meanwhile) {
		t.Fatal("the newest copy has not taken its place, so this proves nothing")
	}
	kept := false
	if err := filepath.WalkDir(dir, func(file string, d os.DirEntry, err error) error {
		if err != nil || d.Name() != encryptionConfig+".yaml" {
			return err
		}
		kept = kept || bytes.Equal(copiedSecret(t, file).Data[lodiav1alpha1.EncryptionConfigKey], meanwhile)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !kept {
		t.Error("the encryption key that wrote since the restore is in no file")
	}
}

func TestTheStepsNameEachSecretThatHasNoCopy(t *testing.T) {
	t.Parallel()
	cp := controlPlane(t, "yesterday-elsewhere")
	publishEndpoint(t, cp)
	reconcile(t, newReconciler(time.Hour), cp)
	dir, run := shellFolder(t)
	before := secretsOf(t, cp)
	run("{\n" + pageCommands(t, cp, "runbooks/ca-key.md", "Put a Secret back") + backSteps(t, cp)[1] + "} > said.txt\n")
	said, err := os.ReadFile(filepath.Join(dir, "said.txt"))
	if err != nil {
		t.Fatal(err)
	}
	for name := range copiedSecrets(t, cp) {
		if name != "dev-cakey-etcd" && !slices.Contains(strings.Split(string(said), "\n"), "no copy: "+name) {
			t.Errorf("in a folder without copies nothing tells that %s was not put back:\n%s", name, said)
		}
	}
	for name, s := range secretsOf(t, cp) {
		if s.ResourceVersion != before[name].ResourceVersion {
			t.Errorf("%s has been written", name)
		}
	}
}

func TestASnapshotYoungerThanTheCopiesNeedsNoStep(t *testing.T) {
	w := newInternalWorld(t, "yesterday-younger", 1)
	enforceRotations(t)
	_, run := shellFolder(t)
	run(dailyCopy(t, w.cp, "10s"))
	w.rotatesEverything(run)
	newest, trusted := w.snapshot(), certificatesIn(t, w.cp, "dev-ca-bundle", lodiav1alpha1.CACertKey)
	w.restore(newest)
	w.lodiaRuns(10)
	expectCertificatesReady(t, w.cp, metav1.ConditionTrue, lodiav1alpha1.ReasonIssued)
	for name, s := range copiedSecrets(t, w.cp) {
		if !bytes.Equal(s.Data[lodiav1alpha1.TLSPrivateKeyKey], newest.secrets[name].Data[lodiav1alpha1.TLSPrivateKeyKey]) {
			t.Errorf("%s has another key than in the snapshot", name)
		}
	}
	if now := w.holds(); now.signs != newest.signs || now.encrypts != newest.encrypts {
		t.Errorf("the keys %s and %s lead, want those of the snapshot, %s and %s", now.signs, now.encrypts, newest.signs, newest.encrypts)
	}
	if refused := refusedBy(t, w.cp, w.clock.Now(), trusted...); len(refused) != 0 {
		t.Errorf("a machine that joined before the snapshot refuses %v", refused)
	}
}

func TestACredentialRotatedTwiceSinceTheSnapshot(t *testing.T) {
	for _, c := range []struct {
		name    string
		deleted bool
	}{{"its older object deleted", true}, {"and nothing deleted", false}} {
		t.Run(c.name, func(t *testing.T) {
			w := newInternalWorld(t, fmt.Sprintf("yesterday-twice-%t", c.deleted), 1)
			_, run := shellFolder(t)
			older := newRotation(t, w.cp, "older", 0, ofSigner)
			yesterday := w.snapshot()
			w.untilOver()
			newRotation(t, w.cp, "newer", 0, ofSigner)
			w.untilOver()
			run(dailyCopy(t, w.cp, "10s"))
			newest := parseTLS(t, secretOf(t, w.cp, "dev-kubelet-signer")).Cert
			w.restore(yesterday)
			if c.deleted {
				if err := k8s.Delete(t.Context(), older); err != nil {
					t.Fatal(err)
				}
			}
			w.newestCopiesGoBack(run)
			w.lodiaRuns(5)
			if kept := containsCert(certificatesIn(t, w.cp, "dev-client-ca", lodiav1alpha1.CACertKey), newest); kept != c.deleted {
				t.Errorf("the nodes of the newest signer stay: %t, want %t", kept, c.deleted)
			}
		})
	}
}

func copiedSecrets(t *testing.T, cp *lodiav1alpha1.ControlPlane) map[string]*corev1.Secret {
	t.Helper()
	of := secretsOf(t, cp)
	maps.DeleteFunc(of, func(name string, _ *corev1.Secret) bool { return !slices.Contains(copiedNames, name) })
	return of
}

func copiedSecret(t *testing.T, file string) *corev1.Secret {
	t.Helper()
	content, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	s := &corev1.Secret{}
	if err := yaml.Unmarshal(content, s); err != nil {
		t.Fatal(err)
	}
	return s
}

func runningLodia(t *testing.T) (replicas func() int32) {
	t.Helper()
	labels := map[string]string{"app.kubernetes.io/name": "lodia"}
	lodia := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "lodia", Namespace: "lodia-system"}, Spec: appsv1.DeploymentSpec{
		Replicas: new(int32(2)), Selector: &metav1.LabelSelector{MatchLabels: labels},
		Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "lodia", Image: "lodia"}}}},
	}}
	for _, obj := range []client.Object{&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: lodia.Namespace}}, lodia} {
		if err := k8s.Create(t.Context(), obj); err != nil {
			t.Fatal(err)
		}
	}
	return func() int32 {
		t.Helper()
		if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(lodia), lodia); err != nil {
			t.Fatal(err)
		}
		return *lodia.Spec.Replicas
	}
}
