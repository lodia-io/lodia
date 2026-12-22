// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/auditcopy"
	"go.lodia.io/lodia/internal/auditpolicy"
	"go.lodia.io/lodia/internal/buildertest"
	"go.lodia.io/lodia/internal/testenv"
)

func withAudit(policy lodiav1alpha1.AuditPolicy) func(*lodiav1alpha1.ControlPlaneSpec) {
	return func(s *lodiav1alpha1.ControlPlaneSpec) {
		if s.APIServer == nil {
			s.APIServer = &lodiav1alpha1.APIServer{}
		}
		s.APIServer.Audit = lodiav1alpha1.Audit{Policy: policy}
	}
}

func policyOf(level lodiav1alpha1.AuditLevel, users ...string) lodiav1alpha1.AuditPolicy {
	return lodiav1alpha1.AuditPolicy{
		OmitStages: []lodiav1alpha1.AuditStage{"RequestReceived"},
		Rules: []lodiav1alpha1.AuditPolicyRule{
			{Level: level, Users: users, Resources: []lodiav1alpha1.AuditGroupResources{{Resources: []string{"configmaps"}}}},
			{Level: "None", NonResourceURLs: []string{"/healthz*", "/livez*", "/readyz*", "/metrics"}},
			{Level: "Metadata"},
		},
	}
}

func storedPolicy(t *testing.T, cp *lodiav1alpha1.ControlPlane) (*corev1.ConfigMap, error) {
	t.Helper()
	c := &corev1.ConfigMap{}
	err := k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: cp.Name + "-audit-policy"}, c)
	return c, err
}

func TestThePolicyIsWrittenWithItsRunesWhileTheAuthenticationConfigurationIsRefused(t *testing.T) {
	cp := running(t)
	taken := get(t, cp).Generation
	policy := policyOf("Request", "alice \u007f\u0080\u0085\u009f\ufffe\uffff")
	update(t, cp, func(s *lodiav1alpha1.ControlPlaneSpec) {
		withJWT(oidc("user.nope == 'x'"))(s)
		withAudit(policy)(s)
	})
	want, err := auditpolicy.File(policy)
	if err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		if err := expectAuthenticationInvalid(cp, taken, nopeRefusal); err != nil {
			return err
		}
		written, err := storedPolicy(t, cp)
		if err != nil {
			return err
		}
		if written.Data["audit-policy.json"] != string(want) {
			return fmt.Errorf("the policy's ConfigMap holds\n%s\nwant\n%s", written.Data["audit-policy.json"], want)
		}
		return nil
	})
	written, err := storedPolicy(t, cp)
	if err != nil {
		t.Fatal(err)
	}
	var read lodiav1alpha1.AuditPolicy
	if err := json.Unmarshal([]byte(written.Data["audit-policy.json"]), &read); err != nil || read.Rules[0].Users[0] != policy.Rules[0].Users[0] {
		t.Errorf("the policy reads back as %+v, %v", read.Rules[0], err)
	}
}

func TestThePolicyIsWrittenBesideAnAuthenticationConfigurationWithoutJWTAuthenticators(t *testing.T) {
	policy := policyOf("Metadata")
	want, err := auditpolicy.File(policy)
	if err != nil {
		t.Fatal(err)
	}
	stored := func(t *testing.T, ns string, owner *metav1.OwnerReference) {
		t.Helper()
		c := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: "dev-authentication-config", Namespace: ns, Labels: map[string]string{lodiav1alpha1.ControlPlaneLabel: "dev"}},
			Data:       map[string]string{"authentication-config.yaml": "not a configuration"},
		}
		if owner != nil {
			c.OwnerReferences = []metav1.OwnerReference{*owner}
		}
		if err := k8s.Create(t.Context(), c); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct {
		name  string
		store func(t *testing.T, cp *lodiav1alpha1.ControlPlane)
	}{
		{"none stored", func(*testing.T, *lodiav1alpha1.ControlPlane) {}},
		{"one no ControlPlane controls", func(t *testing.T, cp *lodiav1alpha1.ControlPlane) { stored(t, cp.Namespace, nil) }},
		{"this ControlPlane's, which kube-apiserver refuses", func(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
			stored(t, cp.Namespace, metav1.NewControllerRef(cp, lodiav1alpha1.GroupVersion.WithKind("ControlPlane")))
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp := controlPlane(t, loadBalancer(), func(s *lodiav1alpha1.ControlPlaneSpec) {
				withJWT(oidc("user.nope == 'x'"))(s)
				withAudit(policy)(s)
			})
			setIngress(t, cp, corev1.LoadBalancerIngress{IP: lbAddress})
			pause(t, cp)
			c.store(t, cp)
			inputsReady(t, cp)
			passOf(t, operatorAt(unpaused(), revision), cp)
			authn := &corev1.ConfigMap{}
			if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: cp.Namespace, Name: cp.Name + "-authentication-config"}, authn); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(authn.Data["authentication-config.yaml"], `"jwt":[]`) || !metav1.IsControlledBy(authn, get(t, cp)) {
				t.Errorf("the authentication configuration, controlled by %v, is\n%s", metav1.GetControllerOf(authn), authn.Data["authentication-config.yaml"])
			}
			written, err := storedPolicy(t, cp)
			if err != nil {
				t.Fatalf("the pass that wrote the authentication configuration without JWT authenticators left the policy out: %v", err)
			}
			if written.Data["audit-policy.json"] != string(want) {
				t.Errorf("the policy's ConfigMap holds\n%s\nwant\n%s", written.Data["audit-policy.json"], want)
			}
		})
	}
}

func TestAHeldPassCreatesTheAPIServerOnTheStoredPolicyWhichTheGrantRolls(t *testing.T) {
	for _, c := range []struct {
		name  string
		strip func(*corev1.ConfigMap)
	}{
		{"controlled by its ControlPlane", func(*corev1.ConfigMap) {}},
		{"without an owner", func(policy *corev1.ConfigMap) { policy.OwnerReferences = nil }},
	} {
		t.Run(c.name, func(t *testing.T) {
			cp := running(t, withAudit(policyOf("Metadata")))
			stored := hashes(t, cp)["kube-apiserver"]
			pause(t, cp)
			update(t, cp, withAudit(policyOf("RequestResponse")))
			policy := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: cp.Namespace, Name: cp.Name + "-audit-policy"}}
			byHand(t, policy, func() { c.strip(policy) })
			if err := k8s.Delete(t.Context(), deployment(t, cp, "kube-apiserver")); err != nil {
				t.Fatal(err)
			}
			held := operatorAt(unpaused(), next)
			passOf(t, held, cp)
			if created := hashes(t, cp)["kube-apiserver"]; created != stored {
				t.Errorf("the Deployment a held pass created hashes %s, want %s, the stored policy's, which its pods mount", created, stored)
			}
			written, err := storedPolicy(t, cp)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(written.Data["audit-policy.json"], `"level":"Metadata","resources"`) {
				t.Errorf("a held pass wrote the policy\n%s", written.Data["audit-policy.json"])
			}

			grant(t, cp)
			passOf(t, held, cp)
			if written, err = storedPolicy(t, cp); err != nil || !strings.Contains(written.Data["audit-policy.json"], `"level":"RequestResponse","resources"`) {
				t.Errorf("the grant's pass wrote the policy %v, %v", written.Data, err)
			}
			if granted := hashes(t, cp)["kube-apiserver"]; granted == stored {
				t.Errorf("the grant's write of the spec's policy leaves the restart hash at %s", granted)
			}
		})
	}
}

func TestThePolicyIsDeletedOnlyOnceEveryReplicaRunsWithoutIt(t *testing.T) {
	cp := running(t, withAudit(policyOf("Metadata")))
	if _, err := storedPolicy(t, cp); err != nil {
		t.Fatal(err)
	}
	update(t, cp, func(s *lodiav1alpha1.ControlPlaneSpec) { s.APIServer.Audit = lodiav1alpha1.Audit{} })
	testenv.Eventually(t, func() error {
		for _, v := range deployment(t, cp, "kube-apiserver").Spec.Template.Spec.Volumes {
			if v.Name == "audit-policy" {
				return errors.New("the API server's template still mounts the policy")
			}
		}
		return nil
	})
	reconcileNow(t, cp)
	if _, err := storedPolicy(t, cp); err != nil {
		t.Fatalf("the policy is gone before the rollout without it: %v", err)
	}
	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	testenv.Eventually(t, func() error {
		if _, err := storedPolicy(t, cp); !apierrors.IsNotFound(err) {
			return fmt.Errorf("the policy's ConfigMap after the rollout: %w", err)
		}
		return nil
	})
}

func TestThePolicyGoesInAPassThatSendsNoDeploymentOnceEveryReplicaRunsWithoutIt(t *testing.T) {
	cp := running(t, withAudit(policyOf("Metadata")))
	pause(t, cp)
	update(t, cp, func(s *lodiav1alpha1.ControlPlaneSpec) { s.APIServer.Audit = lodiav1alpha1.Audit{} })
	r := operatorAt(unpaused(), revision)
	passOf(t, r, cp)
	if _, err := storedPolicy(t, cp); err != nil {
		t.Fatalf("a pass deleted the policy while a replica runs with it: %v", err)
	}
	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	var writes testenv.Requests
	r.Client = writes.Writes(unpaused())
	buildertest.Drive(r)
	passOf(t, r, cp)
	if sent := objectsIn(writes.Take()); !slices.Equal(sent, []string{"delete ConfigMap dev-audit-policy"}) {
		t.Errorf("the pass once every replica runs without the policy sent %q, want its deletion alone", sent)
	}
}

func TestAHeldPassNeverDeletesThePolicyWhichAPassAfterTheGrantDeletes(t *testing.T) {
	cp := running(t, withAudit(policyOf("Metadata")))
	pause(t, cp)
	update(t, cp, func(s *lodiav1alpha1.ControlPlaneSpec) { s.APIServer.Audit = lodiav1alpha1.Audit{} })
	passOf(t, operatorAt(unpaused(), revision), cp)
	markAvailable(t, deployment(t, cp, "kube-apiserver"))

	operator := operatorAt(unpaused(), next)
	passOf(t, operator, cp)
	if _, err := storedPolicy(t, cp); err != nil {
		t.Fatalf("a held pass over a rollout without the policy deleted it: %v", err)
	}

	grant(t, cp)
	passOf(t, operator, cp)
	markAvailable(t, deployment(t, cp, "kube-apiserver"))
	passOf(t, operator, cp)
	if _, err := storedPolicy(t, cp); !apierrors.IsNotFound(err) {
		t.Errorf("the pass once the grant has rolled out without the policy left it: %v", err)
	}
}

func TestKubeAPIServerRecordsToTheRenderedFileWhatTheCopierCopies(t *testing.T) {
	policy := policyOf("RequestResponse")
	cp := running(t, withAudit(policy))
	written, err := storedPolicy(t, cp)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	policyFile, log := filepath.Join(dir, "audit-policy.json"), filepath.Join(dir, "audit.log")
	if err := os.WriteFile(policyFile, []byte(written.Data["audit-policy.json"]), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	copied := &syncBuffer{}
	done := make(chan error, 1)
	go func() { done <- auditcopy.New(log, filepath.Join(dir, "position.json"), copied).Run(ctx) }()

	env := &envtest.Environment{UseExistingCluster: new(false)}
	api := env.ControlPlane.GetAPIServer()
	stderr := &syncBuffer{}
	api.Err = stderr
	for _, arg := range deployment(t, cp, "kube-apiserver").Spec.Template.Spec.Containers[0].Command[1:] {
		name, value, _ := strings.Cut(strings.TrimPrefix(arg, "--"), "=")
		switch {
		case name == "audit-policy-file":
			value = policyFile
		case name == "audit-log-path":
			value = log
		case !strings.HasPrefix(name, "audit-"):
			continue
		}
		api.Configure().Set(name, value)
	}
	cfg, err := env.Start()
	running := true
	t.Cleanup(func() {
		if running {
			_ = env.Stop()
		}
	})
	if err != nil {
		t.Fatalf("kube-apiserver does not start with the rendered audit flags: %v\n%s", err, stderr.String())
	}
	tenant := kubernetes.NewForConfigOrDie(cfg)
	if _, err := tenant.CoreV1().ConfigMaps("default").Create(t.Context(), &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "small"}, Data: map[string]string{"k": "v"}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := tenant.CoreV1().ConfigMaps("default").Create(t.Context(), &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "large"}, Data: map[string]string{"k": strings.Repeat("x", 150<<10)}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	pad := strings.Repeat("p", 110<<10)
	if _, err := tenant.CoreV1().RESTClient().Get().AbsPath("/api/v1/namespaces/kube-public").Param("pad", pad).DoRaw(t.Context()); err != nil {
		t.Fatal(err)
	}

	events := map[string]map[string]any{}
	testenv.Eventually(t, func() error {
		raw, err := os.ReadFile(log)
		if err != nil {
			return err
		}
		scanner := bufio.NewScanner(strings.NewReader(string(raw)))
		scanner.Buffer(nil, 1<<20)
		for scanner.Scan() {
			var e map[string]any
			if err := json.Unmarshal(scanner.Bytes(), &e); err != nil {
				return err
			}
			if ref, ok := e["objectRef"].(map[string]any); ok && ref["resource"] == "configmaps" && e["verb"] == "create" {
				events[fmt.Sprint(ref["name"])] = e
			}
		}
		if events["small"] == nil || events["large"] == nil {
			return fmt.Errorf("the file holds the events of %v", events)
		}
		return nil
	})
	if small := events["small"]; small["level"] != "RequestResponse" || small["requestObject"] == nil || small["responseObject"] == nil {
		t.Errorf("the small ConfigMap's event is %v, want its bodies at RequestResponse", small)
	}
	if large := events["large"]; large["requestObject"] != nil || !strings.Contains(fmt.Sprint(large["annotations"]), "audit.k8s.io/truncated:true") {
		t.Errorf("the large ConfigMap's event keeps %d keys and the annotations %v, want it truncated", len(large), large["annotations"])
	}
	testenv.Eventually(t, func() error {
		if !strings.Contains(stderr.String(), "Error in audit plugin 'truncate' affecting 1 audit events") || !strings.Contains(stderr.String(), "AUDIT: id=") {
			return errors.New("kube-apiserver's stderr names no event dropped by the truncate plugin")
		}
		return nil
	})
	if counted := metric(t, cfg, "apiserver_audit_error_total"); !strings.Contains(counted, `apiserver_audit_error_total{plugin="truncate"} 1`) {
		t.Errorf("the audit errors are\n%s\nwant one of the truncate plugin", counted)
	}
	if strings.Contains(string(mustRead(t, log)), pad[:1024]) {
		t.Error("the file holds the event whose metadata passes the bound")
	}

	stopped := time.Now()
	running = false
	if err := env.Stop(); err != nil {
		t.Error(err)
	}
	stop()
	if err := <-done; err != nil {
		t.Fatalf("the copier ends with %v", err)
	}
	if got, want := copied.String(), string(mustRead(t, log)); got != want {
		t.Errorf("the copier wrote %d bytes in %s, want the file's %d bytes as they are", len(got), time.Since(stopped).Round(time.Millisecond), len(want))
	}
}

func mustRead(t *testing.T, path string) []byte {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func metric(t *testing.T, cfg *rest.Config, name string) string {
	t.Helper()
	body, err := kubernetes.NewForConfigOrDie(cfg).RESTClient().Get().AbsPath("/metrics").DoRaw(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var lines []string
	for line := range strings.Lines(string(body)) {
		if strings.HasPrefix(line, name) {
			lines = append(lines, strings.TrimSpace(line))
		}
	}
	return strings.Join(lines, "\n")
}
