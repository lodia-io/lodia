// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	certutil "k8s.io/client-go/util/cert"
	"k8s.io/client-go/util/keyutil"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/e2e-framework/pkg/envconf"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

const policyGrace = 10 * time.Second

func kubeconfigRequest(t *testing.T, key client.ObjectKey, user string, access lodiav1alpha1.KubeconfigAccess) (*lodiav1alpha1.KubeconfigRequest, *ecdsa.PrivateKey) {
	t.Helper()
	privateKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	csr, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{Subject: pkix.Name{CommonName: "e2e"}}, privateKey)
	if err != nil {
		t.Fatal(err)
	}
	return &lodiav1alpha1.KubeconfigRequest{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "e2e-", Namespace: key.Namespace},
		Spec: lodiav1alpha1.KubeconfigRequestSpec{
			ControlPlaneRef: lodiav1alpha1.LocalReference{Name: key.Name},
			Username:        user,
			Access:          access,
			Request:         pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: csr}),
		},
	}, privateKey
}

func issuedKubeconfig(ctx context.Context, t *testing.T, requester client.Client, kr *lodiav1alpha1.KubeconfigRequest, privateKey *ecdsa.PrivateKey) *clientcmdapi.Config {
	t.Helper()
	until(ctx, t, time.Minute, "KubeconfigRequest "+kr.Name+" is Ready", func(ctx context.Context) error {
		if err := requester.Get(ctx, client.ObjectKeyFromObject(kr), kr); err != nil {
			return err
		}
		if c := meta.FindStatusCondition(kr.Status.Conditions, lodiav1alpha1.ConditionReady); c == nil || c.Status != metav1.ConditionTrue {
			return fmt.Errorf("Ready is %+v", c)
		}
		return nil
	})
	kubeconfig, err := clientcmd.Load(kr.Status.Kubeconfig)
	if err != nil {
		t.Fatal(err)
	}
	user := kubeconfig.AuthInfos[kubeconfig.Contexts[kubeconfig.CurrentContext].AuthInfo]
	if user.ClientKeyData != nil {
		t.Fatal("the kubeconfig holds a key")
	}
	if user.ClientKeyData, err = keyutil.MarshalPrivateKeyToPEM(privateKey); err != nil {
		t.Fatal(err)
	}
	return kubeconfig
}

func requestKubeconfig(ctx context.Context, t *testing.T, k8s client.Client, key client.ObjectKey) *clientcmdapi.Config {
	t.Helper()
	kr, privateKey := kubeconfigRequest(t, key, whoAmI(ctx, t, k8s), lodiav1alpha1.KubeconfigAccessClusterAdmin)
	kr.Spec.ExpirationSeconds = 86400
	create(ctx, t, k8s, kr)
	kubeconfig := issuedKubeconfig(ctx, t, k8s, kr, privateKey)
	if err := k8s.Delete(ctx, kr); err != nil {
		t.Fatal(err)
	}
	t.Logf("KubeconfigRequest %s/%s gives a kubeconfig of the tenant %s", kr.Namespace, kr.Name, key.Name)
	return kubeconfig
}

func whoAmI(ctx context.Context, t *testing.T, k8s client.Client) string {
	t.Helper()
	review := &authenticationv1.SelfSubjectReview{}
	create(ctx, t, k8s, review)
	return review.Status.UserInfo.Username
}

func lodiactlGivesAKubeconfig(ctx context.Context, t *testing.T, cfg *envconf.Config, k8s client.Client, key client.ObjectKey, node string) {
	t.Helper()
	defer func() {
		if err := k8s.DeleteAllOf(context.Background(), &lodiav1alpha1.KubeconfigRequest{}, client.InNamespace(key.Namespace)); err != nil {
			t.Error(err)
		}
	}()
	kubeconfig, err := filepath.Abs(cfg.KubeconfigFile())
	if err != nil {
		t.Fatal(err)
	}
	lodiactl := exec.CommandContext(ctx, "go", "run", "./cmd/lodiactl", "kubeconfig", key.Name, "-n", key.Namespace, "--access", "ClusterAdmin", "--kubeconfig", kubeconfig)
	lodiactl.Dir = root
	var stderr bytes.Buffer
	lodiactl.Stderr = &stderr
	out, err := lodiactl.Output()
	if err != nil {
		t.Fatalf("lodiactl: %v\n%s", err, stderr.String())
	}
	given, err := clientcmd.Load(out)
	if err != nil {
		t.Fatal(err)
	}
	if err := connect(t, given).client.Get(ctx, client.ObjectKey{Name: node}, &corev1.Node{}); err != nil {
		t.Errorf("the kubeconfig of lodiactl does not read the node %s: %v", node, err)
	}
}

func requestKubeconfigs(ctx context.Context, t *testing.T, cfg *envconf.Config, k8s client.Client, key client.ObjectKey, node string) {
	t.Helper()
	const name = "requester"
	username := "system:serviceaccount:" + key.Namespace + ":" + name
	subject := []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Namespace: key.Namespace, Name: name}}
	objects := []client.Object{
		&corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: key.Namespace}},
		&rbacv1.Role{
			ObjectMeta: metav1.ObjectMeta{Name: "kubeconfig-requester", Namespace: key.Namespace},
			Rules:      []rbacv1.PolicyRule{{APIGroups: []string{lodiav1alpha1.GroupVersion.Group}, Resources: []string{"kubeconfigrequests"}, Verbs: []string{"create", "get"}}},
		},
		&rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: "kubeconfig-requester", Namespace: key.Namespace},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: "kubeconfig-requester"},
			Subjects:   subject,
		},
	}
	admin := []client.Object{
		&rbacv1.Role{
			ObjectMeta: metav1.ObjectMeta{Name: key.Name + "-admins", Namespace: key.Namespace},
			Rules:      []rbacv1.PolicyRule{{APIGroups: []string{lodiav1alpha1.GroupVersion.Group}, Resources: []string{"controlplanes/adminkubeconfig"}, ResourceNames: []string{key.Name}, Verbs: []string{"create"}}},
		},
		&rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: key.Name + "-admins", Namespace: key.Namespace},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: key.Name + "-admins"},
			Subjects:   subject,
		},
	}
	viewer := []client.Object{
		&rbacv1.Role{
			ObjectMeta: metav1.ObjectMeta{Name: key.Name + "-viewers", Namespace: key.Namespace},
			Rules:      []rbacv1.PolicyRule{{APIGroups: []string{lodiav1alpha1.GroupVersion.Group}, Resources: []string{"controlplanes/viewerkubeconfig"}, ResourceNames: []string{key.Name}, Verbs: []string{"create"}}},
		},
		&rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: key.Name + "-viewers", Namespace: key.Namespace},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: key.Name + "-viewers"},
			Subjects:   subject,
		},
	}
	users := []client.Object{
		&rbacv1.Role{
			ObjectMeta: metav1.ObjectMeta{Name: key.Name + "-users", Namespace: key.Namespace},
			Rules:      []rbacv1.PolicyRule{{APIGroups: []string{lodiav1alpha1.GroupVersion.Group}, Resources: []string{"controlplanes/userkubeconfig"}, ResourceNames: []string{key.Name}, Verbs: []string{"create"}}},
		},
		&rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: key.Name + "-users", Namespace: key.Namespace},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: key.Name + "-users"},
			Subjects:   subject,
		},
	}
	var requests []client.Object
	defer func() {
		for _, obj := range slices.Concat(requests, objects, admin, viewer, users) {
			if err := client.IgnoreNotFound(k8s.Delete(context.Background(), obj)); err != nil {
				t.Error(err)
			}
		}
	}()
	for _, obj := range objects {
		create(ctx, t, k8s, obj)
	}
	token := &authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{ExpirationSeconds: new(int64(3600))}}
	if err := k8s.SubResource("token").Create(ctx, objects[0], token); err != nil {
		t.Fatal(err)
	}
	asRequester := rest.AnonymousClientConfig(cfg.Client().RESTConfig())
	asRequester.BearerToken = token.Status.Token
	requester, err := client.New(asRequester, client.Options{Scheme: k8s.Scheme()})
	if err != nil {
		t.Fatal(err)
	}

	ask := func(user string, access lodiav1alpha1.KubeconfigAccess) (*lodiav1alpha1.KubeconfigRequest, *ecdsa.PrivateKey, error) {
		kr, privateKey := kubeconfigRequest(t, key, user, access)
		err := requester.Create(ctx, kr)
		if err == nil {
			requests = append(requests, kr)
		}
		return kr, privateKey, err
	}
	refused := func(err error, want string) error {
		if err == nil {
			return errors.New("admitted")
		}
		if !apierrors.IsForbidden(err) || !strings.Contains(err.Error(), want) {
			return fmt.Errorf("refused with %w, want %q", err, want)
		}
		return nil
	}
	answered := func(kr *lodiav1alpha1.KubeconfigRequest, privateKey *ecdsa.PrivateKey) (client.Client, *rest.Config, authenticationv1.UserInfo) {
		t.Helper()
		kubeconfig := issuedKubeconfig(ctx, t, requester, kr, privateKey)
		tenantCfg, err := clientcmd.NewNonInteractiveClientConfig(*kubeconfig, kubeconfig.CurrentContext, nil, nil).ClientConfig()
		if err != nil {
			t.Fatal(err)
		}
		tenant, err := client.New(tenantCfg, client.Options{})
		if err != nil {
			t.Fatal(err)
		}
		review := &authenticationv1.SelfSubjectReview{}
		if err := tenant.Create(ctx, review); err != nil {
			t.Fatal(err)
		}
		certificates, err := certutil.ParseCertsPEM(tenantCfg.CertData)
		if err != nil {
			t.Fatal(err)
		}
		fingerprint := sha256.Sum256(certificates[0].Raw)
		if id := review.Status.UserInfo.Extra["authentication.kubernetes.io/credential-id"]; !slices.Equal(id, []string{"X509SHA256=" + hex.EncodeToString(fingerprint[:])}) {
			t.Errorf("the tenant names the credential %v, want its certificate's fingerprint", id)
		}
		return tenant, tenantCfg, review.Status.UserInfo
	}

	var kr *lodiav1alpha1.KubeconfigRequest
	var privateKey *ecdsa.PrivateKey
	until(ctx, t, time.Minute, username+" asks for a kubeconfig for itself", func(context.Context) error {
		kr, privateKey, err = ask(username, "")
		return err
	})
	someoneElse := "system:serviceaccount:" + key.Namespace + ":someone-else"
	_, _, err = ask(someoneElse, "")
	if err := refused(err, "spec.username must be the requester, "+username+", who may not create controlplanes/userkubeconfig for "+key.Name); err != nil {
		t.Errorf("a request naming another user without the permission: %v", err)
	}
	_, _, err = ask(username, "ClusterAdmin")
	if err := refused(err, username+" may not create controlplanes/adminkubeconfig for "+key.Name); err != nil {
		t.Errorf("a ClusterAdmin request without the permission: %v", err)
	}
	_, _, err = ask(username, "View")
	if err := refused(err, username+" may not create controlplanes/viewerkubeconfig for "+key.Name); err != nil {
		t.Errorf("a View request without the permission: %v", err)
	}
	tenant, _, user := answered(kr, privateKey)
	if user.Username != "lodia:user:"+username || slices.Contains(user.Groups, "lodia:cluster-admins") {
		t.Errorf("the kubeconfig authenticates as %s in %v, want lodia:user:%s outside lodia:cluster-admins", user.Username, user.Groups, username)
	}
	if err := tenant.List(ctx, &corev1.NodeList{}); !apierrors.IsForbidden(err) {
		t.Errorf("the kubeconfig without ClusterAdmin lists nodes: %v", err)
	}

	for _, obj := range admin {
		create(ctx, t, k8s, obj)
	}
	until(ctx, t, time.Minute, username+" asks for a ClusterAdmin kubeconfig", func(context.Context) error {
		kr, privateKey, err = ask(username, "ClusterAdmin")
		return err
	})
	tenant, _, user = answered(kr, privateKey)
	if user.Username != "lodia:user:"+username || !slices.Contains(user.Groups, "lodia:cluster-admins") {
		t.Errorf("the ClusterAdmin kubeconfig authenticates as %s in %v, want lodia:user:%s in lodia:cluster-admins", user.Username, user.Groups, username)
	}
	nodes := &corev1.NodeList{}
	if err := tenant.List(ctx, nodes); err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(nodes.Items, func(n corev1.Node) bool { return n.Name == node }) {
		t.Errorf("the ClusterAdmin kubeconfig lists %d nodes, without %s", len(nodes.Items), node)
	}

	for _, obj := range viewer {
		create(ctx, t, k8s, obj)
	}
	until(ctx, t, time.Minute, username+" asks for a View kubeconfig", func(context.Context) error {
		kr, privateKey, err = ask(username, "View")
		return err
	})
	tenant, tenantCfg, user := answered(kr, privateKey)
	if user.Username != "lodia:viewer:"+username || !slices.Contains(user.Groups, lodiav1alpha1.KubeconfigViewersGroup) || slices.Contains(user.Groups, "lodia:cluster-admins") {
		t.Errorf("the View kubeconfig authenticates as %s in %v, want lodia:viewer:%s in %s and outside lodia:cluster-admins", user.Username, user.Groups, username, lodiav1alpha1.KubeconfigViewersGroup)
	}
	pods := &corev1.PodList{}
	if err := tenant.List(ctx, pods); err != nil {
		t.Fatalf("the View kubeconfig lists no pods: %v", err)
	}
	if len(pods.Items) == 0 {
		t.Fatal("the View kubeconfig lists no pod in any namespace")
	}
	nodes = &corev1.NodeList{}
	if err := tenant.List(ctx, nodes); err != nil {
		t.Fatalf("the View kubeconfig lists no nodes: %v", err)
	}
	if !slices.ContainsFunc(nodes.Items, func(n corev1.Node) bool { return n.Name == node }) {
		t.Errorf("the View kubeconfig lists %d nodes, without %s", len(nodes.Items), node)
	}
	if err := tenant.List(ctx, &corev1.SecretList{}); !apierrors.IsForbidden(err) {
		t.Errorf("the View kubeconfig lists Secrets: %v", err)
	}
	execute := kubernetes.NewForConfigOrDie(tenantCfg).CoreV1().RESTClient().Post().Resource("pods").Namespace(pods.Items[0].Namespace).Name(pods.Items[0].Name).SubResource("exec").
		VersionedParams(&corev1.PodExecOptions{Command: []string{"true"}, Stdout: true}, scheme.ParameterCodec)
	if err := execute.Do(ctx).Error(); !apierrors.IsForbidden(err) {
		t.Errorf("the View kubeconfig's exec in pod %s/%s: %v, want Forbidden", pods.Items[0].Namespace, pods.Items[0].Name, err)
	}

	for _, obj := range users {
		create(ctx, t, k8s, obj)
	}
	until(ctx, t, time.Minute, username+" asks for a kubeconfig in another user's name", func(context.Context) error {
		kr, privateKey, err = ask(someoneElse, "")
		return err
	})
	_, _, user = answered(kr, privateKey)
	if user.Username != "lodia:user:"+someoneElse || slices.Contains(user.Groups, "lodia:cluster-admins") || slices.Contains(user.Groups, lodiav1alpha1.KubeconfigViewersGroup) {
		t.Errorf("the kubeconfig in another user's name authenticates as %s in %v, want lodia:user:%s in neither of Lodia's groups", user.Username, user.Groups, someoneElse)
	}

	rendered := &admissionregistrationv1.ValidatingAdmissionPolicyBinding{}
	if err := k8s.Get(ctx, client.ObjectKey{Name: lodiav1alpha1.KubeconfigRequestPolicy}, rendered); err != nil {
		t.Fatal(err)
	}
	restore := func(ctx context.Context) error {
		binding := &admissionregistrationv1.ValidatingAdmissionPolicyBinding{
			TypeMeta:   metav1.TypeMeta{APIVersion: admissionregistrationv1.SchemeGroupVersion.String(), Kind: "ValidatingAdmissionPolicyBinding"},
			ObjectMeta: metav1.ObjectMeta{Name: rendered.Name, Labels: rendered.Labels, Annotations: rendered.Annotations},
			Spec:       rendered.Spec,
		}
		manager := rendered.ManagedFields[0]
		if manager.Operation != metav1.ManagedFieldsOperationApply {
			return client.IgnoreAlreadyExists(k8s.Create(ctx, binding, client.FieldOwner(manager.Manager)))
		}
		content, err := runtime.DefaultUnstructuredConverter.ToUnstructured(binding)
		if err != nil {
			return err
		}
		return k8s.Apply(ctx, client.ApplyConfigurationFromUnstructured(&unstructured.Unstructured{Object: content}), client.FieldOwner(manager.Manager))
	}
	defer func() {
		if err := restore(context.Background()); err != nil {
			t.Error(err)
		}
	}()
	if err := k8s.Delete(ctx, rendered); err != nil {
		t.Fatal(err)
	}
	until(ctx, t, time.Minute, "the chart's binding is gone", func(ctx context.Context) error {
		err := k8s.Get(ctx, client.ObjectKeyFromObject(rendered), &admissionregistrationv1.ValidatingAdmissionPolicyBinding{})
		if err == nil {
			return errors.New("the binding is still there")
		}
		return client.IgnoreNotFound(err)
	})
	if err := restore(ctx); err != nil {
		t.Fatal(err)
	}
	binding := &admissionregistrationv1.ValidatingAdmissionPolicyBinding{}
	if err := k8s.Get(ctx, client.ObjectKeyFromObject(rendered), binding); err != nil {
		t.Fatal(err)
	}
	graceEnds := binding.CreationTimestamp.Add(policyGrace)
	early, _, err := ask(username, "")
	if err != nil {
		t.Fatal(err)
	}
	if !early.CreationTimestamp.Time.Before(graceEnds) {
		t.Fatalf("KubeconfigRequest %s was created %s after the binding, not within the grace of %s", early.Name, early.CreationTimestamp.Sub(binding.CreationTimestamp.Time), policyGrace)
	}
	until(ctx, t, time.Minute, "KubeconfigRequest "+early.Name+", created within the grace, is not answered", func(ctx context.Context) error {
		if err := requester.Get(ctx, client.ObjectKeyFromObject(early), early); err != nil {
			return err
		}
		if c := meta.FindStatusCondition(early.Status.Conditions, lodiav1alpha1.ConditionReady); c == nil || c.Reason != lodiav1alpha1.ReasonPolicyNotEnforced || !strings.Contains(c.Message, "after its binding") {
			return fmt.Errorf("Ready is %+v", c)
		}
		return nil
	})
	if early.Status.Kubeconfig != nil {
		t.Error("a request created within the grace holds a kubeconfig")
	}
	until(ctx, t, time.Minute, "a KubeconfigRequest is created at or after the end of the grace", func(context.Context) error {
		if wait := time.Until(graceEnds); wait > 0 {
			return fmt.Errorf("the grace ends in %s by the test's clock", wait.Round(time.Millisecond))
		}
		if kr, privateKey, err = ask(username, ""); err != nil {
			return err
		}
		if kr.CreationTimestamp.Time.Before(graceEnds) {
			return fmt.Errorf("KubeconfigRequest %s was created %s after the binding", kr.Name, kr.CreationTimestamp.Sub(binding.CreationTimestamp.Time))
		}
		return nil
	})
	t.Logf("KubeconfigRequests %s and %s were created %s and %s after the binding, whose grace is %s", early.Name, kr.Name,
		early.CreationTimestamp.Sub(binding.CreationTimestamp.Time), kr.CreationTimestamp.Sub(binding.CreationTimestamp.Time), policyGrace)
	answered(kr, privateKey)
}
