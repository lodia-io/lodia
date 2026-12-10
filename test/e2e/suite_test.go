// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/distribution/reference"
	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/e2e-framework/klient/decoder"
	"sigs.k8s.io/e2e-framework/klient/k8s"
	"sigs.k8s.io/e2e-framework/pkg/env"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"
	"sigs.k8s.io/e2e-framework/third_party/helm"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

const (
	release           = "lodia"
	operatorNamespace = "lodia-system"
)

var (
	testenv  env.Environment
	root     = filepath.Join("..", "..")
	chart    = filepath.Join(root, "charts", "lodia")
	examples = filepath.Join(root, "docs", "api", "examples")
)

var beforeLodia []env.Func

func TestMain(m *testing.M) {
	path := os.Getenv("E2E_KUBECONFIG")
	if err := RequireNamedCluster(path); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	flag.Parse()
	testenv = dumping{env.NewWithConfig(envconf.NewWithKubeConfig(path))}
	testenv.Setup(armTimeoutDump)
	testenv.Setup(append(beforeLodia, installLodia)...)
	testenv.Finish(removeContainers)
	os.Exit(testenv.Run(m))
}

func armTimeoutDump(ctx context.Context, cfg *envconf.Config) (context.Context, error) {
	dumpBeforeTimeout(cfg, flag.Lookup("test.timeout").Value.(flag.Getter).Get().(time.Duration))
	return ctx, nil
}

func installLodia(ctx context.Context, cfg *envconf.Config) (context.Context, error) {
	start := time.Now()
	operator, err := build(ctx, cfg.KubeconfigFile(), "./cmd/lodia")
	if err != nil {
		return ctx, err
	}
	signer, err := build(ctx, cfg.KubeconfigFile(), "./cmd/lodia-signer")
	if err != nil {
		return ctx, err
	}
	tunnel, err := build(ctx, cfg.KubeconfigFile(), "./cmd/lodia-tunnel")
	if err != nil {
		return ctx, err
	}
	if out, err := exec.CommandContext(ctx, "helm", "dependency", "build", chart).CombinedOutput(); err != nil {
		return ctx, fmt.Errorf("build the chart's dependencies: %w\n%s", err, out)
	}
	err = helm.New(cfg.KubeconfigFile()).RunUpgrade(
		helm.WithName(release), helm.WithChart(chart), helm.WithNamespace(operatorNamespace), helm.WithContext(ctx),
		helm.WithArgs("--install", "--create-namespace", "--values", filepath.Join(root, "test", "e2e", "testdata", "values.yaml"),
			"--set", "image.repository="+operator.Name(), "--set", "image.tag="+operator.Tag(),
			"--set", "signerImage.repository="+signer.Name(), "--set", "signerImage.tag="+signer.Tag(),
			"--set", "tunnelImage.repository="+tunnel.Name(), "--set", "tunnelImage.tag="+tunnel.Tag(),
			"--set", "metrics.service.enabled=true"),
		helm.WithWait(), helm.WithTimeout("5m"))
	if err != nil {
		return ctx, fmt.Errorf("install the chart: %w", err)
	}
	fmt.Printf("the chart installed %s into %s with %s, %s, %s and etcd-druid, after %s\n", release, operatorNamespace, operator, signer, tunnel, time.Since(start).Round(time.Second))
	return ctx, nil
}

var buildVersion = sync.OnceValues(func() (string, error) {
	describe := exec.Command("git", "describe", "--tags", "--match", "v[0-9]*", "--always", "--dirty")
	describe.Dir = root
	out, err := describe.Output()
	if err != nil {
		return "", fmt.Errorf("name the build: %w", err)
	}
	return strings.TrimSpace(string(out)), nil
})

func build(ctx context.Context, kubeconfig, command string) (reference.NamedTagged, error) {
	version, err := buildVersion()
	if err != nil {
		return nil, err
	}
	return buildAs(ctx, kubeconfig, root, command, version)
}

func buildAs(ctx context.Context, kubeconfig, dir, command, version string, tags ...string) (reference.NamedTagged, error) {
	cluster, err := kindCluster(kubeconfig)
	if err != nil {
		return nil, err
	}
	args := []string{"run", "github.com/google/ko@v0.19.1", "build", "--base-import-paths", "--platform=linux/" + goruntime.GOARCH}
	if len(tags) > 0 {
		args = append(args, "--tags="+strings.Join(tags, ","))
	}
	ko := exec.CommandContext(ctx, "go", append(args, command)...)
	ko.Dir = dir
	ko.Env = koEnvironment(cluster, version)
	ko.WaitDelay = 5 * time.Second
	var stderr bytes.Buffer
	ko.Stderr = &stderr
	out, err := ko.Output()
	if err != nil {
		return nil, fmt.Errorf("build %s into kind: %w\n%s", command, err, stderr.String())
	}
	named, err := reference.ParseNamed(strings.TrimSpace(string(out)))
	if err != nil {
		return nil, err
	}
	tagged, ok := named.(reference.NamedTagged)
	if !ok {
		return nil, fmt.Errorf("ko named %s without a tag", named)
	}
	return tagged, nil
}

func newClient(t *testing.T, cfg *envconf.Config) client.WithWatch {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{clientgoscheme.AddToScheme, lodiav1alpha1.AddToScheme, druidv1alpha1.AddToScheme, gatewayv1.Install} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	k8s, err := client.NewWithWatch(cfg.Client().RESTConfig(), client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	return k8s
}

func TestExamplesOnAKindCluster(t *testing.T) {
	f := features.New("the documented examples").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			for _, name := range []string{"team-a", "team-b"} {
				ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}
				if err := cfg.Client().Resources().Create(ctx, ns); err != nil && !apierrors.IsAlreadyExists(err) {
					t.Fatal(err)
				}
			}
			return ctx
		}).
		Assess("every example is accepted by the installed CRDs", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			rotationPolicyInForce(ctx, t, newClient(t, cfg))
			review, err := kubernetes.NewForConfigOrDie(cfg.Client().RESTConfig()).AuthenticationV1().SelfSubjectReviews().Create(ctx, &authenticationv1.SelfSubjectReview{}, metav1.CreateOptions{})
			if err != nil {
				t.Fatal(err)
			}
			requestedBy := decoder.MutateOption(func(obj k8s.Object) error {
				if obj.GetObjectKind().GroupVersionKind().Kind != "CredentialRotation" {
					return nil
				}
				return unstructured.SetNestedField(obj.(*unstructured.Unstructured).Object, review.Status.UserInfo.Username, "spec", "requestedBy")
			})
			if err := decoder.DecodeEachFile(ctx, os.DirFS(examples), "*.yaml", decoder.CreateHandler(cfg.Client().Resources()), requestedBy); err != nil {
				t.Fatal(err)
			}
			return ctx
		}).
		Assess("PKI starts the example's rotation of its ControlPlane's client CA", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			rotation := &lodiav1alpha1.CredentialRotation{}
			if err := decoder.DecodeFile(os.DirFS(examples), "credentialrotation.yaml", rotation); err != nil {
				t.Fatal(err)
			}
			cl := newClient(t, cfg)
			until(ctx, t, 2*time.Minute, "CredentialRotation "+rotation.Name+" reads Preparing", func(ctx context.Context) error {
				if err := cl.Get(ctx, client.ObjectKeyFromObject(rotation), rotation); err != nil {
					return err
				}
				if c := meta.FindStatusCondition(rotation.Status.Conditions, lodiav1alpha1.ConditionReady); c == nil || c.Reason != lodiav1alpha1.ReasonPreparing {
					return fmt.Errorf("Ready is %+v", c)
				}
				return nil
			})
			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			cl := newClient(t, cfg)
			deleteIgnoreNotFound := decoder.DeleteIgnoreNotFound(cfg.Client().Resources())
			deleteExample := func(ctx context.Context, obj k8s.Object) error {
				if obj.GetObjectKind().GroupVersionKind().Kind == "ControlPlane" {
					return client.IgnoreNotFound(deleteControlPlane(ctx, cl, client.ObjectKeyFromObject(obj)))
				}
				return deleteIgnoreNotFound(ctx, obj)
			}
			if err := decoder.DecodeEachFile(ctx, os.DirFS(examples), "*.yaml", deleteExample); err != nil {
				t.Fatal(err)
			}
			return ctx
		}).
		Feature()
	testenv.Test(t, f)
}

func rotationPolicyInForce(ctx context.Context, t *testing.T, k8s client.Client) {
	t.Helper()
	until(ctx, t, time.Minute, "the policy "+lodiav1alpha1.CredentialRotationPolicy+" and its binding are older than PKI's grace of "+policyGrace.String(), func(ctx context.Context) error {
		for _, obj := range []client.Object{&admissionregistrationv1.ValidatingAdmissionPolicy{}, &admissionregistrationv1.ValidatingAdmissionPolicyBinding{}} {
			if err := k8s.Get(ctx, client.ObjectKey{Name: lodiav1alpha1.CredentialRotationPolicy}, obj); err != nil {
				return err
			}
			if wait := time.Until(obj.GetCreationTimestamp().Add(policyGrace + time.Second)); wait > 0 {
				return fmt.Errorf("%T %s passes the grace in %s", obj, obj.GetName(), wait.Round(time.Millisecond))
			}
		}
		return nil
	})
}
