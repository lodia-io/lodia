// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Command lodiactl gives a person a kubeconfig of a hosted cluster (docs/decisions/short-lived-kubeconfigs.md).
package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/spf13/pflag"
	authenticationv1 "k8s.io/api/authentication/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	_ "k8s.io/client-go/plugin/pkg/client/auth" // kubectl has it, too, and a kubeconfig that works there works here
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/certs"
)

const usage = `Print a kubeconfig of a hosted cluster that expires, with a key that nobody else has.

Usage: lodiactl kubeconfig <controlplane> [flags] > <file>

Flags:
`

func main() {
	err := run(context.Background(), os.Args[1:], os.Stdout, os.Stderr)
	if err != nil && !errors.Is(err, pflag.ErrHelp) {
		_, _ = fmt.Fprintln(os.Stderr, "lodiactl:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	a, err := parse(args, stderr)
	if err != nil {
		return err
	}
	scheme := runtime.NewScheme()
	if err := errors.Join(lodiav1alpha1.AddToScheme(scheme), authenticationv1.AddToScheme(scheme)); err != nil {
		return err
	}
	c, err := client.New(a.management, client.Options{Scheme: scheme})
	if err != nil {
		return err
	}
	kubeconfig, err := request(ctx, c, a.controlPlane, a.access, a.duration)
	if err != nil {
		return err
	}
	_, err = stdout.Write(kubeconfig)
	return err
}

type arguments struct {
	management   *rest.Config
	controlPlane client.ObjectKey
	access       lodiav1alpha1.KubeconfigAccess
	duration     time.Duration
}

func parse(args []string, stderr io.Writer) (arguments, error) {
	flags := pflag.NewFlagSet("lodiactl", pflag.ContinueOnError)
	flags.Usage = func() { _, _ = fmt.Fprint(stderr, usage, flags.FlagUsages()) }
	rules, overrides := clientcmd.NewDefaultClientConfigLoadingRules(), &clientcmd.ConfigOverrides{}
	flags.StringVar(&rules.ExplicitPath, "kubeconfig", "", "kubeconfig of the management cluster, found as kubectl finds it unless set")
	flags.StringVar(&overrides.CurrentContext, "context", "", "context of the management cluster, the current one unless set")
	flags.StringVarP(&overrides.Context.Namespace, "namespace", "n", "", "namespace of the ControlPlane, the context's unless set")
	access := flags.String("access", "", "ClusterAdmin or View; unless set, what the cluster's own RBAC gives you")
	duration := flags.Duration("duration", 0, "lifetime from 10m to 24h, an hour unless set")
	if err := flags.Parse(args); err != nil {
		return arguments{}, err
	}
	if flags.NArg() != 2 || flags.Arg(0) != "kubeconfig" {
		return arguments{}, errors.New("want kubeconfig and the name of one ControlPlane; see lodiactl --help")
	}

	config := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, overrides)
	namespace, _, err := config.Namespace()
	if err != nil {
		return arguments{}, err
	}
	management, err := config.ClientConfig()
	if err != nil {
		return arguments{}, err
	}
	management.WarningHandler = rest.NewWarningWriter(stderr, rest.WarningWriterOptions{})
	return arguments{management, client.ObjectKey{Namespace: namespace, Name: flags.Arg(1)}, lodiav1alpha1.KubeconfigAccess(*access), *duration}, nil
}

func request(ctx context.Context, c client.Client, controlPlane client.ObjectKey, access lodiav1alpha1.KubeconfigAccess, duration time.Duration) ([]byte, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	csr, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{}, key)
	if err != nil {
		return nil, err
	}
	requester := &authenticationv1.SelfSubjectReview{}
	if err := c.Create(ctx, requester); err != nil {
		return nil, fmt.Errorf("ask the management cluster who you are: %w", err)
	}
	kr := &lodiav1alpha1.KubeconfigRequest{
		ObjectMeta: metav1.ObjectMeta{Namespace: controlPlane.Namespace, GenerateName: controlPlane.Name + "-"},
		Spec: lodiav1alpha1.KubeconfigRequestSpec{
			ControlPlaneRef:   lodiav1alpha1.LocalReference{Name: controlPlane.Name},
			Username:          requester.Status.UserInfo.Username,
			Access:            access,
			Request:           pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: csr}),
			ExpirationSeconds: int64(duration.Seconds()),
		},
	}
	if err := c.Create(ctx, kr); err != nil {
		return nil, err
	}
	if err := answered(ctx, c, kr); err != nil {
		return nil, fmt.Errorf("KubeconfigRequest %s in namespace %s: %w", kr.Name, kr.Namespace, err)
	}

	kubeconfig, err := clientcmd.Load(kr.Status.Kubeconfig)
	if err != nil {
		return nil, err
	}
	keyPEM, err := certs.KeyPEM(key)
	if err != nil {
		return nil, err
	}
	for _, user := range kubeconfig.AuthInfos {
		user.ClientKeyData = keyPEM
	}
	return clientcmd.Write(*kubeconfig)
}

func answered(ctx context.Context, c client.Client, kr *lodiav1alpha1.KubeconfigRequest) error {
	const silence = "no answer, so Lodia may be down"
	key, why := client.ObjectKeyFromObject(kr), silence
	err := wait.PollUntilContextTimeout(ctx, 500*time.Millisecond, time.Minute, true, func(ctx context.Context) (bool, error) {
		if err := c.Get(ctx, key, kr); apierrors.IsForbidden(err) || apierrors.IsNotFound(err) {
			return false, err
		} else if err != nil {
			// A read past the deadline fails of itself, at times before ctx.Err() says so.
			if deadline, _ := ctx.Deadline(); time.Now().Before(deadline) {
				why = err.Error()
			}
			return false, nil
		}
		ready := meta.FindStatusCondition(kr.Status.Conditions, lodiav1alpha1.ConditionReady)
		if ready == nil {
			why = silence
			return false, nil
		}
		why = ready.Message
		switch ready.Reason {
		case lodiav1alpha1.ReasonPolicyNotEnforced, lodiav1alpha1.ReasonControlPlaneNotFound:
			return false, errors.New(why)
		}
		return ready.Status == metav1.ConditionTrue, nil
	})
	if wait.Interrupted(err) {
		return fmt.Errorf("not answered in a minute: %s", why)
	}
	return err
}
