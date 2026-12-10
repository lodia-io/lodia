// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build e2e && rotation

package e2e

import (
	"bytes"
	"context"
	"crypto/x509"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/distribution/reference"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/remotecommand"
	certutil "k8s.io/client-go/util/cert"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

const (
	rotationTenant = "team-rotation"
	rotationClass  = "e2e-rotation"
	tokenLoop      = apiLoop + "-token"
	webStarted     = "Started HTTP server on port 8080"
)

type streamEnd struct {
	at  time.Time
	err error
}

type opened struct {
	once sync.Once
	open chan struct{}
}

func (o *opened) Write(p []byte) (int, error) {
	o.once.Do(func() { close(o.open) })
	return len(p), nil
}

func TestClientCARotation(t *testing.T) {
	var (
		k8s       client.WithWatch
		old       *tenantAccess
		nodes     []string
		image     reference.NamedTagged
		web       *corev1.Pod
		loops     []apiLoopRun
		before    []loopCounts
		ended     <-chan streamEnd
		history   *recorder
		rotation  *lodiav1alpha1.CredentialRotation
		started   time.Time
		left      time.Time
		completed time.Time
	)
	key := client.ObjectKey{Namespace: rotationTenant, Name: controlPlane}
	f := features.New("a client CA rotation with no grace on kind, under two nodes, a workload and an exec").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			k8s = newClient(t, cfg)
			createTenant(ctx, t, k8s, key, rotationClass)
			var err error
			if image, err = build(ctx, cfg.KubeconfigFile(), "./test/"+apiLoop); err != nil {
				t.Fatal(err)
			}
			return ctx
		}).
		Assess("the tenant turns Ready and two nodes join it", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			until(ctx, t, 3*time.Minute, "Ready=True", func(ctx context.Context) error {
				return controlPlaneReady(ctx, k8s, key, &lodiav1alpha1.ControlPlane{})
			})
			old = openTenant(ctx, t, k8s, key)
			nodes = joinNodes(ctx, t, cfg, k8s, key, old, 2)
			return ctx
		}).
		Assess("a pod calls the API with its ServiceAccount token, and an exec opened with the admin kubeconfig runs", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			web = runWeb(ctx, t, old, nodes[0])
			loops = []apiLoopRun{startTokenLoop(ctx, t, cfg, old, nodes[1], image)}
			before = readLoops(ctx, t, "the loop's counts are read before the rotation", loops)
			ended = execUntilItEnds(ctx, t, old, web)
			return ctx
		}).
		Assess("a CredentialRotation of the client CA with no grace is Preparing, then Prepared once the bundle has trusted the new CA for five minutes, with the old and the new admin kubeconfigs both answered", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			rotationPolicyInForce(ctx, t, k8s)
			history = record(ctx, t, k8s, key)
			rotation = createRotation(ctx, t, cfg, k8s, key)
			started = rotation.CreationTimestamp.Time
			rotationReads(ctx, t, k8s, rotation, lodiav1alpha1.ReasonPreparing, time.Minute)
			rotationReads(ctx, t, k8s, rotation, lodiav1alpha1.ReasonPrepared, 10*time.Minute)
			if rotation.Status.DistrustTime == nil {
				t.Fatal("Prepared without status.distrustTime")
			}
			t.Logf("the old client CA is trusted until %s", rotation.Status.DistrustTime.UTC().Format(time.RFC3339))
			for name, access := range map[string]*tenantAccess{"the old admin kubeconfig": old, "the new admin kubeconfig": openTenant(ctx, t, k8s, key)} {
				if _, err := kubernetes.NewForConfigOrDie(access.cfg).CoreV1().Namespaces().Get(ctx, metav1.NamespaceDefault, metav1.GetOptions{}); err != nil {
					t.Errorf("%s is not answered while both client CAs are trusted: %v", name, err)
				}
			}
			select {
			case e := <-ended:
				t.Fatalf("the exec opened with the old admin kubeconfig ended at %s, before the old client CA left: %v", e.at.Format(time.RFC3339Nano), e.err)
			default:
			}
			return ctx
		}).
		Assess("the old client CA leaves the bundle, and the exec opened with the old admin kubeconfig ends with the API server's roll", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			rotationReads(ctx, t, k8s, rotation, lodiav1alpha1.ReasonCompleting, 25*time.Minute)
			if rotation.Status.DistrustTime == nil {
				t.Fatal("Completing without status.distrustTime")
			}
			left = rotation.Status.DistrustTime.Time
			t.Logf("the old client CA left the bundle at %s, %s after the object's creation", left.UTC().Format(time.RFC3339), left.Sub(started))
			select {
			case e := <-ended:
				t.Logf("the exec opened with the old admin kubeconfig ended at %s: %v", e.at.Format(time.RFC3339Nano), e.err)
				if e.at.Before(left) {
					t.Errorf("the exec ended at %s, before the old client CA left at %s", e.at.Format(time.RFC3339Nano), left.UTC().Format(time.RFC3339))
				}
			case <-time.After(10 * time.Minute):
				t.Error("the exec opened with the old admin kubeconfig still runs 10 minutes after the old client CA left")
			}
			return ctx
		}).
		Assess("Completed: the old admin kubeconfig is refused, the tenant's extension-apiserver-authentication holds the bundle alone, both nodes stayed Ready, the pod lost no request, CertificatesReady stayed True, and the tunnel carries logs", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			rotationReads(ctx, t, k8s, rotation, lodiav1alpha1.ReasonCompleted, 15*time.Minute)
			completed = time.Now()
			if _, err := kubernetes.NewForConfigOrDie(old.cfg).CoreV1().Namespaces().Get(ctx, metav1.NamespaceDefault, metav1.GetOptions{}); !apierrors.IsUnauthorized(err) {
				t.Errorf("the old admin kubeconfig is answered %v, want 401 Unauthorized", err)
			}
			current := openTenant(ctx, t, k8s, key)
			holdsTheBundleAlone(ctx, t, k8s, key, current)
			stayedReady(ctx, t, current, nodes, started)
			loops[0].api = kubernetes.NewForConfigOrDie(current.cfg)
			after, logs := readLoopsPast(ctx, t, completed, loops)
			checkLoops(t, loops, before, after, logs)
			history.log(t, started, completed)
			if gap := history.longestNotTrue(lodiav1alpha1.ConditionCertificatesReady, started, completed); gap > 0 {
				t.Errorf("CertificatesReady was not True for %s during the rotation", gap)
			}
			until(ctx, t, 2*time.Minute, "the logs of pod web come through the konnectivity tunnel", func(ctx context.Context) error {
				logs, err := kubernetes.NewForConfigOrDie(current.cfg).CoreV1().Pods(web.Namespace).GetLogs(web.Name, &corev1.PodLogOptions{}).DoRaw(ctx)
				if err != nil {
					return err
				}
				if !strings.Contains(string(logs), webStarted) {
					return fmt.Errorf("the logs lack agnhost's start line: %s", logs)
				}
				return nil
			})
			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			if history != nil {
				history.stop()
			}
			if rotation != nil && !completed.IsZero() {
				t.Logf("the rotation took %s from the object's creation to Completed; the old client CA left after %s", completed.Sub(started).Round(time.Second), left.Sub(started))
			}
			closeTenant(ctx, t, k8s, key, rotationClass)
			return ctx
		}).
		Feature()
	testenv.Test(t, f)
}

func runWeb(ctx context.Context, t *testing.T, access *tenantAccess, node string) *corev1.Pod {
	t.Helper()
	web := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceDefault, Name: "web"},
		Spec: corev1.PodSpec{
			NodeName: node,
			Containers: []corev1.Container{{
				Name:  "web",
				Image: agnhost,
				Args:  []string{"netexec", "--http-port=8080"},
				Ports: []corev1.ContainerPort{{ContainerPort: 8080}},
			}},
		},
	}
	create(ctx, t, access.client, web)
	until(ctx, t, 3*time.Minute, "pod web runs on node "+node, func(ctx context.Context) error {
		if err := access.client.Get(ctx, client.ObjectKeyFromObject(web), web); err != nil {
			return err
		}
		return running(web)
	})
	return web
}

func startTokenLoop(ctx context.Context, t *testing.T, cfg *envconf.Config, access *tenantAccess, node string, image reference.NamedTagged) apiLoopRun {
	t.Helper()
	create(ctx, t, access.client, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceDefault, Name: tokenLoop}})
	create(ctx, t, access.client, &rbacv1.Role{
		ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceDefault, Name: tokenLoop},
		Rules:      []rbacv1.PolicyRule{{APIGroups: []string{"discovery.k8s.io"}, Resources: []string{"endpointslices"}, ResourceNames: []string{"kubernetes"}, Verbs: []string{"get"}}},
	})
	create(ctx, t, access.client, &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceDefault, Name: tokenLoop},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: tokenLoop},
		Subjects:   []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Namespace: metav1.NamespaceDefault, Name: tokenLoop}},
	})
	loadImage(ctx, t, cfg.KubeconfigFile(), node, image)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceDefault, Name: tokenLoop},
		Spec: corev1.PodSpec{
			NodeName:           node,
			ServiceAccountName: tokenLoop,
			RestartPolicy:      corev1.RestartPolicyNever,
			Containers: []corev1.Container{{
				Name:            apiLoop,
				Image:           image.String(),
				ImagePullPolicy: corev1.PullNever,
				Args:            []string{"--rate=" + strconv.Itoa(apiLoopRate), "--timeout=" + apiLoopTimeout.String()},
			}},
		},
	}
	create(ctx, t, access.client, pod)
	return apiLoopRun{readsInside, "inside the tenant on node " + node + ", with its ServiceAccount's token, to the kubernetes Service", pod, kubernetes.NewForConfigOrDie(access.cfg)}
}

func execUntilItEnds(ctx context.Context, t *testing.T, access *tenantAccess, web *corev1.Pod) <-chan streamEnd {
	t.Helper()
	url := kubernetes.NewForConfigOrDie(access.cfg).CoreV1().RESTClient().Post().Resource("pods").Namespace(web.Namespace).Name(web.Name).SubResource("exec").
		VersionedParams(&corev1.PodExecOptions{Container: "web", Command: []string{"sh", "-c", "echo open; exec sleep 3600"}, Stdout: true, Stderr: true}, scheme.ParameterCodec).URL()
	exec, err := remotecommand.NewWebSocketExecutor(access.cfg, http.MethodGet, url.String())
	if err != nil {
		t.Fatal(err)
	}
	out := &opened{open: make(chan struct{})}
	ended := make(chan streamEnd, 1)
	go func() {
		var stderr bytes.Buffer
		err := exec.StreamWithContext(ctx, remotecommand.StreamOptions{Stdout: out, Stderr: &stderr})
		if stderr.Len() > 0 {
			err = fmt.Errorf("%w; stderr: %s", err, stderr.String())
		}
		ended <- streamEnd{at: time.Now(), err: err}
	}()
	select {
	case <-out.open:
		t.Log("an exec in pod web runs, opened with the old admin kubeconfig")
	case e := <-ended:
		t.Fatalf("the exec ended before it printed: %v", e.err)
	case <-time.After(time.Minute):
		t.Fatal("the exec printed nothing within a minute")
	}
	return ended
}

func createRotation(ctx context.Context, t *testing.T, cfg *envconf.Config, k8s client.Client, key client.ObjectKey) *lodiav1alpha1.CredentialRotation {
	t.Helper()
	review, err := kubernetes.NewForConfigOrDie(cfg.Client().RESTConfig()).AuthenticationV1().SelfSubjectReviews().Create(ctx, &authenticationv1.SelfSubjectReview{}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	rotation := &lodiav1alpha1.CredentialRotation{
		ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: "client-ca"},
		Spec: lodiav1alpha1.CredentialRotationSpec{
			ControlPlaneRef:    lodiav1alpha1.LocalReference{Name: key.Name},
			Credential:         lodiav1alpha1.RotationCredentialClientCA,
			RequestedBy:        review.Status.UserInfo.Username,
			GracePeriodSeconds: new(int64(0)),
		},
	}
	create(ctx, t, k8s, rotation)
	t.Logf("CredentialRotation %s/%s asks, as %s, for the client CA of ControlPlane %s to be replaced with no grace, keeping the old kubelet signers' nodes", rotation.Namespace, rotation.Name, rotation.Spec.RequestedBy, key.Name)
	return rotation
}

func rotationReads(ctx context.Context, t *testing.T, k8s client.Client, rotation *lodiav1alpha1.CredentialRotation, reason string, timeout time.Duration) {
	t.Helper()
	var ready *metav1.Condition
	until(ctx, t, timeout, "CredentialRotation "+rotation.Name+" reads "+reason, func(ctx context.Context) error {
		if err := k8s.Get(ctx, client.ObjectKeyFromObject(rotation), rotation); err != nil {
			return err
		}
		if ready = meta.FindStatusCondition(rotation.Status.Conditions, lodiav1alpha1.ConditionReady); ready == nil || ready.Reason != reason {
			return fmt.Errorf("Ready is %+v", ready)
		}
		return nil
	})
	t.Logf("%s since %s: %s", reason, ready.LastTransitionTime.UTC().Format(time.RFC3339), ready.Message)
}

func holdsTheBundleAlone(ctx context.Context, t *testing.T, k8s client.Client, key client.ObjectKey, access *tenantAccess) {
	t.Helper()
	bundle := &corev1.Secret{}
	if err := k8s.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: lodiav1alpha1.ClientCASecret.Name(key.Name)}, bundle); err != nil {
		t.Fatal(err)
	}
	authentication := &corev1.ConfigMap{}
	if err := access.client.Get(ctx, client.ObjectKey{Namespace: metav1.NamespaceSystem, Name: "extension-apiserver-authentication"}, authentication); err != nil {
		t.Fatal(err)
	}
	want, got := parsedSet(t, bundle.Data[lodiav1alpha1.CACertKey]), parsedSet(t, []byte(authentication.Data["client-ca-file"]))
	if !slices.EqualFunc(got, want, (*x509.Certificate).Equal) {
		t.Errorf("the tenant's extension-apiserver-authentication holds %s, want the bundle's %s", subjectsOf(got), subjectsOf(want))
	}
}

func parsedSet(t *testing.T, pem []byte) []*x509.Certificate {
	t.Helper()
	parsed, err := certutil.ParseCertsPEM(pem)
	if err != nil {
		t.Fatal(err)
	}
	slices.SortFunc(parsed, func(a, b *x509.Certificate) int { return bytes.Compare(a.Raw, b.Raw) })
	return slices.CompactFunc(parsed, (*x509.Certificate).Equal)
}

func subjectsOf(list []*x509.Certificate) string {
	names := make([]string, len(list))
	for i, c := range list {
		names[i] = c.Subject.CommonName
	}
	return "[" + strings.Join(names, ", ") + "]"
}

func stayedReady(ctx context.Context, t *testing.T, access *tenantAccess, nodes []string, since time.Time) {
	t.Helper()
	for _, name := range nodes {
		node := &corev1.Node{}
		if err := access.client.Get(ctx, client.ObjectKey{Name: name}, node); err != nil {
			t.Fatal(err)
		}
		i := slices.IndexFunc(node.Status.Conditions, func(c corev1.NodeCondition) bool { return c.Type == corev1.NodeReady })
		if i < 0 {
			t.Errorf("node %s has no Ready condition", name)
			continue
		}
		if c := node.Status.Conditions[i]; c.Status != corev1.ConditionTrue || !c.LastTransitionTime.Time.Before(since) {
			t.Errorf("node %s is Ready %s since %s, want True since before the rotation started at %s", name, c.Status, c.LastTransitionTime.UTC().Format(time.RFC3339), since.UTC().Format(time.RFC3339))
		}
	}
}
