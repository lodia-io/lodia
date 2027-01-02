// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build e2e && rotation

package e2e

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/distribution/reference"
	clientv3 "go.etcd.io/etcd/client/v3"
	appsv1 "k8s.io/api/apps/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	certificatesv1 "k8s.io/api/certificates/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/tools/remotecommand"
	"k8s.io/client-go/transport"
	certutil "k8s.io/client-go/util/cert"
	bootstrapapi "k8s.io/cluster-bootstrap/token/api"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
	"go.lodia.io/lodia/internal/encryptionkeys"
)

const (
	rotationTenant = "team-rotation"
	rotationClass  = "e2e-rotation"
	tokenLoop      = apiLoop + "-token"
	webStarted     = "Started HTTP server on port 8080"
	rejoinGrace    = 2 * time.Hour
	etcdClientPort = 2379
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

func TestCARotations(t *testing.T) {
	var (
		k8s       client.WithWatch
		person    *tenantAccess
		old       *tenantAccess
		nodes     []string
		image     reference.NamedTagged
		web       *corev1.Pod
		loops     []apiLoopRun
		before    []loopCounts
		ended     <-chan streamEnd
		history   *recorder
		rotation  *lodiav1alpha1.CredentialRotation
		recorded  time.Time
		started   time.Time
		trusted   time.Time
		left      time.Time
		completed time.Time

		signed            *tenantAccess
		requestStreams    map[string]<-chan streamEnd
		requests          *lodiav1alpha1.CredentialRotation
		lost              *corev1.Secret
		revision          int
		requestsStarted   time.Time
		requestsLeft      time.Time
		requestsCompleted time.Time

		serving          []*x509.Certificate
		cluster          *lodiav1alpha1.CredentialRotation
		clusterCompleted time.Time

		serviceAccountKey *lodiav1alpha1.CredentialRotation
		ofOldKey          string
		pairs             map[lodiav1alpha1.Secret]*corev1.Secret
		etcd, frontProxy  *lodiav1alpha1.CredentialRotation

		encryptionKey *lodiav1alpha1.CredentialRotation
		oldKey        string

		signer   *lodiav1alpha1.CredentialRotation
		cut      *lodiav1alpha1.CredentialRotation
		kubelets []*rest.Config
		rejoined time.Time
	)
	key := client.ObjectKey{Namespace: rotationTenant, Name: controlPlane}
	f := features.New("a rotation of each of the eight credentials, and another of the kubelet signer with no grace, on kind, under two nodes, a workload and an exec").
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
			person = openTenant(ctx, t, k8s, key)
			nodes = joinNodes(ctx, t, cfg, k8s, key, person, 2)
			return ctx
		}).
		Assess("a pod calls the API with its ServiceAccount token, and an exec opened with Lodia's own kubeconfig runs", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			web = runWeb(ctx, t, person, nodes[0])
			loops = []apiLoopRun{startTokenLoop(ctx, t, cfg, person, nodes[1], image)}
			before = readLoops(ctx, t, "the loop's counts are read before the rotation", loops)
			old = asLodia(ctx, t, k8s, key)
			ended = execUntilItEnds(ctx, t, old, "Lodia's own kubeconfig", web)
			return ctx
		}).
		Assess("a CredentialRotation of the client CA is Completing, with the old and the new kubeconfig of Lodia's own both answered at once", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			rotationPolicyInForce(ctx, t, k8s)
			history = record(ctx, t, k8s, key)
			recorded, trusted = time.Now(), trustStamp(ctx, t, k8s, key)
			rotation = createRotation(ctx, t, k8s, key, "client-ca", lodiav1alpha1.CredentialRotationSpec{Credential: lodiav1alpha1.RotationCredentialClientCA})
			started = rotation.CreationTimestamp.Time
			rotationReads(ctx, t, k8s, rotation, lodiav1alpha1.ReasonCompleting, time.Minute)
			renewed := asLodia(ctx, t, k8s, key)
			if bytes.Equal(renewed.cfg.CertData, old.cfg.CertData) {
				t.Error("Lodia's own kubeconfig still shows the old certificate")
			}
			for name, access := range map[string]*tenantAccess{"Lodia's old kubeconfig": old, "Lodia's new kubeconfig": renewed} {
				if _, err := kubernetes.NewForConfigOrDie(access.cfg).CoreV1().Namespaces().Get(ctx, metav1.NamespaceDefault, metav1.GetOptions{}); err != nil {
					t.Errorf("%s is not answered while the old client CA is trusted: %v", name, err)
				}
			}
			select {
			case e := <-ended:
				t.Fatalf("the exec opened with Lodia's old kubeconfig ended at %s, before the old client CA left: %v", e.at.Format(time.RFC3339Nano), e.err)
			default:
			}
			return ctx
		}).
		Assess("the old client CA leaves the bundle, and the exec opened with Lodia's old kubeconfig ends with the API server's roll", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			left = oldCALeaves(ctx, t, k8s, key, trusted, 25*time.Minute)
			t.Logf("the old client CA left the bundle at %s, %s after the object's creation", left.UTC().Format(time.RFC3339), left.Sub(started))
			select {
			case e := <-ended:
				t.Logf("the exec opened with Lodia's old kubeconfig ended at %s: %v", e.at.Format(time.RFC3339Nano), e.err)
				if e.at.Before(left) {
					t.Errorf("the exec ended at %s, before the old client CA left at %s", e.at.Format(time.RFC3339Nano), left.UTC().Format(time.RFC3339))
				}
			case <-time.After(10 * time.Minute):
				t.Error("the exec opened with Lodia's old kubeconfig still runs 10 minutes after the old client CA left")
			}
			return ctx
		}).
		Assess("Completed: Lodia's old kubeconfig is refused, the tenant's extension-apiserver-authentication holds the bundle alone, both nodes stayed Ready, the pod lost no request, CertificatesReady stayed True, and the tunnel carries logs", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			rotationReads(ctx, t, k8s, rotation, lodiav1alpha1.ReasonCompleted, 15*time.Minute)
			completed = time.Now()
			if _, err := kubernetes.NewForConfigOrDie(old.cfg).CoreV1().Namespaces().Get(ctx, metav1.NamespaceDefault, metav1.GetOptions{}); !apierrors.IsUnauthorized(err) {
				t.Errorf("Lodia's old kubeconfig is answered %v, want 401 Unauthorized", err)
			}
			holdsTheBundleAlone(ctx, t, k8s, key, person)
			stayedReady(ctx, t, person, nodes, started)
			after, logs := readLoopsPast(ctx, t, completed, loops)
			checkLoops(t, loops, before, after, logs)
			history.log(t, recorded, completed)
			if gap := history.longestNotTrue(lodiav1alpha1.ConditionCertificatesReady, recorded, completed); gap > 0 {
				t.Errorf("CertificatesReady was not True for %s during the rotation", gap)
			}
			logsComeThroughTheTunnel(ctx, t, person, web)
			return ctx
		}).
		Assess("before a rotation of the request CA, the kubeconfig that the outage runbook's commands make is answered, and an exec and a watch of every Secret opened with a KubeconfigRequest's kubeconfig run", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			signed = signedByTheRunbook(ctx, t, cfg, key)
			review, err := kubernetes.NewForConfigOrDie(signed.cfg).AuthenticationV1().SelfSubjectReviews().Create(ctx, &authenticationv1.SelfSubjectReview{}, metav1.CreateOptions{})
			if err != nil {
				t.Fatalf("the kubeconfig of the runbook's commands is not answered: %v", err)
			}
			if user := review.Status.UserInfo; !strings.HasPrefix(user.Username, "lodia:user:") || !slices.Contains(user.Groups, "lodia:cluster-admins") {
				t.Errorf("the kubeconfig of the runbook's commands authenticates as %s in %v, want lodia:user:<user> in lodia:cluster-admins", user.Username, user.Groups)
			}
			requestStreams = map[string]<-chan streamEnd{
				"the exec":  execUntilItEnds(ctx, t, person, "a KubeconfigRequest's kubeconfig", web),
				"the watch": watchUntilItEnds(ctx, t, person),
			}
			revision = apiServerRevision(ctx, t, k8s, key)
			return ctx
		}).
		Assess("a CredentialRotation of the kubelet signer with a grace is Preparing, and goes on beside the next five", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			cp := &lodiav1alpha1.ControlPlane{}
			if err := k8s.Get(ctx, key, cp); err != nil {
				t.Fatal(err)
			}
			patch := client.MergeFrom(cp.DeepCopy())
			cp.Spec.Health = &lodiav1alpha1.Health{HoldControllerManager: new(false)}
			if err := k8s.Patch(ctx, cp, patch); err != nil {
				t.Fatal(err)
			}
			signer = createRotation(ctx, t, k8s, key, "kubelet-signer", lodiav1alpha1.CredentialRotationSpec{
				Credential:         lodiav1alpha1.RotationCredentialKubeletSigner,
				GracePeriodSeconds: new(int64(rejoinGrace.Seconds())),
			})
			rotationReads(ctx, t, k8s, signer, lodiav1alpha1.ReasonPreparing, time.Minute)
			return ctx
		}).
		Assess("beside a lost key of the front-proxy CA, a CredentialRotation of the request CA with no grace has the old request CA leave the bundle, and the exec and the watch opened with the KubeconfigRequest's kubeconfig end with the API server's roll, not before", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			before = readLoops(ctx, t, "the loop's counts are read before the rotation of the request CA", loops)
			lost = losesASecret(ctx, t, k8s, key, "cakey-front-proxy")
			trusted = trustStamp(ctx, t, k8s, key)
			requests = createRotation(ctx, t, k8s, key, "request-ca", lodiav1alpha1.CredentialRotationSpec{Credential: lodiav1alpha1.RotationCredentialKubeconfigRequestCA, GracePeriodSeconds: new(int64)})
			requestsStarted = requests.CreationTimestamp.Time
			requestsLeft = oldCALeaves(ctx, t, k8s, key, trusted, 5*time.Minute)
			t.Logf("the old request CA left the bundle at %s, %s after the object's creation", requestsLeft.UTC().Format(time.RFC3339), requestsLeft.Sub(requestsStarted))
			for name, ended := range requestStreams {
				select {
				case e := <-ended:
					t.Logf("%s opened with the KubeconfigRequest's kubeconfig ended at %s: %v", name, e.at.Format(time.RFC3339Nano), e.err)
					if e.at.Before(requestsLeft) {
						t.Errorf("%s ended at %s, before the old request CA left at %s", name, e.at.Format(time.RFC3339Nano), requestsLeft.UTC().Format(time.RFC3339))
					}
				case <-time.After(10 * time.Minute):
					t.Errorf("%s opened with the KubeconfigRequest's kubeconfig still runs 10 minutes after the old request CA left", name)
				}
			}
			return ctx
		}).
		Assess("Completed: the KubeconfigRequest's kubeconfig issued before and the runbook's are refused, the API server rolled once, also after the lost key is put back, a new request's kubeconfig is answered, and the tenant's extension-apiserver-authentication holds the bundle alone", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			rotationReads(ctx, t, k8s, requests, lodiav1alpha1.ReasonCompleted, 15*time.Minute)
			requestsCompleted = time.Now()
			for name, access := range map[string]*tenantAccess{"the KubeconfigRequest's kubeconfig": person, "the kubeconfig of the runbook's commands": signed} {
				if _, err := kubernetes.NewForConfigOrDie(access.cfg).CoreV1().Namespaces().Get(ctx, metav1.NamespaceDefault, metav1.GetOptions{}); !apierrors.IsUnauthorized(err) {
					t.Errorf("%s, issued before the rotation, is answered %v, want 401 Unauthorized", name, err)
				}
			}
			create(ctx, t, k8s, lost)
			certificatesRead(ctx, t, k8s, key, metav1.ConditionTrue)
			if got := apiServerRevision(ctx, t, k8s, key); got != revision+1 {
				t.Errorf("the API server's Deployment went from revision %d to %d through the rotation of the request CA, want one roll", revision, got)
			}
			person = openTenant(ctx, t, k8s, key)
			holdsTheBundleAlone(ctx, t, k8s, key, person)
			return ctx
		}).
		Assess("a CredentialRotation of the ServiceAccount key is Preparing, and goes on beside the next two", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			ofOldKey = loopToken(ctx, t, person)
			serviceAccountKey = createRotation(ctx, t, k8s, key, "serviceaccount-key", lodiav1alpha1.CredentialRotationSpec{Credential: lodiav1alpha1.RotationCredentialServiceAccountKey})
			rotationReads(ctx, t, k8s, serviceAccountKey, lodiav1alpha1.ReasonPreparing, time.Minute)
			return ctx
		}).
		Assess("a CredentialRotation of the encryption key with no grace is Completing, and goes on beside the next one", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			oldKey = encryptsWith(ctx, t, k8s, key)
			create(ctx, t, person.client, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceDefault, Name: "of-the-old-key"}})
			encryptionKey = createRotation(ctx, t, k8s, key, "encryption-key", lodiav1alpha1.CredentialRotationSpec{Credential: lodiav1alpha1.RotationCredentialEncryptionKey, GracePeriodSeconds: new(int64)})
			rotationReads(ctx, t, k8s, encryptionKey, lodiav1alpha1.ReasonCompleting, time.Minute)
			return ctx
		}).
		Assess("a CredentialRotation of the cluster CA is Completed: through it and that of the request CA both nodes stayed Ready and the pod lost no request, the tunnel carries logs, a kubeconfig from before still works, and no join would have been refused for the signature of cluster-info", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			for i := range loops {
				loops[i].api = kubernetes.NewForConfigOrDie(person.cfg)
			}
			serving = servingChain(ctx, t, k8s, key)
			refusals := refusedJoins(ctx, person, bootstrapToken(ctx, t, person.client))
			cluster = createRotation(ctx, t, k8s, key, "cluster-ca", lodiav1alpha1.CredentialRotationSpec{Credential: lodiav1alpha1.RotationCredentialClusterCA})
			rotationReads(ctx, t, k8s, cluster, lodiav1alpha1.ReasonCompleted, 40*time.Minute)
			clusterCompleted = time.Now()
			if signed, refused := refusals(); signed == 0 || len(refused) > 0 {
				t.Errorf("cluster-info was signed as it stood %d times, and kubeadm would have refused its signature at %v", signed, refused)
			}
			rotationReads(ctx, t, k8s, serviceAccountKey, lodiav1alpha1.ReasonPrepared, 5*time.Minute)
			if err := signsIn(ctx, person, ofOldKey); err != nil {
				t.Errorf("a token of the old ServiceAccount key is answered %v in the grace", err)
			}
			stayedReady(ctx, t, person, nodes, requestsStarted)
			after, logs := readLoopsPast(ctx, t, clusterCompleted, loops)
			checkLoops(t, loops, before, after, logs)
			logsComeThroughTheTunnel(ctx, t, person, web)
			return ctx
		}).
		Assess("the rotation of the encryption key is Completed: every Secret in etcd is on the new key, and the API server reads each", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			rotationReads(ctx, t, k8s, encryptionKey, lodiav1alpha1.ReasonCompleted, 10*time.Minute)
			newKey := encryptsWith(ctx, t, k8s, key)
			if newKey == oldKey {
				t.Errorf("key %s encrypts as before the rotation", oldKey)
			}
			etcd, hangUp := dialEtcd(ctx, t, cfg, k8s, key)
			defer hangUp()
			stored, err := etcd.Get(ctx, "/registry/secrets/", clientv3.WithPrefix())
			if err != nil {
				t.Fatal(err)
			}
			for _, kv := range stored.Kvs {
				if on := encryptionkeys.Of(kv.GetValue()); on != newKey {
					t.Errorf("%s is on %s, want %s", kv.GetKey(), on, newKey)
				}
				namespace, name, _ := strings.Cut(strings.TrimPrefix(string(kv.GetKey()), "/registry/secrets/"), "/")
				if err := client.IgnoreNotFound(person.client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &corev1.Secret{})); err != nil {
					t.Errorf("Secret %s/%s is answered %v", namespace, name, err)
				}
			}
			return ctx
		}).
		Assess("whoever trusts what Lodia hands out now refuses the API server's certificate from before, and whoever trusts the old cluster CA accepts the new one", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			held, chain := person, servingChain(ctx, t, k8s, key)
			person = openTenant(ctx, t, k8s, key)
			if err := verifies(t, person.cfg.CAData, serving); err == nil {
				t.Error("a kubeconfig from after the rotation accepts a certificate of the old cluster CA")
			}
			for name, trusted := range map[string][]byte{"before": held.cfg.CAData, "after": person.cfg.CAData} {
				if err := verifies(t, trusted, chain); err != nil {
					t.Errorf("a kubeconfig from %s the rotation refuses the API server's certificate: %v", name, err)
				}
			}
			return ctx
		}).
		Assess("within ten minutes of a restart of the kubelets, which the guide asks for, a running pod goes on with a token of the new ServiceAccount key", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			before = readLoops(ctx, t, "the loop's counts are read before the kubelets are restarted", loops)
			ofNewKey := loopToken(ctx, t, person)
			held := func() string {
				t.Helper()
				token, err := dockerStdout(ctx, "exec", nodes[1], "sh", "-c", "cat /var/lib/kubelet/pods/"+string(loops[0].pod.UID)+"/volumes/kubernetes.io~projected/*/token")
				if err != nil {
					t.Fatal(err)
				}
				return token
			}
			if signingKey(held()) != signingKey(ofOldKey) {
				t.Fatal("the loop's pod has no token of the old ServiceAccount key any more, so a restart of its kubelet would prove nothing")
			}
			for _, node := range nodes {
				if _, err := docker(ctx, "exec", node, "systemctl", "restart", "kubelet"); err != nil {
					t.Fatal(err)
				}
			}
			until(ctx, t, 9*time.Minute, "the loop's pod has a token of the new ServiceAccount key", func(context.Context) error {
				if signingKey(held()) != signingKey(ofNewKey) {
					return errors.New("its token is still of the old one")
				}
				return nil
			})
			t.Log("a program built on client-go reads its token's file again within a minute")
			time.Sleep(time.Minute)
			return ctx
		}).
		Assess("beside a lost key of etcd's CA, the rotation of the ServiceAccount key is Completed once gracePeriodSeconds is 0: through it and the restart of the kubelets the pod lost no request, the tunnel carries logs, a token of the old key is refused, a watch of every Secret that it opened has ended, and one of the new key is answered", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			ofNewKey := loopToken(ctx, t, person)
			stolen := watchUntilItEnds(ctx, t, readsEverySecret(ctx, t, person, ofOldKey))
			lost = losesASecret(ctx, t, k8s, key, "cakey-etcd")
			patch := client.MergeFrom(serviceAccountKey.DeepCopy())
			serviceAccountKey.Spec.GracePeriodSeconds = new(int64)
			if err := k8s.Patch(ctx, serviceAccountKey, patch); err != nil {
				t.Fatal(err)
			}
			rotationReads(ctx, t, k8s, serviceAccountKey, lodiav1alpha1.ReasonCompleted, 15*time.Minute)
			ended := time.Now()
			select {
			case e := <-stolen:
				t.Logf("the watch opened with a token of the old ServiceAccount key ended at %s", e.at.Format(time.RFC3339Nano))
			case <-time.After(time.Minute):
				t.Error("the watch opened with a token of the old ServiceAccount key still runs a minute after the rotation")
			}
			certificatesRead(ctx, t, k8s, key, metav1.ConditionFalse)
			create(ctx, t, k8s, lost)
			certificatesRead(ctx, t, k8s, key, metav1.ConditionTrue)
			if err := signsIn(ctx, person, ofOldKey); !apierrors.IsUnauthorized(err) {
				t.Errorf("after the grace a token of the old ServiceAccount key is answered %v, want 401 Unauthorized", err)
			}
			if err := signsIn(ctx, person, ofNewKey); err != nil {
				t.Errorf("a token of the new ServiceAccount key is answered %v", err)
			}
			after, logs := readLoopsPast(ctx, t, ended, loops)
			checkLoops(t, loops, before, after, logs)
			logsComeThroughTheTunnel(ctx, t, person, web)
			return ctx
		}).
		Assess("before a rotation of etcd's CA and one of the front proxy's, etcd takes the API servers' certificate, and an API server takes a user's name from who shows that of the front proxy", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			pairs = map[lodiav1alpha1.Secret]*corev1.Secret{}
			for _, name := range []lodiav1alpha1.Secret{lodiav1alpha1.APIServerEtcdClientSecret, lodiav1alpha1.FrontProxyClientSecret} {
				pairs[name] = &corev1.Secret{}
				if err := k8s.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: name.Name(key.Name)}, pairs[name]); err != nil {
					t.Fatal(err)
				}
			}
			if err := etcdTakes(ctx, t, cfg, k8s, key, pairs[lodiav1alpha1.APIServerEtcdClientSecret]); err != nil {
				t.Errorf("etcd refuses the API servers' certificate: %v", err)
			}
			if err := takesAUserFrom(ctx, person, pairs[lodiav1alpha1.FrontProxyClientSecret]); err != nil {
				t.Errorf("the API server refuses the front proxy's certificate: %v", err)
			}
			return ctx
		}).
		Assess("a CredentialRotation of etcd's CA and one of the front proxy's beside it are Completed: both nodes stayed Ready, the tunnel carries logs, and the certificates of the old CAs are refused where the new ones are taken", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			etcd = createRotation(ctx, t, k8s, key, "etcd-ca", lodiav1alpha1.CredentialRotationSpec{Credential: lodiav1alpha1.RotationCredentialEtcdCA})
			frontProxy = createRotation(ctx, t, k8s, key, "front-proxy-ca", lodiav1alpha1.CredentialRotationSpec{Credential: lodiav1alpha1.RotationCredentialFrontProxyCA})
			for _, o := range []*lodiav1alpha1.CredentialRotation{frontProxy, etcd} {
				rotationReads(ctx, t, k8s, o, lodiav1alpha1.ReasonCompleted, 20*time.Minute)
			}
			stayedReady(ctx, t, person, nodes, etcd.CreationTimestamp.Time)
			logsComeThroughTheTunnel(ctx, t, person, web)
			if err := etcdTakes(ctx, t, cfg, k8s, key, pairs[lodiav1alpha1.APIServerEtcdClientSecret]); err == nil || !strings.Contains(err.Error(), "remote error: tls:") {
				t.Errorf("etcd answers a certificate of its old CA %v, want it refused", err)
			}
			if err := takesAUserFrom(ctx, person, pairs[lodiav1alpha1.FrontProxyClientSecret]); !apierrors.IsUnauthorized(err) {
				t.Errorf("the API server answers a certificate of the old front-proxy CA %v, want 401 Unauthorized", err)
			}
			for name := range pairs {
				renewed := &corev1.Secret{}
				if err := k8s.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: name.Name(key.Name)}, renewed); err != nil {
					t.Fatal(err)
				}
				taken := func() error { return takesAUserFrom(ctx, person, renewed) }
				if name == lodiav1alpha1.APIServerEtcdClientSecret {
					taken = func() error { return etcdTakes(ctx, t, cfg, k8s, key, renewed) }
				}
				if err := taken(); err != nil {
					t.Errorf("after the rotation the certificate in %s is refused: %v", renewed.Name, err)
				}
			}
			return ctx
		}).
		Assess("Prepared: a node joins again within the grace, as the guide says it, and the API server answers the certificates of both nodes", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			rotationReads(ctx, t, k8s, signer, lodiav1alpha1.ReasonPrepared, 20*time.Minute)
			joinAgain(ctx, t, k8s, key, person, nodes[1])
			for _, node := range nodes {
				kubelet := asKubelet(ctx, t, person, node)
				if err := readsItsNode(ctx, kubelet, node); err != nil {
					t.Errorf("in the grace the certificate of %s is answered %v", node, err)
				}
				kubelets = append(kubelets, kubelet)
			}
			rejoined = time.Now()
			return ctx
		}).
		Assess("Completed once gracePeriodSeconds is a minute: the API server refuses the node that did not join again, which is not Ready any more, and answers the other, which stayed Ready", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			patch := client.MergeFrom(signer.DeepCopy())
			signer.Spec.GracePeriodSeconds = new(int64(60))
			if err := k8s.Patch(ctx, signer, patch); err != nil {
				t.Fatal(err)
			}
			rotationReads(ctx, t, k8s, signer, lodiav1alpha1.ReasonCompleted, 30*time.Minute)
			cutOff, staying := nodes[0], nodes[1]
			if err := readsItsNode(ctx, kubelets[0], cutOff); !apierrors.IsUnauthorized(err) {
				t.Errorf("after the grace the certificate of %s is answered %v, want 401 Unauthorized", cutOff, err)
			}
			if err := readsItsNode(ctx, kubelets[1], staying); err != nil {
				t.Errorf("after the grace the certificate of %s, which joined again in it, is answered %v", staying, err)
			}
			notReadyAnyMore(ctx, t, person, cutOff)
			stayedReady(ctx, t, person, nodes[1:], rejoined)
			return ctx
		}).
		Assess("a CredentialRotation of the kubelet signer with no grace has the certificates of both nodes refused within five minutes, while their holder goes on asking for new ones", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			joinAgain(ctx, t, k8s, key, person, nodes[0])
			kubelets = nil
			for _, node := range nodes {
				kubelets = append(kubelets, asKubelet(ctx, t, person, node))
				if err := asksForACertificate(ctx, t, kubelets[len(kubelets)-1], node); err != nil {
					t.Fatalf("before the rotation the certificate of %s is answered %v", node, err)
				}
			}
			cut = createRotation(ctx, t, k8s, key, "leaked-kubelet-signer", lodiav1alpha1.CredentialRotationSpec{Credential: lodiav1alpha1.RotationCredentialKubeletSigner, GracePeriodSeconds: new(int64)})
			for i, node := range nodes {
				until(ctx, t, time.Until(cut.CreationTimestamp.Add(5*time.Minute)), "the certificate of "+node+" from before the rotation is refused", func(ctx context.Context) error {
					switch err := asksForACertificate(ctx, t, kubelets[i], node); {
					case err == nil:
						return errors.New("it still works")
					case !apierrors.IsUnauthorized(err):
						return fmt.Errorf("it is not refused with 401 Unauthorized: %w", err)
					}
					return nil
				})
			}
			return ctx
		}).
		Assess("the rotation of the kubelet signer with no grace is Completed: the new signer has signed none of the requests, and signs for a node that joins again", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			rotationReads(ctx, t, k8s, cut, lodiav1alpha1.ReasonCompleted, 20*time.Minute)
			if signed := signedRequests(ctx, t, k8s, key, person); len(signed) > 0 {
				t.Errorf("the new signer has signed %v, filed with certificates of the old one", signed)
			}
			for i, node := range nodes {
				if err := readsItsNode(ctx, kubelets[i], node); !apierrors.IsUnauthorized(err) {
					t.Errorf("after the rotation the certificate of %s from before it is answered %v, want 401 Unauthorized", node, err)
				}
			}
			joinAgain(ctx, t, k8s, key, person, nodes[0])
			if signed := signedRequests(ctx, t, k8s, key, person); len(signed) != 1 {
				t.Errorf("once a node has joined again the new signer has signed %v, want its request alone", signed)
			}
			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			if history != nil {
				history.stop()
			}
			if rotation != nil && !completed.IsZero() {
				t.Logf("the rotation took %s from the object's creation to Completed; the old client CA left after %s", completed.Sub(started).Round(time.Second), left.Sub(started))
			}
			if requests != nil && !requestsCompleted.IsZero() {
				t.Logf("the rotation of the request CA took %s from the object's creation to Completed; the old request CA left after %s", requestsCompleted.Sub(requestsStarted).Round(time.Second), requestsLeft.Sub(requestsStarted))
			}
			if cluster != nil && !clusterCompleted.IsZero() {
				t.Logf("the rotation of the cluster CA took %s from the object's creation to Completed", clusterCompleted.Sub(cluster.CreationTimestamp.Time).Round(time.Second))
			}
			for _, o := range []*lodiav1alpha1.CredentialRotation{etcd, frontProxy} {
				if o != nil && o.Status.CompletionTime != nil {
					t.Logf("the rotation %s took %s from the object's creation to Completed", o.Name, o.Status.CompletionTime.Sub(o.CreationTimestamp.Time))
				}
			}
			closeTenant(ctx, t, k8s, key, rotationClass)
			return ctx
		}).
		Feature()
	testenv.Test(t, f)
}

func logsComeThroughTheTunnel(ctx context.Context, t *testing.T, access *tenantAccess, web *corev1.Pod) {
	t.Helper()
	until(ctx, t, 2*time.Minute, "the logs of pod web come through the konnectivity tunnel", func(ctx context.Context) error {
		logs, err := kubernetes.NewForConfigOrDie(access.cfg).CoreV1().Pods(web.Namespace).GetLogs(web.Name, &corev1.PodLogOptions{}).DoRaw(ctx)
		if err != nil {
			return err
		}
		if !strings.Contains(string(logs), webStarted) {
			return fmt.Errorf("the logs lack agnhost's start line: %s", logs)
		}
		return nil
	})
}

func encryptsWith(ctx context.Context, t *testing.T, k8s client.Client, key client.ObjectKey) string {
	t.Helper()
	secret := &corev1.Secret{}
	if err := k8s.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: lodiav1alpha1.EncryptionConfigSecret.Name(key.Name)}, secret); err != nil {
		t.Fatal(err)
	}
	providers, ok := encryptionkeys.Read(secret.Data[lodiav1alpha1.EncryptionConfigKey])
	if !ok {
		t.Fatalf("Secret %s holds no file of encryption keys", secret.Name)
	}
	_, name := encryptionkeys.Name(providers[0])
	return name
}

func etcdTakes(ctx context.Context, t *testing.T, cfg *envconf.Config, k8s client.Client, key client.ObjectKey, pair *corev1.Secret) error {
	t.Helper()
	member, bundle := &corev1.Pod{}, &corev1.Secret{}
	if err := k8s.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: contract.EtcdName(key.Name) + "-0"}, member); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: lodiav1alpha1.EtcdCASecret.Name(key.Name)}, bundle); err != nil {
		t.Fatal(err)
	}
	roots, err := certutil.NewPoolFromBytes(bundle.Data[lodiav1alpha1.CACertKey])
	if err != nil {
		t.Fatal(err)
	}
	shown, err := tls.X509KeyPair(pair.Data[lodiav1alpha1.TLSCertKey], pair.Data[lodiav1alpha1.TLSPrivateKeyKey])
	if err != nil {
		t.Fatal(err)
	}
	local, stop := forward(t, cfg.Client().RESTConfig(), member, etcdClientPort)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+local+"/version", http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	direct := &http.Transport{TLSClientConfig: &tls.Config{
		RootCAs: roots, MinVersion: tls.VersionTLS12,
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &shown, nil },
	}}
	defer direct.CloseIdleConnections()
	answer, err := direct.RoundTrip(request)
	if err != nil {
		return err
	}
	defer func() { _ = answer.Body.Close() }()
	if answer.StatusCode != http.StatusOK {
		return fmt.Errorf("etcd answers %s", answer.Status)
	}
	return nil
}

func takesAUserFrom(ctx context.Context, access *tenantAccess, proxy *corev1.Secret) error {
	const user = "e2e-behind-a-proxy"
	cfg := rest.AnonymousClientConfig(access.cfg)
	cfg.CertData, cfg.KeyData = proxy.Data[lodiav1alpha1.TLSCertKey], proxy.Data[lodiav1alpha1.TLSPrivateKeyKey]
	cfg.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return transport.NewAuthProxyRoundTripper(user, "", []string{"system:authenticated"}, nil, rt)
	})
	c, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return err
	}
	review, err := c.AuthenticationV1().SelfSubjectReviews().Create(ctx, &authenticationv1.SelfSubjectReview{}, metav1.CreateOptions{})
	if err != nil {
		return err
	}
	if got := review.Status.UserInfo.Username; got != user {
		return fmt.Errorf("the API server takes it for %s", got)
	}
	return nil
}

func servingChain(ctx context.Context, t *testing.T, k8s client.Client, key client.ObjectKey) []*x509.Certificate {
	t.Helper()
	secret := &corev1.Secret{}
	if err := k8s.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: lodiav1alpha1.APIServerServingSecret.Name(key.Name)}, secret); err != nil {
		t.Fatal(err)
	}
	chain, err := certutil.ParseCertsPEM(secret.Data[lodiav1alpha1.TLSCertKey])
	if err != nil {
		t.Fatal(err)
	}
	return chain
}

func verifies(t *testing.T, trusted []byte, chain []*x509.Certificate) error {
	t.Helper()
	roots, err := certutil.NewPoolFromBytes(trusted)
	if err != nil {
		t.Fatal(err)
	}
	behind := x509.NewCertPool()
	for _, link := range chain[1:] {
		behind.AddCert(link)
	}
	_, err = chain[0].Verify(x509.VerifyOptions{Roots: roots, Intermediates: behind})
	return err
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

func loopToken(ctx context.Context, t *testing.T, access *tenantAccess) string {
	t.Helper()
	lifetime := int64((3 * time.Hour).Seconds())
	request, err := kubernetes.NewForConfigOrDie(access.cfg).CoreV1().ServiceAccounts(metav1.NamespaceDefault).CreateToken(ctx, tokenLoop, &authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{ExpirationSeconds: &lifetime}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return request.Status.Token
}

func signingKey(token string) string {
	header, _, _ := strings.Cut(token, ".")
	return header
}

func signsIn(ctx context.Context, access *tenantAccess, token string) error {
	cfg := rest.AnonymousClientConfig(access.cfg)
	cfg.BearerToken = token
	_, err := kubernetes.NewForConfigOrDie(cfg).AuthenticationV1().SelfSubjectReviews().Create(ctx, &authenticationv1.SelfSubjectReview{}, metav1.CreateOptions{})
	return err
}

func readsEverySecret(ctx context.Context, t *testing.T, access *tenantAccess, token string) *tenantAccess {
	t.Helper()
	create(ctx, t, access.client, &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: tokenLoop},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "cluster-admin"},
		Subjects:   []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Namespace: metav1.NamespaceDefault, Name: tokenLoop}},
	})
	cfg := rest.AnonymousClientConfig(access.cfg)
	cfg.BearerToken = token
	until(ctx, t, time.Minute, "the token reads every Secret", func(ctx context.Context) error {
		_, err := kubernetes.NewForConfigOrDie(cfg).CoreV1().Secrets(metav1.NamespaceAll).List(ctx, metav1.ListOptions{Limit: 1})
		return err
	})
	return &tenantAccess{cfg: cfg}
}

func execUntilItEnds(ctx context.Context, t *testing.T, access *tenantAccess, with string, web *corev1.Pod) <-chan streamEnd {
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
		t.Log("an exec in pod web runs, opened with " + with)
	case e := <-ended:
		t.Fatalf("the exec ended before it printed: %v", e.err)
	case <-time.After(time.Minute):
		t.Fatal("the exec printed nothing within a minute")
	}
	return ended
}

func watchUntilItEnds(ctx context.Context, t *testing.T, access *tenantAccess) <-chan streamEnd {
	t.Helper()
	secrets, err := kubernetes.NewForConfigOrDie(access.cfg).CoreV1().Secrets(metav1.NamespaceAll).Watch(ctx, metav1.ListOptions{TimeoutSeconds: new(int64(time.Hour.Seconds()))})
	if err != nil {
		t.Fatal(err)
	}
	ended := make(chan streamEnd, 1)
	go func() {
		for range secrets.ResultChan() {
		}
		ended <- streamEnd{at: time.Now()}
	}()
	return ended
}

func losesASecret(ctx context.Context, t *testing.T, k8s client.Client, key client.ObjectKey, name string) *corev1.Secret {
	t.Helper()
	secret := &corev1.Secret{}
	if err := k8s.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: key.Name + "-" + name}, secret); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Delete(ctx, secret); err != nil {
		t.Fatal(err)
	}
	certificatesRead(ctx, t, k8s, key, metav1.ConditionFalse)
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: secret.Namespace, Name: secret.Name, Labels: secret.Labels, Annotations: secret.Annotations, OwnerReferences: secret.OwnerReferences},
		Type:       secret.Type,
		Data:       secret.Data,
	}
}

func certificatesRead(ctx context.Context, t *testing.T, k8s client.Client, key client.ObjectKey, status metav1.ConditionStatus) {
	t.Helper()
	until(ctx, t, 2*time.Minute, "CertificatesReady is "+string(status), func(ctx context.Context) error {
		cp := &lodiav1alpha1.ControlPlane{}
		if err := k8s.Get(ctx, key, cp); err != nil {
			return err
		}
		if c := meta.FindStatusCondition(cp.Status.Conditions, lodiav1alpha1.ConditionCertificatesReady); c == nil || c.Status != status {
			return fmt.Errorf("it is %+v", c)
		}
		return nil
	})
}

func refusedJoins(ctx context.Context, access *tenantAccess, token string) (stop func() (signed int, refused []string)) {
	id, secret, _ := strings.Cut(token, ".")
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	var signed int
	var refused []string
	go func() {
		defer close(done)
		before := ""
		for ; ctx.Err() == nil; time.Sleep(time.Second) {
			info := &corev1.ConfigMap{}
			if err := access.client.Get(ctx, client.ObjectKey{Namespace: metav1.NamespacePublic, Name: bootstrapapi.ConfigMapClusterInfo}, info); err != nil {
				continue
			}
			kubeconfig, signature := info.Data[bootstrapapi.KubeConfigKey], info.Data[bootstrapapi.JWSSignatureKeyPrefix+id]
			switch {
			case signature == "":
			case signedFor(signature, kubeconfig, secret):
				signed++
				before = ""
			case before == kubeconfig:
				refused = append(refused, time.Now().UTC().Format(time.RFC3339))
			default:
				before = kubeconfig
			}
		}
	}()
	return func() (int, []string) {
		cancel()
		<-done
		return signed, refused
	}
}

func signedFor(signature, content, secret string) bool {
	header, sum, _ := strings.Cut(signature, "..")
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(header + "." + base64.RawURLEncoding.EncodeToString([]byte(content))))
	return sum == base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func asLodia(ctx context.Context, t *testing.T, k8s client.Client, key client.ObjectKey) *tenantAccess {
	t.Helper()
	secret := &corev1.Secret{}
	if err := k8s.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: lodiav1alpha1.LodiaKubeconfigSecret.Name(key.Name)}, secret); err != nil {
		t.Fatal(err)
	}
	kubeconfig, err := clientcmd.Load(secret.Data[lodiav1alpha1.KubeconfigKey])
	if err != nil {
		t.Fatal(err)
	}
	cp := &lodiav1alpha1.ControlPlane{}
	if err := k8s.Get(ctx, key, cp); err != nil {
		t.Fatal(err)
	}
	endpoint := cp.Status.Endpoint.APIServer
	kubeconfig.Clusters[kubeconfig.Contexts[kubeconfig.CurrentContext].Cluster].Server = "https://" + net.JoinHostPort(endpoint.Host, strconv.Itoa(int(endpoint.Port)))
	return connect(t, kubeconfig)
}

func signedByTheRunbook(ctx context.Context, t *testing.T, cfg *envconf.Config, key client.ObjectKey) *tenantAccess {
	t.Helper()
	dir, run := shellFolder(t, cfg)
	run(ctx, pageBlocks(t, key, keysPage, "When the operator is down", "sh")[0])
	kubeconfig, err := clientcmd.LoadFromFile(filepath.Join(dir, "me.kubeconfig"))
	if err != nil {
		t.Fatal(err)
	}
	return connect(t, kubeconfig)
}

func asKubelet(ctx context.Context, t *testing.T, access *tenantAccess, node string) *rest.Config {
	t.Helper()
	both, err := dockerStdout(ctx, "exec", node, "cat", "/var/lib/kubelet/pki/kubelet-client-current.pem")
	if err != nil {
		t.Fatal(err)
	}
	cfg := rest.AnonymousClientConfig(access.cfg)
	cfg.CertData, cfg.KeyData = []byte(both), []byte(both)
	return cfg
}

func joinAgain(ctx context.Context, t *testing.T, k8s client.Client, key client.ObjectKey, access *tenantAccess, node string) {
	t.Helper()
	out, err := docker(ctx, "exec", node, "kubeadm", "reset", "--force")
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("kubeadm reset on %s:\n%s", node, out)
	if err := access.client.Delete(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: node}}); err != nil {
		t.Fatal(err)
	}
	token := createBootstrapToken(ctx, t, access.client)
	// @todo: one token is enough once the bootstrap signer writes again what was refused (todo.md).
	if err := wait.PollUntilContextTimeout(ctx, time.Second, 10*time.Second, true, func(ctx context.Context) (bool, error) {
		return clusterInfoSigned(ctx, access.client, token) == nil, nil
	}); err != nil {
		t.Logf("after ten seconds cluster-info has no signature for the first join token: %v", err)
		token = bootstrapToken(ctx, t, access.client)
	}
	kubeadmJoin(ctx, t, k8s, key, access, token, node)
	waitForNode(ctx, t, access, node)
}

func asksForACertificate(ctx context.Context, t *testing.T, kubelet *rest.Config, node string) error {
	t.Helper()
	private, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	request, err := certutil.MakeCSR(private, &pkix.Name{CommonName: "system:node:" + node, Organization: []string{"system:nodes"}}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = kubernetes.NewForConfigOrDie(kubelet).CertificatesV1().CertificateSigningRequests().Create(ctx, &certificatesv1.CertificateSigningRequest{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "e2e-"},
		Spec: certificatesv1.CertificateSigningRequestSpec{
			Request: request, SignerName: certificatesv1.KubeAPIServerClientKubeletSignerName,
			Usages: []certificatesv1.KeyUsage{certificatesv1.UsageDigitalSignature, certificatesv1.UsageClientAuth},
		},
	}, metav1.CreateOptions{})
	return err
}

func signedRequests(ctx context.Context, t *testing.T, k8s client.Client, key client.ObjectKey, access *tenantAccess) []string {
	t.Helper()
	secret := &corev1.Secret{}
	if err := k8s.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: lodiav1alpha1.KubeletSignerSecret.Name(key.Name)}, secret); err != nil {
		t.Fatal(err)
	}
	signer, err := certutil.ParseCertsPEM(secret.Data[lodiav1alpha1.TLSCertKey])
	if err != nil {
		t.Fatal(err)
	}
	requests, err := kubernetes.NewForConfigOrDie(access.cfg).CertificatesV1().CertificateSigningRequests().List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var signed []string
	for _, r := range requests.Items {
		if len(r.Status.Certificate) == 0 {
			continue
		}
		issued, err := certutil.ParseCertsPEM(r.Status.Certificate)
		if err != nil {
			t.Fatal(err)
		}
		if issued[0].CheckSignatureFrom(signer[0]) == nil {
			signed = append(signed, r.Name+" of "+r.Spec.Username)
		}
	}
	t.Logf("of %d requests for a certificate the kubelet signer has signed %v", len(requests.Items), signed)
	return signed
}

func readsItsNode(ctx context.Context, kubelet *rest.Config, node string) error {
	c, err := kubernetes.NewForConfig(kubelet)
	if err != nil {
		return err
	}
	_, err = c.CoreV1().Nodes().Get(ctx, node, metav1.GetOptions{})
	return err
}

func trustStamp(ctx context.Context, t *testing.T, k8s client.Client, key client.ObjectKey) time.Time {
	t.Helper()
	bundle := &corev1.Secret{}
	if err := k8s.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: lodiav1alpha1.ClientCASecret.Name(key.Name)}, bundle); err != nil {
		t.Fatal(err)
	}
	return contract.RestartTime(bundle.Annotations)
}

func oldCALeaves(ctx context.Context, t *testing.T, k8s client.Client, key client.ObjectKey, trusted time.Time, timeout time.Duration) time.Time {
	t.Helper()
	var left time.Time
	until(ctx, t, timeout, "an old CA leaves the client CA bundle", func(ctx context.Context) error {
		if left = trustStamp(ctx, t, k8s, key); !left.After(trusted) {
			return fmt.Errorf("the bundle's %s is still %s", lodiav1alpha1.RestartTimeAnnotation, trusted.UTC().Format(time.RFC3339))
		}
		return nil
	})
	return left
}

func apiServerRevision(ctx context.Context, t *testing.T, k8s client.Client, key client.ObjectKey) int {
	t.Helper()
	sets := &appsv1.ReplicaSetList{}
	if err := k8s.List(ctx, sets, client.InNamespace(key.Namespace), client.MatchingLabels{
		lodiav1alpha1.ControlPlaneLabel: key.Name, lodiav1alpha1.ComponentLabel: lodiav1alpha1.APIServerComponent,
	}); err != nil {
		t.Fatal(err)
	}
	newest := 0
	for _, rs := range sets.Items {
		n, err := strconv.Atoi(rs.Annotations["deployment.kubernetes.io/revision"])
		if err != nil {
			t.Fatalf("ReplicaSet %s has no revision: %v", rs.Name, err)
		}
		newest = max(newest, n)
	}
	return newest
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
