// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"bufio"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	apiserverv1 "k8s.io/apiserver/pkg/apis/apiserver/v1"
	"k8s.io/utils/clock"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/encryptionkeys"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/faillog"
	"go.lodia.io/lodia/internal/statuswrite"
	"go.lodia.io/lodia/internal/tenantclient"
	"go.lodia.io/lodia/internal/wake"
)

const (
	EncryptionName         = "datastore-encryption"
	EncryptionFieldManager = "lodia/" + EncryptionName

	secretsPrefix = "/registry/secrets/"
	// lookPage is how many values a look reads at once, each of up to 1.5 MiB and in memory up to three times: docs/operate/sizing.md gives a worker 30 MiB.
	lookPage    = 5
	staleAtMost = 10_000

	encryptionAgain = 10 * time.Second
	// rests times as long as a pass took the next one waits, so that a tenant whose API server, webhook or etcd hangs leaves the worker to others.
	rests = 5
	// rewriteTime ends a pass, and heldAgain is the rest of a tenant that refuses a Secret or whose etcd has no room.
	rewriteTime = time.Minute
	heldAgain   = time.Minute
	// rewriteTimeout is longer than the thirty seconds that kube-apiserver waits for a webhook at most, so that its answer names the webhook
	// (k8s.io/api@v0.37.4 admissionregistration/v1/types.go#L904-L910).
	rewriteTimeout = 40 * time.Second

	// roomParts is 3, since a Secret can take twice its size: etcd gives two values or more whole pages of their own
	// (bbolt@v1.3.12 node.go#L273-L337).
	// The third part is for what an answer may lack.
	roomParts = 3
	// etcdCommits is how often etcd commits, and its size in an answer is that of its last commit
	// (etcd@v3.5.27 server/mvcc/backend/backend.go#L35, #L428-L445).
	etcdCommits = 100 * time.Millisecond

	// loadedFile is the metric whose label hash is of the file that an API server reads and writes with
	// (k8s.io/apiserver@v0.37.4 pkg/server/options/encryptionconfig/metrics/metrics.go#L58-L65).
	loadedFile = "apiserver_encryption_config_controller_last_config_info"

	// asTable, with includeObject=None, leaves the annotations out of the answer, where kubectl apply has put the values of a Secret.
	asTable = "application/json;as=Table;g=meta.k8s.io;v=v1"
)

// EncryptionReconciler finds out for PKI which version of the file of the encryption keys every API server has loaded, and what in etcd each key is needed for.
// Then it has the tenant's API server write again what is not on the first key (docs/decisions/no-encryption-key-ever-leaves.md).
// Of a value it keeps the name of the key that it is on, and its size.
type EncryptionReconciler struct {
	client.Client
	Record *consistency.Record
	// Reader must not be a cache.
	Reader     client.Reader
	Secrets    client.Reader
	Druid      *etcddruid.Engine
	EtcdClient func(ctx context.Context, etcd *etcddruid.Store) (*clientv3.Client, error)
	Clock      clock.PassiveClock
	// Timeout bounds a dial and a TLS handshake to an API server, and an answer of its metrics.
	Timeout time.Duration
	// Dial is for tests.
	Dial func(ctx context.Context, network, address string) (net.Conn, error)

	mu    sync.Mutex
	known map[types.NamespacedName]*fileState
	// tenants is made with the first of them.
	tenants *tenantclient.Clients
	logs    faillog.Logs
}

// fileState is what this replica knows of one version of the Secret.
type fileState struct {
	version string
	watch   encryptionkeys.Watch
	// status is what is reported, also where the write of a pass has failed.
	status lodiav1alpha1.EncryptionStatus
	// stale are values that the last look has found on another key than the first, and refused those of them that a try has left there.
	stale, refused []staleValue
	// more says that the list had no place for all.
	more bool
}

type staleValue struct {
	key  string
	size int64
	why  string
}

// workedOff says that only another look can tell what is left to write.
func (s *fileState) workedOff() bool {
	return len(s.stale) == 0 && (len(s.refused) == 0 || s.more)
}

func (r *EncryptionReconciler) SetupWithManager(mgr ctrl.Manager, workers int) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named(EncryptionName).
		WithOptions(controller.Options{MaxConcurrentReconciles: workers, RateLimiter: consistency.BackOff()}).
		For(&lodiav1alpha1.ControlPlane{}, builder.WithPredicates(wake.On(encryptionReads, encryptionWakes))).
		WatchesMetadata(&corev1.Secret{}, handler.EnqueueRequestsFromMapFunc(wake.Labelled), builder.WithPredicates(encryptionConfigs)).
		Complete(r)
}

var encryptionConfigs = predicate.NewPredicateFuncs(func(secret client.Object) bool {
	cp, ok := secret.GetLabels()[lodiav1alpha1.ControlPlaneLabel]
	return ok && secret.GetName() == lodiav1alpha1.EncryptionConfigSecret.Name(cp)
})

func encryptionReads(cp *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	c := wake.Copy(cp)
	c.Status.Encryption = cp.Status.Encryption
	c.Status.Conditions = wake.Conditions(cp, map[string]wake.Part{lodiav1alpha1.ConditionDatastoreReady: wake.True, lodiav1alpha1.ConditionAccessReady: wake.True})
	return c
}

func encryptionWakes(c *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
	wake.Clear(c)
	// Only this controller writes it, and each pass that does names its next time.
	c.Status.Encryption = lodiav1alpha1.EncryptionStatus{}
	return c
}

// +kubebuilder:rbac:groups=lodia.io,resources=controlplanes,verbs=get;list;watch
// +kubebuilder:rbac:groups=lodia.io,resources=controlplanes/status,verbs=patch
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=pods,verbs=list
// +kubebuilder:rbac:groups=druid.gardener.cloud,resources=etcds,verbs=get;list;watch

func (r *EncryptionReconciler) Reconcile(ctx context.Context, req ctrl.Request) (result ctrl.Result, err error) {
	// The queue keeps the priority of an item's last event, so a tenant that hangs would come before each one that had none since the start
	// (sigs.k8s.io/controller-runtime@v0.25.3 pkg/internal/controller/controller.go#L482-L509).
	defer func() { result.Priority = new(handler.LowPriority) }()
	defer consistency.ComeBack(&result, &err)
	key, began := req.NamespacedName, r.Clock.Now()
	ctx, begins, err := r.Record.Begin(ctx, key)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !begins {
		return ctrl.Result{RequeueAfter: consistency.Stale}, nil
	}
	stored := &lodiav1alpha1.ControlPlane{}
	if err := r.Get(ctx, key, stored); err != nil {
		if apierrors.IsNotFound(err) {
			r.forget(key)
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	cp := encryptionReads(stored)
	switch {
	case !cp.DeletionTimestamp.IsZero():
		r.forget(key)
		return ctrl.Result{}, nil
	case ptr.Deref(cp.Spec.Paused, false), !meta.IsStatusConditionTrue(cp.Status.Conditions, lodiav1alpha1.ConditionDatastoreReady):
		return ctrl.Result{}, nil
	}
	secret := &corev1.Secret{}
	if err := r.Secrets.Get(ctx, client.ObjectKey{Namespace: cp.Namespace, Name: lodiav1alpha1.EncryptionConfigSecret.Name(cp.Name)}, secret); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	// PKI tells of a file that cannot be read, and of one that is lost.
	providers, ok := encryptionkeys.Read(secret.Data[lodiav1alpha1.EncryptionConfigKey])
	if !ok {
		return ctrl.Result{}, nil
	}
	s := r.stateOf(key, cp, secret.ResourceVersion)
	err = r.pass(ctx, cp, secret, providers, s)
	r.logs.Of(key).Info(ctx, r.Clock.Now(), "follow the encryption keys", err)
	if _, err := statuswrite.Write(ctx, statuswrite.Writer{Client: r.Client, Manager: EncryptionFieldManager}, stored, func(next *lodiav1alpha1.ControlPlane) {
		next.Status.Encryption = s.status
	}); err != nil {
		return ctrl.Result{}, err
	}
	again := max(encryptionAgain, rests*r.Clock.Since(began))
	switch {
	case !answers(cp), s.status.Rewritten == s.version:
		again = max(again, s.watch.Due(s.status.MissingKey != "").Sub(r.Clock.Now()))
	case s.status.Loaded == s.version && s.status.WaitsFor != "":
		again = max(again, heldAgain)
	}
	return ctrl.Result{RequeueAfter: again}, nil
}

// answers says whether the tenant's API can be asked. The look goes on without it, since no API server starts while the file lacks a key.
func answers(cp *lodiav1alpha1.ControlPlane) bool {
	return meta.IsStatusConditionTrue(cp.Status.Conditions, lodiav1alpha1.ConditionAccessReady)
}

func (r *EncryptionReconciler) stateOf(key types.NamespacedName, cp *lodiav1alpha1.ControlPlane, version string) *fileState {
	r.mu.Lock()
	defer r.mu.Unlock()
	if s := r.known[key]; s != nil && s.version == version {
		return s
	}
	s := &fileState{version: version, status: cp.Status.Encryption}
	if s.status.Complete != version {
		// Another file can lack the key as well, so it stays until a look says otherwise.
		s.status = lodiav1alpha1.EncryptionStatus{MissingKey: s.status.MissingKey}
	}
	if r.known == nil {
		r.known = map[types.NamespacedName]*fileState{}
	}
	r.known[key] = s
	return s
}

func (r *EncryptionReconciler) forget(key types.NamespacedName) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.known, key)
	if r.tenants != nil {
		r.tenants.Forget(key)
	}
	r.logs.Forget(key)
}

func (r *EncryptionReconciler) pass(ctx context.Context, cp *lodiav1alpha1.ControlPlane, secret *corev1.Secret, providers []apiserverv1.ProviderConfiguration, s *fileState) error {
	if s.status.Loaded != s.version {
		waitsFor := ""
		if answers(cp) {
			var err error
			if waitsFor, err = r.ask(ctx, cp, secret); err != nil {
				return err
			}
		}
		s.watch.Shown(answers(cp) && waitsFor == "", r.Clock.Now())
		s.status.WaitsFor = waitsFor
	}
	due := !s.watch.Due(s.status.MissingKey != "").After(r.Clock.Now())
	rewrites := answers(cp) && s.status.Loaded == s.version && s.watch.Settled() && s.status.Rewritten == ""
	if !due && !rewrites {
		return nil
	}
	etcd, err := r.Druid.Get(ctx, r.Client, cp)
	if err != nil {
		return err
	}
	if etcd == nil || !etcd.ControlledBy(cp) {
		return errors.New("the ControlPlane has no Etcd of its own")
	}
	c, err := r.EtcdClient(ctx, etcd)
	if err != nil {
		return err
	}
	defer func() { _ = c.Close() }()
	if rewrites {
		if err := r.rewrite(ctx, cp, c, etcd.Quota().Value(), s); err != nil {
			return err
		}
	}
	if due || s.workedOff() {
		return r.look(ctx, c, secret, providers, s)
	}
	return nil
}

// ask names the first pod that does not show the file, and nothing where each one does.
func (r *EncryptionReconciler) ask(ctx context.Context, cp *lodiav1alpha1.ControlPlane, secret *corev1.Secret) (string, error) {
	kubeconfig, err := tenantclient.Kubeconfig(ctx, r.Secrets, r.Reader, cp)
	if err != nil {
		return "", err
	}
	pods := &corev1.PodList{}
	if err := r.Reader.List(ctx, pods, client.InNamespace(cp.Namespace), client.MatchingLabels{lodiav1alpha1.ControlPlaneLabel: cp.Name, lodiav1alpha1.ComponentLabel: lodiav1alpha1.APIServerComponent}); err != nil {
		return "", fmt.Errorf("list the pods of the API server: %w", err)
	}
	hash, asked := fmt.Sprintf(`"sha256:%x"`, sha256.Sum256(secret.Data[lodiav1alpha1.EncryptionConfigKey])), false
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.Spec.NodeName == "" || pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			continue
		}
		asked = true
		shown, err := r.shows(ctx, kubeconfig, pod, hash)
		switch named := "pod " + pod.Name + " on node " + pod.Spec.NodeName; {
		case err != nil:
			return named + ", which does not say what file it has: " + apistatus.Why(err), nil
		case !shown:
			return named + ", which has not loaded the file yet", nil
		}
	}
	if !asked {
		return "a pod of the API server", nil
	}
	return "", nil
}

func (r *EncryptionReconciler) shows(ctx context.Context, kubeconfig []byte, pod *corev1.Pod, hash string) (bool, error) {
	if pod.Status.PodIP == "" {
		return false, errors.New("it has no address yet")
	}
	c, err := tenantclient.NewForPod(kubeconfig, pod, tenantclient.Options{Connections: 1, Timeout: r.Timeout, Dial: r.Dial})
	if err != nil {
		return false, err
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(ctx, r.Timeout)
	defer cancel()
	// An API server of 1.37 or later answers with this metric alone, and one before with all of them.
	metrics, err := c.Get().AbsPath("/metrics").Param("name[]", loadedFile).MaxRetries(0).Stream(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = metrics.Close() }()
	lines := bufio.NewScanner(metrics)
	for lines.Scan() {
		if labels, ok := strings.CutPrefix(lines.Text(), loadedFile+"{"); ok {
			return strings.Contains(labels, ",hash="+hash), nil
		}
	}
	return false, lines.Err()
}

// look reads every Secret in etcd, and lists what is not on the first key.
func (r *EncryptionReconciler) look(ctx context.Context, c *clientv3.Client, secret *corev1.Secret, providers []apiserverv1.ProviderConfiguration, s *fileState) error {
	began := r.Clock.Now()
	_, first := encryptionkeys.Name(providers[0])
	missing, all, more := "", true, false
	var stale []staleValue
	for from, end := secretsPrefix, clientv3.GetPrefixRangeEnd(secretsPrefix); from != ""; {
		var page *clientv3.GetResponse
		if err := request(ctx, func(ctx context.Context) (err error) {
			page, err = c.Get(ctx, from, clientv3.WithRange(end), clientv3.WithLimit(lookPage))
			return err
		}); err != nil {
			return fmt.Errorf("read the Secrets in etcd: %w", err)
		}
		from = ""
		for _, value := range page.Kvs {
			name, on := string(value.GetKey()), encryptionkeys.Of(value.GetValue())
			if page.More {
				from = name + "\x00"
			}
			if on == first {
				continue
			}
			all = false
			if missing == "" && !encryptionkeys.Has(providers, on) {
				missing = on
			}
			if more = len(stale) == staleAtMost; !more {
				stale = append(stale, staleValue{key: name, size: int64(len(value.GetKey()) + len(value.GetValue()))})
			}
		}
	}
	if missing != "" {
		// The copy may be older than the file that the API servers have.
		live := &corev1.Secret{}
		if err := client.IgnoreNotFound(r.Reader.Get(ctx, client.ObjectKeyFromObject(secret), live)); err != nil {
			return fmt.Errorf("read Secret %s: %w", secret.Name, err)
		}
		if live.ResourceVersion != secret.ResourceVersion {
			return nil
		}
	}
	s.watch.Look(s.status.Loaded == s.version, began)
	s.stale, s.refused, s.more = stale, nil, more
	s.status = s.watch.Found(s.status, s.version, missing, all)
	return nil
}

// rewrite sends an empty patch for each value on the list: the API server writes what is not on its first key, though nothing changes
// (k8s.io/apiserver@v0.37.4 pkg/storage/etcd3/store.go#L562).
func (r *EncryptionReconciler) rewrite(ctx context.Context, cp *lodiav1alpha1.ControlPlane, c *clientv3.Client, quota int64, s *fileState) error {
	kubeconfig, err := tenantclient.Kubeconfig(ctx, r.Secrets, r.Reader, cp)
	if err != nil {
		return err
	}
	r.mu.Lock()
	if r.tenants == nil {
		r.tenants = tenantclient.NewClients(tenantclient.Options{Connections: 1, Timeout: r.Timeout, Dial: r.Dial})
	}
	r.mu.Unlock()
	tenant, err := r.tenants.Of(client.ObjectKeyFromObject(cp), kubeconfig)
	if err != nil {
		return err
	}
	members, err := votersOf(ctx, c)
	if err != nil {
		return err
	}
	if len(s.stale) == 0 {
		s.stale, s.refused = s.refused, nil
	}
	var written, part int64
	began, due := r.Clock.Now(), len(s.stale)
	for len(s.stale) > 0 && r.Clock.Since(began) < rewriteTime {
		value := s.stale[0]
		if written+value.size > part {
			if written > 0 {
				time.Sleep(etcdCommits)
			}
			room, err := roomIn(ctx, c, members, quota)
			if err != nil {
				return err
			}
			if value.size > room/roomParts {
				s.status.WaitsFor = "room in etcd, which is at nine tenths of its quota"
				return nil
			}
			// Another writer may take all the room meanwhile, and what this pass adds then has to fit into the last tenth.
			written, part = 0, min(room, quota/10)/roomParts
		}
		if value.why = write(ctx, tenant, value.key); value.why != "" {
			s.refused = append(s.refused, value)
		}
		written += value.size
		s.stale = s.stale[1:]
	}
	s.status.WaitsFor = ""
	switch {
	case len(s.refused) > 0:
		s.status.WaitsFor = s.refused[0].named() + ", " + s.refused[0].why
	case len(s.stale) > 0:
		s.status.WaitsFor = fmt.Sprintf("the tenant's API server, which took a minute over %d Secrets and has at least %d left", due-len(s.stale), len(s.stale))
	}
	return nil
}

// roomIn goes by the largest of the members, since each raises the alarm for all once its own file is at the quota
// (etcd@v3.5.27 server/etcdserver/quota.go#L127-L135, server/etcdserver/apply.go#L975-L982).
func roomIn(ctx context.Context, c *clientv3.Client, members []*voter, quota int64) (int64, error) {
	answered, err := ask(members, func(v *voter) (err error) {
		v.status, err = memberStatus(ctx, c, v.url)
		return err
	})
	if err != nil {
		return 0, err
	}
	room := quota
	for _, v := range answered {
		// A file can grow by five values for one: etcd writes up to four neighbours anew with it, in pages that lie together
		// (bbolt@v1.3.12 node.go#L276, db.go#L1112-L1141).
		room = min(room, quota/10*9-v.status.DbSizeInUse, (quota-v.status.DbSize)/2)
	}
	return room, nil
}

func (v staleValue) named() string { return "Secret " + strings.TrimPrefix(v.key, secretsPrefix) }

// write says why the value may still be as it was, and nothing where it is on the first key or gone.
func write(ctx context.Context, tenant *tenantclient.Client, key string) string {
	namespace, name, _ := strings.Cut(strings.TrimPrefix(key, secretsPrefix), "/")
	ctx, cancel := context.WithTimeout(ctx, rewriteTimeout)
	defer cancel()
	_, err := tenant.Do(ctx, tenant.Patch(types.MergePatchType).AbsPath("/api/v1/namespaces", namespace, "secrets", name).Param("includeObject", string(metav1.IncludeNone)).SetHeader("Accept", asTable).Body([]byte("{}")))
	var answered apierrors.APIStatus
	switch {
	case err == nil:
		return ""
	case !errors.As(err, &answered):
		return "for which the tenant's API server gives no answer: " + apistatus.Why(err)
	case answered.Status().Message == apierrors.NewNotFound(corev1.Resource("secrets"), name).Error():
		return ""
	// The Secret stays: up to 1.36 the API server looks for the Namespace first, and later where a webhook or a policy selects namespaces.
	case answered.Status().Message == apierrors.NewNotFound(corev1.Resource("namespaces"), namespace).Error():
		return "whose Namespace is gone: delete the Secret or create the Namespace again"
	}
	return "which " + tenantclient.Refused(apistatus.OfSecret(err))
}
