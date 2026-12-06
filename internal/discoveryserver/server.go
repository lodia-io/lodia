// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package discoveryserver serves the public OIDC discovery of every published
// tenant from the ConfigMaps the operator writes in the discovery namespace,
// and nothing while the admission policy that guards those writes is not in
// place.
package discoveryserver

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"

	"go.lodia.io/lodia/internal/admissionpolicy"
	"go.lodia.io/lodia/internal/discovery"
)

const (
	cacheControl = "public, max-age=3600"
	liveRetry    = time.Second
)

// The HTTP server's timeouts. idleTimeout outlasts the 600 seconds a Google
// load balancer keeps an idle connection to a backend, so that it never sends
// a request on a connection the server has just closed.
var (
	readHeaderTimeout = 5 * time.Second
	readTimeout       = 10 * time.Second
	writeTimeout      = 10 * time.Second
	idleTimeout       = 620 * time.Second
)

// Options are what a Server serves.
type Options struct {
	// URL is a base URL discovery.ValidateURL admits.
	URL           string
	Namespace     string
	ShutdownDelay time.Duration
	Log           *slog.Logger
}

// Server serves the documents of the ConfigMaps labelled lodia.io/control-plane
// in its namespace, for the issuers under its URL.
type Server struct {
	Options

	prefix string
	// policyName names the write policy and its binding.
	policyName string
	live       func(context.Context) (*admissionregistrationv1.ValidatingAdmissionPolicy, *admissionregistrationv1.ValidatingAdmissionPolicyBinding, error)

	documents, policies, bindings cache.SharedIndexInformer
	registrations                 []cache.ResourceEventHandlerRegistration

	mu   sync.Mutex
	docs map[string]*document
	seq  atomic.Uint64
	wake chan struct{}

	policy      atomic.Pointer[admissionregistrationv1.ValidatingAdmissionPolicy]
	binding     atomic.Pointer[admissionregistrationv1.ValidatingAdmissionPolicyBinding]
	decided     atomic.Bool
	terminating atomic.Bool
}

// document is a ConfigMap's last version and the version it serves, which a
// new version replaces once the policy is read live after it arrived.
type document struct {
	resourceVersion string
	pending, served *version
}

type version struct {
	resourceVersion string
	created         time.Time
	arrival         uint64
	// bodies holds each document by its path under the issuer.
	bodies map[string]string
}

// contentTypes are kube-apiserver's
// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/routes/openidmetadata.go#L95-L114).
var contentTypes = map[string]string{
	discovery.ConfigurationPath: "application/json",
	discovery.JWKSPath:          "application/jwk-set+json",
}

// New returns a Server that reads the management API server of cfg.
func New(cfg *rest.Config, o Options) (*Server, error) {
	u, err := url.Parse(o.URL)
	if err != nil {
		return nil, err
	}
	s := &Server{Options: o, prefix: u.Path, policyName: discovery.PolicyName(o.Namespace), docs: map[string]*document{}, wake: make(chan struct{}, 1)}

	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		return nil, err
	}
	if err := admissionregistrationv1.AddToScheme(scheme); err != nil {
		return nil, err
	}
	codecs := serializer.NewCodecFactory(scheme).WithoutConversion()
	client := func(apiPath string, gv schema.GroupVersion) (*rest.RESTClient, error) {
		c := rest.CopyConfig(cfg)
		c.APIPath = apiPath
		c.GroupVersion = &gv
		c.NegotiatedSerializer = codecs
		c.UserAgent = "lodia-tunnel-discovery"
		return rest.RESTClientFor(c)
	}
	core, err := client("/api", corev1.SchemeGroupVersion)
	if err != nil {
		return nil, err
	}
	admission, err := client("/apis", admissionregistrationv1.SchemeGroupVersion)
	if err != nil {
		return nil, err
	}

	labelled := func(o *metav1.ListOptions) { o.LabelSelector = discovery.ControlPlaneLabel }
	byName := func(o *metav1.ListOptions) {
		o.FieldSelector = fields.OneTermEqualSelector("metadata.name", s.policyName).String()
	}
	s.documents = cache.NewSharedIndexInformer(cache.NewFilteredListWatchFromClient(core, "configmaps", s.Namespace, labelled), &corev1.ConfigMap{}, 0, cache.Indexers{})
	s.policies = cache.NewSharedIndexInformer(cache.NewFilteredListWatchFromClient(admission, "validatingadmissionpolicies", metav1.NamespaceAll, byName), &admissionregistrationv1.ValidatingAdmissionPolicy{}, 0, cache.Indexers{})
	s.bindings = cache.NewSharedIndexInformer(cache.NewFilteredListWatchFromClient(admission, "validatingadmissionpolicybindings", metav1.NamespaceAll, byName), &admissionregistrationv1.ValidatingAdmissionPolicyBinding{}, 0, cache.Indexers{})
	if err := s.documents.SetTransform(func(obj any) (any, error) {
		if cm, ok := obj.(*corev1.ConfigMap); ok && cm.ManagedFields != nil {
			cm.ManagedFields = nil
		}
		return obj, nil
	}); err != nil {
		return nil, err
	}

	s.live = func(ctx context.Context) (*admissionregistrationv1.ValidatingAdmissionPolicy, *admissionregistrationv1.ValidatingAdmissionPolicyBinding, error) {
		policy, err := getOrNil[admissionregistrationv1.ValidatingAdmissionPolicy](ctx, admission, "validatingadmissionpolicies", s.policyName)
		if err != nil {
			return nil, nil, err
		}
		binding, err := getOrNil[admissionregistrationv1.ValidatingAdmissionPolicyBinding](ctx, admission, "validatingadmissionpolicybindings", s.policyName)
		if err != nil {
			return nil, nil, err
		}
		return policy, binding, nil
	}

	for _, add := range []struct {
		informer cache.SharedIndexInformer
		handler  cache.ResourceEventHandler
	}{
		{s.documents, cache.ResourceEventHandlerFuncs{
			AddFunc:    func(obj any) { s.arrived(obj) },
			UpdateFunc: func(_, obj any) { s.arrived(obj) },
			DeleteFunc: s.gone,
		}},
		{s.policies, latest(&s.policy)},
		{s.bindings, latest(&s.binding)},
	} {
		registration, err := add.informer.AddEventHandler(add.handler)
		if err != nil {
			return nil, err
		}
		s.registrations = append(s.registrations, registration)
	}
	return s, nil
}

// Serve serves the documents on public and the probes on probes until ctx is
// done, then fails its readiness, serves on for ShutdownDelay and stops.
func (s *Server) Serve(ctx context.Context, public, probes net.Listener) error {
	servers := map[net.Listener]*http.Server{public: newHTTPServer(s), probes: newHTTPServer(s.probes())}
	running, stop := context.WithCancel(context.WithoutCancel(ctx))
	defer stop()
	g, failed := errgroup.WithContext(running)
	for _, informer := range []cache.SharedIndexInformer{s.documents, s.policies, s.bindings} {
		g.Go(func() error {
			informer.RunWithContext(failed)
			return nil
		})
	}
	g.Go(func() error {
		s.decide(failed)
		return nil
	})
	for l, server := range servers {
		g.Go(func() error {
			if err := server.Serve(l); !errors.Is(err, http.ErrServerClosed) {
				return err
			}
			return nil
		})
	}
	g.Go(func() error {
		select {
		case <-ctx.Done():
			s.terminating.Store(true)
			select {
			case <-time.After(s.ShutdownDelay):
			case <-failed.Done():
			}
		case <-failed.Done():
		}
		stop()
		var errs []error
		for _, server := range servers {
			errs = append(errs, server.Shutdown(context.WithoutCancel(ctx)))
		}
		return errors.Join(errs...)
	})
	s.Log.InfoContext(ctx, "serving", "url", s.URL, "namespace", s.Namespace, "policy", s.policyName, "listen", public.Addr().String())
	return g.Wait()
}

func newHTTPServer(handler http.Handler) *http.Server {
	return &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       idleTimeout,
		MaxHeaderBytes:    8 << 10,
	}
}

func objectOf[T any](obj any) *T {
	o, _ := obj.(*T)
	return o
}

// latest keeps in p the object of an informer that lists one, nil once it is
// deleted.
func latest[T any](p *atomic.Pointer[T]) cache.ResourceEventHandlerFuncs {
	return cache.ResourceEventHandlerFuncs{
		AddFunc:    func(obj any) { p.Store(objectOf[T](obj)) },
		UpdateFunc: func(_, obj any) { p.Store(objectOf[T](obj)) },
		DeleteFunc: func(any) { p.Store(nil) },
	}
}

// getOrNil reads the object of resource and name, nil when it does not exist.
func getOrNil[T any, P interface {
	*T
	runtime.Object
}](ctx context.Context, c *rest.RESTClient, resource, name string) (*T, error) {
	obj := P(new(T))
	if err := c.Get().Resource(resource).Name(name).Do(ctx).Into(obj); apierrors.IsNotFound(err) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	return obj, nil
}

// arrived takes a ConfigMap's new version: refused at once when it is no
// document to serve, else pending until the policy is read live.
func (s *Server) arrived(obj any) {
	cm, ok := obj.(*corev1.ConfigMap)
	if !ok {
		return
	}
	why := discovery.Refusal(cm, s.URL)
	s.mu.Lock()
	defer s.mu.Unlock()
	doc := s.docs[cm.Name]
	if doc == nil {
		doc = &document{}
		s.docs[cm.Name] = doc
	}
	if doc.resourceVersion == cm.ResourceVersion {
		return
	}
	doc.resourceVersion = cm.ResourceVersion
	if why != "" {
		doc.pending, doc.served = nil, nil
		s.Log.Warn("document refused", "configmap", cm.Name, "resourceVersion", cm.ResourceVersion, "reason", why)
		return
	}
	doc.pending = &version{
		resourceVersion: cm.ResourceVersion,
		created:         cm.CreationTimestamp.Time,
		arrival:         s.seq.Add(1),
		bodies: map[string]string{
			discovery.ConfigurationPath: cm.Data[discovery.ConfigurationKey],
			discovery.JWKSPath:          cm.Data[discovery.JWKSKey],
		},
	}
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *Server) gone(obj any) {
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}
	cm, ok := obj.(*corev1.ConfigMap)
	if !ok {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.docs, cm.Name)
}

func (s *Server) handlersSynced() bool {
	for _, r := range s.registrations {
		if !r.HasSynced() {
			return false
		}
	}
	return true
}

// decide reads the policy and its binding live, once every handler holds its
// initial list and then after each version that arrives, and serves each
// version that arrived before the read if the policy checked its ConfigMap's
// creation.
func (s *Server) decide(ctx context.Context) {
	if !cache.WaitForCacheSync(ctx.Done(), s.handlersSynced) {
		return
	}
	for {
		upTo := s.seq.Load()
		policy, binding, err := s.live(ctx)
		if err != nil {
			s.Log.ErrorContext(ctx, "read the write policy", "policy", s.policyName, "error", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(liveRetry):
				continue
			}
		}
		s.mu.Lock()
		for name, doc := range s.docs {
			v := doc.pending
			if v == nil || v.arrival > upTo {
				continue
			}
			doc.pending = nil
			if why := discovery.Unchecked(policy, binding, v.created); why != "" {
				doc.served = nil
				s.Log.WarnContext(ctx, "document refused", "configmap", name, "resourceVersion", v.resourceVersion, "reason", "the write policy "+s.policyName+": "+why)
				continue
			}
			doc.served = v
		}
		s.mu.Unlock()
		s.decided.Store(true)
		select {
		case <-ctx.Done():
			return
		case <-s.wake:
		}
	}
}

// unready says why the server is not ready, empty when it is.
func (s *Server) unready() string {
	switch {
	case s.terminating.Load():
		return "terminating"
	case !s.decided.Load():
		return "the documents are not read yet"
	}
	if why := admissionpolicy.Unenforced(s.policy.Load(), s.binding.Load()); why != "" {
		return "the write policy " + s.policyName + ": " + why
	}
	return ""
}

func (s *Server) probes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if why := s.unready(); why != "" {
			http.Error(w, why, http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	return mux
}

// servable is the version of the document of that name to serve, nil when
// there is none: the age rule reads the watched policy and binding at each
// request, so a policy made again stops every older document at once.
func (s *Server) servable(name string) *version {
	s.mu.Lock()
	doc := s.docs[name]
	var v *version
	if doc != nil {
		v = doc.served
	}
	s.mu.Unlock()
	if v == nil || discovery.Unchecked(s.policy.Load(), s.binding.Load(), v.created) != "" {
		return nil
	}
	return v
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		notFound(w, r)
		return
	}
	tail, ok := strings.CutPrefix(r.URL.Path, s.prefix+"/")
	if !ok || len(tail) < uidLength || !isUID(tail[:uidLength]) {
		notFound(w, r)
		return
	}
	path := tail[uidLength:]
	contentType, ok := contentTypes[path]
	if !ok {
		notFound(w, r)
		return
	}
	v := s.servable(tail[:uidLength])
	if v == nil {
		notFound(w, r)
		return
	}
	body := v.bodies[path]
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Cache-Control", cacheControl)
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	_, _ = io.WriteString(w, body)
}

func notFound(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	http.NotFound(w, r)
}

const uidLength = 36

// isUID reports a UID as the API server writes it: a lowercase UUID.
func isUID(s string) bool {
	for i, r := range s {
		switch i {
		case 8, 13, 18, 23:
			if r != '-' {
				return false
			}
		default:
			if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
				return false
			}
		}
	}
	return len(s) == uidLength
}
