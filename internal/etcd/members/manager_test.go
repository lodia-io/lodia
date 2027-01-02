// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package members_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/rest"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/etcd"
	"go.lodia.io/lodia/internal/etcd/members"
	"go.lodia.io/lodia/internal/secretcache"
	"go.lodia.io/lodia/internal/testenv"
)

type counting struct {
	next      http.RoundTripper
	namespace string
	sent      *atomic.Int32
}

func (c counting) RoundTrip(request *http.Request) (*http.Response, error) {
	if _, name, namespaced := strings.Cut(request.URL.Path, "/namespaces/"); !namespaced || strings.HasPrefix(name, c.namespace+"/") {
		c.sent.Add(1)
	}
	return c.next.RoundTrip(request)
}

func TestAManagerEndsABirthThenSendsTheAPIServerNothingAndWakesForThePodAndTheStatefulSet(t *testing.T) {
	n := newTenant(t)
	mgr, err := ctrl.NewManager(role, ctrl.Options{
		Scheme: env.Scheme, Metrics: metricsserver.Options{BindAddress: "0"}, Controller: config.Controller{SkipNameValidation: new(true)},
	})
	if err != nil {
		t.Fatal(err)
	}
	var sent atomic.Int32
	counted := rest.CopyConfig(role)
	counted.Wrap(func(next http.RoundTripper) http.RoundTripper {
		return counting{next, n.in.ControlPlane.Namespace, &sent}
	})
	live, err := client.New(counted, client.Options{Scheme: env.Scheme})
	if err != nil {
		t.Fatal(err)
	}
	cached, err := client.New(counted, client.Options{Scheme: env.Scheme, Cache: &client.CacheOptions{Reader: mgr.GetCache()}})
	if err != nil {
		t.Fatal(err)
	}
	var kinds []consistency.Kind
	for _, object := range []client.Object{&lodiav1alpha1.ControlPlane{}, &appsv1.StatefulSet{}, &corev1.Pod{}, &corev1.PersistentVolumeClaim{}} {
		kinds = append(kinds, consistency.Kind{Object: object, Selector: labels.Everything()})
	}
	seen, err := consistency.New(t.Context(), env.Scheme, mgr.GetCache(), live, kinds)
	if err != nil {
		t.Fatal(err)
	}
	record := seen.Record()
	n.members = &members.Reconciler{
		Client: record.Client(cached), Reader: record.Reader(live), Record: record, Clock: clock.RealClock{},
		Etcd: &etcd.Client{Secrets: secretcache.New(mgr.GetCache(), live), Dial: n.kubelet.Dial},
	}
	if err := n.members.SetupWithManager(mgr, 1); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	ended := make(chan error, 1)
	go func() { ended <- mgr.Start(ctx) }()
	defer func() {
		cancel()
		if err := <-ended; err != nil {
			t.Errorf("the manager ends with %v", err)
		}
	}()
	for deadline := time.Now().Add(time.Minute); ; time.Sleep(50 * time.Millisecond) {
		n.run()
		if n.serves() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("after a minute the birth has not ended: %+v", n.set().Annotations)
		}
	}
	rest := func(passes int) {
		for range passes {
			result, err := n.members.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(n.in.ControlPlane)})
			if err != nil || result.RequeueAfter != time.Minute {
				t.Errorf("a pass at rest comes again after %s, %v", result.RequeueAfter, err)
			}
		}
	}
	testenv.Eventually(t, func() error {
		set := &appsv1.StatefulSet{}
		if err := mgr.GetCache().Get(t.Context(), n.key("dev-etcd"), set); err != nil {
			return err
		}
		if live := n.set().ResourceVersion; set.ResourceVersion != live {
			return fmt.Errorf("the cache has the version %s, and %s is stored", set.ResourceVersion, live)
		}
		return nil
	})
	rest(1)
	sent.Store(0)
	rest(10)
	if sent.Load() != 0 {
		t.Errorf("ten passes of a tenant at rest send %d requests", sent.Load())
	}

	const longerThanAPassAfterAChange = 2 * time.Second
	time.Sleep(longerThanAPassAfterAChange)
	pod := n.pod()
	metav1.SetMetaDataAnnotation(&pod.ObjectMeta, lodiav1alpha1.EtcdStartAnnotation, `{"id":"stray","from":"empty"}`)
	if err := env.Client.Update(t.Context(), pod); err != nil {
		t.Fatal(err)
	}
	testenv.EventuallyWithin(t, 20*time.Second, func() error {
		if word := n.word(); word != nil {
			return fmt.Errorf("its pod wakes no pass: it carries the word %s", word.ID)
		}
		return nil
	})
	time.Sleep(longerThanAPassAfterAChange)
	n.buildsANewerTemplate()
	testenv.EventuallyWithin(t, 20*time.Second, func() error {
		n.run()
		if n.pod().UID == pod.UID {
			return errors.New("its StatefulSet wakes no pass: the pod of the older template stands")
		}
		return nil
	})
}
