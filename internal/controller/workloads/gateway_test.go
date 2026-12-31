// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/buildertest"
	"go.lodia.io/lodia/internal/consistency"
	"go.lodia.io/lodia/internal/controller/controlplane"
	"go.lodia.io/lodia/internal/controller/workloads"
	"go.lodia.io/lodia/internal/envoygateway"
	"go.lodia.io/lodia/internal/fence"
	"go.lodia.io/lodia/internal/testenv"
)

const zone = "gw.example.com"

var tlsRouteKind = gatewayv1.RouteGroupKind{Group: new(gatewayv1.Group(gatewayv1.GroupName)), Kind: "TLSRoute"}

func TestAGatewayControlPlaneRunsBehindItsListener(t *testing.T) {
	cp := gatewayRunning(t)
	ns := cp.Namespace
	expectEndpoint(t, cp, lodiav1alpha1.EndpointStatus{
		APIServer:    lodiav1alpha1.HostPort{Host: "api.dev." + zone, Port: 443},
		Konnectivity: lodiav1alpha1.HostPort{Host: "konnectivity.dev." + zone, Port: 443},
		InCluster:    lodiav1alpha1.HostPort{Host: "240.0.0.1", Port: 6443},
		Tunnel:       lodiav1alpha1.HostPort{Host: "tunnel.dev." + zone, Port: 443},
	})
	if c := routesReady(t, cp); c.Message != "every route is Accepted by Gateway "+ns+"/shared" {
		t.Errorf("RoutesReady says %q", c.Message)
	}

	before := generationsOf(t, cp)
	buildertest.DeleteSecret(t, k8s, cp, lodiav1alpha1.TunnelServingSecret.Name(cp.Name))
	trusted := replaceCA(t, cp, "tunnel")
	reconcileNow(t, cp)
	secretOf(t, cp, lodiav1alpha1.TunnelServingSecret)
	bundle := secretOf(t, cp, lodiav1alpha1.TunnelCASecret)
	if got := bundle.Data[lodiav1alpha1.CACertKey]; !bytes.Contains(got, trusted) || len(got) == len(trusted) {
		t.Errorf("the tunnel's CA bundle is\n%s\nafter its CA was replaced, want the one before and\n%s", got, trusted)
	}
	if after := generationsOf(t, cp); !maps.Equal(after, before) {
		t.Errorf("a new tunnel CA and a renewal of the tunnel's Secrets, which the sidecar reloads, rolled %v to %v", before, after)
	}
	bundle.Annotations[lodiav1alpha1.RestartTimeAnnotation] = firstReduction
	if err := k8s.Update(t.Context(), bundle); err != nil {
		t.Fatal(err)
	}
	eventuallyReduces(t, cp, firstReduction)

	gw := &gatewayv1.Gateway{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: "shared"}, gw); err != nil {
		t.Fatal(err)
	}
	setListenerStatus(t, gw, listenerStatus([]gatewayv1.RouteGroupKind{{Kind: "TLSRoute"}}, metav1.ConditionTrue, metav1.ConditionTrue, "Accepted"))
	reconcileNow(t, cp)
	if err := expectRoutes(cp, metav1.ConditionTrue, lodiav1alpha1.ReasonAccepted); err != nil {
		t.Errorf("with a listener that takes TLSRoutes, Accepted and Programmed: %v", err)
	}
}

func TestTheAdvertiseAddressAndTheListenersPortArePublished(t *testing.T) {
	ns := namespace(t)
	createGateway(t, ns, passthrough("tls", "*."+zone, 8443))
	cp := createNamed(t, ns, "dev", onGateway(ns, "dev"), func(spec *lodiav1alpha1.ControlPlaneSpec) {
		spec.APIServer = &lodiav1alpha1.APIServer{AdvertiseAddress: "198.51.100.7"}
	})
	inputsReady(t, cp)
	testenv.Eventually(t, func() error {
		return expectEndpointIs(cp, lodiav1alpha1.EndpointStatus{
			APIServer:    lodiav1alpha1.HostPort{Host: "api.dev." + zone, Port: 8443},
			Konnectivity: lodiav1alpha1.HostPort{Host: "konnectivity.dev." + zone, Port: 8443},
			InCluster:    lodiav1alpha1.HostPort{Host: "198.51.100.7", Port: 6443},
			Tunnel:       lodiav1alpha1.HostPort{Host: "tunnel.dev." + zone, Port: 8443},
		})
	})
	expectFlags(t, eventuallyDeployment(t, cp, "kube-apiserver").Spec.Template.Spec.Containers[0].Command, "--advertise-address=198.51.100.7",
		"--service-account-issuer="+defaultIssuer, "--service-account-jwks-uri="+defaultIssuer+"/openid/v1/jwks")
}

func TestEveryListenerCheckIsGatewayUnsupported(t *testing.T) {
	terminate := passthrough("tls", "*."+zone, 443)
	terminate.TLS = &gatewayv1.ListenerTLSConfig{Mode: new(gatewayv1.TLSModeTerminate), CertificateRefs: []gatewayv1.SecretObjectReference{{Name: "serving"}}}
	http := gatewayv1.Listener{Name: "tls", Port: 443, Protocol: gatewayv1.HTTPProtocolType, Hostname: new(gatewayv1.Hostname("*." + zone))}
	tls := []gatewayv1.RouteGroupKind{tlsRouteKind}
	for name, c := range map[string]struct {
		listener gatewayv1.Listener
		status   *gatewayv1.ListenerStatus
		message  string
	}{
		"no listener of that name": {passthrough("other", "*."+zone, 443), nil, "does not exist"},
		"another protocol":         {http, nil, "has protocol HTTP, not TLS"},
		"Terminate mode":           {terminate, nil, "is not in Passthrough mode"},
		"a wildcard that does not cover the hostnames": {passthrough("tls", "*.elsewhere.example.com", 443), nil,
			"has the hostname *.elsewhere.example.com, which does not cover api.dev." + zone},
		"one name, not all three": {passthrough("tls", "api.dev."+zone, 443), nil, "has the hostname api.dev." + zone + ", which does not cover konnectivity.dev." + zone},
		"supportedKinds without TLSRoute": {passthrough("tls", "*."+zone, 443),
			new(listenerStatus([]gatewayv1.RouteGroupKind{{Kind: "HTTPRoute"}}, metav1.ConditionTrue, metav1.ConditionTrue, "Accepted")), "does not take TLSRoutes, by its status"},
		"TLSRoute of another group": {passthrough("tls", "*."+zone, 443),
			new(listenerStatus([]gatewayv1.RouteGroupKind{{Group: new(gatewayv1.Group("example.com")), Kind: "TLSRoute"}}, metav1.ConditionTrue, metav1.ConditionTrue, "Accepted")), "does not take TLSRoutes, by its status"},
		"no supportedKinds": {passthrough("tls", "*."+zone, 443),
			new(listenerStatus(nil, metav1.ConditionTrue, metav1.ConditionTrue, "Accepted")), "does not take TLSRoutes, by its status"},
		"not Accepted": {passthrough("tls", "*."+zone, 443),
			new(listenerStatus(tls, metav1.ConditionFalse, metav1.ConditionTrue, "PortUnavailable")), "is not Accepted: PortUnavailable"},
		"not Programmed": {passthrough("tls", "*."+zone, 443),
			new(listenerStatus(tls, metav1.ConditionTrue, metav1.ConditionFalse, "Invalid")), "is not Programmed: Invalid"},
	} {
		t.Run(name, func(t *testing.T) {
			ns := namespace(t)
			gw := createGateway(t, ns, c.listener)
			if c.status != nil {
				setListenerStatus(t, gw, *c.status)
			}
			cp := createNamed(t, ns, "dev", onGateway(ns, "dev"))
			testenv.Eventually(t, func() error {
				if err := expectRoutes(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonGatewayUnsupported); err != nil {
					return err
				}
				return expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForEndpoint)
			})
			if got, want := routesReady(t, cp).Message, "listener tls of Gateway "+ns+"/shared "+c.message; got != want {
				t.Errorf("RoutesReady says %q, want %q", got, want)
			}
			if got, want := condition(t, cp).Message, "no endpoint until listener tls of Gateway "+ns+"/shared can take the routes, which RoutesReady says"; got != want {
				t.Errorf("APIServerReady says %q, want %q", got, want)
			}
			if e := get(t, cp).Status.Endpoint; e != (lodiav1alpha1.EndpointStatus{}) {
				t.Errorf("status.endpoint is %+v", e)
			}
			expectNoRoutes(t, cp)
			if result := reconcileNow(t, cp); result.RequeueAfter != time.Minute {
				t.Errorf("requeue after %s, want a minute", result.RequeueAfter)
			}
		})
	}
}

func TestAListenersStatusAloneBringsAPass(t *testing.T) {
	cp := gatewayRunning(t)
	gw := gatewayOf(t, cp)
	published := get(t, cp).Status.Endpoint
	quiet(t, cp)
	setListenerStatus(t, gw, listenerStatus([]gatewayv1.RouteGroupKind{tlsRouteKind}, metav1.ConditionTrue, metav1.ConditionFalse, "Pending"))
	testenv.Eventually(t, func() error { return expectRoutes(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonGatewayUnsupported) })
	if c := routesReady(t, cp); !strings.HasSuffix(c.Message, "is not Programmed: Pending") {
		t.Errorf("RoutesReady says %q", c.Message)
	}
	expectEndpoint(t, cp, published)
	setListenerStatus(t, gw, listenerStatus([]gatewayv1.RouteGroupKind{tlsRouteKind}, metav1.ConditionTrue, metav1.ConditionTrue, "Programmed"))
	testenv.Eventually(t, func() error { return expectRoutes(cp, metav1.ConditionTrue, lodiav1alpha1.ReasonAccepted) })
}

func TestAGatewayCreatedLaterBringsThePass(t *testing.T) {
	ns := namespace(t)
	cp := createNamed(t, ns, "dev", onGateway(ns, "dev"))
	testenv.Eventually(t, func() error {
		if err := expectRoutes(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonGatewayNotFound); err != nil {
			return err
		}
		return expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonWaitingForEndpoint)
	})
	if c := routesReady(t, cp); c.Message != "Gateway "+ns+"/shared does not exist" {
		t.Errorf("RoutesReady says %q", c.Message)
	}
	if svc := getService(t, cp); svc.Spec.Type != corev1.ServiceTypeClusterIP {
		t.Errorf("the Service is %s", svc.Spec.Type)
	}
	quiet(t, cp)
	createGateway(t, ns)
	testenv.Eventually(t, func() error {
		if err := expectRoutes(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonRouteNotAccepted); err != nil {
			return err
		}
		if e := get(t, cp).Status.Endpoint; e == (lodiav1alpha1.EndpointStatus{}) || e.Tunnel == (lodiav1alpha1.HostPort{}) {
			return fmt.Errorf("status.endpoint is %+v", e)
		}
		return nil
	})
	want := "TLSRoute dev-kube-apiserver has no status from Gateway " + ns + "/shared yet; TLSRoute dev-konnectivity has no status from Gateway " + ns + "/shared yet; TLSRoute dev-tunnel has no status from Gateway " + ns + "/shared yet"
	if c := routesReady(t, cp); c.Message != want {
		t.Errorf("RoutesReady says %q, want %q", c.Message, want)
	}
}

func TestARouteNotAcceptedSaysTheGatewaysReason(t *testing.T) {
	cp := gatewayRunning(t)
	route := tlsRoute(t, cp.Namespace, "dev-konnectivity")
	setRouteStatus(t, route, metav1.ConditionTrue, metav1.ConditionFalse, "BackendNotFound", route.Generation)
	testenv.Eventually(t, func() error { return expectRoutes(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonRouteNotAccepted) })
	if c := routesReady(t, cp); c.Message != "TLSRoute dev-konnectivity is not ResolvedRefs by Gateway "+cp.Namespace+"/shared: BackendNotFound" {
		t.Errorf("RoutesReady says %q", c.Message)
	}
	setRouteStatus(t, route, metav1.ConditionFalse, metav1.ConditionTrue, "NotAllowedByListeners", route.Generation)
	testenv.Eventually(t, func() error {
		if c := routesReady(t, cp); c.Message != "TLSRoute dev-konnectivity is not Accepted by Gateway "+cp.Namespace+"/shared: NotAllowedByListeners" {
			return fmt.Errorf("RoutesReady says %q", c.Message)
		}
		return nil
	})
	testenv.Eventually(t, func() error {
		fresh := tlsRoute(t, route.Namespace, route.Name)
		if err := writeRouteStatus(fresh, metav1.ConditionTrue, metav1.ConditionTrue, "Accepted", fresh.Generation); err != nil {
			return err
		}
		fresh = tlsRoute(t, route.Namespace, route.Name)
		fresh.Status.Parents[0].ParentRef.SectionName = new(gatewayv1.SectionName("other"))
		return k8s.Status().Update(t.Context(), fresh)
	})
	testenv.Eventually(t, func() error {
		if c := routesReady(t, cp); c.Message != "TLSRoute dev-konnectivity has no status from Gateway "+cp.Namespace+"/shared yet" {
			return fmt.Errorf("with the status of another listener alone, RoutesReady says %q", c.Message)
		}
		return nil
	})
	setRouteStatus(t, route, metav1.ConditionTrue, metav1.ConditionTrue, "Accepted", route.Generation-1)
	testenv.Eventually(t, func() error {
		want := fmt.Sprintf("TLSRoute dev-konnectivity's Accepted from Gateway %s/shared describes generation %d, not %d", cp.Namespace, route.Generation-1, route.Generation)
		if c := routesReady(t, cp); c.Message != want {
			return fmt.Errorf("RoutesReady says %q, want %q", c.Message, want)
		}
		return nil
	})
	if err := expectCondition(cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady); err != nil {
		t.Error(err)
	}
}

func TestRoutesWithoutReadyEndpointsAreResolvedWhileTheAPIServerIsUnavailable(t *testing.T) {
	ns := namespace(t)
	createGateway(t, ns)
	cp := createNamed(t, ns, "dev", onGateway(ns, "dev"))
	inputsReady(t, cp)
	for _, name := range routeNames(cp) {
		testenv.Eventually(t, func() error {
			route := tlsRouteOrNil(t, ns, name)
			if route == nil {
				return fmt.Errorf("no TLSRoute %s yet", name)
			}
			return writeRouteStatus(route, metav1.ConditionTrue, metav1.ConditionFalse, "EndpointsNotFound", route.Generation)
		})
	}
	testenv.Eventually(t, func() error {
		if err := expectRoutes(cp, metav1.ConditionTrue, lodiav1alpha1.ReasonAccepted); err != nil {
			return err
		}
		return expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable)
	})

	route := tlsRoute(t, ns, "dev-konnectivity")
	expectMessage := func(want string) {
		t.Helper()
		testenv.Eventually(t, func() error {
			if err := expectRoutes(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonRouteNotAccepted); err != nil {
				return err
			}
			if c := routesReady(t, cp); c.Message != want {
				return fmt.Errorf("RoutesReady says %q, want %q", c.Message, want)
			}
			return nil
		})
	}
	testenv.Eventually(t, func() error {
		fresh := tlsRoute(t, ns, route.Name)
		if err := writeRouteStatus(fresh, metav1.ConditionTrue, metav1.ConditionFalse, "EndpointsNotFound", fresh.Generation); err != nil {
			return err
		}
		fresh = tlsRoute(t, ns, route.Name)
		fresh.Status.Parents[0].Conditions[1].ObservedGeneration = fresh.Generation - 1
		return k8s.Status().Update(t.Context(), fresh)
	})
	expectMessage(fmt.Sprintf("TLSRoute dev-konnectivity's ResolvedRefs from Gateway %s/shared describes generation %d, not %d", ns, route.Generation-1, route.Generation))
	setRouteStatus(t, route, metav1.ConditionTrue, metav1.ConditionUnknown, "EndpointsNotFound", route.Generation)
	expectMessage("TLSRoute dev-konnectivity is not ResolvedRefs by Gateway " + ns + "/shared: EndpointsNotFound")
	setRouteStatus(t, route, metav1.ConditionFalse, metav1.ConditionTrue, "EndpointsNotFound", route.Generation)
	expectMessage("TLSRoute dev-konnectivity is not Accepted by Gateway " + ns + "/shared: EndpointsNotFound")
}

func TestWithoutTheGatewayAPIServedAGatewayControlPlaneIsUnsupported(t *testing.T) {
	pass := func(t *testing.T, cp *lodiav1alpha1.ControlPlane) *lodiav1alpha1.ControlPlane {
		t.Helper()
		var left *lodiav1alpha1.ControlPlane
		notServed := errors.New("the Gateway API is not served")
		blind := interceptor.NewClient(k8s, interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				switch obj.(type) {
				case *gatewayv1.Gateway, *gatewayv1.TLSRoute:
					return notServed
				}
				return c.Get(ctx, key, obj, opts...)
			},
			List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				switch list.(type) {
				case *gatewayv1.GatewayList, *gatewayv1.TLSRouteList:
					return notServed
				}
				return c.List(ctx, list, opts...)
			},
		})
		r := operatorAt(leaving(blind, &left), revision)
		r.Reader, r.Parts.GatewayAPI = blind, false
		passOf(t, buildertest.Drive(r), cp)
		if left == nil {
			t.Fatal("the pass wrote no status")
		}
		c := meta.FindStatusCondition(left.Status.Conditions, lodiav1alpha1.ConditionRoutesReady)
		want := "the management cluster did not serve TLSRoute and Gateway at gateway.networking.k8s.io/v1 when the operator started, the only time it looks: restart the operator once they are served"
		if c == nil || c.Status != metav1.ConditionFalse || c.Reason != lodiav1alpha1.ReasonGatewayUnsupported || c.Message != want {
			t.Errorf("RoutesReady is %+v", c)
		}
		return left
	}
	t.Run("a new ControlPlane", func(t *testing.T) {
		ns := namespace(t)
		cp := createNamed(t, ns, "dev", onGateway(ns, "dev"))
		testenv.Eventually(t, func() error { return expectRoutes(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonGatewayNotFound) })
		left := pass(t, cp)
		if c := meta.FindStatusCondition(left.Status.Conditions, lodiav1alpha1.ConditionAPIServerReady); c == nil || c.Reason != lodiav1alpha1.ReasonWaitingForEndpoint {
			t.Errorf("APIServerReady is %+v", c)
		}
		if left.Status.Endpoint != (lodiav1alpha1.EndpointStatus{}) {
			t.Errorf("status.endpoint is %+v", left.Status.Endpoint)
		}
	})
	t.Run("a published endpoint after a restart", func(t *testing.T) {
		cp := gatewayRunning(t)
		published := get(t, cp).Status.Endpoint
		left := pass(t, cp)
		if !equality.Semantic.DeepEqual(left.Status.Endpoint, published) {
			t.Errorf("status.endpoint is %+v, want the published %+v", left.Status.Endpoint, published)
		}
		if c := meta.FindStatusCondition(left.Status.Conditions, lodiav1alpha1.ConditionAPIServerReady); c == nil || c.Reason != lodiav1alpha1.ReasonReady {
			t.Errorf("APIServerReady is %+v", c)
		}
	})
}

func TestAPublishedEndpointStays(t *testing.T) {
	cp := gatewayRunning(t)
	ns := cp.Namespace
	published := get(t, cp).Status.Endpoint
	written := resourceVersions(t, ns, &gatewayv1.TLSRouteList{})
	kept := func(t *testing.T, routes, apiServerReady string, message string) {
		t.Helper()
		testenv.Eventually(t, func() error {
			if err := expectRoutesAt(cp, routes); err != nil {
				return err
			}
			if c := condition(t, cp); c.Reason != apiServerReady {
				return fmt.Errorf("APIServerReady is %+v, want %s", c, apiServerReady)
			}
			return nil
		})
		if message != "" {
			if c := routesReady(t, cp); c.Message != message {
				t.Errorf("RoutesReady says %q, want %q", c.Message, message)
			}
		}
		expectEndpoint(t, cp, published)
		if after := resourceVersions(t, ns, &gatewayv1.TLSRouteList{}); fmt.Sprint(after) != fmt.Sprint(written) {
			t.Errorf("the routes were written: %v, then %v", written, after)
		}
	}
	listener := "listener tls of Gateway " + ns + "/shared "
	t.Run("the listener moves port", func(t *testing.T) {
		changeGateway(t, cp, func(gw *gatewayv1.Gateway) { gw.Spec.Listeners[0].Port = 8443 })
		kept(t, lodiav1alpha1.ReasonGatewayUnsupported, lodiav1alpha1.ReasonReady, listener+"is at port 8443, and the endpoint, which never moves, was published at port 443")
		changeGateway(t, cp, func(gw *gatewayv1.Gateway) { gw.Spec.Listeners[0].Port = 443 })
		kept(t, lodiav1alpha1.ReasonAccepted, lodiav1alpha1.ReasonReady, "")
	})
	t.Run("the listener goes", func(t *testing.T) {
		changeGateway(t, cp, func(gw *gatewayv1.Gateway) { gw.Spec.Listeners[0].Name = "renamed" })
		kept(t, lodiav1alpha1.ReasonGatewayUnsupported, lodiav1alpha1.ReasonReady, listener+"does not exist")
		changeGateway(t, cp, func(gw *gatewayv1.Gateway) { gw.Spec.Listeners[0].Name = "tls" })
		kept(t, lodiav1alpha1.ReasonAccepted, lodiav1alpha1.ReasonReady, "")
	})
	t.Run("the Gateway goes", func(t *testing.T) {
		if err := k8s.Delete(t.Context(), gatewayOf(t, cp)); err != nil {
			t.Fatal(err)
		}
		kept(t, lodiav1alpha1.ReasonGatewayNotFound, lodiav1alpha1.ReasonReady, "Gateway "+ns+"/shared does not exist")
		createGateway(t, ns)
		kept(t, lodiav1alpha1.ReasonAccepted, lodiav1alpha1.ReasonReady, "")
	})
	t.Run("the Service is held", func(t *testing.T) {
		before := routesReady(t, cp)
		changeService(t, cp, func(svc *corev1.Service) { svc.OwnerReferences = []metav1.OwnerReference{foreignController()} })
		kept(t, lodiav1alpha1.ReasonAccepted, lodiav1alpha1.ReasonObjectsControlledElsewhere, "")
		if after := routesReady(t, cp); !equality.Semantic.DeepEqual(after, before) {
			t.Errorf("RoutesReady moved from %+v to %+v", before, after)
		}
		changeService(t, cp, func(svc *corev1.Service) { svc.OwnerReferences = nil })
		testenv.Eventually(t, func() error {
			reconcileNow(t, cp)
			return expectCondition(cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady)
		})
		kept(t, lodiav1alpha1.ReasonAccepted, lodiav1alpha1.ReasonReady, "")
	})
	t.Run("the Service is refused", func(t *testing.T) {
		pause(t, cp)
		passOf(t, operatorAt(unpaused(), revision), cp)
		binding := refuse(t, ns, "", "services", "dev-kube-apiserver", getService(t, cp))
		r := operatorAt(unpaused(), revision)
		if err := heldPass(t, r, cp); !apistatus.Refused(err) {
			t.Errorf("a pass whose Service is refused returned %v, want the refusal", err)
		}
		kept(t, lodiav1alpha1.ReasonAccepted, lodiav1alpha1.ReasonRefused, "")
		if err := k8s.Delete(t.Context(), binding); err != nil {
			t.Fatal(err)
		}
		testenv.Eventually(t, func() error { return heldPass(t, r, cp) })
		kept(t, lodiav1alpha1.ReasonAccepted, lodiav1alpha1.ReasonReady, "")
	})
}

func TestAYoungerControlPlaneDeletesOnlyTheRoutesItControls(t *testing.T) {
	ns := namespace(t)
	createGateway(t, ns)
	a := createNamed(t, ns, "a", onGateway(ns, "same"))
	testenv.Eventually(t, func() error { return expectRoutes(a, metav1.ConditionFalse, lodiav1alpha1.ReasonRouteNotAccepted) })
	b := createNamed(t, ns, "b", onGateway(ns, "same"))
	controlled := handmade(t, ns, "b-kube-apiserver", "api.same."+zone, ns, "tls", controllerOf(b))
	orphan := handmade(t, ns, "b-konnectivity", "konnectivity.same."+zone, ns, "tls")
	foreign := handmade(t, ns, "b-tunnel", "tunnel.same."+zone, ns, "tls", foreignController())
	policy := &envoygateway.BackendTrafficPolicy{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "b-konnectivity", Labels: map[string]string{lodiav1alpha1.ControlPlaneLabel: b.Name}, OwnerReferences: []metav1.OwnerReference{controllerOf(b)}},
		Spec:       envoygateway.BackendTrafficPolicySpec{TargetRefs: []gatewayv1.LocalPolicyTargetReference{{Group: gatewayv1.GroupName, Kind: "TLSRoute", Name: "b-konnectivity"}}},
	}
	if err := k8s.Create(t.Context(), policy); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		if err := expectRoutes(b, metav1.ConditionFalse, lodiav1alpha1.ReasonHostnameConflict); err != nil {
			return err
		}
		if tlsRouteOrNil(t, ns, controlled.Name) != nil {
			return errors.New("the route b controls is still there")
		}
		if policyOrNil(t, b) != nil {
			return errors.New("the policy b controls is still there")
		}
		return nil
	})
	want := fmt.Sprintf("hostnames named first on Gateway %s/shared by another ControlPlane: api.same.%s by ControlPlane %s/a (UID %s), konnectivity.same.%s by ControlPlane %s/a (UID %s), tunnel.same.%s by ControlPlane %s/a (UID %s); no route of this ControlPlane is applied until they are free",
		ns, zone, ns, a.UID, zone, ns, a.UID, zone, ns, a.UID)
	if c := routesReady(t, b); c.Message != want {
		t.Errorf("RoutesReady says %q, want %q", c.Message, want)
	}
	for _, kept := range []*gatewayv1.TLSRoute{orphan, foreign} {
		if tlsRouteOrNil(t, ns, kept.Name) == nil {
			t.Errorf("TLSRoute %s, which b does not control, was deleted", kept.Name)
		}
	}
	for _, name := range []string{"a-kube-apiserver", "a-konnectivity", "a-tunnel"} {
		if tlsRouteOrNil(t, ns, name) == nil {
			t.Errorf("the owner's TLSRoute %s is missing", name)
		}
	}
	quiet(t, b)
	if err := k8s.Delete(t.Context(), a); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		if c := routesReady(t, b); !strings.HasPrefix(c.Message, "hostname api.same."+zone+" is held by TLSRoute "+ns+"/a-kube-apiserver") {
			return fmt.Errorf("once the owner is gone, RoutesReady says %q", c.Message)
		}
		return nil
	})
}

func TestAHolderOnAnotherListenerOfThePort(t *testing.T) {
	ns := namespace(t)
	createGateway(t, ns, passthrough("tls", "*."+zone, 443), passthrough("exact", "api.h."+zone, 443))
	other := namespace(t)
	holder := handmade(t, other, "holder", "*."+zone, ns, "exact")
	managerSees(t, holder, handmade(t, other, "wildcard", "*."+zone, ns, "tls"))
	cp := createNamed(t, ns, "h", onGateway(ns, "h"))
	testenv.Eventually(t, func() error { return expectRoutes(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonHostnameConflict) })
	want := "hostname api.h." + zone + " is held by TLSRoute " + other + "/holder on Gateway " + ns + "/shared, and gets a route here once that one is gone; " +
		"TLSRoute h-konnectivity has no status from Gateway " + ns + "/shared yet; TLSRoute h-tunnel has no status from Gateway " + ns + "/shared yet"
	if c := routesReady(t, cp); c.Message != want {
		t.Errorf("RoutesReady says %q, want %q", c.Message, want)
	}
	if tlsRouteOrNil(t, ns, "h-kube-apiserver") != nil {
		t.Error("a route was written for a hostname another route holds")
	}
	quiet(t, cp)
	if err := k8s.Delete(t.Context(), holder); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		if tlsRouteOrNil(t, ns, "h-kube-apiserver") == nil {
			return errors.New("no h-kube-apiserver yet")
		}
		return nil
	})
}

func TestARouteEditedAwayFromAHostnameReleasesIt(t *testing.T) {
	ns := namespace(t)
	createGateway(t, ns)
	other := namespace(t)
	holder := handmade(t, other, "holder", "api.e."+zone, ns, "tls")
	managerSees(t, holder)
	cp := createNamed(t, ns, "e", onGateway(ns, "e"))
	testenv.Eventually(t, func() error { return expectRoutes(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonHostnameConflict) })
	quiet(t, cp)
	testenv.Eventually(t, func() error {
		fresh := tlsRoute(t, other, holder.Name)
		fresh.Spec.Hostnames = []gatewayv1.Hostname{"elsewhere." + zone}
		return k8s.Update(t.Context(), fresh)
	})
	testenv.Eventually(t, func() error {
		if tlsRouteOrNil(t, ns, "e-kube-apiserver") == nil {
			return errors.New("no e-kube-apiserver yet")
		}
		return nil
	})
}

func TestTwoConcurrentCreationsOfOneHostnameYieldOneRoute(t *testing.T) {
	ns := namespace(t)
	a := createNamed(t, ns, "a", onGateway(ns, "race"))
	b := createNamed(t, ns, "b", onGateway(ns, "race"))
	gw := sharedGateway(ns)
	var looks, checks atomic.Int32
	cache := interceptor.NewClient(lackingRoutes(t, k8s), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			switch o := obj.(type) {
			case *gatewayv1.Gateway:
				gw.DeepCopyInto(o)
				return nil
			case *gatewayv1.TLSRoute:
				looks.Add(1)
			}
			return c.Get(ctx, key, obj, opts...)
		},
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*lodiav1alpha1.ControlPlaneList); ok {
				return nil
			}
			err := c.List(ctx, list, opts...)
			if _, ok := list.(*gatewayv1.TLSRouteList); ok && checks.Add(1) == 1 {
				if !waitFor(time.Minute, func() bool { return looks.Load() >= 2 }) {
					t.Error("no second pass came to the hostname while the first was about to write its route")
				}
				waitFor(2*time.Second, func() bool { return checks.Load() >= 2 })
			}
			return err
		},
	})
	r := operatorAt(cache, revision)
	var lists atomic.Int32
	r.Reader = countingLists(&lists)
	buildertest.Drive(r)
	reconcileAtOnce(t, r, a, b)
	expectOneRouteEach(t, ns, "race")
	if n := lists.Load(); n != 0 {
		t.Errorf("the passes read the routes without the cache %d times, want none", n)
	}
}

func TestAfterALostWriteTheNextWriteOfItsHostnameFindsItOnTheAPIServer(t *testing.T) {
	ns := namespace(t)
	createGateway(t, ns)
	a := pausedOnGateway(t, namespace(t), "a", onGateway(ns, "lost"))
	b := pausedOnGateway(t, namespace(t), "b", onGateway(ns, "lost"))
	expectAFenceOfItsOwn(t, "api.lost."+zone, "konnectivity.lost."+zone, "tunnel.lost."+zone)
	unanswered := errors.New("injected: the connection broke")
	landed, looked, ended := make(chan struct{}), make(chan struct{}), make(chan struct{})
	land, look := sync.OnceFunc(func() { close(landed) }), sync.OnceFunc(func() { close(looked) })
	landing := interceptor.NewClient(unpaused(), interceptor.Funcs{Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
		err := c.Apply(ctx, obj, opts...)
		if err == nil && kindOf(t, obj) == "TLSRoute" && keyOf(t, obj).Name == "a-kube-apiserver" {
			land()
			select {
			case <-looked:
				time.Sleep(100 * time.Millisecond)
			case <-ctx.Done():
			}
			return unanswered
		}
		return err
	}})
	cache := interceptor.NewClient(lackingRoutes(t, landing), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*gatewayv1.TLSRoute); ok && key.Name == "b-kube-apiserver" {
				look()
			}
			return c.Get(ctx, key, obj, opts...)
		},
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*lodiav1alpha1.ControlPlaneList); ok {
				return nil
			}
			return c.List(ctx, list, opts...)
		},
	})
	r := operatorAt(cache, revision)
	var lists atomic.Int32
	r.Reader = interceptor.NewClient(k8s, interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		if _, ok := list.(*gatewayv1.TLSRouteList); ok && lists.Add(1) == 1 {
			select {
			case <-ended:
			case <-ctx.Done():
			}
			return unanswered
		}
		return c.List(ctx, list, opts...)
	}})
	buildertest.Drive(r)
	buildertest.Decide(t, r, a)
	var lost error
	go func() {
		defer close(ended)
		_, lost = r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(a)})
	}()
	select {
	case <-landed:
	case <-ended:
		t.Fatalf("the pass ended before it wrote its route: %v", lost)
	}

	if err := heldPass(t, r, b); !errors.Is(err, unanswered) || lists.Load() != 1 {
		t.Errorf("a pass that waited for the write that was lost, and whose list of the routes without the cache failed, returned %v after %d such lists, want its error after one", err, lists.Load())
	}
	expectNoRoutes(t, b)
	<-ended
	if !errors.Is(lost, unanswered) {
		t.Fatalf("the pass whose route's write got no answer returned %v", lost)
	}

	passOf(t, r, b)
	expectNoRoutes(t, b)
	if err := expectRoutes(b, metav1.ConditionFalse, lodiav1alpha1.ReasonHostnameConflict); err != nil {
		t.Error(err)
	}
	want := "hostname api.lost." + zone + " is held by TLSRoute " + a.Namespace + "/a-kube-apiserver on Gateway " + ns + "/shared, and gets a route here once that one is gone"
	if c := routesReady(t, b); c == nil || !strings.HasPrefix(c.Message, want) {
		t.Errorf("RoutesReady is %+v, want it to begin with %q", c, want)
	}
	if n := lists.Load(); n != 2 {
		t.Errorf("two passes after the lost write read the routes without the cache %d times, want once each, for that hostname alone", n)
	}
}

func TestARoutesWriteThatHangsHoldsUpNoTenantWithOtherHostnames(t *testing.T) {
	ns := namespace(t)
	createGateway(t, ns)
	a := pausedOnGateway(t, ns, "a", onGateway(ns, "hung"))
	b := pausedOnGateway(t, ns, "b", onGateway(ns, "free"))
	expectAFenceOfItsOwn(t, "api.hung."+zone, "api.free."+zone, "konnectivity.free."+zone, "tunnel.free."+zone)
	hangs, answered := make(chan struct{}), make(chan struct{})
	hang, answer := sync.OnceFunc(func() { close(hangs) }), sync.OnceFunc(func() { close(answered) })
	defer answer()
	r := operatorAt(interceptor.NewClient(unpaused(), interceptor.Funcs{Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
		if kindOf(t, obj) == "TLSRoute" && keyOf(t, obj).Name == "a-kube-apiserver" {
			hang()
			<-answered
		}
		return c.Apply(ctx, obj, opts...)
	}}), revision)
	buildertest.Decide(t, r, a)
	done := make(chan error, 1)
	go func() {
		_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(a)})
		done <- err
	}()
	select {
	case <-hangs:
	case err := <-done:
		t.Fatalf("the pass ended before it wrote its route: %v", err)
	case <-time.After(time.Minute):
		t.Fatal("the pass has not come to its route's write after a minute")
	}

	passOf(t, r, b)
	for _, name := range routeNames(b) {
		if tlsRouteOrNil(t, ns, name) == nil {
			t.Errorf("no TLSRoute %s after its pass beside a write that hangs", name)
		}
	}
	answer()
	if err := <-done; err != nil {
		t.Errorf("the pass whose write hung returned %v once it was answered", err)
	}
}

func expectAFenceOfItsOwn(t *testing.T, hostname string, others ...string) {
	t.Helper()
	var fences fence.ByName
	for _, other := range others {
		if fences.Of(other) == fences.Of(hostname) {
			t.Fatalf("%s and %s fall on one fence: take names that do not", hostname, other)
		}
	}
}

func countingLists(n *atomic.Int32) client.Reader {
	return interceptor.NewClient(k8s, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*gatewayv1.TLSRouteList); ok {
				n.Add(1)
			}
			return c.List(ctx, list, opts...)
		},
	})
}

func TestAWriteFindsWhoHoldsItsHostnameInTheCacheAloneWhateverItsLag(t *testing.T) {
	ns := namespace(t)
	first := createNamed(t, ns, "first", onGateway(ns, "first"))
	a := createNamed(t, ns, "a", onGateway(ns, "lagging"))
	b := createNamed(t, ns, "b", onGateway(ns, "lagging"))
	c := createNamed(t, ns, "c", onGateway(ns, "kept"))
	d := createNamed(t, ns, "d", onGateway(ns, "wild"))
	for i := range 20 {
		handmade(t, ns, fmt.Sprintf("bystander-%d", i), fmt.Sprintf("api.bystander-%d.%s", i, zone), ns, "tls")
	}
	gw := sharedGateway(ns)
	gw.Spec.Listeners = append(gw.Spec.Listeners, passthrough("exact", "api.wild."+zone, 443))
	const lag, never = 60, math.MaxInt
	var mu sync.Mutex
	unread := map[client.ObjectKey]int{}
	hide := func(name string, reads int) {
		mu.Lock()
		defer mu.Unlock()
		unread[client.ObjectKey{Namespace: ns, Name: name}] = reads
	}
	hidden := func(key client.ObjectKey, reads int) bool {
		mu.Lock()
		defer mu.Unlock()
		if unread[key] == 0 {
			return false
		}
		unread[key] -= reads
		return true
	}
	var unrelated atomic.Int32
	cache := interceptor.NewClient(indexed(k8s), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			switch o := obj.(type) {
			case *gatewayv1.Gateway:
				gw.DeepCopyInto(o)
				return nil
			case *gatewayv1.TLSRoute:
				if hidden(key, 1) {
					return apierrors.NewNotFound(schema.GroupResource{Group: gatewayv1.GroupName, Resource: "tlsroutes"}, key.Name)
				}
			}
			return c.Get(ctx, key, obj, opts...)
		},
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			switch l := list.(type) {
			case *lodiav1alpha1.ControlPlaneList:
				return nil
			case *gatewayv1.TLSRouteList:
				if err := c.List(ctx, list, opts...); err != nil {
					return err
				}
				l.Items = slices.DeleteFunc(l.Items, func(route gatewayv1.TLSRoute) bool { return hidden(client.ObjectKeyFromObject(&route), 0) })
				for _, route := range l.Items {
					if route.Namespace == ns && !strings.HasPrefix(route.Name, "a-") && !strings.HasPrefix(route.Name, "b-") {
						unrelated.Add(1)
					}
				}
				return nil
			}
			return c.List(ctx, list, opts...)
		},
		Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
			err := c.Apply(ctx, obj, opts...)
			if kindOf(t, obj) == "TLSRoute" {
				hide(keyOf(t, obj).Name, lag)
			}
			return err
		},
	})
	var lists atomic.Int32
	r := operatorAt(cache, revision)
	r.Reader = countingLists(&lists)
	buildertest.Drive(r)
	for _, what := range []string{"write", "apply that changes nothing"} {
		for _, name := range routeNames(first) {
			hide(name, never)
		}
		reconcileAtOnce(t, r, first)
		for _, name := range routeNames(first) {
			if hidden(client.ObjectKey{Namespace: ns, Name: name}, 0) {
				t.Errorf("the pass went on after the %s of TLSRoute %s before the cache showed it", what, name)
			}
		}
	}

	unrelated.Store(0)
	reconcileAtOnce(t, r, a, b)
	expectOneRouteEach(t, ns, "lagging")
	if n := lists.Load(); n != 0 {
		t.Errorf("the passes read the routes without the cache %d times, want none", n)
	}
	if n := unrelated.Load(); n != 0 {
		t.Errorf("the writes of the race's three hostnames read %d of the 23 other routes on the Gateway from the cache, want none", n)
	}

	foreign := newRoute(ns, "c-kube-apiserver", "api.kept."+zone, ns, "tls", foreignController())
	hide(foreign.Name, never)
	if err := k8s.Create(t.Context(), foreign); err != nil {
		t.Fatal(err)
	}
	reconcileAtOnce(t, r, c)
	if fresh := tlsRoute(t, ns, foreign.Name); fresh.ResourceVersion != foreign.ResourceVersion || len(fresh.OwnerReferences) != 1 {
		t.Errorf("a route another owner keeps under the name, which the cache lacks, was written: %+v", fresh.ObjectMeta)
	}

	handmade(t, ns, "wildcard", "*.wild."+zone, ns, "exact")
	reconcileAtOnce(t, r, d)
	for name, want := range map[string]bool{"d-kube-apiserver": false, "d-konnectivity": true, "d-tunnel": true} {
		if got := tlsRouteOrNil(t, ns, name) != nil; got != want {
			t.Errorf("TLSRoute %s exists %t, want %t: a wildcard holds api.wild on the listener that names it", name, got, want)
		}
	}
}

func sharedGateway(ns string) *gatewayv1.Gateway {
	return &gatewayv1.Gateway{
		ObjectMeta: metav1.ObjectMeta{Name: "shared", Namespace: ns},
		Spec:       gatewayv1.GatewaySpec{GatewayClassName: "example", Listeners: []gatewayv1.Listener{passthrough("tls", "*."+zone, 443)}},
	}
}

func reconcileAtOnce(t *testing.T, b *controlplane.Reconciler, cps ...*lodiav1alpha1.ControlPlane) {
	t.Helper()
	for _, cp := range cps {
		buildertest.Decide(t, b, cp)
	}
	errs := make([]error, len(cps))
	var passes sync.WaitGroup
	for i, cp := range cps {
		passes.Go(func() {
			for range 10 {
				var result ctrl.Result
				if result, errs[i] = b.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cp)}); errs[i] != nil || result.RequeueAfter != consistency.Stale {
					return
				}
			}
			errs[i] = fmt.Errorf("another write came before each of ten passes of %s in a row", cp.Name)
		})
	}
	passes.Wait()
	if err := errors.Join(errs...); err != nil {
		t.Fatal(err)
	}
}

func expectOneRouteEach(t *testing.T, ns, prefix string) {
	t.Helper()
	list := &gatewayv1.TLSRouteList{}
	if err := k8s.List(t.Context(), list, client.InNamespace(ns)); err != nil {
		t.Fatal(err)
	}
	routes := map[string][]string{}
	for _, route := range list.Items {
		for _, h := range route.Spec.Hostnames {
			routes[string(h)] = append(routes[string(h)], route.Name)
		}
	}
	for _, name := range []string{"api", "konnectivity", "tunnel"} {
		if got := routes[name+"."+prefix+"."+zone]; len(got) != 1 {
			t.Errorf("%s.%s.%s has the routes %v, want one", name, prefix, zone, got)
		}
	}
}

func TestAnUnchangedRouteIsNotWritten(t *testing.T) {
	cp := gatewayRunning(t)
	expectNoRouteWrites(t, cp, "unchanged routes")
	for _, name := range routeNames(cp) {
		testenv.Eventually(t, func() error {
			route := tlsRoute(t, cp.Namespace, name)
			route.Labels["example.com/team"] = "a"
			route.OwnerReferences = append([]metav1.OwnerReference{{APIVersion: "v1", Kind: "ConfigMap", Name: "anchor", UID: "2b1c6a5e-9d4f-4f0e-8a3b-7c2d1e0f9a8b"}}, route.OwnerReferences...)
			return k8s.Update(t.Context(), route, client.FieldOwner("intruder"))
		})
	}
	expectNoRouteWrites(t, cp, "routes with a foreign label and an extra owner before Lodia's")
	for _, name := range routeNames(cp) {
		if route := tlsRoute(t, cp.Namespace, name); route.Labels["example.com/team"] != "a" || len(route.OwnerReferences) != 2 {
			t.Errorf("TLSRoute %s has the labels %v and the owners %+v", name, route.Labels, route.OwnerReferences)
		}
	}
}

func TestAnEditedRouteIsRepaired(t *testing.T) {
	cp := gatewayRunning(t)
	want := map[string]*gatewayv1.TLSRoute{}
	for _, name := range routeNames(cp) {
		want[name] = tlsRoute(t, cp.Namespace, name)
	}
	backend := func(r *gatewayv1.TLSRoute) *gatewayv1.BackendRef { return &r.Spec.Rules[0].BackendRefs[0] }
	for name, edit := range map[string]func(*gatewayv1.TLSRoute){
		"an extra hostname":   func(r *gatewayv1.TLSRoute) { r.Spec.Hostnames = append(r.Spec.Hostnames, "extra."+zone) },
		"a replaced hostname": func(r *gatewayv1.TLSRoute) { r.Spec.Hostnames = []gatewayv1.Hostname{"replaced." + zone} },
		"an extra parentRef": func(r *gatewayv1.TLSRoute) {
			r.Spec.ParentRefs = append(r.Spec.ParentRefs, gatewayv1.ParentReference{Name: "elsewhere"})
		},
		"a parentRef port": func(r *gatewayv1.TLSRoute) { r.Spec.ParentRefs[0].Port = new(gatewayv1.PortNumber(443)) },
		"sectionName":      func(r *gatewayv1.TLSRoute) { r.Spec.ParentRefs[0].SectionName = new(gatewayv1.SectionName("other")) },
		"an extra backend": func(r *gatewayv1.TLSRoute) {
			r.Spec.Rules[0].BackendRefs = append(r.Spec.Rules[0].BackendRefs, gatewayv1.BackendRef{BackendObjectReference: gatewayv1.BackendObjectReference{Name: "elsewhere", Port: new(gatewayv1.PortNumber(443))}})
		},
		"weight 0":              func(r *gatewayv1.TLSRoute) { backend(r).Weight = new(int32(0)) },
		"the backend's group":   func(r *gatewayv1.TLSRoute) { backend(r).Group = new(gatewayv1.Group("example.com")) },
		"the backend's kind":    func(r *gatewayv1.TLSRoute) { backend(r).Kind = new(gatewayv1.Kind("ServiceImport")) },
		"the backend's port":    func(r *gatewayv1.TLSRoute) { backend(r).Port = new(gatewayv1.PortNumber(8443)) },
		"a removed label":       func(r *gatewayv1.TLSRoute) { delete(r.Labels, lodiav1alpha1.ControlPlaneLabel) },
		"no blockOwnerDeletion": func(r *gatewayv1.TLSRoute) { r.OwnerReferences[0].BlockOwnerDeletion = new(false) },
	} {
		t.Run(name, func(t *testing.T) {
			for _, route := range routeNames(cp) {
				testenv.Eventually(t, func() error {
					fresh := tlsRoute(t, cp.Namespace, route)
					edit(fresh)
					return k8s.Update(t.Context(), fresh, client.FieldOwner("intruder"))
				})
			}
			for _, route := range routeNames(cp) {
				testenv.Eventually(t, func() error {
					fresh := tlsRoute(t, cp.Namespace, route)
					if !equality.Semantic.DeepEqual(fresh.Spec, want[route].Spec) || fresh.Labels[lodiav1alpha1.ControlPlaneLabel] != cp.Name ||
						!equality.Semantic.DeepEqual(fresh.OwnerReferences, want[route].OwnerReferences) {
						return fmt.Errorf("TLSRoute %s is %+v with the labels %v and the owners %+v", route, fresh.Spec, fresh.Labels, fresh.OwnerReferences)
					}
					return nil
				})
			}
		})
	}
}

func TestARefusedRouteThatIsAcceptedKeepsRoutesReady(t *testing.T) {
	cp := gatewayRunning(t)
	taken := routesReady(t, cp).ObservedGeneration
	pause(t, cp)
	refusing := interceptor.NewClient(unpaused(unlabelledTunnel), interceptor.Funcs{Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
		if kindOf(t, obj) == "TLSRoute" {
			return apierrors.NewForbidden(gatewayv1.Resource("tlsroutes"), "dev-tunnel", errors.New("denied by a policy"))
		}
		return c.Apply(ctx, obj, opts...)
	}})
	if err := heldPass(t, operatorAt(refusing, revision), cp); !apistatus.Refused(err) {
		t.Fatalf("a pass whose route is refused returned %v", err)
	}
	if c := routesReady(t, cp); c.Status != metav1.ConditionTrue || c.Reason != lodiav1alpha1.ReasonRefused || c.ObservedGeneration != taken ||
		c.Message != "every route is Accepted by Gateway "+cp.Namespace+"/shared; "+refusedAs("TLSRoute", "dev-tunnel", "tlsroutes.gateway.networking.k8s.io") {
		t.Errorf("RoutesReady is %+v, want True Refused at generation %d", c, taken)
	}
}

func TestARoutingProblemLeavesTheAPIServerReady(t *testing.T) {
	ns := namespace(t)
	createGateway(t, ns)
	binding := refuse(t, ns, gatewayv1.GroupName, "tlsroutes", "dev-tunnel", newRoute(ns, "dev-tunnel", "tunnel.dev."+zone, ns, "tls"))
	cp := createNamed(t, ns, "dev", onGateway(ns, "dev"))
	inputsReady(t, cp)
	setTrue(t, cp, lodiav1alpha1.ConditionAccessReady, lodiav1alpha1.ReasonBound)
	for _, component := range []string{"kube-apiserver", "kube-controller-manager", "kube-scheduler"} {
		markAvailable(t, eventuallyDeployment(t, cp, component))
	}
	testenv.Eventually(t, func() error {
		if err := expectRoutes(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonRefused); err != nil {
			return err
		}
		return expectCondition(cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady)
	})
	if c := routesReady(t, cp); !strings.HasPrefix(c.Message, "the API server refuses TLSRoute dev-tunnel: "+denialOf("tlsroutes.gateway.networking.k8s.io", "dev-tunnel", "refuse-tlsroutes-in-"+ns, "no dev-tunnel in "+ns)+"; TLSRoute dev-kube-apiserver has no status from Gateway "+ns+"/shared yet; TLSRoute dev-konnectivity has no status from Gateway "+ns+"/shared yet") {
		t.Errorf("RoutesReady says %q", c.Message)
	}
	if tlsRouteOrNil(t, ns, "dev-kube-apiserver") == nil || tlsRouteOrNil(t, ns, "dev-konnectivity") == nil || tlsRouteOrNil(t, ns, "dev-tunnel") != nil {
		t.Error("want the two routes before the refused one, and not the refused one")
	}
	if err := heldPass(t, operatorAt(indexed(k8s), revision), cp); !apistatus.Refused(err) {
		t.Errorf("a pass whose route is refused returned %v, want the refusal for the backoff", err)
	}

	if err := k8s.Delete(t.Context(), binding); err != nil {
		t.Fatal(err)
	}
	admits := operatorAt(indexed(k8s), revision)
	testenv.Eventually(t, func() error { return heldPass(t, admits, cp) })
	accept(t, cp)
	testenv.Eventually(t, func() error { return expectRoutes(cp, metav1.ConditionTrue, lodiav1alpha1.ReasonAccepted) })

	held := tlsRoute(t, ns, "dev-konnectivity")
	held.OwnerReferences = []metav1.OwnerReference{foreignController()}
	if err := k8s.Update(t.Context(), held); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		if err := expectRoutes(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonObjectsControlledElsewhere); err != nil {
			return err
		}
		return expectCondition(cp, metav1.ConditionTrue, lodiav1alpha1.ReasonReady)
	})
	if c := routesReady(t, cp); c.Message != "TLSRoute dev-konnectivity is controlled by Example held (UID 7a3c5e1f-2b4d-4c6e-8f0a-1b2c3d4e5f60)"+untilItIsGone {
		t.Errorf("RoutesReady says %q", c.Message)
	}
	if fresh := tlsRoute(t, ns, "dev-konnectivity"); fresh.ResourceVersion != held.ResourceVersion {
		t.Error("the route another owner keeps was written")
	}
	if c := meta.FindStatusCondition(get(t, cp).Status.Conditions, lodiav1alpha1.ConditionAccessReady); c == nil || c.Status != metav1.ConditionTrue {
		t.Errorf("AccessReady is %+v", c)
	}
}

func TestASameHostnameRestoreWaitsForItsSource(t *testing.T) {
	ns := namespace(t)
	createGateway(t, ns)
	prod := sourceOnGateway(t, ns)
	leftover := handmade(t, ns, "prod-kube-apiserver", "api.prod."+zone, ns, "tls", controllerOf(prod))
	cp := createNamed(t, ns, "restored", onGateway(ns, "prod"), func(spec *lodiav1alpha1.ControlPlaneSpec) {
		spec.RestoreFrom = lodiav1alpha1.RestoreFrom{BackupRef: lodiav1alpha1.LocalReference{Name: "prod-backup"}, Release: lodiav1alpha1.RestorePending}
	})
	setRestore(t, cp, lodiav1alpha1.UIDReference{Name: prod.Name, UID: prod.UID})
	giveKeys(t, cp)
	inputsReady(t, cp)
	for _, component := range []string{"kube-apiserver", "kube-controller-manager", "kube-scheduler"} {
		markAvailable(t, eventuallyDeployment(t, cp, component))
	}
	testenv.Eventually(t, func() error {
		if err := expectRoutes(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonHostnameConflict); err != nil {
			return err
		}
		return expectAt(cp, 1, metav1.ConditionTrue, lodiav1alpha1.ReasonReady,
			heldUntil+"spec.restoreFrom.release is Pending; ControlPlane prod (UID "+string(prod.UID)+"), the Backup's source, exists; AddonsApplied is not True for generation 1")
	})
	if c := routesReady(t, cp); !strings.Contains(c.Message, "api.prod."+zone+" by ControlPlane "+ns+"/prod (UID "+string(prod.UID)+")") {
		t.Errorf("RoutesReady says %q", c.Message)
	}
	if e := get(t, cp).Status.Endpoint; e == (lodiav1alpha1.EndpointStatus{}) || e.APIServer.Host != "api.prod."+zone {
		t.Errorf("status.endpoint is %+v", e)
	}
	expectNoRoutes(t, cp)

	quiet(t, cp)
	if err := k8s.Delete(t.Context(), prod); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		if c := routesReady(t, cp); c.Reason != lodiav1alpha1.ReasonHostnameConflict || !strings.Contains(c.Message, "is held by TLSRoute "+ns+"/prod-kube-apiserver") {
			return fmt.Errorf("RoutesReady is %+v", c)
		}
		if tlsRouteOrNil(t, ns, "restored-konnectivity") == nil || tlsRouteOrNil(t, ns, "restored-tunnel") == nil {
			return errors.New("no route for the hostnames the source's routes left free")
		}
		return nil
	})
	quiet(t, cp)
	if err := k8s.Delete(t.Context(), leftover); err != nil {
		t.Fatal(err)
	}
	testenv.Eventually(t, func() error {
		if tlsRouteOrNil(t, ns, "restored-kube-apiserver") == nil {
			return errors.New("no restored-kube-apiserver yet")
		}
		return nil
	})
}

func TestATransientErrorOfTheRoutesStopsNothingElse(t *testing.T) {
	cp := gatewayRunning(t)
	pause(t, cp)
	unavailable := apierrors.NewServiceUnavailable("injected")
	notCached := func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if _, ok := obj.(*gatewayv1.TLSRoute); ok {
			return apierrors.NewNotFound(schema.GroupResource{Group: gatewayv1.GroupName, Resource: "tlsroutes"}, key.Name)
		}
		return c.Get(ctx, key, obj, opts...)
	}
	for name, c := range map[string]struct{ client, reader interceptor.Funcs }{
		"the Gateway's read": {client: interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*gatewayv1.Gateway); ok {
				return unavailable
			}
			return c.Get(ctx, key, obj, opts...)
		}}},
		"a route's live read": {client: interceptor.Funcs{Get: notCached}, reader: interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*gatewayv1.TLSRoute); ok {
					return unavailable
				}
				return c.Get(ctx, key, obj, opts...)
			}}},
		"a route's apply": {client: interceptor.Funcs{Get: notCached, Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
			if kindOf(t, obj) == "TLSRoute" {
				return unavailable
			}
			return c.Apply(ctx, obj, opts...)
		}}},
	} {
		t.Run(name, func(t *testing.T) {
			setDeploymentStatus(t, cp, "kube-scheduler", func(s *appsv1.DeploymentStatus) { s.ReadyReplicas, s.AvailableReplicas = 1, 1 })
			passOf(t, operatorAt(unpaused(), revision), cp)
			before := routesReady(t, cp)
			setDeploymentStatus(t, cp, "kube-scheduler", func(s *appsv1.DeploymentStatus) { s.ReadyReplicas, s.AvailableReplicas = 0, 0 })
			r := operatorAt(interceptor.NewClient(unpaused(), c.client), revision)
			r.Reader = interceptor.NewClient(k8s, c.reader)
			if err := heldPass(t, buildertest.Drive(r), cp); !apierrors.IsServiceUnavailable(err) {
				t.Errorf("the pass returned %v, want the injected error", err)
			}
			if after := routesReady(t, cp); !equality.Semantic.DeepEqual(after, before) {
				t.Errorf("RoutesReady moved from %+v to %+v", before, after)
			}
			if err := expectCondition(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonUnavailable); err != nil {
				t.Errorf("the part after the routes: %v", err)
			}
		})
	}
}

func TestAPredecessorsRoutesWaitForTheGarbageCollector(t *testing.T) {
	ns := namespace(t)
	createGateway(t, ns)
	predecessor := metav1.OwnerReference{APIVersion: lodiav1alpha1.GroupVersion.String(), Kind: "ControlPlane", Name: "dev", UID: "5d1e8a52-5f0e-4bd3-a1a8-0f3c0e6a8b11", Controller: new(true)}
	sameName := handmade(t, ns, "dev-kube-apiserver", "api.dev."+zone, ns, "tls", predecessor)
	otherName := handmade(t, ns, "old-konnectivity", "konnectivity.dev."+zone, ns, "tls", predecessor)
	managerSees(t, sameName, otherName)
	cp := createNamed(t, ns, "dev", onGateway(ns, "dev"))
	testenv.Eventually(t, func() error { return expectRoutes(cp, metav1.ConditionFalse, lodiav1alpha1.ReasonHostnameConflict) })
	want := "hostname konnectivity.dev." + zone + " is held by TLSRoute " + ns + "/old-konnectivity on Gateway " + ns + "/shared, and gets a route here once that one is gone; " +
		"TLSRoute dev-kube-apiserver is controlled by ControlPlane dev (UID 5d1e8a52-5f0e-4bd3-a1a8-0f3c0e6a8b11)" + untilItIsGone + "; " +
		"TLSRoute dev-tunnel has no status from Gateway " + ns + "/shared yet"
	if c := routesReady(t, cp); c.Message != want {
		t.Errorf("RoutesReady says %q, want %q", c.Message, want)
	}
	if fresh := tlsRoute(t, ns, sameName.Name); fresh.ResourceVersion != sameName.ResourceVersion {
		t.Error("the predecessor's route was written")
	}
	if tlsRouteOrNil(t, ns, "dev-konnectivity") != nil {
		t.Error("a route was written for a hostname the predecessor's route holds")
	}
	quiet(t, cp)
	for _, route := range []*gatewayv1.TLSRoute{sameName, otherName} {
		if err := k8s.Delete(t.Context(), route); err != nil {
			t.Fatal(err)
		}
	}
	testenv.Eventually(t, func() error {
		for _, name := range routeNames(cp) {
			if route := tlsRouteOrNil(t, ns, name); route == nil || !metav1.IsControlledBy(route, cp) {
				return fmt.Errorf("TLSRoute %s is %v", name, route)
			}
		}
		return nil
	})
}

func onGateway(gatewayNamespace, prefix string) lodiav1alpha1.Endpoint {
	return lodiav1alpha1.Endpoint{Gateway: lodiav1alpha1.GatewayEndpoint{
		ParentRef: lodiav1alpha1.ParentReference{Name: "shared", Namespace: gatewayNamespace, SectionName: "tls"},
		Hostnames: lodiav1alpha1.GatewayHostnames{
			APIServer:    lodiav1alpha1.Hostname("api." + prefix + "." + zone),
			Konnectivity: lodiav1alpha1.Hostname("konnectivity." + prefix + "." + zone),
			Tunnel:       lodiav1alpha1.Hostname("tunnel." + prefix + "." + zone),
		},
	}}
}

func passthrough(name, hostname string, port int32) gatewayv1.Listener {
	l := gatewayv1.Listener{Name: gatewayv1.SectionName(name), Port: port, Protocol: gatewayv1.TLSProtocolType, TLS: &gatewayv1.ListenerTLSConfig{Mode: new(gatewayv1.TLSModePassthrough)}}
	if hostname != "" {
		l.Hostname = new(gatewayv1.Hostname(hostname))
	}
	return l
}

func createGateway(t *testing.T, ns string, listeners ...gatewayv1.Listener) *gatewayv1.Gateway {
	t.Helper()
	if len(listeners) == 0 {
		listeners = []gatewayv1.Listener{passthrough("tls", "*."+zone, 443)}
	}
	gw := &gatewayv1.Gateway{
		ObjectMeta: metav1.ObjectMeta{Name: "shared", Namespace: ns},
		Spec:       gatewayv1.GatewaySpec{GatewayClassName: "example", Listeners: listeners},
	}
	if err := k8s.Create(t.Context(), gw); err != nil {
		t.Fatal(err)
	}
	return gw
}

func gatewayOf(t *testing.T, cp *lodiav1alpha1.ControlPlane) *gatewayv1.Gateway {
	t.Helper()
	ref := cp.Spec.Endpoint.Gateway.ParentRef
	gw := &gatewayv1.Gateway{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ref.Namespace, Name: ref.Name}, gw); err != nil {
		t.Fatal(err)
	}
	return gw
}

func changeGateway(t *testing.T, cp *lodiav1alpha1.ControlPlane, change func(*gatewayv1.Gateway)) {
	t.Helper()
	testenv.Eventually(t, func() error {
		gw := gatewayOf(t, cp)
		change(gw)
		return k8s.Update(t.Context(), gw)
	})
}

func listenerStatus(kinds []gatewayv1.RouteGroupKind, accepted, programmed metav1.ConditionStatus, reason string) gatewayv1.ListenerStatus {
	now := metav1.Now()
	return gatewayv1.ListenerStatus{
		Name:           "tls",
		SupportedKinds: kinds,
		Conditions: []metav1.Condition{
			{Type: string(gatewayv1.ListenerConditionAccepted), Status: accepted, Reason: reason, Message: "set by the test", LastTransitionTime: now},
			{Type: string(gatewayv1.ListenerConditionProgrammed), Status: programmed, Reason: reason, Message: "set by the test", LastTransitionTime: now},
		},
	}
}

func setListenerStatus(t *testing.T, gw *gatewayv1.Gateway, statuses ...gatewayv1.ListenerStatus) {
	t.Helper()
	testenv.Eventually(t, func() error {
		fresh := &gatewayv1.Gateway{}
		if err := k8s.Get(t.Context(), client.ObjectKeyFromObject(gw), fresh); err != nil {
			return err
		}
		fresh.Status.Listeners = statuses
		return k8s.Status().Update(t.Context(), fresh)
	})
}

func createNamed(t *testing.T, ns, name string, endpoint lodiav1alpha1.Endpoint, change ...func(*lodiav1alpha1.ControlPlaneSpec)) *lodiav1alpha1.ControlPlane {
	t.Helper()
	return createWith(t, metav1.ObjectMeta{Namespace: ns, Name: name}, endpoint, change...)
}

func pausedOnGateway(t *testing.T, ns, name string, endpoint lodiav1alpha1.Endpoint) *lodiav1alpha1.ControlPlane {
	t.Helper()
	object := metav1.ObjectMeta{Namespace: ns, Name: name, Finalizers: []string{lodiav1alpha1.DatastoreFinalizer}}
	return createWith(t, object, endpoint, func(spec *lodiav1alpha1.ControlPlaneSpec) { spec.Paused = new(true) })
}

func sourceOnGateway(t *testing.T, ns string) *lodiav1alpha1.ControlPlane {
	t.Helper()
	return createNamed(t, ns, "prod", onGateway(ns, "prod"), func(spec *lodiav1alpha1.ControlPlaneSpec) { spec.Paused = new(true) })
}

func gatewayRunning(t *testing.T, change ...func(*lodiav1alpha1.ControlPlaneSpec)) *lodiav1alpha1.ControlPlane {
	t.Helper()
	ns := namespace(t)
	createGateway(t, ns)
	cp := createNamed(t, ns, "dev", onGateway(ns, "dev"), change...)
	inputsReady(t, cp)
	accept(t, cp)
	rolledOut(t, cp)
	testenv.Eventually(t, func() error { return expectRoutes(cp, metav1.ConditionTrue, lodiav1alpha1.ReasonAccepted) })
	return cp
}

func routeNames(cp *lodiav1alpha1.ControlPlane) []string {
	return []string{cp.Name + "-kube-apiserver", cp.Name + "-konnectivity", cp.Name + "-tunnel"}
}

func tlsRouteOrNil(t *testing.T, ns, name string) *gatewayv1.TLSRoute {
	t.Helper()
	route := &gatewayv1.TLSRoute{}
	if err := k8s.Get(t.Context(), client.ObjectKey{Namespace: ns, Name: name}, route); err != nil {
		if client.IgnoreNotFound(err) != nil {
			t.Fatal(err)
		}
		return nil
	}
	return route
}

func tlsRoute(t *testing.T, ns, name string) *gatewayv1.TLSRoute {
	t.Helper()
	route := tlsRouteOrNil(t, ns, name)
	if route == nil {
		t.Fatalf("no TLSRoute %s/%s", ns, name)
	}
	return route
}

func expectNoRoutes(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	for _, name := range routeNames(cp) {
		if tlsRouteOrNil(t, cp.Namespace, name) != nil {
			t.Errorf("TLSRoute %s exists", name)
		}
	}
}

func handmade(t *testing.T, ns, name, hostname, gatewayNamespace, section string, owners ...metav1.OwnerReference) *gatewayv1.TLSRoute {
	t.Helper()
	route := newRoute(ns, name, hostname, gatewayNamespace, section, owners...)
	if err := k8s.Create(t.Context(), route); err != nil {
		t.Fatal(err)
	}
	return route
}

func managerSees(t *testing.T, routes ...*gatewayv1.TLSRoute) {
	t.Helper()
	for _, route := range routes {
		testenv.Eventually(t, func() error {
			return managerReads.Get(t.Context(), client.ObjectKeyFromObject(route), &gatewayv1.TLSRoute{})
		})
	}
}

func newRoute(ns, name, hostname, gatewayNamespace, section string, owners ...metav1.OwnerReference) *gatewayv1.TLSRoute {
	route := &gatewayv1.TLSRoute{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Labels: map[string]string{"example.com/made": "by-hand"}},
		Spec: gatewayv1.TLSRouteSpec{
			CommonRouteSpec: gatewayv1.CommonRouteSpec{ParentRefs: []gatewayv1.ParentReference{{
				Namespace: new(gatewayv1.Namespace(gatewayNamespace)), Name: "shared", SectionName: new(gatewayv1.SectionName(section)),
			}}},
			Hostnames: []gatewayv1.Hostname{gatewayv1.Hostname(hostname)},
			Rules: []gatewayv1.TLSRouteRule{{BackendRefs: []gatewayv1.BackendRef{{
				BackendObjectReference: gatewayv1.BackendObjectReference{Name: "elsewhere", Port: new(gatewayv1.PortNumber(443))},
			}}}},
		},
	}
	for _, owner := range owners {
		route.OwnerReferences = append(route.OwnerReferences, owner)
		if owner.Kind == "ControlPlane" {
			route.Labels[lodiav1alpha1.ControlPlaneLabel] = owner.Name
		}
	}
	return route
}

func controllerOf(cp *lodiav1alpha1.ControlPlane) metav1.OwnerReference {
	return *metav1.NewControllerRef(cp, lodiav1alpha1.GroupVersion.WithKind("ControlPlane"))
}

func foreignController() metav1.OwnerReference {
	return metav1.OwnerReference{APIVersion: "example.com/v1", Kind: "Example", Name: "held", UID: "7a3c5e1f-2b4d-4c6e-8f0a-1b2c3d4e5f60", Controller: new(true)}
}

func changeService(t *testing.T, cp *lodiav1alpha1.ControlPlane, change func(*corev1.Service)) {
	t.Helper()
	testenv.Eventually(t, func() error {
		svc := getService(t, cp)
		change(svc)
		return k8s.Update(t.Context(), svc)
	})
}

func accept(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	for _, name := range routeNames(cp) {
		testenv.Eventually(t, func() error {
			route := tlsRouteOrNil(t, cp.Namespace, name)
			if route == nil {
				return fmt.Errorf("no TLSRoute %s yet", name)
			}
			return writeRouteStatus(route, metav1.ConditionTrue, metav1.ConditionTrue, "Accepted", route.Generation)
		})
	}
}

func setRouteStatus(t *testing.T, route *gatewayv1.TLSRoute, accepted, resolved metav1.ConditionStatus, reason string, generation int64) {
	t.Helper()
	testenv.Eventually(t, func() error {
		fresh := tlsRoute(t, route.Namespace, route.Name)
		return writeRouteStatus(fresh, accepted, resolved, reason, generation)
	})
}

func writeRouteStatus(route *gatewayv1.TLSRoute, accepted, resolved metav1.ConditionStatus, reason string, generation int64) error {
	now := metav1.Now()
	route.Status.Parents = []gatewayv1.RouteParentStatus{{
		ParentRef:      route.Spec.ParentRefs[0],
		ControllerName: "example.com/gateway",
		Conditions: []metav1.Condition{
			{Type: string(gatewayv1.RouteConditionAccepted), Status: accepted, Reason: reason, Message: "set by the test", ObservedGeneration: generation, LastTransitionTime: now},
			{Type: string(gatewayv1.RouteConditionResolvedRefs), Status: resolved, Reason: reason, Message: "set by the test", ObservedGeneration: generation, LastTransitionTime: now},
		},
	}}
	return k8s.Status().Update(context.Background(), route)
}

func routesReady(t *testing.T, cp *lodiav1alpha1.ControlPlane) *metav1.Condition {
	t.Helper()
	return meta.FindStatusCondition(get(t, cp).Status.Conditions, lodiav1alpha1.ConditionRoutesReady)
}

func expectRoutes(cp *lodiav1alpha1.ControlPlane, status metav1.ConditionStatus, reason string) error {
	fresh := &lodiav1alpha1.ControlPlane{}
	if err := k8s.Get(context.Background(), client.ObjectKeyFromObject(cp), fresh); err != nil {
		return err
	}
	c := meta.FindStatusCondition(fresh.Status.Conditions, lodiav1alpha1.ConditionRoutesReady)
	if c == nil || c.Status != status || c.Reason != reason || c.ObservedGeneration != fresh.Generation {
		return fmt.Errorf("RoutesReady is %+v, want %s %s at generation %d", c, status, reason, fresh.Generation)
	}
	return nil
}

func expectRoutesAt(cp *lodiav1alpha1.ControlPlane, reason string) error {
	status := metav1.ConditionFalse
	if reason == lodiav1alpha1.ReasonAccepted {
		status = metav1.ConditionTrue
	}
	return expectRoutes(cp, status, reason)
}

func expectEndpointIs(cp *lodiav1alpha1.ControlPlane, want lodiav1alpha1.EndpointStatus) error {
	fresh := &lodiav1alpha1.ControlPlane{}
	if err := k8s.Get(context.Background(), client.ObjectKeyFromObject(cp), fresh); err != nil {
		return err
	}
	if e := fresh.Status.Endpoint; e == (lodiav1alpha1.EndpointStatus{}) || !equality.Semantic.DeepEqual(e, want) {
		return fmt.Errorf("status.endpoint is %+v, want %+v", e, want)
	}
	return nil
}

func expectEndpoint(t *testing.T, cp *lodiav1alpha1.ControlPlane, want lodiav1alpha1.EndpointStatus) {
	t.Helper()
	if err := expectEndpointIs(cp, want); err != nil {
		t.Error(err)
	}
}

func expectNoRouteWrites(t *testing.T, cp *lodiav1alpha1.ControlPlane, what string) {
	t.Helper()
	var writes, lists, statuses atomic.Int32
	route := func(obj client.Object) {
		if _, ok := obj.(*gatewayv1.TLSRoute); ok {
			writes.Add(1)
		}
	}
	counting := interceptor.NewClient(indexed(k8s), interceptor.Funcs{
		Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
			if kindOf(t, obj) == "TLSRoute" {
				writes.Add(1)
			}
			return c.Apply(ctx, obj, opts...)
		},
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			route(obj)
			return c.Create(ctx, obj, opts...)
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			route(obj)
			return c.Update(ctx, obj, opts...)
		},
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			route(obj)
			return c.Patch(ctx, obj, patch, opts...)
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			route(obj)
			return c.Delete(ctx, obj, opts...)
		},
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*gatewayv1.TLSRouteList); ok {
				lists.Add(1)
			}
			return c.List(ctx, list, opts...)
		},
		SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			statuses.Add(1)
			return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
		},
	})
	r := operatorAt(noControlPlaneWrite(t, counting), revision)
	r.Reader = counting
	passOf(t, buildertest.Drive(r), cp)
	if writes.Load() > 0 || lists.Load() > 0 || statuses.Load() > 0 {
		t.Errorf("a pass over %s wrote %d routes, looked %d times for another holder of a hostname and wrote %d statuses", what, writes.Load(), lists.Load(), statuses.Load())
	}
}

func refuse(t *testing.T, ns, group, resource, name string, probe client.Object) *admissionregistrationv1.ValidatingAdmissionPolicyBinding {
	t.Helper()
	version := "v1"
	policy := &admissionregistrationv1.ValidatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "refuse-" + resource + "-in-" + ns},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicySpec{
			FailurePolicy: new(admissionregistrationv1.Fail),
			MatchConstraints: &admissionregistrationv1.MatchResources{ResourceRules: []admissionregistrationv1.NamedRuleWithOperations{{
				RuleWithOperations: admissionregistrationv1.RuleWithOperations{
					Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Create, admissionregistrationv1.Update},
					Rule:       admissionregistrationv1.Rule{APIGroups: []string{group}, APIVersions: []string{version}, Resources: []string{resource}},
				},
			}}},
			Validations: []admissionregistrationv1.Validation{{
				Expression: "object.metadata.namespace != '" + ns + "' || object.metadata.name != '" + name + "'",
				Message:    "no " + name + " in " + ns,
			}},
		},
	}
	binding := &admissionregistrationv1.ValidatingAdmissionPolicyBinding{
		ObjectMeta: metav1.ObjectMeta{Name: policy.Name},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec{
			PolicyName:        policy.Name,
			ValidationActions: []admissionregistrationv1.ValidationAction{admissionregistrationv1.Deny},
		},
	}
	for _, obj := range []client.Object{policy, binding} {
		if err := k8s.Create(t.Context(), obj); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := client.IgnoreNotFound(k8s.Delete(context.Background(), obj)); err != nil {
				t.Error(err)
			}
		})
	}
	testenv.Eventually(t, func() error {
		var err error
		if probe.GetResourceVersion() == "" {
			err = k8s.Create(t.Context(), probe.DeepCopyObject().(client.Object), client.DryRunAll)
		} else {
			err = k8s.Update(t.Context(), probe.DeepCopyObject().(client.Object), client.DryRunAll)
		}
		if err == nil || !strings.Contains(err.Error(), "no "+name+" in "+ns) {
			return fmt.Errorf("the policy does not refuse %s yet: %w", name, err)
		}
		return nil
	})
	return binding
}

func denialOf(resource, name, policy, said string) string {
	return fmt.Sprintf("%s %q is forbidden: ValidatingAdmissionPolicy '%s' with binding '%[3]s' denied request: %s", resource, name, policy, said)
}

func kindOf(t *testing.T, obj runtime.ApplyConfiguration) string {
	t.Helper()
	raw, err := json.Marshal(obj)
	if err != nil {
		t.Fatal(err)
	}
	var typed metav1.TypeMeta
	if err := json.Unmarshal(raw, &typed); err != nil {
		t.Fatal(err)
	}
	return typed.Kind
}

func keyOf(t *testing.T, obj runtime.ApplyConfiguration) client.ObjectKey {
	t.Helper()
	raw, err := json.Marshal(obj)
	if err != nil {
		t.Fatal(err)
	}
	var typed struct {
		Metadata metav1.ObjectMeta `json:"metadata"`
	}
	if err := json.Unmarshal(raw, &typed); err != nil {
		t.Fatal(err)
	}
	return client.ObjectKey{Namespace: typed.Metadata.Namespace, Name: typed.Metadata.Name}
}

func refusingApplies(t *testing.T, c client.WithWatch, kind string, resource schema.GroupResource, names ...string) client.WithWatch {
	return interceptor.NewClient(c, interceptor.Funcs{Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
		if name := keyOf(t, obj).Name; kindOf(t, obj) == kind && slices.Contains(names, name) {
			return apierrors.NewForbidden(resource, name, errors.New("denied by a policy"))
		}
		return c.Apply(ctx, obj, opts...)
	}})
}

func refusedAs(kind, name, resource string) string {
	return fmt.Sprintf("the API server refuses %s %s: %s %[2]q is forbidden: denied by a policy", kind, name, resource)
}

func triedAs(kind, name, resource string) string {
	return fmt.Sprintf("a dry run shows that the API server would refuse the next write of %s %s: %s %[2]q is forbidden: denied by a policy", kind, name, resource)
}

func lackingRoutes(t *testing.T, c client.WithWatch) client.WithWatch {
	var mu sync.Mutex
	applied := map[client.ObjectKey]bool{}
	lacks := func(key client.ObjectKey) bool {
		mu.Lock()
		defer mu.Unlock()
		return !applied[key]
	}
	return interceptor.NewClient(indexed(c), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*gatewayv1.TLSRoute); ok && lacks(key) {
				return apierrors.NewNotFound(schema.GroupResource{Group: gatewayv1.GroupName, Resource: "tlsroutes"}, key.Name)
			}
			return c.Get(ctx, key, obj, opts...)
		},
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if err := c.List(ctx, list, opts...); err != nil {
				return err
			}
			if routes, ok := list.(*gatewayv1.TLSRouteList); ok {
				routes.Items = slices.DeleteFunc(routes.Items, func(route gatewayv1.TLSRoute) bool { return lacks(client.ObjectKeyFromObject(&route)) })
			}
			return nil
		},
		Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
			err := c.Apply(ctx, obj, opts...)
			if err == nil && kindOf(t, obj) == "TLSRoute" {
				mu.Lock()
				applied[keyOf(t, obj)] = true
				mu.Unlock()
			}
			return err
		},
	})
}

func indexed(c client.WithWatch) client.WithWatch {
	return interceptor.NewClient(c, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			o := (&client.ListOptions{}).ApplyOptions(opts)
			routes, ok := list.(*gatewayv1.TLSRouteList)
			if !ok || o.FieldSelector == nil || o.FieldSelector.Empty() {
				return c.List(ctx, list, opts...)
			}
			hostname, ok := o.FieldSelector.RequiresExactMatch(workloads.HostnamesIndex)
			if !ok {
				return fmt.Errorf("no index for %s", o.FieldSelector)
			}
			all := &gatewayv1.TLSRouteList{}
			if err := c.List(ctx, all); err != nil {
				return err
			}
			routes.Items = slices.DeleteFunc(all.Items, func(route gatewayv1.TLSRoute) bool {
				return !slices.Contains(workloads.RouteHostnames(&route), hostname)
			})
			return nil
		},
	})
}

func waitFor(timeout time.Duration, done func() bool) bool {
	deadline := time.Now().Add(timeout)
	for !done() {
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(10 * time.Millisecond)
	}
	return true
}

func quiet(t *testing.T, cp *lodiav1alpha1.ControlPlane) {
	t.Helper()
	state := func() string {
		return get(t, cp).ResourceVersion + fmt.Sprint(resourceVersions(t, cp.Namespace, &gatewayv1.TLSRouteList{}))
	}
	last, since := state(), time.Now()
	testenv.Eventually(t, func() error {
		if now := state(); now != last {
			last, since = now, time.Now()
		}
		if time.Since(since) < 2*time.Second {
			return errors.New("the ControlPlane or its routes changed in the last two seconds")
		}
		return nil
	})
}
