// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads

import (
	"cmp"
	"maps"
	"net"
	"path"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	apiserverv1 "k8s.io/apiserver/pkg/apis/apiserver/v1"
	apiserverv1beta1 "k8s.io/apiserver/pkg/apis/apiserver/v1beta1"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	"k8s.io/utils/ptr"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"
	"sigs.k8s.io/yaml"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/admissionconfig"
	"go.lodia.io/lodia/internal/auditpolicy"
	"go.lodia.io/lodia/internal/authnconfig"
	"go.lodia.io/lodia/internal/certs"
	"go.lodia.io/lodia/internal/contract"
	publicdiscovery "go.lodia.io/lodia/internal/discovery"
	"go.lodia.io/lodia/internal/egress"
	"go.lodia.io/lodia/internal/envoygateway"
	"go.lodia.io/lodia/internal/etcddruid"
	"go.lodia.io/lodia/internal/goruntime"
	"go.lodia.io/lodia/internal/podsecurity"
	"go.lodia.io/lodia/internal/schedulerconfig"
	"go.lodia.io/lodia/internal/versions"
	"go.lodia.io/lodia/internal/volumewatch"
	"go.lodia.io/lodia/internal/yamlsafe"
)

const (
	apiServer         = lodiav1alpha1.APIServerComponent
	controllerManager = lodiav1alpha1.ControllerManagerComponent
	scheduler         = lodiav1alpha1.SchedulerComponent

	kubernetesPort        = contract.APIServerPort
	konnectivityPort      = 8132
	konnectivityAdminPort = 8133
	tunnelPort            = 6444
	tunnelHealthPort      = 8135

	shutdownDelay     = 15 * time.Second
	watchGrace        = 10 * time.Second
	konnectivityGrace = 10 * time.Second
	// requestTimeout is kube-apiserver's default --request-timeout
	// (https://github.com/kubernetes/kubernetes/blob/v1.37.1/staging/src/k8s.io/apiserver/pkg/server/config.go#L453).
	requestTimeout = time.Minute
	lostNodeWait   = 10 * time.Second
	// etcdGone is how late etcd answers when /livez counts it as gone.
	// A kubelet waits as long for its Lease
	// (https://github.com/kubernetes/kubernetes/blob/v1.38.0/cmd/kubelet/app/server.go#L776-L783),
	// and the probe itself has fifteen seconds.
	etcdGone = 10 * time.Second

	restartHashAnnotation = "lodia.io/restart-hash"
	secretTimesAnnotation = "lodia.io/secret-times"
	signerSocket          = "/run/signer/signer.sock"
	konnectivitySocket    = "/run/konnectivity/konnectivity-server.socket"
	waitVolume            = "lodia-exec"
	waitBinary            = "/run/lodia/lodia-exec"
	egressFile            = "egress-selector.yaml"
	authenticationFile    = "authentication-config.yaml"
	auditPolicyFile       = "audit-policy.json"
	admissionConfigFile   = "admission-config.json"
	schedulerConfigFile   = "scheduler-config.json"
	auditLogDir           = "/var/log/kube-apiserver"
	auditLogMaxSize       = "100"
	auditLogMaxBackup     = "4"
)

var components = []string{apiServer, controllerManager, scheduler}

// tenantsLogged are the containers whose log holds a tenant's text raw, so that a klog line in it can be forged.
// They run with the policy File, and since none writes that file, the kubelet never shows their log as a message.
// The API server logs the error of a tenant's webhook
// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/apiserver/pkg/admission/plugin/webhook/validating/dispatcher.go#L205-L217),
// the controller manager events with the API server's errors
// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/controller/endpointslice/endpointslice_controller.go#L275, https://github.com/kubernetes/kubernetes/blob/v1.37.3/staging/src/k8s.io/client-go/tools/record/event.go#L380-L385),
// and konnectivity-server a whole Lease of the tenant's
// (https://github.com/kubernetes-sigs/apiserver-network-proxy/blob/v0.37.2/pkg/util/leases.go#L33).
var tenantsLogged = []string{apiServer, controllerManager, "konnectivity-server"}

func messagePolicy(container string) corev1.TerminationMessagePolicy {
	if slices.Contains(tenantsLogged, container) {
		return corev1.TerminationMessageReadFile
	}
	return corev1.TerminationMessageFallbackToLogsOnError
}

// restartsFor are PKI's Secrets for whose lodia.io/restart-time a component restarts
// (docs/decisions/trust-ends-with-a-restart.md).
// It reads them only when it starts, but for its certificate, the CAs of its clients and the ServiceAccount keys, whose old connections end with it, and reloads the others.
// The certificate restarts it where a cluster CA without a link signs it: a connection that stands would hide from its client that the next one is refused.
func restartsFor(images versions.Images) map[string][]lodiav1alpha1.Secret {
	out := map[string][]lodiav1alpha1.Secret{
		apiServer:         {lodiav1alpha1.ClientCASecret, lodiav1alpha1.FrontProxyCASecret, lodiav1alpha1.EtcdCASecret, lodiav1alpha1.APIServerServingSecret, lodiav1alpha1.ServiceAccountKeysSecret},
		controllerManager: {lodiav1alpha1.CABundleSecret},
	}
	// @todo: goes once every konnectivity-server that a tenant can run reloads its certificate (todo.md).
	if !images.KonnectivityReloads() {
		out[apiServer] = append(out[apiServer], lodiav1alpha1.KonnectivityServerSecret)
	}
	return out
}

// anonymousPaths are all that the API server answers without credentials.
// `kubeadm join` reads cluster-info before it has any.
var anonymousPaths = []string{"/healthz", "/livez", contract.APIServerReadyzPath, "/api/v1/namespaces/kube-public/configmaps/cluster-info"}

func deploymentName(cp, component string) string { return cp + "-" + component }

func podLabels(cp, component string) map[string]string {
	return map[string]string{lodiav1alpha1.ControlPlaneLabel: cp, lodiav1alpha1.ComponentLabel: component}
}

func objectMeta(cp *lodiav1alpha1.ControlPlane, name string) metav1.ObjectMeta {
	return metav1.ObjectMeta{
		Name:            name,
		Namespace:       cp.Namespace,
		Labels:          map[string]string{lodiav1alpha1.ControlPlaneLabel: cp.Name},
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(cp, lodiav1alpha1.GroupVersion.WithKind("ControlPlane"))},
	}
}

func podService(cp *lodiav1alpha1.ControlPlane, name string, port corev1.ServicePort) *corev1.Service {
	svc := &corev1.Service{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Service"},
		ObjectMeta: objectMeta(cp, name),
		Spec: corev1.ServiceSpec{
			Type:     corev1.ServiceTypeNodePort,
			Selector: podLabels(cp.Name, apiServer),
			Ports:    []corev1.ServicePort{port},
		},
	}
	if lb := cp.Spec.Endpoint.LoadBalancer; lb != nil {
		svc.Spec.Type = corev1.ServiceTypeLoadBalancer
		if lb.LoadBalancerClass != "" {
			svc.Spec.LoadBalancerClass = new(lb.LoadBalancerClass)
		}
		for _, cidr := range lb.LoadBalancerSourceRanges {
			svc.Spec.LoadBalancerSourceRanges = append(svc.Spec.LoadBalancerSourceRanges, string(cidr))
		}
	}
	if cp.Spec.Endpoint.Gateway != (lodiav1alpha1.GatewayEndpoint{}) {
		svc.Spec.Type = corev1.ServiceTypeClusterIP
	}
	return svc
}

func service(cp *lodiav1alpha1.ControlPlane) *corev1.Service {
	svc := podService(cp, lodiav1alpha1.APIServerServiceName(cp.Name),
		corev1.ServicePort{Name: "https", Protocol: corev1.ProtocolTCP, Port: lodiav1alpha1.APIServerServicePort, TargetPort: intstr.FromString("https")})
	if lb := cp.Spec.Endpoint.LoadBalancer; lb != nil {
		svc.Annotations = lb.Annotations
		svc.Spec.ExternalTrafficPolicy = lb.ExternalTrafficPolicy
	}
	if cp.Spec.Endpoint.Gateway != (lodiav1alpha1.GatewayEndpoint{}) {
		svc.Spec.Ports = append(svc.Spec.Ports, corev1.ServicePort{Name: "tunnel", Protocol: corev1.ProtocolTCP, Port: tunnelPort, TargetPort: intstr.FromString("tunnel")})
	}
	return svc
}

func konnectivityService(cp *lodiav1alpha1.ControlPlane) *corev1.Service {
	svc := podService(cp, lodiav1alpha1.KonnectivityServiceName(cp.Name),
		corev1.ServicePort{Name: "konnectivity", Protocol: corev1.ProtocolTCP, Port: konnectivityPort, TargetPort: intstr.FromString("konnectivity")})
	// The agents have to reach a new pod while its kube-apiserver waits for them.
	svc.Spec.PublishNotReadyAddresses = true
	if lb := cp.Spec.Endpoint.LoadBalancer; lb != nil && lb.Konnectivity != nil {
		svc.Annotations = lb.Konnectivity.Annotations
	}
	return svc
}

// routes spells out what the API server would fill in, so that a route read back equals its render.
func routes(cp *lodiav1alpha1.ControlPlane) []*gatewayv1.TLSRoute {
	gateway := cp.Spec.Endpoint.Gateway
	var out []*gatewayv1.TLSRoute
	for _, route := range []struct {
		name     string
		hostname lodiav1alpha1.Hostname
		service  string
		port     int32
	}{
		{cp.Name + "-" + apiServer, gateway.Hostnames.APIServer, lodiav1alpha1.APIServerServiceName(cp.Name), lodiav1alpha1.APIServerServicePort},
		{konnectivityRoute(cp.Name), gateway.Hostnames.Konnectivity, lodiav1alpha1.KonnectivityServiceName(cp.Name), konnectivityPort},
		{cp.Name + "-tunnel", gateway.Hostnames.Tunnel, lodiav1alpha1.APIServerServiceName(cp.Name), tunnelPort},
	} {
		out = append(out, &gatewayv1.TLSRoute{
			TypeMeta:   metav1.TypeMeta{APIVersion: gatewayv1.GroupVersion.String(), Kind: "TLSRoute"},
			ObjectMeta: objectMeta(cp, route.name),
			Spec: gatewayv1.TLSRouteSpec{
				CommonRouteSpec: gatewayv1.CommonRouteSpec{ParentRefs: []gatewayv1.ParentReference{{
					Group:       new(gatewayv1.Group(gatewayv1.GroupName)),
					Kind:        new(gatewayv1.Kind("Gateway")),
					Namespace:   new(gatewayv1.Namespace(gateway.ParentRef.Namespace)),
					Name:        gatewayv1.ObjectName(gateway.ParentRef.Name),
					SectionName: new(gatewayv1.SectionName(gateway.ParentRef.SectionName)),
				}}},
				Hostnames: []gatewayv1.Hostname{gatewayv1.Hostname(route.hostname)},
				Rules: []gatewayv1.TLSRouteRule{{BackendRefs: []gatewayv1.BackendRef{{
					BackendObjectReference: gatewayv1.BackendObjectReference{
						Group: new(gatewayv1.Group("")),
						Kind:  new(gatewayv1.Kind("Service")),
						Name:  gatewayv1.ObjectName(route.service),
						Port:  new(route.port),
					},
					Weight: new(int32(1)),
				}}}},
			},
		})
	}
	return out
}

func konnectivityRoute(cp string) string { return cp + "-konnectivity" }

// konnectivityPolicy keeps the agents' way to a pod that is not ready yet.
// The Service marks its endpoint ready, but Envoy Gateway drains one that is not serving
// (https://github.com/envoyproxy/gateway/blob/v1.9.3/internal/gatewayapi/route.go#L3374-L3383).
// @todo: remove, with its write and the kind's detection, once every Envoy Gateway release still supported upstream routes on ready (envoyproxy/gateway#10729) and the gateway gate pins one (todo.md).
func konnectivityPolicy(cp *lodiav1alpha1.ControlPlane) *envoygateway.BackendTrafficPolicy {
	name := konnectivityRoute(cp.Name)
	return &envoygateway.BackendTrafficPolicy{
		TypeMeta:   metav1.TypeMeta{APIVersion: envoygateway.GroupVersion.String(), Kind: "BackendTrafficPolicy"},
		ObjectMeta: objectMeta(cp, name),
		Spec: envoygateway.BackendTrafficPolicySpec{
			TargetRefs: []gatewayv1.LocalPolicyTargetReference{{Group: gatewayv1.GroupName, Kind: "TLSRoute", Name: gatewayv1.ObjectName(name)}},
			// To the Service's cluster IP, where kube-proxy goes by ready
			// (https://github.com/envoyproxy/gateway/blob/v1.9.3/api/v1alpha1/backendtrafficpolicy_types.go#L149-L155).
			RoutingType: "Service",
			// So that a policy of the platform's on the Gateway stays in force.
			MergeType: "StrategicMerge",
		},
	}
}

func egressSelector() ([]byte, error) {
	return yaml.Marshal(apiserverv1beta1.EgressSelectorConfiguration{
		TypeMeta: metav1.TypeMeta{APIVersion: apiserverv1beta1.SchemeGroupVersion.String(), Kind: "EgressSelectorConfiguration"},
		EgressSelections: []apiserverv1beta1.EgressSelection{{
			Name: "cluster",
			Connection: apiserverv1beta1.Connection{
				ProxyProtocol: apiserverv1beta1.ProtocolGRPC,
				Transport:     &apiserverv1beta1.Transport{UDS: &apiserverv1beta1.UDSTransport{UDSName: konnectivitySocket}},
			},
		}},
	})
}

// authentication is JSON with escapes, since the strings of an authenticator may hold runes that an apply refuses.
func authentication(jwt []apiserverv1.JWTAuthenticator) ([]byte, error) {
	anonymous := &apiserverv1.AnonymousAuthConfig{Enabled: true}
	for _, path := range anonymousPaths {
		anonymous.Conditions = append(anonymous.Conditions, apiserverv1.AnonymousAuthCondition{Path: path})
	}
	return authenticating(apiserverv1.AuthenticationConfiguration{
		TypeMeta:  metav1.TypeMeta{APIVersion: apiserverv1.SchemeGroupVersion.String(), Kind: "AuthenticationConfiguration"},
		Anonymous: anonymous,
	}, jwt)
}

func authenticating(file apiserverv1.AuthenticationConfiguration, jwt []apiserverv1.JWTAuthenticator) ([]byte, error) {
	file.JWT = append([]apiserverv1.JWTAuthenticator{}, jwt...)
	return yamlsafe.JSON(file)
}

// withoutAuthenticators is a stored authentication file as the restart hash takes it (configMaps).
func withoutAuthenticators(stored string) ([]byte, error) {
	file := apiserverv1.AuthenticationConfiguration{}
	if err := yaml.UnmarshalStrict([]byte(stored), &file); err != nil {
		return nil, err
	}
	return authenticating(file, nil)
}

func jwtAuthenticators(cp *lodiav1alpha1.ControlPlane) ([]apiserverv1.JWTAuthenticator, error) {
	settings := ptr.Deref(cp.Spec.APIServer, lodiav1alpha1.APIServer{})
	if settings.Authentication == nil {
		return nil, nil
	}
	jwt, err := authnconfig.Upstream(settings.Authentication.JWT)
	if err != nil {
		return nil, err
	}
	for i := range jwt {
		if jwt[i].Issuer.EgressSelectorType == apiserverv1.EgressSelectorControlPlane {
			// Without a type kube-apiserver dials directly, too, so the egress file, which it reads only when it starts, needs no entry for it.
			jwt[i].Issuer.EgressSelectorType = ""
		} else {
			jwt[i].Issuer.EgressSelectorType = apiserverv1.EgressSelectorCluster
		}
		// kube-apiserver refuses an expression that stands twice.
		if !slices.ContainsFunc(jwt[i].UserValidationRules, func(r apiserverv1.UserValidationRule) bool { return r.Expression == reservedNames.Expression }) {
			jwt[i].UserValidationRules = append(jwt[i].UserValidationRules, reservedNames)
		}
	}
	return jwt, nil
}

// reservedNames keeps a token from being a node, a ServiceAccount, a member of system:masters or the user of a KubeconfigRequest's certificate.
var reservedNames = apiserverv1.UserValidationRule{
	Expression: "!user.username.startsWith('system:') && !user.username.startsWith('lodia:') && !user.groups.exists(g, g.startsWith('system:') || g.startsWith('lodia:'))",
	Message:    "system: and lodia: names are reserved",
}

func configMaps(cp *lodiav1alpha1.ControlPlane) (written, hashed []*corev1.ConfigMap, err error) {
	egress, err := egressSelector()
	if err != nil {
		return nil, nil, err
	}
	jwt, err := jwtAuthenticators(cp)
	if err != nil {
		return nil, nil, err
	}
	authn, err := authentication(jwt)
	if err != nil {
		return nil, nil, err
	}
	// The hash leaves the JWT authenticators out: kube-apiserver reloads those, but never the anonymous section.
	anonymous, err := authentication(nil)
	if err != nil {
		return nil, nil, err
	}
	written = []*corev1.ConfigMap{configMap(cp, "egress-selector", egressFile, egress), configMap(cp, "authentication-config", authenticationFile, authn)}
	hashed = []*corev1.ConfigMap{written[0], configMap(cp, "authentication-config", authenticationFile, anonymous)}
	if audited(cp) {
		policy, err := auditpolicy.File(cp.Spec.APIServer.Audit.Policy)
		if err != nil {
			return nil, nil, err
		}
		c := configMap(cp, "audit-policy", auditPolicyFile, policy)
		written, hashed = append(written, c), append(hashed, c)
	}
	if name := admissionConfig(cp); name != "" {
		file, err := admissionconfig.File(cp.Spec.APIServer.Admission)
		if err != nil {
			return nil, nil, err
		}
		c := configMap(cp, name, admissionConfigFile, file)
		written, hashed = append(written, c), append(hashed, c)
	}
	file, err := schedulerconfig.File("/etc/lodia/kubeconfig/"+lodiav1alpha1.KubeconfigKey, ptr.Deref(cp.Spec.Scheduler, lodiav1alpha1.Scheduler{}).NodeResourcesFit)
	if err != nil {
		return nil, nil, err
	}
	c := configMap(cp, "scheduler-config", schedulerConfigFile, file)
	return append(written, c), append(hashed, c), nil
}

func mountedBy(cp string, c *corev1.ConfigMap) string {
	if c.Name == cp+"-scheduler-config" {
		return scheduler
	}
	return apiServer
}

func audited(cp *lodiav1alpha1.ControlPlane) bool {
	return cp.Spec.APIServer != nil && len(cp.Spec.APIServer.Audit.Policy.Rules) > 0
}

// admissionConfig names the ConfigMap of the admission configuration.
// kube-apiserver does not start with EventRateLimit enabled and no limits
// (https://github.com/kubernetes/kubernetes/blob/v1.38.0/plugin/pkg/admission/eventratelimit/apis/eventratelimit/validation/validation.go#L36-L38).
// So a file with limits has a name of its own: an edit that takes away the limits alone leaves it to the replicas of the older template.
func admissionConfig(cp *lodiav1alpha1.ControlPlane) string {
	admission := ptr.Deref(cp.Spec.APIServer, lodiav1alpha1.APIServer{}).Admission
	switch {
	case len(admission.EventRateLimit.Limits) > 0:
		return "admission-config"
	case !reflect.ValueOf(admission).IsZero():
		return "pod-security-config"
	}
	return ""
}

// optionalFiles are the ConfigMaps of the API server that only some specs have.
var optionalFiles = []string{"audit-policy", "admission-config", "pod-security-config"}

func named(config []*corev1.ConfigMap, cp *lodiav1alpha1.ControlPlane, suffix string) *corev1.ConfigMap {
	if i := slices.IndexFunc(config, func(c *corev1.ConfigMap) bool { return c.Name == cp.Name+"-"+suffix }); i >= 0 {
		return config[i]
	}
	return nil
}

func configMap(cp *lodiav1alpha1.ControlPlane, suffix, key string, content []byte) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
		ObjectMeta: objectMeta(cp, cp.Name+"-"+suffix),
		Data:       map[string]string{key: string(content)},
	}
}

type rendering struct {
	cp          *lodiav1alpha1.ControlPlane
	images      versions.Images
	signerImage string
	execImage   string
	revision    string
	endpoint    *lodiav1alpha1.EndpointStatus
	hashes      map[string]string
	// restarts are by component the time of the etcd member's restore that it restarts for, and restartTimes that of its Secrets.
	restarts     map[string]string
	restartTimes map[string]time.Time
	// secretTimes are the times of the Secrets themselves, also where one goes back with a copy.
	// An API server waits until it has its bundles, keys and certificates as of their times or later, and a controller manager its root-ca-file.
	secretTimes map[lodiav1alpha1.Secret]time.Time
	defaults    map[string]lodiav1alpha1.Resources
	// issuers begin with the one that signs.
	issuers []string
	// held keeps the controller manager at 0 replicas until a restore is released.
	held bool
}

func (r rendering) deployments() []*appsv1.Deployment {
	return []*appsv1.Deployment{r.apiServer(), r.controllerManager(), r.scheduler()}
}

func etcdURL(cp string) string {
	host, port := etcddruid.Endpoint(contract.EtcdName(cp))
	return "https://" + net.JoinHostPort(host, strconv.Itoa(int(port)))
}

func (r rendering) apiServer() *appsv1.Deployment {
	cp := r.cp
	settings := ptr.Deref(cp.Spec.APIServer, lodiav1alpha1.APIServer{})
	replicas := cmp.Or(settings.Replicas, defaultReplicas(cp))
	flags := map[string]string{
		advertiseFlag:                                 r.endpoint.InCluster.Host,
		"allow-privileged":                            "true",
		"api-audiences":                               defaultIssuer(cp),
		"authentication-config":                       "/etc/lodia/authentication/" + authenticationFile,
		"authorization-mode":                          "Node,RBAC",
		"client-ca-file":                              "/etc/lodia/client-ca/" + lodiav1alpha1.CACertKey,
		"egress-selector-config-file":                 "/etc/lodia/egress/" + egressFile,
		"enable-admission-plugins":                    "NodeRestriction",
		"enable-bootstrap-token-auth":                 "true",
		"encryption-provider-config":                  "/etc/lodia/encryption/" + lodiav1alpha1.EncryptionConfigKey,
		"encryption-provider-config-automatic-reload": "true",
		"endpoint-reconciler-type":                    "none",
		"etcd-cafile":                                 "/etc/lodia/etcd-ca/" + lodiav1alpha1.CACertKey,
		"etcd-certfile":                               "/etc/lodia/etcd-client/" + lodiav1alpha1.TLSCertKey,
		"etcd-healthcheck-timeout":                    etcdGone.String(),
		"etcd-keyfile":                                "/etc/lodia/etcd-client/" + lodiav1alpha1.TLSPrivateKeyKey,
		"etcd-servers":                                etcdURL(cp.Name),
		"kubelet-client-certificate":                  "/etc/lodia/kubelet-client/" + lodiav1alpha1.TLSCertKey,
		"kubelet-client-key":                          "/etc/lodia/kubelet-client/" + lodiav1alpha1.TLSPrivateKeyKey,
		"kubelet-preferred-address-types":             "InternalIP,ExternalIP,Hostname",
		"profiling":                                   "false",
		"proxy-client-cert-file":                      "/etc/lodia/front-proxy-client/" + lodiav1alpha1.TLSCertKey,
		"proxy-client-key-file":                       "/etc/lodia/front-proxy-client/" + lodiav1alpha1.TLSPrivateKeyKey,
		"requestheader-allowed-names":                 contract.FrontProxyClientCommonName,
		"requestheader-client-ca-file":                "/etc/lodia/front-proxy-ca/" + lodiav1alpha1.CACertKey,
		"requestheader-extra-headers-prefix":          "X-Remote-Extra-",
		"requestheader-group-headers":                 "X-Remote-Group",
		"requestheader-username-headers":              "X-Remote-User",
		"secure-port":                                 strconv.Itoa(kubernetesPort),
		"service-account-jwks-uri":                    publicdiscovery.JWKSURI(r.issuers[0]),
		"service-account-signing-endpoint":            signerSocket,
		"service-cluster-ip-range":                    joined(cp.Spec.Networking.ServiceCIDRs),
		"shutdown-delay-duration":                     "0s",
		"shutdown-watch-termination-grace-period":     watchGrace.String(),
		"tls-cert-file":                               "/etc/lodia/serving/" + lodiav1alpha1.TLSCertKey,
		"tls-private-key-file":                        "/etc/lodia/serving/" + lodiav1alpha1.TLSPrivateKeyKey,
	}
	if replicas > 1 {
		flags["goaway-chance"] = "0.001"
	}
	if audited(cp) {
		maps.Copy(flags, map[string]string{
			"audit-policy-file":          "/etc/lodia/audit-policy/" + auditPolicyFile,
			"audit-log-path":             auditLogDir + "/audit.log",
			"audit-log-maxsize":          auditLogMaxSize,
			"audit-log-maxbackup":        auditLogMaxBackup,
			"audit-log-maxage":           "0",
			"audit-log-truncate-enabled": "true",
		})
	}
	if admissionConfig(cp) != "" {
		flags["admission-control-config-file"] = "/etc/lodia/admission-config/" + admissionConfigFile
	}
	if len(settings.Admission.EventRateLimit.Limits) > 0 {
		flags["enable-admission-plugins"] += "," + admissionconfig.EventRateLimit
	}
	gates := map[string]bool{}
	maps.Copy(gates, settings.FeatureGates)
	maps.Copy(gates, versions.APIServerGates)
	container := corev1.Container{
		Name:                     apiServer,
		Image:                    r.images.APIServer,
		Command:                  command(apiServer, flags, map[string][]string{issuerFlag: r.issuers}, settings.ExtraArgs, gates),
		Env:                      askedTimes(),
		Ports:                    []corev1.ContainerPort{{Name: "https", ContainerPort: kubernetesPort, Protocol: corev1.ProtocolTCP}},
		ReadinessProbe:           readinessProbe(contract.APIServerReadyPath, intstr.FromString("https")),
		LivenessProbe:            livenessProbe("/livez", intstr.FromString("https")),
		StartupProbe:             startupProbe("/livez", intstr.FromString("https")),
		TerminationMessagePolicy: messagePolicy(apiServer),
		// @todo: kube-apiserver closes its signer connection on SIGTERM (kubernetes#142980), so the shutdown delay is a preStop sleep; undo with todo.md's signer item.
		Lifecycle: &corev1.Lifecycle{PreStop: &corev1.LifecycleHandler{Sleep: &corev1.SleepAction{Seconds: int64(shutdownDelay / time.Second)}}},
		Resources: r.resources(apiServer, settings.Resources),
		VolumeMounts: mounts(
			"serving", "client-ca", "kubelet-client", "front-proxy-ca", "front-proxy-client",
			"etcd-ca", "etcd-client", "encryption", "authentication", "egress",
		),
	}
	// Without etcd kube-apiserver does not end by itself (docs/decisions/api-servers-end-before-etcd.md), and its next start waits for the end.
	container.LivenessProbe.TerminationGracePeriodSeconds = new(int64((shutdownDelay + watchGrace + 5*time.Second) / time.Second))
	if cp.Spec.HighAvailability != (lodiav1alpha1.HighAvailability{}) {
		container.ReadinessProbe.PeriodSeconds, container.ReadinessProbe.FailureThreshold = 2, 5
	}
	container.VolumeMounts = append(container.VolumeMounts,
		corev1.VolumeMount{Name: "konnectivity-socket", MountPath: "/run/konnectivity"},
		corev1.VolumeMount{Name: "signer-socket", MountPath: "/run/signer"},
	)
	if audited(cp) {
		container.VolumeMounts = append(container.VolumeMounts, append(mounts("audit-policy"), corev1.VolumeMount{Name: "audit-log", MountPath: auditLogDir})...)
	}
	if admissionConfig(cp) != "" {
		container.VolumeMounts = append(container.VolumeMounts, mounts("admission-config")...)
	}
	konnectivityFlags := map[string]string{
		"uds-name":                  konnectivitySocket,
		"delete-existing-uds-file":  "true",
		"server-port":               "0",
		"mode":                      "grpc",
		"agent-port":                strconv.Itoa(konnectivityPort),
		"admin-port":                strconv.Itoa(konnectivityAdminPort),
		"health-port":               "8134",
		"cluster-cert":              "/etc/lodia/konnectivity-server/" + lodiav1alpha1.TLSCertKey,
		"cluster-key":               "/etc/lodia/konnectivity-server/" + lodiav1alpha1.TLSPrivateKeyKey,
		"kubeconfig":                "/etc/lodia/konnectivity-kubeconfig/" + lodiav1alpha1.KubeconfigKey,
		"agent-namespace":           "kube-system",
		"agent-service-account":     "konnectivity-agent",
		"authentication-audience":   "system:konnectivity-server",
		"proxy-strategies":          "destHost,default",
		"enable-lease-controller":   "true",
		"lease-namespace":           metav1.NamespacePublic,
		"graceful-shutdown-timeout": konnectivityGrace.String(),
		"keepalive-time":            "30s",
	}
	if r.images.KonnectivityReloads() {
		konnectivityFlags["enable-tls-certificate-reload"] = "true"
	}
	konnectivity := corev1.Container{
		Name:          "konnectivity-server",
		Image:         r.images.KonnectivityServer,
		RestartPolicy: new(corev1.ContainerRestartPolicyAlways),
		Command:       command("/proxy-server", konnectivityFlags, nil, nil, nil),
		Ports:         []corev1.ContainerPort{{Name: "konnectivity", ContainerPort: konnectivityPort, Protocol: corev1.ProtocolTCP}},
		StartupProbe: &corev1.Probe{
			ProbeHandler:     corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/healthz", Port: intstr.FromInt32(8134)}},
			PeriodSeconds:    1,
			FailureThreshold: 30,
		},
		LivenessProbe: &corev1.Probe{
			ProbeHandler:        corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/healthz", Port: intstr.FromInt32(8134)}},
			InitialDelaySeconds: 10,
			PeriodSeconds:       10,
		},
		TerminationMessagePolicy: messagePolicy("konnectivity-server"),
		Resources:                r.resources("konnectivity-server", nil),
		VolumeMounts:             append(mounts("konnectivity-server", "konnectivity-kubeconfig"), corev1.VolumeMount{Name: "konnectivity-socket", MountPath: "/run/konnectivity"}),
	}
	signer := corev1.Container{
		Name:          "lodia-signer",
		Image:         r.signerImage,
		RestartPolicy: new(corev1.ContainerRestartPolicyAlways),
		Args:          []string{"--socket=" + signerSocket, "--keys-dir=/keys"},
		Env:           askedTimes(),
		StartupProbe: &corev1.Probe{
			ProbeHandler:     corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/readyz", Port: intstr.FromInt32(8081)}},
			PeriodSeconds:    1,
			FailureThreshold: waitingStart,
		},
		LivenessProbe: &corev1.Probe{
			ProbeHandler:  corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/healthz", Port: intstr.FromInt32(8081)}},
			PeriodSeconds: 10,
		},
		TerminationMessagePolicy: messagePolicy("lodia-signer"),
		Resources:                r.resources("lodia-signer", nil),
		VolumeMounts: []corev1.VolumeMount{
			{Name: "signer-socket", MountPath: "/run/signer"},
			{Name: "sa-keys", MountPath: "/keys", ReadOnly: true},
		},
	}
	sidecars := []corev1.Container{konnectivity, signer}
	asked := map[string]lodiav1alpha1.Secret{
		"client-ca-file":               lodiav1alpha1.ClientCASecret,
		"etcd-cafile":                  lodiav1alpha1.EtcdCASecret,
		"keys-dir":                     lodiav1alpha1.ServiceAccountKeysSecret,
		"requestheader-client-ca-file": lodiav1alpha1.FrontProxyCASecret,
		"tls-cert-file":                lodiav1alpha1.APIServerServingSecret,
	}
	// @todo: goes once every konnectivity-server that a tenant can run reloads its certificate (todo.md).
	if !r.images.KonnectivityReloads() {
		asked["cluster-cert"] = lodiav1alpha1.KonnectivityServerSecret
		sidecars = slices.Insert(sidecars, 0, r.waitSecrets("cluster-cert", konnectivityFlags["cluster-cert"], "konnectivity-server"))
	}
	secrets := map[string]lodiav1alpha1.Secret{
		"serving":                 lodiav1alpha1.APIServerServingSecret,
		"client-ca":               lodiav1alpha1.ClientCASecret,
		"kubelet-client":          lodiav1alpha1.APIServerKubeletClientSecret,
		"front-proxy-ca":          lodiav1alpha1.FrontProxyCASecret,
		"front-proxy-client":      lodiav1alpha1.FrontProxyClientSecret,
		"etcd-ca":                 lodiav1alpha1.EtcdCASecret,
		"etcd-client":             lodiav1alpha1.APIServerEtcdClientSecret,
		"encryption":              lodiav1alpha1.EncryptionConfigSecret,
		"konnectivity-server":     lodiav1alpha1.KonnectivityServerSecret,
		"konnectivity-kubeconfig": lodiav1alpha1.KonnectivityKubeconfigSecret,
		"sa-keys":                 lodiav1alpha1.ServiceAccountKeysSecret,
	}
	if gateway := cp.Spec.Endpoint.Gateway; gateway != (lodiav1alpha1.GatewayEndpoint{}) {
		sidecars = append(sidecars, r.tunnel(gateway))
		secrets["tunnel-serving"] = lodiav1alpha1.TunnelServingSecret
	}
	sidecars = append(sidecars, r.gate())
	volumes := append(secretVolumes(cp.Name, secrets),
		configMapVolume("authentication", cp.Name+"-authentication-config"),
		configMapVolume("egress", cp.Name+"-egress-selector"),
		corev1.Volume{Name: "konnectivity-socket", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		corev1.Volume{Name: "signer-socket", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
	)
	if audited(cp) {
		// The sidecar that is declared last stops first, once kube-apiserver has exited, so that it has what is left of the pod's grace to copy the rest
		// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/kubelet/kuberuntime/kuberuntime_termination_order.go#L69-L92).
		sidecars = append(sidecars, r.audit())
		volumes = append(volumes,
			configMapVolume("audit-policy", cp.Name+"-audit-policy"),
			// No sizeLimit: kube-apiserver bounds its files, and a limit that they pass would evict the pod.
			corev1.Volume{Name: "audit-log", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		)
	}
	if name := admissionConfig(cp); name != "" {
		volumes = append(volumes, configMapVolume("admission-config", cp.Name+"-"+name))
	}
	d := r.deployment(apiServer, replicas, r.waitingFirst(corev1.PodSpec{
		InitContainers:                sidecars,
		Containers:                    []corev1.Container{container},
		Volumes:                       volumes,
		TerminationGracePeriodSeconds: new(int64((shutdownDelay + requestTimeout + konnectivityGrace + 5*time.Second) / time.Second)),
	}, "wait-etcd"))
	r.asks(d, asked)
	if cp.Spec.Endpoint.Gateway != (lodiav1alpha1.GatewayEndpoint{}) {
		// The last number is the most that a connection keeps in the memory of kube-apiserver for a client that does not read (docs/decisions/a-session-of-the-tunnel-is-bounded.md).
		// Without a Gateway a distant client dials the pod itself, and this would slow it.
		d.Spec.Template.Spec.SecurityContext.Sysctls = []corev1.Sysctl{{Name: "net.ipv4.tcp_wmem", Value: "4096 16384 524288"}}
	}
	return d
}

// asks has the pods of d ask for the Secret behind each flag as of its time, where it has one.
// By an annotation, since a held tenant gets no other change of its pods (repairs).
func (r rendering) asks(d *appsv1.Deployment, byFlag map[string]lodiav1alpha1.Secret) {
	var out []string
	for _, flag := range slices.Sorted(maps.Keys(byFlag)) {
		if at := r.secretTimes[byFlag[flag]]; !at.IsZero() {
			out = append(out, flag+"="+annotated(metav1.NewTime(at)))
		}
	}
	d.Spec.Template.Annotations[secretTimesAnnotation] = strings.Join(out, ",")
}

func askedTimes() []corev1.EnvVar {
	return []corev1.EnvVar{{Name: volumewatch.TimesEnv, ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.annotations['" + secretTimesAnnotation + "']"}}}}
}

func (r rendering) gate() corev1.Container {
	return corev1.Container{
		Name:  "konnectivity-gate",
		Image: r.execImage,
		Args: []string{
			"gate",
			"--kubeconfig=/etc/lodia/konnectivity-kubeconfig/" + lodiav1alpha1.KubeconfigKey,
			"--metrics=http://" + net.JoinHostPort("127.0.0.1", strconv.Itoa(konnectivityAdminPort)) + "/metrics",
		},
		TerminationMessagePolicy: messagePolicy("konnectivity-gate"),
		Resources:                r.resources("konnectivity-gate", nil),
		VolumeMounts:             mounts("konnectivity-kubeconfig"),
	}
}

// audit has no probe: one that restarted this container alone would cut the event that it copies.
func (r rendering) audit() corev1.Container {
	return corev1.Container{
		Name:          lodiav1alpha1.AuditContainer,
		Image:         r.execImage,
		RestartPolicy: new(corev1.ContainerRestartPolicyAlways),
		Args:          []string{"audit", "--file=" + auditLogDir + "/audit.log", "--position=" + auditLogDir + "/position.json"},
		// Its log is the tenant's events, so its error goes into the termination file.
		TerminationMessagePolicy: corev1.TerminationMessageReadFile,
		Resources:                r.resources(lodiav1alpha1.AuditContainer, nil),
		VolumeMounts:             []corev1.VolumeMount{{Name: "audit-log", MountPath: auditLogDir}},
	}
}

// tunnel has no readiness probe: one that failed would take the replica's API out of the Service with it.
func (r rendering) tunnel(gateway lodiav1alpha1.GatewayEndpoint) corev1.Container {
	health := corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/healthz", Port: intstr.FromInt32(tunnelHealthPort)}}
	return corev1.Container{
		Name:          "tunnel",
		Image:         r.execImage,
		RestartPolicy: new(corev1.ContainerRestartPolicyAlways),
		Args: []string{
			"serve",
			"--listen=:" + strconv.Itoa(tunnelPort),
			"--hostname=" + string(gateway.Hostnames.Tunnel),
			"--cert-dir=/etc/lodia/tunnel-serving",
			"--upstream=127.0.0.1:" + strconv.Itoa(kubernetesPort),
			"--health-probe-bind-address=:" + strconv.Itoa(tunnelHealthPort),
		},
		Ports:                    []corev1.ContainerPort{{Name: "tunnel", ContainerPort: tunnelPort, Protocol: corev1.ProtocolTCP}},
		StartupProbe:             &corev1.Probe{ProbeHandler: health, PeriodSeconds: 1, FailureThreshold: 30},
		LivenessProbe:            &corev1.Probe{ProbeHandler: *health.DeepCopy(), PeriodSeconds: 10},
		TerminationMessagePolicy: messagePolicy("tunnel"),
		Resources:                r.resources("tunnel", nil),
		VolumeMounts:             mounts("tunnel-serving"),
	}
}

func (r rendering) controllerManager() *appsv1.Deployment {
	cp := r.cp
	settings := ptr.Deref(cp.Spec.ControllerManager, lodiav1alpha1.Component{})
	kubeconfig := "/etc/lodia/kubeconfig/" + lodiav1alpha1.KubeconfigKey
	flags := map[string]string{
		"allocate-node-cidrs":                      "true",
		"authentication-kubeconfig":                kubeconfig,
		"authorization-kubeconfig":                 kubeconfig,
		"bind-address":                             "0.0.0.0",
		"client-ca-file":                           "/etc/lodia/client-ca/" + lodiav1alpha1.CACertKey,
		"cluster-cidr":                             joined(cp.Spec.Networking.PodCIDRs),
		"cluster-name":                             cp.Name,
		"cluster-signing-duration":                 certs.KubeletClientLifetime.String(),
		"cluster-signing-kubelet-client-cert-file": "/etc/lodia/kubelet-signer/" + lodiav1alpha1.TLSCertKey,
		"cluster-signing-kubelet-client-key-file":  "/etc/lodia/kubelet-signer/" + lodiav1alpha1.TLSPrivateKeyKey,
		"controllers":                              "*,bootstrap-signer-controller,token-cleaner-controller",
		"kubeconfig":                               kubeconfig,
		"leader-elect":                             "true",
		"leader-elect-lease-duration":              contract.ControllerManagerLeaseDuration.String(),
		"leader-elect-renew-deadline":              contract.ControllerManagerRenewDeadline.String(),
		"leader-elect-resource-lock":               resourcelock.LeasesResourceLock,
		"leader-elect-resource-name":               contract.ControllerManagerLease,
		"leader-elect-resource-namespace":          contract.LeaderElectionNamespace,
		"leader-elect-retry-period":                contract.ControllerManagerRetryPeriod.String(),
		"node-monitor-grace-period":                strconv.Itoa(int(contract.NodeMonitorGracePeriod/time.Second)) + "s",
		"node-monitor-period":                      contract.NodeMonitorPeriod.String(),
		"requestheader-client-ca-file":             "/etc/lodia/front-proxy-ca/" + lodiav1alpha1.CACertKey,
		"root-ca-file":                             "/etc/lodia/ca-bundle/" + lodiav1alpha1.CACertKey,
		"service-cluster-ip-range":                 joined(cp.Spec.Networking.ServiceCIDRs),
		"use-service-account-credentials":          "true",
	}
	container := corev1.Container{
		Name:                     controllerManager,
		Image:                    r.images.ControllerManager,
		Command:                  command(controllerManager, flags, nil, settings.ExtraArgs, settings.FeatureGates),
		LivenessProbe:            livenessProbe("/healthz", intstr.FromInt32(10257)),
		StartupProbe:             httpsProbe("/healthz", intstr.FromInt32(10257), 0, 240, 1),
		TerminationMessagePolicy: messagePolicy(controllerManager),
		Resources:                r.resources(controllerManager, settings.Resources),
		VolumeMounts:             mounts("kubeconfig", "client-ca", "front-proxy-ca", "kubelet-signer", "ca-bundle"),
	}
	d := r.deployment(controllerManager, defaultReplicas(cp), corev1.PodSpec{
		InitContainers: []corev1.Container{r.waitSecrets("root-ca-file", flags["root-ca-file"], "ca-bundle")},
		Containers:     []corev1.Container{container},
		Volumes: secretVolumes(cp.Name, map[string]lodiav1alpha1.Secret{
			"kubeconfig":     lodiav1alpha1.ControllerManagerKubeconfigSecret,
			"client-ca":      lodiav1alpha1.ClientCASecret,
			"front-proxy-ca": lodiav1alpha1.FrontProxyCASecret,
			"kubelet-signer": lodiav1alpha1.KubeletSignerSecret,
			"ca-bundle":      lodiav1alpha1.CABundleSecret,
		}),
	})
	r.asks(d, map[string]lodiav1alpha1.Secret{"root-ca-file": lodiav1alpha1.CABundleSecret})
	if r.held {
		d.Spec.Replicas = new(int32(0))
	}
	return d
}

// waitSecrets is for a program that cannot wait itself.
// Once for a pod: a kubelet asks for no Secret older than the one it last saw.
// Only its first list, where no stream answers, may bring an older one
// (https://github.com/kubernetes/client-go/blob/v0.38.0/tools/cache/reflector.go#L1112-L1133).
func (r rendering) waitSecrets(flag, file, volume string) corev1.Container {
	return corev1.Container{
		Name:                     "wait-secrets",
		Image:                    r.execImage,
		Args:                     []string{"wait-secrets", "--" + flag + "=" + file},
		Env:                      askedTimes(),
		TerminationMessagePolicy: messagePolicy("wait-secrets"),
		Resources:                small(),
		VolumeMounts:             mounts(volume),
	}
}

func (r rendering) scheduler() *appsv1.Deployment {
	cp := r.cp
	settings := ptr.Deref(cp.Spec.Scheduler, lodiav1alpha1.Scheduler{})
	kubeconfig := "/etc/lodia/kubeconfig/" + lodiav1alpha1.KubeconfigKey
	flags := map[string]string{
		"authentication-kubeconfig":       kubeconfig,
		"authorization-kubeconfig":        kubeconfig,
		"bind-address":                    "0.0.0.0",
		"config":                          "/etc/lodia/config/" + schedulerConfigFile,
		"leader-elect":                    "true",
		"leader-elect-resource-lock":      resourcelock.LeasesResourceLock,
		"leader-elect-resource-name":      contract.SchedulerLease,
		"leader-elect-resource-namespace": contract.LeaderElectionNamespace,
	}
	container := corev1.Container{
		Name:                     scheduler,
		Image:                    r.images.Scheduler,
		Command:                  command(scheduler, flags, nil, settings.ExtraArgs, settings.FeatureGates),
		LivenessProbe:            livenessProbe("/livez", intstr.FromInt32(10259)),
		TerminationMessagePolicy: messagePolicy(scheduler),
		Resources:                r.resources(scheduler, settings.Resources),
		VolumeMounts:             mounts("kubeconfig", "config"),
	}
	// Every probe costs a TLS handshake, so readiness is asked every ten seconds.
	// The kubelet first asks as soon as the startup probe has passed
	// (https://github.com/kubernetes/kubernetes/blob/v1.38.0/pkg/kubelet/prober/prober_manager.go#L373-L383),
	// so that one asks /readyz too, or a start could take ten seconds longer.
	container.ReadinessProbe = httpsProbe("/readyz", intstr.FromInt32(10259), 0, 3, 10)
	container.StartupProbe = startupProbe("/readyz", intstr.FromInt32(10259))
	// Its informers retry at growing intervals, of up to a minute
	// (https://github.com/kubernetes/client-go/blob/v0.38.0/tools/cache/reflector.go#L57-L68),
	// so one that starts before the API server is ready long after it.
	// An init container would hold the first start alone, and the scheduler exits whenever it loses its Lease.
	return r.deployment(scheduler, defaultReplicas(cp), r.waitingFirst(corev1.PodSpec{
		Containers: []corev1.Container{container},
		Volumes: append(secretVolumes(cp.Name, map[string]lodiav1alpha1.Secret{"kubeconfig": lodiav1alpha1.SchedulerKubeconfigSecret}),
			configMapVolume("config", cp.Name+"-scheduler-config")),
	}, "wait", "--kubeconfig="+kubeconfig, "--"))
}

// waitingFirst has each start of the pod's component wait: lodia-exec does, and then becomes the component.
func (r rendering) waitingFirst(pod corev1.PodSpec, wait ...string) corev1.PodSpec {
	component := &pod.Containers[0]
	program := corev1.VolumeMount{Name: waitVolume, MountPath: path.Dir(waitBinary)}
	pod.InitContainers = append([]corev1.Container{{
		Name:                     "install",
		Image:                    r.execImage,
		Args:                     []string{"install", waitBinary},
		TerminationMessagePolicy: messagePolicy("install"),
		Resources:                small(),
		VolumeMounts:             []corev1.VolumeMount{program},
	}}, pod.InitContainers...)
	program.ReadOnly = true
	component.Command = slices.Concat([]string{waitBinary}, wait, component.Command)
	component.VolumeMounts = append(component.VolumeMounts, program)
	pod.Volumes = append(pod.Volumes, corev1.Volume{Name: waitVolume, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}})
	return pod
}

// small is for an init container of lodia-exec.
// What install writes stays in its memory until the disk has it, beside the program that it reads, so the limit holds the program twice.
func small() corev1.ResourceRequirements {
	return corev1.ResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("10m"), corev1.ResourceMemory: resource.MustParse("16Mi")},
		Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("128Mi")},
	}
}

func (r rendering) deployment(component string, replicas int32, pod corev1.PodSpec) *appsv1.Deployment {
	cp := r.cp
	labels := podLabels(cp.Name, component)
	restricted(&pod)
	goRuntime(&pod)
	// The components never talk to the management cluster.
	pod.AutomountServiceAccountToken = new(false)
	pod.EnableServiceLinks = new(false)
	// Go's resolver waits 5 s for a lost DNS query
	// (https://github.com/golang/go/blob/go1.27.4/src/net/dnsconfig_unix.go#L22),
	// longer than the gate's konnectivitygate.Silence and than a dial of a wait.
	pod.DNSConfig = &corev1.PodDNSConfig{Options: []corev1.PodDNSConfigOption{{Name: "timeout", Value: new("1")}, {Name: "attempts", Value: new("3")}}}
	if p := cp.Spec.Placement; p != nil {
		pod.NodeSelector, pod.Tolerations, pod.PriorityClassName = p.PodNodeSelector(), p.PodTolerations(), p.PriorityClassName
	}
	pod.Tolerations = leavingALostNode(pod.Tolerations)
	if ha := cp.Spec.HighAvailability; ha != (lodiav1alpha1.HighAvailability{}) {
		pod.TopologySpreadConstraints = spread(ha.FailureTolerance, labels, replicas)
	}
	template := corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels, Annotations: map[string]string{}}, Spec: pod}
	if hash, ok := r.hashes[component]; ok {
		template.Annotations[restartHashAnnotation] = hash
	}
	var emptyDirs []string
	for _, v := range pod.Volumes {
		if v.EmptyDir != nil {
			emptyDirs = append(emptyDirs, v.Name)
		}
	}
	// Without it cluster-autoscaler keeps the node of a pod with an emptyDir
	// (https://github.com/kubernetes/autoscaler/blob/master/cluster-autoscaler/FAQ.md).
	if len(emptyDirs) > 0 {
		template.Annotations["cluster-autoscaler.kubernetes.io/safe-to-evict-local-volumes"] = strings.Join(emptyDirs, ",")
	}
	if at := r.restarts[component]; at != "" {
		template.Annotations[lodiav1alpha1.MemberRestoreDetectionTimeAnnotation] = at
	}
	if at := r.restartTimes[component]; !at.IsZero() {
		template.Annotations[lodiav1alpha1.RestartTimeAnnotation] = annotated(metav1.NewTime(at))
	}
	d := &appsv1.Deployment{
		TypeMeta:   metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
		ObjectMeta: objectMeta(cp, deploymentName(cp.Name, component)),
		Spec: appsv1.DeploymentSpec{
			Replicas: new(replicas),
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: template,
			Strategy: appsv1.DeploymentStrategy{
				Type:          appsv1.RollingUpdateDeploymentStrategyType,
				RollingUpdate: &appsv1.RollingUpdateDeployment{MaxSurge: new(intstr.FromString("100%")), MaxUnavailable: new(intstr.FromInt32(0))},
			},
		},
	}
	maps.Copy(d.Labels, map[string]string{lodiav1alpha1.ComponentLabel: component})
	// Never on the pod template, or a revision that renders nothing new would roll the pods.
	d.Annotations = map[string]string{lodiav1alpha1.OperatorRevisionAnnotation: r.revision}
	return d
}

// leavingALostNode leaves out a taint that the placement tolerates, also with the effect NoSchedule alone.
// The scheduler may put such a pod back on the lost node, where one more would stay Terminating every 10 seconds
// (kubernetes/kubernetes@v1.38.0 pkg/scheduler/framework/plugins/tainttoleration/taint_toleration.go#L102-L115).
func leavingALostNode(tolerations []corev1.Toleration) []corev1.Toleration {
	for _, key := range []string{corev1.TaintNodeNotReady, corev1.TaintNodeUnreachable} {
		if !slices.ContainsFunc(tolerations, func(t corev1.Toleration) bool {
			return t.ToleratesTaint(logr.Discard(), &corev1.Taint{Key: key, Effect: corev1.TaintEffectNoExecute}, false) ||
				t.ToleratesTaint(logr.Discard(), &corev1.Taint{Key: key, Effect: corev1.TaintEffectNoSchedule}, false)
		}) {
			tolerations = append(tolerations, corev1.Toleration{Key: key, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute, TolerationSeconds: new(int64(lostNodeWait / time.Second))})
		}
	}
	return tolerations
}

func restricted(pod *corev1.PodSpec) {
	podsecurity.Restricted(pod)
	for i := range pod.Containers {
		if pod.Containers[i].Name == apiServer {
			// Its binary carries this file capability, and the kernel refuses to start it while the bounding set lacks it
			// (https://github.com/torvalds/linux/blob/v7.3/security/commoncap.c#L620-L657).
			// @todo: drop the added capability once every minor Lodia runs ships kube-apiserver without its file capability (kubernetes#143393, todo.md).
			pod.Containers[i].SecurityContext.Capabilities.Add = []corev1.Capability{"NET_BIND_SERVICE"}
		}
	}
}

func goRuntime(pod *corev1.PodSpec) {
	for _, containers := range [][]corev1.Container{pod.InitContainers, pod.Containers} {
		for i := range containers {
			containers[i].Env = append(goruntime.Env(containers[i].Resources), containers[i].Env...)
		}
	}
}

// restarts are by component.
// The controller manager and the scheduler wait until every replica of the API server has restarted for the record at the version that they follow, so that they restart once.
// An older one that still ends counts: from its cache they would take objects that etcd has lost.
// Until then they keep what they have.
func restarts(cp *lodiav1alpha1.ControlPlane, deployments map[string]*appsv1.Deployment, now time.Time) map[string]string {
	record := cp.Status.MemberRestore
	if record == (lodiav1alpha1.MemberRestoreStatus{}) {
		return nil
	}
	at := annotated(record.DetectionTime)
	d := deployments[apiServer]
	follow := d != nil && restartedFor(d) == at && complete(d) && endsIn(d, now) == 0 && cp.Status.Components != nil && imageVersion(d, apiServer) == cp.Status.Components.APIServer.Version
	out := map[string]string{}
	for _, component := range components {
		switch stored := deployments[component]; {
		// @todo: stop this restart for a member restored from snapshots once etcd-backup-restore restores with RevisionBump and MarkCompacted; one that starts empty keeps it (todo.md).
		case component == apiServer, follow:
			out[component] = at
		case stored != nil:
			out[component] = restartedFor(stored)
		}
	}
	return out
}

func restartedFor(d *appsv1.Deployment) string {
	return d.Spec.Template.Annotations[lodiav1alpha1.MemberRestoreDetectionTimeAnnotation]
}

func annotated(t metav1.Time) string { return t.UTC().Format(time.RFC3339) }

func defaultReplicas(cp *lodiav1alpha1.ControlPlane) int32 {
	if cp.Spec.HighAvailability != (lodiav1alpha1.HighAvailability{}) {
		return 2
	}
	return 1
}

func spread(tolerance lodiav1alpha1.FailureTolerance, labels map[string]string, replicas int32) []corev1.TopologySpreadConstraint {
	domains := map[string]int32{corev1.LabelHostname: replicas}
	if tolerance == "Zone" {
		domains[corev1.LabelTopologyZone] = min(replicas, 3)
	}
	var out []corev1.TopologySpreadConstraint
	for _, key := range slices.Sorted(maps.Keys(domains)) {
		out = append(out, corev1.TopologySpreadConstraint{
			MaxSkew:           1,
			TopologyKey:       key,
			WhenUnsatisfiable: corev1.DoNotSchedule,
			LabelSelector:     &metav1.LabelSelector{MatchLabels: labels},
			// With too few nodes or zones a replica stays Pending, rather than beside another.
			MinDomains:       new(domains[key]),
			NodeTaintsPolicy: new(corev1.NodeInclusionPolicyHonor),
			// The new pods of a rollout spread among themselves.
			MatchLabelKeys: []string{appsv1.DefaultDeploymentUniqueLabelKey},
		})
	}
	return out
}

func podDisruptionBudgets(cp *lodiav1alpha1.ControlPlane) []*policyv1.PodDisruptionBudget {
	if cp.Spec.HighAvailability == (lodiav1alpha1.HighAvailability{}) {
		return nil
	}
	var out []*policyv1.PodDisruptionBudget
	for _, component := range components {
		out = append(out, &policyv1.PodDisruptionBudget{
			TypeMeta:   metav1.TypeMeta{APIVersion: "policy/v1", Kind: "PodDisruptionBudget"},
			ObjectMeta: objectMeta(cp, deploymentName(cp.Name, component)),
			Spec: policyv1.PodDisruptionBudgetSpec{
				MaxUnavailable:             new(intstr.FromInt32(1)),
				Selector:                   &metav1.LabelSelector{MatchLabels: podLabels(cp.Name, component)},
				UnhealthyPodEvictionPolicy: new(policyv1.AlwaysAllow),
			},
		})
	}
	return out
}

// networkPolicies hold the whole egress of a pod in one policy.
// A second one with the Egress type would cut the pod to its own rules while the first is not written yet.
func networkPolicies(cp *lodiav1alpha1.ControlPlane, network egress.Network) []*networkingv1.NetworkPolicy {
	var out []*networkingv1.NetworkPolicy
	for _, component := range components {
		p := &networkingv1.NetworkPolicy{
			TypeMeta:   metav1.TypeMeta{APIVersion: "networking.k8s.io/v1", Kind: "NetworkPolicy"},
			ObjectMeta: objectMeta(cp, deploymentName(cp.Name, component)),
			Spec: networkingv1.NetworkPolicySpec{
				PodSelector: metav1.LabelSelector{MatchLabels: podLabels(cp.Name, component)},
				PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress},
				Egress:      append(network.DNS(), apiServersEgress(cp)),
			},
		}
		// The controllers admit nobody.
		// The kubelet's probes come from the node, which no policy blocks
		// (https://kubernetes.io/docs/concepts/services-networking/network-policies/).
		if component == apiServer {
			var ports []networkingv1.NetworkPolicyPort
			// A sidecar's port goes by number.
			// Some engines, kind's among them, resolve a name in the main containers alone
			// (https://github.com/kubernetes-sigs/kube-network-policies/blob/f67f0fb35e2b/pkg/api/helper.go#L17-L26).
			numbers := []intstr.IntOrString{intstr.FromString("https"), intstr.FromInt32(konnectivityPort)}
			if cp.Spec.Endpoint.Gateway != (lodiav1alpha1.GatewayEndpoint{}) {
				numbers = append(numbers, intstr.FromInt32(tunnelPort))
			}
			for _, port := range numbers {
				ports = append(ports, networkingv1.NetworkPolicyPort{Protocol: new(corev1.ProtocolTCP), Port: new(port)})
			}
			p.Spec.Ingress = []networkingv1.NetworkPolicyIngressRule{{Ports: ports}}
			p.Spec.Egress = append(p.Spec.Egress, etcddruid.ClientEgress(cp))
			p.Spec.Egress = append(p.Spec.Egress, network.Public()...)
			for i := range network.APIServerEgress {
				p.Spec.Egress = append(p.Spec.Egress, *network.APIServerEgress[i].DeepCopy())
			}
		}
		out = append(out, p)
	}
	return out
}

// apiServersEgress names the pods by their Service's selector, so that an engine that checks a rule before the address is rewritten, as AWS's does, admits the Service's address, too.
func apiServersEgress(cp *lodiav1alpha1.ControlPlane) networkingv1.NetworkPolicyEgressRule {
	return networkingv1.NetworkPolicyEgressRule{
		To:    []networkingv1.NetworkPolicyPeer{{PodSelector: &metav1.LabelSelector{MatchLabels: service(cp).Spec.Selector}}},
		Ports: []networkingv1.NetworkPolicyPort{{Protocol: new(corev1.ProtocolTCP), Port: new(intstr.FromInt32(kubernetesPort))}},
	}
}

// merged are the list flags to which a tenant may add.
// The schema refuses the others that Lodia sets, all but cluster-signing-duration, which the tenant's value replaces.
var merged = []string{"enable-admission-plugins", "controllers", "api-audiences"}

func command(binary string, flags map[string]string, repeated map[string][]string, extra []lodiav1alpha1.Arg, gates map[string]bool) []string {
	all := maps.Clone(flags)
	for _, arg := range extra {
		name, value := arg.Name, string(ptr.Deref(arg.Value, ""))
		if own, set := flags[name]; set && slices.Contains(merged, name) {
			entries := strings.Split(own, ",")
			for entry := range strings.SplitSeq(value, ",") {
				if !slices.Contains(entries, entry) {
					entries = append(entries, entry)
				}
			}
			value = strings.Join(entries, ",")
		}
		all[name] = value
	}
	if len(gates) > 0 {
		var pairs []string
		for _, gate := range slices.Sorted(maps.Keys(gates)) {
			pairs = append(pairs, gate+"="+strconv.FormatBool(gates[gate]))
		}
		all["feature-gates"] = strings.Join(pairs, ",")
	}
	values := map[string][]string{}
	for name, value := range all {
		values[name] = []string{value}
	}
	maps.Copy(values, repeated)
	out := []string{binary}
	for _, name := range slices.Sorted(maps.Keys(values)) {
		for _, value := range values[name] {
			out = append(out, "--"+name+"="+value)
		}
	}
	return out
}

// The probes are kubeadm's
// (https://github.com/kubernetes/kubernetes/blob/v1.37.1/cmd/kubeadm/app/util/staticpod/utils.go#L255-L296, https://github.com/kubernetes/kubernetes/blob/v1.37.1/cmd/kubeadm/app/phases/controlplane/manifests.go#L67-L107),
// but the startup probe asks every second, where kubeadm's waits ten and asks every ten.
// The controller manager's gives up after kubeadm's four minutes, and the scheduler has a readiness probe of its own.
func livenessProbe(path string, port intstr.IntOrString) *corev1.Probe {
	return httpsProbe(path, port, 10, 8, 10)
}

func readinessProbe(path string, port intstr.IntOrString) *corev1.Probe {
	return httpsProbe(path, port, 0, 3, 1)
}

// waitingStart is how many seconds a start has that waits for another component or for the kubelet: an hour.
// One killed within ten minutes would start again ever later
// (https://kubernetes.io/docs/concepts/workloads/pods/pod-lifecycle/#restart-policy).
const waitingStart = 3600

func startupProbe(path string, port intstr.IntOrString) *corev1.Probe {
	return httpsProbe(path, port, 0, waitingStart, 1)
}

func httpsProbe(path string, port intstr.IntOrString, initialDelay, failures, period int32) *corev1.Probe {
	return &corev1.Probe{
		ProbeHandler:        corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Scheme: corev1.URISchemeHTTPS, Path: path, Port: port}},
		InitialDelaySeconds: initialDelay,
		TimeoutSeconds:      15,
		FailureThreshold:    failures,
		PeriodSeconds:       period,
	}
}

func (r rendering) resources(container string, override *lodiav1alpha1.Resources) corev1.ResourceRequirements {
	return override.Requirements(r.defaults[container])
}

func mounts(names ...string) []corev1.VolumeMount {
	out := make([]corev1.VolumeMount, 0, len(names))
	for _, name := range names {
		out = append(out, corev1.VolumeMount{Name: name, MountPath: "/etc/lodia/" + name, ReadOnly: true})
	}
	return out
}

func secretVolumes(cp string, byVolume map[string]lodiav1alpha1.Secret) []corev1.Volume {
	out := make([]corev1.Volume, 0, len(byVolume))
	for _, name := range slices.Sorted(maps.Keys(byVolume)) {
		out = append(out, corev1.Volume{Name: name, VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: byVolume[name].Name(cp)}}})
	}
	return out
}

func configMapVolume(name, configMap string) corev1.Volume {
	return corev1.Volume{Name: name, VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
		LocalObjectReference: corev1.LocalObjectReference{Name: configMap},
	}}}
}

func joined(cidrs []lodiav1alpha1.CIDR) string {
	out := make([]string, 0, len(cidrs))
	for _, cidr := range cidrs {
		out = append(out, string(cidr))
	}
	return strings.Join(out, ",")
}
