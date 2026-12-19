// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Command lodia runs the operator.
package main

import (
	"flag"
	"os"
	"time"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/operator"
	"go.lodia.io/lodia/internal/rehearsal"
)

// version is set by ko from .ko.yaml.
var version string

func main() {
	if len(os.Args) > 1 && os.Args[1] == "rehearse" {
		os.Exit(rehearsal.Command(os.Args[2:]))
	}
	var metricsAddr, probeAddr, configPath, operatorImage, signerImage, execImage, etcdDruidVersion, etcdDruidNamespace, etcdDruidDeployment, operatorNamespace string
	var etcdDruidStatusSync time.Duration
	var leaderElect bool
	flag.StringVar(&metricsAddr, "metrics-bind-address", ":8443", "Address of the metrics endpoint, served over HTTPS behind authentication and authorization.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "Address of the health and readiness probes.")
	flag.BoolVar(&leaderElect, "leader-elect", true, "Run controllers only in the replica that holds the leader lease.")
	flag.StringVar(&configPath, "config", "", "Path to the operator's configuration file, YAML; without it the defaults apply.")
	flag.StringVar(&operatorImage, "operator-image", "", "Image of the operator itself, which a rehearsal of a restore runs; required.")
	flag.StringVar(&signerImage, "signer-image", "", "Image of lodia-signer, the API server's ServiceAccount token signer; required.")
	flag.StringVar(&execImage, "exec-image", "", "Image of lodia-exec, the gate before every API server, the wait before every scheduler, the API server's sidecars in gateway mode and for the audit log, and apiserver-proxy on the nodes of a gateway tenant and of a loadBalancer tenant without an IP host; required.")
	flag.StringVar(&etcdDruidVersion, "etcd-druid-version", "", "Version of etcd-druid, what follows the repository and its colon in its image, a digest included, which the operator revision covers; required.")
	flag.StringVar(&etcdDruidNamespace, "etcd-druid-namespace", "", "Namespace etcd-druid runs in, whose etcd-druid pods each etcd's NetworkPolicy admits to the client port and the backup-restore sidecar; required.")
	flag.DurationVar(&etcdDruidStatusSync, "etcd-druid-status-sync-period", 0, "How often etcd-druid syncs an Etcd's status, its etcdStatusSyncPeriod, which the Datastore controller polls a rollout at and Lifecycle's settling time counts; required.")
	flag.StringVar(&etcdDruidDeployment, "etcd-druid-deployment", "", "Name of etcd-druid's Deployment in --etcd-druid-namespace, which must run --etcd-druid-version in every replica before an etcd is handed to it under a new operator revision; required.")
	flag.StringVar(&operatorNamespace, "operator-namespace", "", "Namespace the operator runs in, whose operator pods each etcd's NetworkPolicy admits to the client port and a rehearsal's copy to its API server; required.")
	opts := zap.Options{}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()
	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))
	log := ctrl.Log.WithName("setup")
	if operatorImage == "" {
		log.Error(nil, "--operator-image is required")
		os.Exit(1)
	}
	if signerImage == "" {
		log.Error(nil, "--signer-image is required")
		os.Exit(1)
	}
	if execImage == "" {
		log.Error(nil, "--exec-image is required")
		os.Exit(1)
	}
	if etcdDruidVersion == "" {
		log.Error(nil, "--etcd-druid-version is required")
		os.Exit(1)
	}
	if etcdDruidNamespace == "" {
		log.Error(nil, "--etcd-druid-namespace is required")
		os.Exit(1)
	}
	if etcdDruidDeployment == "" {
		log.Error(nil, "--etcd-druid-deployment is required")
		os.Exit(1)
	}
	if etcdDruidStatusSync <= 0 {
		log.Error(nil, "--etcd-druid-status-sync-period is required")
		os.Exit(1)
	}
	if operatorNamespace == "" {
		log.Error(nil, "--operator-namespace is required")
		os.Exit(1)
	}
	config, err := operator.LoadConfig(configPath)
	if err != nil {
		log.Error(err, "load the configuration")
		os.Exit(1)
	}

	cfg := ctrl.GetConfigOrDie()
	served, err := operator.Discover(cfg)
	if err != nil {
		log.Error(err, "discover the Gateway API and Envoy Gateway's BackendTrafficPolicy")
		os.Exit(1)
	}
	if served.GatewayAPI {
		log.Info("the management cluster serves TLSRoute and Gateway at gateway.networking.k8s.io/v1")
	} else {
		log.Info("the management cluster serves no TLSRoute or no Gateway at gateway.networking.k8s.io/v1; once it does, restart the operator")
	}
	if served.BackendTrafficPolicy {
		log.Info("the management cluster serves BackendTrafficPolicy at gateway.envoyproxy.io/v1alpha1")
	} else {
		log.Info("the management cluster serves no BackendTrafficPolicy at gateway.envoyproxy.io/v1alpha1; once it does, restart the operator")
	}
	ctx := ctrl.SetupSignalHandler()
	webhook, err := operator.TryNetwork(ctx, cfg, operatorNamespace, config.Network)
	if err != nil {
		log.Error(err, "try the configuration's network section")
		os.Exit(1)
	}
	if webhook != "" {
		log.Info("the configuration's network section cannot be tried: "+apistatus.Unsupported(webhook), "webhook", webhook)
	}
	cache, err := operator.Cache(served.GatewayAPI, config.Discovery)
	if err != nil {
		log.Error(err, "build the cache options")
		os.Exit(1)
	}
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme: operator.Scheme(),
		Metrics: metricsserver.Options{
			BindAddress:    metricsAddr,
			SecureServing:  true,
			FilterProvider: filters.WithAuthenticationAndAuthorization,
		},
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         leaderElect,
		LeaderElectionID:       "lodia.io",
		Cache:                  cache,
	})
	if err != nil {
		log.Error(err, "create the manager")
		os.Exit(1)
	}
	in := operator.Inputs{Config: config, Version: version, OperatorImage: operatorImage, SignerImage: signerImage, ExecImage: execImage, EtcdDruidVersion: etcdDruidVersion, EtcdDruidNamespace: etcdDruidNamespace, EtcdDruidDeployment: etcdDruidDeployment, EtcdDruidStatusSync: etcdDruidStatusSync, OperatorNamespace: operatorNamespace, Served: served}
	sources, err := operator.Setup(mgr, in)
	if err != nil {
		log.Error(err, "set up the controllers")
		os.Exit(1)
	}
	collector, err := operator.Metrics(mgr.GetCache(), mgr.Elected(), in, sources)
	if err != nil {
		log.Error(err, "build Lodia's metrics")
		os.Exit(1)
	}
	if err := ctrlmetrics.Registry.Register(collector); err != nil {
		log.Error(err, "register Lodia's metrics")
		os.Exit(1)
	}
	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		log.Error(err, "add the health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		log.Error(err, "add the readiness check")
		os.Exit(1)
	}

	log.Info("starting the manager")
	if err := mgr.Start(ctx); err != nil {
		log.Error(err, "run the manager")
		os.Exit(1)
	}
}
