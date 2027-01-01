// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Command lodia runs the operator.
package main

import (
	"flag"
	"os"

	"go.uber.org/zap/zapcore"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"go.lodia.io/lodia/internal/operator"
	"go.lodia.io/lodia/internal/rehearsal"
)

// version is set by ko from .ko.yaml.
var version string

func main() {
	if len(os.Args) > 1 && os.Args[1] == "rehearse" {
		os.Exit(rehearsal.Command(os.Args[2:]))
	}
	var metricsAddr, probeAddr, profilerAddr, configPath, operatorImage, signerImage, execImage, etcdHelperImage, etcdDruidVersion, etcdDruidNamespace, etcdDruidDeployment, operatorNamespace string
	var leaderElect bool
	flag.StringVar(&metricsAddr, "metrics-bind-address", ":8443", "Address of the metrics endpoint, served over HTTPS behind authentication and authorization.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "Address of the health and readiness probes.")
	flag.StringVar(&profilerAddr, "profiler-address", "", "Address of the pprof profiler, such as localhost:6060, served over HTTP with no authentication; without it the profiler is off.")
	flag.BoolVar(&leaderElect, "leader-elect", true, "Run controllers only in the replica that holds the leader lease.")
	flag.StringVar(&configPath, "config", "", "Path to the operator's configuration file, YAML; without it the defaults apply.")
	flag.StringVar(&operatorImage, "operator-image", "", "Image of the operator itself, which a rehearsal of a restore runs; required.")
	flag.StringVar(&signerImage, "signer-image", "", "Image of lodia-signer, the API server's ServiceAccount token signer; required.")
	flag.StringVar(&execImage, "exec-image", "", "Image of lodia-exec, the gate and the wait before every API server, the wait before every scheduler, the API server's sidecars in gateway mode and for the audit log, and apiserver-proxy on the nodes of a gateway tenant and of a loadBalancer tenant without an IP host; required.")
	flag.StringVar(&etcdHelperImage, "etcd-helper-image", "", "Image of lodia-etcd, the first process of an etcd container; required.")
	flag.StringVar(&etcdDruidVersion, "etcd-druid-version", "", "Version of etcd-druid, what follows the repository and its colon in its image, a digest included, which the operator revision covers; required.")
	flag.StringVar(&etcdDruidNamespace, "etcd-druid-namespace", "", "Namespace etcd-druid runs in, whose etcd-druid pods each etcd's NetworkPolicy admits to the client port and the backup-restore sidecar; required.")
	flag.StringVar(&etcdDruidDeployment, "etcd-druid-deployment", "", "Name of etcd-druid's Deployment in --etcd-druid-namespace, which must run --etcd-druid-version in every replica before an etcd is handed to it under a new operator revision; required.")
	flag.StringVar(&operatorNamespace, "operator-namespace", "", "Namespace the operator runs in, whose operator pods each etcd's NetworkPolicy admits to the client port and a rehearsal's copy to its API server; required.")
	opts := zap.Options{StacktraceLevel: zapcore.PanicLevel}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()
	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))
	log := ctrl.Log.WithName("setup")
	log.Info("starting Lodia", "version", version)
	var missing []string
	for _, required := range []struct{ flag, value string }{
		{"--operator-image", operatorImage},
		{"--signer-image", signerImage},
		{"--exec-image", execImage},
		{"--etcd-helper-image", etcdHelperImage},
		{"--etcd-druid-version", etcdDruidVersion},
		{"--etcd-druid-namespace", etcdDruidNamespace},
		{"--etcd-druid-deployment", etcdDruidDeployment},
		{"--operator-namespace", operatorNamespace},
	} {
		if required.value == "" {
			missing = append(missing, required.flag)
		}
	}
	if len(missing) > 0 {
		log.Error(nil, "required flags are not set", "flags", missing)
		os.Exit(1)
	}
	config, err := operator.LoadConfig(configPath)
	if err != nil {
		log.Error(err, "the configuration cannot be used")
		os.Exit(1)
	}

	cfg := ctrl.GetConfigOrDie()
	cfg.WarningHandlerWithContext = &operator.Warnings{}
	served, err := operator.Discover(cfg)
	if err != nil {
		log.Error(err, "could not ask the management cluster which optional APIs it serves")
		os.Exit(1)
	}
	log.Info("optional APIs at the start; restart Lodia after installing one that is missing", "gatewayAPI", served.GatewayAPI, "backendTrafficPolicy", served.BackendTrafficPolicy)
	ctx := ctrl.SetupSignalHandler()
	webhook, err := operator.TryNetwork(ctx, cfg, operatorNamespace, config.Network)
	if err != nil {
		log.Error(err, "the configuration's network section did not pass its dry run")
		os.Exit(1)
	}
	if webhook != "" {
		log.Info("the configuration's network section cannot be tried: an admission webhook does not support dry run", "webhook", webhook)
	}
	cache, err := operator.Cache(served.GatewayAPI, config.Discovery)
	if err != nil {
		log.Error(err, "could not set up the cache")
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
		PprofBindAddress:       profilerAddr,
		LeaderElection:         leaderElect,
		LeaderElectionID:       "lodia.io",
		Cache:                  cache,
	})
	if err != nil {
		log.Error(err, "could not create the manager")
		os.Exit(1)
	}
	in := operator.Inputs{Config: config, Version: version, OperatorImage: operatorImage, SignerImage: signerImage, ExecImage: execImage, EtcdHelperImage: etcdHelperImage, EtcdDruidVersion: etcdDruidVersion, EtcdDruidNamespace: etcdDruidNamespace, EtcdDruidDeployment: etcdDruidDeployment, OperatorNamespace: operatorNamespace, Served: served}
	sources, err := operator.Setup(mgr, in)
	if err != nil {
		log.Error(err, "could not set up the controllers")
		os.Exit(1)
	}
	collector, err := operator.Metrics(mgr.GetCache(), mgr.Elected(), in, sources)
	if err != nil {
		log.Error(err, "could not build Lodia's metrics")
		os.Exit(1)
	}
	if err := ctrlmetrics.Registry.Register(collector); err != nil {
		log.Error(err, "could not register Lodia's metrics")
		os.Exit(1)
	}
	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		log.Error(err, "could not add the health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		log.Error(err, "could not add the readiness check")
		os.Exit(1)
	}

	if err := mgr.Start(ctx); err != nil {
		log.Error(err, "the manager stopped")
		os.Exit(1)
	}
}
