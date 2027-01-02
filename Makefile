# Every tool runs through `go tool` (see the tool block in go.mod), except
# golangci-lint, helm, promtool, dashboard-linter, cosign and gh, which are installed on their own,
# the kind and kubectl of the PATH, which make getting-started runs as the page's reader does,
# and ko, hydrophone, yq, crane, kube-api-linter and crd-ref-docs, which run as `go run <module>@<version>`:
# their dependency graphs would move the operator's own dependencies.

ENVTEST_K8S_VERSION ?= 1.38.0
ENVTEST_OLDEST_K8S_VERSION ?= 1.36.0
VERIFY_SKIP ?=
E2E_CLUSTER ?= lodia-e2e-local
E2E_DIR ?= $(CURDIR)/work/e2e/$(E2E_CLUSTER)
E2E_LABEL = io.lodia.e2e.cluster
# @todo: built here until kind has a node image of 1.38 (todo.md).
E2E_NODE_VERSION = v1.38.0
E2E_NODE_IMAGE = lodia.local/kindest-node:$(E2E_NODE_VERSION)
E2E_RUN =
E2E_KIND_CONFIG =
E2E_HA_TEST ?= TestHighAvailabilityGate
E2E_RESTORE_TEST ?= TestAFullEtcdTakesWritesAgain
E2E_UPGRADE_TEST ?= TestMinorUpgradeGate
E2E_MAINTENANCE_TEST ?= TestOperatorUpgradeInWindows
E2E_ROTATION_TEST ?= TestCARotations
FLEET_TENANTS ?= 1000
FLEET_HANGING ?= 0.1
FLEET_DELAY ?= 0s
FLEET_DIR ?= $(CURDIR)/work/fleet
GETTING_STARTED_PAGE ?= released
ETCD_DIR ?= $(CURDIR)/work/etcd
ENGINE_ETCD_VERSION = v3.7.5
ETCD_BINARIES = LODIA_ETCD_BINARY="$$(go run ./test/etcdbinary $(ETCD_DIR))" LODIA_ENGINE_ETCD_BINARY="$$(go run ./test/etcdbinary $(ETCD_DIR) $(ENGINE_ETCD_VERSION))"
# The suites skip themselves where KUBEBUILDER_ASSETS is empty, so a recipe ends where setup-envtest fails.
envtest = assets="$$(go tool setup-envtest use $(1) -p path)" && KUBEBUILDER_ASSETS="$$assets"
KUBE_SCHEDULER_DIR ?= $(CURDIR)/work/kube-scheduler
KUBE_SCHEDULER_BINARIES = LODIA_KUBE_SCHEDULER_DIR="$$(go run ./test/schedulerbinary $(KUBE_SCHEDULER_DIR))"
CHART = charts/lodia
LOADER_MODULES = $(wildcard test/admissionconfig/* test/auditpolicy/*)
CONTROLLER_PACKAGES = $(notdir $(patsubst %/.,%,$(wildcard internal/controller/*/.)))
RACE_PACKAGES = ./internal/auditcopy ./internal/controller/health ./internal/discoveryserver ./internal/etcd/agent ./internal/konnectivitygate ./internal/metrics ./internal/objectstore ./internal/secretcache ./internal/signer ./internal/tenantclient ./internal/tunnel ./internal/volumewatch
DASHBOARDS = $(wildcard $(CHART)/files/dashboards/*.json)
METRICS = metrics.service.enabled=true,metrics.serviceMonitor.enabled=true,metrics.rules.enabled=true,metrics.dashboards.enabled=true
GENERATED = api/v1alpha1/zz_generated.deepcopy.go internal/envoygateway/zz_generated.deepcopy.go api/crds/*.yaml $(CHART)/files/crds/*.yaml $(CHART)/files/policies/*.yaml $(CHART)/files/rbac/*.yaml docs/reference/api.md
DIGEST = sha256:0000000000000000000000000000000000000000000000000000000000000000
KO = go run github.com/google/ko@v0.19.1
YQ = go run github.com/mikefarah/yq/v4@v4.54.1
CRANE = go run github.com/google/go-containerregistry/cmd/crane@v0.22.1
CRD_REF_DOCS = go run github.com/elastic/crd-ref-docs@v0.3.0
STORAGE_TESTBENCH = github.com/googleapis/storage-testbench@v0.67.0
KUBE_API_LINTER = go run sigs.k8s.io/kube-api-linter/cmd/golangci-lint-kube-api-linter@v0.0.0-20261030144752-d90122c89087
IMAGE_REGISTRY = ghcr.io/lodia-io
CHART_REGISTRY = ghcr.io/lodia-io/charts
PLATFORMS = linux/amd64,linux/arm64
KO_PUSH ?= true
IMAGES = LODIA_IMAGE:lodia SIGNER_IMAGE:lodia-signer EXEC_IMAGE:lodia-exec ETCD_HELPER_IMAGE:lodia-etcd
IMAGE_REFERENCES = $(foreach image,$(IMAGES),$$$(firstword $(subst :, ,$(image))))
HELM_PUSH ?= false
RELEASE_DIR ?= work/release
IMAGES_ENV = $(RELEASE_DIR)/images.env
CHART_ENV = $(RELEASE_DIR)/chart.env
CHART_VERSION = $(patsubst v%,%,$(TAG))
GITHUB_REPO = lodia-io/lodia
RELEASE_WORKFLOW = $(GITHUB_REPO)/.github/workflows/release.yml
RELEASE_REF = refs/tags/$(TAG)
VERIFY_IDENTITY = --certificate-identity https://github.com/$(RELEASE_WORKFLOW)@$(RELEASE_REF) --certificate-oidc-issuer https://token.actions.githubusercontent.com
# One identity signs a digest once, however many commits build it: cosign verify fetches each of its signatures in turn
# (https://github.com/sigstore/cosign/blob/v3.1.4/pkg/cosign/verify.go#L1776-L1788).
SIGNED = signed() { \
	cosign verify $(VERIFY_IDENTITY) $$1 && \
	digests="$$($(CRANE) manifest $$1 | jq -r '.manifests[].digest')" && [ -n "$$digests" ] && \
	for digest in $$digests; do cosign verify $(VERIFY_IDENTITY) $${1%@*}@$$digest || return 1; done; }
VERIFY_ATTESTATION = -R $(GITHUB_REPO) --signer-workflow $(RELEASE_WORKFLOW) --source-ref $(RELEASE_REF)
DRUID_SUM = $(CURDIR)/charts/etcd-druid.sha256
SITE_DIR ?= work/docs
SITE_COMMIT ?= $(shell git rev-parse HEAD)
# The major Zensical's theme asks unpkg.com for; the site carries it, so that a page asks no other host.
MERMAID_VERSION = 12.4.1
MERMAID_SHA256 = 9b5293fd4b93ee841010d1089147c585d2a29a7f9605070d2a0d8d3c32f90820
SHA256 = $(shell sha256sum --strict --help > /dev/null 2>&1 && echo sha256sum || echo shasum -a 256)
define check-druid-sum
cd $(1)/charts && $(SHA256) --check --strict $(DRUID_SUM) || { echo "the etcd-druid chart that helm dependency build vendored is not the one charts/etcd-druid.sha256 names"; exit 1; }
endef

.PHONY: generate
generate: ## regenerate deepcopy functions, CRDs and docs/reference/api.md from api/, the chart's copies of the CRDs and of the admission policies in api/policies, and the ClusterRole of each package under internal/controller from its RBAC markers
	go tool controller-gen object:headerFile=hack/boilerplate.go.txt paths="./api/...;./internal/envoygateway/..."
	go tool controller-gen crd paths=./api/... output:crd:artifacts:config=api/crds
	rm -f $(CHART)/files/crds/*.yaml && cp api/crds/*.yaml $(CHART)/files/crds/
	rm -f $(CHART)/files/policies/*.yaml && cp api/policies/*.yaml $(CHART)/files/policies/
	rm -f $(CHART)/files/rbac/*.yaml
	for c in $(CONTROLLER_PACKAGES); do go tool controller-gen rbac:roleName=lodia-$$c,fileName=$$c.yaml paths=./internal/controller/$$c output:rbac:artifacts:config=$(CHART)/files/rbac || exit 1; done
	$(CRD_REF_DOCS) --log-level=ERROR --source-path=api/v1alpha1 --config=hack/apidocs/config.yaml --templates-dir=hack/apidocs/templates --renderer=markdown --output-path=docs/reference/api.md

.PHONY: lint
lint:
	golangci-lint run ./...
	golangci-lint run --build-tags e2e ./test/e2e/...
	golangci-lint run --build-tags e2e,conformance ./test/e2e/...
	golangci-lint run --build-tags e2e,ha ./test/e2e/...
	golangci-lint run --build-tags e2e,ha,lastrelease ./test/e2e/...
	golangci-lint run --build-tags e2e,restore ./test/e2e/...
	golangci-lint run --build-tags e2e,gateway ./test/e2e/...
	golangci-lint run --build-tags e2e,hold ./test/e2e/...
	golangci-lint run --build-tags e2e,loadbalancer ./test/e2e/...
	golangci-lint run --build-tags e2e,upgrade ./test/e2e/...
	golangci-lint run --build-tags e2e,maintenance ./test/e2e/...
	golangci-lint run --build-tags e2e,rotation ./test/e2e/...
	cd api && golangci-lint run ./...
	cd test/monitoring && golangci-lint run ./...
	for module in $(LOADER_MODULES); do (cd $$module && golangci-lint run ./...) || exit 1; done

.PHONY: kube-api-linter
kube-api-linter: ## kube-api-linter on api/, with the rules .kube-api-linter.yml leaves on
	cd api && $(KUBE_API_LINTER) run --config ../.kube-api-linter.yml ./...

.PHONY: etcd
etcd: ## fetch etcd's release binary at the version etcd-wrapper runs and at versions.EngineEtcdVersion into ETCD_DIR, after checking each against the SHA-256 that internal/versions pins, unless it is there, and print their paths
	go run ./test/etcdbinary $(ETCD_DIR)
	go run ./test/etcdbinary $(ETCD_DIR) $(ENGINE_ETCD_VERSION)

.PHONY: kube-scheduler
kube-scheduler: ## build kube-scheduler from each module of test/schedulerconfig into KUBE_SCHEDULER_DIR, unless a binary is there whose build info names every module at the version its module's go.mod gives it, each in caches of its own that it then deletes and only from a module that go mod tidy leaves as it is, and print the directory
	go run ./test/schedulerbinary $(KUBE_SCHEDULER_DIR)

.PHONY: test
test: test-suites test-rest ## every test that needs no kind cluster

.PHONY: test-suites
test-suites: etcd kube-scheduler ## unit and envtest tests, without those of RACE_PACKAGES; envtest runs a real API server and etcd, the tests of Lodia's calls to etcd and of lodia-etcd run the binaries that make etcd fetches, and the tests of the scheduler's file run the binaries that make kube-scheduler builds
	$(call envtest,$(ENVTEST_K8S_VERSION)) $(ETCD_BINARIES) $(KUBE_SCHEDULER_BINARIES) go test -timeout 30m $$(go list ./... | grep -vxF "$$(go list $(RACE_PACKAGES))")

# The tests of health hold a pass to its Timeout and at most 150 ms more, so no other suite runs beside them.
.PHONY: test-rest
test-rest: etcd kube-scheduler ## the tests of RACE_PACKAGES with the race detector, the tests of health that count a tenant of 5,000 Nodes at the operator's Timeout and that bound the heap of a worker over every answer of a tenant without it, those of the API, of the start's dry run and of the create of an etcd's StatefulSet on the oldest Kubernetes of a management cluster, that of a rotation of the encryption key on the oldest of a tenant, and those of api/
	$(call envtest,$(ENVTEST_K8S_VERSION)) $(ETCD_BINARIES) go test -race $(filter-out ./internal/controller/health,$(RACE_PACKAGES))
	$(call envtest,$(ENVTEST_K8S_VERSION)) go test -race ./internal/controller/health
	$(call envtest,$(ENVTEST_K8S_VERSION)) go test -count=1 -run '^(TestATenantOfMaxNodesNodesIsCountedWholeAtTheOperatorsTimeout|TestNoAnswerOfATenantHoldsMoreThan30MiBOfHeapForAWorker)$$' ./internal/controller/health
	$(call envtest,$(ENVTEST_OLDEST_K8S_VERSION)) $(KUBE_SCHEDULER_BINARIES) go test -count=1 ./test/api
	$(call envtest,$(ENVTEST_OLDEST_K8S_VERSION)) go test -count=1 -run '^TestTheStartTriesTheNetworkSectionByDryRun$$' ./internal/operator
	$(call envtest,$(ENVTEST_OLDEST_K8S_VERSION)) go test -count=1 -run '^(TestAStatefulSetCreatedBetweenTheTwoReadsOfAPassKeepsItsBirth|TestARenderForNoneStoredConflictsWithAStatefulSetThatStands)$$' ./internal/etcd
	$(call envtest,$(ENVTEST_OLDEST_K8S_VERSION)) $(ETCD_BINARIES) go test -count=1 -run '^TestTheFileIsFollowedAndEachSecretWrittenAgainUnderATenantAPIServer$$' ./internal/controller/datastore
	cd api && go test ./...

.PHONY: store-servers
store-servers: ## what internal/objectstore promises of every store, against Google's storage-testbench, built from its own Dockerfile and run in a container that is deleted afterwards
	docker build --tag lodia.local/storage-testbench "https://$(subst @,.git#,$(STORAGE_TESTBENCH))"
	@container="$$(docker run --detach --rm --publish 127.0.0.1::9000 lodia.local/storage-testbench)" || exit 1; \
	trap 'docker rm --force "$$container" > /dev/null' EXIT; \
	server="http://$$(docker port "$$container" 9000)"; \
	curl --silent --show-error --fail --output /dev/null --retry 30 --retry-delay 1 --retry-all-errors "$$server" || { docker logs "$$container"; exit 1; }; \
	out="$$(LODIA_STORE_SERVER_GCS="$$server" go test -count=1 -v -run '^TestAServerOfOthersKeepsThePromises$$' ./internal/objectstore 2>&1)"; status=$$?; echo "$$out"; \
	[ $$status = 0 ] || { docker logs "$$container"; exit 1; }; \
	echo "$$out" | grep -q '^--- PASS: TestAServerOfOthersKeepsThePromises ' && ! echo "$$out" | grep -e '--- SKIP' || { echo "the server was not asked for every promise"; exit 1; }

.PHONY: fleet
fleet: etcd ## the operator against a synthetic fleet of FLEET_TENANTS ControlPlanes on envtest, FLEET_HANGING of whose tenants hang in one phase; with FLEET_DELAY each request of the operator to the API server but a watch waits about that long, and the fleet is only created; the report and the logs go to FLEET_DIR
	mkdir -p $(FLEET_DIR)
	$(call envtest,$(ENVTEST_K8S_VERSION)) $(ETCD_BINARIES) LODIA_FLEET_TENANTS=$(FLEET_TENANTS) LODIA_FLEET_HANGING=$(FLEET_HANGING) LODIA_FLEET_DELAY=$(FLEET_DELAY) LODIA_FLEET_REPORT=$(FLEET_DIR)/report.txt \
		go test -count=1 -v -timeout 4h -run '^TestFleet$$' ./test/fleet

.PHONY: getting-started
getting-started: ## run docs/getting-started.md as its reader does, the page of the newest release, or the tree's with GETTING_STARTED_PAGE=tree: its manifests saved under their names, then its commands in order, with the kind, helm, kubectl, openssl and docker of the PATH, on a kind cluster that the page makes and removes; it skips itself while the tree's page installs a release that is not out yet
	LODIA_GETTING_STARTED_PAGE=$(GETTING_STARTED_PAGE) go test -count=1 -v -timeout 20m -run '^TestGetStartedRunsAsWritten$$' ./test/gettingstarted

.PHONY: restore-keys
restore-keys: ## against the API server of each minor Lodia runs: the etcd keys a restore's cleanup deletes, and that only an Event is under an etcd lease
	@minors="$$(go run ./test/restorekeys/minors)" && [ -n "$$minors" ] || { echo "no minors to run"; exit 1; }; \
	for minor in $$minors; do \
		$(call envtest,$$minor) RESTORE_KEYS_MINOR="$$minor" go test -count=1 -v ./test/restorekeys || exit 1; \
	done

.PHONY: chart
chart: ## check the vendored etcd-druid chart against charts/etcd-druid.sha256, lint and render the chart with image tags, then with image digests; every CRD it renders carries helm.sh/resource-policy: keep; with crds.enabled=false it must still render the policies kubeconfigrequests.lodia.io, credentialrotations.lodia.io, controlplanes.lodia.io, controlplanes-crd.lodia.io, backups.lodia.io and backups-crd.lodia.io and their bindings; the operator's pods labelled app.kubernetes.io/name: lodia and etcd-druid's gardener.cloud/role: etcd-druid, which each etcd's NetworkPolicy admits, rendered from a copy of the chart under another name, as a parent chart's alias renames it; the metrics Service and ServiceMonitor only once their values are on, rendered as the release check, and the ServiceMonitor scraping that Service alone over https, with the labels it is given; the PrometheusRule only once its value is on, with the labels it is given, holding the rule file with every runbook at the release's tag unless appVersion starts with 0.0.0-; the dashboards only once their value is on, a ConfigMap each, holding its file as lodia-<file>, with the labels it is given
	helm dependency build $(CHART)
	$(call check-druid-sum,$(CHART))
	helm lint --strict $(CHART)
	helm template lodia $(CHART) --namespace lodia-system > /dev/null
	@unkept="$$(helm template lodia $(CHART) --namespace lodia-system | awk '/^---/ {if (kind == "CustomResourceDefinition" && !keep) print name; kind = ""; name = ""; keep = 0} /^kind: / {kind = $$2} /^  name: / && name == "" {name = $$2} /^    helm\.sh\/resource-policy: keep$$/ {keep = 1} END {if (kind == "CustomResourceDefinition" && !keep) print name}' | tr '\n' ' ')"; \
	[ -z "$$unkept" ] || { echo "the CRDs $$unkept lack helm.sh/resource-policy: keep, so an uninstall deletes every object of theirs"; exit 1; }
	@policies="$$(helm template lodia $(CHART) --namespace lodia-system --set crds.enabled=false | awk '/^---/ {kind = ""} /^kind: / {kind = $$2} /^  name: (kubeconfigrequests|credentialrotations|controlplanes|controlplanes-crd|backups|backups-crd)\.lodia\.io$$/ {print kind " " $$2}' | LC_ALL=C sort | tr '\n' ',')"; \
	[ "$$policies" = "ValidatingAdmissionPolicy backups-crd.lodia.io,ValidatingAdmissionPolicy backups.lodia.io,ValidatingAdmissionPolicy controlplanes-crd.lodia.io,ValidatingAdmissionPolicy controlplanes.lodia.io,ValidatingAdmissionPolicy credentialrotations.lodia.io,ValidatingAdmissionPolicy kubeconfigrequests.lodia.io,ValidatingAdmissionPolicyBinding backups-crd.lodia.io,ValidatingAdmissionPolicyBinding backups.lodia.io,ValidatingAdmissionPolicyBinding controlplanes-crd.lodia.io,ValidatingAdmissionPolicyBinding controlplanes.lodia.io,ValidatingAdmissionPolicyBinding credentialrotations.lodia.io,ValidatingAdmissionPolicyBinding kubeconfigrequests.lodia.io," ] || { echo "with crds.enabled=false the chart renders [$$policies] named kubeconfigrequests.lodia.io, credentialrotations.lodia.io, controlplanes.lodia.io, controlplanes-crd.lodia.io, backups.lodia.io and backups-crd.lodia.io, want a ValidatingAdmissionPolicy and its binding of each"; exit 1; }
	helm template lodia $(CHART) --namespace lodia-system --set etcdDruid.image.tag=v0.0.0-check | grep -q -- '--etcd-druid-version=v0.0.0-check$$' || { echo "--etcd-druid-version does not follow etcdDruid.image.tag"; exit 1; }
	! helm template lodia $(CHART) --namespace lodia-system --set etcdDruid.enabled=false,etcdDruidNamespace=druid,etcdDruidDeployment=etcd-druid > /dev/null 2>&1 || { echo "with etcdDruid.enabled=false the chart renders without etcdDruidVersion"; exit 1; }
	! helm template lodia $(CHART) --namespace lodia-system --set etcdDruid.enabled=false,etcdDruidNamespace=druid,etcdDruidVersion=v0.0.0-check > /dev/null 2>&1 || { echo "with etcdDruid.enabled=false the chart renders without etcdDruidDeployment"; exit 1; }
	helm template lodia $(CHART) --namespace lodia-system | grep -q 'enableEtcdSpecAutoReconcile: false$$' || { echo "etcd-druid runs with its automatic spec reconcile"; exit 1; }
	helm template lodia $(CHART) --namespace lodia-system | grep -A1 '^    leaderElection:$$' | grep -q '^      enabled: true$$' || { echo "etcd-druid runs without leader election"; exit 1; }
	helm template lodia $(CHART) --namespace lodia-system | grep -q -- '--etcd-druid-deployment=etcd-druid$$' || { echo "--etcd-druid-deployment does not name the subchart's Deployment etcd-druid"; exit 1; }
	@rm -rf work/chart-renamed && mkdir -p work/chart-renamed && cp -R $(CHART) work/chart-renamed/renamed && sed 's/^name: lodia$$/name: renamed/' $(CHART)/Chart.yaml > work/chart-renamed/renamed/Chart.yaml && grep -qx 'name: renamed' work/chart-renamed/renamed/Chart.yaml
	@pods="$$(helm template check work/chart-renamed/renamed --namespace lodia-system | awk '/^---/ {kind = ""; name = ""} /^kind: / {kind = $$2} /^  name: / && name == "" {name = $$2} /^[^ ]/ {top = $$1} /^  [^ ]/ {block = $$1} /^    [^ ]/ {sub4 = $$1} /^      [^ ]/ {sub6 = $$1} kind == "Deployment" && top == "spec:" && block == "template:" && sub4 == "metadata:" && sub6 == "labels:" && /^        [^ ]/ {print name, $$1, $$2}')"; \
	printf '%s\n' "$$pods" | grep -Fqx 'check app.kubernetes.io/name: lodia' && printf '%s\n' "$$pods" | grep -Fqx 'etcd-druid gardener.cloud/role: etcd-druid' || { echo "the pods of the Deployments check and etcd-druid lack app.kubernetes.io/name: lodia or gardener.cloud/role: etcd-druid, by which each etcd's NetworkPolicy admits the operator and etcd-druid"; exit 1; }
	helm template lodia $(CHART) --namespace lodia-system | awk '/^---/ {kind = ""; ns = ""} /^kind: / {kind = $$2} /^  namespace: / {ns = $$2} /^    resourceNames: \[etcd-druid\]$$/ && kind == "Role" && ns == "lodia-system" {found = 1} END {exit !found}' || { echo "no Role in the release namespace lets the operator read etcd-druid's Deployment"; exit 1; }
	helm template lodia $(CHART) --namespace lodia-system --set etcdDruid.enabled=false,etcdDruidNamespace=druid,etcdDruidVersion=v0.0.0-check,etcdDruidDeployment=druid-check | grep -q -- '--etcd-druid-deployment=druid-check$$' || { echo "--etcd-druid-deployment does not follow etcdDruidDeployment"; exit 1; }
	helm template lodia $(CHART) --namespace lodia-system --set etcdDruid.enabled=false,etcdDruidNamespace=druid,etcdDruidVersion=v0.0.0-check,etcdDruidDeployment=druid-check | awk '/^---/ {kind = ""; ns = ""} /^kind: / {kind = $$2} /^  namespace: / {ns = $$2} /^    resourceNames: \[druid-check\]$$/ && kind == "Role" && ns == "druid" {found = 1} END {exit !found}' || { echo "no Role in etcdDruidNamespace lets the operator read etcdDruidDeployment"; exit 1; }
	helm lint --strict $(CHART) --set image.digest=$(DIGEST),signerImage.digest=$(DIGEST),execImage.digest=$(DIGEST),etcdHelperImage.digest=$(DIGEST)
	helm template lodia $(CHART) --namespace lodia-system --set image.digest=$(DIGEST),signerImage.digest=$(DIGEST),execImage.digest=$(DIGEST),etcdHelperImage.digest=$(DIGEST) > /dev/null
	helm template lodia $(CHART) --namespace lodia-system | awk '/^---/ {kind = ""} /^kind: / {kind = $$2} kind == "ServiceMonitor" || kind == "PrometheusRule" || kind == "Service" && /^  name: lodia-metrics$$/ {found = 1} END {exit found}' || { echo "the defaults render the Service lodia-metrics, a ServiceMonitor or a PrometheusRule"; exit 1; }
	helm template lodia $(CHART) --namespace lodia-system | awk '/^---/ {kind = ""} /^kind: / {kind = $$2} kind == "ConfigMap" && /^    grafana_dashboard:/ {found = 1} END {exit found}' || { echo "the defaults render a ConfigMap labelled grafana_dashboard"; exit 1; }
	helm lint --strict $(CHART) --set $(METRICS)
	helm lint --strict $(CHART) --set $(METRICS),metrics.serviceMonitor.scrapeClass=check,metrics.serviceMonitor.labels.release=check,metrics.rules.labels.release=check,metrics.dashboards.labels.release=check
	helm template check $(CHART) --namespace lodia-system --set $(METRICS) | awk '/^---/ {kind = ""} /^kind: / {kind = $$2} /^  name: / && (kind == "Service" && $$2 == "check-metrics" || kind == "ServiceMonitor" && $$2 == "check" || kind == "PrometheusRule" && $$2 == "check") {found[kind] = 1} END {exit !(found["Service"] && found["ServiceMonitor"] && found["PrometheusRule"])}' || { echo "with $(METRICS) the chart renders no Service check-metrics, no ServiceMonitor check or no PrometheusRule check"; exit 1; }
	! helm template lodia $(CHART) --namespace lodia-system --set metrics.serviceMonitor.enabled=true > /dev/null 2>&1 || { echo "the ServiceMonitor renders without the metrics Service"; exit 1; }
	helm template check $(CHART) --namespace lodia-system --set $(METRICS) --show-only templates/servicemonitor.yaml | grep -qx '      honorLabels: true' || { echo "the ServiceMonitor's endpoint does not honor the scraped labels, so prometheus-operator's namespace and endpoint rename Lodia's"; exit 1; }
	helm template check $(CHART) --namespace lodia-system --set $(METRICS) --show-only templates/servicemonitor.yaml | grep -qx '      scheme: https' || { echo "the ServiceMonitor's endpoint does not scrape over https, which is all controller-runtime's metrics listener serves"; exit 1; }
	helm template check $(CHART) --namespace lodia-system --set $(METRICS) --show-only templates/servicemonitor.yaml | grep -qx '        insecureSkipVerify: true' || { echo "the ServiceMonitor's endpoint verifies the serving certificate, which controller-runtime generates for localhost"; exit 1; }
	helm template check $(CHART) --namespace lodia-system --set $(METRICS),metrics.serviceMonitor.labels.release=check --show-only templates/servicemonitor.yaml | awk '/^[^ ]/ {top = $$1} /^  [^ ]/ {block = $$1} top == "metadata:" && block == "labels:" && /^    [^ ]/ {print $$1, $$2}' | grep -Fqx 'release: check' || { echo "metrics.serviceMonitor.labels does not reach the labels of the ServiceMonitor, so a Prometheus that selects ServiceMonitors by label never scrapes it"; exit 1; }
	@job="$$(helm template check $(CHART) --namespace lodia-system --set $(METRICS) --show-only templates/servicemonitor.yaml | awk '/^  jobLabel: / {print $$2}')"; \
	helm template check $(CHART) --namespace lodia-system --set $(METRICS) --show-only templates/metrics-service.yaml | awk '/^[^ ]/ {top = $$1} /^  [^ ]/ {block = $$1} top == "metadata:" && block == "labels:" && /^    [^ ]/ {print $$1, $$2}' | grep -Fqx "$$job: lodia" || { echo "the ServiceMonitor's jobLabel [$$job] names no label of the Service check-metrics that holds lodia, so its job is not lodia"; exit 1; }
	@port="$$(helm template check $(CHART) --namespace lodia-system --set $(METRICS) --show-only templates/servicemonitor.yaml | awk '/^    - port: / {print $$3}')"; \
	[ -n "$$port" ] && helm template check $(CHART) --namespace lodia-system --set $(METRICS) --show-only templates/metrics-service.yaml | awk '/^[^ ]/ {top = $$1} /^  [^ ]/ {block = $$1} top == "spec:" && block == "ports:" && /^    - name: / {print $$3}' | grep -Fqx "$$port" || { echo "the ServiceMonitor scrapes the port [$$port], which the Service check-metrics does not name"; exit 1; }
	@selector="$$(helm template check $(CHART) --namespace lodia-system --set $(METRICS) --show-only templates/servicemonitor.yaml | awk '/^    matchLabels:/ {m = 1; next} m && /^      [^ ]/ {print $$1, $$2; next} {m = 0}')"; \
	printf '%s\n' "$$selector" | grep -Fqx 'app.kubernetes.io/component: metrics' && printf '%s\n' "$$selector" | grep -Fqx 'app.kubernetes.io/instance: check' || { echo "the ServiceMonitor's selector [$$selector] lacks app.kubernetes.io/component: metrics or app.kubernetes.io/instance: check"; exit 1; }; \
	matched="$$(helm template check $(CHART) --namespace lodia-system --set $(METRICS) | SELECTOR="$$selector" awk 'function flush(  n, i, ok, pairs) { if (kind == "Service") { ok = 1; n = split(ENVIRON["SELECTOR"], pairs, "\n"); for (i = 1; i <= n; i++) if (!(pairs[i] in labels)) ok = 0; if (ok) print name } split("", labels); kind = name = "" } /^---/ {flush()} /^kind: / {kind = $$2} /^[^ ]/ {top = $$1} /^  [^ ]/ {block = $$1} top == "metadata:" && /^  name: / {name = $$2} top == "metadata:" && block == "labels:" && /^    [^ ]/ {labels[$$1 " " $$2] = 1} END {flush()}' | tr '\n' ' ')"; \
	[ "$$matched" = "check-metrics " ] || { echo "the ServiceMonitor's selector matches the Services [$$matched], want check-metrics alone"; exit 1; }
	helm template check $(CHART) --namespace lodia-system --set $(METRICS) --show-only templates/servicemonitor.yaml | awk '/^      bearerTokenFile: \/var\/run\/secrets\/kubernetes.io\/serviceaccount\/token$$/ {token = 1} /scrapeClass/ {class = 1} END {exit !(token && !class)}' || { echo "by default the ServiceMonitor names a scrape class or sends no token from Prometheus's own file"; exit 1; }
	helm template check $(CHART) --namespace lodia-system --set $(METRICS),metrics.serviceMonitor.scrapeClass=check --show-only templates/servicemonitor.yaml | awk '/^  scrapeClass: "check"$$/ {class = 1} /bearerTokenFile/ {token = 1} END {exit !(class && !token)}' || { echo "with metrics.serviceMonitor.scrapeClass the ServiceMonitor names no such class or keeps a token file, which Prometheus refuses beside the class's authorization"; exit 1; }
	helm template check $(CHART) --namespace lodia-system --set $(METRICS),metrics.rules.labels.release=check --show-only templates/prometheusrule.yaml | awk '/^[^ ]/ {top = $$1} /^  [^ ]/ {block = $$1} top == "metadata:" && block == "labels:" && /^    [^ ]/ {print $$1, $$2}' | grep -Fqx 'release: check' || { echo "metrics.rules.labels does not reach the labels of the PrometheusRule, so a Prometheus that selects rules by label never loads it"; exit 1; }
	helm template check $(CHART) --namespace lodia-system --set $(METRICS) --show-only templates/prometheusrule.yaml | awk 'spec && $$0 != "" {print substr($$0, 3)} /^spec:$$/ {spec = 1}' | diff $(CHART)/files/rules/lodia.yaml - || { echo "the PrometheusRule of a -dev appVersion is not the rule file $(CHART)/files/rules/lodia.yaml"; exit 1; }
	helm template check $(CHART) --namespace lodia-system --set $(METRICS),metrics.dashboards.labels.release=check --show-only templates/dashboards.yaml | awk '/^kind: ConfigMap$$/ {maps++} /^    grafana_dashboard: "1"$$/ {grafana++} /^    release: check$$/ {release++} END {exit !(maps == $(words $(DASHBOARDS)) && grafana == maps && release == maps)}' || { echo "with $(METRICS) the chart renders other than a ConfigMap for each of $(DASHBOARDS), each with the label grafana_dashboard and the labels of metrics.dashboards.labels"; exit 1; }
	@for file in $(DASHBOARDS); do \
		name="$$(basename $$file .json)"; \
		helm template check $(CHART) --namespace lodia-system --set $(METRICS) --show-only templates/dashboards.yaml | awk -v want="check-dashboard-$$name" -v key="lodia-$$name.json" '/^---/ {config = 0} /^  name: / {config = ($$2 == want)} config && $$0 == "  " key ": |" {data = 1; next} data && /^    / {print substr($$0, 5); next} data {data = 0}' | diff $$file - > /dev/null || { echo "the ConfigMap check-dashboard-$$name does not hold $$file as lodia-$$name.json"; exit 1; }; \
	done
	helm package $(CHART) --version 0.0.0-20261219143726-b4542c84060c --app-version 0.0.0-20261219143726-b4542c84060c --destination work/chart > /dev/null
	helm template check work/chart/lodia-0.0.0-20261219143726-b4542c84060c.tgz --namespace lodia-system --set $(METRICS) --show-only templates/prometheusrule.yaml | awk 'spec && $$0 != "" {print substr($$0, 3)} /^spec:$$/ {spec = 1}' | diff $(CHART)/files/rules/lodia.yaml - || { echo "the PrometheusRule of a build of main is not the rule file $(CHART)/files/rules/lodia.yaml, whose runbooks are at main"; exit 1; }
	helm package $(CHART) --version 1.2.3 --app-version 1.2.3 --destination work/chart > /dev/null
	helm template check work/chart/lodia-1.2.3.tgz --namespace lodia-system --set $(METRICS) --show-only templates/prometheusrule.yaml | awk 'spec && $$0 != "" {print substr($$0, 3)} /^spec:$$/ {spec = 1}' | sed 's|https://github.com/lodia-io/lodia/blob/v1.2.3/|https://github.com/lodia-io/lodia/blob/main/|' | diff $(CHART)/files/rules/lodia.yaml - || { echo "the PrometheusRule of appVersion 1.2.3 is not the rule file with its runbooks at the tag v1.2.3"; exit 1; }
	! helm template check work/chart/lodia-1.2.3.tgz --namespace lodia-system --set $(METRICS) --show-only templates/prometheusrule.yaml | grep -q 'https://github.com/lodia-io/lodia/blob/main/' || { echo "the PrometheusRule of appVersion 1.2.3 links a runbook at main, not at the tag v1.2.3"; exit 1; }

.PHONY: monitoring
monitoring: ## lint the collector's golden as promtool lints a scrape, check the alert rules and run their tests, lint the dashboards, and check that every metric they and the rules read is one Lodia serves
	promtool check metrics < internal/metrics/testdata/metrics.prom
	promtool check rules --lint-fatal $(CHART)/files/rules/lodia.yaml
	promtool test rules test/rules/lodia_test.yaml
	for dashboard in $(DASHBOARDS); do dashboard-linter lint --strict $$dashboard || exit 1; done
	cd test/monitoring && go test -count=1 ./...

.PHONY: main-tag
main-tag: ## print the TAG under which ci.yml publishes the build of HEAD, a commit of main: the pseudo-version that Go gives a commit with no release before it, which sorts by the commit's time
	@TZ=UTC0 git log -1 --abbrev=12 --date=format-local:%Y%m%d%H%M%S --format=v0.0.0-%cd-%h

.PHONY: release-login
release-login: ## log in to the registry of IMAGE_REGISTRY as $$GITHUB_ACTOR with $$GITHUB_TOKEN, ko for the images and helm for the chart
	@printf '%s' "$$GITHUB_TOKEN" | $(KO) login $(firstword $(subst /, ,$(IMAGE_REGISTRY))) --username "$$GITHUB_ACTOR" --password-stdin
	@printf '%s' "$$GITHUB_TOKEN" | helm registry login $(firstword $(subst /, ,$(CHART_REGISTRY))) --username "$$GITHUB_ACTOR" --password-stdin

.PHONY: release-images
release-images: ## build the images of IMAGES with ko for PLATFORMS, tagged CHART_VERSION, pushed unless KO_PUSH=false, and write the reference of each by its digest to $(IMAGES_ENV); each digest is the one ko printed for the repository of that image, whatever the order of ko's output
	@[ -n "$(TAG)" ] || { echo "usage: make release-images TAG=vX.Y.Z [KO_PUSH=false]"; exit 1; }
	mkdir -p $(RELEASE_DIR)
	rm -f $(IMAGES_ENV) $(CHART_ENV)
	refs="$$(VERSION=$(TAG) KO_DOCKER_REPO=$(IMAGE_REGISTRY) $(KO) build --push=$(KO_PUSH) --base-import-paths --platform=$(PLATFORMS) --tags=$(CHART_VERSION) $(foreach image,$(IMAGES),./cmd/$(lastword $(subst :, ,$(image)))))" && \
	digest() { printf '%s\n' "$$refs" | awk -v repository="$(IMAGE_REGISTRY)/$$1" '{ at = index($$0, "@"); name = substr($$0, 1, at - 1); sub(/:[^\/]*$$/, "", name); if (name == repository) print substr($$0, at + 1) }'; } && \
	for entry in $(IMAGES); do \
		digest="$$(digest $${entry#*:})"; \
		[ "$$(printf '%s\n' "$$digest" | grep -c .)" = 1 ] && printf '%s\n' "$$digest" | grep -Eqx 'sha256:[0-9a-f]{64}' || { echo "ko printed [$$digest] for $(IMAGE_REGISTRY)/$${entry#*:}, want one digest" >&2; exit 1; }; \
		echo "$${entry%:*}=$(IMAGE_REGISTRY)/$${entry#*:}@$$digest"; \
	done > $(IMAGES_ENV).tmp && mv $(IMAGES_ENV).tmp $(IMAGES_ENV)

.PHONY: release-digests-check
release-digests-check: ## fail unless every image of $(IMAGES_ENV) but the operator's keeps its digest when it is built with no push under another TAG and where git finds no commit
	GIT_DIR=/nonexistent $(MAKE) --no-print-directory release-images TAG=v0.0.1-verify KO_PUSH=false RELEASE_DIR=$(RELEASE_DIR)/again IMAGES='$(filter-out LODIA_IMAGE:%,$(IMAGES))'
	grep -v '^LODIA_IMAGE=' $(IMAGES_ENV) | diff - $(RELEASE_DIR)/again/images.env || { echo "an image changes with the commit or the version that it is built at, so each release would restart the pods that run it"; exit 1; }

.PHONY: release-chart
release-chart: ## package the chart as version and appVersion CHART_VERSION into $(RELEASE_DIR)/lodia-CHART_VERSION.tgz, with the digests of $(IMAGES_ENV) in its values.yaml, after checking the vendored etcd-druid chart; its values.yaml must differ from the tree's in the digest lines of the images alone; every file in it and the archive itself are dated at the commit, with git, touch and helm push under TZ=UTC0 whatever the host's zone, so that one commit packages to one archive and pushes to one manifest; HELM_PUSH=true pushes it to oci://$(CHART_REGISTRY) and writes $(CHART_ENV) with its reference by the digest helm push prints
	@[ -n "$(TAG)" ] || { echo "usage: make release-chart TAG=vX.Y.Z [HELM_PUSH=true]"; exit 1; }
	@[ -f $(IMAGES_ENV) ] || { echo "$(IMAGES_ENV) is missing: run make release-images first"; exit 1; }
	rm -rf $(RELEASE_DIR)/chart $(CHART_ENV)
	mkdir -p $(RELEASE_DIR)/chart
	cp -R $(CHART) $(RELEASE_DIR)/chart/lodia
	rm -rf $(RELEASE_DIR)/chart/lodia/charts
	helm dependency build $(RELEASE_DIR)/chart/lodia
	$(call check-druid-sum,$(RELEASE_DIR)/chart/lodia)
	. $(IMAGES_ENV) && values=$(RELEASE_DIR)/chart/lodia/values.yaml && \
	for entry in image:$${LODIA_IMAGE##*@} signerImage:$${SIGNER_IMAGE##*@} execImage:$${EXEC_IMAGE##*@} etcdHelperImage:$${ETCD_HELPER_IMAGE##*@}; do \
		line="$$($(YQ) ".$${entry%%:*}.digest | line" $$values)" && sed -i.bak "$${line}s|\"\"|\"$${entry#*:}\"|" $$values || exit 1; \
	done && rm $$values.bak
	epoch="$$(git log -1 --format=%ct)" && [ -n "$$epoch" ] && SOURCE_DATE_EPOCH=$$epoch helm package $(RELEASE_DIR)/chart/lodia --version $(CHART_VERSION) --app-version $(CHART_VERSION) --destination $(RELEASE_DIR) && \
	TZ=UTC0 touch -t "$$(TZ=UTC0 git log -1 --format=%cd --date=format-local:%Y%m%d%H%M.%S)" $(RELEASE_DIR)/lodia-$(CHART_VERSION).tgz
	. $(IMAGES_ENV) && \
	want="$$(printf '<   digest: ""\n>   digest: "%s"\n' "$${LODIA_IMAGE##*@}" "$${SIGNER_IMAGE##*@}" "$${EXEC_IMAGE##*@}" "$${ETCD_HELPER_IMAGE##*@}" | sort)" && \
	got="$$(tar -xzOf $(RELEASE_DIR)/lodia-$(CHART_VERSION).tgz lodia/values.yaml | diff $(CHART)/values.yaml - | grep '^[<>]' | sort)"; \
	[ "$$got" = "$$want" ] || { printf 'the packaged values.yaml differs from %s/values.yaml in\n%s\nwant\n%s\n' $(CHART) "$$got" "$$want"; exit 1; }
	@if [ "$(HELM_PUSH)" = true ]; then \
		out="$$(TZ=UTC0 helm push $(RELEASE_DIR)/lodia-$(CHART_VERSION).tgz oci://$(CHART_REGISTRY))" && printf '%s\n' "$$out" && \
		pushed="$$(printf '%s\n' "$$out" | sed -n 's/^Pushed: //p')" && digest="$$(printf '%s\n' "$$out" | sed -n 's/^Digest: //p')" && \
		[ "$$pushed" = $(CHART_REGISTRY)/lodia:$(CHART_VERSION) ] && [ "$$(printf '%s\n' "$$digest" | grep -c .)" = 1 ] && printf '%s\n' "$$digest" | grep -Eqx 'sha256:[0-9a-f]{64}' || { echo "helm push printed pushed [$$pushed] and digest [$$digest], want $(CHART_REGISTRY)/lodia:$(CHART_VERSION) and one digest"; exit 1; }; \
		echo "CHART_IMAGE=$(CHART_REGISTRY)/lodia@$$digest" > $(CHART_ENV); \
	fi

.PHONY: release-render-check
release-render-check: ## fail unless the default render of CHART, a packaged chart, has LODIA_IMAGE as the image of the container lodia of the Deployment lodia and as that container's --operator-image, and SIGNER_IMAGE, EXEC_IMAGE and ETCD_HELPER_IMAGE as its --signer-image, --exec-image and --etcd-helper-image, all of $(IMAGES_ENV), and no other ghcr.io/lodia-io reference
	@[ "$(CHART)" != charts/lodia ] || { echo "usage: make release-render-check CHART=<packaged chart>"; exit 1; }
	. $(IMAGES_ENV) && \
	render="$$(helm template lodia $(CHART) --namespace lodia-system)" && \
	want="$$(printf '%s\n' "image: $$LODIA_IMAGE" "--operator-image=$$LODIA_IMAGE" "--signer-image=$$SIGNER_IMAGE" "--exec-image=$$EXEC_IMAGE" "--etcd-helper-image=$$ETCD_HELPER_IMAGE" | sort)" && \
	got="$$(printf '%s\n' "$$render" | $(YQ) -N 'select(.kind == "Deployment" and .metadata.name == "lodia") | .spec.template.spec.containers[] | select(.name == "lodia") | (("image: " + .image), (.args[] | select(test("^--(operator|signer|exec|etcd-helper)-image="))))' | sort)" && \
	references="$$(printf '%s\n' "$$render" | grep -o 'ghcr\.io/lodia-io/' | wc -l | tr -d ' ')" && \
	{ [ "$$got" = "$$want" ] && [ "$$references" = 5 ] || { printf 'the default render of %s has the lines\n%s\nin the container lodia of the Deployment lodia and %s references to ghcr.io/lodia-io/, want\n%s\nand 5\n' $(CHART) "$$got" "$$references" "$$want"; exit 1; }; }

.PHONY: release-pull
release-pull: ## pull the images of $(IMAGES_ENV), every platform of each, and the chart of $(CHART_ENV) into $(RELEASE_DIR)/pull with DOCKER_CONFIG and HELM_REGISTRY_CONFIG both empty, as an anonymous user does, then run release-render-check on the pulled chart
	rm -rf $(RELEASE_DIR)/pull
	mkdir -p $(RELEASE_DIR)/pull/images $(RELEASE_DIR)/pull/chart
	. $(IMAGES_ENV) && . $(CHART_ENV) && \
	export DOCKER_CONFIG="$$(mktemp -d)" HELM_REGISTRY_CONFIG="$$(mktemp -d)/config.json" && \
	for image in $(IMAGE_REFERENCES); do \
		name="$${image%@*}"; $(CRANE) pull --format oci $$image $(RELEASE_DIR)/pull/images/$${name##*/} || exit 1; \
	done && \
	helm pull oci://$$CHART_IMAGE --destination $(RELEASE_DIR)/pull/chart
	set -- $(RELEASE_DIR)/pull/chart/*.tgz && [ $$# = 1 ] && $(MAKE) --no-print-directory release-render-check CHART=$$1

.PHONY: release-sign
release-sign: ## sign keyless, with the workflow's OIDC token, each image of $(IMAGES_ENV) by its digest, its index and every image the index lists, unless RELEASE_WORKFLOW at RELEASE_REF, which are release.yml and refs/tags/TAG unless set, has signed all of these already, and the chart of $(CHART_ENV) by its digest
	. $(IMAGES_ENV) && . $(CHART_ENV) && $(SIGNED) && \
	for image in $(IMAGE_REFERENCES); do signed $$image || cosign sign --yes --recursive $$image || exit 1; done && \
	cosign sign --yes $$CHART_IMAGE

.PHONY: release-verify-signatures
release-verify-signatures: ## run what a user runs for TAG, with DOCKER_CONFIG empty and the signer pinned to RELEASE_WORKFLOW at RELEASE_REF, which are release.yml and refs/tags/TAG unless set: cosign verify of each image's index by its digest, of each image that the index lists, and of the chart by its digest
	. $(IMAGES_ENV) && . $(CHART_ENV) && $(SIGNED) && \
	export DOCKER_CONFIG="$$(mktemp -d)" && \
	for image in $(IMAGE_REFERENCES); do signed $$image || exit 1; done && \
	cosign verify $(VERIFY_IDENTITY) $$CHART_IMAGE

.PHONY: release-verify-attestations
release-verify-attestations: ## run what a user runs for TAG, with the repository, release.yml and refs/tags/TAG pinned: gh attestation verify of each image and of the chart by its digest; gh reads $$GH_TOKEN
	. $(IMAGES_ENV) && . $(CHART_ENV) && \
	for image in $(IMAGE_REFERENCES) $$CHART_IMAGE; do gh attestation verify oci://$$image $(VERIFY_ATTESTATION) || exit 1; done

# RELEASE_DIR of its own, so that verify never leaves the digests of an image it did not push where a release's release-chart reads them.
.PHONY: verify-release
verify-release: TAG = v0.0.0-verify
verify-release: RELEASE_DIR = work/verify-release
verify-release: ## the release's images built with no push, the check that every image but the operator's keeps its digest under another version and where git finds no commit, the chart packaged with the digests and the render check of that chart
	$(MAKE) --no-print-directory release-images TAG=$(TAG) KO_PUSH=false RELEASE_DIR=$(RELEASE_DIR)
	$(MAKE) --no-print-directory release-digests-check RELEASE_DIR=$(RELEASE_DIR)
	$(MAKE) --no-print-directory release-chart TAG=$(TAG) RELEASE_DIR=$(RELEASE_DIR)
	$(MAKE) --no-print-directory release-render-check CHART=$(RELEASE_DIR)/lodia-$(CHART_VERSION).tgz RELEASE_DIR=$(RELEASE_DIR)

.PHONY: site
site: ## build docs.lodia.io into $(SITE_DIR)/site from docs/ as it is in the tree, with the links that leave it at SITE_COMMIT; a link, an anchor or a picture that leads nowhere fails it, and so does an address of the site, in any file of the tree, that names no page or heading of docs/, and a search_title of docs/ that no page has as its title, or on its link card
	rm -rf $(SITE_DIR) && mkdir -p $(SITE_DIR)/hack
	go run ./hack/sitelinks $(SITE_COMMIT) $(SITE_DIR)/docs $$(git grep --untracked -lIF 'https://docs.lodia.io/' -- . ':!hack/sitelinks' ':!docs/robots.txt')
	cp mkdocs.yml $(SITE_DIR) && cp -R hack/site $(SITE_DIR)/hack
	curl -fsSL -o $(SITE_DIR)/docs/assets/mermaid.min.js https://unpkg.com/mermaid@$(MERMAID_VERSION)/dist/mermaid.min.js
	echo "$(MERMAID_SHA256)  $(SITE_DIR)/docs/assets/mermaid.min.js" | $(SHA256) --check --strict
	python3 -m venv $(SITE_DIR)/venv && $(SITE_DIR)/venv/bin/pip install --quiet --disable-pip-version-check --require-hashes -r hack/site/requirements.txt
	$(SITE_DIR)/venv/bin/zensical build --strict -f $(SITE_DIR)/mkdocs.yml
	grep -rhoE '^search_title: "[^"]+"' docs | cut -d'"' -f2 | while IFS= read -r title; do for shown in "<title>$$title - Lodia</title>" "<meta property=\"og:title\" content=\"$$title\">"; do grep -rqF "$$shown" $(SITE_DIR)/site || { echo "no page of the site holds $$shown"; exit 1; }; done; done

.PHONY: verify
verify: ## the check that says a change is done
	git apply --check test/e2e/testdata/build-b.patch || { echo "test/e2e/testdata/build-b.patch no longer applies, and e2e-maintenance builds its second operator from it: make it apply again"; exit 1; }
	@before="$$(cat $(GENERATED) | cksum)"; $(MAKE) --no-print-directory generate || exit 1; \
	[ "$$before" = "$$(cat $(GENERATED) | cksum)" ] || { echo "make generate changed the generated files: review and commit them"; exit 1; }
	go mod tidy -diff
	cd api && go mod tidy -diff
	cd test/monitoring && go mod tidy -diff
	for module in $(LOADER_MODULES); do (cd $$module && go mod tidy -diff) || exit 1; done
	$(MAKE) --no-print-directory kube-api-linter
	$(MAKE) --no-print-directory $(filter-out $(VERIFY_SKIP),chart verify-release lint monitoring test-suites test-rest restore-keys)

define e2e-needs
@docker info > /dev/null 2>&1 || { echo "Docker is not installed or its daemon is not running: the suite starts containers and ko builds into the kind cluster through it"; exit 1; }
@command -v helm > /dev/null || { echo "helm is not on the PATH: the suite installs the chart with it"; exit 1; }
endef

define e2e-on-kind
$(e2e-needs)
mkdir -p $(E2E_DIR)
docker image inspect $(E2E_NODE_IMAGE) > /dev/null 2>&1 || go tool kind build node-image $(E2E_NODE_VERSION) --image $(E2E_NODE_IMAGE)
go tool kind create cluster --name $(E2E_CLUSTER) --image $(E2E_NODE_IMAGE) --kubeconfig $(E2E_DIR)/kubeconfig $(if $(E2E_KIND_CONFIG),--config $(E2E_KIND_CONFIG))
E2E_KUBECONFIG=$(E2E_DIR)/kubeconfig E2E_NODE_IMAGE=$(E2E_NODE_IMAGE) E2E_DUMPS=$(E2E_DIR)/_artifacts/dumps go test -v -tags $(E2E_TAGS) -count=1 -timeout $(E2E_TIMEOUT) $(if $(E2E_RUN),-run '^$(E2E_RUN)$$') -artifacts -outputdir $(E2E_DIR) ./test/e2e/...; status=$$?; \
ids="$$(docker ps --all --quiet --no-trunc --filter label=$(E2E_LABEL)=$(E2E_CLUSTER))" || status=1; \
[ -z "$$ids" ] || docker rm --force --volumes $$ids || status=1; \
go tool kind delete cluster --name $(E2E_CLUSTER) --kubeconfig $(E2E_DIR)/kubeconfig; exit $$status
endef

.PHONY: e2e
e2e: E2E_TAGS = e2e
e2e: E2E_TIMEOUT = 30m
e2e: ## the e2e suite against E2E_KUBECONFIG, else against a kind cluster of its own that it deletes afterwards
ifdef E2E_KUBECONFIG
	$(e2e-needs)
	docker image inspect $(E2E_NODE_IMAGE) > /dev/null 2>&1 || go tool kind build node-image $(E2E_NODE_VERSION) --image $(E2E_NODE_IMAGE)
	E2E_KUBECONFIG=$(abspath $(E2E_KUBECONFIG)) E2E_NODE_IMAGE=$(E2E_NODE_IMAGE) go test -v -tags $(E2E_TAGS) -count=1 -timeout $(E2E_TIMEOUT) ./test/e2e/...
else
	$(e2e-on-kind)
endif

.PHONY: e2e-ha
e2e-ha: E2E_TAGS = e2e,ha
e2e-ha: E2E_TIMEOUT = 40m
e2e-ha: E2E_RUN = $(E2E_HA_TEST)
e2e-ha: E2E_KIND_CONFIG = test/e2e/testdata/kind-ha.yaml
e2e-ha: ## gate G2 against a highly available tenant, on a kind cluster of its own with three workers in three zones, that it deletes afterwards; E2E_HA_TEST=TestHighAvailabilityRemovedAndRestored runs the nightly test instead
	$(e2e-on-kind)

.PHONY: e2e-restore
e2e-restore: E2E_TAGS = e2e,restore
e2e-restore: E2E_TIMEOUT = 40m
e2e-restore: E2E_RUN = $(E2E_RESTORE_TEST)
e2e-restore: ## the nightly recovery of an etcd at its quota, on a kind cluster of its own that it deletes afterwards
	$(e2e-on-kind)

.PHONY: e2e-gateway
e2e-gateway: E2E_TAGS = e2e,gateway
e2e-gateway: E2E_TIMEOUT = 40m
e2e-gateway: E2E_RUN = (TestGatewayGate|TestPublicDiscoveryOnKind)
e2e-gateway: ## the gateway gate: tenants behind Envoy Gateway by SNI, a node joined by hostname, pods reaching their API through apiserver-proxy, hostname ownership; and a running tenant's ServiceAccount issuer made public behind Envoy Gateway's HTTPRoute; on a kind cluster of its own that it deletes afterwards with the DNS container the gate starts
	$(e2e-on-kind)

.PHONY: e2e-gateway-g6
e2e-gateway-g6: E2E_TAGS = e2e,gateway
e2e-gateway-g6: E2E_TIMEOUT = 40m
e2e-gateway-g6: E2E_RUN = TestGatewayOverhead
e2e-gateway-g6: ## gate G6, what the Gateway and the tunnel add to the API's p99 over a direct path, on a kind cluster of its own that it deletes afterwards with the DNS container the gate starts; results in $(E2E_DIR)/_artifacts
	$(e2e-on-kind)

.PHONY: e2e-gateway-rotation
e2e-gateway-rotation: E2E_TAGS = e2e,gateway
e2e-gateway-rotation: E2E_TIMEOUT = 60m
e2e-gateway-rotation: E2E_RUN = TestGatewayClusterCARotation
e2e-gateway-rotation: ## a cluster CA rotation of a tenant behind the Gateway, under a loop outside and one in a pod, and a flood of its tunnel by clients that read nothing, on a kind cluster of its own that it deletes afterwards with the DNS container the gate starts
	$(e2e-on-kind)

.PHONY: e2e-loadbalancer
e2e-loadbalancer: E2E_TAGS = e2e,loadbalancer
e2e-loadbalancer: E2E_TIMEOUT = 40m
e2e-loadbalancer: E2E_RUN = TestLoadBalancerGate
e2e-loadbalancer: ## the loadBalancer gate: tenants behind MetalLB at an IP host, at a name and at a discovered host name, nodes joined, pods reaching their API, on a kind cluster of its own that it deletes afterwards with the DNS container the gate starts
	$(e2e-on-kind)

.PHONY: e2e-hold
e2e-hold: E2E_TAGS = e2e,hold
e2e-hold: E2E_TIMEOUT = 45m
e2e-hold: E2E_RUN = TestControllerManagerHold
e2e-hold: E2E_KIND_CONFIG = test/e2e/testdata/kind-ha.yaml
e2e-hold: ## gate G4: both nodes of a highly available tenant behind the Gateway cut off for 10 minutes, then one of them, on a kind cluster of its own from kind-ha.yaml that it deletes afterwards with the DNS container the gate starts
	$(e2e-on-kind)

.PHONY: e2e-upgrade
e2e-upgrade: E2E_TAGS = e2e,upgrade
e2e-upgrade: E2E_TIMEOUT = 40m
e2e-upgrade: E2E_RUN = $(E2E_UPGRADE_TEST)
e2e-upgrade: ## gate G1, a minor upgrade under three loops, on a kind cluster of its own that it deletes afterwards; E2E_UPGRADE_TEST=TestMinorUpgradeChain runs the nightly chain instead
	$(e2e-on-kind)

.PHONY: e2e-upgrade-ha
e2e-upgrade-ha: E2E_TAGS = e2e,upgrade
e2e-upgrade-ha: E2E_TIMEOUT = 45m
e2e-upgrade-ha: E2E_RUN = TestHighAvailabilityUpgrade
e2e-upgrade-ha: E2E_KIND_CONFIG = test/e2e/testdata/kind-ha.yaml
e2e-upgrade-ha: ## the nightly upgrade of a highly available tenant, on a kind cluster of its own with three workers in three zones, that it deletes afterwards
	$(e2e-on-kind)

.PHONY: e2e-maintenance
e2e-maintenance: E2E_TAGS = e2e,maintenance
e2e-maintenance: E2E_TIMEOUT = 40m
e2e-maintenance: E2E_RUN = $(E2E_MAINTENANCE_TEST)
e2e-maintenance: ## gate G5, an operator upgrade that re-renders tenants only in their windows, on a kind cluster of its own that it deletes afterwards; E2E_MAINTENANCE_TEST=TestFleetLimitInQueueOrder runs the nightly test instead
	$(e2e-on-kind)

.PHONY: e2e-last-release
e2e-last-release: E2E_TAGS = e2e,ha,lastrelease
e2e-last-release: E2E_TIMEOUT = 45m
e2e-last-release: E2E_RUN = TestUpgradeFromTheLastRelease
e2e-last-release: E2E_KIND_CONFIG = test/e2e/testdata/kind-ha.yaml
e2e-last-release: ## an upgrade of Lodia from the newest chart on ghcr.io to the tree's, under a highly available tenant of the former, on a kind cluster of its own with three workers in three zones, that it deletes afterwards; skips itself while brokenOnPurpose in its test names that release
	$(e2e-on-kind)

.PHONY: e2e-rotation
e2e-rotation: E2E_TAGS = e2e,rotation
e2e-rotation: E2E_TIMEOUT = 110m
e2e-rotation: E2E_RUN = $(E2E_ROTATION_TEST)
e2e-rotation: ## a client CA rotation with no grace under a tenant with two nodes, a pod calling with its ServiceAccount token and an exec of Lodia's own kubeconfig, then a request CA rotation with no grace under an exec of a KubeconfigRequest's kubeconfig and with the one that the commands of docs/runbooks/ca-key.md make, then a cluster CA rotation with one of the ServiceAccount key, whose grace ends after a restart of the kubelets, and one of the encryption key beside it, then one of etcd's CA and one of the front proxy's, and beside the last three CAs' a kubelet signer rotation with a grace in which one of the nodes joins again, and a kubelet signer rotation with no grace, on a kind cluster of its own that it deletes afterwards; E2E_ROTATION_TEST=TestKeysLostUnderTwoNodes or TestTheManagementClusterFromYesterday runs the commands of the pages for a lost key or a restored management cluster instead
	$(e2e-on-kind)

.PHONY: e2e-every-rotation
e2e-every-rotation: E2E_TAGS = e2e,hold
e2e-every-rotation: E2E_TIMEOUT = 80m
e2e-every-rotation: E2E_RUN = TestEveryRotationAtOnce
e2e-every-rotation: E2E_KIND_CONFIG = test/e2e/testdata/kind-ha.yaml
e2e-every-rotation: ## a rotation of every credential at once, of a tenant behind the Gateway with three API servers and three members of etcd, under a loop outside and one in a pod, on a kind cluster of its own from kind-ha.yaml that it deletes afterwards with the DNS container the gate starts
	$(e2e-on-kind)

.PHONY: conformance-gateway
conformance-gateway: E2E_TAGS = e2e,gateway
conformance-gateway: E2E_TIMEOUT = 110m
conformance-gateway: E2E_RUN = TestGatewayConformance
conformance-gateway: ## the Kubernetes conformance suite through hydrophone against a tenant with two nodes behind the Gateway, on a kind cluster of its own that it deletes afterwards with the DNS container the gate starts; results in $(E2E_DIR)/_artifacts; CONFORMANCE_FOCUS=<regexp> runs only the tests it matches
	$(e2e-on-kind)

.PHONY: conformance
conformance: E2E_TAGS = e2e,conformance
conformance: E2E_TIMEOUT = 110m
conformance: E2E_RUN = TestConformance
conformance: ## the Kubernetes conformance suite through hydrophone against a tenant with two nodes, on a kind cluster of its own that it deletes afterwards; results in $(E2E_DIR)/_artifacts; CONFORMANCE_FOCUS=<regexp> runs only the tests it matches, and E2E_NODE_VERSION=<version> runs the suite, the tenant and the management cluster on another Kubernetes
	$(e2e-on-kind)

COMMIT ?= HEAD

.PHONY: release-check
release-check: ## refuse TAG before it is pushed, naming every rule it breaks: a semver tag above every published release of its line, COMMIT on origin/main with ci.yml and every nightly green at it and no release named as broken on purpose, the local tags TAG and api/TAG annotated, signed and at COMMIT, the chart at 0.0.0-dev, README.md, docs/getting-started.md, docs/install/README.md and docs/install/upgrade.md naming `--version` of TAG; reads GitHub with $$GITHUB_TOKEN, else with gh's
	@[ -n "$(TAG)" ] || { echo "usage: make release-check TAG=vX.Y.Z [COMMIT=<sha>]"; exit 1; }
	git fetch --quiet --tags origin main
	GITHUB_TOKEN="$${GITHUB_TOKEN:-$$(gh auth token)}" go run ./hack/releasecheck tag --commit="$(COMMIT)" "$(TAG)"
