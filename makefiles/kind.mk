# Kind owns its kubeconfig. Use test-e2e to target an external cluster.
KIND_RUNNER := python3 hack/e2e/kind.py
OPERATOR_IMAGE ?= $(IMAGE):$(TAG)
# renovate: datasource=docker depName=kindest/node packageName=kindest/node versioning=semver
K8S_VERSION ?= v1.34.3
export K8S_VERSION OPERATOR_IMAGE E2E_GO_TIMEOUT

.PHONY: kind-k8s-version
kind-k8s-version:
	@printf '%s\n' "$$K8S_VERSION"

.PHONY: kind-config kind-init kind-load-image kind-install kind-diagnose kind-clean
kind-config:
	$(KIND_RUNNER) config

kind-init:
	$(KIND_RUNNER) init

kind-load-image:
	$(KIND_RUNNER) load

kind-install:
	$(KIND_RUNNER) install

kind-diagnose:
	$(KIND_RUNNER) diagnose

kind-clean:
	$(KIND_RUNNER) clean

# Run one workflow per cluster. The prerequisites of each suite are
# selected by kind.py, including the legacy Helm release for adoption.
KIND_SUITES := management blocked install placement chart admission smoke network \
	adopt adopt-edit adopt-failure reconcile upgrade rollout central single replace uninstall tls \
	repair failover worker central-failure replace-offline

.PHONY: e2e $(addprefix e2e-,$(KIND_SUITES))
ifeq ($(strip $(E2E_BIN)),)
e2e $(addprefix e2e-,$(KIND_SUITES)): build-e2e
endif

e2e:
	$(KIND_RUNNER) run

$(addprefix e2e-,$(KIND_SUITES)): e2e-%:
	KIND_SUITE=$* $(KIND_RUNNER) run
