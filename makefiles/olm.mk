# OLM Classic bundle flow. Native SDK inputs live under config/; no tools are
# downloaded by these targets.
OPERATOR_SDK ?= operator-sdk
OPERATOR_SDK_VERSION := 1.42.3
BUNDLE_VERSION ?= 0.1.0
BUNDLE_IMG ?= $(IMAGE)-bundle:v$(BUNDLE_VERSION)
BUNDLE_DIR ?= bundle
OLM_NAMESPACE ?= kube-ovn-operator-system
OLM_PREREQUISITES ?= dist/olm/prerequisites.yaml
KUBECTL ?= kubectl

# Pass operator image overrides on the command line or in the environment.
# Without overrides bundle.sh uses the tagged manager image from config/manager/manager.yaml.
BUNDLE_IMAGE_ARGS :=
ifneq ($(origin IMAGE), file)
ifneq ($(strip $(IMAGE)),)
BUNDLE_IMAGE_ARGS += --image-repository "$(IMAGE)"
endif
endif
ifneq ($(origin TAG), file)
ifneq ($(strip $(TAG)),)
BUNDLE_IMAGE_ARGS += --image-tag "$(TAG)"
endif
endif

VAP_NAMES := \
	kube-ovn-operator-installation \
	kube-ovn-operator-member \
	kube-ovn-operator-member-delete \
	kube-ovn-operator-status \
	kube-ovn-operator-network-warning

.PHONY: check-operator-sdk bundle bundle-validate bundle-build \
	olm-prerequisites-render olm-prerequisites-apply olm-prerequisites-check \
	vap-render vap-apply vap-check

check-operator-sdk:
	@if [ -x "$(OPERATOR_SDK)" ]; then bin="$(OPERATOR_SDK)"; \
	elif command -v "$(OPERATOR_SDK)" >/dev/null 2>&1; then bin="$(OPERATOR_SDK)"; \
	else echo "operator-sdk v$(OPERATOR_SDK_VERSION) is required in PATH; no tools are downloaded" >&2; exit 1; fi; \
	out="$$($$bin version 2>/dev/null || true)"; \
	if ! printf '%s\n' "$$out" | grep -Eq 'operator-sdk version: "v?$(OPERATOR_SDK_VERSION)"'; then \
		echo "operator-sdk v$(OPERATOR_SDK_VERSION) is required, got: $$out" >&2; \
		echo "Put operator-sdk v$(OPERATOR_SDK_VERSION) in PATH; this Makefile does not download it." >&2; exit 1; \
	fi

# Feed the native config/ manager, RBAC, CRDs, samples and scorecard into
# operator-sdk generate bundle with the fixed CSV base in config/manifests.
bundle: check-operator-sdk
	bash hack/olm/bundle.sh \
		--operator-sdk "$(OPERATOR_SDK)" \
		--version "$(BUNDLE_VERSION)" $(BUNDLE_IMAGE_ARGS)

bundle-validate: check-operator-sdk
	$(OPERATOR_SDK) bundle validate ./$(BUNDLE_DIR)

bundle-build:
	docker build -f bundle.Dockerfile -t $(BUNDLE_IMG) .

# Native ValidatingAdmissionPolicy prerequisites are a separate standalone
# artifact. Render atomically so invalid input never clobbers the previous file.
olm-prerequisites-render:
	@set -eu; \
	target='$(OLM_PREREQUISITES)'; \
	if [ -d "$$target" ]; then \
		echo "olm-prerequisites-render: destination is a directory: $$target" >&2; \
		exit 1; \
	fi; \
	dir=$$(dirname "$$target"); \
	mkdir -p "$$dir"; \
	tmp=$$(mktemp "$$dir/.prerequisites.XXXXXX"); \
	trap 'rm -f "$$tmp"' EXIT; \
	bash hack/olm/render-prerequisites.sh "$(OLM_NAMESPACE)" > "$$tmp"; \
	if [ ! -s "$$tmp" ]; then \
		echo "olm-prerequisites-render: renderer produced empty output" >&2; \
		exit 1; \
	fi; \
	mv -f "$$tmp" "$$target"

olm-prerequisites-apply: olm-prerequisites-render
	$(KUBECTL) apply --server-side -f "$(OLM_PREREQUISITES)"

olm-prerequisites-check: olm-prerequisites-render
	$(KUBECTL) apply --server-side --dry-run=server -f "$(OLM_PREREQUISITES)"
	@set -e; for name in $(VAP_NAMES); do \
		$(KUBECTL) get validatingadmissionpolicies.admissionregistration.k8s.io $$name -o name >/dev/null; \
		$(KUBECTL) get validatingadmissionpolicybindings.admissionregistration.k8s.io $$name -o name >/dev/null; \
	done

vap-render: olm-prerequisites-render
vap-apply: olm-prerequisites-apply
vap-check: olm-prerequisites-check
