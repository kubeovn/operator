GO ?= go
GOFLAGS ?= -mod=readonly
GOLANGCI_LINT ?= golangci-lint
TRIVY ?= trivy
VERSION ?= dev
IMAGE ?= kubeovn/operator
TAG ?= $(VERSION)
BINARY := bin/kube-ovn-operator
LDFLAGS ?= -s -w -X main.version=$(VERSION)
SCAN_IMAGE_ARCHIVES ?= dist/operator-amd64/operator.tar dist/operator-arm64/operator.tar

.PHONY: all build test unit-test fmt fmt-check vet lint check verify-release image scan clean

all: build

build:
	@mkdir -p $(dir $(BINARY))
	CGO_ENABLED=0 $(GO) build $(GOFLAGS) -buildvcs=false -trimpath -ldflags "$(LDFLAGS)" -o $(BINARY) ./cmd

test: unit-test

unit-test:
	$(GO) test $(GOFLAGS) ./...

fmt:
	gofmt -w cmd pkg test

fmt-check:
	@test -z "$$(gofmt -l cmd pkg test)" || { echo "Go files are not gofmt-formatted"; exit 1; }

vet:
	$(GO) vet $(GOFLAGS) ./...

lint: fmt-check vet
	$(GOLANGCI_LINT) run ./...

check: fmt-check vet verify-release unit-test build

verify-release: config/kube-ovn/release.json
	$(GO) run -mod=readonly ./cmd/verify-release "$<"

image: verify-release
	docker build --build-arg VERSION=$(VERSION) -t $(IMAGE):$(TAG) .

scan:
	@set -eu; \
	for archive in $(SCAN_IMAGE_ARCHIVES); do \
		echo "Scanning $$archive"; \
		$(TRIVY) image --input "$$archive" --ignorefile .trivyignore \
			--exit-code=1 --ignore-unfixed --scanners vuln; \
	done

clean:
	rm -rf bin

# The API schema and CEL rules are the reviewed CRDs shipped in config/crd/bases and charts/kube-ovn-operator/crds.
# Generate only the Go artifacts derived from the API definitions.
CONTROLLER_GEN ?= controller-gen
API_DIR := pkg/apis/operator/v1alpha1
DEEPCOPY := zz_generated.deepcopy.go

.PHONY: generate verify-generated test-integration
generate:
	$(CONTROLLER_GEN) object paths=./pkg/apis/...

verify-generated:
	@set -eu; temp=$$(mktemp -d); trap 'rm -f "$$temp/$(DEEPCOPY)"; rmdir "$$temp"' EXIT; \
		$(CONTROLLER_GEN) object paths=./pkg/apis/... output:dir="$$temp"; \
		diff -u "$(API_DIR)/$(DEEPCOPY)" "$$temp/$(DEEPCOPY)"
	$(GO) test $(GOFLAGS) ./pkg/apis/... ./charts/kube-ovn-operator/tests

test-integration:
	$(GO) test $(GOFLAGS) -tags=integration -count=1 ./test/integration/...

include makefiles/e2e.mk
include makefiles/kind.mk
include makefiles/olm.mk
