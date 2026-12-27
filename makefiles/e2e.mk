# The network is a cluster singleton. Run one suite at a time on its own fixture.
E2E_TEST := ./test/e2e
E2E_GO_TIMEOUT ?= 90m

.PHONY: test-e2e test-e2e-list build-e2e lint-e2e
test-e2e:
	$(GO) test $(GOFLAGS) -tags=e2e -count=1 -timeout=$(E2E_GO_TIMEOUT) -v $(E2E_TEST) -args -ginkgo.v

test-e2e-list:
	$(GO) test $(GOFLAGS) -tags=e2e -count=1 -v $(E2E_TEST) -args -ginkgo.dry-run -ginkgo.v -ginkgo.no-color

build-e2e:
	@mkdir -p bin
	$(GO) test $(GOFLAGS) -tags=e2e -c -o bin/e2e.test $(E2E_TEST)

lint-e2e:
	$(GO) vet $(GOFLAGS) -tags=e2e,kindfixtures $(E2E_TEST)
	$(GOLANGCI_LINT) run --build-tags=e2e,kindfixtures $(E2E_TEST)

.PHONY: test-kind
test-kind:
	python3 -m unittest discover -s hack/e2e -p 'test_*.py'
	$(GO) test $(GOFLAGS) -tags=e2e,kindfixtures -skip '^TestE2E$$' -count=1 $(E2E_TEST)
