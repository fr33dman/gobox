GOLANGCI_LINT ?= golangci-lint
export GO111MODULE := on

# Use the patched Go toolchain for builds and analysis without raising the library minimum.
unit integration vet govulncheck apidiff: export GOTOOLCHAIN ?= go1.27.5+auto

.PHONY: gen
gen:
	go generate ./gen.go

.PHONY: test
test: unit

.PHONY: unit
unit:
	go test ./...

.PHONY: integration
integration:
	sh scripts/tests/integration.sh

.PHONY: vet
vet:
	go vet -tags=e2e,integration ./...

.PHONY: lint
lint:
	$(GOLANGCI_LINT) run --config=golangci-lint.yaml --build-tags=e2e,integration

# First relay API. Advance to the release tag when publishing the library.
export API_BASE ?= d6d271d72b5f208ba2be82d20474b48cc5d8e30e

.PHONY: apidiff
apidiff:
	sh scripts/tests/apidiff.sh

.PHONY: govulncheck
govulncheck:
	go run golang.org/x/vuln/cmd/govulncheck@v1.11.0 -tags=e2e,integration -test ./...

.PHONY: e2e
e2e:
	@set -eu; \
	export GOBOX_TEST_POSTGRES_PORT=0 GOBOX_TEST_KAFKA_PORT=0; \
	project=gobox-e2e-$$$$; \
	trap 'docker compose -p "$$project" -f tests/docker-compose.yaml down --volumes' EXIT; \
	docker compose -p "$$project" -f tests/docker-compose.yaml up --build --abort-on-container-exit --exit-code-from e2e e2e

.PHONY: tests
# Keep the checks sequential even with make -j.
tests:
	$(MAKE) lint
	$(MAKE) vet
	$(MAKE) apidiff
	$(MAKE) govulncheck
	$(MAKE) unit
	$(MAKE) integration
	$(MAKE) e2e

.PHONY: bench
bench:
	@scripts/bench/start.sh

.PHONY: bench-dashboard
bench-dashboard:
	python3 tests/bench/summary.py "$(CSV)"

.PHONY: bench-pilot
bench-pilot:
	python3 -u tests/bench/pilot.py
