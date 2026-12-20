GOLANGCI_LINT ?= golangci-lint

.PHONY: gen
gen:
	go generate ./gen.go

.PHONY: test
test: unit

.PHONY: unit
unit:
	go test ./...

.PHONY: lint
lint:
	$(GOLANGCI_LINT) run --config=golangci-lint.yaml --build-tags=e2e

.PHONY: e2e
e2e:
	@set -eu; \
	export GOBOX_TEST_POSTGRES_PORT=0 GOBOX_TEST_KAFKA_PORT=0; \
	project=gobox-e2e-$$$$; \
	trap 'docker compose -p "$$project" -f tests/docker-compose.yaml down --volumes' EXIT; \
	docker compose -p "$$project" -f tests/docker-compose.yaml up --build --abort-on-container-exit --exit-code-from e2e e2e

.PHONY: tests
tests: unit lint e2e

BENCH_REPORT_ROOT ?= $(CURDIR)/artifacts/bench
BENCH_MODES ?= write-only write-slot polling replication
BENCH_MODE_ARG = $(patsubst -mode=%,%,$(filter -mode=%,$(BENCH_ARGS)))
BENCH_SELECTED_MODES = $(if $(BENCH_MODE_ARG),$(subst both,polling replication,$(BENCH_MODE_ARG)),$(BENCH_MODES))

.PHONY: bench
bench:
	@set -eu; \
	export GOBOX_TEST_POSTGRES_PORT=0 GOBOX_TEST_KAFKA_PORT=0; \
	export GOBOX_TEST_TRACK_COMMIT_TIMESTAMP=on GOBOX_TEST_TRACK_IO_TIMING=on; \
	mkdir -p "$(BENCH_REPORT_ROOT)"; \
	report_root=$$(cd "$(BENCH_REPORT_ROOT)" && pwd); \
	report_dir=$$(mktemp -d "$$report_root/run-XXXXXXXX"); \
	printf 'Benchmark data: %s\n' "$$report_dir"; \
	for mode in $(BENCH_SELECTED_MODES); do ( \
		project=gobox-bench-$$$$-$$mode; \
		trap 'docker compose -p "$$project" -f tests/docker-compose.yaml down --volumes' EXIT; \
		services=postgres; \
		case "$$mode" in polling|replication) services="postgres kafka";; esac; \
		docker compose -p "$$project" -f tests/docker-compose.yaml up -d --wait $$services; \
		docker compose -p "$$project" -f tests/docker-compose.yaml build bench; \
		docker compose -p "$$project" -f tests/docker-compose.yaml run -T --rm --no-deps \
			bench -mode="$$mode" -report-stdout $(filter-out -mode=%,$(BENCH_ARGS)) > "$$report_dir/$$mode.json"; \
		test -s "$$report_dir/$$mode.json"; \
	); done; \
	python3 tests/bench/report.py "$$report_dir"
