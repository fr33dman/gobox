#!/usr/bin/env bash
set -e

main() {
    local root=${BENCH_REPORT_ROOT:-artifacts/bench}
    local report_dir mode arg
    local -a modes flags args

    read -r -a modes <<< "${BENCH_MODES:-write-only write-slot polling replication}"
    read -r -a flags <<< "${BENCH_ARGS:-}"
    args=()
    for arg in "${flags[@]}" "$@"; do
        case "$arg" in
            -mode=both) modes=(polling replication) ;;
            -mode=*) modes=("${arg#-mode=}") ;;
            *) args+=("$arg") ;;
        esac
    done

    for mode in "${modes[@]}"; do
        case "$mode" in
            write-only|write-slot|polling|replication) ;;
            *) printf 'Unknown benchmark mode: %s\n' "$mode" >&2; return 1 ;;
        esac
    done

    mkdir -p "$root"
    root=$(cd "$root" && pwd)
    report_dir=$(mktemp -d "$root/run-XXXXXXXX")
    printf 'Benchmark data: %s\n' "$report_dir"

    for mode in "${modes[@]}"; do
        run_case "$mode" "$report_dir/$mode.json" "${args[@]}"
    done

    python3 tests/bench/report.py "$report_dir"
}

# Each case owns a separate Compose project, even when a command fails.
run_case() (
    local mode=$1 output=$2
    local -a compose=(docker compose -p "gobox-bench-$$-$mode" -f tests/docker-compose.yaml)
    local -a services=(postgres)
    shift 2

    export GOBOX_TEST_POSTGRES_PORT=0 GOBOX_TEST_KAFKA_PORT=0
    export GOBOX_TEST_TRACK_COMMIT_TIMESTAMP=on GOBOX_TEST_TRACK_IO_TIMING=on
    trap '"${compose[@]}" down --volumes' EXIT

    case "$mode" in
        polling|replication) services+=(kafka) ;;
    esac

    "${compose[@]}" up -d --wait "${services[@]}"
    "${compose[@]}" build bench
    "${compose[@]}" run -T --rm --no-deps bench -mode="$mode" -report-stdout "$@" > "$output"
    test -s "$output"
)

main "$@"
