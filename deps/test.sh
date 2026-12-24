#!/bin/bash
set -e -o pipefail
rm -rf deps/.did.test src/*.cov src/*/*.cov test/*.cov test/actual/*
# `make precompile` compiled everything the tests load, so neither Pkg nor the test process may compile anything.
export JULIA_DEBUG="" JULIA_PKG_PRECOMPILE_AUTO=0
# `TEST_THREADS` is the number of threads of each test process (by default 4).
TEST_THREADS=${TEST_THREADS:-4}
if ! [[ "$TEST_THREADS" =~ ^[1-9][0-9]*$ ]]; then
    echo "TEST_THREADS is not a positive number: $TEST_THREADS" >&2
    exit 1
fi
export JULIA_NUM_THREADS=$TEST_THREADS
# `TEST_RUNNERS` is the number of test processes. By default, it is the number of CPUs this process may use (`nproc`
# counts only those of its `taskset`) divided by `TEST_THREADS`. One process runs the tests serially. Several share one
# NestedTests run, in a new directory under `.nested_tests`, with their claims on the local disk.
DEFAULT_RUNNERS=$(($(nproc) / TEST_THREADS))
TEST_RUNNERS=${TEST_RUNNERS:-$((DEFAULT_RUNNERS > 0 ? DEFAULT_RUNNERS : 1))}
if ! [[ "$TEST_RUNNERS" =~ ^[1-9][0-9]*$ ]]; then
    echo "TEST_RUNNERS is not a positive number: $TEST_RUNNERS" >&2
    exit 1
fi
# Some code paths run only with one thread. `ONE_THREAD_TESTS` lists the prefixes of the tests which a full run (one
# without arguments) runs again once it passes, in one process with one thread. Their coverage counts with that of the
# run before them. The package's `Makefile` sets it.
if [ $# = 0 ]; then
    IS_FULL_RUN=1
else
    IS_FULL_RUN=""
fi
CALLER_TRACE_COMPILE=${METACELLS_TRACE_COMPILE:-}
# The test processes write their coverage as tracefiles, to a new directory on the local disk. Once all the tests pass,
# `deps/coverage_files.jl` writes the package's coverage files from them. The directory is deleted either way.
COVERAGE_PARENT="/tmp/${USER:-$(id -un)}/test_coverage"
mkdir -p "$COVERAGE_PARENT"
TEST_COVERAGE_DIRECTORY=$(mktemp -d "$COVERAGE_PARENT/$(date +%Y-%m-%d.%H-%M-%S).$(hostname -s)-XXXXXX")
export TEST_COVERAGE_DIRECTORY
trap 'rm -rf "$TEST_COVERAGE_DIRECTORY"' EXIT
write_coverage_files() {
    julia --color=no deps/coverage_files.jl "$TEST_COVERAGE_DIRECTORY"
}
run_one_thread_tests() {
    if [ -n "$IS_FULL_RUN" ] && [ -n "${ONE_THREAD_TESTS:-}" ]; then
        read -r -a ONE_THREAD_PREFIXES <<< "$ONE_THREAD_TESTS"
        JULIA_NUM_THREADS=1 METACELLS_TRACE_COMPILE=$CALLER_TRACE_COMPILE \
            julia --compiled-modules=strict --color=no deps/test.jl "${ONE_THREAD_PREFIXES[@]}" \
            || (rm -rf src/*.cov src/*/*.cov test/*.cov && false)
    fi
}
# Pkg runs the tests in `test/`, so a `--continue` directory is made absolute here.
ARGUMENTS=()
while [ $# -gt 0 ]; do
    case "$1" in
        -c|--continue)
            [ $# -ge 2 ] || { echo "$1 needs a directory" >&2; exit 1; }
            ARGUMENTS+=("$1" "$(realpath -m "$2")")
            shift 2;;
        --continue=*)
            ARGUMENTS+=("--continue=$(realpath -m "${1#--continue=}")")
            shift;;
        --)
            ARGUMENTS+=("$@")
            break;;
        *)
            ARGUMENTS+=("$1")
            shift;;
    esac
done
# A failed run deletes its partial coverage, and nothing else.
if [ "$TEST_RUNNERS" = 1 ]; then
    julia --compiled-modules=strict --color=no deps/test.jl "${ARGUMENTS[@]}" \
        || (rm -rf src/*.cov src/*/*.cov test/*.cov && false)
    run_one_thread_tests
    write_coverage_files
    exit 0
fi
RUN_DIRECTORY="$PWD/.nested_tests/$(date +%Y-%m-%d.%H-%M-%S).$(hostname -s)"
# All the runners run on this machine, so their claims go to a new directory on its local disk, which takes their many
# file operations much faster than a network file system. Their compile traces go there too, unless the caller chose
# where with `METACELLS_TRACE_COMPILE`. The run deletes the directory once it passes. Each runner starts at its own
# fraction of each list of sibling tests.
CLAIMS_PARENT="/tmp/${USER:-$(id -un)}/nested_tests"
mkdir -p "$CLAIMS_PARENT"
RUN_NAME=$(basename "$RUN_DIRECTORY")
CLAIMS_DIRECTORY=$(mktemp -d "$CLAIMS_PARENT/$RUN_NAME-XXXXXX")
export METACELLS_TRACE_COMPILE=${METACELLS_TRACE_COMPILE:-$CLAIMS_DIRECTORY/trace}
RUNNER_PIDS=()
for ((RUNNER = 1; RUNNER <= TEST_RUNNERS; RUNNER++)); do
    SPREAD=$(awk "BEGIN { print ($RUNNER - 1) / $TEST_RUNNERS }")
    julia --compiled-modules=strict --color=no deps/test.jl -r "$RUN_DIRECTORY" --spread "$SPREAD" \
        --claims "$CLAIMS_DIRECTORY" "${ARGUMENTS[@]}" &
    RUNNER_PIDS+=($!)
done
DID_ANY_FAIL=""
for RUNNER_PID in "${RUNNER_PIDS[@]}"; do
    wait "$RUNNER_PID" || DID_ANY_FAIL=1
done
# If no runner created the run, nothing will ever use or delete its claims directory.
[ -d "$RUN_DIRECTORY" ] || rm -rf "$CLAIMS_DIRECTORY"
if [ -n "$DID_ANY_FAIL" ]; then
    rm -rf src/*.cov src/*/*.cov test/*.cov
    exit 1
fi
run_one_thread_tests
write_coverage_files
