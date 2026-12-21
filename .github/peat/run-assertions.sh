#!/usr/bin/env bash
# CI: run the tests of assertion-tests.txt on Postgres 19 built with --enable-cassert (the
# Makefile's BUILD_TYPE=debug), beside the release build of Neon's Rust programs. The suite's
# release job compiles Postgres's assertions out, so a failed Assert() never shows there.
# Expects pg_install/v19 to be that build with Neon's extensions in it, target/release to hold
# the Rust programs, Python deps installed with ./scripts/pysync, and TEST_OUTPUT set.
# Fails if a test fails twice (as run-shard.sh: one rerun, every rerun reported), and fails if
# any log under TEST_OUTPUT holds a Postgres assertion failure (`TRAP:`) that
# assertion-allowed.txt does not allow, even when every test passed: a test can pass while a
# process it started aborted and was started again (the walredo process is restarted by the
# pageserver; a standby's startup process by its postmaster).
# Usage: run-assertions.sh <junit.xml>
set -euo pipefail
junit=$1
pg=19
# BUILD_TYPE=debug is what Postgres is built as: the suite's skips and timeouts for a debug
# build (utils.skip_in_debug_build) apply. NEON_BIN names the Rust programs, a release build.
export BUILD_TYPE=debug DEFAULT_PG_VERSION=$pg
export POSTGRES_DISTRIB_DIR=$PWD/pg_install NEON_BIN=$PWD/target/release
export LD_LIBRARY_PATH=$POSTGRES_DISTRIB_DIR/v$pg/lib
export USE_LFC=true PAGESERVER_VIRTUAL_FILE_IO_ENGINE=tokio-epoll-uring
export PYTHON_KEYRING_BACKEND=keyring.backends.null.Keyring
# compute_ctl raises its core-dump limit to unlimited at start and exits if it cannot.
if [ "$(ulimit -Hc)" != unlimited ]; then sudo prlimit --pid $$ --core=unlimited:unlimited; fi
ulimit -c unlimited
# The build must be what this job says it is: an assertion build of 19 reports it.
"$POSTGRES_DISTRIB_DIR/v$pg/bin/pg_config" --configure | grep -q -- '--enable-cassert' \
  || { echo "::error::pg_install/v$pg was not built with --enable-cassert"; exit 1; }
mapfile -t files < <(grep -vE '^\s*(#|$)' "$(dirname "$0")/assertion-tests.txt")
[ "${#files[@]}" -gt 0 ] || { echo "::error::assertion-tests.txt lists no test"; exit 1; }
export PEAT_RERUNS=${PEAT_RERUNS:-${RUNNER_TEMP:-/tmp}/reruns.jsonl}
export PYTHONPATH=$PWD/.github/peat${PYTHONPATH:+:$PYTHONPATH}
export PEAT_RERUN_LOGS=${PEAT_RERUN_LOGS:-${RUNNER_TEMP:-/tmp}/rerun-first-attempts}
status=0
./scripts/pytest --junitxml="$junit" --tb=short -rA -n4 --dist=loadgroup \
  -p peat_reruns --reruns 1 --session-timeout=10800 "${files[@]}" || status=$?
# TRAP is what Postgres's ExceptionalCondition prints for a failed Assert(): in a backend, in
# a standby's startup process or in the walredo process it goes to a log of the pageserver or
# the compute. The first attempt of a rerun test has its logs kept apart (PEAT_RERUN_LOGS), so
# look there too. find_traps.py skips what assertion-allowed.txt allows, with its reason.
if ! python3 -I "$(dirname "$0")/find_traps.py" "$(dirname "$0")/assertion-allowed.txt" \
    "${TEST_OUTPUT:?}" "$PEAT_RERUN_LOGS" > "${RUNNER_TEMP:-/tmp}/traps.txt"; then
  echo "::error::A Postgres assertion failed (see below), whatever the tests said"
  cat "${RUNNER_TEMP:-/tmp}/traps.txt"
  status=1
fi
exit "$status"
