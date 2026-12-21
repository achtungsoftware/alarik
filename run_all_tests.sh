#!/bin/bash

# Runs the Alarik test battery and prints a final scoreboard. The suites, by the name each is
# selected with:
#
#   unit         Swift unit tests          (swift test --no-parallel)
#   aws          AWS CLI S3 tests          (aws_cli_tests.sh)
#   rclone       rclone S3 tests           (rclone_tests.sh)
#   mc           MinIO client (mc) tests   (mc_tests.sh)
#   replication  Bucket replication tests  (replication_tests.sh - 2 real server instances)
#   cluster      Cluster tests             (cluster_tests.sh - 4 real instances, no external database)
#
# The S3 client suites (aws, rclone, mc) each run against a freshly built server that is started
# with a clean, temporary state directory, so runs are idempotent and never touch the repo's
# working state.
#
# Usage: ./run_all_tests.sh [--no-build] [suite ...]
#
#   No suite named means all of them. `./run_all_tests.sh cluster` runs only that one - this is
#   also how CI runs each suite as its own job (.github/workflows/swift.yml).
#
#   --no-build   Use the server binary that is already there instead of building it. For CI,
#                where one job builds the binary and the suite jobs download it: a `swift build`
#                in a fresh checkout would compile everything again. Locally, leave it off - a
#                stale binary tests yesterday's code.
#
#   ALARIK_TEST_LOG_DIR   Where the logs go (default: a new temporary directory).

set -u

ROOT="$(cd "$(dirname "$0")" && pwd)"
PACKAGE_DIR="$ROOT/alarik"
BINARY="$PACKAGE_DIR/.build/debug/Alarik"
LOG_DIR="${ALARIK_TEST_LOG_DIR:-$(mktemp -d)}"
SERVER_PID=""

ALL_SUITES="unit aws rclone mc replication cluster"

# ── Arguments ──────────────────────────────────────────────────────────────────
BUILD=1
SELECTED=""
for arg in "$@"; do
    case "$arg" in
        --no-build) BUILD=0 ;;
        unit | aws | rclone | mc | replication | cluster) SELECTED="$SELECTED $arg" ;;
        *)
            echo "ERROR: unknown argument '$arg'"
            echo "Usage: ./run_all_tests.sh [--no-build] [suite ...]   (suites: $ALL_SUITES)"
            exit 2
            ;;
    esac
done
[ -n "$SELECTED" ] || SELECTED="$ALL_SUITES"

wants() {
    case " $SELECTED " in
        *" $1 "*) return 0 ;;
        *) return 1 ;;
    esac
}

# Suite bookkeeping
SUITE_NAMES=()
SUITE_RESULTS=()
SUITE_DETAILS=()

record() {
    SUITE_NAMES+=("$1")
    SUITE_RESULTS+=("$2")
    SUITE_DETAILS+=("$3")
}

stop_server() {
    if [ -n "$SERVER_PID" ] && kill -0 "$SERVER_PID" 2>/dev/null; then
        kill "$SERVER_PID" 2>/dev/null
        wait "$SERVER_PID" 2>/dev/null
    fi
    SERVER_PID=""
}

cleanup() {
    stop_server
}
trap cleanup EXIT

# Starts the server with a fresh state dir; sets SERVER_PID. Returns non-zero
# if the server does not come up.
start_fresh_server() {
    stop_server
    local state_dir
    state_dir=$(mktemp -d)
    (cd "$state_dir" && JWT=test-secret-at-least-32-bytes-long! exec "$BINARY" serve --hostname 127.0.0.1 --port 8080) \
        > "$LOG_DIR/server-$1.log" 2>&1 &
    SERVER_PID=$!

    for _ in $(seq 1 20); do
        local code
        code=$(curl -s -o /dev/null -w "%{http_code}" http://localhost:8080/ 2>/dev/null)
        if [ "$code" != "000" ]; then
            return 0
        fi
        sleep 1
    done
    echo "ERROR: server did not come up (log: $LOG_DIR/server-$1.log)"
    return 1
}

# Counts a script suite's PASS:/FAIL: lines, prints the failures and records the result. A
# failure is printed with the indented lines under it: that is where the scripts put what they
# saw, and in CI this output is the first (often the only) thing anyone reads.
#   $1 = scoreboard name, $2 = log file, $3 = the script's exit status
report_script_suite() {
    local name=$1 log=$2 status=$3
    local result="PASS"
    [ "$status" -eq 0 ] || result="FAIL"
    local passes fails
    passes=$(grep -c "^PASS:" "$log")
    fails=$(grep -c "^FAIL:" "$log")
    echo "$result: $passes passed, $fails failed"
    if [ "$fails" -gt 0 ]; then
        awk '/^FAIL:/ { shown = 1; print "  " $0; next }
             shown && /^  / { print "  " $0; next }
             { shown = 0 }' "$log"
    elif [ "$result" == "FAIL" ]; then
        # Failed without reporting a single FAIL: line - it stopped before its tests ran.
        tail -20 "$log" | sed 's/^/  /'
    fi
    record "$name" "$result" "$passes passed, $fails failed"
}

# A suite that needs one server on :8080, started here with clean state.
#   $1 = suite id, $2 = scoreboard name, $3 = script
run_client_suite() {
    local id=$1 name=$2 script=$3
    echo "--- $name ---"
    if start_fresh_server "$id"; then
        (cd "$ROOT" && bash "$script") > "$LOG_DIR/$id-tests.log" 2>&1
        report_script_suite "$name" "$LOG_DIR/$id-tests.log" $?
    else
        record "$name" "FAIL" "server did not start"
    fi
    stop_server
    echo ""
}

# A suite that starts and stops its own server processes. Its node logs go under ours, so one
# directory holds everything worth keeping from a failed run.
#   $1 = suite id, $2 = scoreboard name, $3 = script
run_standalone_suite() {
    local id=$1 name=$2 script=$3
    echo "--- $name ---"
    (cd "$ROOT" && ALARIK_TEST_LOG_DIR="$LOG_DIR/$id" bash "$script") > "$LOG_DIR/$id-tests.log" 2>&1
    report_script_suite "$name" "$LOG_DIR/$id-tests.log" $?
    echo ""
}

mkdir -p "$LOG_DIR"

echo "==============================================="
echo " Alarik test battery"
echo " Suites:$(echo " $SELECTED" | tr -s ' ')"
echo " Logs:   $LOG_DIR"
echo "==============================================="
echo ""

# ── Preflight ──────────────────────────────────────────────────────────────────
# Only what the selected suites actually use.
MISSING=""
need() { command -v "$1" >/dev/null || MISSING="$MISSING $1"; }
if [ "$BUILD" -eq 1 ] || wants unit; then need swift; fi
if wants aws || wants replication || wants cluster; then need aws; need jq; fi
if wants rclone; then need rclone; fi
if wants mc; then need mc; need jq; fi
if [ -n "$MISSING" ]; then
    echo "ERROR: missing required tools:$MISSING"
    exit 1
fi

if wants aws || wants rclone || wants mc; then
    if lsof -iTCP:8080 -sTCP:LISTEN >/dev/null 2>&1; then
        echo "ERROR: something is already listening on port 8080 - stop it first."
        exit 1
    fi
fi

# ── Build ──────────────────────────────────────────────────────────────────────
if [ "$BUILD" -eq 1 ]; then
    # The test bundle is only worth compiling when the unit suite will run it.
    BUILD_COMMAND="swift build"
    wants unit && BUILD_COMMAND="swift build --build-tests"
    echo "--- Building ($BUILD_COMMAND) ---"
    if (cd "$PACKAGE_DIR" && $BUILD_COMMAND) > "$LOG_DIR/build.log" 2>&1; then
        echo "Build OK"
        record "Build" "PASS" ""
    else
        echo "BUILD FAILED - see $LOG_DIR/build.log"
        tail -20 "$LOG_DIR/build.log"
        # Nothing else can run without a build
        echo ""
        echo "=== Scoreboard ==="
        echo "Build: FAIL"
        exit 1
    fi
    echo ""
elif [ ! -x "$BINARY" ] && { wants aws || wants rclone || wants mc || wants replication || wants cluster; }; then
    echo "ERROR: --no-build was given, but there is no server binary at $BINARY"
    exit 1
fi

# ── Swift unit tests ───────────────────────────────────────────────────────────
if wants unit; then
    echo "--- Swift unit tests (swift test --no-parallel) ---"
    if (cd "$PACKAGE_DIR" && swift test --no-parallel) > "$LOG_DIR/swift-tests.log" 2>&1; then
        SWIFT_SUMMARY=$(grep -Eo "Test run with [0-9]+ tests in [0-9]+ suites passed" "$LOG_DIR/swift-tests.log" | tail -1)
        echo "OK: ${SWIFT_SUMMARY:-passed}"
        record "Swift unit tests" "PASS" "${SWIFT_SUMMARY:-}"
    else
        echo "FAILED - see $LOG_DIR/swift-tests.log"
        grep -E "failed" "$LOG_DIR/swift-tests.log" | tail -10
        record "Swift unit tests" "FAIL" "see swift-tests.log"
    fi
    echo ""
fi

# ── S3 client suites, one fresh server each ────────────────────────────────────
wants aws && run_client_suite "aws" "AWS CLI S3 tests" aws_cli_tests.sh
wants rclone && run_client_suite "rclone" "rclone S3 tests" rclone_tests.sh
wants mc && run_client_suite "mc" "MinIO client (mc) tests" mc_tests.sh

# ── Suites that run their own instances ────────────────────────────────────────
# Bucket replication: a real source + target instance, on ports 8081/8082.
wants replication && run_standalone_suite "replication" "Bucket replication tests" replication_tests.sh
# Cluster: 4 instances on 8091+. No external database - metadata is placed through the same
# erasure-coded engine as regular object data.
wants cluster && run_standalone_suite "cluster" "Cluster tests" cluster_tests.sh

# ── Scoreboard ─────────────────────────────────────────────────────────────────
echo "==============================================="
echo " Scoreboard"
echo "==============================================="
OVERALL=0
for i in "${!SUITE_NAMES[@]}"; do
    name="${SUITE_NAMES[$i]}"
    result="${SUITE_RESULTS[$i]}"
    details="${SUITE_DETAILS[$i]}"
    if [ "$result" == "PASS" ]; then
        printf " ✅ %-24s %s\n" "$name" "$details"
    else
        printf " ❌ %-24s %s\n" "$name" "$details"
        OVERALL=1
    fi
done
echo "==============================================="
if [ "$OVERALL" -eq 0 ]; then
    echo " All suites passed."
else
    echo " Some suites FAILED - logs in $LOG_DIR"
fi
exit $OVERALL
