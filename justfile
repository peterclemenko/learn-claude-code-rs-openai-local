# Default task: list recipes
default:
    @just --list

# Toolchain setup / override check
setup:
    rustup show

# Build all workspace packages
build:
    nix develop --command cargo build --workspace

# Run the application
run:
    nix develop --command bash -c 'cargo build --workspace && exec env SSL_CERT_FILE="$SSL_CERT_FILE" SYSTEM_CERT_FILE="$SYSTEM_CERT_FILE" SSL_CERT_DIR="$SSL_CERT_DIR" APPLE_AI_LOCAL_TOKEN="${APPLE_AI_LOCAL_TOKEN:-local-ai}" ./target/debug/learn-claude-code-rs-openai-local'

# Run the full workspace test suite
test:
    RUST_TEST_THREADS=1 nix develop --command cargo test --workspace -- --nocapture

# Run tests with all features enabled
test-all: test-proptest test-otel
    RUST_TEST_THREADS=1 OTEL_SDK_DISABLED="${OTEL_SDK_DISABLED:-true}" nix develop --command cargo test --workspace --all-features -- --nocapture

# Run pure-Rust property-based boundary tests offline
test-proptest:
    PROPTEST_CASES="${PROPTEST_CASES:-256}" nix develop --command cargo test --offline --test proptest_boundaries

# Run minimal embedded/mobile feature tests and sample app
test-embedded:
    nix develop --command cargo test -p learn-claude-code-rs-openai-local --no-default-features --lib -- --test-threads=1
    nix develop --command cargo run -p learn-claude-code-rs-openai-local --example embedded_app --no-default-features

# Run clippy checks across all packages and targets
lint:
    nix develop --command cargo clippy --workspace --all-targets --all-features -- -D warnings

# Format all Rust crates in the workspace
fmt:
    nix develop --command cargo fmt --all

# Check formatting without modifying files
fmt-check:
    nix develop --command cargo fmt --all -- --check

# Check compilation across the workspace
check:
    nix develop --command cargo check --workspace

# Verify TOON serialization and token-efficiency functionality
test-toon:
    nix develop --command cargo test --workspace toon

# Verify OpenTelemetry instrumentation
test-otel:
    #!/usr/bin/env bash
    set -Eeuo pipefail
    if [ -z "${IN_NIX_SHELL:-}" ]; then
      exec nix develop --command just test-otel
    fi
    RUST_TEST_THREADS=1 cargo test --offline --workspace otel -- --nocapture

# Start the Nix-managed OTel collector, Tempo, Loki, Prometheus, Vector, and Grafana via process-compose
otel-up:
    #!/usr/bin/env bash
    set -Eeuo pipefail
    if [ -z "${IN_NIX_SHELL:-}" ]; then
      exec nix develop --command just otel-up
    fi
    run_root="${OTEL_RUN_ROOT:-.otel-runs}"
    run_id="${OTEL_RUN_ID:-$(date -u +%Y%m%dT%H%M%SZ)}"
    run_dir="$run_root/$run_id"
    for port in 3000 3200 4317 4318 4319 4320 9090 8091; do
      if ss -ltn "sport = :$port" 2>/dev/null | grep -q LISTEN; then
        echo "error: port 127.0.0.1:$port is already in use; run \`just otel-down\` first" >&2
        ss -ltnp "sport = :$port" 2>/dev/null >&2 || true
        exit 1
      fi
    done
    mkdir -p "$run_dir"
    ln -sfn "$run_id" "$run_root/latest"
    export OTEL_RUN_DIR="$(cd "$run_dir" && pwd)"
    echo "Starting OTel observability stack (OTEL_RUN_DIR=$OTEL_RUN_DIR)..."
    setsid process-compose -f ops/otel/process-compose.yaml --tui=false -p 8091 up > "$OTEL_RUN_DIR/process-compose.log" 2>&1 < /dev/null &
    pc_pid=$!
    echo "$pc_pid" > "$run_root/.process-compose.pid"
    for _ in $(seq 1 120); do
      if ! kill -0 "$pc_pid" 2>/dev/null; then
        echo "error: process-compose exited early; log follows:" >&2
        cat "$OTEL_RUN_DIR/process-compose.log" >&2 || true
        exit 1
      fi
      if grep -Eq "FTL|exited with exit status" "$OTEL_RUN_DIR/process-compose.log" 2>/dev/null; then
        echo "error: child process failed during startup; process-compose.log follows:" >&2
        cat "$OTEL_RUN_DIR/process-compose.log" >&2 || true
        exit 1
      fi
      if ss -ltn "sport = :4317" 2>/dev/null | grep -q LISTEN \
        && ss -ltn "sport = :4319" 2>/dev/null | grep -q LISTEN \
        && curl -fsS --max-time 1 http://127.0.0.1:3200/ready >/dev/null 2>&1 \
        && curl -fsS --max-time 1 http://127.0.0.1:3100/ready >/dev/null 2>&1 \
        && curl -fsS --max-time 1 http://127.0.0.1:9090/-/ready >/dev/null 2>&1 \
        && curl -fsS --max-time 1 http://127.0.0.1:3000/api/health >/dev/null 2>&1; then
        echo "OTel collector ready: 127.0.0.1:4317 (gRPC), 127.0.0.1:4318 (HTTP)"
        echo "Grafana dashboard ready: http://127.0.0.1:3000/d/agent-harness-debug"
        exit 0
      fi
      sleep 0.5
    done
    echo "error: OTel stack did not become ready; check $OTEL_RUN_DIR/process-compose.log" >&2
    cat "$OTEL_RUN_DIR/process-compose.log" >&2 || true
    exit 1

# Stop the Nix-managed OTel collector and observability stack
otel-down:
    #!/usr/bin/env bash
    set -Eeuo pipefail
    if [ -z "${IN_NIX_SHELL:-}" ]; then
      exec nix develop --command just otel-down
    fi
    run_root="${OTEL_RUN_ROOT:-.otel-runs}"
    if ss -ltn "sport = :8091" 2>/dev/null | grep -q LISTEN; then
      timeout 10s process-compose -p 8091 down >/dev/null 2>&1 || true
    fi
    if [ -f "$run_root/.process-compose.pid" ]; then
      pid=$(cat "$run_root/.process-compose.pid")
      kill -TERM "$pid" 2>/dev/null || true
      sleep 0.5
      kill -0 "$pid" 2>/dev/null && kill -KILL "$pid" 2>/dev/null || true
      rm -f "$run_root/.process-compose.pid"
    fi
    for pidfile in "$run_root"/manual/pids/*.pid; do
      [ -e "$pidfile" ] || continue
      pid="$(cat "$pidfile")"
      kill -TERM "$pid" 2>/dev/null || true
    done
    for bin in otelcol-contrib vector tempo loki prometheus grafana; do
      pkill -TERM -x "$bin" 2>/dev/null || true
    done
    for pat in "[o]ps/otel/tempo.yaml" "[o]ps/otel/loki.yaml" "[o]ps/otel/prometheus.yaml" "[o]ps/otel/vector.yaml" "[c]onfig/otel-test.yaml" "[o]ps/otel/grafana/provisioning"; do
      pkill -TERM -f "$pat" 2>/dev/null || true
    done
    sleep 1
    for pidfile in "$run_root"/manual/pids/*.pid; do
      [ -e "$pidfile" ] || continue
      pid="$(cat "$pidfile")"
      kill -0 "$pid" 2>/dev/null && kill -KILL "$pid" 2>/dev/null || true
    done
    rm -f "$run_root"/manual/pids/*.pid
    for bin in otelcol-contrib vector tempo loki prometheus grafana; do
      pkill -KILL -x "$bin" 2>/dev/null || true
    done
    for pat in "[o]ps/otel/tempo.yaml" "[o]ps/otel/loki.yaml" "[o]ps/otel/prometheus.yaml" "[o]ps/otel/vector.yaml" "[c]onfig/otel-test.yaml" "[o]ps/otel/grafana/provisioning"; do
      pkill -KILL -f "$pat" 2>/dev/null || true
    done
    for port in 3000 3200 4317 4318 4319 4320 9090 8091; do
      released=false
      for _ in $(seq 1 20); do
        if ! ss -ltn "sport = :$port" 2>/dev/null | grep -q LISTEN; then
          released=true
          break
        fi
        sleep 0.15
      done
      if [ "$released" != true ]; then
        echo "error: port 127.0.0.1:$port is still bound after otel-down" >&2
        ss -ltnp "sport = :$port" 2>/dev/null >&2 || true
        exit 1
      fi
    done
    echo "Stopped OTel observability stack."

# Tail exported OTel trace spans from the latest run using jq
otel-tail:
    #!/usr/bin/env bash
    set -Eeuo pipefail
    if [ -z "${IN_NIX_SHELL:-}" ]; then
      exec nix develop --command just otel-tail
    fi
    run_root="${OTEL_RUN_ROOT:-.otel-runs}"
    traces="$run_root/latest/traces.jsonl"
    if [ ! -f "$traces" ]; then
      echo "Waiting for $traces..."
      until [ -f "$traces" ]; do sleep 0.5; done
    fi
    tail -n +1 -f "$traces" | jq -c '.resourceSpans[].scopeSpans[].spans[]? | {name, traceId, spanId, attributes: [.attributes[]? | {(.key): (.value.stringValue // .value.intValue // .value.boolValue)}]}'

# Summarize exported OTel traces, metrics, and logs from the latest run
otel-summary run_dir=".otel-runs/latest":
    #!/usr/bin/env bash
    set -Eeuo pipefail
    if [ -z "${IN_NIX_SHELL:-}" ]; then
      exec nix develop --command just otel-summary "{{run_dir}}"
    fi
    dir="{{run_dir}}"
    for kind in traces metrics logs; do
      f="$dir/$kind.jsonl"
      if [ -f "$f" ]; then
        echo "=== $f ($(wc -l < "$f") batches) ==="
      else
        echo "=== $f (missing) ==="
      fi
    done
    if [ -f "$dir/traces.jsonl" ] && [ -s "$dir/traces.jsonl" ]; then
      echo "--- Span counts ---"
      jq -c '[.resourceSpans[]?.scopeSpans[]?.spans[]?.name] | group_by(.) | map({span: .[0], count: length}) | .[]' "$dir/traces.jsonl"
      echo "--- Key attributes (graph / shell / inference / benchmark) ---"
      jq -c '
        [ .resourceSpans[]?.scopeSpans[]?.spans[]?
          | {
              name,
              attrs: (
                [ .attributes[]?
                  | select(.key == "graph.run_id" or .key == "transport.outcome" or .key == "shell.kind" or .key == "inference.profile" or .key == "benchmark.suite" or .key == "benchmark.outcome")
                  | { (.key): (.value.stringValue // .value.intValue // .value.boolValue) }
                ] | add // {}
              )
            }
          | select((.attrs | length) > 0)
        ] | .[]
      ' "$dir/traces.jsonl"
    fi
    if [ -f "$dir/metrics.jsonl" ] && [ -s "$dir/metrics.jsonl" ]; then
      echo "--- Metric names ---"
      jq -c '[.resourceMetrics[]?.scopeMetrics[]?.metrics[]?.name] | group_by(.) | map({metric: .[0], count: length}) | .[]' "$dir/metrics.jsonl"
    fi
    if [ -f "$dir/logs.jsonl" ] && [ -s "$dir/logs.jsonl" ]; then
      echo "--- Log severities ---"
      jq -c '[.resourceLogs[]?.scopeLogs[]?.logRecords[]?.severityText // "UNSET"] | group_by(.) | map({severity: .[0], count: length}) | .[]' "$dir/logs.jsonl"
    fi

# Open or print the local Grafana Agent Harness Debug dashboard URL
otel-dash:
    #!/usr/bin/env bash
    set -Eeuo pipefail
    url="http://127.0.0.1:3000/d/agent-harness-debug"
    echo "Grafana Agent Harness Debug: $url"
    if command -v xdg-open >/dev/null 2>&1 && [ -n "${DISPLAY:-}${WAYLAND_DISPLAY:-}" ]; then
      xdg-open "$url" >/dev/null 2>&1 &
    fi

# Launch OTel Desktop Viewer (or SSH port-forward to a lab Grafana stack when OTEL_LAB_SSH_HOST is set)
otel-viewer:
    #!/usr/bin/env bash
    set -Eeuo pipefail
    if [ -n "${OTEL_LAB_SSH_HOST:-}" ]; then
      local_port="${OTEL_LAB_LOCAL_PORT:-3000}"
      remote_port="${OTEL_LAB_GRAFANA_PORT:-3000}"
      echo "Forwarding http://127.0.0.1:${local_port} -> ${OTEL_LAB_SSH_HOST}:127.0.0.1:${remote_port}..."
      exec ssh -N -L "${local_port}:127.0.0.1:${remote_port}" "${OTEL_LAB_SSH_HOST}"
    fi
    exec nix develop --command otel-desktop-viewer

# Run #[ignore] collector-backed OTel E2E integration tests against an ephemeral collector
test-otel-e2e:
    #!/usr/bin/env bash
    set -Eeuo pipefail
    if [ -z "${IN_NIX_SHELL:-}" ]; then
      exec nix develop --command just test-otel-e2e
    fi
    if ss -ltn "sport = :4317" 2>/dev/null | grep -q LISTEN; then
      echo "error: port 127.0.0.1:4317 is already in use; run \`just otel-down\` before \`just test-otel-e2e\`" >&2
      ss -ltnp "sport = :4317" 2>/dev/null >&2 || true
      exit 1
    fi
    run_root="${OTEL_RUN_ROOT:-.otel-runs}"
    run_id="e2e-$(date -u +%Y%m%dT%H%M%SZ)-$$"
    run_dir="$(pwd)/$run_root/$run_id"
    mkdir -p "$run_dir"
    export OTEL_RUN_DIR="$run_dir"
    export OTEL_EXPORTER_OTLP_ENDPOINT="http://127.0.0.1:4317"
    export OTEL_SDK_DISABLED="false"
    col_args=(--config config/otel-e2e.yaml)
    if [ -n "${OTEL_LAB_ENDPOINT:-}" ]; then
      col_args+=(--config config/otel-lab.yaml)
    fi
    setsid otelcol-contrib "${col_args[@]}" > "$run_dir/collector-stdout.log" 2> "$run_dir/collector-stderr.log" < /dev/null &
    col_pid=$!
    cleanup() {
      if [ -n "${col_pid:-}" ]; then
        kill -TERM "$col_pid" 2>/dev/null || true
        for _ in $(seq 1 20); do
          kill -0 "$col_pid" 2>/dev/null || break
          sleep 0.1
        done
        kill -0 "$col_pid" 2>/dev/null && kill -KILL "$col_pid" 2>/dev/null || true
        wait "$col_pid" 2>/dev/null || true
      fi
    }
    trap cleanup EXIT INT TERM
    ready=false
    for _ in $(seq 1 80); do
      if ! kill -0 "$col_pid" 2>/dev/null; then
        echo "error: ephemeral otelcol-contrib exited early" >&2
        cat "$run_dir/collector-stderr.log" >&2 || true
        exit 1
      fi
      if ss -ltn "sport = :4317" 2>/dev/null | grep -q LISTEN; then
        ready=true
        break
      fi
      sleep 0.25
    done
    if [ "$ready" != true ]; then
      echo "error: ephemeral otelcol-contrib did not become ready" >&2
      cat "$run_dir/collector-stderr.log" >&2 || true
      exit 1
    fi
    cargo test --workspace --no-run
    if ! timeout --signal=TERM --kill-after=5s "${OTEL_E2E_TIMEOUT:-120s}" env RUST_TEST_THREADS=1 cargo test --workspace -- --ignored otel --nocapture; then
      echo "error: test-otel-e2e failed; collector-stderr.log follows:" >&2
      cat "$run_dir/collector-stderr.log" >&2 || true
      exit 1
    fi

# Run offline s21 evaluation suites and test harness
eval-test:
    RUST_TEST_THREADS=1 nix develop --command cargo test --offline --workspace eval:: -- --nocapture

# Run live-endpoint s21 evaluation suites (ignored in offline runs)
eval-live:
    RUST_TEST_THREADS=1 nix develop --command cargo test --workspace eval:: -- --ignored --nocapture

# Verify pre-temporal graph, transport, s20 shell, Grafeo, and 8192-token phone-budget seams offline
verify-pre-temporal:
    RUST_TEST_THREADS=1 nix develop --command cargo test --offline --test pre_temporal_verification -- --nocapture
    RUST_TEST_THREADS=1 nix develop --command cargo test --offline --workspace graph:: -- --nocapture
    RUST_TEST_THREADS=1 nix develop --command cargo test --offline --workspace inference::tests -- --nocapture
    RUST_TEST_THREADS=1 nix develop --command cargo test --offline --workspace tools::s20_tests -- --nocapture
    RUST_TEST_THREADS=1 nix develop --command cargo test --offline --workspace tools::shell_ -- --nocapture
    just test-otel

# Run broker-free agent-team tests (naive, mock A2A, config, hooks, permissions, and bounded TOON).
test-teams:
    RUST_TEST_THREADS=1 nix develop --command cargo test --workspace teams::tests -- --nocapture
    RUST_TEST_THREADS=1 nix develop --command cargo test --workspace permission::tests -- --nocapture
    RUST_TEST_THREADS=1 nix develop --command cargo test --workspace hooks::dispatcher::otel_hook_tests -- --nocapture

# Run MQTT/NATS integration tests against temporary local brokers.
test-teams-brokers:
    #!/usr/bin/env bash
    set -Eeuo pipefail
    nix develop --command bash -Eeuo pipefail -c '
      if ! command -v mosquitto >/dev/null 2>&1; then
        echo "error: mosquitto is required; run this recipe inside the Nix devShell" >&2
        exit 127
      fi
      if ! command -v nats-server >/dev/null 2>&1; then
        echo "error: nats-server is required; run this recipe inside the Nix devShell" >&2
        exit 127
      fi
      if [ "${S15_TEST_TRANSPORT_VERBOSE:-0}" = "1" ]; then
        if ! command -v mosquitto_sub >/dev/null 2>&1; then
          echo "error: mosquitto_sub is required for verbose broker tests" >&2
          exit 127
        fi
        if ! command -v nats >/dev/null 2>&1; then
          echo "error: nats CLI is required for verbose broker tests" >&2
          exit 127
        fi
      fi

      temp_dir=$(mktemp -d)
      mqtt_port=$((20000 + ($$ % 20000)))
      nats_port=$((mqtt_port + 1))
      mqtt_pid=
      nats_pid=
      mqtt_sub_pid=
      nats_sub_pid=
      nats_log_pid=
      cleanup() {
        status=$?
        trap - EXIT INT TERM
        if [ -n "$nats_log_pid" ]; then
          kill "$nats_log_pid" 2>/dev/null || true
          wait "$nats_log_pid" 2>/dev/null || true
        fi
        if [ -n "$nats_sub_pid" ]; then
          kill "$nats_sub_pid" 2>/dev/null || true
          wait "$nats_sub_pid" 2>/dev/null || true
        fi
        if [ -n "$mqtt_sub_pid" ]; then
          kill "$mqtt_sub_pid" 2>/dev/null || true
          wait "$mqtt_sub_pid" 2>/dev/null || true
        fi
        if [ -n "$nats_pid" ]; then
          kill "$nats_pid" 2>/dev/null || true
          wait "$nats_pid" 2>/dev/null || true
        fi
        if [ -n "$mqtt_pid" ]; then
          kill "$mqtt_pid" 2>/dev/null || true
          wait "$mqtt_pid" 2>/dev/null || true
        fi
        rm -rf "$temp_dir"
        exit "$status"
      }
      trap cleanup EXIT
      trap "exit 130" INT
      trap "exit 143" TERM

      printf "listener %s 127.0.0.1\\nallow_anonymous true\\npersistence false\\n" "$mqtt_port" > "$temp_dir/mosquitto.conf"
      mkdir "$temp_dir/nats"
      mosquitto -c "$temp_dir/mosquitto.conf" > "$temp_dir/mosquitto.log" 2>&1 &
      mqtt_pid=$!
      nats-server -js --addr 127.0.0.1 --port "$nats_port" --store_dir "$temp_dir/nats" > "$temp_dir/nats.log" 2>&1 &
      nats_pid=$!

      ready=false
      for attempt in $(seq 1 50); do
        if (echo > "/dev/tcp/127.0.0.1/$mqtt_port") 2>/dev/null && (echo > "/dev/tcp/127.0.0.1/$nats_port") 2>/dev/null; then
          ready=true
          break
        fi
        sleep 0.1
      done
      if [ "$ready" != true ]; then
        echo "error: local MQTT/NATS brokers did not become ready" >&2
        cat "$temp_dir/mosquitto.log" "$temp_dir/nats.log" >&2
        exit 1
      fi

      export S15_MQTT_BROKER_URL="mqtt://127.0.0.1:$mqtt_port"
      export S15_NATS_SERVER_URL="nats://127.0.0.1:$nats_port"
      if [ "${S15_TEST_TRANSPORT_VERBOSE:-0}" = "1" ]; then
        echo "[SUB MQTT] Watching s15/#; incoming topic and payload follow."
        mosquitto_sub -h 127.0.0.1 -p "$mqtt_port" -t "s15/#" -v &
        mqtt_sub_pid=$!
        echo "[SUB NATS] Watching s15.>; incoming subject and payload follow."
        nats sub -s "$S15_NATS_SERVER_URL" "s15.>" > "$temp_dir/nats-subscriber.log" 2>&1 &
        nats_sub_pid=$!
        nats_ready=false
        for attempt in $(seq 1 50); do
          if grep -Fq "Subscribing on s15.>" "$temp_dir/nats-subscriber.log"; then
            nats_ready=true
            break
          fi
          if ! kill -0 "$nats_sub_pid" 2>/dev/null; then
            cat "$temp_dir/nats-subscriber.log" >&2
            echo "error: NATS CLI subscriber exited before becoming ready" >&2
            exit 1
          fi
          sleep 0.1
        done
        if [ "$nats_ready" != true ]; then
          cat "$temp_dir/nats-subscriber.log" >&2
          echo "error: NATS CLI subscriber did not become ready" >&2
          exit 1
        fi
        tail -n +1 -f "$temp_dir/nats-subscriber.log" &
        nats_log_pid=$!
      fi
      echo "[PUB MQTT] Running Rust MQTT publish and bridge integration tests."
      RUST_TEST_THREADS=1 cargo test --workspace teams::tests::mqtt_broker_integration -- --ignored --nocapture
      echo "[PUB NATS] Running Rust NATS publish and bridge integration tests."
      RUST_TEST_THREADS=1 cargo test --workspace teams::tests::nats_broker_integration -- --ignored --nocapture
      RUST_TEST_THREADS=1 cargo test --workspace teams::worktree_bridge::tests::mqtt_broker_integration -- --ignored --nocapture
      RUST_TEST_THREADS=1 cargo test --workspace teams::worktree_bridge::tests::nats_broker_integration -- --ignored --nocapture
    '

# Run broker integration tests with live MQTT/NATS subscriber output on the CLI.
test-teams-brokers-verbose:
    S15_TEST_TRANSPORT_VERBOSE=1 just test-teams-brokers

# Run OpenTelemetry tests for the agent-team, hook, and permission subsystems.
test-teams-otel:
    RUST_TEST_THREADS=1 nix develop --command cargo test --workspace teams::tests::otel -- --nocapture
    RUST_TEST_THREADS=1 nix develop --command cargo test --workspace hooks::dispatcher::otel_hook_tests::otel -- --nocapture
    RUST_TEST_THREADS=1 nix develop --command cargo test --workspace permission::tests::otel -- --nocapture

# Run optional local-inference integration tests
test-local:
    nix develop --command cargo test --workspace --features local-integration -- --ignored

# Complete local CI verification
ci: fmt-check lint test

test-otel-fullstack-reset:
    #!/usr/bin/env bash
    set -Eeuo pipefail
    if [ -z "${IN_NIX_SHELL:-}" ]; then
      exec nix develop --command just test-otel-fullstack-reset
    fi
    run_root="${OTEL_RUN_ROOT:-.otel-runs}"
    export OTEL_RUN_DIR="$(pwd)/$run_root/manual"

    # 1. Tear down any prior process-compose or manual stack and orphaned OTel binaries
    if ss -ltn "sport = :8091" 2>/dev/null | grep -q LISTEN; then
      timeout 10s process-compose -p 8091 down >/dev/null 2>&1 || true
    fi
    if [ -f "$run_root/.process-compose.pid" ]; then
      pc_pid="$(cat "$run_root/.process-compose.pid")"
      kill -TERM "$pc_pid" 2>/dev/null || true
      sleep 0.3
      kill -0 "$pc_pid" 2>/dev/null && kill -KILL "$pc_pid" 2>/dev/null || true
      rm -f "$run_root/.process-compose.pid"
    fi

    for pidfile in "$OTEL_RUN_DIR"/pids/*.pid; do
      [ -e "$pidfile" ] || continue
      pid="$(cat "$pidfile")"
      kill -TERM "$pid" 2>/dev/null || true
    done
    for bin in tempo loki prometheus vector otelcol-contrib grafana; do
      pkill -TERM -x "$bin" 2>/dev/null || true
    done
    for pat in "[o]ps/otel/tempo.yaml" "[o]ps/otel/loki.yaml" "[o]ps/otel/prometheus.yaml" "[o]ps/otel/vector.yaml" "[c]onfig/otel-test.yaml" "[o]ps/otel/grafana/provisioning"; do
      pkill -TERM -f "$pat" 2>/dev/null || true
    done
    sleep 1
    for pidfile in "$OTEL_RUN_DIR"/pids/*.pid; do
      [ -e "$pidfile" ] || continue
      pid="$(cat "$pidfile")"
      kill -0 "$pid" 2>/dev/null && kill -KILL "$pid" 2>/dev/null || true
    done
    for bin in tempo loki prometheus vector otelcol-contrib grafana; do
      pkill -KILL -x "$bin" 2>/dev/null || true
    done
    for pat in "[o]ps/otel/tempo.yaml" "[o]ps/otel/loki.yaml" "[o]ps/otel/prometheus.yaml" "[o]ps/otel/vector.yaml" "[c]onfig/otel-test.yaml" "[o]ps/otel/grafana/provisioning"; do
      pkill -KILL -f "$pat" 2>/dev/null || true
    done
    rm -f "$OTEL_RUN_DIR"/pids/*.pid

    # 2. Reset run state cleanly
    rm -rf "$OTEL_RUN_DIR" "$run_root/.grafana-data"
    mkdir -p "$OTEL_RUN_DIR"/{tempo/wal,tempo/blocks,tempo/live-store/shutdown-marker,tempo/live-store/traces,tempo/block-builder/traces,tempo/backend-scheduler,tempo/generator/wal,tempo/generator/traces,loki/chunks,loki/rules,prometheus,vector,grafana/logs,grafana/plugins,pids}
    mkdir -p "$run_root/.grafana-data"

    start_bg() {
      local name="$1"
      shift
      setsid "$@" > "$OTEL_RUN_DIR/${name}.log" 2>&1 < /dev/null &
      echo $! > "$OTEL_RUN_DIR/pids/${name}.pid"
    }

    unset OTEL_EXPORTER_OTLP_ENDPOINT
    export OTEL_SDK_DISABLED=true

    # 3. Start all 6 services detached
    start_bg tempo           tempo -config.file=ops/otel/tempo.yaml -config.expand-env=true
    start_bg loki            loki -config.file=ops/otel/loki.yaml -config.expand-env=true
    start_bg prometheus      prometheus --config.file=ops/otel/prometheus.yaml --storage.tsdb.path="$OTEL_RUN_DIR/prometheus" --web.listen-address=127.0.0.1:9090 --web.enable-otlp-receiver --web.enable-remote-write-receiver
    start_bg vector          vector --config-yaml ops/otel/vector.yaml
    start_bg otelcol-contrib otelcol-contrib --config config/otel-test.yaml

    grafana_home="$(dirname "$(dirname "$(command -v grafana)")")/share/grafana"
    export OTEL_GRAFANA_DASHBOARDS_DIR="$(pwd)/ops/otel/grafana/dashboards"
    export GF_PATHS_DATA="$(pwd)/$run_root/.grafana-data"
    export GF_PATHS_LOGS="$OTEL_RUN_DIR/grafana/logs"
    export GF_PATHS_PLUGINS="$OTEL_RUN_DIR/grafana/plugins"
    export GF_PATHS_PROVISIONING="$(pwd)/ops/otel/grafana/provisioning"
    export GF_DATABASE_WAL="true"
    export GF_SERVER_HTTP_ADDR="127.0.0.1" GF_SERVER_HTTP_PORT="3000"
    export GF_AUTH_ANONYMOUS_ENABLED="true" GF_AUTH_ANONYMOUS_ORG_ROLE="Admin" GF_AUTH_DISABLE_LOGIN_FORM="true"

    start_bg grafana grafana server --homepath "$grafana_home"

    # 4. Verify every service stayed alive
    sleep 2
    for pidfile in "$OTEL_RUN_DIR"/pids/*.pid; do
      name="$(basename "$pidfile" .pid)"
      pid="$(cat "$pidfile")"
      if ! kill -0 "$pid" 2>/dev/null; then
        echo "error: $name (pid $pid) exited; last 30 lines of $OTEL_RUN_DIR/${name}.log:" >&2
        tail -n 30 "$OTEL_RUN_DIR/${name}.log" >&2 || true
        exit 1
      fi
    done
    echo "OTel stack started in $OTEL_RUN_DIR (PIDs in $OTEL_RUN_DIR/pids)"