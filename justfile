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
    RUST_TEST_THREADS=1 nix develop --command cargo test --offline --workspace otel -- --nocapture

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
