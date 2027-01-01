//! Collector-backed OpenTelemetry end-to-end integration tests.
//!
//! These tests are marked `#[ignore]` so offline `just test-otel` remains fast
//! and deterministic without external daemons. Run them via `just test-otel-e2e`
//! inside `nix develop`, which boots `otelcol-contrib` and sets
//! `OTEL_EXPORTER_OTLP_ENDPOINT` and `OTEL_RUN_DIR`.

use std::{path::PathBuf, time::Duration};

use anyhow::Result;
use learn_claude_code_rs_openai_local::telemetry::{init_otlp_for_test, record_probe_span};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires Nix-managed OTel collector listening on OTEL_EXPORTER_OTLP_ENDPOINT"]
async fn otel_collector_e2e_exports_run_artifacts() -> Result<()> {
    let endpoint = std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT")
        .unwrap_or_else(|_| "http://127.0.0.1:4317".to_string());
    let run_dir = PathBuf::from(
        std::env::var("OTEL_RUN_DIR").unwrap_or_else(|_| ".otel-runs/e2e-check".to_string()),
    );

    let guard = init_otlp_for_test(&endpoint, "learn-claude-code-otel-e2e")?;
    record_probe_span("s21.otel.e2e.probe");
    tokio::task::spawn_blocking(move || guard.force_flush_and_shutdown(Duration::from_secs(5)))
        .await??;

    let traces_path = run_dir.join("traces.jsonl");
    let mut content = String::new();
    for _ in 0..20 {
        if let Ok(read) = tokio::fs::read_to_string(&traces_path).await
            && read.contains("s21.otel.e2e.probe")
        {
            content = read;
            break;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }

    assert!(
        !content.trim().is_empty(),
        "expected exported spans in {}",
        traces_path.display()
    );
    for expected in [
        "s21.otel.e2e.probe",
        "graph.id",
        "graph.run_id",
        "node.id",
        "tool.name",
        "shell.kind",
        "inference.profile",
        "benchmark.suite",
    ] {
        assert!(
            content.contains(expected),
            "expected '{expected}' in exported traces at {}",
            traces_path.display()
        );
    }

    let logs_path = run_dir.join("logs.jsonl");
    let mut logs_content = String::new();
    for _ in 0..20 {
        if let Ok(read) = tokio::fs::read_to_string(&logs_path).await
            && read.contains("s21 OTel E2E probe event")
        {
            logs_content = read;
            break;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    assert!(
        logs_content.contains("s21 OTel E2E probe event"),
        "expected exported OTLP log event in {}",
        logs_path.display()
    );
    assert!(
        logs_content.contains("\"traceId\""),
        "expected traceId on exported OTLP log event for trace-to-log correlation in {}",
        logs_path.display()
    );

    let metrics_path = run_dir.join("metrics.jsonl");
    let mut metrics_content = String::new();
    for _ in 0..20 {
        if let Ok(read) = tokio::fs::read_to_string(&metrics_path).await
            && read.contains("s21.otel.e2e.probe.count")
        {
            metrics_content = read;
            break;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    assert!(
        metrics_content.contains("s21.otel.e2e.probe.count"),
        "expected exported OTLP metric in {}",
        metrics_path.display()
    );

    Ok(())
}
