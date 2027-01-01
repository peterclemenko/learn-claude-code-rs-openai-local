use std::time::Duration;

use anyhow::{Context, Result};
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_otlp::WithExportConfig;
use opentelemetry_sdk::{Resource, trace::SdkTracerProvider};
use tracing::{info_span, instrument};
use tracing_subscriber::{Layer, layer::SubscriberExt, util::SubscriberInitExt};

/// Handle to the active OpenTelemetry tracer provider for flushing and shutdown.
///
/// # Architectural Invariants
/// - Keeps all telemetry off ACP `stdout` so JSON-RPC streams remain uncorrupted.
/// - Must be flushed and shut down before inspecting file-backed collector outputs.
pub struct TelemetryProvider {
    provider: Option<SdkTracerProvider>,
}

impl TelemetryProvider {
    /// Forces any buffered spans in the batch processor to be exported immediately.
    ///
    /// # Errors
    /// Returns an error if the underlying [`SdkTracerProvider`] fails to flush.
    pub fn force_flush(&self) -> Result<()> {
        if let Some(provider) = &self.provider {
            provider
                .force_flush()
                .context("Failed to flush OpenTelemetry spans")?;
        }
        Ok(())
    }

    /// Flushes buffered spans and shuts down the tracer provider with the default timeout.
    ///
    /// # Errors
    /// Returns an error if flushing or shutting down the [`SdkTracerProvider`] fails.
    pub fn shutdown(&self) -> Result<()> {
        if let Some(provider) = &self.provider {
            provider
                .shutdown()
                .context("Failed to flush OpenTelemetry spans")?;
        }
        Ok(())
    }

    /// Forces a flush and shuts down the tracer provider within the given `timeout`.
    ///
    /// # Arguments
    /// * `timeout` - Maximum duration to wait for exporter shutdown.
    ///
    /// # Errors
    /// Returns an error if flushing or timed shutdown fails.
    pub fn force_flush_and_shutdown(&self, timeout: Duration) -> Result<()> {
        if let Some(provider) = &self.provider {
            provider
                .force_flush()
                .context("Failed to force-flush OpenTelemetry spans")?;
            provider
                .shutdown_with_timeout(timeout)
                .context("Failed to shut down OpenTelemetry tracer provider")?;
        }
        Ok(())
    }
}

/// Initializes the global `tracing` subscriber and optional OTLP span exporter.
///
/// # Arguments
/// * `enabled` - Default telemetry enablement from `agent.ron` (overridden by `OTEL_SDK_DISABLED`).
/// * `service_name` - Default `service.name` resource attribute (overridden by `OTEL_SERVICE_NAME`).
/// * `fallback_endpoint` - OTLP gRPC endpoint when `OTEL_EXPORTER_OTLP_ENDPOINT` is unset.
/// * `stderr_logs` - Whether to attach a `tracing_subscriber::fmt` layer writing to `stderr`.
/// * `verbose` - Enables `DEBUG` level for the `stderr` layer when `stderr_logs` is true.
///
/// # Errors
/// Returns an error if environment variables are invalid, the OTLP exporter fails to build,
/// or the global `tracing` subscriber is already initialized.
pub fn init_telemetry(
    enabled: bool,
    service_name: &str,
    fallback_endpoint: &str,
    stderr_logs: bool,
    verbose: bool,
) -> Result<TelemetryProvider> {
    let telemetry_enabled = telemetry_enabled(enabled)?;
    if !telemetry_enabled {
        if stderr_logs {
            tracing_subscriber::registry()
                .with(
                    tracing_subscriber::fmt::layer()
                        .with_writer(std::io::stderr)
                        .with_filter(if verbose {
                            tracing_subscriber::filter::LevelFilter::DEBUG
                        } else {
                            tracing_subscriber::filter::LevelFilter::INFO
                        }),
                )
                .try_init()
                .context("Failed to initialize stderr tracing subscriber")?;
        } else {
            tracing_subscriber::registry()
                .try_init()
                .context("Failed to initialize OpenTelemetry-only tracing subscriber")?;
        }
        return Ok(TelemetryProvider { provider: None });
    }

    let endpoint = std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT")
        .unwrap_or_else(|_| fallback_endpoint.to_owned());
    let service_name =
        std::env::var("OTEL_SERVICE_NAME").unwrap_or_else(|_| service_name.to_owned());
    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_tonic()
        .with_endpoint(endpoint)
        .build()
        .context("Failed to configure OTLP span exporter")?;
    let provider = SdkTracerProvider::builder()
        .with_batch_exporter(exporter)
        .with_resource(
            Resource::builder_empty()
                .with_service_name(service_name.clone())
                .build(),
        )
        .build();
    let tracer = provider.tracer(service_name);
    if stderr_logs {
        tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(tracer))
            .with(
                tracing_subscriber::fmt::layer()
                    .with_writer(std::io::stderr)
                    .with_filter(if verbose {
                        tracing_subscriber::filter::LevelFilter::DEBUG
                    } else {
                        tracing_subscriber::filter::LevelFilter::INFO
                    }),
            )
            .try_init()
            .context("Failed to initialize OpenTelemetry tracing subscriber")?;
    } else {
        tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(tracer))
            .try_init()
            .context("Failed to initialize OpenTelemetry tracing subscriber")?;
    }
    Ok(TelemetryProvider {
        provider: Some(provider),
    })
}

/// Initializes an OTLP gRPC [`TelemetryProvider`] for collector-backed integration tests.
///
/// Uses pure-Rust `tonic` transport without any `stdout` or `stderr` `fmt` layers so ACP
/// output streams remain untouched.
///
/// # Arguments
/// * `endpoint` - OTLP gRPC collector endpoint (for example, `http://127.0.0.1:4317`).
/// * `service_name` - OpenTelemetry `service.name` resource attribute for the test run.
///
/// # Errors
/// Returns an error if the OTLP exporter cannot be built or the global subscriber is already set.
pub fn init_otlp_for_test(endpoint: &str, service_name: &str) -> Result<TelemetryProvider> {
    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_tonic()
        .with_endpoint(endpoint)
        .build()
        .context("Failed to configure OTLP test span exporter")?;
    let provider = SdkTracerProvider::builder()
        .with_batch_exporter(exporter)
        .with_resource(
            Resource::builder_empty()
                .with_service_name(service_name.to_owned())
                .build(),
        )
        .build();
    let tracer = provider.tracer(service_name.to_owned());
    tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(tracer))
        .try_init()
        .context("Failed to initialize OTLP test tracing subscriber")?;
    Ok(TelemetryProvider {
        provider: Some(provider),
    })
}

/// Emits an instrumented probe span carrying representative agent, graph, shell, inference,
/// and benchmark attributes for OTLP collector verification.
///
/// # Arguments
/// * `probe_name` - Logical probe identifier recorded as `probe.name`.
#[instrument(
    name = "s21.otel.e2e.probe",
    fields(
        probe.name = %probe_name,
        graph.id = "otel-e2e-graph",
        graph.run_id = "otel-e2e-run",
        node.id = "probe-node",
        tool.name = "shell_exec",
        shell.kind = "bash",
        inference.profile = "local_test",
        benchmark.suite = "swe_eval",
    )
)]
pub fn record_probe_span(probe_name: &str) {
    let _nested = info_span!(
        "s21.otel.e2e.probe.inner",
        probe.name = %probe_name,
        otel.kind = "internal",
    )
    .entered();
}

fn telemetry_enabled(config_enabled: bool) -> Result<bool> {
    match std::env::var("OTEL_SDK_DISABLED") {
        Ok(value) => resolve_telemetry_enabled(config_enabled, Some(&value)),
        Err(std::env::VarError::NotPresent) => resolve_telemetry_enabled(config_enabled, None),
        Err(error) => Err(error).context("Failed to read OTEL_SDK_DISABLED"),
    }
}

fn resolve_telemetry_enabled(
    config_enabled: bool,
    otel_sdk_disabled: Option<&str>,
) -> Result<bool> {
    match otel_sdk_disabled {
        Some(value) => Ok(!parse_otel_sdk_disabled(value)?),
        None => Ok(config_enabled),
    }
}

fn parse_otel_sdk_disabled(value: &str) -> Result<bool> {
    match value.to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" => Ok(false),
        "0" | "false" | "no" => Ok(true),
        _ => anyhow::bail!(
            "OTEL_SDK_DISABLED must be one of 1/0, true/false, or yes/no; got '{value}'"
        ),
    }
}
