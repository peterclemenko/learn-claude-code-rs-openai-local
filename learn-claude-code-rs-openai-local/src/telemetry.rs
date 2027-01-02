use std::time::Duration;

use anyhow::{Context, Result};
use opentelemetry::{
    KeyValue, global,
    logs::{AnyValue, LogRecord as _, Logger, LoggerProvider as _, Severity},
    trace::{TraceContextExt as _, TracerProvider as _},
};
#[cfg(feature = "otel-otlp")]
use opentelemetry_otlp::WithExportConfig;
use opentelemetry_sdk::{
    Resource,
    logs::{SdkLogRecord, SdkLogger, SdkLoggerProvider},
    metrics::SdkMeterProvider,
    trace::SdkTracerProvider,
};
use tracing::{Event, Subscriber, info, info_span, instrument};
use tracing_opentelemetry::OpenTelemetrySpanExt as _;
use tracing_subscriber::{
    Layer,
    layer::{Context as LayerContext, SubscriberExt},
    util::SubscriberInitExt,
};

/// Handle to the active OpenTelemetry trace, log, and metric providers for flushing and shutdown.
///
/// # Architectural Invariants
/// - Keeps all telemetry off ACP `stdout` so JSON-RPC streams remain uncorrupted.
/// - Must be flushed and shut down before inspecting file-backed collector outputs.
pub struct TelemetryProvider {
    tracer_provider: Option<SdkTracerProvider>,
    logger_provider: Option<SdkLoggerProvider>,
    meter_provider: Option<SdkMeterProvider>,
}

impl TelemetryProvider {
    /// Forces any buffered traces, logs, and metrics to be exported immediately.
    ///
    /// # Errors
    /// Returns an error if any underlying OpenTelemetry provider fails to flush.
    pub fn force_flush(&self) -> Result<()> {
        if let Some(provider) = &self.tracer_provider {
            provider
                .force_flush()
                .context("Failed to flush OpenTelemetry spans")?;
        }
        if let Some(provider) = &self.logger_provider {
            provider
                .force_flush()
                .context("Failed to flush OpenTelemetry logs")?;
        }
        if let Some(provider) = &self.meter_provider {
            provider
                .force_flush()
                .context("Failed to flush OpenTelemetry metrics")?;
        }
        Ok(())
    }

    /// Flushes buffered telemetry and shuts down all providers with default timeouts.
    ///
    /// # Errors
    /// Returns an error if flushing or shutting down any provider fails.
    pub fn shutdown(&self) -> Result<()> {
        if let Some(provider) = &self.tracer_provider {
            provider
                .shutdown()
                .context("Failed to shut down OpenTelemetry tracer provider")?;
        }
        if let Some(provider) = &self.logger_provider {
            provider
                .shutdown()
                .context("Failed to shut down OpenTelemetry logger provider")?;
        }
        if let Some(provider) = &self.meter_provider {
            provider
                .shutdown()
                .context("Failed to shut down OpenTelemetry meter provider")?;
        }
        Ok(())
    }

    /// Forces a flush and shuts down all OpenTelemetry providers within the given `timeout`.
    ///
    /// # Arguments
    /// * `timeout` - Maximum duration to wait for each exporter shutdown.
    ///
    /// # Errors
    /// Returns an error if flushing or timed shutdown fails.
    pub fn force_flush_and_shutdown(&self, timeout: Duration) -> Result<()> {
        self.force_flush()?;
        if let Some(provider) = &self.tracer_provider {
            provider
                .shutdown_with_timeout(timeout)
                .context("Failed to shut down OpenTelemetry tracer provider")?;
        }
        if let Some(provider) = &self.logger_provider {
            provider
                .shutdown_with_timeout(timeout)
                .context("Failed to shut down OpenTelemetry logger provider")?;
        }
        if let Some(provider) = &self.meter_provider {
            provider
                .shutdown_with_timeout(timeout)
                .context("Failed to shut down OpenTelemetry meter provider")?;
        }
        Ok(())
    }
}

fn build_resource(service_name: &str) -> Resource {
    Resource::builder_empty()
        .with_service_name(service_name.to_owned())
        .build()
}

#[cfg(feature = "otel-otlp")]
fn build_otlp_providers(
    endpoint: &str,
    service_name: &str,
) -> Result<(SdkTracerProvider, SdkLoggerProvider, SdkMeterProvider)> {
    let resource = build_resource(service_name);

    let metric_exporter = opentelemetry_otlp::MetricExporter::builder()
        .with_tonic()
        .with_endpoint(endpoint)
        .build()
        .context("Failed to configure OTLP metric exporter")?;
    let meter_provider = SdkMeterProvider::builder()
        .with_periodic_exporter(metric_exporter)
        .with_resource(resource.clone())
        .build();
    global::set_meter_provider(meter_provider.clone());

    let log_exporter = opentelemetry_otlp::LogExporter::builder()
        .with_tonic()
        .with_endpoint(endpoint)
        .build()
        .context("Failed to configure OTLP log exporter")?;
    let logger_provider = SdkLoggerProvider::builder()
        .with_batch_exporter(log_exporter)
        .with_resource(resource.clone())
        .build();

    let span_exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_tonic()
        .with_endpoint(endpoint)
        .build()
        .context("Failed to configure OTLP span exporter")?;
    let tracer_provider = SdkTracerProvider::builder()
        .with_batch_exporter(span_exporter)
        .with_resource(resource)
        .build();
    global::set_tracer_provider(tracer_provider.clone());

    Ok((tracer_provider, logger_provider, meter_provider))
}

struct OtelLogLayer {
    logger: SdkLogger,
}

impl OtelLogLayer {
    fn new(logger_provider: &SdkLoggerProvider, scope_name: &str) -> Self {
        Self {
            logger: logger_provider.logger(scope_name.to_owned()),
        }
    }
}

struct LogFieldVisitor<'a> {
    record: &'a mut SdkLogRecord,
    message: Option<String>,
}

impl tracing::field::Visit for LogFieldVisitor<'_> {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.message = Some(format!("{value:?}"));
        } else {
            self.record
                .add_attribute(field.name(), AnyValue::from(format!("{value:?}")));
        }
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if field.name() == "message" {
            self.message = Some(value.to_owned());
        } else {
            self.record
                .add_attribute(field.name(), AnyValue::from(value.to_owned()));
        }
    }

    fn record_i64(&mut self, field: &tracing::field::Field, value: i64) {
        self.record
            .add_attribute(field.name(), AnyValue::from(value));
    }

    fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
        self.record
            .add_attribute(field.name(), AnyValue::from(value as i64));
    }

    fn record_bool(&mut self, field: &tracing::field::Field, value: bool) {
        self.record
            .add_attribute(field.name(), AnyValue::from(value));
    }
}

impl<S: Subscriber> Layer<S> for OtelLogLayer {
    fn on_event(&self, event: &Event<'_>, _ctx: LayerContext<'_, S>) {
        let meta = event.metadata();
        let severity = match *meta.level() {
            tracing::Level::ERROR => Severity::Error,
            tracing::Level::WARN => Severity::Warn,
            tracing::Level::INFO => Severity::Info,
            tracing::Level::DEBUG => Severity::Debug,
            tracing::Level::TRACE => Severity::Trace,
        };
        let mut record = self.logger.create_log_record();
        let span_cx = tracing::Span::current().context();
        let span_ref = span_cx.span();
        let span_context = span_ref.span_context();
        if span_context.is_valid() {
            record.set_trace_context(
                span_context.trace_id(),
                span_context.span_id(),
                Some(span_context.trace_flags()),
            );
        } else {
            let current_cx = opentelemetry::Context::current();
            let current_span = current_cx.span();
            let current_sc = current_span.span_context();
            if current_sc.is_valid() {
                record.set_trace_context(
                    current_sc.trace_id(),
                    current_sc.span_id(),
                    Some(current_sc.trace_flags()),
                );
            }
        }
        record.set_severity_number(severity);
        record.set_severity_text(meta.level().as_str());
        record.set_target(meta.target().to_owned());
        let mut visitor = LogFieldVisitor {
            record: &mut record,
            message: None,
        };
        event.record(&mut visitor);
        if let Some(msg) = visitor.message {
            record.set_body(AnyValue::from(msg));
        }
        self.logger.emit(record);
    }
}

/// Initializes the global `tracing` subscriber and optional OTLP trace, log, and metric exporters.
///
/// # Arguments
/// * `enabled` - Default telemetry enablement from `agent.ron` (overridden by `OTEL_SDK_DISABLED`).
/// * `service_name` - Default `service.name` resource attribute (overridden by `OTEL_SERVICE_NAME`).
/// * `fallback_endpoint` - OTLP gRPC endpoint when `OTEL_EXPORTER_OTLP_ENDPOINT` is unset.
/// * `stderr_logs` - Whether to attach a `tracing_subscriber::fmt` layer writing to `stderr`.
/// * `verbose` - Enables `DEBUG` level for the `stderr` layer when `stderr_logs` is true.
///
/// # Errors
/// Returns an error if environment variables are invalid, an OTLP exporter fails to build,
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
        return Ok(TelemetryProvider {
            tracer_provider: None,
            logger_provider: None,
            meter_provider: None,
        });
    }

    let endpoint = std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT")
        .unwrap_or_else(|_| fallback_endpoint.to_owned());
    let service_name =
        std::env::var("OTEL_SERVICE_NAME").unwrap_or_else(|_| service_name.to_owned());
    #[cfg(feature = "otel-otlp")]
    let (tracer_provider, logger_provider, meter_provider) = {
        let (tp, lp, mp) = build_otlp_providers(&endpoint, &service_name)?;
        (Some(tp), Some(lp), Some(mp))
    };
    #[cfg(not(feature = "otel-otlp"))]
    let (tracer_provider, logger_provider, meter_provider) = {
        let resource = build_resource(&service_name);
        let tp = SdkTracerProvider::builder().with_resource(resource).build();
        global::set_tracer_provider(tp.clone());
        (
            Some(tp),
            None::<SdkLoggerProvider>,
            None::<SdkMeterProvider>,
        )
    };

    let tracer = tracer_provider
        .as_ref()
        .expect("tracer provider initialized")
        .tracer(service_name.clone());
    let log_layer = logger_provider
        .as_ref()
        .map(|lp| OtelLogLayer::new(lp, &service_name));

    if stderr_logs {
        tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(tracer))
            .with(log_layer)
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
            .with(log_layer)
            .try_init()
            .context("Failed to initialize OpenTelemetry tracing subscriber")?;
    }
    #[cfg(not(feature = "otel-otlp"))]
    let _ = &endpoint;
    Ok(TelemetryProvider {
        tracer_provider,
        logger_provider,
        meter_provider,
    })
}

/// Initializes an OTLP gRPC [`TelemetryProvider`] for collector-backed integration tests.
///
/// Uses pure-Rust `tonic` transport without any `stdout` or `stderr` `fmt` layers so ACP
/// output streams remain untouched, and exports traces, logs, and metrics.
///
/// # Arguments
/// * `endpoint` - OTLP gRPC collector endpoint (for example, `http://127.0.0.1:4317`).
/// * `service_name` - OpenTelemetry `service.name` resource attribute for the test run.
///
/// # Errors
/// Returns an error if an OTLP exporter cannot be built or the global subscriber is already set.
#[cfg(feature = "otel-otlp")]
pub fn init_otlp_for_test(endpoint: &str, service_name: &str) -> Result<TelemetryProvider> {
    let (tracer_provider, logger_provider, meter_provider) =
        build_otlp_providers(endpoint, service_name)?;
    let tracer = tracer_provider.tracer(service_name.to_owned());
    let log_layer = OtelLogLayer::new(&logger_provider, service_name);
    tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(tracer))
        .with(log_layer)
        .try_init()
        .context("Failed to initialize OTLP test tracing subscriber")?;
    Ok(TelemetryProvider {
        tracer_provider: Some(tracer_provider),
        logger_provider: Some(logger_provider),
        meter_provider: Some(meter_provider),
    })
}

#[cfg(not(feature = "otel-otlp"))]
pub fn init_otlp_for_test(_endpoint: &str, _service_name: &str) -> Result<TelemetryProvider> {
    anyhow::bail!("init_otlp_for_test requires the 'otel-otlp' Cargo feature")
}

/// Emits an instrumented probe span, structured OTLP log event, and OTLP metric counter
/// carrying representative agent, graph, shell, inference, and benchmark attributes.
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
    info!(
        probe.name = %probe_name,
        graph.run_id = "otel-e2e-run",
        "s21 OTel E2E probe event"
    );
    let meter = global::meter("learn-claude-code-otel-e2e");
    let counter = meter.u64_counter("s21.otel.e2e.probe.count").build();
    counter.add(1, &[KeyValue::new("probe.name", probe_name.to_owned())]);
}

/// Records OpenTelemetry counters for an agent turn and its reported token usage.
pub fn record_turn_metrics(prompt_tokens: u32, completion_tokens: u32, outcome: &str) {
    let meter = global::meter("learn-claude-code-rs-openai-local");
    let turns = meter.u64_counter("agent.turns").build();
    turns.add(1, &[KeyValue::new("outcome", outcome.to_owned())]);
    if prompt_tokens > 0 || completion_tokens > 0 {
        let tokens = meter.u64_counter("agent.tokens").build();
        if prompt_tokens > 0 {
            tokens.add(u64::from(prompt_tokens), &[KeyValue::new("kind", "prompt")]);
        }
        if completion_tokens > 0 {
            tokens.add(
                u64::from(completion_tokens),
                &[KeyValue::new("kind", "completion")],
            );
        }
    }
}

/// Records an OpenTelemetry counter for a dispatched tool invocation.
pub fn record_tool_call_metric(tool_name: &str, outcome: &str) {
    let meter = global::meter("learn-claude-code-rs-openai-local");
    let calls = meter.u64_counter("agent.tool_calls").build();
    calls.add(
        1,
        &[
            KeyValue::new("tool_name", tool_name.to_owned()),
            KeyValue::new("outcome", outcome.to_owned()),
        ],
    );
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
        "1" | "true" | "yes" => Ok(true),
        "0" | "false" | "no" => Ok(false),
        _ => anyhow::bail!(
            "OTEL_SDK_DISABLED must be one of 1/0, true/false, or yes/no; got '{value}'"
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::{parse_otel_sdk_disabled, resolve_telemetry_enabled};

    #[test]
    fn otel_sdk_disabled_parses_standard_boolean_values() {
        assert!(parse_otel_sdk_disabled("true").unwrap());
        assert!(parse_otel_sdk_disabled("1").unwrap());
        assert!(parse_otel_sdk_disabled("YES").unwrap());
        assert!(!parse_otel_sdk_disabled("false").unwrap());
        assert!(!parse_otel_sdk_disabled("0").unwrap());
        assert!(!parse_otel_sdk_disabled("no").unwrap());
        assert!(parse_otel_sdk_disabled("maybe").is_err());
    }

    #[test]
    fn otel_sdk_disabled_overrides_config_without_double_negation() {
        assert!(!resolve_telemetry_enabled(true, Some("true")).unwrap());
        assert!(resolve_telemetry_enabled(false, Some("false")).unwrap());
        assert!(resolve_telemetry_enabled(true, None).unwrap());
        assert!(!resolve_telemetry_enabled(false, None).unwrap());
    }
}
