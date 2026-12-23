#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration};

    use super::{BackgroundConfig, BackgroundJob, BackgroundJobStatus, BackgroundManager};
    use crate::{
        hooks::{HookConfig, HookDispatcher, HookEvent},
        hooks::{
            config::{FailureMode, HookBackend, HookMatcher, HookRule},
            dispatcher::{NativeHook, NativeHookRegistry},
            runner::{HookContext, HookResponse},
        },
    };
    use async_trait::async_trait;
    use tokio::sync::{Barrier, Notify, oneshot};
    use tokio_util::sync::CancellationToken;

    fn test_manager(
        max_concurrent_jobs: usize,
        default_timeout_secs: u64,
        max_output_bytes: usize,
    ) -> Arc<BackgroundManager> {
        Arc::new(
            BackgroundManager::with_hooks(
                BackgroundConfig {
                    enabled: true,
                    max_concurrent_jobs,
                    default_timeout_secs,
                    max_output_bytes,
                    max_retained_jobs: 100,
                    inject_completions_into_context: true,
                },
                Arc::new(HookDispatcher::disabled()),
            )
            .unwrap(),
        )
    }

    async fn wait_until_terminal(manager: &BackgroundManager, id: &str) -> BackgroundJob {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(job) = manager.check_background(id).unwrap()
                    && job.status.is_terminal()
                {
                    return job;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("background job did not finish")
    }

    #[test]
    fn checked_in_background_config_loads_and_invalid_limits_fail_fast() {
        let config_path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .join("config/background_tasks.ron");
        let config = BackgroundConfig::load_or_default(config_path).unwrap();
        assert_eq!(config, BackgroundConfig::default());

        let invalid = BackgroundConfig {
            max_concurrent_jobs: 0,
            ..BackgroundConfig::default()
        };
        assert!(
            BackgroundManager::with_hooks(invalid, Arc::new(HookDispatcher::disabled())).is_err()
        );
        let invalid_retention = BackgroundConfig {
            max_retained_jobs: 0,
            ..BackgroundConfig::default()
        };
        assert!(
            BackgroundManager::with_hooks(invalid_retention, Arc::new(HookDispatcher::disabled()))
                .is_err()
        );
        let partial: BackgroundConfig = ron::from_str("(enabled: false,)").unwrap();
        assert_eq!(
            partial,
            BackgroundConfig {
                enabled: false,
                ..BackgroundConfig::default()
            }
        );
    }

    #[tokio::test]
    async fn completed_jobs_are_inspectable_and_notifications_drain_once() {
        let manager = test_manager(2, 10, 1024);
        let job = manager
            .spawn_background("printf 'background-ready'")
            .await
            .unwrap();
        let finished = wait_until_terminal(&manager, &job.id).await;

        assert_eq!(finished.status, BackgroundJobStatus::Completed);
        assert_eq!(finished.exit_code, Some(0));
        assert_eq!(finished.stdout, "background-ready");
        assert_eq!(
            manager.check_background(&job.id).unwrap().unwrap().id,
            job.id
        );
        assert_eq!(manager.list_background().unwrap().len(), 1);

        let notifications = manager.drain_notifications().unwrap();
        assert_eq!(notifications.len(), 1);
        assert_eq!(notifications[0].id, job.id);
        assert!(manager.drain_notifications().unwrap().is_empty());
    }

    #[tokio::test]
    async fn retained_jobs_are_bounded_and_disabled_managers_reject_spawns() {
        let manager = Arc::new(
            BackgroundManager::with_hooks(
                BackgroundConfig {
                    max_retained_jobs: 2,
                    ..BackgroundConfig::default()
                },
                Arc::new(HookDispatcher::disabled()),
            )
            .unwrap(),
        );
        let first = manager.spawn_background("exit 0").await.unwrap();
        wait_until_terminal(&manager, &first.id).await;
        let second = manager.spawn_background("exit 0").await.unwrap();
        wait_until_terminal(&manager, &second.id).await;
        let third = manager.spawn_background("exit 0").await.unwrap();
        wait_until_terminal(&manager, &third.id).await;

        assert!(manager.check_background(&first.id).unwrap().is_none());
        assert_eq!(manager.list_background().unwrap().len(), 2);
        assert_eq!(manager.drain_notifications().unwrap().len(), 2);

        let disabled = BackgroundManager::new(BackgroundConfig {
            enabled: false,
            ..BackgroundConfig::default()
        })
        .unwrap();
        assert!(disabled.spawn_background("exit 0").await.is_err());
    }

    #[tokio::test]
    async fn concurrent_job_limit_and_cancellation_are_enforced() {
        let manager = test_manager(1, 10, 1024);
        let job = manager.spawn_background("sleep 30").await.unwrap();
        let overflow = manager.spawn_background("printf 'must-not-start'");
        assert!(overflow.await.is_err());

        assert!(manager.cancel_background(&job.id).await.unwrap());
        let cancelled = wait_until_terminal(&manager, &job.id).await;
        assert_eq!(cancelled.status, BackgroundJobStatus::Cancelled);
        assert!(!manager.cancel_background(&job.id).await.unwrap());
    }

    struct BlockingSpawnHook {
        entered: Arc<Notify>,
        gate: Arc<Notify>,
        blocked: Arc<std::sync::atomic::AtomicBool>,
    }

    #[async_trait]
    impl NativeHook for BlockingSpawnHook {
        async fn execute(&self, context: HookContext) -> anyhow::Result<HookResponse> {
            if context.event == HookEvent::BackgroundSpawned.as_name()
                && !self.blocked.swap(true, std::sync::atomic::Ordering::SeqCst)
            {
                self.entered.notify_one();
                self.gate.notified().await;
            }
            Ok(HookResponse::default())
        }
    }

    #[tokio::test]
    async fn cancelling_spawn_during_hook_reaps_job_and_releases_capacity() {
        let entered = Arc::new(Notify::new());
        let gate = Arc::new(Notify::new());
        let blocked = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut native = NativeHookRegistry::default();
        native.register(
            "blocking-spawn",
            BlockingSpawnHook {
                entered: Arc::clone(&entered),
                gate,
                blocked,
            },
        );
        let hooks = Arc::new(
            HookDispatcher::from_config(HookConfig {
                rules: vec![HookRule {
                    id: "block-spawn-hook".to_owned(),
                    name: "Block background spawn hook".to_owned(),
                    event: HookEvent::BackgroundSpawned,
                    matcher: HookMatcher::All,
                    timeout_ms: 30_000,
                    failure_mode: FailureMode::FailClosed,
                    backend: HookBackend::Native {
                        name: "blocking-spawn".to_owned(),
                    },
                }],
            })
            .with_native(native),
        );
        let manager = Arc::new(
            BackgroundManager::with_hooks(
                BackgroundConfig {
                    max_concurrent_jobs: 1,
                    ..BackgroundConfig::default()
                },
                hooks,
            )
            .unwrap(),
        );
        let cancellation = CancellationToken::new();

        {
            let spawn = manager.spawn_background("sleep 30");
            tokio::pin!(spawn);
            tokio::select! {
                _ = entered.notified() => {}
                result = &mut spawn => panic!("spawn returned before its hook gate: {result:?}"),
            }
            cancellation.cancel();
            tokio::select! {
                _ = cancellation.cancelled() => {}
                result = &mut spawn => panic!("cancelled spawn unexpectedly returned: {result:?}"),
            }
        }

        let running = manager.list_background().unwrap();
        assert_eq!(running.len(), 1);
        let cancelled = wait_until_terminal(&manager, &running[0].id).await;
        assert_eq!(cancelled.status, BackgroundJobStatus::Cancelled);
        {
            let state = manager.inner.state.lock().unwrap();
            assert_eq!(state.active_jobs, 0);
            assert_eq!(state.reserved_jobs, 0);
            assert!(state.jobs[&cancelled.id].cancel.is_none());
        }

        let replacement = manager
            .spawn_background("printf 'capacity-released'")
            .await
            .unwrap();
        let replacement = wait_until_terminal(&manager, &replacement.id).await;
        assert_eq!(replacement.status, BackgroundJobStatus::Completed);
    }

    #[tokio::test]
    async fn dropping_job_observer_does_not_orphan_worker_or_state() {
        let manager = test_manager(1, 10, 1024);
        let (job_id_tx, job_id_rx) = oneshot::channel();
        let observer_manager = Arc::clone(&manager);
        let observer = tokio::spawn(async move {
            let job = observer_manager
                .spawn_background("sleep 0.1; printf 'observer-dropped'")
                .await
                .unwrap();
            let _ = job_id_tx.send(job.id);
            std::future::pending::<()>().await;
        });
        let job_id = tokio::time::timeout(Duration::from_secs(2), job_id_rx)
            .await
            .expect("background job was not started")
            .unwrap();

        observer.abort();
        assert!(observer.await.unwrap_err().is_cancelled());
        let finished = wait_until_terminal(&manager, &job_id).await;
        assert_eq!(finished.status, BackgroundJobStatus::Completed);
        assert_eq!(finished.stdout, "observer-dropped");
        assert_eq!(manager.inner.state.lock().unwrap().active_jobs, 0);

        let next = manager.spawn_background("printf 'next-job'").await.unwrap();
        assert_eq!(
            wait_until_terminal(&manager, &next.id).await.status,
            BackgroundJobStatus::Completed
        );
    }

    #[tokio::test]
    async fn saturated_job_capacity_returns_backpressure_errors_without_panicking() {
        let manager = test_manager(1, 10, 1024);
        let active = manager.spawn_background("sleep 30").await.unwrap();
        let contenders = 8;
        let barrier = Arc::new(Barrier::new(contenders + 1));
        let mut tasks = Vec::new();
        for _ in 0..contenders {
            let manager = Arc::clone(&manager);
            let barrier = Arc::clone(&barrier);
            tasks.push(tokio::spawn(async move {
                barrier.wait().await;
                manager.spawn_background("sleep 30").await
            }));
        }
        barrier.wait().await;
        for task in tasks {
            let result = task.await.expect("contending spawn task panicked");
            assert!(result.is_err(), "capacity saturation must reject the spawn");
        }
        {
            let state = manager.inner.state.lock().unwrap();
            assert_eq!(state.active_jobs, 1);
            assert_eq!(state.reserved_jobs, 0);
            assert_eq!(state.jobs.len(), 1);
        }

        assert!(manager.cancel_background(&active.id).await.unwrap());
        assert_eq!(
            wait_until_terminal(&manager, &active.id).await.status,
            BackgroundJobStatus::Cancelled
        );
        let replacement = manager
            .spawn_background("printf 'after-backpressure'")
            .await
            .unwrap();
        assert_eq!(
            wait_until_terminal(&manager, &replacement.id).await.status,
            BackgroundJobStatus::Completed
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn spawn_blocking_work_keeps_background_runtime_responsive() {
        let (started_tx, started_rx) = oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let blocking = tokio::task::spawn_blocking(move || {
            let _ = started_tx.send(());
            let _ = release_rx.recv();
        });
        tokio::time::timeout(Duration::from_secs(2), started_rx)
            .await
            .expect("blocking task did not start")
            .unwrap();

        let manager = test_manager(1, 10, 1024);
        let heartbeat = tokio::spawn(async {
            tokio::task::yield_now().await;
        });
        let heartbeat_result = tokio::time::timeout(Duration::from_secs(2), heartbeat).await;
        let job_result = tokio::time::timeout(Duration::from_secs(2), async {
            let job = manager
                .spawn_background("printf 'runtime-responsive'")
                .await?;
            Ok::<_, anyhow::Error>(wait_until_terminal(&manager, &job.id).await)
        })
        .await;
        let _ = release_tx.send(());
        tokio::time::timeout(Duration::from_secs(2), blocking)
            .await
            .expect("blocking task did not stop after release")
            .unwrap();

        heartbeat_result
            .expect("runtime heartbeat stalled behind blocking work")
            .expect("runtime heartbeat task panicked");
        let completed = job_result
            .expect("background process was not serviced while blocking work ran")
            .expect("background process failed");
        assert_eq!(completed.status, BackgroundJobStatus::Completed);
        assert_eq!(completed.stdout, "runtime-responsive");
    }

    #[tokio::test]
    async fn timed_out_jobs_are_terminated_and_reported() {
        let manager = test_manager(1, 1, 1024);
        let job = manager.spawn_background("sleep 30").await.unwrap();
        let finished = wait_until_terminal(&manager, &job.id).await;

        assert_eq!(finished.status, BackgroundJobStatus::TimedOut);
        assert!(finished.timed_out);
        assert!(finished.duration_ms >= 900);
    }

    #[tokio::test]
    async fn output_capture_is_bounded_without_blocking_child_pipes() {
        let manager = test_manager(1, 10, 16);
        let job = manager
            .spawn_background("printf 'abcdefghijklmnopqrstuvwxyz'")
            .await
            .unwrap();
        let finished = wait_until_terminal(&manager, &job.id).await;

        assert_eq!(finished.status, BackgroundJobStatus::Completed);
        assert_eq!(finished.stdout.len(), 16);
        assert!(finished.output_truncated);
    }

    #[tokio::test]
    async fn dropping_manager_cleans_up_running_child_processes() {
        let manager = test_manager(1, 30, 1024);
        let pid_file = std::env::temp_dir().join(format!(
            "background-task-{}-{}.pid",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let command = format!(
            "sleep 30 & child=$!; printf '%s' \"$child\" > '{}'; wait \"$child\"",
            pid_file.display()
        );
        let job = manager.spawn_background(&command).await.unwrap();

        let pid = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if let Ok(value) = tokio::fs::read_to_string(&pid_file).await {
                    break value;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("child did not write its PID");
        drop(manager);

        let process_path = std::path::PathBuf::from(format!("/proc/{}", pid.trim()));
        tokio::time::timeout(Duration::from_secs(3), async {
            while process_path.exists() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("background child survived manager drop");
        let _ = tokio::fs::remove_file(pid_file).await;
        assert_eq!(job.status, BackgroundJobStatus::Running);
    }

    #[derive(Clone, Default)]
    struct HookCapture(Arc<std::sync::Mutex<Vec<String>>>);

    #[async_trait]
    impl NativeHook for HookCapture {
        async fn execute(&self, context: HookContext) -> anyhow::Result<HookResponse> {
            self.0.lock().unwrap().push(context.event);
            Ok(HookResponse::default())
        }
    }

    fn capture_hooks() -> (Arc<HookDispatcher>, Arc<std::sync::Mutex<Vec<String>>>) {
        let captured = Arc::new(std::sync::Mutex::new(Vec::new()));
        let events = [
            HookEvent::BackgroundSpawned,
            HookEvent::BackgroundCompleted,
            HookEvent::BackgroundTimedOut,
            HookEvent::BackgroundFailed,
            HookEvent::BackgroundCancelled,
            HookEvent::Error,
        ];
        let rules = events
            .into_iter()
            .enumerate()
            .map(|(index, event)| HookRule {
                id: format!("background-test-{index}"),
                name: format!("capture-{}", event.as_name()),
                event,
                matcher: HookMatcher::All,
                timeout_ms: 1000,
                failure_mode: FailureMode::FailOpen,
                backend: HookBackend::Native {
                    name: "capture".to_owned(),
                },
            })
            .collect();
        let mut native = NativeHookRegistry::default();
        native.register("capture", HookCapture(Arc::clone(&captured)));
        let hooks = HookDispatcher::from_config(HookConfig { rules }).with_native(native);
        (Arc::new(hooks), captured)
    }

    #[tokio::test]
    async fn lifecycle_and_error_events_are_dispatched_for_each_terminal_outcome() {
        let (hooks, captured) = capture_hooks();
        let manager = Arc::new(
            BackgroundManager::with_hooks(
                BackgroundConfig {
                    enabled: true,
                    max_concurrent_jobs: 4,
                    default_timeout_secs: 1,
                    max_output_bytes: 1024,
                    max_retained_jobs: 100,
                    inject_completions_into_context: true,
                },
                hooks,
            )
            .unwrap(),
        );

        let completed = manager.spawn_background("exit 0").await.unwrap();
        wait_until_terminal(&manager, &completed.id).await;
        let failed = manager.spawn_background("exit 7").await.unwrap();
        wait_until_terminal(&manager, &failed.id).await;
        let timed_out = manager.spawn_background("sleep 30").await.unwrap();
        wait_until_terminal(&manager, &timed_out.id).await;
        let cancelled = manager.spawn_background("sleep 30").await.unwrap();
        manager.cancel_background(&cancelled.id).await.unwrap();
        wait_until_terminal(&manager, &cancelled.id).await;

        let events = captured.lock().unwrap().clone();
        for expected in [
            "BackgroundSpawned",
            "BackgroundCompleted",
            "BackgroundFailed",
            "BackgroundTimedOut",
            "BackgroundCancelled",
            "Error",
        ] {
            assert!(events.iter().any(|event| event == expected), "{events:?}");
        }
    }

    #[tokio::test]
    async fn otel_background_worker_spans_are_parent_linked_and_attributed() {
        use opentelemetry::Value;
        use opentelemetry::trace::TracerProvider as _;
        use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
        use tracing::{Instrument, instrument::WithSubscriber};
        use tracing_subscriber::prelude::*;

        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("background-tests")));
        let manager = test_manager(1, 10, 1024);

        async {
            let parent = tracing::info_span!("tool.background.run", tool.name = "background_run");
            let job = manager
                .spawn_background("printf 'otel'")
                .instrument(parent.clone())
                .await
                .unwrap();
            wait_until_terminal(&manager, &job.id).await;
            tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    if exporter
                        .get_finished_spans()
                        .unwrap()
                        .iter()
                        .any(|span| span.name == "background.job")
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("background worker span did not finish");
            drop(parent);
        }
        .with_subscriber(subscriber)
        .await;
        provider.force_flush().unwrap();

        let spans = exporter.get_finished_spans().unwrap();
        let parent = spans
            .iter()
            .find(|span| span.name == "tool.background.run")
            .expect("tool parent span was not exported");
        let worker = spans
            .iter()
            .find(|span| span.name == "background.job")
            .unwrap_or_else(|| {
                panic!("background worker span missing; exported spans: {spans:#?}")
            });
        assert_eq!(
            worker.span_context.trace_id(),
            parent.span_context.trace_id()
        );
        let by_span_id = spans
            .iter()
            .map(|span| (span.span_context.span_id(), span))
            .collect::<std::collections::HashMap<_, _>>();
        let mut ancestor_id = worker.parent_span_id;
        let mut has_tool_parent = false;
        while let Some(ancestor) = by_span_id.get(&ancestor_id) {
            if ancestor.span_context.span_id() == parent.span_context.span_id() {
                has_tool_parent = true;
                break;
            }
            ancestor_id = ancestor.parent_span_id;
        }
        assert!(
            has_tool_parent,
            "background worker is not linked to tool span"
        );
        for key in [
            "bg.id",
            "bg.command",
            "bg.status",
            "bg.exit_code",
            "bg.duration_ms",
            "bg.timed_out",
        ] {
            assert!(
                worker
                    .attributes
                    .iter()
                    .any(|attribute| attribute.key.as_str() == key),
                "worker span omitted {key}; attributes: {:?}",
                worker.attributes
            );
        }
        assert!(worker.attributes.iter().any(|attribute| {
            attribute.key.as_str() == "bg.status"
                && matches!(&attribute.value, Value::String(value) if value.as_str() == "completed")
        }));
        assert!(worker.attributes.iter().any(|attribute| {
            attribute.key.as_str() == "bg.exit_code"
                && matches!(&attribute.value, Value::I64(value) if *value == 0)
        }));
    }
}
use std::{
    collections::{BTreeMap, VecDeque},
    fs,
    io::ErrorKind,
    path::Path,
    process::Stdio,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    process::{Child, Command},
    sync::{Notify, oneshot},
};
use tracing::{Instrument, error, info, instrument, instrument::WithSubscriber, warn};

use crate::{
    hooks::{HookContext, HookDispatcher, HookEvent},
    types::toon_table,
};

/// Validated bounds and feature switches for background shell jobs.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct BackgroundConfig {
    /// Enables background command execution.
    pub enabled: bool,
    /// Maximum number of running jobs, including startup reservations.
    pub max_concurrent_jobs: usize,
    /// Per-job execution timeout in seconds.
    pub default_timeout_secs: u64,
    /// Maximum combined stdout and stderr bytes retained for a job.
    pub max_output_bytes: usize,
    /// Maximum number of active and terminal job records retained.
    pub max_retained_jobs: usize,
    /// Whether terminal job notifications are added to each agent turn's context.
    pub inject_completions_into_context: bool,
}

impl BackgroundConfig {
    /// Loads strict RON configuration, or returns validated defaults if the file is absent.
    #[instrument(
        name = "background.config.load",
        skip(path),
        fields(
            bg.backend = "tokio_process",
            bg.operation = "config_load",
            bg.outcome = tracing::field::Empty
        )
    )]
    pub fn load_or_default(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let contents = match fs::read_to_string(path) {
            Ok(contents) => contents,
            Err(error) if error.kind() == ErrorKind::NotFound => {
                let config = Self::default();
                config.validate()?;
                tracing::Span::current().record("bg.outcome", "defaults");
                info!(
                    bg.backend = "tokio_process",
                    bg.operation = "config_load",
                    config_path = %path.display(),
                    bg.outcome = "defaults",
                    "Background task config missing; using validated defaults"
                );
                return Ok(config);
            }
            Err(error) => {
                tracing::Span::current().record("bg.outcome", "error");
                error!(
                    config_path = %path.display(),
                    error = %error,
                    "Failed to read background task configuration"
                );
                return Err(error).with_context(|| {
                    format!("Failed to read background config {}", path.display())
                });
            }
        };
        let config: Self = match ron::from_str(&contents) {
            Ok(config) => config,
            Err(error) => {
                tracing::Span::current().record("bg.outcome", "error");
                tracing::error!(
                    config_path = %path.display(),
                    error = %error,
                    "Failed to parse background task configuration"
                );
                return Err(error).with_context(|| {
                    format!("Failed to parse background config {}", path.display())
                });
            }
        };
        if let Err(error) = config.validate() {
            tracing::Span::current().record("bg.outcome", "invalid");
            tracing::error!(
                config_path = %path.display(),
                error = %error,
                "Background task configuration validation failed"
            );
            return Err(error)
                .with_context(|| format!("Invalid background config {}", path.display()));
        }
        tracing::Span::current().record("bg.outcome", "loaded");
        info!(
            bg.backend = "tokio_process",
            bg.operation = "config_load",
            config_path = %path.display(),
            bg.outcome = "loaded",
            "Background task configuration loaded"
        );
        Ok(config)
    }

    /// Validates configured bounds before the manager starts.
    pub fn validate(&self) -> Result<()> {
        if !(1..=64).contains(&self.max_concurrent_jobs) {
            bail!("max_concurrent_jobs must be between 1 and 64");
        }
        if !(1..=86_400).contains(&self.default_timeout_secs) {
            bail!("default_timeout_secs must be between 1 and 86400");
        }
        if !(1..=10_485_760).contains(&self.max_output_bytes) {
            bail!("max_output_bytes must be between 1 and 10485760");
        }
        if !(1..=10_000).contains(&self.max_retained_jobs) {
            bail!("max_retained_jobs must be between 1 and 10000");
        }
        Ok(())
    }
}

impl Default for BackgroundConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_concurrent_jobs: 4,
            default_timeout_secs: 300,
            max_output_bytes: 65_536,
            max_retained_jobs: 100,
            inject_completions_into_context: true,
        }
    }
}

/// Terminal and active states of a background shell job.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
pub enum BackgroundJobStatus {
    /// The process has started and has not reached a terminal state.
    Running,
    /// The command exited successfully.
    Completed,
    /// The command failed or output capture failed.
    Failed,
    /// The configured execution timeout elapsed.
    TimedOut,
    /// A caller or manager shutdown requested cancellation.
    Cancelled,
}

impl BackgroundJobStatus {
    /// Returns the stable lowercase status used in TOON output and telemetry.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::TimedOut => "timed_out",
            Self::Cancelled => "cancelled",
        }
    }

    /// Returns whether the status is terminal.
    pub fn is_terminal(self) -> bool {
        self != Self::Running
    }
}

/// A retained background process result and its bounded output.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct BackgroundJob {
    /// Unique manager-generated background job identifier.
    pub id: String,
    /// Shell command submitted to the manager.
    pub command: String,
    /// Current or terminal job state.
    pub status: BackgroundJobStatus,
    /// Process exit code, if one was reported by the operating system.
    pub exit_code: Option<i32>,
    /// Retained standard output.
    pub stdout: String,
    /// Retained standard error.
    pub stderr: String,
    /// Elapsed process time in milliseconds.
    pub duration_ms: u64,
    /// Whether termination was caused by the configured timeout.
    pub timed_out: bool,
    /// Whether output exceeded the configured retention limit.
    pub output_truncated: bool,
}

struct JobEntry {
    snapshot: BackgroundJob,
    cancel: Option<oneshot::Sender<()>>,
}

#[derive(Default)]
struct ManagerState {
    active_jobs: usize,
    reserved_jobs: usize,
    jobs: BTreeMap<String, JobEntry>,
    job_order: VecDeque<String>,
    completed_notifications: VecDeque<String>,
}

struct BackgroundInner {
    config: BackgroundConfig,
    hooks: Arc<HookDispatcher>,
    state: Mutex<ManagerState>,
    changed: Notify,
    next_id: AtomicU64,
}

impl Drop for BackgroundInner {
    fn drop(&mut self) {
        match self.state.get_mut() {
            Ok(state) => {
                for entry in state.jobs.values_mut() {
                    if let Some(cancel) = entry.cancel.take() {
                        let _ = cancel.send(());
                    }
                }
            }
            Err(error) => {
                error!(error = %error, "Background job state was poisoned during manager shutdown");
            }
        }
    }
}

/// Thread-safe manager for bounded asynchronous shell jobs.
pub struct BackgroundManager {
    inner: Arc<BackgroundInner>,
}

impl BackgroundManager {
    /// Creates a manager with validated settings and no configured hooks.
    pub fn new(config: BackgroundConfig) -> Result<Self> {
        Self::with_hooks(config, Arc::new(HookDispatcher::disabled()))
    }

    #[instrument(
        name = "background.manager.initialize",
        skip(config, hooks),
        fields(
            bg.backend = "tokio_process",
            bg.operation = "initialize",
            bg.outcome = tracing::field::Empty
        )
    )]
    pub(crate) fn with_hooks(config: BackgroundConfig, hooks: Arc<HookDispatcher>) -> Result<Self> {
        if let Err(error) = config.validate() {
            tracing::Span::current().record("bg.outcome", "invalid");
            tracing::error!(error = %error, "Background manager configuration is invalid");
            return Err(error);
        }
        tracing::Span::current().record("bg.outcome", "success");
        info!(
            bg.backend = "tokio_process",
            bg.operation = "initialize",
            bg.outcome = "success",
            "Background manager initialized"
        );
        Ok(Self {
            inner: Arc::new(BackgroundInner {
                config,
                hooks,
                state: Mutex::new(ManagerState::default()),
                changed: Notify::new(),
                next_id: AtomicU64::new(1),
            }),
        })
    }

    /// Returns whether command execution is enabled by configuration.
    pub fn is_enabled(&self) -> bool {
        self.inner.config.enabled
    }

    /// Returns whether terminal notifications should be injected into agent turns.
    pub fn inject_completions_into_context(&self) -> bool {
        self.inner.config.inject_completions_into_context
    }

    /// Starts a shell command asynchronously and returns its running job record.
    #[instrument(
        name = "background.manager.spawn",
        skip(self),
        fields(
            bg.backend = "tokio_process",
            bg.operation = "spawn",
            bg.id = tracing::field::Empty,
            bg.command = %command,
            bg.status = tracing::field::Empty,
            bg.count = tracing::field::Empty,
            bg.exit_code = tracing::field::Empty,
            bg.duration_ms = tracing::field::Empty,
            bg.timed_out = false,
            bg.outcome = tracing::field::Empty
        )
    )]
    pub async fn spawn_background(&self, command: &str) -> Result<BackgroundJob> {
        let started_at = Instant::now();
        let command = command.trim();
        if !self.inner.config.enabled {
            let message = "Background task execution is disabled by configuration";
            self.dispatch_error(None, "spawn", message).await;
            tracing::Span::current().record("bg.outcome", "disabled");
            bail!(message);
        }
        if command.is_empty() {
            self.dispatch_error(None, "spawn", "Background command must not be empty")
                .await;
            tracing::Span::current().record("bg.outcome", "error");
            bail!("Background command must not be empty");
        }
        if command.len() > 16_384 {
            self.dispatch_error(None, "spawn", "Background command exceeds 16384 bytes")
                .await;
            tracing::Span::current().record("bg.outcome", "error");
            bail!("Background command exceeds 16384 bytes");
        }

        let reservation_error = {
            let mut state = self.lock_state("reserve")?;
            while state.jobs.len() + state.reserved_jobs >= self.inner.config.max_retained_jobs {
                let oldest_terminal = state.job_order.iter().find_map(|id| {
                    state
                        .jobs
                        .get(id)
                        .filter(|entry| entry.snapshot.status.is_terminal())
                        .map(|_| id.clone())
                });
                let Some(oldest_terminal) = oldest_terminal else {
                    break;
                };
                state.jobs.remove(&oldest_terminal);
                state.job_order.retain(|id| id != &oldest_terminal);
                state
                    .completed_notifications
                    .retain(|id| id != &oldest_terminal);
            }
            if state.active_jobs >= self.inner.config.max_concurrent_jobs {
                Some(format!(
                    "Background concurrency limit reached ({})",
                    self.inner.config.max_concurrent_jobs
                ))
            } else if state.jobs.len() + state.reserved_jobs >= self.inner.config.max_retained_jobs
            {
                Some(format!(
                    "Background retained-job limit reached ({})",
                    self.inner.config.max_retained_jobs
                ))
            } else {
                state.active_jobs += 1;
                state.reserved_jobs += 1;
                None
            }
        };
        if let Some(message) = reservation_error {
            tracing::Span::current().record("bg.outcome", "rejected");
            self.dispatch_error(None, "spawn", &message).await;
            bail!(message);
        }

        let id = format!(
            "bg-{}-{:08x}",
            std::process::id(),
            self.inner.next_id.fetch_add(1, Ordering::Relaxed)
        );
        tracing::Span::current().record("bg.id", id.as_str());

        let mut process = Command::new("bash");
        process
            .args(["-lc", command])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        #[cfg(unix)]
        process.process_group(0);
        let mut child = match process.spawn() {
            Ok(child) => child,
            Err(error) => {
                self.release_reservation();
                let message = format!("Failed to spawn background command: {error}");
                self.dispatch_error(Some(&id), "spawn", &message).await;
                tracing::Span::current().record("bg.outcome", "error");
                error!(bg.id = %id, error = %error, "Background command spawn failed");
                return Err(error).context("Failed to spawn background command");
            }
        };
        let stdout = match child.stdout.take() {
            Some(stdout) => stdout,
            None => {
                cleanup_spawn_failure(&mut child).await;
                self.release_reservation();
                let message = "Background command stdout pipe is unavailable";
                self.dispatch_error(Some(&id), "spawn", message).await;
                tracing::Span::current().record("bg.outcome", "error");
                bail!(message);
            }
        };
        let stderr = match child.stderr.take() {
            Some(stderr) => stderr,
            None => {
                cleanup_spawn_failure(&mut child).await;
                self.release_reservation();
                let message = "Background command stderr pipe is unavailable";
                self.dispatch_error(Some(&id), "spawn", message).await;
                tracing::Span::current().record("bg.outcome", "error");
                bail!(message);
            }
        };

        let job = BackgroundJob {
            id: id.clone(),
            command: command.to_owned(),
            status: BackgroundJobStatus::Running,
            exit_code: None,
            stdout: String::new(),
            stderr: String::new(),
            duration_ms: 0,
            timed_out: false,
            output_truncated: false,
        };
        let (cancel, cancel_rx) = oneshot::channel();
        let (start, start_rx) = oneshot::channel();
        {
            let mut state = self.lock_state("spawn")?;
            if state.reserved_jobs == 0 {
                error!(bg.id = %job.id, "Background retained-job reservation underflow");
            } else {
                state.reserved_jobs -= 1;
            }
            state.job_order.push_back(id.clone());
            state.jobs.insert(
                id.clone(),
                JobEntry {
                    snapshot: job.clone(),
                    cancel: Some(cancel),
                },
            );
        }
        let parent = tracing::Span::current();
        let worker_span = tracing::info_span!(
            parent: &parent,
            "background.job",
            bg.id = %id,
            bg.command = %command,
            bg.operation = "run",
            bg.status = "running",
            bg.exit_code = tracing::field::Empty,
            bg.duration_ms = tracing::field::Empty,
            bg.timed_out = false,
            bg.outcome = tracing::field::Empty
        );
        let inner = Arc::downgrade(&self.inner);
        let hooks = Arc::clone(&self.inner.hooks);
        let timeout = Duration::from_secs(self.inner.config.default_timeout_secs);
        let max_output_bytes = self.inner.config.max_output_bytes;
        let subscriber = tracing::dispatcher::get_default(|dispatch| dispatch.clone());
        tokio::spawn(
            run_background_job(
                inner,
                hooks,
                id,
                command.to_owned(),
                child,
                stdout,
                stderr,
                cancel_rx,
                start_rx,
                timeout,
                max_output_bytes,
                worker_span.clone(),
            )
            .instrument(worker_span)
            .with_subscriber(subscriber),
        );
        self.dispatch_lifecycle(HookEvent::BackgroundSpawned, &job, "spawn")
            .await;
        let _ = start.send(());
        let duration_ms = elapsed_ms(started_at);
        tracing::Span::current().record("bg.duration_ms", duration_ms);
        tracing::Span::current().record("bg.status", "running");
        tracing::Span::current().record("bg.count", 1i64);
        tracing::Span::current().record("bg.outcome", "started");
        info!(bg.id = %job.id, bg.duration_ms = duration_ms, bg.outcome = "started", "Background command started");
        Ok(job)
    }

    /// Returns one retained job by ID, or `None` when it is not retained.
    #[instrument(
        name = "background.manager.check",
        skip(self, id),
        fields(bg.backend = "tokio_process", bg.operation = "check", bg.id = %id, bg.count = tracing::field::Empty, bg.status = tracing::field::Empty, bg.exit_code = tracing::field::Empty, bg.duration_ms = tracing::field::Empty, bg.timed_out = tracing::field::Empty, bg.outcome = tracing::field::Empty)
    )]
    pub fn check_background(&self, id: &str) -> Result<Option<BackgroundJob>> {
        let started_at = Instant::now();
        let state = self.lock_state("check")?;
        let job = state.jobs.get(id).map(|entry| entry.snapshot.clone());
        tracing::Span::current().record("bg.count", i64::from(job.is_some()));
        tracing::Span::current().record("bg.duration_ms", elapsed_ms(started_at));
        if let Some(job) = &job {
            tracing::Span::current().record("bg.status", job.status.as_str());
            if let Some(exit_code) = job.exit_code {
                tracing::Span::current().record("bg.exit_code", i64::from(exit_code));
            }
            tracing::Span::current().record("bg.timed_out", job.timed_out);
        }
        tracing::Span::current().record(
            "bg.outcome",
            if job.is_some() { "found" } else { "missing" },
        );
        Ok(job)
    }

    /// Lists all retained running and terminal jobs.
    #[instrument(
        name = "background.manager.list",
        skip(self),
        fields(bg.backend = "tokio_process", bg.operation = "list", bg.count = tracing::field::Empty, bg.duration_ms = tracing::field::Empty, bg.outcome = tracing::field::Empty)
    )]
    pub fn list_background(&self) -> Result<Vec<BackgroundJob>> {
        let started_at = Instant::now();
        let state = self.lock_state("list")?;
        let jobs = state
            .jobs
            .values()
            .map(|entry| entry.snapshot.clone())
            .collect::<Vec<_>>();
        tracing::Span::current().record("bg.count", jobs.len());
        tracing::Span::current().record("bg.duration_ms", elapsed_ms(started_at));
        tracing::Span::current().record("bg.outcome", "success");
        Ok(jobs)
    }

    /// Cancels a running process and waits for its terminal state.
    #[instrument(
        name = "background.manager.cancel",
        skip(self, id),
        fields(bg.backend = "tokio_process", bg.operation = "cancel", bg.id = %id, bg.status = tracing::field::Empty, bg.duration_ms = tracing::field::Empty, bg.timed_out = tracing::field::Empty, bg.outcome = tracing::field::Empty)
    )]
    pub async fn cancel_background(&self, id: &str) -> Result<bool> {
        let started_at = Instant::now();
        let cancel = {
            let mut state = self.lock_state("cancel")?;
            let Some(entry) = state.jobs.get_mut(id) else {
                tracing::Span::current().record("bg.duration_ms", elapsed_ms(started_at));
                tracing::Span::current().record("bg.outcome", "missing");
                return Ok(false);
            };
            if entry.snapshot.status.is_terminal() {
                tracing::Span::current().record("bg.status", entry.snapshot.status.as_str());
                tracing::Span::current().record("bg.timed_out", entry.snapshot.timed_out);
                tracing::Span::current().record("bg.duration_ms", elapsed_ms(started_at));
                tracing::Span::current().record("bg.outcome", "already_terminal");
                return Ok(false);
            }
            entry.cancel.take()
        };
        let Some(cancel) = cancel else {
            tracing::Span::current().record("bg.duration_ms", elapsed_ms(started_at));
            tracing::Span::current().record("bg.outcome", "already_requested");
            return Ok(false);
        };
        if cancel.send(()).is_err() {
            tracing::Span::current().record("bg.duration_ms", elapsed_ms(started_at));
            tracing::Span::current().record("bg.outcome", "already_finished");
            return Ok(false);
        }

        loop {
            let notified = self.inner.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(job) = self.check_background(id)?
                && job.status.is_terminal()
            {
                let duration_ms = elapsed_ms(started_at);
                tracing::Span::current().record("bg.status", job.status.as_str());
                tracing::Span::current().record("bg.timed_out", job.timed_out);
                tracing::Span::current().record("bg.duration_ms", duration_ms);
                tracing::Span::current().record("bg.outcome", "cancelled");
                return Ok(job.status == BackgroundJobStatus::Cancelled);
            }
            notified.await;
        }
    }

    /// Drains terminal notifications once, in completion order.
    #[instrument(
        name = "background.manager.drain_notifications",
        skip(self),
        fields(bg.backend = "tokio_process", bg.operation = "drain_notifications", bg.count = tracing::field::Empty, bg.duration_ms = tracing::field::Empty, bg.outcome = tracing::field::Empty)
    )]
    pub fn drain_notifications(&self) -> Result<Vec<BackgroundJob>> {
        let started_at = Instant::now();
        let mut state = self.lock_state("drain_notifications")?;
        let mut jobs = Vec::new();
        while let Some(id) = state.completed_notifications.pop_front() {
            if let Some(entry) = state.jobs.get(&id) {
                jobs.push(entry.snapshot.clone());
            }
        }
        tracing::Span::current().record("bg.count", jobs.len());
        tracing::Span::current().record("bg.duration_ms", elapsed_ms(started_at));
        tracing::Span::current().record("bg.outcome", "success");
        Ok(jobs)
    }

    fn lock_state(&self, operation: &str) -> Result<std::sync::MutexGuard<'_, ManagerState>> {
        self.inner.state.lock().map_err(|error| {
            error!(
                bg.operation = operation,
                error = %error,
                "Background task state lock failed"
            );
            anyhow::anyhow!("Background task state lock failed: {error}")
        })
    }

    fn release_reservation(&self) {
        match self.inner.state.lock() {
            Ok(mut state) => {
                if state.active_jobs == 0 {
                    error!("Background active-job reservation underflow");
                } else {
                    state.active_jobs -= 1;
                }
                if state.reserved_jobs == 0 {
                    error!("Background retained-job reservation underflow");
                } else {
                    state.reserved_jobs -= 1;
                }
                self.inner.changed.notify_waiters();
            }
            Err(error) => {
                error!(error = %error, "Failed to release background job reservation");
            }
        }
    }

    async fn dispatch_lifecycle(&self, event: HookEvent, job: &BackgroundJob, operation: &str) {
        dispatch_background_event(&self.inner.hooks, event, job, operation).await;
    }

    async fn dispatch_error(&self, id: Option<&str>, operation: &str, message: &str) {
        let context = toon_table(
            "background_error",
            &["id", "operation", "error"],
            &[
                id.unwrap_or_default().to_owned(),
                operation.to_owned(),
                message.to_owned(),
            ],
        );
        self.inner
            .hooks
            .dispatch(HookContext {
                event: HookEvent::Error.as_name().to_owned(),
                tool_name: Some("background_run".to_owned()),
                tool_input: Some(context),
                tool_output: Some(message.to_owned()),
                prompt: None,
                subagent_name: None,
                recovery: None,
            })
            .await;
        error!(
            bg.backend = "tokio_process",
            bg.operation = operation,
            bg.id = id.unwrap_or(""),
            bg.outcome = "error",
            error = message,
            "Background task operation failed"
        );
    }
}

struct OutputBudget {
    remaining: AtomicUsize,
    truncated: AtomicBool,
}

impl OutputBudget {
    fn reserve(&self, requested: usize) -> usize {
        let mut remaining = self.remaining.load(Ordering::Relaxed);
        loop {
            let reserved = remaining.min(requested);
            match self.remaining.compare_exchange_weak(
                remaining,
                remaining - reserved,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    if reserved < requested {
                        self.truncated.store(true, Ordering::Relaxed);
                    }
                    return reserved;
                }
                Err(current) => remaining = current,
            }
        }
    }
}

async fn capture_output<R>(mut reader: R, budget: Arc<OutputBudget>) -> Result<String>
where
    R: AsyncRead + Unpin,
{
    let mut captured = Vec::new();
    let mut buffer = [0; 8192];
    loop {
        let read = reader
            .read(&mut buffer)
            .await
            .context("Failed to read background command output")?;
        if read == 0 {
            break;
        }
        let reserved = budget.reserve(read);
        captured.extend_from_slice(&buffer[..reserved]);
    }
    Ok(String::from_utf8_lossy(&captured).into_owned())
}

#[allow(clippy::too_many_arguments)]
async fn run_background_job(
    inner: Weak<BackgroundInner>,
    hooks: Arc<HookDispatcher>,
    id: String,
    command: String,
    mut child: Child,
    stdout: tokio::process::ChildStdout,
    stderr: tokio::process::ChildStderr,
    mut cancel: oneshot::Receiver<()>,
    mut start: oneshot::Receiver<()>,
    timeout: Duration,
    max_output_bytes: usize,
    worker_span: tracing::Span,
) {
    let started_at = Instant::now();
    let budget = Arc::new(OutputBudget {
        remaining: AtomicUsize::new(max_output_bytes),
        truncated: AtomicBool::new(false),
    });
    let stdout_task = tokio::spawn(capture_output(stdout, Arc::clone(&budget)));
    let stderr_task = tokio::spawn(capture_output(stderr, Arc::clone(&budget)));

    let mut timed_out = false;
    let mut cancelled = false;
    let process_result = tokio::select! {
        started = &mut start => {
            if started.is_ok() {
                tokio::select! {
                    result = child.wait() => result.context("Failed to wait for background command"),
                    _ = tokio::time::sleep(timeout) => {
                        timed_out = true;
                        terminate_child_tree(&mut child).await
                    }
                    _ = &mut cancel => {
                        cancelled = true;
                        terminate_child_tree(&mut child).await
                    }
                }
            } else {
                cancelled = true;
                terminate_child_tree(&mut child).await
            }
        }
        _ = &mut cancel => {
            cancelled = true;
            terminate_child_tree(&mut child).await
        }
    };

    let (stdout, stdout_failed) = match stdout_task.await {
        Ok(Ok(output)) => (output, false),
        Ok(Err(error)) => {
            error!(bg.id = %id, error = %error, "Failed to capture background stdout");
            (String::new(), true)
        }
        Err(error) => {
            error!(bg.id = %id, error = %error, "Background stdout reader task failed");
            (String::new(), true)
        }
    };
    let (stderr, stderr_failed) = match stderr_task.await {
        Ok(Ok(output)) => (output, false),
        Ok(Err(error)) => {
            error!(bg.id = %id, error = %error, "Failed to capture background stderr");
            (String::new(), true)
        }
        Err(error) => {
            error!(bg.id = %id, error = %error, "Background stderr reader task failed");
            (String::new(), true)
        }
    };
    let duration_ms = elapsed_ms(started_at);
    let exit_code = process_result
        .as_ref()
        .ok()
        .and_then(std::process::ExitStatus::code);
    if let Err(error) = &process_result {
        error!(bg.id = %id, error = %error, "Background process wait or termination failed");
    }
    let (status, outcome) = if timed_out {
        (BackgroundJobStatus::TimedOut, "timed_out")
    } else if cancelled {
        (BackgroundJobStatus::Cancelled, "cancelled")
    } else if process_result.as_ref().is_ok_and(|status| status.success())
        && !stdout_failed
        && !stderr_failed
    {
        (BackgroundJobStatus::Completed, "completed")
    } else {
        (BackgroundJobStatus::Failed, "failed")
    };
    let mut job = BackgroundJob {
        id: id.clone(),
        command: command.clone(),
        status,
        exit_code,
        stdout,
        stderr,
        duration_ms,
        timed_out,
        output_truncated: budget.truncated.load(Ordering::Relaxed),
    };

    worker_span.record("bg.status", job.status.as_str());
    if let Some(exit_code) = job.exit_code {
        worker_span.record("bg.exit_code", i64::from(exit_code));
    }
    worker_span.record("bg.duration_ms", job.duration_ms);
    worker_span.record("bg.timed_out", job.timed_out);
    worker_span.record("bg.outcome", outcome);

    if let Some(inner) = inner.upgrade() {
        match inner.state.lock() {
            Ok(mut state) => {
                if let Some(entry) = state.jobs.get_mut(&id) {
                    entry.snapshot = job.clone();
                    entry.cancel = None;
                    state.completed_notifications.push_back(id.clone());
                }
                if state.active_jobs == 0 {
                    error!(bg.id = %id, "Background active-job count underflow at completion");
                } else {
                    state.active_jobs -= 1;
                }
                inner.changed.notify_waiters();
            }
            Err(error) => {
                error!(bg.id = %id, error = %error, "Failed to update background job state");
                job.status = BackgroundJobStatus::Failed;
            }
        }
    }

    let event = match job.status {
        BackgroundJobStatus::Completed => HookEvent::BackgroundCompleted,
        BackgroundJobStatus::Failed => HookEvent::BackgroundFailed,
        BackgroundJobStatus::TimedOut => HookEvent::BackgroundTimedOut,
        BackgroundJobStatus::Cancelled => HookEvent::BackgroundCancelled,
        BackgroundJobStatus::Running => {
            error!(bg.id = %id, "Background job reached terminal handling while still running");
            return;
        }
    };
    dispatch_background_event(&hooks, event, &job, "run").await;
    if matches!(
        job.status,
        BackgroundJobStatus::Failed | BackgroundJobStatus::TimedOut
    ) {
        let message = if job.timed_out {
            "Background command timed out"
        } else {
            "Background command exited unsuccessfully or output capture failed"
        };
        let payload = toon_table(
            "background_error",
            &["id", "operation", "error"],
            &[job.id.clone(), "run".to_owned(), message.to_owned()],
        );
        hooks
            .dispatch(HookContext {
                event: HookEvent::Error.as_name().to_owned(),
                tool_name: Some("background_run".to_owned()),
                tool_input: Some(payload),
                tool_output: Some(message.to_owned()),
                prompt: None,
                subagent_name: None,
                recovery: None,
            })
            .await;
    }
    info!(
        bg.backend = "tokio_process",
        bg.operation = "run",
        bg.id = %job.id,
        bg.status = job.status.as_str(),
        bg.exit_code = job.exit_code.unwrap_or(-1),
        bg.duration_ms = job.duration_ms,
        bg.timed_out = job.timed_out,
        bg.outcome = outcome,
        "Background command finished"
    );
}

async fn dispatch_background_event(
    hooks: &HookDispatcher,
    event: HookEvent,
    job: &BackgroundJob,
    operation: &str,
) {
    let payload = toon_table(
        "background_event",
        &[
            "id",
            "operation",
            "status",
            "exit_code",
            "duration_ms",
            "timed_out",
            "output_truncated",
        ],
        &[
            job.id.clone(),
            operation.to_owned(),
            job.status.as_str().to_owned(),
            job.exit_code
                .map_or_else(String::new, |code| code.to_string()),
            job.duration_ms.to_string(),
            job.timed_out.to_string(),
            job.output_truncated.to_string(),
        ],
    );
    hooks
        .dispatch(HookContext {
            event: event.as_name().to_owned(),
            tool_name: Some("background_run".to_owned()),
            tool_input: Some(payload),
            tool_output: None,
            prompt: None,
            subagent_name: None,
            recovery: None,
        })
        .await;
    info!(
        bg.backend = "tokio_process",
        bg.operation = operation,
        bg.id = %job.id,
        bg.status = job.status.as_str(),
        bg.exit_code = job.exit_code.unwrap_or(-1),
        bg.duration_ms = job.duration_ms,
        bg.timed_out = job.timed_out,
        bg.outcome = event.as_name(),
        "Background lifecycle event dispatched"
    );
}

fn elapsed_ms(started_at: Instant) -> u64 {
    started_at
        .elapsed()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}

pub(crate) fn format_notifications(jobs: &[BackgroundJob]) -> String {
    let columns = [
        "id",
        "status",
        "command",
        "exit_code",
        "duration_ms",
        "timed_out",
        "stdout",
        "stderr",
    ];
    let column_list = columns.join(",");
    if jobs.is_empty() {
        return format!("background_notifications[0]{{{column_list}}}:");
    }
    let rows = jobs
        .iter()
        .map(|job| {
            toon_table(
                "background_notification",
                &columns,
                &[
                    job.id.clone(),
                    job.status.as_str().to_owned(),
                    job.command.clone(),
                    job.exit_code
                        .map_or_else(String::new, |code| code.to_string()),
                    job.duration_ms.to_string(),
                    job.timed_out.to_string(),
                    job.stdout.clone(),
                    job.stderr.clone(),
                ],
            )
            .split_once('\n')
            .map(|(_, row)| row.to_owned())
            .unwrap_or_default()
        })
        .collect::<Vec<_>>()
        .join("\n");
    format!(
        "background_notifications[{}]{{{column_list}}}:\n{rows}",
        jobs.len()
    )
}

async fn terminate_child_tree(child: &mut Child) -> Result<std::process::ExitStatus> {
    #[cfg(unix)]
    if let Some(process_group_id) = child.id() {
        signal_process_group(process_group_id, "TERM").await?;
        tokio::time::sleep(Duration::from_millis(50)).await;
        signal_process_group(process_group_id, "KILL").await?;
    }
    if child
        .try_wait()
        .context("Failed to check background child status")?
        .is_none()
    {
        child
            .start_kill()
            .context("Failed to terminate background child")?;
    }
    child
        .wait()
        .await
        .context("Failed to reap terminated background child")
}

async fn cleanup_spawn_failure(child: &mut Child) {
    if let Err(error) = child.start_kill() {
        warn!(error = %error, "Failed to kill background child after pipe setup failure");
    }
    if let Err(error) = child.wait().await {
        error!(error = %error, "Failed to reap background child after pipe setup failure");
    }
}

#[cfg(unix)]
async fn signal_process_group(process_group_id: u32, signal: &str) -> Result<()> {
    let command = format!("kill -{signal} -- -{process_group_id}");
    let status = Command::new("bash")
        .args(["-c", &command])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .await
        .context("Failed to signal background process group")?;
    if !status.success() {
        warn!(
            process_group_id,
            signal, "Background process group signal found no live members"
        );
    }
    Ok(())
}
