//! Scheduled and recurring task execution.

pub mod config;

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    path::Path,
    sync::{Arc, Mutex},
};

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use chrono::{DateTime, SecondsFormat, Utc};
use cron::Schedule;
use serde::{Deserialize, Serialize};
use std::str::FromStr;
use tracing::{Instrument, instrument};

use crate::hooks::{HookContext, HookDispatcher, HookEvent};

use config::{CronConfig, MisfirePolicy};

/// A scheduled execution target.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub enum CronAction {
    /// Capture a bounded prompt for a future agent turn.
    Prompt(String),
    /// Invoke an allowed agent tool through the ToolRegistry.
    Tool { name: String, payload: String },
    /// Run a shell command through the configured background execution path.
    BackgroundShell(String),
    /// Record and observe the occurrence without side effects.
    Noop,
}

#[cfg(test)]
mod otel_cron_tests {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use async_trait::async_trait;
    use chrono::Utc;
    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
    use tracing::instrument::WithSubscriber;
    use tracing_subscriber::prelude::*;

    use super::*;
    use crate::{
        hooks::{
            HookConfig, HookDispatcher,
            config::{FailureMode, HookBackend, HookMatcher, HookRule},
            dispatcher::{NativeHook, NativeHookRegistry},
            runner::{HookContext, HookResponse},
        },
        test_telemetry::run_test_case,
    };

    fn test_config() -> CronConfig {
        CronConfig {
            persist_state_path: std::env::temp_dir().join(format!(
                "cron-otel-test-{}-{}",
                std::process::id(),
                Utc::now().timestamp_nanos_opt().unwrap_or_default()
            )),
            ..CronConfig::default()
        }
    }

    struct CountingExecutor {
        calls: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl CronJobExecutor for CountingExecutor {
        async fn execute(&self, _action: &CronAction, _timeout_secs: u64) -> Result<String> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(20)).await;
            Ok("ok".to_owned())
        }
    }

    struct FailingExecutor;

    #[async_trait]
    impl CronJobExecutor for FailingExecutor {
        async fn execute(&self, _action: &CronAction, _timeout_secs: u64) -> Result<String> {
            bail!("deterministic executor failure")
        }
    }

    #[derive(Clone, Default)]
    struct CronHookCapture(Arc<std::sync::Mutex<Vec<String>>>);

    #[async_trait]
    impl NativeHook for CronHookCapture {
        async fn execute(&self, context: HookContext) -> anyhow::Result<HookResponse> {
            self.0.lock().unwrap().push(context.event);
            Ok(HookResponse::default())
        }
    }

    fn cron_capture_hooks() -> (Arc<HookDispatcher>, Arc<std::sync::Mutex<Vec<String>>>) {
        let captured = Arc::new(std::sync::Mutex::new(Vec::new()));
        let events = [
            HookEvent::CronRegistered,
            HookEvent::CronUpdated,
            HookEvent::CronDeleted,
            HookEvent::CronPaused,
            HookEvent::CronResumed,
            HookEvent::CronTriggered,
            HookEvent::CronCompleted,
            HookEvent::CronSkipped,
            HookEvent::CronFailed,
        ];
        let rules = events
            .into_iter()
            .enumerate()
            .map(|(index, event)| HookRule {
                id: format!("cron-test-{index}"),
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
        native.register("capture", CronHookCapture(Arc::clone(&captured)));
        let hooks = HookDispatcher::from_config(HookConfig { rules }).with_native(native);
        (Arc::new(hooks), captured)
    }

    #[test]
    fn otel_cron_config_loading_and_invalid_schedule_rejection() {
        run_test_case(
            "cron::otel_cron_config_loading_and_invalid_schedule_rejection",
            || {
                let config = test_config();
                assert!(config.validate().is_ok());
                assert!(
                    ScheduleSpec::Cron("not a cron expression".to_owned())
                        .validate()
                        .is_err()
                );
                assert!(ScheduleSpec::Interval { seconds: 0 }.validate().is_err());
            },
        );
    }

    #[tokio::test]
    async fn otel_cron_pause_resume_trigger_and_drain_notifications() {
        crate::test_telemetry::run_async_test_case(
            "cron::otel_cron_pause_resume_trigger_and_drain_notifications",
            async {
                let scheduler =
                    CronScheduler::with_hooks(test_config(), Arc::new(HookDispatcher::disabled()))
                        .unwrap();
                let job = scheduler
                    .create_job(
                        "daily".to_owned(),
                        "Daily audit".to_owned(),
                        ScheduleSpec::Interval { seconds: 60 },
                        true,
                        "UTC".to_owned(),
                        Some(30),
                        CronAction::Noop,
                    )
                    .unwrap();

                assert_eq!(scheduler.pause_job(&job.id).unwrap().enabled, false);
                assert_eq!(scheduler.resume_job(&job.id).unwrap().enabled, true);
                let notification = scheduler.trigger_now(&job.id).await.unwrap();
                assert_eq!(notification.status, "completed");
                assert_eq!(scheduler.drain_notifications().unwrap().len(), 1);
                assert!(scheduler.drain_notifications().unwrap().is_empty());
            },
        )
        .await;
    }

    #[tokio::test]
    async fn otel_cron_overlap_prevention_and_misfire_skip() {
        crate::test_telemetry::run_async_test_case(
            "cron::otel_cron_overlap_prevention_and_misfire_skip",
            async {
                let calls = Arc::new(AtomicUsize::new(0));
                let scheduler = Arc::new(
                    CronScheduler::with_hooks(
                        CronConfig {
                            tick_interval_ms: 100,
                            misfire_policy: MisfirePolicy::Skip,
                            persist_state_path: std::env::temp_dir().join(format!(
                                "cron-overlap-otel-{}",
                                Utc::now().timestamp_nanos_opt().unwrap_or_default()
                            )),
                            ..CronConfig::default()
                        },
                        Arc::new(HookDispatcher::disabled()),
                    )
                    .unwrap(),
                );
                scheduler.set_executor(Arc::new(CountingExecutor {
                    calls: Arc::clone(&calls),
                }));
                let job = scheduler
                    .create_job(
                        "overlap".to_owned(),
                        "Overlap guard".to_owned(),
                        ScheduleSpec::Interval { seconds: 1 },
                        true,
                        "UTC".to_owned(),
                        Some(5),
                        CronAction::Noop,
                    )
                    .unwrap();

                let first = scheduler.trigger_now(&job.id);
                let second = scheduler.trigger_now(&job.id);
                let (a, b) = tokio::join!(first, second);
                assert!(a.is_ok() && b.is_ok());
                assert_eq!(calls.load(Ordering::SeqCst), 1);

                if let Ok(mut state) = scheduler.inner.state.lock() {
                    if let Some(job) = state.jobs.get_mut("overlap") {
                        job.next_run_at = Some(rfc3339(Utc::now() - chrono::Duration::seconds(10)));
                    }
                }
                scheduler.tick().await.unwrap();
                let notifications = scheduler.drain_notifications().unwrap();
                assert!(
                    notifications
                        .iter()
                        .any(|notification| notification.status == "skipped")
                );
            },
        )
        .await;
    }

    #[test]
    fn otel_cron_config_and_schedule_failure_modes_are_rejected() {
        run_test_case(
            "cron::otel_cron_config_and_schedule_failure_modes_are_rejected",
            || {
                let absent = std::env::temp_dir().join(format!(
                    "absent-cron-config-{}",
                    Utc::now().timestamp_nanos_opt().unwrap_or_default()
                ));
                let config = CronConfig::load_or_default(&absent).unwrap();
                assert_eq!(config, CronConfig::default());

                for invalid in [
                    CronConfig {
                        tick_interval_ms: 0,
                        ..CronConfig::default()
                    },
                    CronConfig {
                        max_concurrent_jobs: 0,
                        ..CronConfig::default()
                    },
                    CronConfig {
                        max_jobs: 0,
                        ..CronConfig::default()
                    },
                    CronConfig {
                        default_timeout_secs: 0,
                        ..CronConfig::default()
                    },
                ] {
                    assert!(invalid.validate().is_err());
                }

                assert!(
                    ScheduleSpec::OneShot {
                        at: "not-rfc3339".to_owned()
                    }
                    .validate()
                    .is_err()
                );
                assert!(CronAction::Prompt(String::new()).validate().is_err());
                assert!(
                    CronAction::Tool {
                        name: String::new(),
                        payload: "{}".to_owned()
                    }
                    .validate()
                    .is_err()
                );
                assert!(
                    CronAction::BackgroundShell(String::new())
                        .validate()
                        .is_err()
                );
            },
        );
    }

    #[tokio::test]
    async fn otel_cron_recurring_tick_one_shot_and_delete_work() {
        crate::test_telemetry::run_async_test_case(
            "cron::otel_cron_recurring_tick_one_shot_and_delete_work",
            async {
                let scheduler =
                    CronScheduler::with_hooks(test_config(), Arc::new(HookDispatcher::disabled()))
                        .unwrap();
                let _recurring = scheduler
                    .create_job(
                        "recurring".to_owned(),
                        "Recurring".to_owned(),
                        ScheduleSpec::Interval { seconds: 1 },
                        true,
                        "UTC".to_owned(),
                        Some(5),
                        CronAction::Noop,
                    )
                    .unwrap();
                if let Ok(mut state) = scheduler.inner.state.lock() {
                    state.jobs.get_mut("recurring").unwrap().next_run_at =
                        Some(rfc3339(Utc::now() - chrono::Duration::seconds(1)));
                }
                scheduler.tick().await.unwrap();
                let notifications = scheduler.drain_notifications().unwrap();
                assert_eq!(notifications.len(), 1);
                assert_eq!(notifications[0].status, "completed");
                let recurring = scheduler.get_job("recurring").unwrap().unwrap();
                assert_eq!(recurring.run_count, 1);
                assert!(recurring.enabled);

                let at = rfc3339(Utc::now() + chrono::Duration::seconds(30));
                let _one_shot = scheduler
                    .create_job(
                        "once".to_owned(),
                        "One shot".to_owned(),
                        ScheduleSpec::OneShot { at },
                        true,
                        "UTC".to_owned(),
                        Some(5),
                        CronAction::Noop,
                    )
                    .unwrap();
                scheduler.trigger_now("once").await.unwrap();
                let one_shot = scheduler.get_job("once").unwrap().unwrap();
                assert_eq!(one_shot.enabled, false);
                assert_eq!(one_shot.next_run_at, None);
                assert_eq!(one_shot.run_count, 1);

                let deleted = scheduler.delete_job("once").unwrap();
                assert_eq!(deleted.id, "once");
                assert!(scheduler.get_job("once").unwrap().is_none());
                assert!(scheduler.delete_job("missing").is_err());
            },
        )
        .await;
    }

    #[tokio::test]
    async fn otel_cron_executor_failure_is_reported_and_hooked() {
        crate::test_telemetry::run_async_test_case(
            "cron::otel_cron_executor_failure_is_reported_and_hooked",
            async {
                let (hooks, captured) = cron_capture_hooks();
                let scheduler =
                    CronScheduler::with_hooks(test_config(), Arc::clone(&hooks)).unwrap();
                scheduler.set_executor(Arc::new(FailingExecutor));
                scheduler
                    .create_job(
                        "failure".to_owned(),
                        "Failure".to_owned(),
                        ScheduleSpec::Interval { seconds: 60 },
                        true,
                        "UTC".to_owned(),
                        Some(5),
                        CronAction::Noop,
                    )
                    .unwrap();

                let notification = scheduler.trigger_now("failure").await.unwrap();
                assert_eq!(notification.status, "failed");
                assert!(
                    notification
                        .message
                        .contains("deterministic executor failure")
                );
                let job = scheduler.get_job("failure").unwrap().unwrap();
                assert_eq!(job.last_run_status, "failed");
                assert_eq!(job.run_count, 1);

                tokio::time::sleep(Duration::from_millis(20)).await;
                let events = captured.lock().unwrap().clone();
                assert!(events.contains(&"CronRegistered".to_owned()));
                assert!(events.contains(&"CronTriggered".to_owned()));
                assert!(events.contains(&"CronFailed".to_owned()));
                assert!(!events.contains(&"CronCompleted".to_owned()));
            },
        )
        .await;
    }

    #[tokio::test]
    async fn otel_cron_lifecycle_updates_pauses_and_resumes_are_hooked() {
        crate::test_telemetry::run_async_test_case(
            "cron::otel_cron_lifecycle_updates_pauses_and_resumes_are_hooked",
            async {
                let (hooks, captured) = cron_capture_hooks();
                let scheduler =
                    CronScheduler::with_hooks(test_config(), Arc::clone(&hooks)).unwrap();
                scheduler
                    .create_job(
                        "lifecycle".to_owned(),
                        "Lifecycle".to_owned(),
                        ScheduleSpec::Interval { seconds: 60 },
                        true,
                        "UTC".to_owned(),
                        Some(5),
                        CronAction::Noop,
                    )
                    .unwrap();
                scheduler
                    .update_job(
                        "lifecycle",
                        Some("Updated lifecycle".to_owned()),
                        None,
                        None,
                        None,
                        None,
                        None,
                    )
                    .unwrap();
                scheduler.pause_job("lifecycle").unwrap();
                scheduler.resume_job("lifecycle").unwrap();
                scheduler.delete_job("lifecycle").unwrap();

                tokio::time::sleep(Duration::from_millis(20)).await;
                let events = captured.lock().unwrap().clone();
                for expected in [
                    "CronRegistered",
                    "CronUpdated",
                    "CronPaused",
                    "CronResumed",
                    "CronDeleted",
                ] {
                    assert!(
                        events.contains(&expected.to_owned()),
                        "missing hook {expected}"
                    );
                }
            },
        )
        .await;
    }

    #[tokio::test]
    async fn otel_cron_validation_limits_duplicates_persistence_and_exports_spans() {
        crate::test_telemetry::run_async_test_case(
            "cron::otel_cron_validation_limits_duplicates_persistence_and_exports_spans",
            async {
                let path = std::env::temp_dir().join(format!(
                    "cron-persistence-otel-{}",
                    Utc::now().timestamp_nanos_opt().unwrap_or_default()
                ));
                let exporter = InMemorySpanExporter::default();
                let provider = SdkTracerProvider::builder()
                    .with_simple_exporter(exporter.clone())
                    .build();
                let subscriber = tracing_subscriber::registry().with(
                    tracing_opentelemetry::layer().with_tracer(provider.tracer("otel-cron-tests")),
                );

                let exercise = async {
                    let config = CronConfig {
                        max_jobs: 1,
                        persist_state_path: path.clone(),
                        ..CronConfig::default()
                    };
                    let scheduler = Arc::new(
                        CronScheduler::with_hooks(config, Arc::new(HookDispatcher::disabled()))
                            .unwrap(),
                    );
                    scheduler
                        .create_job(
                            "persisted".to_owned(),
                            "Persisted".to_owned(),
                            ScheduleSpec::Interval { seconds: 60 },
                            true,
                            "UTC".to_owned(),
                            Some(5),
                            CronAction::Noop,
                        )
                        .unwrap();
                    assert!(
                        scheduler
                            .create_job(
                                "overflow".to_owned(),
                                "Overflow".to_owned(),
                                ScheduleSpec::Interval { seconds: 60 },
                                true,
                                "UTC".to_owned(),
                                Some(5),
                                CronAction::Noop,
                            )
                            .is_err()
                    );
                    assert!(
                        scheduler
                            .create_job(
                                "persisted".to_owned(),
                                "Duplicate".to_owned(),
                                ScheduleSpec::Interval { seconds: 60 },
                                true,
                                "UTC".to_owned(),
                                Some(5),
                                CronAction::Noop,
                            )
                            .is_err()
                    );
                    scheduler.trigger_now("persisted").await.unwrap();
                };
                exercise.with_subscriber(subscriber).await;

                provider.force_flush().unwrap();
                let spans = exporter.get_finished_spans().unwrap();
                assert!(
                    spans
                        .iter()
                        .any(|span| span.name.as_ref() == "cron.trigger_now")
                );
                assert!(
                    spans
                        .iter()
                        .any(|span| span.name.as_ref() == "cron.job.run")
                );

                let reloaded = CronScheduler::with_hooks(
                    CronConfig {
                        persist_state_path: path,
                        ..CronConfig::default()
                    },
                    Arc::new(HookDispatcher::disabled()),
                )
                .unwrap();
                let persisted = reloaded.get_job("persisted").unwrap().unwrap();
                assert_eq!(
                    persisted.run_count, 1,
                    "persisted state missing run_count: {persisted:?}"
                );
                assert_eq!(
                    persisted.last_run_status, "completed",
                    "persisted state missing completion status: {persisted:?}"
                );
            },
        )
        .await;
    }
}

impl CronAction {
    fn validate(&self) -> Result<()> {
        match self {
            Self::Prompt(prompt) => {
                if prompt.trim().is_empty() {
                    bail!("Cron prompt action must not be empty");
                }
            }
            Self::Tool { name, payload } => {
                if name.trim().is_empty() || payload.trim().is_empty() {
                    bail!("Cron tool action requires a name and payload");
                }
            }
            Self::BackgroundShell(command) => {
                if command.trim().is_empty() {
                    bail!("Cron background shell action must not be empty");
                }
            }
            Self::Noop => {}
        }
        Ok(())
    }
}

/// Supported schedule forms.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub enum ScheduleSpec {
    Cron(String),
    Interval { seconds: u64 },
    OneShot { at: String },
}

impl ScheduleSpec {
    /// Validates schedule syntax and returns the next UTC deadline for a base time.
    pub fn validate(&self) -> Result<()> {
        match self {
            Self::Cron(expression) => {
                Schedule::from_str(expression)
                    .with_context(|| format!("Invalid cron expression '{expression}'"))?;
            }
            Self::Interval { seconds } => {
                if *seconds == 0 {
                    bail!("Cron interval seconds must be greater than zero");
                }
            }
            Self::OneShot { at } => {
                DateTime::parse_from_rfc3339(at)
                    .with_context(|| format!("Invalid RFC3339 one-shot time '{at}'"))?;
            }
        }
        Ok(())
    }

    fn next_after(&self, now: DateTime<Utc>) -> Result<Option<DateTime<Utc>>> {
        match self {
            Self::Cron(expression) => {
                let schedule = Schedule::from_str(expression)
                    .with_context(|| format!("Invalid cron expression '{expression}'"))?;
                Ok(schedule
                    .after(&now)
                    .next()
                    .map(|value| value.with_timezone(&Utc)))
            }
            Self::Interval { seconds } => Ok(Some(
                now + chrono::Duration::seconds(i64::try_from(*seconds).unwrap_or(i64::MAX)),
            )),
            Self::OneShot { at } => {
                let at = DateTime::parse_from_rfc3339(at)?.with_timezone(&Utc);
                Ok((at > now).then_some(at))
            }
        }
    }

    pub fn as_string(&self) -> String {
        match self {
            Self::Cron(expression) => expression.clone(),
            Self::Interval { seconds } => format!("interval:{seconds}s"),
            Self::OneShot { at } => format!("once:{at}"),
        }
    }
}

/// Runtime status for a scheduled job.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct CronJob {
    pub id: String,
    pub name: String,
    pub schedule: ScheduleSpec,
    pub enabled: bool,
    pub timezone: String,
    pub timeout_secs: u64,
    pub action: CronAction,
    pub last_run_status: String,
    pub last_run_at: Option<String>,
    pub next_run_at: Option<String>,
    pub run_count: u64,
    pub misfire_count: u64,
}

impl CronJob {
    fn from_starter(
        job: &config::StarterCronJob,
        timeout: u64,
        now: DateTime<Utc>,
    ) -> Result<Self> {
        let next_run_at = job.schedule.next_after(now)?;
        Ok(Self {
            id: job.id.clone(),
            name: job.name.clone(),
            schedule: job.schedule.clone(),
            enabled: job.enabled,
            timezone: job.timezone.clone(),
            timeout_secs: job.timeout_secs.unwrap_or(timeout),
            action: job.action.clone(),
            last_run_status: "never".to_owned(),
            last_run_at: None,
            next_run_at: next_run_at.map(rfc3339),
            run_count: 0,
            misfire_count: 0,
        })
    }
}

fn rfc3339(value: DateTime<Utc>) -> String {
    value.to_rfc3339_opts(SecondsFormat::Millis, true)
}

/// A completed or failed scheduled-run notification.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct CronNotification {
    pub job_id: String,
    pub job_name: String,
    pub status: String,
    pub message: String,
    pub run_at: String,
    pub duration_ms: u64,
}

/// Execution adapter used for tools, prompts, and background work.
#[async_trait]
pub trait CronJobExecutor: Send + Sync {
    async fn execute(&self, action: &CronAction, timeout_secs: u64) -> Result<String>;
}

struct NoopCronJobExecutor;

#[async_trait]
impl CronJobExecutor for NoopCronJobExecutor {
    async fn execute(&self, _action: &CronAction, _timeout_secs: u64) -> Result<String> {
        Ok("scheduled action recorded".to_owned())
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct CronState {
    jobs: BTreeMap<String, CronJob>,
}

/// Thread-safe scheduled and recurring task scheduler.
#[derive(Clone)]
pub struct CronScheduler {
    inner: Arc<CronSchedulerInner>,
}

struct CronSchedulerInner {
    config: CronConfig,
    state: Mutex<CronState>,
    notifications: Mutex<VecDeque<CronNotification>>,
    running: Mutex<BTreeSet<String>>,
    hooks: Arc<HookDispatcher>,
    executor: Mutex<Arc<dyn CronJobExecutor>>,
}

impl CronScheduler {
    /// Returns whether scheduled execution is enabled by RON configuration.
    pub fn is_enabled(&self) -> bool {
        self.inner.config.enabled
    }

    /// Creates a scheduler with RON configuration and hook dispatch integration.
    pub(crate) fn with_hooks(config: CronConfig, hooks: Arc<HookDispatcher>) -> Result<Self> {
        config.validate()?;
        let now = Utc::now();
        let mut jobs = BTreeMap::new();
        for starter in &config.jobs {
            jobs.insert(
                starter.id.clone(),
                CronJob::from_starter(starter, config.default_timeout_secs, now)?,
            );
        }
        if config.persist_state_path.exists() {
            if let Ok(contents) = std::fs::read_to_string(&config.persist_state_path) {
                if let Ok(saved) = ron::from_str::<CronState>(&contents) {
                    for (id, job) in saved.jobs {
                        jobs.insert(id, job);
                    }
                }
            }
        }
        let inner = Arc::new(CronSchedulerInner {
            config,
            state: Mutex::new(CronState { jobs }),
            notifications: Mutex::new(VecDeque::new()),
            running: Mutex::new(BTreeSet::new()),
            hooks,
            executor: Mutex::new(Arc::new(NoopCronJobExecutor)),
        });
        Ok(Self { inner })
    }

    /// Loads `config/cron.ron` or safe defaults.
    pub(crate) fn load_or_default(
        path: impl AsRef<Path>,
        hooks: Arc<HookDispatcher>,
    ) -> Result<Self> {
        Self::with_hooks(CronConfig::load_or_default(path)?, hooks)
    }

    /// Replaces the scheduled action executor (normally the ToolRegistry).
    pub fn set_executor(&self, executor: Arc<dyn CronJobExecutor>) {
        if let Ok(mut slot) = self.inner.executor.lock() {
            *slot = executor;
        }
    }

    #[instrument(name = "cron.create_job", skip(self, action))]
    pub fn create_job(
        &self,
        id: String,
        name: String,
        schedule: ScheduleSpec,
        enabled: bool,
        timezone: String,
        timeout_secs: Option<u64>,
        action: CronAction,
    ) -> Result<CronJob> {
        schedule.validate()?;
        action.validate()?;
        let id = id;
        let name = name;
        if id.trim().is_empty() || name.trim().is_empty() {
            bail!("Cron job id and name must not be empty");
        }
        if timezone.trim().is_empty() {
            bail!("Cron timezone must not be empty");
        }
        let timeout_secs = timeout_secs.unwrap_or(self.inner.config.default_timeout_secs);
        if timeout_secs == 0 {
            bail!("Cron job timeout_secs must be greater than zero");
        }
        let mut state = self
            .inner
            .state
            .lock()
            .map_err(|_| anyhow::anyhow!("Cron state mutex is poisoned"))?;
        if state.jobs.len() >= self.inner.config.max_jobs && !state.jobs.contains_key(&id) {
            bail!("Cron max_jobs limit reached");
        }
        if state.jobs.contains_key(&id) {
            bail!("Cron job '{}' already exists", id);
        }
        let next = schedule.next_after(Utc::now())?;
        let job = CronJob {
            id: id.clone(),
            name,
            schedule,
            enabled,
            timezone,
            timeout_secs,
            action,
            last_run_status: "never".to_owned(),
            last_run_at: None,
            next_run_at: next.map(rfc3339),
            run_count: 0,
            misfire_count: 0,
        };
        state.jobs.insert(id.clone(), job.clone());
        drop(state);
        self.persist_state();
        self.dispatch_cron_event(HookEvent::CronRegistered, &job);
        tracing::Span::current().record("cron.job.id", id.as_str());
        tracing::info!(cron.job.id = %id, cron.job.name = %job.name, "Cron job registered");
        Ok(job)
    }

    /// Updates an existing schedule while preserving runtime run counters.
    #[instrument(name = "cron.update_job", skip(self, schedule, action), fields(cron.job.id = %id))]
    pub fn update_job(
        &self,
        id: &str,
        name: Option<String>,
        schedule: Option<ScheduleSpec>,
        enabled: Option<bool>,
        timezone: Option<String>,
        timeout_secs: Option<u64>,
        action: Option<CronAction>,
    ) -> Result<CronJob> {
        if let Some(schedule) = &schedule {
            schedule.validate()?;
        }
        if let Some(action) = &action {
            action.validate()?;
        }
        let mut state = self
            .inner
            .state
            .lock()
            .map_err(|_| anyhow::anyhow!("Cron state mutex is poisoned"))?;
        let job = state
            .jobs
            .get_mut(id)
            .with_context(|| format!("Cron job '{id}' not found"))?;
        if let Some(name) = name {
            if name.trim().is_empty() {
                bail!("Cron job name must not be empty");
            }
            job.name = name;
        }
        if let Some(schedule) = schedule {
            job.schedule = schedule;
            job.next_run_at = job.schedule.next_after(Utc::now())?.map(rfc3339);
        }
        if let Some(enabled) = enabled {
            job.enabled = enabled;
        }
        if let Some(timezone) = timezone {
            if timezone.trim().is_empty() {
                bail!("Cron timezone must not be empty");
            }
            job.timezone = timezone;
        }
        if let Some(timeout_secs) = timeout_secs {
            if timeout_secs == 0 {
                bail!("Cron job timeout_secs must be greater than zero");
            }
            job.timeout_secs = timeout_secs;
        }
        if let Some(action) = action {
            job.action = action;
        }
        let updated = job.clone();
        drop(state);
        self.persist_state();
        self.dispatch_cron_event(HookEvent::CronUpdated, &updated);
        Ok(updated)
    }

    pub fn delete_job(&self, id: &str) -> Result<CronJob> {
        let mut state = self
            .inner
            .state
            .lock()
            .map_err(|_| anyhow::anyhow!("Cron state mutex is poisoned"))?;
        let job = state
            .jobs
            .remove(id)
            .with_context(|| format!("Cron job '{id}' not found"))?;
        drop(state);
        self.persist_state();
        self.dispatch_cron_event(HookEvent::CronDeleted, &job);
        Ok(job)
    }

    pub fn pause_job(&self, id: &str) -> Result<CronJob> {
        self.set_enabled(id, false)
    }

    pub fn resume_job(&self, id: &str) -> Result<CronJob> {
        self.set_enabled(id, true)
    }

    fn set_enabled(&self, id: &str, enabled: bool) -> Result<CronJob> {
        let mut state = self
            .inner
            .state
            .lock()
            .map_err(|_| anyhow::anyhow!("Cron state mutex is poisoned"))?;
        let job = state
            .jobs
            .get_mut(id)
            .with_context(|| format!("Cron job '{id}' not found"))?;
        job.enabled = enabled;
        if enabled {
            job.next_run_at = job.schedule.next_after(Utc::now())?.map(rfc3339);
        }
        let updated = job.clone();
        drop(state);
        self.persist_state();
        let event = if enabled {
            HookEvent::CronResumed
        } else {
            HookEvent::CronPaused
        };
        self.dispatch_cron_event(event, &updated);
        Ok(updated)
    }

    pub fn list_jobs(&self) -> Result<Vec<CronJob>> {
        let state = self
            .inner
            .state
            .lock()
            .map_err(|_| anyhow::anyhow!("Cron state mutex is poisoned"))?;
        Ok(state.jobs.values().cloned().collect())
    }

    pub fn get_job(&self, id: &str) -> Result<Option<CronJob>> {
        let state = self
            .inner
            .state
            .lock()
            .map_err(|_| anyhow::anyhow!("Cron state mutex is poisoned"))?;
        Ok(state.jobs.get(id).cloned())
    }

    /// Immediately executes a job and emits completion/failure notifications.
    #[instrument(name = "cron.trigger_now", skip(self), fields(cron.job.id = %id))]
    pub async fn trigger_now(&self, id: &str) -> Result<CronNotification> {
        let job = self
            .get_job(id)?
            .with_context(|| format!("Cron job '{id}' not found"))?;
        self.run_job(job, true).await
    }

    /// Starts the recurring ticker in the current Tokio runtime.
    pub fn start(self: &Arc<Self>) -> tokio::task::JoinHandle<()> {
        let scheduler = Arc::clone(self);
        let tick_ms = scheduler.inner.config.tick_interval_ms;
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(tick_ms));
            loop {
                interval.tick().await;
                if let Err(error) = scheduler.tick().await {
                    tracing::error!(error = %error, "Cron scheduler tick failed");
                }
            }
        })
    }

    #[instrument(name = "cron.tick", skip(self))]
    pub async fn tick(&self) -> Result<()> {
        let now = Utc::now();
        let due = {
            let state = self
                .inner
                .state
                .lock()
                .map_err(|_| anyhow::anyhow!("Cron state mutex is poisoned"))?;
            state
                .jobs
                .values()
                .filter_map(|job| {
                    if !job.enabled {
                        return None;
                    }
                    let due_at = job.next_run_at.as_deref()?.parse::<DateTime<Utc>>().ok()?;
                    (due_at <= now).then(|| job.clone())
                })
                .collect::<Vec<_>>()
        };
        for job in due {
            if self
                .inner
                .running
                .lock()
                .map(|running| running.len() >= self.inner.config.max_concurrent_jobs)
                .unwrap_or(true)
            {
                break;
            }
            self.run_job(job, false).await?;
        }
        Ok(())
    }

    async fn run_job(&self, mut job: CronJob, manual: bool) -> Result<CronNotification> {
        let span = tracing::info_span!(
            "cron.job.run",
            cron.job.id = %job.id,
            cron.job.name = %job.name,
            cron.schedule = %job.schedule.as_string(),
            cron.run.status = tracing::field::Empty,
            cron.run.duration_ms = tracing::field::Empty,
            cron.misfire_count = job.misfire_count
        );
        async {
            let due_at = job.next_run_at.as_deref().and_then(|value| value.parse::<DateTime<Utc>>().ok());
            if !manual {
                if let Some(due_at) = due_at {
                    let lateness_ms = (Utc::now() - due_at).num_milliseconds().max(0);
                    let grace_ms = i64::try_from(self.inner.config.tick_interval_ms).unwrap_or(i64::MAX) * 2;
                    if lateness_ms > grace_ms {
                        match self.inner.config.misfire_policy {
                            MisfirePolicy::Skip => {
                                job.misfire_count += 1;
                                self.advance_after_misfire(&job, true)?;
                                let notification = CronNotification {
                                    job_id: job.id.clone(),
                                    job_name: job.name.clone(),
                                    status: "skipped".to_owned(),
                                    message: "Misfire skipped by policy".to_owned(),
                                    run_at: rfc3339(Utc::now()),
                                    duration_ms: 0,
                                };
                                self.push_notification(notification.clone());
                                tracing::Span::current().record("cron.run.status", "skipped");
                                self.dispatch_cron_event(HookEvent::CronSkipped, &job);
                                return Ok(notification);
                            }
                            MisfirePolicy::RunOnce => {}
                            MisfirePolicy::CatchUpBounded => {}
                        }
                    }
                }
            }
            let added = self.inner.running.lock().map_err(|_| anyhow::anyhow!("Cron running mutex is poisoned"))?.insert(job.id.clone());
            if !added {
                let notification = CronNotification {
                    job_id: job.id.clone(),
                    job_name: job.name.clone(),
                    status: "skipped".to_owned(),
                    message: "Overlapping run prevented".to_owned(),
                    run_at: rfc3339(Utc::now()),
                    duration_ms: 0,
                };
                self.push_notification(notification.clone());
                tracing::Span::current().record("cron.run.status", "skipped");
                self.dispatch_cron_event(HookEvent::CronSkipped, &job);
                return Ok(notification);
            }
            let started = std::time::Instant::now();
            self.dispatch_cron_event(HookEvent::CronTriggered, &job);
            let executor = self.inner.executor.lock().map_err(|_| anyhow::anyhow!("Cron executor mutex is poisoned"))?.clone();
            let outcome = executor.execute(&job.action, job.timeout_secs).await;
            let duration_ms = started.elapsed().as_millis().try_into().unwrap_or(u64::MAX);
            self.inner.running.lock().map_err(|_| anyhow::anyhow!("Cron running mutex is poisoned"))?.remove(&job.id);
            let notification = match outcome {
                Ok(output) => {
                    tracing::Span::current().record("cron.run.status", "completed");
                    tracing::info!(cron.run.status = "completed", cron.run.duration_ms = duration_ms, "Cron job completed");
                    CronNotification {
                        job_id: job.id.clone(),
                        job_name: job.name.clone(),
                        status: "completed".to_owned(),
                        message: output,
                        run_at: rfc3339(Utc::now()),
                        duration_ms,
                    }
                }
                Err(error) => {
                    tracing::Span::current().record("cron.run.status", "failed");
                    tracing::error!(cron.run.status = "failed", cron.run.duration_ms = duration_ms, error = %error, "Cron job failed");
                    CronNotification {
                        job_id: job.id.clone(),
                        job_name: job.name.clone(),
                        status: "failed".to_owned(),
                        message: format!("{error:#}"),
                        run_at: rfc3339(Utc::now()),
                        duration_ms,
                    }
                }
            };
            self.advance_after_run(&job, &notification.status);
            self.push_notification(notification.clone());
            let event = if notification.status == "failed" { HookEvent::CronFailed } else { HookEvent::CronCompleted };
            self.dispatch_cron_event(event, &job);
            Ok(notification)
        }.instrument(span).await
    }

    fn advance_after_run(&self, job: &CronJob, status: &str) {
        if let Ok(mut state) = self.inner.state.lock() {
            if let Some(current) = state.jobs.get_mut(&job.id) {
                current.last_run_status = status.to_owned();
                current.last_run_at = Some(rfc3339(Utc::now()));
                current.run_count = current.run_count.saturating_add(1);
                if matches!(current.schedule, ScheduleSpec::OneShot { .. }) {
                    current.enabled = false;
                    current.next_run_at = None;
                } else {
                    current.next_run_at = current
                        .schedule
                        .next_after(Utc::now())
                        .ok()
                        .flatten()
                        .map(rfc3339);
                }
            }
        }
        self.persist_state();
    }

    fn advance_after_misfire(&self, job: &CronJob, skip: bool) -> Result<()> {
        let mut state = self
            .inner
            .state
            .lock()
            .map_err(|_| anyhow::anyhow!("Cron state mutex is poisoned"))?;
        if let Some(current) = state.jobs.get_mut(&job.id) {
            current.misfire_count = current.misfire_count.saturating_add(1);
            if skip {
                current.next_run_at = current.schedule.next_after(Utc::now())?.map(rfc3339);
            }
        }
        drop(state);
        self.persist_state();
        Ok(())
    }

    fn persist_state(&self) {
        if let Ok(state) = self.inner.state.lock() {
            if let Ok(contents) = ron::ser::to_string(&*state) {
                let _ = std::fs::create_dir_all(
                    self.inner
                        .config
                        .persist_state_path
                        .parent()
                        .unwrap_or_else(|| std::path::Path::new(".")),
                );
                let _ = std::fs::write(&self.inner.config.persist_state_path, contents);
            }
        }
    }

    fn push_notification(&self, notification: CronNotification) {
        if let Ok(mut notifications) = self.inner.notifications.lock() {
            notifications.push_back(notification);
        }
    }

    pub fn drain_notifications(&self) -> Result<Vec<CronNotification>> {
        let mut notifications = self
            .inner
            .notifications
            .lock()
            .map_err(|_| anyhow::anyhow!("Cron notification mutex is poisoned"))?;
        Ok(notifications.drain(..).collect())
    }

    pub fn format_notifications(notifications: &[CronNotification]) -> String {
        let rows = notifications
            .iter()
            .map(|notification| {
                vec![
                    notification.job_id.clone(),
                    notification.job_name.clone(),
                    notification.status.clone(),
                    notification.message.clone(),
                    notification.run_at.clone(),
                    notification.duration_ms.to_string(),
                ]
            })
            .collect::<Vec<_>>();
        let mut output = format!(
            "scheduled_runs[{}]{{job_id,job_name,status,message,run_at,duration_ms}}:",
            rows.len()
        );
        for row in rows {
            output.push('\n');
            let escaped = row
                .iter()
                .map(|value| crate::types::toon_string(value))
                .collect::<Vec<_>>();
            output.push_str(&escaped.join(","));
        }
        output
    }

    pub fn format_jobs(jobs: &[CronJob]) -> String {
        let rows = jobs
            .iter()
            .map(|job| {
                vec![
                    job.id.clone(),
                    job.name.clone(),
                    job.schedule.as_string(),
                    job.enabled.to_string(),
                    job.last_run_status.clone(),
                    job.next_run_at.clone().unwrap_or_default(),
                    job.run_count.to_string(),
                ]
            })
            .collect::<Vec<_>>();
        let mut output = format!(
            "cron_jobs[{}]{{id,name,schedule,enabled,last_run_status,next_run_at,run_count}}:",
            rows.len()
        );
        for row in rows {
            output.push('\n');
            let escaped = row
                .iter()
                .map(|value| crate::types::toon_string(value))
                .collect::<Vec<_>>();
            output.push_str(&escaped.join(","));
        }
        output
    }

    fn dispatch_cron_event(&self, event: HookEvent, job: &CronJob) {
        let hooks = Arc::clone(&self.inner.hooks);
        let context = HookContext {
            event: event.as_name().to_owned(),
            tool_name: Some(format!("cron:{}", job.id)),
            tool_input: Some(job.schedule.as_string()),
            tool_output: Some(job.last_run_status.clone()),
            prompt: None,
            subagent_name: None,
            recovery: None,
        };
        if tokio::runtime::Handle::try_current().is_ok() {
            tokio::spawn(async move {
                let _ = hooks.dispatch(context).await;
            });
        }
    }
}
