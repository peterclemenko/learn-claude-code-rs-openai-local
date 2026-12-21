use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use tracing::{Instrument, instrument::WithSubscriber};

use crate::{
    hooks::{HookContext, HookDispatcher, HookSubscriber},
    types::{parse_toon_table, toon_table},
};

use super::{TeamEnvelope, TeamMessageSystem, current_trace_ids};

const SUMMARY_COLUMNS: &[&str] = &["task_id", "attempt", "epoch", "state", "outcome"];

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct WorktreeBridgeConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub host_id: String,
    #[serde(default = "default_publish_timeout_ms")]
    pub publish_timeout_ms: u64,
    #[serde(default = "default_buffer_capacity")]
    pub buffer_capacity: usize,
    #[serde(default = "default_max_retries")]
    pub max_retries: u32,
    #[serde(default = "default_retry_delay_ms")]
    pub retry_delay_ms: u64,
}

impl Default for WorktreeBridgeConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            host_id: String::new(),
            publish_timeout_ms: default_publish_timeout_ms(),
            buffer_capacity: default_buffer_capacity(),
            max_retries: default_max_retries(),
            retry_delay_ms: default_retry_delay_ms(),
        }
    }
}

impl WorktreeBridgeConfig {
    pub fn load_or_default(path: impl AsRef<std::path::Path>) -> Result<Self> {
        let path = path.as_ref();
        if !path.exists() {
            return Ok(Self::default());
        }
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("Failed to read worktree bridge config {}", path.display()))?;
        let config: Self = ron::from_str(&text).with_context(|| {
            format!("Failed to parse worktree bridge config {}", path.display())
        })?;
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> Result<()> {
        if self.publish_timeout_ms == 0 || self.publish_timeout_ms > 30_000 {
            bail!("worktree bridge publish_timeout_ms must be between 1 and 30000");
        }
        if self.buffer_capacity == 0 || self.buffer_capacity > 1024 {
            bail!("worktree bridge buffer_capacity must be between 1 and 1024");
        }
        if self.max_retries > 10 {
            bail!("worktree bridge max_retries must be at most 10");
        }
        if self.retry_delay_ms > 60_000 {
            bail!("worktree bridge retry_delay_ms must be at most 60000");
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct BridgeSummary {
    host_id: String,
    team_id: String,
    task_id: String,
    attempt: u32,
    epoch: u64,
    state: String,
    outcome: String,
    trace_id: String,
    correlation_id: String,
}

impl BridgeSummary {
    fn render_toon(&self) -> String {
        toon_table(
            "worktree_summary",
            &[
                "host_id",
                "team_id",
                "task_id",
                "attempt",
                "epoch",
                "state",
                "outcome",
                "trace_id",
                "correlation_id",
            ],
            &[
                self.host_id.clone(),
                self.team_id.clone(),
                self.task_id.clone(),
                self.attempt.to_string(),
                self.epoch.to_string(),
                self.state.clone(),
                self.outcome.clone(),
                self.trace_id.clone(),
                self.correlation_id.clone(),
            ],
        )
    }

    fn from_hook(
        config: &WorktreeBridgeConfig,
        teams: &TeamMessageSystem,
        context: &HookContext,
    ) -> Result<Self> {
        if !context.event.starts_with("WorktreeLane")
            || context.tool_name.as_deref() != Some("worktree")
        {
            bail!("Hook event is not a worktree lifecycle event");
        }
        let payload = context
            .tool_input
            .as_deref()
            .context("Worktree hook is missing its safe summary")?;
        let rows = parse_toon_table(payload, "worktree_summary", SUMMARY_COLUMNS)?;
        let [task_id, attempt, epoch, state, outcome] = rows
            .first()
            .context("Worktree hook summary has no row")?
            .as_slice()
        else {
            bail!("Worktree hook summary has an invalid shape");
        };
        let transport = teams.transport_status()?;
        let (trace_id, _, correlation_id) = current_trace_ids();
        let configured_host = config.host_id.trim();
        let host_id = if configured_host.is_empty() {
            std::env::var("HOSTNAME").unwrap_or_else(|_| "local".to_owned())
        } else {
            configured_host.to_owned()
        };
        Ok(Self {
            host_id,
            team_id: transport.team_id,
            task_id: task_id.clone(),
            attempt: attempt
                .parse()
                .context("Invalid worktree summary attempt")?,
            epoch: epoch.parse().context("Invalid worktree summary epoch")?,
            state: state.clone(),
            outcome: outcome.clone(),
            trace_id,
            correlation_id,
        })
    }
}

struct QueuedSummary {
    summary: BridgeSummary,
    retries: u32,
}

enum BridgePublishFailure {
    Timeout,
    Publish(anyhow::Error),
}

struct BridgeQueue {
    queue: Mutex<VecDeque<QueuedSummary>>,
    notify: Notify,
    dropped_count: AtomicU64,
    capacity: usize,
}

impl BridgeQueue {
    fn enqueue(&self, summary: BridgeSummary) {
        let Ok(mut queue) = self.queue.lock() else {
            tracing::error!("Worktree bridge queue lock is poisoned");
            return;
        };
        let mut dropped = false;
        if queue.len() == self.capacity {
            queue.pop_front();
            self.dropped_count.fetch_add(1, Ordering::Relaxed);
            dropped = true;
        }
        queue.push_back(QueuedSummary {
            summary,
            retries: 0,
        });
        drop(queue);
        tracing::info!(
            bridge.outcome = if dropped {
                "queued_drop_oldest"
            } else {
                "queued"
            },
            bridge.transport = "pending",
            bridge.dropped_count = self.dropped_count.load(Ordering::Relaxed),
            "Worktree summary queued for bridge publish"
        );
        self.notify.notify_one();
    }

    fn pop(&self) -> Option<QueuedSummary> {
        self.queue.lock().ok()?.pop_front()
    }

    fn requeue(&self, item: QueuedSummary) {
        let Ok(mut queue) = self.queue.lock() else {
            tracing::error!("Worktree bridge queue lock is poisoned");
            return;
        };
        if queue.len() == self.capacity {
            queue.pop_front();
            self.dropped_count.fetch_add(1, Ordering::Relaxed);
        }
        queue.push_back(item);
        drop(queue);
        self.notify.notify_one();
    }
}

struct WorktreeBridgeSubscriber {
    config: WorktreeBridgeConfig,
    teams: Arc<TeamMessageSystem>,
    queue: Arc<BridgeQueue>,
}

impl HookSubscriber for WorktreeBridgeSubscriber {
    fn on_hook(&self, context: &HookContext) {
        if !context.event.starts_with("WorktreeLane") {
            return;
        }
        match BridgeSummary::from_hook(&self.config, &self.teams, context) {
            Ok(summary) => self.queue.enqueue(summary),
            Err(error) => tracing::warn!(
                bridge.outcome = "invalid_summary",
                bridge.dropped_count = self.queue.dropped_count.load(Ordering::Relaxed),
                error = %error,
                "Worktree summary was not forwarded"
            ),
        }
    }
}

async fn publish_one(
    teams: &TeamMessageSystem,
    item: &QueuedSummary,
    queue: &BridgeQueue,
    config: &WorktreeBridgeConfig,
) -> Result<TeamEnvelope> {
    let status = teams.transport_status()?;
    let span = tracing::Span::current();
    span.record("bridge.transport", status.backend.as_str());
    span.record(
        "bridge.dropped_count",
        queue.dropped_count.load(Ordering::Relaxed),
    );
    let payload = item.summary.render_toon();
    let publish_result = match tokio::time::timeout(
        Duration::from_millis(config.publish_timeout_ms),
        teams.publish_async("worktree_summary", payload, None),
    )
    .await
    {
        Ok(Ok(envelope)) => Ok(envelope),
        Ok(Err(error)) => Err(BridgePublishFailure::Publish(error)),
        Err(_) => Err(BridgePublishFailure::Timeout),
    };
    match publish_result {
        Ok(envelope) => {
            span.record("bridge.outcome", "published");
            Ok(envelope)
        }
        Err(BridgePublishFailure::Timeout) => {
            span.record("bridge.outcome", "timeout");
            bail!("Worktree bridge publish timed out")
        }
        Err(BridgePublishFailure::Publish(error)) => {
            span.record("bridge.outcome", "publish_failed");
            Err(error).context("Worktree bridge publish failed")
        }
    }
}

async fn bridge_worker(
    teams: Arc<TeamMessageSystem>,
    queue: Arc<BridgeQueue>,
    config: WorktreeBridgeConfig,
) {
    loop {
        let Some(mut item) = queue.pop() else {
            queue.notify.notified().await;
            continue;
        };
        let span = tracing::info_span!(
            "worktree.bridge.delivery",
            bridge.outcome = tracing::field::Empty,
            bridge.transport = tracing::field::Empty,
            bridge.dropped_count = tracing::field::Empty
        );
        let result = publish_one(&teams, &item, &queue, &config)
            .instrument(span.clone())
            .await;
        if result.is_ok() {
            continue;
        }
        item.retries += 1;
        if item.retries <= config.max_retries {
            span.record("bridge.outcome", "retry_queued");
            tokio::time::sleep(Duration::from_millis(config.retry_delay_ms)).await;
            queue.requeue(item);
        } else {
            queue.dropped_count.fetch_add(1, Ordering::Relaxed);
            span.record("bridge.outcome", "dropped");
            span.record(
                "bridge.dropped_count",
                queue.dropped_count.load(Ordering::Relaxed),
            );
            tracing::warn!(
                bridge.outcome = "dropped",
                bridge.dropped_count = queue.dropped_count.load(Ordering::Relaxed),
                "Worktree summary exhausted its bounded retry budget"
            );
        }
    }
}

pub(crate) fn register_worktree_bridge(
    config: WorktreeBridgeConfig,
    hooks: &HookDispatcher,
    teams: Arc<TeamMessageSystem>,
) -> Result<()> {
    config.validate()?;
    if !config.enabled {
        return Ok(());
    }
    let queue = Arc::new(BridgeQueue {
        queue: Mutex::new(VecDeque::new()),
        notify: Notify::new(),
        dropped_count: AtomicU64::new(0),
        capacity: config.buffer_capacity,
    });
    hooks.register_subscriber(Arc::new(WorktreeBridgeSubscriber {
        config: config.clone(),
        teams: Arc::clone(&teams),
        queue: Arc::clone(&queue),
    }))?;
    let subscriber = tracing::dispatcher::get_default(Clone::clone);
    tokio::spawn(bridge_worker(teams, queue, config).with_subscriber(subscriber));
    Ok(())
}

fn default_publish_timeout_ms() -> u64 {
    500
}

fn default_buffer_capacity() -> usize {
    32
}

fn default_max_retries() -> u32 {
    2
}

fn default_retry_delay_ms() -> u64 {
    100
}

#[cfg(test)]
mod tests {
    use std::{
        fs,
        process::Command,
        sync::{Arc, Mutex},
        time::{Duration, Instant, SystemTime, UNIX_EPOCH},
    };

    use anyhow::Context as _;
    use futures_util::StreamExt;
    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
    use tracing::{Instrument, instrument::WithSubscriber};
    use tracing_subscriber::prelude::*;

    use crate::{
        hooks::{HookContext, HookDispatcher},
        permission::PermissionManager,
        tasks::{NaiveTaskSystem, TaskBackend, TaskCreateInput, TaskSystemConfig, TaskUpdateInput},
        teams::{
            TeamMessage, TeamMessageSystem, TeamSystemConfig, TransportBackend,
            worktree::{WorktreeManager, WorktreeManagerConfig},
        },
    };

    use super::{WorktreeBridgeConfig, register_worktree_bridge};

    fn teams(config: TeamSystemConfig) -> Arc<TeamMessageSystem> {
        Arc::new(
            TeamMessageSystem::new(
                config,
                Arc::new(HookDispatcher::disabled()),
                Arc::new(std::sync::Mutex::new(
                    PermissionManager::allow_all_for_tests(),
                )),
            )
            .unwrap(),
        )
    }

    fn teams_with_hooks(
        config: TeamSystemConfig,
        hooks: Arc<HookDispatcher>,
    ) -> Arc<TeamMessageSystem> {
        Arc::new(
            TeamMessageSystem::new(
                config,
                hooks,
                Arc::new(Mutex::new(PermissionManager::allow_all_for_tests())),
            )
            .unwrap(),
        )
    }

    fn unique_test_id() -> String {
        format!(
            "{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        )
    }

    fn assert_redacted_bridge_message(message: &TeamMessage) {
        assert_eq!(message.kind, "worktree_summary");
        for field in [
            "host_id",
            "team_id",
            "task_id",
            "attempt",
            "epoch",
            "state",
            "outcome",
            "trace_id",
            "correlation_id",
        ] {
            assert!(message.payload_toon.contains(field));
        }
        for forbidden in ["/tmp/private", "secret output", "full diff"] {
            assert!(!message.payload_toon.contains(forbidden));
        }
    }

    fn summary_context() -> HookContext {
        HookContext {
            event: "WorktreeLaneRun".to_owned(),
            tool_name: Some("worktree".to_owned()),
            tool_input: Some(
                "worktree_summary[1]{task_id,attempt,epoch,state,outcome}:task-1,2,9,Entered,run_succeeded"
                    .to_owned(),
            ),
            tool_output: Some(
                "worktree_events[1]{path,output,diff}:/tmp/private,secret output,full diff"
                    .to_owned(),
            ),
            prompt: None,
            subagent_name: None,
            recovery: None,
        }
    }

    #[test]
    fn bridge_config_is_disabled_by_default_and_validated() {
        assert!(!WorktreeBridgeConfig::default().enabled);
        let config_path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .join("config/worktree_bridge.ron");
        assert!(
            !WorktreeBridgeConfig::load_or_default(config_path)
                .unwrap()
                .enabled
        );
        let mut config = WorktreeBridgeConfig::default();
        config.buffer_capacity = 0;
        assert!(config.validate().is_err());
    }

    #[test]
    fn bridge_queue_is_bounded_and_drops_oldest() {
        let queue = super::BridgeQueue {
            queue: Mutex::new(std::collections::VecDeque::new()),
            notify: tokio::sync::Notify::new(),
            dropped_count: std::sync::atomic::AtomicU64::new(0),
            capacity: 1,
        };
        let mut first = super::BridgeSummary {
            host_id: "host".to_owned(),
            team_id: "team".to_owned(),
            task_id: "task-1".to_owned(),
            attempt: 1,
            epoch: 1,
            state: "Entered".to_owned(),
            outcome: "run".to_owned(),
            trace_id: "trace".to_owned(),
            correlation_id: "correlation".to_owned(),
        };
        queue.enqueue(first.clone());
        first.task_id = "task-2".to_owned();
        queue.enqueue(first);
        assert_eq!(
            queue
                .dropped_count
                .load(std::sync::atomic::Ordering::Relaxed),
            1
        );
        assert_eq!(queue.pop().unwrap().summary.task_id, "task-2");
    }

    #[tokio::test]
    async fn bridge_redacts_local_paths_and_command_output() {
        let hooks = HookDispatcher::disabled();
        let teams = teams(TeamSystemConfig::default());
        register_worktree_bridge(
            WorktreeBridgeConfig {
                enabled: true,
                host_id: "host-a".to_owned(),
                ..Default::default()
            },
            &hooks,
            Arc::clone(&teams),
        )
        .unwrap();
        hooks.dispatch(summary_context()).await;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        let bridge = loop {
            if let Some(message) = teams
                .drain_for_turn(8)
                .unwrap()
                .into_iter()
                .find(|message| message.kind == "worktree_summary")
            {
                break message;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "bridge summary was not published"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        for forbidden in ["/tmp/private", "secret output", "full diff"] {
            assert!(!bridge.payload_toon.contains(forbidden));
        }
        for field in [
            "host_id",
            "team_id",
            "task_id",
            "attempt",
            "epoch",
            "state",
            "outcome",
            "trace_id",
            "correlation_id",
        ] {
            assert!(bridge.payload_toon.contains(field));
        }
    }

    #[tokio::test]
    #[ignore = "requires a local Mosquitto broker; run just test-teams-brokers"]
    async fn mqtt_broker_integration_forwards_redacted_worktree_bridge_summary()
    -> anyhow::Result<()> {
        let broker_url = std::env::var("S15_MQTT_BROKER_URL")
            .context("S15_MQTT_BROKER_URL must be set by just test-teams-brokers")?;
        let unique_id = unique_test_id();
        let topic = format!("s15/worktree-bridge/{unique_id}");
        let mut subscriber_url =
            reqwest::Url::parse(&broker_url).context("Invalid test MQTT broker URL")?;
        subscriber_url
            .query_pairs_mut()
            .append_pair("client_id", &format!("worktree-bridge-{unique_id}"));
        let options = rumqttc::MqttOptions::parse_url(subscriber_url.as_str())
            .context("Invalid test MQTT broker options")?;
        let (client, mut eventloop) = rumqttc::AsyncClient::new(options, 16);
        client
            .subscribe(&topic, rumqttc::QoS::AtMostOnce)
            .await
            .context("Failed to subscribe test MQTT receiver")?;

        let (subscribed_tx, subscribed_rx) = tokio::sync::oneshot::channel();
        let (payload_tx, payload_rx) = tokio::sync::oneshot::channel();
        let eventloop_task = tokio::spawn(async move {
            let mut subscribed_tx = Some(subscribed_tx);
            loop {
                match eventloop.poll().await? {
                    rumqttc::Event::Incoming(rumqttc::Packet::SubAck(_)) => {
                        if let Some(subscribed_tx) = subscribed_tx.take() {
                            let _ = subscribed_tx.send(());
                        }
                    }
                    rumqttc::Event::Incoming(rumqttc::Packet::Publish(publish)) => {
                        let _ = payload_tx.send(publish.payload.to_vec());
                        return Ok::<(), rumqttc::ConnectionError>(());
                    }
                    _ => {}
                }
            }
        });
        tokio::time::timeout(Duration::from_secs(5), subscribed_rx)
            .await
            .context("Timed out waiting for MQTT bridge-test subscription")?
            .context("MQTT receiver stopped before subscribing")?;

        let hooks = Arc::new(HookDispatcher::disabled());
        let mut team_config = TeamSystemConfig {
            backend: TransportBackend::Mqtt,
            ..Default::default()
        };
        team_config.mqtt.broker_url = broker_url;
        team_config.mqtt.qos = 1;
        team_config.mqtt.topics.publish = topic;
        let teams = teams_with_hooks(team_config, Arc::clone(&hooks));
        register_worktree_bridge(
            WorktreeBridgeConfig {
                enabled: true,
                host_id: "integration-host".to_owned(),
                max_retries: 0,
                ..Default::default()
            },
            &hooks,
            teams,
        )?;
        hooks.dispatch(summary_context()).await;

        let payload = tokio::time::timeout(Duration::from_secs(10), payload_rx)
            .await
            .context("Timed out waiting for MQTT worktree bridge summary")?
            .context("MQTT receiver stopped before receiving the bridge summary")?;
        eventloop_task
            .await
            .context("MQTT bridge-test receiver task panicked")?
            .context("MQTT bridge-test event loop failed")?;
        let message: TeamMessage =
            serde_json::from_slice(&payload).context("Invalid MQTT team message JSON")?;
        assert_redacted_bridge_message(&message);
        assert!(message.payload_toon.contains("integration-host"));
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires a local NATS broker; run just test-teams-brokers"]
    async fn nats_broker_integration_forwards_redacted_worktree_bridge_summary()
    -> anyhow::Result<()> {
        let server_url = std::env::var("S15_NATS_SERVER_URL")
            .context("S15_NATS_SERVER_URL must be set by just test-teams-brokers")?;
        let subject_prefix = format!("s15.worktree_bridge.{}", unique_test_id());
        let client = async_nats::connect(&server_url)
            .await
            .context("Failed to connect test NATS receiver")?;
        let mut subscriber = client
            .subscribe(format!("{subject_prefix}.messages"))
            .await
            .context("Failed to subscribe test NATS receiver")?;
        client
            .flush()
            .await
            .context("Failed to flush NATS bridge-test subscription")?;

        let hooks = Arc::new(HookDispatcher::disabled());
        let team_config = TeamSystemConfig {
            backend: TransportBackend::Nats,
            nats: crate::teams::NatsConfig {
                servers: vec![server_url],
                subject_prefix,
                ..Default::default()
            },
            ..Default::default()
        };
        let teams = teams_with_hooks(team_config, Arc::clone(&hooks));
        register_worktree_bridge(
            WorktreeBridgeConfig {
                enabled: true,
                host_id: "integration-host".to_owned(),
                max_retries: 0,
                ..Default::default()
            },
            &hooks,
            teams,
        )?;
        hooks.dispatch(summary_context()).await;

        let received = tokio::time::timeout(Duration::from_secs(10), subscriber.next())
            .await
            .context("Timed out waiting for NATS worktree bridge summary")?
            .context("NATS subscription ended before receiving the bridge summary")?;
        let message: TeamMessage =
            serde_json::from_slice(&received.payload).context("Invalid NATS team message JSON")?;
        assert_redacted_bridge_message(&message);
        assert!(message.payload_toon.contains("integration-host"));
        Ok(())
    }

    #[tokio::test]
    async fn otel_bridge_publish_emits_exported_span() {
        let _subscriber_lock = crate::test_telemetry::lock_test_subscriber();
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let subscriber = tracing_subscriber::registry().with(
            tracing_opentelemetry::layer().with_tracer(provider.tracer("worktree-bridge-tests")),
        );
        let exercise = async {
            let team_system = teams(TeamSystemConfig::default());
            let queue = super::BridgeQueue {
                queue: Mutex::new(std::collections::VecDeque::new()),
                notify: tokio::sync::Notify::new(),
                dropped_count: std::sync::atomic::AtomicU64::new(0),
                capacity: 2,
            };
            let summary = super::BridgeSummary {
                host_id: "host".to_owned(),
                team_id: "team".to_owned(),
                task_id: "task-1".to_owned(),
                attempt: 2,
                epoch: 9,
                state: "Entered".to_owned(),
                outcome: "run_succeeded".to_owned(),
                trace_id: "trace".to_owned(),
                correlation_id: "correlation".to_owned(),
            };
            let item = super::QueuedSummary {
                summary,
                retries: 0,
            };
            let span = tracing::info_span!(
                "worktree.bridge.delivery",
                bridge.outcome = tracing::field::Empty,
                bridge.transport = tracing::field::Empty,
                bridge.dropped_count = tracing::field::Empty
            );
            super::publish_one(
                &team_system,
                &item,
                &queue,
                &WorktreeBridgeConfig::default(),
            )
            .instrument(span)
            .await
            .unwrap();
            provider.force_flush().unwrap();
            exporter.get_finished_spans().unwrap()
        };
        let spans = exercise
            .instrument(tracing::info_span!("bridge-test"))
            .with_subscriber(subscriber)
            .await;
        let bridge_span = spans
            .iter()
            .find(|span| span.name == "worktree.bridge.delivery")
            .expect("bridge delivery span was not exported");
        for key in ["bridge.outcome", "bridge.transport", "bridge.dropped_count"] {
            assert!(
                bridge_span
                    .attributes
                    .iter()
                    .any(|attribute| attribute.key.as_str() == key)
            );
        }
        provider.shutdown().unwrap();
    }

    #[tokio::test]
    async fn broker_down_does_not_block_worktree_closeout() {
        let root = std::env::temp_dir().join(format!(
            "bridge-down-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&root).unwrap();
        let git = |args: &[&str]| {
            let output = Command::new("git")
                .arg("-C")
                .arg(&root)
                .args(args)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
        };
        git(&["init", "-q"]);
        git(&["config", "user.email", "bridge@example.invalid"]);
        git(&["config", "user.name", "Bridge Test"]);
        fs::write(root.join("README"), "base").unwrap();
        git(&["add", "README"]);
        git(&["-c", "commit.gpgsign=false", "commit", "-qm", "initial"]);

        let mut task_config = TaskSystemConfig::default();
        task_config.storage_dir = root.join("tasks");
        let tasks = Arc::new(NaiveTaskSystem::open(&task_config).unwrap());
        let task = tasks
            .create_task(TaskCreateInput {
                subject: "bridge closeout".to_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        let task = tasks
            .claim_task(&task.id, "worker-a", "builder", "test")
            .await
            .unwrap()
            .unwrap();
        let attempt = task.attempt_count.max(1);
        tasks
            .update_task(
                &task.id,
                TaskUpdateInput {
                    binding_epoch: Some(5),
                    binding_attempt: Some(attempt),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        let hooks = Arc::new(HookDispatcher::disabled());
        let mut team_config = TeamSystemConfig::default();
        team_config.backend = crate::teams::TransportBackend::Mqtt;
        team_config.mqtt.broker_url = "mqtt://127.0.0.1:1".to_owned();
        let teams = teams(team_config);
        register_worktree_bridge(
            WorktreeBridgeConfig {
                enabled: true,
                publish_timeout_ms: 500,
                max_retries: 0,
                retry_delay_ms: 0,
                ..Default::default()
            },
            &hooks,
            Arc::clone(&teams),
        )
        .unwrap();
        let manager = WorktreeManager::new(
            WorktreeManagerConfig::new(root.join(".worktrees"), &root, false),
            tasks,
            hooks,
            Arc::new(Mutex::new(PermissionManager::allow_all_for_tests())),
        )
        .unwrap();
        manager
            .create("bridge-lane", Some(&task.id), attempt)
            .await
            .unwrap();
        manager
            .enter("bridge-lane", &task.id, "worker-a", attempt, 5)
            .await
            .unwrap();

        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            if teams
                .drain_for_turn(16)
                .unwrap()
                .iter()
                .any(|message| message.kind == "worktree_summary")
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "bridge did not begin publishing to the unavailable broker"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        let started = Instant::now();
        manager
            .closeout(
                "bridge-lane",
                &task.id,
                "worker-a",
                attempt,
                5,
                false,
                false,
            )
            .await
            .unwrap();
        assert!(started.elapsed() < Duration::from_millis(250));
    }
}
