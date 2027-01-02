mod config;

pub use config::{
    A2aConfig, A2aPeer, AutonomousConfig, MqttConfig, MqttTlsConfig, MqttTopics, NatsConfig,
    NatsJetStreamConfig, TeamSystemConfig, TransportBackend,
};
pub mod worker;
pub mod worktree;
pub mod worktree_bridge;

pub type TeamsConfig = TeamSystemConfig;
pub type TransportPatch = TransportConfigPatch;
pub type A2aPeerConfig = A2aPeer;

use std::{
    collections::{HashSet, VecDeque},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use chrono::Utc;
use opentelemetry::trace::TraceContextExt;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use tracing::instrument;

use crate::{
    hooks::{HookContext, HookDispatcher, HookEvent},
    permission::{PermissionBehavior, PermissionManager},
};

const MAX_TEAM_MESSAGE_PAYLOAD_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq, Default)]
pub struct TransportConfigPatch {
    #[serde(default)]
    pub mqtt_broker_url: Option<String>,
    #[serde(default)]
    pub mqtt_publish_topic: Option<String>,
    #[serde(default)]
    pub mqtt_subscribe_topic: Option<String>,
    #[serde(default)]
    pub mqtt_qos: Option<u8>,
    #[serde(default)]
    pub mqtt_tls_enabled: Option<bool>,
    #[serde(default)]
    pub nats_servers: Option<Vec<String>>,
    #[serde(default)]
    pub nats_subject_prefix: Option<String>,
    #[serde(default)]
    pub nats_headers: Option<std::collections::BTreeMap<String, String>>,
    #[serde(default)]
    pub nats_jetstream_enabled: Option<bool>,
    #[serde(default)]
    pub a2a_timeout_ms: Option<u64>,
    #[serde(default)]
    pub a2a_discovery: Option<bool>,
    #[serde(default)]
    pub role_mappings: Option<std::collections::BTreeMap<String, String>>,
}

impl TransportConfigPatch {
    pub fn from_ron(text: &str) -> Result<Self> {
        Ok(ron::from_str(text)?)
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct TeamMessage {
    pub id: String,
    pub kind: String,
    pub team_id: String,
    #[serde(default)]
    pub sender_id: String,
    pub sender_role: String,
    pub recipient: Option<String>,
    /// TOON payload, capped at 65,536 UTF-8 bytes by the publish and receive APIs.
    pub payload_toon: String,
    pub trace_id: String,
    pub span_id: String,
    pub correlation_id: String,
}

pub type TeamEnvelope = TeamMessage;

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct TransportStatus {
    pub backend: TransportBackend,
    pub team_id: String,
    pub role: String,
    pub queue_depth: usize,
    pub a2a_peers: usize,
    pub last_switch_source: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct TransportSwitchResult {
    pub previous: TransportBackend,
    pub current: TransportBackend,
    pub fallback: bool,
    pub source: String,
}

#[derive(Debug, Default)]
struct TeamState {
    config: TeamSystemConfig,
    inbox: VecDeque<TeamMessage>,
    message_ids: MessageIdWindow,
    last_switch_source: Option<String>,
}

#[derive(Debug, Default)]
struct MessageIdWindow {
    capacity: usize,
    ids: VecDeque<String>,
    seen: HashSet<String>,
}

impl MessageIdWindow {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            ..Self::default()
        }
    }

    fn insert(&mut self, id: String) -> bool {
        if self.seen.contains(&id) {
            return false;
        }
        if self.ids.len() == self.capacity
            && let Some(expired) = self.ids.pop_front()
        {
            self.seen.remove(&expired);
        }
        self.seen.insert(id.clone());
        self.ids.push_back(id);
        true
    }
}

fn validate_payload_toon(payload: &str) -> Result<()> {
    if payload.len() > MAX_TEAM_MESSAGE_PAYLOAD_BYTES {
        bail!(
            "Team message TOON payload exceeds the {}-byte limit",
            MAX_TEAM_MESSAGE_PAYLOAD_BYTES
        );
    }
    Ok(())
}

#[async_trait]
pub(crate) trait TeamTransport: Send + Sync {
    async fn publish(
        &self,
        config: &TeamSystemConfig,
        message: &TeamMessage,
        recipient: Option<&str>,
    ) -> Result<()>;
}

struct NetworkTeamTransport;

#[async_trait]
impl TeamTransport for NetworkTeamTransport {
    async fn publish(
        &self,
        config: &TeamSystemConfig,
        message: &TeamMessage,
        recipient: Option<&str>,
    ) -> Result<()> {
        match config.backend {
            TransportBackend::Naive => Ok(()),
            TransportBackend::Mqtt => mqtt_publish(&config.mqtt, message).await,
            TransportBackend::Nats => nats_publish(&config.nats, message).await,
            TransportBackend::A2a => a2a_publish(&config.a2a, message, recipient).await,
        }
    }
}

pub struct TeamMessageSystem {
    state: Mutex<TeamState>,
    hooks: Arc<HookDispatcher>,
    permissions: Arc<Mutex<PermissionManager>>,
    transport: Arc<dyn TeamTransport>,
    reentry_guard: AtomicBool,
    message_sequence: AtomicU64,
    inbox_changed: Notify,
}

impl TeamMessageSystem {
    pub fn inbox_notifier(&self) -> &Notify {
        &self.inbox_changed
    }

    pub fn turn_inbox_limit(&self) -> usize {
        self.lock_state()
            .map(|state| state.config.turn_inbox_limit)
            .unwrap_or(16)
    }

    pub fn autonomous_config(&self) -> AutonomousConfig {
        self.lock_state()
            .map(|state| state.config.autonomous.clone())
            .unwrap_or_default()
    }

    pub(crate) fn load_or_default(
        path: impl AsRef<std::path::Path>,
        hooks: Arc<HookDispatcher>,
        permissions: Arc<Mutex<PermissionManager>>,
    ) -> Result<Self> {
        let config = TeamSystemConfig::load_or_default(path)?;
        Self::with_transport(config, hooks, permissions, Arc::new(NetworkTeamTransport))
    }

    pub(crate) fn new(
        config: TeamSystemConfig,
        hooks: Arc<HookDispatcher>,
        permissions: Arc<Mutex<PermissionManager>>,
    ) -> Result<Self> {
        Self::with_transport(config, hooks, permissions, Arc::new(NetworkTeamTransport))
    }

    #[cfg(test)]
    pub(crate) fn new_with_transport(
        config: TeamSystemConfig,
        hooks: Arc<HookDispatcher>,
        permissions: Arc<Mutex<PermissionManager>>,
        transport: Arc<dyn TeamTransport>,
    ) -> Result<Self> {
        Self::with_transport(config, hooks, permissions, transport)
    }

    fn with_transport(
        config: TeamSystemConfig,
        hooks: Arc<HookDispatcher>,
        permissions: Arc<Mutex<PermissionManager>>,
        transport: Arc<dyn TeamTransport>,
    ) -> Result<Self> {
        config.validate()?;
        let message_id_capacity = config.max_queue_depth;
        Ok(Self {
            state: Mutex::new(TeamState {
                config,
                inbox: VecDeque::new(),
                message_ids: MessageIdWindow::new(message_id_capacity),
                last_switch_source: None,
            }),
            hooks,
            permissions,
            transport,
            reentry_guard: AtomicBool::new(false),
            message_sequence: AtomicU64::new(0),
            inbox_changed: Notify::new(),
        })
    }

    #[instrument(
        name = "team.transport.switch",
        skip(self, backend, source),
        fields(team.id = tracing::field::Empty, team.transport = tracing::field::Empty,
            team.switch_source = tracing::field::Empty, msg.outcome = tracing::field::Empty)
    )]
    pub fn set_transport_backend(
        &self,
        backend: impl AsRef<str>,
        source: impl AsRef<str>,
    ) -> Result<TransportSwitchResult> {
        let backend_text = backend.as_ref();
        let source_text = source.as_ref().trim();
        if source_text.is_empty() {
            bail!("Transport switch source must not be empty");
        }
        let target = match TransportBackend::parse(backend_text) {
            Ok(target) => target,
            Err(error) => {
                if let Ok(mut state) = self.lock_state() {
                    state.config.backend = TransportBackend::Naive;
                    state.last_switch_source = Some(source_text.to_owned());
                }
                tracing::Span::current().record("msg.outcome", "fallback_naive");
                self.dispatch_team_event(
                    HookEvent::TeamTransportSwitchFailed,
                    format!(
                        "team_error[1]{{source,message,fallback}}:{},{},{}",
                        crate::types::toon_string(source_text),
                        crate::types::toon_string(&error.to_string()),
                        crate::types::toon_string("naive")
                    ),
                );
                return Err(error);
            }
        };
        tracing::Span::current().record("team.switch_source", source_text);
        if self.reentry_guard.load(Ordering::Acquire) {
            let error = anyhow::anyhow!(
                "Re-entrant team transport switch blocked for source '{source_text}'"
            );
            self.dispatch_team_event(
                HookEvent::TeamTransportSwitchFailed,
                format!(
                    "team_error[1]{{source,message}}:{},{}",
                    crate::types::toon_string(source_text),
                    crate::types::toon_string(&error.to_string())
                ),
            );
            return Err(error);
        }
        if !self.permission_allows("team_transport_switch", backend_text)? {
            bail!("Permission denied for team transport switch");
        }

        self.reentry_guard.store(true, Ordering::Release);
        let result: Result<TransportSwitchResult> = (|| {
            let mut state = self.lock_state()?;
            let previous = state.config.backend;
            tracing::Span::current().record("team.id", state.config.team_id.as_str());
            tracing::Span::current().record("team.transport", target.as_str());

            if !matches!(target, TransportBackend::Naive) {
                self.validate_target_config(&state.config, target)?;
            }
            state.config.backend = target;
            state.last_switch_source = Some(source_text.to_owned());
            Ok(TransportSwitchResult {
                previous,
                current: target,
                fallback: false,
                source: source_text.to_owned(),
            })
        })();
        self.reentry_guard.store(false, Ordering::Release);

        match result {
            Ok(result) => {
                tracing::Span::current().record("msg.outcome", "switched");
                self.dispatch_team_event(
                    HookEvent::TeamTransportSwitched,
                    format!(
                        "team_transport[1]{{previous,current,source}}:{},{},{}",
                        crate::types::toon_string(result.previous.as_str()),
                        crate::types::toon_string(result.current.as_str()),
                        crate::types::toon_string(source_text)
                    ),
                );
                Ok(result)
            }
            Err(error) => {
                tracing::Span::current().record("msg.outcome", "fallback_naive");
                let mut fallback = self.lock_state()?;
                fallback.config.backend = TransportBackend::Naive;
                fallback.last_switch_source = Some(source_text.to_owned());
                self.dispatch_team_event(
                    HookEvent::TeamTransportSwitchFailed,
                    format!(
                        "team_error[1]{{source,message,fallback}}:{},{},{}",
                        crate::types::toon_string(source_text),
                        crate::types::toon_string(&error.to_string()),
                        crate::types::toon_string("naive")
                    ),
                );
                Err(error)
            }
        }
    }

    pub fn update_transport_config(
        &self,
        patch: TransportConfigPatch,
        source: impl AsRef<str>,
    ) -> Result<TeamSystemConfig> {
        let source = source.as_ref();
        if source.trim().is_empty() {
            bail!("Transport config source must not be empty");
        }
        if self.reentry_guard.load(Ordering::Acquire) {
            bail!("Re-entrant team transport config update blocked");
        }
        if !self.permission_allows("team_transport_update", &ron::ser::to_string(&patch)?)? {
            bail!("Permission denied for team transport config update");
        }
        let mut state = self.lock_state()?;
        let mut next = state.config.clone();
        if let Some(value) = patch.mqtt_broker_url {
            next.mqtt.broker_url = value;
        }
        if let Some(value) = patch.mqtt_publish_topic {
            next.mqtt.topics.publish = value;
        }
        if let Some(value) = patch.mqtt_subscribe_topic {
            next.mqtt.topics.subscribe = value;
        }
        if let Some(value) = patch.mqtt_qos {
            next.mqtt.qos = value;
        }
        if let Some(value) = patch.mqtt_tls_enabled {
            next.mqtt.tls.enabled = value;
        }
        if let Some(value) = patch.nats_servers {
            next.nats.servers = value;
        }
        if let Some(value) = patch.nats_subject_prefix {
            next.nats.subject_prefix = value;
        }
        if let Some(value) = patch.nats_headers {
            next.nats.headers = value;
        }
        if let Some(value) = patch.nats_jetstream_enabled {
            next.nats.jetstream.enabled = value;
        }
        if let Some(value) = patch.a2a_timeout_ms {
            next.a2a.timeout_ms = value;
        }
        if let Some(value) = patch.a2a_discovery {
            next.a2a.discovery = value;
        }
        if let Some(value) = patch.role_mappings {
            next.a2a.role_mappings = value;
        }
        if let Err(error) = next.validate() {
            state.config.backend = TransportBackend::Naive;
            state.last_switch_source = Some(source.to_owned());
            drop(state);
            self.dispatch_team_event(
                HookEvent::TeamTransportSwitchFailed,
                format!(
                    "team_error[1]{{source,message,fallback}}:{},{},{}",
                    crate::types::toon_string(source),
                    crate::types::toon_string(&error.to_string()),
                    crate::types::toon_string("naive")
                ),
            );
            return Err(error);
        }
        state.config = next.clone();
        state.last_switch_source = Some(source.to_owned());
        drop(state);
        self.dispatch_team_event(
            HookEvent::TeamConfigUpdated,
            format!(
                "team_config_update[1]{{backend,source}}:{},{}",
                crate::types::toon_string(next.backend.as_str()),
                crate::types::toon_string(source)
            ),
        );
        Ok(next)
    }

    pub fn register_a2a_peer(
        &self,
        peer: A2aPeer,
        source: impl AsRef<str>,
    ) -> Result<Vec<A2aPeer>> {
        let source = source.as_ref();
        config::validate_a2a_peer(&peer)?;
        if self.reentry_guard.load(Ordering::Acquire) {
            bail!("Re-entrant A2A peer registration blocked");
        }
        if !self.permission_allows("team_a2a_register", &ron::ser::to_string(&peer)?)? {
            bail!("Permission denied for A2A peer registration");
        }
        let mut state = self.lock_state()?;
        if state
            .a2a_peers()
            .iter()
            .any(|existing| existing.name == peer.name)
        {
            bail!("A2A peer name '{}' is already registered", peer.name);
        }
        state.config.a2a.peers.push(peer.clone());
        state.last_switch_source = Some(source.to_owned());
        let peers = state.config.a2a.peers.clone();
        drop(state);
        self.dispatch_team_event(
            HookEvent::TeamPeerRegistered,
            format!(
                "team_peer[1]{{name,url,role,source}}:{},{},{},{}",
                crate::types::toon_string(&peer.name),
                crate::types::toon_string(&peer.url),
                crate::types::toon_string(&peer.role),
                crate::types::toon_string(source)
            ),
        );
        Ok(peers)
    }

    pub fn transport_status(&self) -> Result<TransportStatus> {
        let state = self.lock_state()?;
        Ok(TransportStatus {
            backend: state.config.backend,
            team_id: state.config.team_id.clone(),
            role: state.config.role.clone(),
            queue_depth: state.inbox.len(),
            a2a_peers: state.config.a2a.peers.len(),
            last_switch_source: state.last_switch_source.clone(),
        })
    }

    #[instrument(
        name = "team.message.publish",
        skip(self, kind, payload_toon),
        fields(team.id=tracing::field::Empty, team.transport=tracing::field::Empty,
            team.role=tracing::field::Empty, msg.id=tracing::field::Empty,
            msg.kind=tracing::field::Empty, msg.queue_depth=tracing::field::Empty,
            msg.duration_ms=tracing::field::Empty, msg.outcome=tracing::field::Empty)
    )]
    pub fn publish(
        &self,
        kind: impl AsRef<str>,
        payload_toon: impl AsRef<str>,
        recipient: Option<String>,
    ) -> Result<TeamMessage> {
        self.publish_from(kind, payload_toon, recipient, None)
    }

    pub fn publish_from(
        &self,
        kind: impl AsRef<str>,
        payload_toon: impl AsRef<str>,
        recipient: Option<String>,
        sender_id: Option<String>,
    ) -> Result<TeamMessage> {
        let started = Instant::now();
        let kind = kind.as_ref();
        let payload_toon = payload_toon.as_ref();
        if kind.trim().is_empty() {
            bail!("Team message kind must not be empty");
        }
        validate_payload_toon(payload_toon)?;
        let mut state = self.lock_state()?;
        let sequence = self.message_sequence.fetch_add(1, Ordering::Relaxed) + 1;
        let trace = current_trace_ids();
        let message = TeamMessage {
            id: format!(
                "{}-{}-{}",
                state.config.team_id,
                Utc::now().timestamp_millis(),
                sequence
            ),
            kind: kind.to_owned(),
            team_id: state.config.team_id.clone(),
            sender_id: sender_id.unwrap_or_else(|| state.config.role.clone()),
            sender_role: state.config.role.clone(),
            recipient,
            payload_toon: payload_toon.to_owned(),
            trace_id: trace.0,
            span_id: trace.1,
            correlation_id: trace.2,
        };
        state.message_ids.insert(message.id.clone());
        if state.inbox.len() >= state.config.max_queue_depth {
            state.inbox.pop_front();
        }
        state.inbox.push_back(message.clone());
        let queue_depth = state.inbox.len();
        drop(state);
        self.inbox_changed.notify_one();

        let span = tracing::Span::current();
        span.record("team.id", message.team_id.as_str());
        span.record("team.role", message.sender_role.as_str());
        span.record("team.transport", self.transport_status()?.backend.as_str());
        span.record("msg.id", message.id.as_str());
        span.record("msg.kind", message.kind.as_str());
        span.record("msg.kind", message.kind.as_str());
        span.record("msg.queue_depth", queue_depth as i64);
        span.record("msg.duration_ms", started.elapsed().as_millis() as i64);
        span.record("msg.outcome", "queued");
        self.dispatch_team_event(
            HookEvent::TeamMessagePublished,
            format!(
                "team_message[1]{{id,kind,trace_id,correlation_id,queue_depth}}:{},{},{},{},{}",
                crate::types::toon_string(&message.id),
                crate::types::toon_string(&message.kind),
                crate::types::toon_string(&message.trace_id),
                crate::types::toon_string(&message.correlation_id),
                queue_depth
            ),
        );
        Ok(message)
    }

    pub async fn publish_async(
        &self,
        kind: impl AsRef<str>,
        payload_toon: impl AsRef<str>,
        recipient: Option<String>,
    ) -> Result<TeamMessage> {
        let message = self.publish(kind, payload_toon, recipient.clone())?;
        let config = self.lock_state()?.config.clone();
        self.transport
            .publish(&config, &message, recipient.as_deref())
            .await?;
        Ok(message)
    }

    /// Accepts a transport-delivered envelope unless its ID is still in the
    /// bounded recent-message window.
    ///
    /// Returns `true` when the envelope is queued and `false` when it is a
    /// duplicate within the window. The window uses the configured inbox
    /// capacity so old IDs become admissible again after enough unique
    /// messages have passed through it. Payloads over 65,536 UTF-8 bytes are
    /// rejected before changing the inbox or deduplication window.
    #[instrument(
        name = "team.message.receive",
        skip(self, message),
        fields(team.id = %message.team_id, msg.id = %message.id, msg.outcome = tracing::field::Empty)
    )]
    pub fn receive(&self, message: TeamMessage) -> Result<bool> {
        if message.id.trim().is_empty() {
            bail!("Received team message ID must not be empty");
        }
        validate_payload_toon(&message.payload_toon)?;
        let mut state = self.lock_state()?;
        if !state.message_ids.insert(message.id.clone()) {
            tracing::Span::current().record("msg.outcome", "duplicate");
            return Ok(false);
        }
        if state.inbox.len() >= state.config.max_queue_depth {
            state.inbox.pop_front();
        }
        state.inbox.push_back(message);
        drop(state);
        self.inbox_changed.notify_one();
        tracing::Span::current().record("msg.outcome", "queued");
        Ok(true)
    }

    #[instrument(
        name = "team.inbox.drain",
        skip(self),
        fields(team.id=tracing::field::Empty, team.transport=tracing::field::Empty,
            team.role=tracing::field::Empty, msg.queue_depth=tracing::field::Empty,
            msg.duration_ms=tracing::field::Empty, msg.outcome=tracing::field::Empty)
    )]
    pub fn drain_for_turn(&self, limit: usize) -> Result<Vec<TeamMessage>> {
        let started = Instant::now();
        let mut state = self.lock_state()?;
        let limit = limit
            .min(state.config.turn_inbox_limit)
            .min(state.config.max_queue_depth);
        let count = limit.min(state.inbox.len());
        let messages = state.inbox.drain(..count).collect::<Vec<_>>();
        let queue_depth = state.inbox.len();
        drop(state);

        let span = tracing::Span::current();
        let status = self.transport_status()?;
        span.record("team.id", status.team_id.as_str());
        span.record("team.transport", status.backend.as_str());
        span.record("team.role", status.role.as_str());
        span.record("msg.queue_depth", queue_depth as i64);
        span.record("msg.duration_ms", started.elapsed().as_millis() as i64);
        span.record("msg.outcome", "drained");
        self.dispatch_team_event(
            HookEvent::TeamInboxDrained,
            format!(
                "team_inbox[1]{{count,queue_depth}}:{},{}",
                messages.len(),
                queue_depth
            ),
        );
        Ok(messages)
    }

    pub(crate) fn with_empty_inbox<T>(&self, action: impl FnOnce() -> T) -> Result<Option<T>> {
        let state = self.lock_state()?;
        if state.inbox.is_empty() {
            Ok(Some(action()))
        } else {
            Ok(None)
        }
    }

    pub fn render_drain_toon(&self, messages: &[TeamMessage]) -> String {
        if messages.is_empty() {
            return String::new();
        }
        let mut output = format!(
            "team_inbox[{}]{{id,kind,role,payload,trace_id,correlation_id}}:",
            messages.len()
        );
        for (index, message) in messages.iter().enumerate() {
            if index > 0 {
                output.push('\n');
            }
            output.push_str(
                &[
                    crate::types::toon_string(&message.id),
                    crate::types::toon_string(&message.kind),
                    crate::types::toon_string(&message.sender_role),
                    crate::types::toon_string(&message.payload_toon),
                    crate::types::toon_string(&message.trace_id),
                    crate::types::toon_string(&message.correlation_id),
                ]
                .join(","),
            );
        }
        output
    }

    fn validate_target_config(
        &self,
        config: &TeamSystemConfig,
        target: TransportBackend,
    ) -> Result<()> {
        match target {
            TransportBackend::Naive => Ok(()),
            TransportBackend::Mqtt => {
                config.validate()?;
                if config.mqtt.qos > 2 {
                    bail!("Invalid MQTT QoS");
                }
                Ok(())
            }
            TransportBackend::Nats => {
                config.validate()?;
                if config.nats.servers.is_empty() {
                    bail!("NATS has no servers");
                }
                Ok(())
            }
            TransportBackend::A2a => {
                config.validate()?;
                Ok(())
            }
        }
    }

    fn permission_allows(&self, tool_name: &str, payload: &str) -> Result<bool> {
        let manager = self
            .permissions
            .lock()
            .map_err(|error| anyhow::anyhow!("Permission manager mutex is poisoned: {error}"))?;
        Ok(manager.check(tool_name, payload).0 == PermissionBehavior::Allow)
    }

    fn lock_state(&self) -> Result<std::sync::MutexGuard<'_, TeamState>> {
        self.state
            .lock()
            .map_err(|error| anyhow::anyhow!("Team message state mutex is poisoned: {error}"))
    }

    fn dispatch_team_event(&self, event: HookEvent, payload_toon: String) {
        let hooks = Arc::clone(&self.hooks);
        let context = HookContext {
            event: event.as_name().to_owned(),
            tool_name: Some("team_message_system".to_owned()),
            tool_input: None,
            tool_output: Some(payload_toon),
            prompt: None,
            subagent_name: None,
            recovery: None,
        };
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let _ = hooks.dispatch(context).await;
            });
        }
    }
}

impl TeamState {
    fn a2a_peers(&self) -> &[A2aPeer] {
        &self.config.a2a.peers
    }
}

pub(crate) fn current_trace_ids() -> (String, String, String) {
    let context = opentelemetry::Context::current();
    let binding = context.span();
    let span_context = binding.span_context();
    let trace_id = if span_context.is_valid() {
        span_context.trace_id().to_string()
    } else {
        format!(
            "{:032x}",
            Utc::now().timestamp_nanos_opt().unwrap_or_default()
        )
    };
    let span_id = if span_context.is_valid() {
        span_context.span_id().to_string()
    } else {
        "0000000000000000".to_owned()
    };
    let correlation_id = format!(
        "team-{trace_id}-{}",
        Utc::now().timestamp_nanos_opt().unwrap_or_default()
    );
    (trace_id, span_id, correlation_id)
}

#[cfg(feature = "teams-mqtt")]
#[tracing::instrument(
    name = "team.transport.mqtt.publish",
    skip(config, message),
    fields(team.id = %message.team_id, msg.id = %message.id, msg.outcome = tracing::field::Empty)
)]
async fn mqtt_publish(config: &MqttConfig, message: &TeamMessage) -> Result<()> {
    if config.tls.ca_cert.is_some()
        || config.tls.client_cert.is_some()
        || config.tls.client_key.is_some()
    {
        bail!("Custom MQTT certificates are not supported by the team transport");
    }
    if config.tls.enabled || config.broker_url.starts_with("mqtts://") {
        ensure_rustls_crypto_provider()?;
    }

    let mut broker_url =
        reqwest::Url::parse(&config.broker_url).context("Invalid MQTT broker URL")?;
    broker_url
        .query_pairs_mut()
        .append_pair("client_id", &format!("agent-teams-{}", message.id));
    let mut options = rumqttc::MqttOptions::parse_url(broker_url.as_str())
        .context("Invalid MQTT broker options")?;
    options.set_client_id(format!("agent-teams-{}", message.id));
    options.set_keep_alive(Duration::from_secs(5));
    options.set_clean_session(true);
    if config.tls.enabled && config.broker_url.starts_with("mqtt://") {
        options.set_transport(rumqttc::Transport::tls_with_default_config());
    }
    let (client, mut eventloop) = rumqttc::AsyncClient::new(options, 16);
    let timeout = Duration::from_secs(10);

    tokio::time::timeout(timeout, async {
        loop {
            if matches!(
                eventloop.poll().await?,
                rumqttc::Event::Incoming(rumqttc::Packet::ConnAck(_))
            ) {
                break;
            }
        }
        Ok::<(), rumqttc::ConnectionError>(())
    })
    .await
    .context("Timed out connecting to MQTT broker")?
    .context("Failed to connect to MQTT broker")?;

    let qos = match config.qos {
        0 => rumqttc::QoS::AtMostOnce,
        1 => rumqttc::QoS::AtLeastOnce,
        2 => rumqttc::QoS::ExactlyOnce,
        _ => bail!("Invalid MQTT QoS {}", config.qos),
    };
    let payload = serde_json::to_vec(message).context("Failed to serialize MQTT team message")?;
    client
        .publish(&config.topics.publish, qos, false, payload)
        .await
        .context("Failed to enqueue MQTT team message")?;

    tokio::time::timeout(timeout, async {
        loop {
            match eventloop.poll().await? {
                rumqttc::Event::Incoming(rumqttc::Packet::PubAck(_))
                    if qos == rumqttc::QoS::AtLeastOnce =>
                {
                    break;
                }
                rumqttc::Event::Incoming(rumqttc::Packet::PubComp(_))
                    if qos == rumqttc::QoS::ExactlyOnce =>
                {
                    break;
                }
                rumqttc::Event::Outgoing(rumqttc::Outgoing::Publish(_))
                    if qos == rumqttc::QoS::AtMostOnce =>
                {
                    break;
                }
                _ => {}
            }
        }
        Ok::<(), rumqttc::ConnectionError>(())
    })
    .await
    .context("Timed out publishing MQTT team message")?
    .context("Failed to publish MQTT team message")?;
    tracing::Span::current().record("msg.outcome", "published");
    Ok(())
}

#[cfg(not(feature = "teams-mqtt"))]
async fn mqtt_publish(_config: &MqttConfig, _message: &TeamMessage) -> Result<()> {
    bail!("MQTT team transport requires the 'teams-mqtt' Cargo feature")
}

#[cfg(feature = "teams-nats")]
#[tracing::instrument(
    name = "team.transport.nats.publish",
    skip(config, message),
    fields(team.id = %message.team_id, msg.id = %message.id, msg.outcome = tracing::field::Empty)
)]
async fn nats_publish(config: &NatsConfig, message: &TeamMessage) -> Result<()> {
    if config
        .servers
        .iter()
        .any(|server| server.starts_with("tls:"))
    {
        ensure_rustls_crypto_provider()?;
    }
    let servers = config
        .servers
        .iter()
        .map(|server| server.parse::<async_nats::ServerAddr>())
        .collect::<std::result::Result<Vec<_>, _>>()
        .context("Invalid NATS server URL")?;
    let client = tokio::time::timeout(Duration::from_secs(10), async_nats::connect(servers))
        .await
        .context("Timed out connecting to NATS servers")?
        .context("Failed to connect to NATS servers")?;
    let subject = format!("{}.messages", config.subject_prefix);
    let mut headers = async_nats::HeaderMap::new();
    for (name, value) in &config.headers {
        if name.eq_ignore_ascii_case("traceparent") {
            continue;
        }
        let name = async_nats::HeaderName::try_from(name.as_str())
            .context("Invalid configured NATS header name")?;
        let value = async_nats::HeaderValue::try_from(value.as_str())
            .context("Invalid configured NATS header value")?;
        headers.append(name, value);
    }
    if !message.trace_id.is_empty() {
        headers.append(
            "traceparent",
            format!("00-{}-{}-01", message.trace_id, message.span_id),
        );
    }
    let payload = serde_json::to_vec(message).context("Failed to serialize NATS team message")?;

    tokio::time::timeout(Duration::from_secs(10), async {
        if config.jetstream.enabled {
            let jetstream = async_nats::jetstream::new(client);
            jetstream
                .get_or_create_stream(async_nats::jetstream::stream::Config {
                    name: config.jetstream.stream.clone(),
                    subjects: vec![subject.clone()],
                    ..Default::default()
                })
                .await
                .context("Failed to create or open NATS JetStream")?;
            let acknowledgement = jetstream
                .publish_with_headers(subject, headers, payload.into())
                .await
                .context("Failed to publish NATS JetStream team message")?;
            acknowledgement
                .await
                .context("NATS JetStream did not acknowledge team message")?;
        } else {
            client
                .publish_with_headers(subject, headers, payload.into())
                .await
                .context("Failed to publish NATS team message")?;
            client
                .flush()
                .await
                .context("Failed to flush NATS team message")?;
        }
        Ok::<(), anyhow::Error>(())
    })
    .await
    .context("Timed out publishing NATS team message")??;
    tracing::Span::current().record("msg.outcome", "published");
    Ok(())
}

#[cfg(not(feature = "teams-nats"))]
async fn nats_publish(_config: &NatsConfig, _message: &TeamMessage) -> Result<()> {
    bail!("NATS team transport requires the 'teams-nats' Cargo feature")
}

#[tracing::instrument(
    name = "team.transport.a2a.publish",
    skip(config, message, recipient),
    fields(team.id = %message.team_id, msg.id = %message.id, msg.outcome = tracing::field::Empty)
)]
async fn a2a_publish(
    config: &A2aConfig,
    message: &TeamMessage,
    recipient: Option<&str>,
) -> Result<()> {
    let peer = recipient
        .and_then(|name| config.peers.iter().find(|peer| peer.name == name))
        .or_else(|| config.peers.first());
    let Some(peer) = peer else {
        return Ok(());
    };
    ensure_rustls_crypto_provider()?;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_millis(config.timeout_ms))
        .build()
        .context("Failed to build A2A HTTP client")?;
    let endpoint = if config.discovery {
        if let Some(discovery_url) = peer.discovery_url.as_deref() {
            let response = client
                .get(discovery_url)
                .send()
                .await
                .context("A2A Agent Card discovery request failed")?;
            if !response.status().is_success() {
                bail!("A2A Agent Card server returned HTTP {}", response.status());
            }
            let card = response
                .json::<serde_json::Value>()
                .await
                .context("Failed to decode A2A Agent Card")?;
            let endpoint = card
                .get("url")
                .and_then(serde_json::Value::as_str)
                .context("A2A Agent Card is missing its url field")?;
            let discovered_peer = A2aPeer {
                url: endpoint.to_owned(),
                ..peer.clone()
            };
            config::validate_a2a_peer(&discovered_peer)
                .context("A2A Agent Card contains an invalid peer URL")?;
            endpoint.to_owned()
        } else {
            peer.url.clone()
        }
    } else {
        peer.url.clone()
    };
    let mut request = client.post(endpoint).json(message);
    if !message.trace_id.is_empty() {
        request = request.header(
            "traceparent",
            format!("00-{}-{}-01", message.trace_id, message.span_id),
        );
    }
    let response = request.send().await.context("A2A task exchange failed")?;
    if !response.status().is_success() {
        bail!(
            "A2A peer '{}' returned HTTP {}",
            peer.name,
            response.status()
        );
    }
    tracing::Span::current().record("msg.outcome", "published");
    Ok(())
}

#[allow(deprecated)]
fn ensure_rustls_crypto_provider() -> Result<()> {
    if rustls::crypto::CryptoProvider::get_default().is_none()
        && rustls::crypto::ring::default_provider()
            .install_default()
            .is_err()
        && rustls::crypto::CryptoProvider::get_default().is_none()
    {
        bail!("Failed to install the rustls ring crypto provider");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        hooks::dispatcher::{NativeHook, NativeHookRegistry},
        hooks::runner::HookResponse,
        hooks::{HookConfig, HookContext},
        types::parse_toon_table,
    };
    use async_trait::async_trait;
    use futures_util::StreamExt;
    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
    use std::{
        io::{BufRead, BufReader, Read, Write},
        net::{TcpListener, TcpStream},
        path::Path,
        thread,
        time::Duration,
    };
    use tracing::{Instrument, instrument::WithSubscriber};
    use tracing_subscriber::prelude::*;

    fn system(config: TeamSystemConfig) -> TeamMessageSystem {
        let mut native = NativeHookRegistry::default();
        native.register("noop", NoopTestHook);
        TeamMessageSystem::new(
            config,
            Arc::new(HookDispatcher::from_config(HookConfig { rules: vec![] }).with_native(native)),
            Arc::new(Mutex::new(PermissionManager::allow_all_for_tests())),
        )
        .unwrap()
    }

    #[derive(Default)]
    struct RecordingTransport {
        calls: Mutex<Vec<(TransportBackend, TeamMessage, Option<String>)>>,
    }

    #[async_trait]
    impl TeamTransport for RecordingTransport {
        async fn publish(
            &self,
            config: &TeamSystemConfig,
            message: &TeamMessage,
            recipient: Option<&str>,
        ) -> Result<()> {
            self.calls.lock().unwrap().push((
                config.backend,
                message.clone(),
                recipient.map(str::to_owned),
            ));
            Ok(())
        }
    }

    fn team_message(id: &str) -> TeamMessage {
        TeamMessage {
            id: id.to_owned(),
            kind: "task".to_owned(),
            team_id: "team".to_owned(),
            sender_id: "sender".to_owned(),
            sender_role: "worker".to_owned(),
            recipient: None,
            payload_toon: "task[1]{id}:task-1".to_owned(),
            trace_id: "trace".to_owned(),
            span_id: "span".to_owned(),
            correlation_id: "correlation".to_owned(),
        }
    }

    struct NoopTestHook;

    #[async_trait]
    impl NativeHook for NoopTestHook {
        async fn execute(&self, _context: HookContext) -> anyhow::Result<HookResponse> {
            Ok(HookResponse::default())
        }
    }

    fn otel_subscriber(
        provider: &SdkTracerProvider,
    ) -> impl tracing::Subscriber + Send + Sync + 'static {
        tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("otel-team-tests")))
    }

    #[test]
    fn otel_teams_ron_config_parses_default_and_all_backends() {
        crate::test_telemetry::run_test_case(
            "teams::tests::otel_teams_ron_config_parses_default_and_all_backends",
            || {
                let path = Path::new(env!("CARGO_MANIFEST_DIR"))
                    .parent()
                    .unwrap()
                    .join("config/teams.ron");
                let default_text = std::fs::read_to_string(path).unwrap();
                let default = ron::from_str::<TeamSystemConfig>(&default_text).unwrap();
                assert_eq!(default.backend, TransportBackend::Naive);
                default.validate().unwrap();

                for backend in ["mqtt", "nats", "a2a"] {
                    let text = default_text
                        .replace("backend: \"naive\"", &format!("backend: \"{backend}\""));
                    let config = ron::from_str::<TeamSystemConfig>(&text)
                        .unwrap_or_else(|error| panic!("RON backend {backend}: {error:#}"));
                    config.validate().unwrap();
                    assert_eq!(config.backend.as_str(), backend);
                }
            },
        );
    }

    #[test]
    fn otel_teams_ron_rejects_invalid_configs() {
        crate::test_telemetry::run_test_case(
            "teams::tests::otel_teams_ron_rejects_invalid_configs",
            || {
                let invalid = ron::from_str::<TeamSystemConfig>(
                    "(backend:\"unknown\",team_id:\"test\",role:\"leader\")",
                );
                assert!(invalid.is_err());

                let mut config = TeamSystemConfig::default();
                config.mqtt.qos = 3;
                assert!(config.validate().is_err());
                config = TeamSystemConfig::default();
                config.a2a.timeout_ms = 0;
                assert!(config.validate().is_err());
            },
        );
    }

    #[test]
    fn otel_transport_ron_rejects_malformed_brokers_and_unsupported_tls() {
        crate::test_telemetry::run_test_case(
            "teams::tests::otel_transport_ron_rejects_malformed_brokers_and_unsupported_tls",
            || {
                let directory = tempfile::tempdir().unwrap();
                let path = directory.path().join("teams.ron");
                let mut malformed = Vec::new();

                let mut config = TeamSystemConfig::default();
                config.mqtt.broker_url = "mqtt://".to_owned();
                malformed.push((config, "mqtt broker URL 'mqtt://' must include a host"));

                let mut config = TeamSystemConfig::default();
                config.nats.servers = vec!["tls://".to_owned()];
                malformed.push((config, "nats server URL 'tls://' must include a host"));

                let mut config = TeamSystemConfig::default();
                config.mqtt.tls.ca_cert = Some("ca.pem".to_owned());
                malformed.push((
                    config,
                    "Custom MQTT certificates are not supported by the team transport",
                ));

                let mut config = TeamSystemConfig::default();
                config.mqtt.tls.client_cert = Some("client.pem".to_owned());
                malformed.push((
                    config,
                    "mqtt TLS client_cert and client_key must be set together",
                ));

                for (config, expected_error) in malformed {
                    std::fs::write(&path, ron::ser::to_string(&config).unwrap()).unwrap();
                    let error = TeamSystemConfig::load(&path).unwrap_err();
                    assert!(
                        format!("{error:#}").contains(expected_error),
                        "expected {expected_error:?}, got {error:#}"
                    );
                }

                let mut rustls_config = TeamSystemConfig::default();
                rustls_config.mqtt.broker_url = "mqtts://broker.example:8883".to_owned();
                rustls_config.mqtt.tls.enabled = true;
                rustls_config.nats.servers = vec!["tls://broker.example:4222".to_owned()];
                std::fs::write(&path, ron::ser::to_string(&rustls_config).unwrap()).unwrap();
                assert_eq!(TeamSystemConfig::load(&path).unwrap(), rustls_config);
            },
        );
    }

    #[tokio::test]
    async fn team_publish_routes_all_backends_through_transport_seam() {
        let transport = Arc::new(RecordingTransport::default());
        for backend in [
            TransportBackend::Naive,
            TransportBackend::Mqtt,
            TransportBackend::Nats,
            TransportBackend::A2a,
        ] {
            let config = TeamSystemConfig {
                backend,
                ..TeamSystemConfig::default()
            };
            let system = TeamMessageSystem::new_with_transport(
                config,
                Arc::new(HookDispatcher::disabled()),
                Arc::new(Mutex::new(PermissionManager::allow_all_for_tests())),
                transport.clone(),
            )
            .unwrap();
            let published = system
                .publish_async("task", "task[1]{id}:task-1", Some("worker-a".to_owned()))
                .await
                .unwrap();
            let calls = transport.calls.lock().unwrap();
            let (routed_backend, routed_message, recipient) = calls.last().unwrap();
            assert_eq!(*routed_backend, backend);
            assert_eq!(routed_message.id, published.id);
            assert_eq!(recipient.as_deref(), Some("worker-a"));
        }
        assert_eq!(transport.calls.lock().unwrap().len(), 4);
    }

    #[tokio::test]
    async fn team_payload_limit_rejects_before_queue_or_transport_on_all_backends() {
        crate::test_telemetry::run_async_test_case(
            "teams::tests::team_payload_limit_rejects_before_queue_or_transport_on_all_backends",
            async {
                let transport = Arc::new(RecordingTransport::default());
                let oversized = "x".repeat(MAX_TEAM_MESSAGE_PAYLOAD_BYTES + 1);
                for backend in [
                    TransportBackend::Naive,
                    TransportBackend::Mqtt,
                    TransportBackend::Nats,
                    TransportBackend::A2a,
                ] {
                    let config = TeamSystemConfig {
                        backend,
                        ..TeamSystemConfig::default()
                    };
                    let system = TeamMessageSystem::new_with_transport(
                        config,
                        Arc::new(HookDispatcher::disabled()),
                        Arc::new(Mutex::new(PermissionManager::allow_all_for_tests())),
                        transport.clone(),
                    )
                    .unwrap();
                    let error = system
                        .publish_async("task", &oversized, None)
                        .await
                        .unwrap_err();
                    assert!(error.to_string().contains("65536-byte limit"));
                    assert_eq!(system.transport_status().unwrap().queue_depth, 0);

                    let mut incoming = team_message(&format!("oversized-{backend:?}"));
                    incoming.payload_toon = oversized.clone();
                    assert!(system.receive(incoming.clone()).is_err());
                    assert_eq!(system.transport_status().unwrap().queue_depth, 0);

                    incoming.payload_toon = "task[1]{id}:accepted".to_owned();
                    assert!(system.receive(incoming.clone()).unwrap());
                    assert!(!system.receive(incoming).unwrap());
                }
                assert!(transport.calls.lock().unwrap().is_empty());

                let system = system(TeamSystemConfig::default());
                let at_limit = "x".repeat(MAX_TEAM_MESSAGE_PAYLOAD_BYTES);
                let message = system.publish("task", &at_limit, None).unwrap();
                assert_eq!(message.payload_toon.len(), MAX_TEAM_MESSAGE_PAYLOAD_BYTES);
                let multibyte_oversized =
                    "é".repeat(MAX_TEAM_MESSAGE_PAYLOAD_BYTES / "é".len() + 1);
                assert_eq!(
                    multibyte_oversized.len(),
                    MAX_TEAM_MESSAGE_PAYLOAD_BYTES + "é".len()
                );
                assert!(
                    system
                        .publish("task", &multibyte_oversized, None)
                        .unwrap_err()
                        .to_string()
                        .contains("65536-byte limit")
                );
                assert_eq!(system.transport_status().unwrap().queue_depth, 1);
            },
        )
        .await;
    }

    #[test]
    fn received_message_ids_deduplicate_until_the_window_wraps() {
        for backend in [
            TransportBackend::Naive,
            TransportBackend::Mqtt,
            TransportBackend::Nats,
            TransportBackend::A2a,
        ] {
            let config = TeamSystemConfig {
                backend,
                max_queue_depth: 3,
                turn_inbox_limit: 3,
                ..TeamSystemConfig::default()
            };
            let system = system(config);

            assert!(system.receive(team_message("id-a")).unwrap());
            assert!(!system.receive(team_message("id-a")).unwrap());
            assert!(system.receive(team_message("id-b")).unwrap());
            assert!(system.receive(team_message("id-c")).unwrap());
            assert!(system.receive(team_message("id-d")).unwrap());
            assert!(system.receive(team_message("id-a")).unwrap());
            assert!(!system.receive(team_message("id-a")).unwrap());

            let queued = system.drain_for_turn(3).unwrap();
            assert_eq!(
                queued
                    .iter()
                    .map(|message| message.id.as_str())
                    .collect::<Vec<_>>(),
                ["id-c", "id-d", "id-a"],
                "{backend:?}"
            );
        }
    }

    #[test]
    fn received_echo_of_a_published_message_is_deduplicated() {
        let system = system(TeamSystemConfig::default());
        let published = system.publish("task", "task[1]{id}:task-1", None).unwrap();

        assert!(!system.receive(published.clone()).unwrap());
        let queued = system.drain_for_turn(1).unwrap();
        assert_eq!(queued, [published]);
    }

    #[test]
    fn rustls_transport_urls_validate_and_crypto_provider_is_available() {
        let mut config = TeamSystemConfig::default();
        config.mqtt.broker_url = "mqtts://broker.example:8883".to_owned();
        config.mqtt.tls.enabled = true;
        config.nats.servers = vec!["tls://broker.example:4222".to_owned()];
        config.validate().unwrap();

        ensure_rustls_crypto_provider().unwrap();
        assert!(rustls::crypto::CryptoProvider::get_default().is_some());
    }

    #[test]
    fn otel_team_hooks_switch_update_register_and_fallback() {
        crate::test_telemetry::run_test_case(
            "teams::tests::otel_team_hooks_switch_update_register_and_fallback",
            || {
                let system = system(TeamSystemConfig::default());
                assert_eq!(
                    system.transport_status().unwrap().backend,
                    TransportBackend::Naive
                );

                for backend in ["mqtt", "nats", "a2a", "naive"] {
                    let result = system.set_transport_backend(backend, "native-hook");
                    assert!(result.is_ok(), "{backend}: {:?}", result.err());
                }

                let patched = system
                    .update_transport_config(
                        TransportConfigPatch {
                            mqtt_broker_url: Some("mqtt://broker.example:1883".to_owned()),
                            mqtt_qos: Some(1),
                            nats_servers: Some(vec!["nats://broker.example:4222".to_owned()]),
                            nats_jetstream_enabled: Some(true),
                            a2a_timeout_ms: Some(2500),
                            ..Default::default()
                        },
                        "native-hook",
                    )
                    .unwrap();
                assert_eq!(patched.mqtt.qos, 1);
                assert_eq!(patched.nats.servers[0], "nats://broker.example:4222");

                let peers = system
                    .register_a2a_peer(
                        A2aPeer {
                            name: "reviewer".to_owned(),
                            url: "https://peer.example/a2a".to_owned(),
                            role: "reviewer".to_owned(),
                            discovery_url: Some(
                                "https://peer.example/.well-known/agent.json".to_owned(),
                            ),
                        },
                        "native-hook",
                    )
                    .unwrap();
                assert_eq!(peers.len(), 1);
                assert_eq!(system.transport_status().unwrap().a2a_peers, 1);

                let invalid = system.update_transport_config(
                    TransportConfigPatch {
                        mqtt_broker_url: Some("ftp://invalid".to_owned()),
                        ..Default::default()
                    },
                    "native-hook",
                );
                assert!(invalid.is_err());
                assert_eq!(
                    system.transport_status().unwrap().backend,
                    TransportBackend::Naive
                );

                system.reentry_guard.store(true, Ordering::Release);
                assert!(
                    system
                        .set_transport_backend("mqtt", "hook-reentry")
                        .is_err()
                );
                system.reentry_guard.store(false, Ordering::Release);
            },
        );
    }

    #[test]
    fn otel_team_publish_drain_is_bounded_toon_and_trace_linked() {
        crate::test_telemetry::run_test_case(
            "teams::tests::otel_team_publish_drain_is_bounded_toon_and_trace_linked",
            || {
                let config = TeamSystemConfig {
                    team_id: "s15".to_owned(),
                    role: "worker".to_owned(),
                    max_queue_depth: 3,
                    turn_inbox_limit: 2,
                    ..TeamSystemConfig::default()
                };
                let system = system(config);

                system.publish("task", "task[1]{id}:\"one\"", None).unwrap();
                system.publish("task", "task[1]{id}:\"two\"", None).unwrap();
                system
                    .publish("task", "task[1]{id}:\"three\"", None)
                    .unwrap();
                system
                    .publish("task", "task[1]{id}:\"four\"", None)
                    .unwrap();
                assert_eq!(system.transport_status().unwrap().queue_depth, 3);

                let drained = system.drain_for_turn(100).unwrap();
                assert_eq!(drained.len(), 2);
                assert_eq!(system.transport_status().unwrap().queue_depth, 1);
                let toon = system.render_drain_toon(&drained);
                assert!(toon.starts_with("team_inbox[2]{"));
                assert!(
                    parse_toon_table(
                        &toon,
                        "team_inbox",
                        &[
                            "id",
                            "kind",
                            "role",
                            "payload",
                            "trace_id",
                            "correlation_id"
                        ],
                    )
                    .is_ok()
                );

                assert!(drained.iter().all(|message| !message.trace_id.is_empty()));
                assert!(
                    drained
                        .iter()
                        .all(|message| !message.correlation_id.is_empty())
                );
            },
        );
    }

    #[tokio::test]
    async fn otel_team_spans_record_transport_message_and_drain_attributes() {
        let _subscriber_lock = crate::test_telemetry::lock_test_subscriber_async().await;
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let system = system(TeamSystemConfig::default());

        async {
            system.set_transport_backend("mqtt", "otel-test").unwrap();
            system
                .publish("otel", "otel[1]{value}:\"ok\"", None)
                .unwrap();
            let _ = system.drain_for_turn(1).unwrap();
        }
        .instrument(tracing::info_span!("team-turn"))
        .with_subscriber(otel_subscriber(&provider))
        .await;

        provider.force_flush().unwrap();
        let spans = exporter.get_finished_spans().unwrap();
        assert!(
            spans
                .iter()
                .any(|span| span.name.as_ref() == "team.transport.switch")
        );
        assert!(
            spans
                .iter()
                .any(|span| span.name.as_ref() == "team.message.publish")
        );
        assert!(
            spans
                .iter()
                .any(|span| span.name.as_ref() == "team.inbox.drain")
        );
        provider.shutdown().unwrap();
    }

    #[cfg(feature = "teams-mqtt")]
    #[tokio::test]
    #[ignore = "requires a local Mosquitto broker; run just test-teams-brokers"]
    async fn mqtt_broker_integration_publishes_team_messages() -> Result<()> {
        let broker_url = std::env::var("S15_MQTT_BROKER_URL")
            .context("S15_MQTT_BROKER_URL must be set by just test-teams-brokers")?;
        let topic = format!(
            "s15/integration/{}",
            Utc::now().timestamp_nanos_opt().unwrap_or_default()
        );
        let mut subscriber_url =
            reqwest::Url::parse(&broker_url).context("Invalid test MQTT broker URL")?;
        subscriber_url
            .query_pairs_mut()
            .append_pair("client_id", "team-mqtt-integration-subscriber");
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
            .context("Timed out waiting for MQTT subscription")?
            .context("MQTT receiver task stopped before subscribing")?;

        let config = TeamSystemConfig {
            backend: TransportBackend::Mqtt,
            mqtt: MqttConfig {
                broker_url,
                qos: 1,
                topics: MqttTopics {
                    publish: topic,
                    ..Default::default()
                },
                ..Default::default()
            },
            ..Default::default()
        };
        let core_system = system(config);
        let message = core_system
            .publish_async("integration", "payload", None)
            .await?;
        let payload = tokio::time::timeout(Duration::from_secs(5), payload_rx)
            .await
            .context("Timed out waiting for MQTT team message")?
            .context("MQTT receiver stopped before receiving the team message")?;
        eventloop_task
            .await
            .context("MQTT receiver task panicked")?
            .context("MQTT receiver event loop failed")?;
        let received: TeamMessage =
            serde_json::from_slice(&payload).context("Invalid MQTT team message JSON")?;
        assert_eq!(received.id, message.id);
        assert_eq!(received.payload_toon, "payload");
        Ok(())
    }

    #[cfg(feature = "teams-nats")]
    #[tokio::test]
    #[ignore = "requires a local NATS broker; run just test-teams-brokers"]
    async fn nats_broker_integration_publishes_team_messages() -> Result<()> {
        let server_url = std::env::var("S15_NATS_SERVER_URL")
            .context("S15_NATS_SERVER_URL must be set by just test-teams-brokers")?;
        let subject_prefix = format!(
            "s15.integration.{}",
            Utc::now().timestamp_nanos_opt().unwrap_or_default()
        );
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
            .context("Failed to flush NATS subscription")?;

        let config = TeamSystemConfig {
            backend: TransportBackend::Nats,
            nats: NatsConfig {
                servers: vec![server_url],
                subject_prefix: subject_prefix.clone(),
                ..Default::default()
            },
            ..Default::default()
        };
        let core_system = system(config);
        let message = core_system
            .publish_async("integration", "payload", None)
            .await?;
        let received = tokio::time::timeout(Duration::from_secs(5), subscriber.next())
            .await
            .context("Timed out waiting for NATS team message")?
            .context("NATS subscription ended before receiving the team message")?;
        let received: TeamMessage =
            serde_json::from_slice(&received.payload).context("Invalid NATS team message JSON")?;
        assert_eq!(received.id, message.id);
        assert_eq!(received.payload_toon, "payload");

        let jetstream_config = TeamSystemConfig {
            backend: TransportBackend::Nats,
            nats: NatsConfig {
                servers: vec![std::env::var("S15_NATS_SERVER_URL")?],
                subject_prefix,
                jetstream: NatsJetStreamConfig {
                    enabled: true,
                    stream: format!(
                        "S15_{}",
                        Utc::now().timestamp_nanos_opt().unwrap_or_default()
                    ),
                    ..Default::default()
                },
                ..Default::default()
            },
            ..Default::default()
        };
        let jetstream_message = system(jetstream_config)
            .publish_async("integration", "jetstream-payload", None)
            .await?;
        let received = tokio::time::timeout(Duration::from_secs(5), subscriber.next())
            .await
            .context("Timed out waiting for JetStream team message")?
            .context("NATS subscription ended before receiving the JetStream message")?;
        let received: TeamMessage = serde_json::from_slice(&received.payload)
            .context("Invalid NATS JetStream team message JSON")?;
        assert_eq!(received.id, jetstream_message.id);
        assert_eq!(received.payload_toon, "jetstream-payload");
        Ok(())
    }

    #[tokio::test]
    async fn a2a_mock_agent_card_discovers_peer_and_receives_trace_linked_task() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        listener.set_nonblocking(true)?;
        let address = listener.local_addr()?;
        let server = thread::spawn(move || -> Result<String> {
            let deadline = Instant::now() + Duration::from_secs(3);
            let mut post_body = None;
            for _ in 0..2 {
                let mut stream = loop {
                    match listener.accept() {
                        Ok((stream, _)) => break stream,
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            if Instant::now() >= deadline {
                                bail!("Timed out waiting for mock A2A request");
                            }
                            thread::sleep(Duration::from_millis(10));
                        }
                        Err(error) => return Err(error.into()),
                    }
                };
                let (request_line, headers, body) = read_mock_http_request(&stream)?;
                let response_body = if request_line.starts_with("GET ") {
                    serde_json::json!({
                        "name": "mock-agent",
                        "url": format!("http://{address}/a2a")
                    })
                    .to_string()
                } else {
                    if !request_line.starts_with("POST ") {
                        bail!("Unexpected mock A2A request: {request_line}");
                    }
                    if !headers
                        .iter()
                        .any(|header| header.to_ascii_lowercase().starts_with("traceparent:"))
                    {
                        bail!("A2A task request did not propagate traceparent");
                    }
                    post_body = Some(body);
                    "{\"accepted\":true}".to_owned()
                };
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    response_body.len(),
                    response_body
                )?;
                stream.flush()?;
            }
            post_body.context("Mock A2A peer did not receive a task request")
        });

        let config = TeamSystemConfig {
            backend: TransportBackend::A2a,
            a2a: A2aConfig {
                timeout_ms: 2500,
                peers: vec![A2aPeer {
                    name: "mock-agent".to_owned(),
                    url: format!("http://{address}/configured-endpoint"),
                    role: "worker".to_owned(),
                    discovery_url: Some(format!("http://{address}/.well-known/agent-card.json")),
                }],
                ..Default::default()
            },
            ..Default::default()
        };
        let system = system(config);
        let publish_result = system
            .publish_async(
                "task",
                "task[1]{id}:\"mock-a2a\"",
                Some("mock-agent".to_owned()),
            )
            .await;
        let body = server
            .join()
            .map_err(|_| anyhow::anyhow!("Mock A2A server thread panicked"))??;
        let message: TeamMessage =
            serde_json::from_str(&body).context("Invalid task JSON received by mock A2A peer")?;
        publish_result?;
        assert_eq!(message.kind, "task");
        assert_eq!(message.payload_toon, "task[1]{id}:\"mock-a2a\"");
        assert!(!message.trace_id.is_empty());
        Ok(())
    }

    fn read_mock_http_request(stream: &TcpStream) -> Result<(String, Vec<String>, String)> {
        let mut reader = BufReader::new(stream.try_clone()?);
        let mut request_line = String::new();
        reader.read_line(&mut request_line)?;
        let mut headers = Vec::new();
        let mut content_length = 0;
        loop {
            let mut line = String::new();
            reader.read_line(&mut line)?;
            if line == "\r\n" || line.is_empty() {
                break;
            }
            if let Some(value) = line
                .strip_prefix("Content-Length:")
                .or_else(|| line.strip_prefix("content-length:"))
            {
                content_length = value.trim().parse::<usize>()?;
            }
            headers.push(line.trim().to_owned());
        }
        let mut body = vec![0; content_length];
        reader.read_exact(&mut body)?;
        Ok((
            request_line.trim().to_owned(),
            headers,
            String::from_utf8(body).context("Mock A2A request body was not UTF-8")?,
        ))
    }
}
