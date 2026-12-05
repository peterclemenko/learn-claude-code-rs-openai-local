mod config;

pub use config::{
    A2aConfig, A2aPeer, MqttConfig, MqttTlsConfig, MqttTopics, NatsConfig, NatsJetStreamConfig,
    TeamSystemConfig, TransportBackend,
};

pub type TeamsConfig = TeamSystemConfig;
pub type TransportPatch = TransportConfigPatch;
pub type A2aPeerConfig = A2aPeer;

use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Instant,
};

use anyhow::{Result, bail};
use chrono::Utc;
use opentelemetry::trace::TraceContextExt;
use serde::{Deserialize, Serialize};
use tracing::instrument;

use crate::{
    hooks::{HookContext, HookDispatcher, HookEvent},
    permission::{PermissionBehavior, PermissionManager},
};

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
    pub sender_role: String,
    pub recipient: Option<String>,
    pub payload_toon: String,
    pub trace_id: String,
    pub span_id: String,
    pub correlation_id: String,
}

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
    last_switch_source: Option<String>,
}

pub struct TeamMessageSystem {
    state: Mutex<TeamState>,
    hooks: Arc<HookDispatcher>,
    permissions: Arc<Mutex<PermissionManager>>,
    reentry_guard: AtomicBool,
    message_sequence: AtomicU64,
}

impl TeamMessageSystem {
    pub(crate) fn load_or_default(
        path: impl AsRef<std::path::Path>,
        hooks: Arc<HookDispatcher>,
        permissions: Arc<Mutex<PermissionManager>>,
    ) -> Result<Self> {
        let config = TeamSystemConfig::load_or_default(path)?;
        Ok(Self {
            state: Mutex::new(TeamState {
                config,
                inbox: VecDeque::new(),
                last_switch_source: None,
            }),
            hooks,
            permissions,
            reentry_guard: AtomicBool::new(false),
            message_sequence: AtomicU64::new(0),
        })
    }

    #[cfg(test)]
    pub(crate) fn new(
        config: TeamSystemConfig,
        hooks: Arc<HookDispatcher>,
        permissions: Arc<Mutex<PermissionManager>>,
    ) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            state: Mutex::new(TeamState {
                config,
                inbox: VecDeque::new(),
                last_switch_source: None,
            }),
            hooks,
            permissions,
            reentry_guard: AtomicBool::new(false),
            message_sequence: AtomicU64::new(0),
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
        let started = Instant::now();
        let kind = kind.as_ref();
        let payload_toon = payload_toon.as_ref();
        if kind.trim().is_empty() {
            bail!("Team message kind must not be empty");
        }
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
            sender_role: state.config.role.clone(),
            recipient,
            payload_toon: payload_toon.to_owned(),
            trace_id: trace.0,
            span_id: trace.1,
            correlation_id: trace.2,
        };
        if state.inbox.len() >= state.config.max_queue_depth {
            state.inbox.pop_front();
        }
        state.inbox.push_back(message.clone());
        let queue_depth = state.inbox.len();
        drop(state);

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
        let status = self.transport_status()?;
        if status.backend == TransportBackend::A2a {
            let state = self.lock_state()?;
            let timeout = std::time::Duration::from_millis(state.config.a2a.timeout_ms);
            let peers = state.config.a2a.peers.clone();
            let peer = recipient
                .as_deref()
                .and_then(|name| peers.iter().find(|peer| peer.name == name))
                .or_else(|| peers.first())
                .cloned();
            drop(state);
            if let Some(peer) = peer {
                let client = reqwest::Client::builder()
                    .timeout(timeout)
                    .build()
                    .map_err(|error| anyhow::anyhow!("Failed to build A2A HTTP client: {error}"))?;
                let mut request = client.post(peer.url).json(&message);
                if !message.trace_id.is_empty() {
                    request = request.header(
                        "traceparent",
                        format!("00-{}-{}-01", message.trace_id, message.span_id),
                    );
                }
                let response = request
                    .send()
                    .await
                    .map_err(|error| anyhow::anyhow!("A2A task exchange failed: {error}"))?;
                if !response.status().is_success() {
                    bail!(
                        "A2A peer '{}' returned HTTP {}",
                        peer.name,
                        response.status()
                    );
                }
            }
        }
        Ok(message)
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

fn current_trace_ids() -> (String, String, String) {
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
    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
    use std::path::Path;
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
                let mut config = TeamSystemConfig::default();
                config.team_id = "s15".to_owned();
                config.role = "worker".to_owned();
                config.max_queue_depth = 3;
                config.turn_inbox_limit = 2;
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
        let _subscriber_lock = crate::test_telemetry::lock_test_subscriber();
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
}
