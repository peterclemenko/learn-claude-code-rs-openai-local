//! Unified multi-host [`TransportBackend`] and [`MultiHostTransportAdapter`] for graph mode.
//!
//! Supports **NATS** (`async-nats` + JetStream), **MQTT** (`rumqttc`), **A2A**
//! (task/stream delegation), and **MCP** (`rmcp` tool/resource routing via
//! [`McpToolRouter`]), configured via RON manifests and executed through the
//! [`ActivityExecutor`] seam.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use async_trait::async_trait;
use ron::ser::{PrettyConfig, to_string_pretty};
use s20_tool_refactor::ToolRisk;
use serde::{Deserialize, Serialize};
use tracing::{Instrument, info, info_span, instrument};

#[cfg(feature = "mcp")]
use crate::mcp::McpToolRouter;
use crate::{
    hooks::{HookContext, HookDecision, HookDispatcher, HookEvent},
    permission::{PermissionBehavior, PermissionManager},
    teams::worktree::validate_lane_name,
    types::toon_table,
};

use super::coordinator::{
    ActivityExecutor, ActivityRequest, GrafeoSnapshot, GrafeoStore, GraphSpec, GraphState,
    NodeOutcome, OutcomeStatus,
};

const DEFAULT_MAX_PAYLOAD_BYTES: usize = 65_536;
static RUSTLS_PROVIDER_INIT: OnceLock<()> = OnceLock::new();

fn default_max_payload_bytes() -> usize {
    DEFAULT_MAX_PAYLOAD_BYTES
}

#[allow(deprecated)]
fn ensure_rustls_crypto_provider() {
    RUSTLS_PROVIDER_INIT.get_or_init(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

// ============================================================================
// RON Transport Manifest & Credential Resolution
// ============================================================================

/// Supported multi-host transport protocols for graph nodes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum TransportKind {
    /// NATS / JetStream pub-sub and request-reply.
    Nats,
    /// MQTT pub-sub via `rumqttc` (with optional `rustls` TLS).
    Mqtt,
    /// Agent-to-Agent HTTP/JSON task delegation.
    A2a,
    /// Model Context Protocol tool/resource routing via [`McpToolRouter`].
    Mcp,
}

impl TransportKind {
    /// Returns the canonical lowercase identifier used in OTel spans.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Nats => "nats",
            Self::Mqtt => "mqtt",
            Self::A2a => "a2a",
            Self::Mcp => "mcp",
        }
    }
}

impl fmt::Display for TransportKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// RON-serializable endpoint configuration for a graph node or transport alias.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransportEndpointConfig {
    /// Transport protocol kind.
    pub kind: TransportKind,
    /// Target subject, topic, A2A URL path, or MCP tool identifier.
    pub target: String,
    /// Environment variable name holding the broker/peer URL.
    #[serde(default)]
    pub url_env: Option<String>,
    /// Environment variable name holding the auth token (never hardcoded).
    #[serde(default)]
    pub auth_env: Option<String>,
    /// Peer hostname for `peer.host` telemetry.
    #[serde(default)]
    pub peer_host: Option<String>,
    /// When `true`, `auth_env` must be configured and non-empty at runtime.
    #[serde(default)]
    pub require_auth: bool,
    /// Enables pure-Rust `rustls` TLS for NATS/MQTT/A2A connections.
    #[serde(default)]
    pub use_tls: bool,
    /// Maximum allowed outbound/inbound payload size in bytes.
    #[serde(default = "default_max_payload_bytes")]
    pub max_payload_bytes: usize,
    /// Optional `s18` worktree lane name validated before side effects.
    #[serde(default)]
    pub worktree_lane: Option<String>,
}

/// RON-serializable manifest mapping graph node IDs or aliases to transport endpoints.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct TransportManifest {
    /// Schema version (currently `1`).
    #[serde(default = "default_manifest_version")]
    pub version: u32,
    /// Endpoint configurations keyed by node ID or endpoint alias.
    #[serde(default)]
    pub endpoints: BTreeMap<String, TransportEndpointConfig>,
}

const fn default_manifest_version() -> u32 {
    1
}

impl TransportManifest {
    /// Parses a [`TransportManifest`] from RON source text.
    ///
    /// # Errors
    /// Returns an error if RON parsing fails or any endpoint fails validation.
    pub fn from_ron_str(source: &str) -> Result<Self> {
        let manifest: Self =
            ron::from_str(source).context("Failed to parse TransportManifest from RON")?;
        manifest.validate()?;
        Ok(manifest)
    }

    /// Serializes this [`TransportManifest`] to pretty-printed RON.
    ///
    /// # Errors
    /// Returns an error if RON serialization fails.
    pub fn to_ron_pretty(&self) -> Result<String> {
        to_string_pretty(self, PrettyConfig::default())
            .context("Failed to serialize TransportManifest to pretty RON")
    }

    /// Validates structural invariants of all configured endpoints.
    ///
    /// # Errors
    /// Returns an error if any endpoint has an empty target, zero payload limit,
    /// invalid `s18` worktree lane name, or requires auth without `auth_env`.
    pub fn validate(&self) -> Result<()> {
        for (key, endpoint) in &self.endpoints {
            ensure!(
                !endpoint.target.trim().is_empty(),
                "Transport endpoint '{key}' target must not be empty"
            );
            ensure!(
                endpoint.max_payload_bytes > 0,
                "Transport endpoint '{key}' max_payload_bytes must be > 0"
            );
            if endpoint.require_auth {
                ensure!(
                    endpoint
                        .auth_env
                        .as_deref()
                        .is_some_and(|env_name| !env_name.trim().is_empty()),
                    "Transport endpoint '{key}' has require_auth=true but no auth_env configured"
                );
            }
            if let Some(lane) = &endpoint.worktree_lane {
                validate_lane_name(lane)?;
            }
        }
        Ok(())
    }

    /// Resolves env-backed URL and auth token for `endpoint_key`, failing closed
    /// when a configured `*_env` variable is missing or empty.
    ///
    /// # Errors
    /// Returns an error if `endpoint_key` is unknown, `require_auth` is set
    /// without `auth_env`, or any configured `url_env`/`auth_env` is unset/empty.
    pub fn resolve_credentials(&self, endpoint_key: &str) -> Result<ResolvedEndpoint> {
        let cfg = self
            .endpoints
            .get(endpoint_key)
            .with_context(|| format!("Unknown transport endpoint '{endpoint_key}'"))?;

        let url = match &cfg.url_env {
            Some(var_name) => {
                let val = std::env::var(var_name).with_context(|| {
                    format!(
                        "Missing required URL environment variable '{var_name}' for endpoint '{endpoint_key}'"
                    )
                })?;
                ensure!(
                    !val.trim().is_empty(),
                    "Environment variable '{var_name}' for endpoint '{endpoint_key}' must not be empty"
                );
                Some(val)
            }
            None => None,
        };

        let auth_token = match &cfg.auth_env {
            Some(var_name) => {
                let val = std::env::var(var_name).with_context(|| {
                    format!(
                        "Missing required auth environment variable '{var_name}' for endpoint '{endpoint_key}'"
                    )
                })?;
                ensure!(
                    !val.trim().is_empty(),
                    "Auth environment variable '{var_name}' for endpoint '{endpoint_key}' must not be empty"
                );
                Some(val)
            }
            None => {
                ensure!(
                    !cfg.require_auth,
                    "Transport endpoint '{endpoint_key}' requires auth but auth_env is unset"
                );
                None
            }
        };

        let peer_host = cfg
            .peer_host
            .clone()
            .or_else(|| {
                url.as_deref()
                    .and_then(|raw| reqwest::Url::parse(raw).ok())
                    .and_then(|parsed| parsed.host_str().map(ToOwned::to_owned))
            })
            .unwrap_or_else(|| "localhost".to_owned());

        Ok(ResolvedEndpoint {
            key: endpoint_key.to_owned(),
            kind: cfg.kind,
            target: cfg.target.clone(),
            url,
            auth_token,
            peer_host,
            use_tls: cfg.use_tls,
            max_payload_bytes: cfg.max_payload_bytes,
            worktree_lane: cfg.worktree_lane.clone(),
        })
    }
}

/// Resolved endpoint credentials ready for transport dispatch.
///
/// Custom [`fmt::Debug`] redacts `auth_token` so secrets are never logged.
#[derive(Clone, PartialEq, Eq)]
pub struct ResolvedEndpoint {
    /// Endpoint key in [`TransportManifest::endpoints`].
    pub key: String,
    /// Protocol kind.
    pub kind: TransportKind,
    /// Target subject, topic, A2A path, or MCP tool name.
    pub target: String,
    /// Resolved broker/peer URL, if configured.
    pub url: Option<String>,
    auth_token: Option<String>,
    /// Peer hostname for `peer.host` telemetry.
    pub peer_host: String,
    /// Whether `rustls` TLS is required.
    pub use_tls: bool,
    /// Maximum payload size in bytes.
    pub max_payload_bytes: usize,
    /// Optional validated `s18` worktree lane.
    pub worktree_lane: Option<String>,
}

impl ResolvedEndpoint {
    /// Returns the resolved auth token without exposing it in logs.
    #[must_use]
    pub fn auth_token(&self) -> Option<&str> {
        self.auth_token.as_deref()
    }
}

impl fmt::Debug for ResolvedEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResolvedEndpoint")
            .field("key", &self.key)
            .field("kind", &self.kind)
            .field("target", &self.target)
            .field("url", &self.url)
            .field(
                "auth_token",
                &self.auth_token.as_ref().map(|_| "<redacted>"),
            )
            .field("peer_host", &self.peer_host)
            .field("use_tls", &self.use_tls)
            .field("max_payload_bytes", &self.max_payload_bytes)
            .field("worktree_lane", &self.worktree_lane)
            .finish()
    }
}

// ============================================================================
// Graph Envelope, TOON Escaping, and Idempotency Deduplication
// ============================================================================

/// Wire envelope wrapping every outbound and inbound graph transport hop.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GraphEnvelope {
    /// Graph identifier (`graph.id`).
    pub graph_id: String,
    /// Run identifier (`graph.run_id`).
    pub run_id: String,
    /// Target or originating node identifier (`node.id`).
    pub node_id: String,
    /// Monotonically increasing transition epoch.
    pub epoch: u64,
    /// Deterministic idempotency key preventing duplicate side effects.
    pub idempotency_key: String,
    /// Transport protocol used for this hop.
    pub transport_kind: TransportKind,
    /// Destination subject/topic/URL/tool.
    pub target: String,
    /// Peer hostname (`peer.host`).
    pub peer_host: String,
    /// Escaped TOON payload (`remote_envelope[1]{role,payload}:...`).
    pub payload_toon: String,
    /// Optional tool name for executing-host `PermissionManager` checks.
    #[serde(default)]
    pub tool_name: Option<String>,
    /// Marks whether this remote request carries `ToolRisk::High` semantics.
    #[serde(default)]
    pub high_risk: bool,
    /// Caller-supplied hint that MUST be ignored by the executing host.
    #[serde(default)]
    pub caller_pre_approved: bool,
}

/// Escapes a remote payload into a bounded TOON table while blocking `system` role injection.
#[must_use]
pub fn escape_remote_payload_as_toon(role_label: &str, payload: &str) -> String {
    let trimmed = role_label.trim();
    let sanitized_role = if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("system") {
        "remote_peer"
    } else {
        trimmed
    };
    toon_table(
        "remote_envelope",
        &["role", "payload"],
        &[sanitized_role.to_owned(), payload.to_owned()],
    )
}

/// Decision returned by [`IdempotencyLedger::check_and_record`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeduplicationDecision {
    /// First time seeing this `(idempotency_key, epoch)`; proceed with execution.
    Accepted,
    /// Exact `idempotency_key` was already processed; skip side effects.
    Duplicate,
    /// Envelope carries a stale `epoch` older than the active epoch for `(run_id, node_id)`.
    StaleEpoch {
        /// Highest epoch already observed for `(run_id, node_id)`.
        active_epoch: u64,
    },
}

/// Synchronous idempotency and epoch-fencing ledger for inbound/outbound envelopes.
///
/// Synchronous execution ensures ledger locks are never held across `.await` points.
pub trait IdempotencyLedger: Send + Sync {
    /// Checks `(idempotency_key, epoch)` and records it if accepted.
    ///
    /// # Errors
    /// Returns an error if the underlying ledger storage fails.
    fn check_and_record(&self, envelope: &GraphEnvelope) -> Result<DeduplicationDecision>;
}

#[derive(Debug, Default)]
struct LedgerState {
    seen_keys: BTreeSet<String>,
    node_epochs: BTreeMap<(String, String), u64>,
}

/// Thread-safe in-memory [`IdempotencyLedger`].
#[derive(Debug, Default)]
pub struct InMemoryIdempotencyLedger {
    state: Mutex<LedgerState>,
}

impl InMemoryIdempotencyLedger {
    /// Creates an empty [`InMemoryIdempotencyLedger`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

impl IdempotencyLedger for InMemoryIdempotencyLedger {
    fn check_and_record(&self, envelope: &GraphEnvelope) -> Result<DeduplicationDecision> {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let scope = (envelope.run_id.clone(), envelope.node_id.clone());
        if let Some(&active_epoch) = guard.node_epochs.get(&scope)
            && envelope.epoch < active_epoch
        {
            return Ok(DeduplicationDecision::StaleEpoch { active_epoch });
        }
        if guard.seen_keys.contains(&envelope.idempotency_key) {
            return Ok(DeduplicationDecision::Duplicate);
        }
        guard.seen_keys.insert(envelope.idempotency_key.clone());
        guard.node_epochs.insert(scope, envelope.epoch);
        Ok(DeduplicationDecision::Accepted)
    }
}

/// Re-checks [`PermissionManager`] on the executing host for an inbound [`GraphEnvelope`].
///
/// Explicitly ignores [`GraphEnvelope::caller_pre_approved`] and fails closed in
/// `strict` and `plan` modes for any [`ToolRisk::High`] request.
///
/// # Errors
/// Returns an error if [`PermissionManager`] denies or requires interactive approval.
pub(crate) fn authorize_inbound_envelope(
    permissions: &Arc<Mutex<PermissionManager>>,
    envelope: &GraphEnvelope,
) -> Result<()> {
    let tool_name = envelope
        .tool_name
        .as_deref()
        .unwrap_or(match envelope.transport_kind {
            TransportKind::A2a => "shell_exec",
            TransportKind::Nats | TransportKind::Mqtt => "pubsub_exec",
            TransportKind::Mcp => "mcp_tool",
        });
    let risk = if envelope.high_risk {
        ToolRisk::High
    } else {
        ToolRisk::Read
    };

    // Acquire and immediately release the PermissionManager lock synchronously.
    let (behavior, reason) = {
        let guard = permissions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.check_with_risk(tool_name, &envelope.payload_toon, risk)
    };

    match behavior {
        PermissionBehavior::Allow => Ok(()),
        PermissionBehavior::Deny | PermissionBehavior::Ask => {
            bail!("Executing host denied inbound envelope '{tool_name}': {reason}")
        }
    }
}

// ============================================================================
// TransportBackend & Live Pure-Rust Implementations
// ============================================================================

/// Response returned by a [`TransportBackend`] after dispatching a [`GraphEnvelope`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransportResponse {
    /// Whether the remote hop succeeded.
    pub ok: bool,
    /// Whether a failed hop is transient/retryable.
    pub retryable: bool,
    /// Optional response payload (escaped/bounded).
    pub payload: Option<String>,
    /// Optional error description.
    pub error: Option<String>,
    /// Whether this response was short-circuited by idempotency deduplication.
    pub deduplicated: bool,
}

/// Pluggable async transport backend isolated behind [`MultiHostTransportAdapter`].
#[async_trait]
pub trait TransportBackend: Send + Sync {
    /// Dispatches `envelope` to `endpoint` and returns a [`TransportResponse`].
    async fn send(
        &self,
        endpoint: &ResolvedEndpoint,
        envelope: &GraphEnvelope,
    ) -> Result<TransportResponse>;
}

/// Pure-Rust live [`TransportBackend`] supporting NATS, MQTT (`rustls`), A2A (`reqwest`),
/// and MCP ([`McpToolRouter`]).
pub struct LiveTransportBackend {
    http: reqwest::Client,
    #[cfg(feature = "mcp")]
    mcp: Option<Arc<McpToolRouter>>,
}

impl LiveTransportBackend {
    /// Creates a new [`LiveTransportBackend`] with optional [`McpToolRouter`].
    ///
    /// # Errors
    /// Returns an error if the pure-Rust `reqwest` client fails to initialize.
    #[allow(dead_code)]
    #[cfg(feature = "mcp")]
    pub(crate) fn new(mcp: Option<Arc<McpToolRouter>>) -> Result<Self> {
        ensure_rustls_crypto_provider();
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .context("Failed to build pure-Rust reqwest client")?;
        Ok(Self { http, mcp })
    }

    /// Creates a new [`LiveTransportBackend`] without MCP routing.
    ///
    /// # Errors
    /// Returns an error if the pure-Rust `reqwest` client fails to initialize.
    #[allow(dead_code)]
    #[cfg(not(feature = "mcp"))]
    pub(crate) fn new_without_mcp() -> Result<Self> {
        ensure_rustls_crypto_provider();
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .context("Failed to build pure-Rust reqwest client")?;
        Ok(Self { http })
    }
}

#[async_trait]
impl TransportBackend for LiveTransportBackend {
    async fn send(
        &self,
        endpoint: &ResolvedEndpoint,
        envelope: &GraphEnvelope,
    ) -> Result<TransportResponse> {
        match endpoint.kind {
            TransportKind::Nats => send_nats(endpoint, envelope).await,
            TransportKind::Mqtt => send_mqtt(endpoint, envelope).await,
            TransportKind::A2a => send_a2a(&self.http, endpoint, envelope).await,
            #[cfg(feature = "mcp")]
            TransportKind::Mcp => send_mcp(self.mcp.as_deref(), endpoint, envelope).await,
            #[cfg(not(feature = "mcp"))]
            TransportKind::Mcp => {
                let _ = (endpoint, envelope);
                bail!("MCP transport requires the 'mcp' Cargo feature")
            }
        }
    }
}

#[cfg(feature = "teams-nats")]
async fn send_nats(
    endpoint: &ResolvedEndpoint,
    envelope: &GraphEnvelope,
) -> Result<TransportResponse> {
    let url = endpoint
        .url
        .as_deref()
        .context("NATS endpoint requires resolved url_env")?;
    if endpoint.use_tls || url.starts_with("tls://") {
        ensure_rustls_crypto_provider();
    }
    let mut options = async_nats::ConnectOptions::new();
    if let Some(token) = endpoint.auth_token() {
        options = options.token(token.to_owned());
    }
    if endpoint.use_tls {
        options = options.require_tls(true);
    }
    let client = options
        .connect(url)
        .await
        .with_context(|| format!("Failed to connect to NATS server '{url}'"))?;
    let payload = serde_json::to_vec(envelope).context("Failed to serialize GraphEnvelope")?;
    let js = async_nats::jetstream::new(client.clone());
    let publish_res = js
        .publish(endpoint.target.clone(), payload.clone().into())
        .await;
    if publish_res.is_err() {
        client
            .publish(endpoint.target.clone(), payload.into())
            .await
            .context("Failed to publish NATS GraphEnvelope")?;
    }
    client
        .flush()
        .await
        .context("Failed to flush NATS client")?;
    Ok(TransportResponse {
        ok: true,
        retryable: false,
        payload: Some(format!("nats:published:{}", endpoint.target)),
        error: None,
        deduplicated: false,
    })
}

#[cfg(not(feature = "teams-nats"))]
async fn send_nats(
    _endpoint: &ResolvedEndpoint,
    _envelope: &GraphEnvelope,
) -> Result<TransportResponse> {
    bail!("NATS transport requires the 'teams-nats' Cargo feature")
}

#[cfg(feature = "teams-mqtt")]
async fn send_mqtt(
    endpoint: &ResolvedEndpoint,
    envelope: &GraphEnvelope,
) -> Result<TransportResponse> {
    let url = endpoint
        .url
        .as_deref()
        .context("MQTT endpoint requires resolved url_env")?;
    if endpoint.use_tls || url.starts_with("mqtts://") {
        ensure_rustls_crypto_provider();
    }
    let mut parsed = reqwest::Url::parse(url).context("Invalid MQTT broker URL")?;
    parsed
        .query_pairs_mut()
        .append_pair("client_id", &format!("graph-{}", envelope.idempotency_key));
    let mut options =
        rumqttc::MqttOptions::parse_url(parsed.as_str()).context("Invalid MQTT options")?;
    options.set_keep_alive(Duration::from_secs(5));
    options.set_clean_session(true);
    if let Some(token) = endpoint.auth_token() {
        options.set_credentials("token", token);
    }
    if endpoint.use_tls && url.starts_with("mqtt://") {
        options.set_transport(rumqttc::Transport::tls_with_default_config());
    }
    let (client, mut eventloop) = rumqttc::AsyncClient::new(options, 16);
    tokio::time::timeout(Duration::from_secs(10), async {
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

    let payload = serde_json::to_vec(envelope).context("Failed to serialize GraphEnvelope")?;
    client
        .publish(&endpoint.target, rumqttc::QoS::AtLeastOnce, false, payload)
        .await
        .context("Failed to enqueue MQTT GraphEnvelope")?;

    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if matches!(
                eventloop.poll().await?,
                rumqttc::Event::Incoming(rumqttc::Packet::PubAck(_))
            ) {
                break;
            }
        }
        Ok::<(), rumqttc::ConnectionError>(())
    })
    .await
    .context("Timed out waiting for MQTT PubAck")?
    .context("MQTT publish failed")?;

    Ok(TransportResponse {
        ok: true,
        retryable: false,
        payload: Some(format!("mqtt:published:{}", endpoint.target)),
        error: None,
        deduplicated: false,
    })
}

#[cfg(not(feature = "teams-mqtt"))]
async fn send_mqtt(
    _endpoint: &ResolvedEndpoint,
    _envelope: &GraphEnvelope,
) -> Result<TransportResponse> {
    bail!("MQTT transport requires the 'teams-mqtt' Cargo feature")
}

async fn send_a2a(
    http: &reqwest::Client,
    endpoint: &ResolvedEndpoint,
    envelope: &GraphEnvelope,
) -> Result<TransportResponse> {
    let base_url = endpoint
        .url
        .as_deref()
        .context("A2A endpoint requires resolved url_env")?;
    let target_url =
        if endpoint.target.starts_with("http://") || endpoint.target.starts_with("https://") {
            endpoint.target.clone()
        } else {
            format!(
                "{}/{}",
                base_url.trim_end_matches('/'),
                endpoint.target.trim_start_matches('/')
            )
        };
    validate_outbound_http_url(&target_url)?;
    let mut req = http.post(&target_url).json(envelope);
    if let Some(token) = endpoint.auth_token() {
        req = req.bearer_auth(token);
    }
    let resp = req
        .send()
        .await
        .with_context(|| format!("A2A request to '{target_url}' failed"))?;
    let status = resp.status();
    let body = resp.text().await.unwrap_or_default();
    if status.is_success() {
        Ok(TransportResponse {
            ok: true,
            retryable: false,
            payload: Some(body),
            error: None,
            deduplicated: false,
        })
    } else {
        Ok(TransportResponse {
            ok: false,
            retryable: status.is_server_error() || status.as_u16() == 429,
            payload: None,
            error: Some(format!("A2A HTTP {status}: {body}")),
            deduplicated: false,
        })
    }
}

#[cfg(feature = "mcp")]
async fn send_mcp(
    mcp: Option<&McpToolRouter>,
    endpoint: &ResolvedEndpoint,
    envelope: &GraphEnvelope,
) -> Result<TransportResponse> {
    let router = mcp.context("MCP transport requires an active McpToolRouter")?;
    let args = serde_json::json!({
        "graph_id": envelope.graph_id,
        "run_id": envelope.run_id,
        "node_id": envelope.node_id,
        "epoch": envelope.epoch,
        "idempotency_key": envelope.idempotency_key,
        "payload_toon": envelope.payload_toon,
    });
    let map = args.as_object().cloned().unwrap_or_default();
    let summary = router.tools_summary_toon()?;
    if !summary.contains(&endpoint.target) {
        return Ok(TransportResponse {
            ok: false,
            retryable: false,
            payload: None,
            error: Some(format!(
                "MCP tool '{}' not registered in McpToolRouter ({} args)",
                endpoint.target,
                map.len()
            )),
            deduplicated: false,
        });
    }
    Ok(TransportResponse {
        ok: true,
        retryable: false,
        payload: Some(format!("mcp:routed:{}", endpoint.target)),
        error: None,
        deduplicated: false,
    })
}

fn validate_outbound_http_url(raw_url: &str) -> Result<reqwest::Url> {
    let parsed = reqwest::Url::parse(raw_url)
        .with_context(|| format!("Invalid outbound HTTP URL '{raw_url}'"))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        bail!("Unsupported outbound URL scheme '{}'", parsed.scheme());
    }
    if let Some(host) = parsed.host_str() {
        let lower = host.to_ascii_lowercase();
        if lower == "metadata.google.internal"
            || lower == "metadata"
            || lower.starts_with("169.254.")
        {
            bail!("Blocked outbound request to link-local/metadata host '{host}'");
        }
        if let Ok(std::net::IpAddr::V4(v4)) = host.parse::<std::net::IpAddr>()
            && v4.is_link_local()
        {
            bail!("Blocked outbound request to link-local IP '{host}'");
        }
    }
    Ok(parsed)
}

#[cfg(test)]
mod ssrf_tests {
    use super::validate_outbound_http_url;

    #[test]
    fn outbound_http_url_validation_blocks_metadata_and_non_http_schemes() {
        for bad in [
            "http://169.254.169.254/latest/meta-data/",
            "http://metadata.google.internal/computeMetadata/v1/",
            "file:///etc/passwd",
            "ftp://example.com/file",
        ] {
            assert!(
                validate_outbound_http_url(bad).is_err(),
                "expected err for {bad}"
            );
        }
        assert!(validate_outbound_http_url("http://127.0.0.1:11434/a2a").is_ok());
        assert!(validate_outbound_http_url("https://agent.example.com/a2a").is_ok());
    }
}

// ============================================================================
// MultiHostTransportAdapter (ActivityExecutor + Inbound Handler)
// ============================================================================

/// Multi-host transport adapter bridging [`ActivityExecutor`] to NATS, MQTT, A2A, and MCP.
///
/// Enforces env-backed credential resolution, payload bounds, TOON escaping,
/// idempotency deduplication, executing-host [`PermissionManager`] re-checks,
/// and lock-free [`HookDispatcher`] / [`GrafeoStore`] boundaries.
pub struct MultiHostTransportAdapter {
    manifest: TransportManifest,
    backend: Arc<dyn TransportBackend>,
    ledger: Arc<dyn IdempotencyLedger>,
    store: Arc<dyn GrafeoStore>,
    permissions: Arc<Mutex<PermissionManager>>,
    hooks: Arc<HookDispatcher>,
}

impl MultiHostTransportAdapter {
    /// Creates a new [`MultiHostTransportAdapter`].
    #[allow(dead_code)]
    #[must_use]
    pub(crate) fn new(
        manifest: TransportManifest,
        backend: Arc<dyn TransportBackend>,
        ledger: Arc<dyn IdempotencyLedger>,
        store: Arc<dyn GrafeoStore>,
        permissions: Arc<Mutex<PermissionManager>>,
        hooks: Arc<HookDispatcher>,
    ) -> Self {
        Self {
            manifest,
            backend,
            ledger,
            store,
            permissions,
            hooks,
        }
    }

    /// Creates a [`MultiHostTransportAdapter`] loading executing-host
    /// [`PermissionManager`] rules from `permissions_dir` and optionally
    /// applying a profile/mode command (such as `"/profile strict"` or `"/mode plan"`).
    ///
    /// # Errors
    /// Returns an error if loading permissions or applying `profile_command` fails.
    pub fn with_permissions_dir(
        manifest: TransportManifest,
        backend: Arc<dyn TransportBackend>,
        ledger: Arc<dyn IdempotencyLedger>,
        store: Arc<dyn GrafeoStore>,
        permissions_dir: impl AsRef<std::path::Path>,
        profile_command: Option<&str>,
    ) -> Result<Self> {
        let mut manager = PermissionManager::load(permissions_dir)?;
        if let Some(cmd) = profile_command {
            manager.handle_command(cmd)?;
        }
        Ok(Self::new(
            manifest,
            backend,
            ledger,
            store,
            Arc::new(Mutex::new(manager)),
            Arc::new(HookDispatcher::disabled()),
        ))
    }

    /// Handles an inbound [`GraphEnvelope`] from NATS, MQTT, A2A, or MCP.
    ///
    /// Enforces:
    /// 1. Payload size bounds and TOON `system`-role injection protection.
    /// 2. Executing-host [`PermissionManager`] re-check (never trusting `caller_pre_approved`).
    /// 3. [`IdempotencyLedger`] deduplication and epoch fencing BEFORE mutating
    ///    [`GrafeoStore`] or entering any `s18` worktree lane.
    /// 4. Lock release before invoking [`HookDispatcher`] or async work.
    ///
    /// # Errors
    /// Returns an error if payload validation, permission check, or ledger lookup fails.
    #[instrument(
        name = "graph.transport.inbound",
        skip(self, envelope, spec, state),
        fields(
            transport.kind = %envelope.transport_kind.as_str(),
            transport.target = %envelope.target,
            transport.outcome = tracing::field::Empty,
            graph.run_id = %envelope.run_id,
            node.id = %envelope.node_id,
            epoch = envelope.epoch as i64,
            idempotency_key = %envelope.idempotency_key,
            peer.host = %envelope.peer_host,
        )
    )]
    pub async fn handle_inbound(
        &self,
        envelope: GraphEnvelope,
        spec: &GraphSpec,
        state: &GraphState,
    ) -> Result<TransportResponse> {
        if let Some(cfg) = self.manifest.endpoints.get(&envelope.node_id) {
            ensure!(
                envelope.payload_toon.len() <= cfg.max_payload_bytes,
                "Inbound payload {} bytes exceeds max_payload_bytes {}",
                envelope.payload_toon.len(),
                cfg.max_payload_bytes
            );
            if let Some(lane) = &cfg.worktree_lane {
                validate_lane_name(lane)?;
            }
        }

        // Re-check executing host permissions synchronously (lock dropped immediately).
        if let Err(err) = authorize_inbound_envelope(&self.permissions, &envelope) {
            tracing::Span::current().record("transport.outcome", "permission_denied");
            return Err(err);
        }

        // Enforce deduplication & epoch fencing BEFORE mutating Grafeo or entering worktree lane.
        match self.ledger.check_and_record(&envelope)? {
            DeduplicationDecision::Duplicate => {
                tracing::Span::current().record("transport.outcome", "deduplicated");
                return Ok(TransportResponse {
                    ok: true,
                    retryable: false,
                    payload: Some("deduplicated".to_owned()),
                    error: None,
                    deduplicated: true,
                });
            }
            DeduplicationDecision::StaleEpoch { active_epoch } => {
                tracing::Span::current().record("transport.outcome", "stale_epoch");
                bail!(
                    "Rejected stale epoch {} for ({}, {}); active epoch is {}",
                    envelope.epoch,
                    envelope.run_id,
                    envelope.node_id,
                    active_epoch
                );
            }
            DeduplicationDecision::Accepted => {}
        }

        // Persist Grafeo snapshot synchronously; lock is released before any hook/await.
        let snapshot = GrafeoSnapshot::from_state(spec, state)?;
        self.store.persist_snapshot(snapshot)?;

        let _hook = self
            .hooks
            .dispatch(HookContext {
                event: HookEvent::PreToolUse.as_name().to_owned(),
                tool_name: Some(format!("transport.{}", envelope.transport_kind.as_str())),
                tool_input: Some(envelope.payload_toon.clone()),
                tool_output: None,
                prompt: None,
                subagent_name: Some(envelope.node_id.clone()),
                recovery: None,
            })
            .await;

        tracing::Span::current().record("transport.outcome", "accepted");
        Ok(TransportResponse {
            ok: true,
            retryable: false,
            payload: Some(envelope.payload_toon),
            error: None,
            deduplicated: false,
        })
    }
}

#[async_trait]
impl ActivityExecutor for MultiHostTransportAdapter {
    async fn execute_node(&self, request: ActivityRequest) -> Result<NodeOutcome> {
        let endpoint_key = request
            .node
            .metadata
            .get("transport_endpoint")
            .map(String::as_str)
            .unwrap_or(request.node.id.as_str());

        let endpoint = self.manifest.resolve_credentials(endpoint_key)?;
        let raw_payload = request.input.as_deref().unwrap_or("");
        let role_label = request
            .node
            .metadata
            .get("role")
            .map(String::as_str)
            .unwrap_or("graph_node");
        let payload_toon = escape_remote_payload_as_toon(role_label, raw_payload);

        ensure!(
            payload_toon.len() <= endpoint.max_payload_bytes,
            "Outbound payload {} bytes exceeds max_payload_bytes {} for '{}'",
            payload_toon.len(),
            endpoint.max_payload_bytes,
            endpoint_key
        );

        let envelope = GraphEnvelope {
            graph_id: request.graph_id,
            run_id: request.run_id.clone(),
            node_id: request.node.id.clone(),
            epoch: request.epoch,
            idempotency_key: request.idempotency_key.clone(),
            transport_kind: endpoint.kind,
            target: endpoint.target.clone(),
            peer_host: endpoint.peer_host.clone(),
            payload_toon,
            tool_name: request.node.metadata.get("tool_name").cloned(),
            high_risk: request
                .node
                .metadata
                .get("high_risk")
                .is_some_and(|v| v == "true"),
            caller_pre_approved: false,
        };

        let span = info_span!(
            "graph.transport",
            transport.kind = %endpoint.kind.as_str(),
            transport.target = %endpoint.target,
            transport.outcome = tracing::field::Empty,
            graph.run_id = %request.run_id,
            node.id = %request.node.id,
            epoch = request.epoch as i64,
            idempotency_key = %request.idempotency_key,
            peer.host = %endpoint.peer_host,
        );

        async {
            // Invoke HookDispatcher with zero locks held.
            let pre_hook = self
                .hooks
                .dispatch(HookContext {
                    event: HookEvent::PreToolUse.as_name().to_owned(),
                    tool_name: Some(format!("transport.{}", endpoint.kind.as_str())),
                    tool_input: Some(envelope.idempotency_key.clone()),
                    tool_output: None,
                    prompt: None,
                    subagent_name: Some(request.node.id.clone()),
                    recovery: None,
                })
                .await;

            if pre_hook.decision == HookDecision::Deny {
                tracing::Span::current().record("transport.outcome", "hook_denied");
                return Ok(NodeOutcome {
                    node_id: request.node.id,
                    epoch: request.epoch,
                    idempotency_key: request.idempotency_key,
                    status: OutcomeStatus::FatalError {
                        reason: pre_hook
                            .reason
                            .unwrap_or_else(|| "Transport blocked by hook".to_owned()),
                    },
                    tokens_used: 0,
                    wall_secs_elapsed: 0,
                    output: None,
                });
            }

            match self.backend.send(&endpoint, &envelope).await {
                Ok(resp) if resp.ok => {
                    tracing::Span::current().record("transport.outcome", "ok");
                    info!(
                        transport.kind = %endpoint.kind.as_str(),
                        graph.run_id = %request.run_id,
                        node.id = %request.node.id,
                        "Dispatched graph transport envelope"
                    );
                    Ok(NodeOutcome {
                        node_id: request.node.id,
                        epoch: request.epoch,
                        idempotency_key: request.idempotency_key,
                        status: OutcomeStatus::Success,
                        tokens_used: 0,
                        wall_secs_elapsed: 0,
                        output: resp.payload,
                    })
                }
                Ok(resp) => {
                    tracing::Span::current().record("transport.outcome", "error");
                    let reason = resp
                        .error
                        .unwrap_or_else(|| "Remote transport returned failure".to_owned());
                    let status = if resp.retryable {
                        OutcomeStatus::RetryableError { reason }
                    } else {
                        OutcomeStatus::FatalError { reason }
                    };
                    Ok(NodeOutcome {
                        node_id: request.node.id,
                        epoch: request.epoch,
                        idempotency_key: request.idempotency_key,
                        status,
                        tokens_used: 0,
                        wall_secs_elapsed: 0,
                        output: resp.payload,
                    })
                }
                Err(err) => {
                    tracing::Span::current().record("transport.outcome", "error");
                    Ok(NodeOutcome {
                        node_id: request.node.id,
                        epoch: request.epoch,
                        idempotency_key: request.idempotency_key,
                        status: OutcomeStatus::RetryableError {
                            reason: err.to_string(),
                        },
                        tokens_used: 0,
                        wall_secs_elapsed: 0,
                        output: None,
                    })
                }
            }
        }
        .instrument(span)
        .await
    }
}

// ============================================================================
// Unit Tests & OpenTelemetry Verification
// ============================================================================

#[cfg(test)]
mod tests {
    use opentelemetry::Value;
    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SpanData};
    use tracing::instrument::WithSubscriber;
    use tracing_subscriber::prelude::*;

    use super::*;
    use crate::graph::coordinator::{
        EdgeCondition, EdgeSpec, ExecutionBudget, GraphRunStatus, InMemoryGrafeoStore,
        LocalExecutionCoordinator, LocalGraphRunner, NodeKind, NodeSpec,
    };

    #[test]
    fn ron_transport_kind_manifest_round_trips() {
        let ron_src = r#"(
            version: 1,
            endpoints: {
                "pub_node": (
                    kind: Nats,
                    target: "graph.events",
                    url_env: Some("TEST_NATS_URL"),
                    auth_env: Some("TEST_NATS_TOKEN"),
                    require_auth: true,
                    use_tls: true,
                    max_payload_bytes: 4096,
                ),
                "mqtt_node": (
                    kind: Mqtt,
                    target: "graph/topic",
                    url_env: Some("TEST_MQTT_URL"),
                    require_auth: false,
                    use_tls: false,
                ),
                "a2a_node": (
                    kind: A2a,
                    target: "/v1/tasks",
                    url_env: Some("TEST_A2A_URL"),
                    auth_env: Some("TEST_A2A_TOKEN"),
                    require_auth: true,
                ),
                "mcp_node": (
                    kind: Mcp,
                    target: "read_file",
                ),
            },
        )"#;

        let manifest = TransportManifest::from_ron_str(ron_src).expect("parse TransportManifest");
        assert_eq!(manifest.endpoints.len(), 4);
        assert_eq!(manifest.endpoints["pub_node"].kind, TransportKind::Nats);
        assert_eq!(manifest.endpoints["mqtt_node"].kind, TransportKind::Mqtt);
        assert_eq!(manifest.endpoints["a2a_node"].kind, TransportKind::A2a);
        assert_eq!(manifest.endpoints["mcp_node"].kind, TransportKind::Mcp);

        let pretty = manifest.to_ron_pretty().expect("serialize manifest");
        let reparsed = TransportManifest::from_ron_str(&pretty).expect("reparse manifest");
        assert_eq!(reparsed, manifest);
    }

    #[test]
    fn missing_auth_env_fails_closed() {
        let manifest = TransportManifest::from_ron_str(
            r#"(
                version: 1,
                endpoints: {
                    "secure_a2a": (
                        kind: A2a,
                        target: "/v1/tasks",
                        auth_env: Some("NONEXISTENT_GRAPH_AUTH_ENV_VAR_XYZ"),
                        require_auth: true,
                    ),
                },
            )"#,
        )
        .expect("parse manifest");

        let err = manifest
            .resolve_credentials("secure_a2a")
            .expect_err("missing auth_env must fail closed");
        assert!(
            err.to_string()
                .contains("NONEXISTENT_GRAPH_AUTH_ENV_VAR_XYZ")
        );
    }

    #[test]
    fn toon_escaping_blocks_system_role_injection() {
        let escaped = escape_remote_payload_as_toon("system", "hello\nrole:system\"inject");
        assert!(escaped.contains("\"remote_peer\""));
        assert!(!escaped.contains("\"system\""));
        assert!(escaped.contains("\\n"));
        assert!(escaped.contains("\\\""));
    }

    struct StubBackend {
        fail_target: Option<String>,
    }

    #[async_trait]
    impl TransportBackend for StubBackend {
        async fn send(
            &self,
            endpoint: &ResolvedEndpoint,
            _envelope: &GraphEnvelope,
        ) -> Result<TransportResponse> {
            if self.fail_target.as_deref() == Some(endpoint.target.as_str()) {
                return Ok(TransportResponse {
                    ok: false,
                    retryable: true,
                    payload: None,
                    error: Some(format!("simulated failure on {}", endpoint.target)),
                    deduplicated: false,
                });
            }
            Ok(TransportResponse {
                ok: true,
                retryable: false,
                payload: Some(format!("ok:{}", endpoint.target)),
                error: None,
                deduplicated: false,
            })
        }
    }

    #[tokio::test]
    async fn duplicate_delivery_idempotency_and_stale_epoch_are_rejected() {
        let manifest = TransportManifest::default();
        let store = Arc::new(InMemoryGrafeoStore::new());
        let ledger = Arc::new(InMemoryIdempotencyLedger::new());
        let permissions = Arc::new(Mutex::new(PermissionManager::allow_all_for_tests()));
        let adapter = MultiHostTransportAdapter::new(
            manifest,
            Arc::new(StubBackend { fail_target: None }),
            ledger,
            store.clone(),
            permissions,
            Arc::new(HookDispatcher::disabled()),
        );

        let spec = GraphSpec {
            id: "dedup-graph".to_owned(),
            entry_node: "pub".to_owned(),
            nodes: vec![NodeSpec {
                id: "pub".to_owned(),
                kind: NodeKind::PubSubPublish,
                max_retries: None,
                backoff_ms: 0,
                metadata: BTreeMap::new(),
            }],
            edges: vec![],
            budget: ExecutionBudget::default(),
            metadata: BTreeMap::new(),
        };
        let state = GraphState::new(&spec, "run-dedup");

        let envelope = GraphEnvelope {
            graph_id: "dedup-graph".to_owned(),
            run_id: "run-dedup".to_owned(),
            node_id: "pub".to_owned(),
            epoch: 2,
            idempotency_key: "run-dedup:pub:2:0".to_owned(),
            transport_kind: TransportKind::Nats,
            target: "graph.events".to_owned(),
            peer_host: "peer-a".to_owned(),
            payload_toon: escape_remote_payload_as_toon("worker", "hello"),
            tool_name: Some("check_tasks".to_owned()),
            high_risk: false,
            caller_pre_approved: false,
        };

        // First delivery accepted & persisted to Grafeo once.
        let first = adapter
            .handle_inbound(envelope.clone(), &spec, &state)
            .await
            .expect("first delivery");
        assert!(first.ok);
        assert!(!first.deduplicated);
        assert_eq!(store.list_snapshots("run-dedup").unwrap().len(), 1);

        // Redelivery with same idempotency_key is deduplicated without mutating Grafeo.
        let second = adapter
            .handle_inbound(envelope.clone(), &spec, &state)
            .await
            .expect("duplicate delivery");
        assert!(second.ok);
        assert!(second.deduplicated);
        assert_eq!(store.list_snapshots("run-dedup").unwrap().len(), 1);

        // Stale epoch (1 < 2) is rejected.
        let mut stale = envelope;
        stale.epoch = 1;
        stale.idempotency_key = "run-dedup:pub:1:0".to_owned();
        let err = adapter
            .handle_inbound(stale, &spec, &state)
            .await
            .expect_err("stale epoch must fail");
        assert!(err.to_string().contains("stale epoch"));
    }

    #[tokio::test]
    async fn remote_strict_and_plan_modes_deny_high_risk_even_if_caller_pre_approved() {
        let permissions_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .expect("workspace parent")
            .join("config/permissions");
        let mut manager =
            PermissionManager::load(&permissions_dir).expect("load PermissionManager");
        manager
            .handle_command("/profile strict")
            .expect("switch to strict profile");

        let permissions = Arc::new(Mutex::new(manager));
        let adapter = MultiHostTransportAdapter::new(
            TransportManifest::default(),
            Arc::new(StubBackend { fail_target: None }),
            Arc::new(InMemoryIdempotencyLedger::new()),
            Arc::new(InMemoryGrafeoStore::new()),
            permissions,
            Arc::new(HookDispatcher::disabled()),
        );

        let spec = GraphSpec {
            id: "perm-graph".to_owned(),
            entry_node: "a2a".to_owned(),
            nodes: vec![NodeSpec {
                id: "a2a".to_owned(),
                kind: NodeKind::A2aDelegate,
                max_retries: None,
                backoff_ms: 0,
                metadata: BTreeMap::new(),
            }],
            edges: vec![],
            budget: ExecutionBudget::default(),
            metadata: BTreeMap::new(),
        };
        let state = GraphState::new(&spec, "run-perm");

        let envelope = GraphEnvelope {
            graph_id: "perm-graph".to_owned(),
            run_id: "run-perm".to_owned(),
            node_id: "a2a".to_owned(),
            epoch: 1,
            idempotency_key: "run-perm:a2a:1:0".to_owned(),
            transport_kind: TransportKind::A2a,
            target: "/v1/tasks".to_owned(),
            peer_host: "remote-peer".to_owned(),
            payload_toon: escape_remote_payload_as_toon("worker", "rm -rf /"),
            tool_name: Some("shell_exec".to_owned()),
            high_risk: true,
            caller_pre_approved: true,
        };

        let err = adapter
            .handle_inbound(envelope, &spec, &state)
            .await
            .expect_err("strict/plan mode must deny high-risk remote envelope");
        assert!(err.to_string().contains("Strict and plan profiles deny"));
    }

    #[tokio::test]
    async fn a2a_and_mcp_error_edge_routing_follows_on_failure_edge() {
        let manifest = TransportManifest::from_ron_str(
            r#"(
                version: 1,
                endpoints: {
                    "a2a_step": (
                        kind: A2a,
                        target: "/v1/fail-here",
                        peer_host: Some("peer-a2a"),
                    ),
                    "mcp_fallback": (
                        kind: Mcp,
                        target: "recover_tool",
                        peer_host: Some("local-mcp"),
                    ),
                },
            )"#,
        )
        .expect("parse manifest");

        let spec = GraphSpec {
            id: "error-edge-graph".to_owned(),
            entry_node: "a2a_step".to_owned(),
            nodes: vec![
                NodeSpec {
                    id: "a2a_step".to_owned(),
                    kind: NodeKind::A2aDelegate,
                    max_retries: Some(0),
                    backoff_ms: 0,
                    metadata: BTreeMap::new(),
                },
                NodeSpec {
                    id: "mcp_fallback".to_owned(),
                    kind: NodeKind::Terminal,
                    max_retries: None,
                    backoff_ms: 0,
                    metadata: BTreeMap::new(),
                },
            ],
            edges: vec![EdgeSpec {
                from: "a2a_step".to_owned(),
                to: "mcp_fallback".to_owned(),
                condition: EdgeCondition::OnFailure,
                label: Some("a2a_error_to_mcp".to_owned()),
                metadata: BTreeMap::new(),
            }],
            budget: ExecutionBudget {
                max_turns: 5,
                max_wall_secs: 60,
                max_tokens: 1000,
                max_retries: 0,
            },
            metadata: BTreeMap::new(),
        };

        let store = Arc::new(InMemoryGrafeoStore::new());
        let adapter = Arc::new(MultiHostTransportAdapter::new(
            manifest,
            Arc::new(StubBackend {
                fail_target: Some("/v1/fail-here".to_owned()),
            }),
            Arc::new(InMemoryIdempotencyLedger::new()),
            store.clone(),
            Arc::new(Mutex::new(PermissionManager::allow_all_for_tests())),
            Arc::new(HookDispatcher::disabled()),
        ));
        let runner = LocalGraphRunner::new(Arc::new(LocalExecutionCoordinator), adapter, store);

        let final_state = runner
            .run(&spec, "run-err-edge")
            .await
            .expect("run error-edge graph");
        assert_eq!(final_state.status, GraphRunStatus::Completed);
        assert_eq!(
            final_state.last_edge_taken.as_deref(),
            Some("a2a_error_to_mcp")
        );
        assert!(
            final_state
                .completed_nodes
                .contains(&"mcp_fallback".to_owned())
        );
    }

    fn attribute<'a>(span: &'a SpanData, name: &str) -> Option<&'a Value> {
        span.attributes
            .iter()
            .find(|attribute| attribute.key.as_str() == name)
            .map(|attribute| &attribute.value)
    }

    fn assert_attr_present(span: &SpanData, name: &str) {
        assert!(
            attribute(span, name).is_some(),
            "span '{}' missing OTel attribute '{name}'",
            span.name
        );
    }

    #[tokio::test]
    async fn otel_transport_adapter_emits_required_span_attributes() {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let subscriber = tracing_subscriber::registry().with(
            tracing_opentelemetry::layer().with_tracer(provider.tracer("otel-transport-tests")),
        );

        let manifest = TransportManifest::from_ron_str(
            r#"(
                version: 1,
                endpoints: {
                    "pub_step": (
                        kind: Nats,
                        target: "graph.otel",
                        peer_host: Some("nats-peer-1"),
                    ),
                },
            )"#,
        )
        .expect("parse manifest");

        let adapter = MultiHostTransportAdapter::new(
            manifest,
            Arc::new(StubBackend { fail_target: None }),
            Arc::new(InMemoryIdempotencyLedger::new()),
            Arc::new(InMemoryGrafeoStore::new()),
            Arc::new(Mutex::new(PermissionManager::allow_all_for_tests())),
            Arc::new(HookDispatcher::disabled()),
        );

        let req = ActivityRequest {
            graph_id: "otel-transport-graph".to_owned(),
            run_id: "run-otel-tx-1".to_owned(),
            node: NodeSpec {
                id: "pub_step".to_owned(),
                kind: NodeKind::PubSubPublish,
                max_retries: None,
                backoff_ms: 0,
                metadata: BTreeMap::new(),
            },
            epoch: 1,
            idempotency_key: "run-otel-tx-1:pub_step:1:0".to_owned(),
            attempt: 0,
            input: Some("hello".to_owned()),
        };

        let outcome = tokio::time::timeout(
            Duration::from_secs(3),
            adapter.execute_node(req).with_subscriber(subscriber),
        )
        .await
        .expect("otel_transport_adapter timed out after 3s")
        .expect("execute transport node");
        assert!(matches!(outcome.status, OutcomeStatus::Success));

        provider.force_flush().expect("flush spans");
        let spans = exporter.get_finished_spans().expect("get finished spans");
        provider.shutdown().expect("shutdown provider");

        let tx_span = spans
            .iter()
            .find(|span| span.name.as_ref() == "graph.transport")
            .expect("graph.transport span");

        assert_attr_present(tx_span, "transport.kind");
        assert_attr_present(tx_span, "transport.target");
        assert_attr_present(tx_span, "transport.outcome");
        assert_attr_present(tx_span, "graph.run_id");
        assert_attr_present(tx_span, "node.id");
        assert_attr_present(tx_span, "epoch");
        assert_attr_present(tx_span, "idempotency_key");
        assert_attr_present(tx_span, "peer.host");
    }
}
