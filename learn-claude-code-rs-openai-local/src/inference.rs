//! RON-configured inference profile switcher for local GPU, Local LLM Server
//! (`id6757007308`), and ai.local (`id6741479958`).
//!
//! # Architectural Invariants
//! - Pure Rust HTTP via `reqwest` (`rustls-no-provider`), zero C/C++ FFI or OpenSSL.
//! - Zero console prints (`println!`/`eprintln!`/`dbg!`/`log::*`/`fmt` layers).
//! - Emits structured OpenTelemetry tracing attributes:
//!   `inference.profile`, `inference.kind`, `inference.model`,
//!   `inference.status`, `inference.retry_after_ms`, `inference.quota_remaining`.
//! - Never injects untrusted server or model metadata into trusted `system` identity.
//! - Releases internal quota locks before any async await or hook callback.

use std::{
    collections::{BTreeMap, HashMap},
    fmt, fs,
    path::Path,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use async_openai::types::chat::{
    ChatCompletionMessageToolCall, ChatCompletionMessageToolCalls, ChatCompletionRequestMessage,
    ChatCompletionRequestUserMessageArgs, ChatCompletionResponseMessage,
    CreateChatCompletionRequest, CreateChatCompletionRequestArgs, CreateChatCompletionResponse,
    FunctionCall,
};
use async_trait::async_trait;
use chrono::Utc;
use reqwest::{
    StatusCode,
    header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tracing::{Instrument, error, info, info_span, instrument, warn};

use crate::{
    agent::ChatCompletionClient,
    types::{AgentRonConfig, MAX_RON_MANIFEST_BYTES, parse_ron_bounded, parse_toon_table},
};

/// Fixed identifier sent when [`InferenceProfileKind::AppleLocalLlmServer`] omits `model`.
pub const APPLE_INTELLIGENCE_FIXED_MODEL_ID: &str = "apple-intelligence";

/// Plain-text-only Apple Foundation Model identifier in `ai.local`.
pub const APPLE_FOUNDATION_MODEL_ID: &str = "apple-foundation-model";

/// Maximum permitted length for an OpenAI-compatible function/tool name (`^[A-Za-z0-9_-]{1,64}$`).
pub const MAX_OPENAI_TOOL_NAME_BYTES: usize = 64;

/// Maximum permitted number of `stop` sequences in OpenAI `/v1/*` chat completion requests.
pub const MAX_OPENAI_STOP_SEQUENCES: usize = 4;

/// Default reply headroom tokens reserved when clamping requests to `context_window_tokens`.
pub const DEFAULT_REPLY_HEADROOM_TOKENS: usize = 1024;

/// Default cooldown when an HTTP `429` omits a parseable `Retry-After` header.
pub const DEFAULT_RETRY_AFTER_MS: u64 = 1_000;

/// Maximum allowed bounded `Retry-After` cooldown sleep (5 minutes).
pub const MAX_RETRY_AFTER_MS: u64 = 300_000;

/// Maximum consecutive rate-limit cooldown yields per turn before escalating.
pub const MAX_RATE_LIMIT_YIELDS: u32 = 3;

/// Supported inference backend families.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
pub enum InferenceProfileKind {
    /// Local GPU OpenAI-compatible servers such as Ollama or `llama.cpp`.
    OpenAiCompatible,
    /// Apple **Local LLM Server** (`id6757007308`) exposing built-in Apple Intelligence.
    AppleLocalLlmServer,
    /// Apple **ai.local** (`id6741479958`) exposing user-installed MLX/GGUF tags.
    AppleAiLocal,
}

impl InferenceProfileKind {
    /// Returns the canonical OpenTelemetry attribute label for this profile kind.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::OpenAiCompatible => "openai_compatible",
            Self::AppleLocalLlmServer => "apple_local_llm_server",
            Self::AppleAiLocal => "apple_ai_local",
        }
    }
}

/// Wire protocol style spoken by an inference profile endpoint.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
pub enum InferenceApiStyle {
    /// OpenAI `/chat/completions` JSON wire format.
    #[serde(alias = "openai")]
    OpenAi,
    /// Native Ollama `/api/chat` JSON wire format.
    #[serde(alias = "ollama")]
    Ollama,
    /// Attempts OpenAI `/chat/completions` and falls back to `/api/chat` on `404`/`405`.
    #[serde(alias = "openai_or_ollama")]
    OpenAiOrOllama,
}

impl InferenceApiStyle {
    /// Returns the canonical string label for this API style.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::OpenAi => "openai",
            Self::Ollama => "ollama",
            Self::OpenAiOrOllama => "openai_or_ollama",
        }
    }
}

/// Per-profile RON configuration controlling endpoint, auth, model rules, and quirks.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct InferenceProfile {
    /// Backend family determining `model: Option<String>` validation rules.
    pub kind: InferenceProfileKind,
    /// Base URL for the inference server (`http://` or `https://`).
    pub base_url: String,
    /// Wire protocol style (`OpenAi`, `Ollama`, or `OpenAiOrOllama`).
    pub api_style: InferenceApiStyle,
    /// Optional model identifier. Required for `OpenAiCompatible` and `AppleAiLocal`;
    /// may be `None` for `AppleLocalLlmServer`.
    #[serde(default)]
    pub model: Option<String>,
    /// Optional environment variable name supplying a Bearer token.
    #[serde(default)]
    pub auth_env: Option<String>,
    /// Per-request HTTP timeout in seconds.
    #[serde(default = "default_request_timeout_secs")]
    pub request_timeout_secs: u64,
    /// Whether this profile accepts OpenAI `tools` definitions natively.
    #[serde(default = "default_supports_tools")]
    pub supports_tools: bool,
    /// Whether HTTP `429` responses honor the `Retry-After` header as a bounded cooldown.
    #[serde(default)]
    pub retry_after_header: bool,
    /// Optional soft daily request quota guard emitting warnings via tracing.
    #[serde(default)]
    pub daily_quota_guard: Option<u32>,
    /// Optional shared prompt+reply context window limit in tokens (e.g. `Some(8192)`).
    #[serde(default)]
    pub context_window_tokens: Option<usize>,
}

impl InferenceProfile {
    /// Validates URL, timeout, auth env var syntax, quota guard, and per-kind `model` rules.
    ///
    /// # Errors
    /// Fails closed if `model` is missing/empty on `OpenAiCompatible` or `AppleAiLocal`,
    /// contains whitespace-only or NUL characters, `base_url` is invalid, or numeric bounds
    /// are zero.
    pub fn validate(&self, profile_name: &str) -> Result<()> {
        let url = reqwest::Url::parse(self.base_url.trim())
            .with_context(|| format!("Inference profile '{profile_name}' has invalid base_url"))?;
        ensure!(
            matches!(url.scheme(), "http" | "https"),
            "Inference profile '{profile_name}' base_url must use http or https"
        );
        ensure!(
            self.request_timeout_secs > 0,
            "Inference profile '{profile_name}' request_timeout_secs must be greater than zero"
        );
        if let Some(env_name) = self.auth_env.as_deref() {
            ensure!(
                !env_name.trim().is_empty()
                    && !env_name.contains('\0')
                    && !env_name.chars().any(char::is_whitespace),
                "Inference profile '{profile_name}' auth_env must be a valid environment variable name"
            );
        }
        if let Some(limit) = self.daily_quota_guard {
            ensure!(
                limit > 0,
                "Inference profile '{profile_name}' daily_quota_guard must be greater than zero"
            );
        }
        if let Some(window) = self.context_window_tokens {
            ensure!(
                window > 0,
                "Inference profile '{profile_name}' context_window_tokens must be greater than zero"
            );
        }

        match (self.kind, self.model.as_deref()) {
            (InferenceProfileKind::OpenAiCompatible, None) => {
                bail!(
                    "Inference profile '{profile_name}' (OpenAiCompatible) requires model: Some(...)"
                );
            }
            (InferenceProfileKind::AppleAiLocal, None) => {
                bail!(
                    "Inference profile '{profile_name}' (AppleAiLocal) requires model: Some(...) matching an installed model ID"
                );
            }
            (InferenceProfileKind::AppleLocalLlmServer, None) => {}
            (_, Some(model)) => {
                ensure!(
                    !model.trim().is_empty() && !model.contains('\0'),
                    "Inference profile '{profile_name}' model must be non-empty and contain no NUL bytes"
                );
            }
        }
        Ok(())
    }

    /// Returns the model identifier sent in outbound HTTP payloads.
    ///
    /// Uses [`APPLE_INTELLIGENCE_FIXED_MODEL_ID`] when `AppleLocalLlmServer` sets `model: None`.
    pub fn resolved_model(&self) -> &str {
        match self.model.as_deref() {
            Some(model) if !model.trim().is_empty() => model.trim(),
            _ => APPLE_INTELLIGENCE_FIXED_MODEL_ID,
        }
    }

    /// Resolves the optional Bearer token from the configured environment variable.
    ///
    /// # Errors
    /// Fails closed if `auth_env` is `Some` but the environment variable is unset or empty.
    pub fn resolve_auth_token(&self) -> Result<Option<String>> {
        self.resolve_auth_token_with(|name| std::env::var(name).ok())
    }

    /// Resolves the optional Bearer token using a caller-provided lookup function.
    pub fn resolve_auth_token_with(
        &self,
        lookup: impl Fn(&str) -> Option<String>,
    ) -> Result<Option<String>> {
        let Some(env_name) = self.auth_env.as_deref() else {
            return Ok(None);
        };
        let value = lookup(env_name).with_context(|| {
            format!("Required inference auth environment variable '{env_name}' is not set")
        })?;
        let trimmed = value.trim();
        ensure!(
            !trimmed.is_empty() && !trimmed.contains('\0'),
            "Inference auth environment variable '{env_name}' is empty or invalid"
        );
        Ok(Some(trimmed.to_owned()))
    }
}

/// Top-level RON inference switcher manifest (`config/inference.ron`).
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct InferenceConfig {
    /// Key in `profiles` identifying the active inference endpoint.
    pub active_profile: String,
    /// Map of profile names to their validated definitions.
    pub profiles: BTreeMap<String, InferenceProfile>,
}

impl InferenceConfig {
    /// Loads and validates an `InferenceConfig` from disk using bounded RON parsing.
    #[instrument(name = "inference.config.load", skip(path), fields(config.path = %path.as_ref().display()))]
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let contents = fs::read_to_string(path)
            .with_context(|| format!("Failed to read inference config {}", path.display()))?;
        Self::parse_ron(&contents)
            .with_context(|| format!("Failed to load inference config {}", path.display()))
    }

    /// Parses and validates an `InferenceConfig` from raw RON text.
    pub fn parse_ron(contents: &str) -> Result<Self> {
        let config: Self = parse_ron_bounded(contents, MAX_RON_MANIFEST_BYTES, "inference config")?;
        config.validate()?;
        Ok(config)
    }

    /// Validates that `active_profile` resolves and every declared profile passes validation.
    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.active_profile.trim().is_empty(),
            "Inference active_profile must not be empty"
        );
        ensure!(
            !self.profiles.is_empty(),
            "Inference config must declare at least one profile"
        );
        for (name, profile) in &self.profiles {
            ensure!(
                !name.trim().is_empty(),
                "Inference profile key must not be empty"
            );
            profile.validate(name)?;
        }
        ensure!(
            self.profiles.contains_key(&self.active_profile),
            "Inference active_profile '{}' was not found in profiles",
            self.active_profile
        );
        Ok(())
    }

    /// Returns the active `(profile_name, &InferenceProfile)` pair.
    pub fn active(&self) -> Result<(&str, &InferenceProfile)> {
        let profile = self.profiles.get(&self.active_profile).with_context(|| {
            format!(
                "Inference active_profile '{}' was not found in profiles",
                self.active_profile
            )
        })?;
        Ok((self.active_profile.as_str(), profile))
    }

    /// Constructs a single-profile `InferenceConfig` from legacy `AgentRonConfig` fields.
    pub fn from_legacy_agent_config(config: &AgentRonConfig) -> Self {
        let mut profiles = BTreeMap::new();
        profiles.insert(
            "legacy_agent".to_owned(),
            InferenceProfile {
                kind: InferenceProfileKind::OpenAiCompatible,
                base_url: config.base_url.clone(),
                api_style: InferenceApiStyle::OpenAi,
                model: Some(config.model.clone()),
                auth_env: None,
                request_timeout_secs: 120,
                supports_tools: true,
                retry_after_header: false,
                daily_quota_guard: None,
                context_window_tokens: None,
            },
        );
        Self {
            active_profile: "legacy_agent".to_owned(),
            profiles,
        }
    }
}

/// Structured HTTP `429` cooldown error returned when a profile asks callers to yield.
///
/// Callers in `agent::request_turn` and `s17` workers treat this as a bounded cooldown
/// rather than burning `max_attempts` or quarantining `s18` worktree lanes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RateLimitCooldownError {
    /// Active inference profile name.
    pub profile: String,
    /// Backend kind that issued the cooldown.
    pub kind: InferenceProfileKind,
    /// Bounded cooldown duration derived from `Retry-After`.
    pub retry_after: Duration,
    /// HTTP status code (typically `429`).
    pub status_code: u16,
    /// Concise error message (never injected into `system` identity).
    pub message: String,
}

impl RateLimitCooldownError {
    /// Extracts a [`RateLimitCooldownError`] from an `anyhow::Error` chain, if present.
    pub fn from_error(error: &anyhow::Error) -> Option<&Self> {
        error.downcast_ref::<Self>()
    }
}

impl fmt::Display for RateLimitCooldownError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "inference rate limited (status={}, profile={}, kind={}, retry_after_ms={}): {}",
            self.status_code,
            self.profile,
            self.kind.as_str(),
            self.retry_after.as_millis(),
            self.message
        )
    }
}

impl std::error::Error for RateLimitCooldownError {}

/// Parses an HTTP `Retry-After` delta-seconds header into bounded milliseconds.
pub fn parse_retry_after_ms(header_value: Option<&str>, max_ms: u64) -> u64 {
    let ceiling = max_ms.max(1);
    let parsed_ms = header_value
        .and_then(|value| value.trim().parse::<u64>().ok())
        .and_then(|secs| secs.checked_mul(1_000));
    match parsed_ms {
        Some(0) | None => DEFAULT_RETRY_AFTER_MS.min(ceiling),
        Some(ms) => ms.min(ceiling),
    }
}

/// Decision helper for `s17` workers and retry loops handling inference errors.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InferenceCooldownDecision {
    /// Yield for `retry_after` without incrementing task `attempt_count` or touching worktrees.
    Yield { retry_after: Duration },
    /// Not a rate-limit cooldown; handle with normal error recovery policy.
    Escalate,
}

/// Classifies an inference error for bounded `s17` worker / turn-loop cooldown handling.
pub fn classify_cooldown(error: &anyhow::Error) -> InferenceCooldownDecision {
    match RateLimitCooldownError::from_error(error) {
        Some(rate_limit) => InferenceCooldownDecision::Yield {
            retry_after: rate_limit.retry_after,
        },
        None => InferenceCooldownDecision::Escalate,
    }
}

/// Structured unreachable-endpoint error for TCP connect / `Connection refused` failures.
///
/// Callers in `agent::request_turn` and `s17` workers surface this cleanly as an
/// unreachable-endpoint diagnostic without burning `max_attempts` or quarantining
/// `s18` worktree lanes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EndpointUnreachableError {
    /// Active inference profile name.
    pub profile: String,
    /// Backend kind for the unreachable endpoint.
    pub kind: InferenceProfileKind,
    /// Target HTTP endpoint URL.
    pub endpoint: String,
    /// Concise connection diagnostic.
    pub message: String,
}

impl EndpointUnreachableError {
    /// Extracts an [`EndpointUnreachableError`] from an `anyhow::Error` chain, if present.
    pub fn from_error(error: &anyhow::Error) -> Option<&Self> {
        error.downcast_ref::<Self>()
    }
}

impl fmt::Display for EndpointUnreachableError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "inference endpoint unreachable (profile={}, kind={}, endpoint={}): {}",
            self.profile,
            self.kind.as_str(),
            self.endpoint,
            self.message
        )
    }
}

impl std::error::Error for EndpointUnreachableError {}

/// Returns `true` when `error` represents an unreachable inference endpoint (`Connect` / `Connection refused`).
pub fn is_endpoint_unreachable(error: &anyhow::Error) -> bool {
    EndpointUnreachableError::from_error(error).is_some()
}

/// Normalizes an OpenAI-compatible tool name to match `^[A-Za-z0-9_-]{1,64}$`.
///
/// Disallowed characters are replaced with `_`, and names exceeding 64 bytes are
/// deterministically shortened using an 8-hex-digit FNV-1a suffix so `mcp__...`
/// identifiers remain unique and valid on `/v1/chat/completions`.
pub fn normalize_openai_tool_name(name: &str) -> Result<String> {
    let trimmed = name.trim();
    ensure!(!trimmed.is_empty(), "OpenAI tool name must not be empty");
    let sanitized: String = trimmed
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '_' || ch == '-' {
                ch
            } else {
                '_'
            }
        })
        .collect();
    if sanitized.len() <= MAX_OPENAI_TOOL_NAME_BYTES {
        return Ok(sanitized);
    }

    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in trimmed.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    let suffix = format!("_{:08x}", (hash & 0xffff_ffff) as u32);
    let prefix_len = MAX_OPENAI_TOOL_NAME_BYTES - suffix.len();
    Ok(format!("{}{}", &sanitized[..prefix_len], suffix))
}

#[derive(Debug)]
struct QuotaState {
    day: String,
    used: u32,
}

/// Lock-safe daily request quota guard emitting warnings without failing normal requests.
#[derive(Debug)]
pub struct DailyQuotaGuard {
    profile: String,
    limit: u32,
    state: Mutex<QuotaState>,
}

impl DailyQuotaGuard {
    /// Creates a new quota guard initialized for the current UTC day.
    pub fn new(profile: impl Into<String>, limit: u32) -> Self {
        Self {
            profile: profile.into(),
            limit: limit.max(1),
            state: Mutex::new(QuotaState {
                day: Utc::now().format("%Y-%m-%d").to_string(),
                used: 0,
            }),
        }
    }

    /// Consumes one request slot for the current UTC day and returns remaining quota.
    ///
    /// Releases the internal mutex before emitting any warning log.
    pub fn record_request(&self) -> u32 {
        let today = Utc::now().format("%Y-%m-%d").to_string();
        let (used, remaining) = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.day != today {
                state.day = today;
                state.used = 0;
            }
            state.used = state.used.saturating_add(1);
            let remaining = self.limit.saturating_sub(state.used);
            (state.used, remaining)
        };
        let warn_threshold = (self.limit / 10).max(1);
        if remaining <= warn_threshold {
            warn!(
                inference.profile = %self.profile,
                inference.quota_used = used,
                inference.quota_limit = self.limit,
                inference.quota_remaining = remaining,
                "Daily inference quota guard threshold reached"
            );
        }
        remaining
    }
}

/// Ephemeral TOON tool-call guidance appended only to outbound requests when
/// `supports_tools: false` (never mutating stored trusted `system` identity).
pub fn render_toon_tool_fallback_prompt(tool_names: &[String]) -> String {
    if tool_names.is_empty() {
        return String::new();
    }
    format!(
        "Tool calls are disabled on this endpoint. If you need to invoke a tool, respond with one or more TOON blocks in the exact format:\ntool_call[1]{{id,name,arguments}}:\n\"call-1\",\"<tool_name>\",\"<json_arguments>\"\nAllowed tool names: {}",
        tool_names.join(", ")
    )
}

/// Parses synthetic TOON tool calls emitted by text-only phone models (`supports_tools: false`).
///
/// Never panics on malformed text; returns an empty vector when the assistant message is plain text.
pub fn parse_toon_tool_calls(content: &str) -> Vec<ChatCompletionMessageToolCalls> {
    let mut calls = Vec::new();
    let lines: Vec<&str> = content.lines().collect();
    let mut idx = 0;
    while idx < lines.len() {
        let header = lines[idx].trim();
        if header.starts_with("tool_call[") && idx + 1 < lines.len() {
            let block = format!("{header}\n{}", lines[idx + 1].trim());
            if let Ok(rows) = parse_toon_table(&block, "tool_call", &["id", "name", "arguments"]) {
                for row in rows {
                    if row.len() == 3 && !row[1].trim().is_empty() {
                        calls.push(ChatCompletionMessageToolCalls::Function(
                            ChatCompletionMessageToolCall {
                                id: if row[0].trim().is_empty() {
                                    format!("toon-call-{}", calls.len() + 1)
                                } else {
                                    row[0].clone()
                                },
                                function: FunctionCall {
                                    name: row[1].clone(),
                                    arguments: row[2].clone(),
                                },
                            },
                        ));
                    }
                }
            }
            idx += 2;
        } else {
            idx += 1;
        }
    }
    calls
}

/// Pure-Rust `reqwest` inference adapter driven by an active [`InferenceProfile`].
pub struct ProfiledInferenceClient {
    profile_name: String,
    profile: InferenceProfile,
    http: reqwest::Client,
    quota_guard: Option<Arc<DailyQuotaGuard>>,
}

impl ProfiledInferenceClient {
    /// Constructs a validated client from the active profile, failing closed if `auth_env` is missing.
    pub fn from_profile(
        profile_name: impl Into<String>,
        profile: InferenceProfile,
    ) -> Result<Self> {
        let profile_name = profile_name.into();
        profile.validate(&profile_name)?;
        let auth_token = profile.resolve_auth_token()?;
        Self::build_with_token(profile_name, profile, auth_token)
    }

    /// Constructs a validated client using an explicit optional Bearer token (useful in tests).
    pub fn from_profile_with_token(
        profile_name: impl Into<String>,
        profile: InferenceProfile,
        auth_token: Option<String>,
    ) -> Result<Self> {
        let profile_name = profile_name.into();
        profile.validate(&profile_name)?;
        Self::build_with_token(profile_name, profile, auth_token)
    }

    #[instrument(
        name = "inference.client_init",
        skip(profile, auth_token),
        fields(
            otel.kind = "client",
            inference.profile = %profile_name,
            inference.kind = profile.kind.as_str(),
            inference.base_url = %profile.base_url,
            inference.api_style = profile.api_style.as_str(),
            inference.model = %profile.resolved_model(),
            inference.supports_tools = profile.supports_tools
        )
    )]
    fn build_with_token(
        profile_name: String,
        profile: InferenceProfile,
        auth_token: Option<String>,
    ) -> Result<Self> {
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        let has_auth = auth_token.is_some();
        if let Some(token) = auth_token {
            let mut value = HeaderValue::from_str(&format!("Bearer {token}"))
                .context("Invalid Bearer token header value")?;
            value.set_sensitive(true);
            headers.insert(AUTHORIZATION, value);
        }
        info!(
            inference.profile = %profile_name,
            inference.kind = profile.kind.as_str(),
            inference.base_url = %profile.base_url,
            inference.api_style = profile.api_style.as_str(),
            inference.model = %profile.resolved_model(),
            inference.supports_tools = profile.supports_tools,
            inference.has_auth = has_auth,
            "Initialized inference profile client"
        );
        let mut client_builder = reqwest::Client::builder()
            .timeout(Duration::from_secs(profile.request_timeout_secs))
            .default_headers(headers);
        if let Ok(parsed) = reqwest::Url::parse(profile.base_url.trim())
            && is_local_or_lan_host(parsed.host_str())
        {
            client_builder = client_builder.no_proxy();
        }
        let http = client_builder
            .build()
            .context("Failed to build pure-Rust reqwest inference client")?;
        let quota_guard = profile
            .daily_quota_guard
            .map(|limit| Arc::new(DailyQuotaGuard::new(profile_name.clone(), limit)));
        Ok(Self {
            profile_name,
            profile,
            http,
            quota_guard,
        })
    }

    /// Returns the active profile name.
    pub fn profile_name(&self) -> &str {
        &self.profile_name
    }

    /// Returns the active profile configuration.
    pub fn profile(&self) -> &InferenceProfile {
        &self.profile
    }

    fn openai_endpoint(&self) -> String {
        let base = self.profile.base_url.trim_end_matches('/');
        if base.ends_with("/chat/completions") {
            base.to_owned()
        } else if base.ends_with("/v1") || base.ends_with("/api/v1") {
            format!("{base}/chat/completions")
        } else {
            format!("{base}/v1/chat/completions")
        }
    }

    fn models_endpoint(&self) -> String {
        let base = self.profile.base_url.trim_end_matches('/');
        let base = base.strip_suffix("/chat/completions").unwrap_or(base);
        if base.ends_with("/v1") || base.ends_with("/api/v1") {
            format!("{base}/models")
        } else {
            format!("{base}/v1/models")
        }
    }

    /// Runs an OTel-instrumented pre-flight probe (`GET /v1/models` + minimal `POST /v1/chat/completions`).
    pub async fn probe_inference(&self) -> Result<String> {
        let models_url = self.models_endpoint();
        let auth_present = self.profile.auth_env.is_some();
        let probe_span = info_span!(
            "inference.probe",
            otel.kind = "client",
            inference.profile = %self.profile_name,
            inference.url = %models_url,
            inference.model = %self.profile.resolved_model(),
            inference.auth_present = auth_present,
            inference.status = tracing::field::Empty,
            inference.error_kind = tracing::field::Empty,
            inference.duration_ms = tracing::field::Empty,
        );
        let models_body = async {
            let started = Instant::now();
            let headers = self.inject_trace_headers(HeaderMap::new());
            let resp = self
                .http
                .get(&models_url)
                .headers(headers)
                .send()
                .await
                .map_err(|err| {
                    let full_err = format!("{:#}", anyhow::Error::new(err));
                    let span = tracing::Span::current();
                    span.record("inference.error_kind", "endpoint_unreachable");
                    span.record(
                        "inference.duration_ms",
                        started.elapsed().as_millis() as i64,
                    );
                    anyhow::anyhow!(
                        "Inference models probe failed for profile '{}' ({}): {full_err}",
                        self.profile_name,
                        models_url
                    )
                })?;
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            let span = tracing::Span::current();
            span.record("inference.status", i64::from(status.as_u16()));
            span.record(
                "inference.duration_ms",
                started.elapsed().as_millis() as i64,
            );
            if !status.is_success() {
                span.record("inference.error_kind", "http_status_error");
                bail!(
                    "Inference models probe '{}' returned HTTP {}: {}",
                    models_url,
                    status.as_u16(),
                    body.chars().take(200).collect::<String>()
                );
            }
            Ok::<String, anyhow::Error>(body)
        }
        .instrument(probe_span)
        .await?;

        let probe_req = CreateChatCompletionRequestArgs::default()
            .model(self.profile.resolved_model())
            .messages(vec![
                ChatCompletionRequestUserMessageArgs::default()
                    .content("ping")
                    .build()?
                    .into(),
            ])
            .max_tokens(16u32)
            .build()?;
        let response = self.complete(probe_req).await?;
        let reply_preview = response
            .choices
            .first()
            .and_then(|c| c.message.content.as_deref())
            .unwrap_or("<tool_call_or_empty>")
            .chars()
            .take(120)
            .collect::<String>();
        Ok(format!(
            "profile={} endpoint={} models_bytes={} reply={}",
            self.profile_name,
            self.openai_endpoint(),
            models_body.len(),
            reply_preview
        ))
    }

    fn ollama_endpoint(&self) -> String {
        let base = self.profile.base_url.trim_end_matches('/');
        let base = base.strip_suffix("/v1").unwrap_or(base);
        if base.ends_with("/api/chat") {
            base.to_owned()
        } else {
            format!("{base}/api/chat")
        }
    }

    fn inject_trace_headers(&self, mut headers: HeaderMap) -> HeaderMap {
        if let Some(trace) = crate::acp::current_trace_headers() {
            if let Some(tp) = trace.traceparent
                && let Ok(val) = HeaderValue::from_str(&tp)
            {
                headers.insert(HeaderName::from_static("traceparent"), val);
            }
            if let Some(ts) = trace.tracestate
                && let Ok(val) = HeaderValue::from_str(&ts)
            {
                headers.insert(HeaderName::from_static("tracestate"), val);
            }
        }
        headers
    }

    async fn send_json(
        &self,
        endpoint: &str,
        body: &Value,
        quota_remaining: Option<u32>,
    ) -> Result<(StatusCode, HeaderMap, String)> {
        let started = Instant::now();
        let headers = self.inject_trace_headers(HeaderMap::new());
        let span = tracing::Span::current();
        span.record("url.full", endpoint);
        span.record("inference.url", endpoint);
        if let Ok(parsed_url) = reqwest::Url::parse(endpoint)
            && let Some(host) = parsed_url.host_str()
        {
            span.record("server.address", host);
        }
        let message_count = body
            .get("messages")
            .and_then(Value::as_array)
            .map_or(0, Vec::len);
        let tool_count = body
            .get("tools")
            .and_then(Value::as_array)
            .map_or(0, Vec::len);
        info!(
            inference.profile = %self.profile_name,
            inference.endpoint = %endpoint,
            inference.model = %self.profile.resolved_model(),
            inference.message_count = message_count,
            inference.tool_count = tool_count,
            "Sending inference HTTP request"
        );
        let response = match self
            .http
            .post(endpoint)
            .headers(headers)
            .json(body)
            .send()
            .await
        {
            Ok(resp) => resp,
            Err(err) => {
                let is_connect = err.is_connect();
                let is_timeout = err.is_timeout();
                let full_err = format!("{:#}", anyhow::Error::new(err));
                let err_chain = full_err.to_ascii_lowercase();
                span.record(
                    "inference.duration_ms",
                    started.elapsed().as_millis() as i64,
                );
                if is_connect
                    || err_chain.contains("connection refused")
                    || err_chain.contains("failed to lookup address")
                    || err_chain.contains("dns error")
                {
                    span.record("otel.status_code", "ERROR");
                    span.record("error.kind", "endpoint_unreachable");
                    span.record("inference.error_kind", "endpoint_unreachable");
                    span.record("error.type", "endpoint_unreachable");
                    span.record("error.message", full_err.as_str());
                    error!(
                        inference.profile = %self.profile_name,
                        inference.kind = self.profile.kind.as_str(),
                        inference.endpoint = %endpoint,
                        error.kind = "endpoint_unreachable",
                        error.type = "endpoint_unreachable",
                        error.message = %full_err,
                        "Inference endpoint unreachable; verify base_url in config/inference.ron, confirm the server is running/listening, or test connectivity with curl"
                    );
                    return Err(anyhow::Error::new(EndpointUnreachableError {
                        profile: self.profile_name.clone(),
                        kind: self.profile.kind,
                        endpoint: endpoint.to_owned(),
                        message: format!(
                            "{full_err} (check base_url in config/inference.ron and verify the server is listening)"
                        ),
                    }));
                }
                let kind_label = if is_timeout {
                    "request_timeout"
                } else {
                    "http_transport_error"
                };
                span.record("otel.status_code", "ERROR");
                span.record("error.kind", kind_label);
                span.record("inference.error_kind", kind_label);
                span.record("error.type", kind_label);
                span.record("error.message", full_err.as_str());
                warn!(
                    inference.profile = %self.profile_name,
                    inference.endpoint = %endpoint,
                    error.is_timeout = is_timeout,
                    error.type = kind_label,
                    error.message = %full_err,
                    "Inference HTTP transport request failed"
                );
                bail!(
                    "Inference HTTP request failed for profile '{}' ({}, {}): {full_err}",
                    self.profile_name,
                    endpoint,
                    kind_label
                );
            }
        };
        let status = response.status();
        let resp_headers = response.headers().clone();
        let text = response
            .text()
            .await
            .context("Failed to read inference HTTP response body")?;
        let span = tracing::Span::current();
        span.record("inference.status", i64::from(status.as_u16()));
        span.record(
            "inference.duration_ms",
            started.elapsed().as_millis() as i64,
        );
        if let Some(remaining) = quota_remaining {
            span.record("inference.quota_remaining", i64::from(remaining));
        }
        Ok((status, resp_headers, text))
    }

    fn handle_rate_limit(
        &self,
        status: StatusCode,
        headers: &HeaderMap,
        body: &str,
    ) -> anyhow::Error {
        let retry_after_header = if self.profile.retry_after_header {
            headers
                .get("retry-after")
                .and_then(|value| value.to_str().ok())
        } else {
            None
        };
        let retry_after_ms = parse_retry_after_ms(retry_after_header, MAX_RETRY_AFTER_MS);
        tracing::Span::current().record("inference.retry_after_ms", retry_after_ms as i64);
        let summary: String = body.chars().take(160).collect();
        anyhow::Error::new(RateLimitCooldownError {
            profile: self.profile_name.clone(),
            kind: self.profile.kind,
            retry_after: Duration::from_millis(retry_after_ms),
            status_code: status.as_u16(),
            message: if summary.trim().is_empty() {
                "HTTP 429 Too Many Requests".to_owned()
            } else {
                summary
            },
        })
    }

    fn build_openai_payload(&self, request: &CreateChatCompletionRequest) -> Result<Value> {
        let (payload, _) = self.build_openai_payload_with_aliases(request)?;
        Ok(payload)
    }

    fn build_openai_payload_with_aliases(
        &self,
        request: &CreateChatCompletionRequest,
    ) -> Result<(Value, HashMap<String, String>)> {
        let mut value =
            serde_json::to_value(request).context("Failed to serialize OpenAI request payload")?;
        let obj = value
            .as_object_mut()
            .context("OpenAI chat request must serialize to a JSON object")?;
        let model = self.profile.resolved_model().to_owned();
        obj.insert("model".to_owned(), Value::String(model.clone()));

        // Strip legacy/non-standard fields on OpenAI /v1/* requests.
        obj.remove("functions");
        obj.remove("function_call");

        // Enforce `stop` length <= 4 strings on /v1/*.
        if let Some(stop) = obj.get("stop") {
            match stop {
                Value::Array(items) => {
                    ensure!(
                        items.len() <= MAX_OPENAI_STOP_SEQUENCES,
                        "OpenAI /v1/* request 'stop' sequence must contain at most {MAX_OPENAI_STOP_SEQUENCES} strings (got {})",
                        items.len()
                    );
                    ensure!(
                        items.iter().all(Value::is_string),
                        "OpenAI /v1/* request 'stop' array entries must be strings"
                    );
                }
                Value::String(_) | Value::Null => {}
                _ => bail!("OpenAI /v1/* request 'stop' must be a string or array of strings"),
            }
        }

        let is_apple_foundation_model = model == APPLE_FOUNDATION_MODEL_ID;
        if is_apple_foundation_model {
            obj.remove("tools");
            obj.remove("tool_choice");
            obj.remove("parallel_tool_calls");
            if let Some(Value::Array(messages)) = obj.get_mut("messages") {
                for message in messages.iter_mut() {
                    let role = message.get("role").and_then(Value::as_str).unwrap_or("");
                    ensure!(
                        matches!(role, "system" | "user" | "assistant"),
                        "Model '{APPLE_FOUNDATION_MODEL_ID}' only accepts plain-text system, user, and assistant messages (got role '{role}')"
                    );
                    let has_tool_calls = message
                        .get("tool_calls")
                        .and_then(Value::as_array)
                        .is_some_and(|calls| !calls.is_empty());
                    let has_function_call =
                        message.get("function_call").is_some_and(|fc| !fc.is_null());
                    ensure!(
                        !has_tool_calls && !has_function_call,
                        "Model '{APPLE_FOUNDATION_MODEL_ID}' rejects tool-call history"
                    );
                    if let Some(content) = message.get_mut("content")
                        && let Some(parts) = content.as_array()
                    {
                        let mut text_parts = Vec::new();
                        for part in parts {
                            let part_type = part.get("type").and_then(Value::as_str);
                            if matches!(part_type, Some("image_url" | "input_image"))
                                || part.get("image_url").is_some()
                            {
                                bail!(
                                    "Model '{APPLE_FOUNDATION_MODEL_ID}' is plain-text only and does not support image inputs"
                                );
                            }
                            if let Some(text) = part.get("text").and_then(Value::as_str) {
                                text_parts.push(text.to_owned());
                            }
                        }
                        *content = Value::String(text_parts.join("\n"));
                    }
                }
                let final_non_system_role = messages
                    .iter()
                    .rev()
                    .filter_map(|msg| msg.get("role").and_then(Value::as_str))
                    .find(|role| *role != "system");
                ensure!(
                    final_non_system_role == Some("user"),
                    "Model '{APPLE_FOUNDATION_MODEL_ID}' requires the final non-system message to be a 'user' turn"
                );
            } else {
                bail!("Model '{APPLE_FOUNDATION_MODEL_ID}' requires at least one 'user' message");
            }
            if self.profile.kind == InferenceProfileKind::AppleAiLocal {
                retain_documented_ai_local_chat_fields(obj);
            }
            return Ok((value, HashMap::new()));
        }

        let mut tool_aliases = HashMap::new();
        if !self.profile.supports_tools {
            let tool_names = extract_tool_names(obj.get("tools"));
            obj.remove("tools");
            obj.remove("tool_choice");
            obj.remove("parallel_tool_calls");
            if !tool_names.is_empty()
                && let Some(Value::Array(messages)) = obj.get_mut("messages")
            {
                let fallback_msg = ChatCompletionRequestUserMessageArgs::default()
                    .content(render_toon_tool_fallback_prompt(&tool_names))
                    .build()
                    .context("Failed to build TOON fallback instruction message")?;
                let fallback_json =
                    serde_json::to_value(ChatCompletionRequestMessage::User(fallback_msg))?;
                messages.push(fallback_json);
            }
        } else {
            if let Some(Value::Array(tools)) = obj.get_mut("tools") {
                for tool in tools.iter_mut() {
                    if let Some(name_val) = tool.get_mut("function").and_then(|f| f.get_mut("name"))
                        && let Some(original) = name_val.as_str().map(str::to_owned)
                    {
                        let normalized = normalize_openai_tool_name(&original)?;
                        if normalized != original {
                            tool_aliases.insert(normalized.clone(), original);
                            *name_val = Value::String(normalized);
                        }
                    }
                }
            }
            if let Some(choice_name) = obj
                .get_mut("tool_choice")
                .and_then(|tc| tc.get_mut("function"))
                .and_then(|f| f.get_mut("name"))
                && let Some(original) = choice_name.as_str().map(str::to_owned)
            {
                let normalized = normalize_openai_tool_name(&original)?;
                *choice_name = Value::String(normalized);
            }
            if obj
                .get("tools")
                .and_then(Value::as_array)
                .is_none_or(Vec::is_empty)
            {
                obj.remove("tools");
                obj.remove("tool_choice");
                obj.remove("parallel_tool_calls");
            }
        }
        if self.profile.kind == InferenceProfileKind::AppleAiLocal {
            retain_documented_ai_local_chat_fields(obj);
        }
        if let Some(window_tokens) = self.profile.context_window_tokens {
            clamp_request_to_context_window(obj, window_tokens);
        }
        Ok((value, tool_aliases))
    }

    fn build_ollama_payload(&self, request: &CreateChatCompletionRequest) -> Result<Value> {
        let openai = self.build_openai_payload(request)?;
        let messages = openai
            .get("messages")
            .cloned()
            .unwrap_or_else(|| Value::Array(Vec::new()));
        let mut payload = json!({
            "model": self.profile.resolved_model(),
            "messages": messages,
            "stream": false,
        });
        if self.profile.supports_tools
            && let Some(tools) = openai.get("tools")
        {
            payload["tools"] = tools.clone();
        }
        Ok(payload)
    }

    fn parse_openai_response(
        &self,
        body: &str,
        tool_aliases: &HashMap<String, String>,
    ) -> Result<CreateChatCompletionResponse> {
        if let Ok(raw) = serde_json::from_str::<Value>(body)
            && let Some(cached_tokens) = raw
                .get("usage")
                .and_then(|usage| usage.get("prompt_tokens_details"))
                .and_then(|details| details.get("cached_tokens"))
                .and_then(Value::as_u64)
                .or_else(|| {
                    raw.get("timings")
                        .and_then(|timings| timings.get("cache_n"))
                        .and_then(Value::as_u64)
                })
        {
            tracing::Span::current().record("inference.cached_tokens", cached_tokens as i64);
        }

        let mut response: CreateChatCompletionResponse = serde_json::from_str(body)
            .context("Failed to parse OpenAI-compatible chat completion response")?;
        if !tool_aliases.is_empty() {
            for choice in &mut response.choices {
                if let Some(calls) = choice.message.tool_calls.as_mut() {
                    for call in calls {
                        if let ChatCompletionMessageToolCalls::Function(func_call) = call
                            && let Some(original) = tool_aliases.get(&func_call.function.name)
                        {
                            func_call.function.name = original.clone();
                        }
                    }
                }
            }
        }
        if !self.profile.supports_tools {
            for choice in &mut response.choices {
                if choice.message.tool_calls.as_ref().is_none_or(Vec::is_empty)
                    && let Some(text) = choice.message.content.as_deref()
                {
                    let parsed = parse_toon_tool_calls(text);
                    if !parsed.is_empty() {
                        choice.message.tool_calls = Some(parsed);
                    }
                }
            }
        }
        Ok(response)
    }

    fn parse_ollama_response(&self, body: &str) -> Result<CreateChatCompletionResponse> {
        let value: Value =
            serde_json::from_str(body).context("Failed to parse Ollama /api/chat response")?;
        let content = value
            .get("message")
            .and_then(|msg| msg.get("content"))
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        let tool_calls = if !self.profile.supports_tools {
            let parsed = parse_toon_tool_calls(&content);
            (!parsed.is_empty()).then_some(parsed)
        } else {
            None
        };
        #[allow(deprecated)]
        let message = ChatCompletionResponseMessage {
            content: Some(content),
            refusal: None,
            tool_calls,
            annotations: None,
            role: async_openai::types::chat::Role::Assistant,
            function_call: None,
            audio: None,
        };
        let normalized = json!({
            "id": "ollama-chat",
            "object": "chat.completion",
            "created": 0,
            "model": self.profile.resolved_model(),
            "choices": [{
                "index": 0,
                "message": message,
                "finish_reason": if message.tool_calls.is_some() { "tool_calls" } else { "stop" }
            }]
        });
        serde_json::from_value(normalized).context("Failed to normalize Ollama chat response")
    }
}

fn estimate_json_tokens(value: &Value) -> usize {
    let serialized_len = serde_json::to_string(value).map_or(0, |s| s.len());
    serialized_len.div_ceil(4).saturating_add(4)
}

fn clamp_request_to_context_window(obj: &mut serde_json::Map<String, Value>, window_tokens: usize) {
    let requested_max = obj
        .get("max_completion_tokens")
        .or_else(|| obj.get("max_tokens"))
        .and_then(Value::as_u64)
        .map(|v| v as usize);
    let reserved_reply = requested_max
        .unwrap_or(DEFAULT_REPLY_HEADROOM_TOKENS)
        .min((window_tokens / 2).max(1))
        .max(1);
    let tools_tokens = obj.get("tools").map_or(0, estimate_json_tokens);

    if let Some(Value::Array(messages)) = obj.get_mut("messages") {
        let mut prompt_tokens =
            tools_tokens + messages.iter().map(estimate_json_tokens).sum::<usize>();
        if prompt_tokens + reserved_reply > window_tokens && messages.len() > 2 {
            let leading_system_count = messages
                .iter()
                .take_while(|m| m.get("role").and_then(Value::as_str) == Some("system"))
                .count();
            let tail_keep = if messages.len() > leading_system_count {
                1
            } else {
                0
            };
            let middle_end = messages.len().saturating_sub(tail_keep);
            if middle_end > leading_system_count + 1 {
                let compacted_count = middle_end - leading_system_count;
                let mut compacted_preview = String::new();
                for msg in &messages[leading_system_count..middle_end] {
                    let role = msg.get("role").and_then(Value::as_str).unwrap_or("unknown");
                    let content = msg
                        .get("content")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .chars()
                        .take(80)
                        .collect::<String>()
                        .replace('\n', " ");
                    if compacted_preview.len() < 400 {
                        compacted_preview.push_str(&format!("{role}:{content}; "));
                    }
                }
                let summary_text = format!(
                    "compacted_context[1]{{dropped_turns,summary}}:\n  {compacted_count},\"{}\"",
                    compacted_preview.trim().replace('"', "'")
                );
                let mut compacted = Vec::with_capacity(leading_system_count + 1 + tail_keep);
                compacted.extend_from_slice(&messages[..leading_system_count]);
                compacted.push(json!({
                    "role": "user",
                    "content": summary_text,
                }));
                compacted.extend_from_slice(&messages[middle_end..]);
                *messages = compacted;
            }
            prompt_tokens = tools_tokens + messages.iter().map(estimate_json_tokens).sum::<usize>();
            while prompt_tokens + reserved_reply > window_tokens
                && messages.len() > leading_system_count + tail_keep
            {
                messages.remove(leading_system_count);
                prompt_tokens =
                    tools_tokens + messages.iter().map(estimate_json_tokens).sum::<usize>();
            }
        }

        let remaining_headroom = window_tokens.saturating_sub(prompt_tokens).max(1);
        for key in ["max_completion_tokens", "max_tokens"] {
            if let Some(val) = obj.get_mut(key)
                && let Some(req_max) = val.as_u64()
                && (req_max as usize) > remaining_headroom
            {
                *val = Value::Number(serde_json::Number::from(remaining_headroom as u64));
            }
        }
        warn!(
            inference.context_window_tokens = window_tokens,
            inference.estimated_prompt_tokens = prompt_tokens,
            inference.reserved_reply_tokens = remaining_headroom,
            "Applied inference context-window clamping"
        );
    }
}

fn is_local_or_lan_host(host: Option<&str>) -> bool {
    let Some(host) = host else {
        return false;
    };
    let h = host.trim_matches(['[', ']']).to_ascii_lowercase();
    if h == "localhost" || h.ends_with(".local") || h == "::1" {
        return true;
    }
    if let Ok(ipv4) = h.parse::<std::net::Ipv4Addr>() {
        return ipv4.is_loopback() || ipv4.is_private() || ipv4.is_link_local();
    }
    false
}

fn retain_documented_ai_local_chat_fields(obj: &mut serde_json::Map<String, Value>) {
    const ALLOWED_KEYS: &[&str] = &[
        "model",
        "messages",
        "temperature",
        "max_tokens",
        "max_completion_tokens",
        "stop",
        "tools",
        "tool_choice",
        "parallel_tool_calls",
        "reasoning_effort",
        "top_p",
        "n",
        "stream",
    ];
    obj.retain(|key, _| ALLOWED_KEYS.contains(&key.as_str()));
}

fn extract_tool_names(tools: Option<&Value>) -> Vec<String> {
    tools
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| {
                    item.get("function")
                        .and_then(|f| f.get("name"))
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                })
                .collect()
        })
        .unwrap_or_default()
}

#[async_trait]
impl ChatCompletionClient for ProfiledInferenceClient {
    async fn complete(
        &self,
        request: CreateChatCompletionRequest,
    ) -> Result<CreateChatCompletionResponse> {
        let model = self.profile.resolved_model();
        let span = info_span!(
            "inference.request",
            otel.kind = "client",
            otel.status_code = tracing::field::Empty,
            server.address = tracing::field::Empty,
            url.full = tracing::field::Empty,
            inference.url = tracing::field::Empty,
            inference.profile = %self.profile_name,
            inference.kind = self.profile.kind.as_str(),
            inference.model = %model,
            inference.auth_present = self.profile.auth_env.is_some(),
            inference.status = tracing::field::Empty,
            inference.retry_after_ms = tracing::field::Empty,
            inference.quota_remaining = tracing::field::Empty,
            inference.cached_tokens = tracing::field::Empty,
            inference.context_window_tokens = tracing::field::Empty,
            inference.error_kind = tracing::field::Empty,
            inference.duration_ms = tracing::field::Empty,
            error.kind = tracing::field::Empty,
            error.type = tracing::field::Empty,
            error.message = tracing::field::Empty,
        );
        if let Some(window_tokens) = self.profile.context_window_tokens {
            span.record("inference.context_window_tokens", window_tokens as i64);
        }
        async move {
            let quota_remaining = self.quota_guard.as_ref().map(|g| g.record_request());
            let (status, headers, body, used_ollama, tool_aliases) = match self.profile.api_style {
                InferenceApiStyle::OpenAi => {
                    let (payload, tool_aliases) =
                        self.build_openai_payload_with_aliases(&request)?;
                    let (status, headers, body) = self
                        .send_json(&self.openai_endpoint(), &payload, quota_remaining)
                        .await?;
                    (status, headers, body, false, tool_aliases)
                }
                InferenceApiStyle::Ollama => {
                    let payload = self.build_ollama_payload(&request)?;
                    let (status, headers, body) = self
                        .send_json(&self.ollama_endpoint(), &payload, quota_remaining)
                        .await?;
                    (status, headers, body, true, HashMap::new())
                }
                InferenceApiStyle::OpenAiOrOllama => {
                    let (payload, tool_aliases) =
                        self.build_openai_payload_with_aliases(&request)?;
                    let (status, headers, body) = self
                        .send_json(&self.openai_endpoint(), &payload, quota_remaining)
                        .await?;
                    if matches!(
                        status,
                        StatusCode::NOT_FOUND | StatusCode::METHOD_NOT_ALLOWED
                    ) {
                        let ollama_payload = self.build_ollama_payload(&request)?;
                        let (status, headers, body) = self
                            .send_json(&self.ollama_endpoint(), &ollama_payload, quota_remaining)
                            .await?;
                        (status, headers, body, true, HashMap::new())
                    } else {
                        (status, headers, body, false, tool_aliases)
                    }
                }
            };

            if status == StatusCode::TOO_MANY_REQUESTS {
                tracing::Span::current().record("inference.error_kind", "rate_limited");
                warn!(
                    inference.profile = %self.profile_name,
                    inference.status = status.as_u16(),
                    "Inference endpoint returned HTTP 429 Too Many Requests"
                );
                return Err(self.handle_rate_limit(status, &headers, &body));
            }
            if !status.is_success() {
                let preview: String = body.chars().take(240).collect();
                let parsed_error = serde_json::from_str::<Value>(&body)
                    .ok()
                    .and_then(|v| v.get("error").cloned());
                let err_type = parsed_error
                    .as_ref()
                    .and_then(|e| e.get("type"))
                    .and_then(Value::as_str)
                    .unwrap_or("http_status_error")
                    .to_owned();
                let err_param = parsed_error
                    .as_ref()
                    .and_then(|e| e.get("param"))
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                let err_message = parsed_error
                    .as_ref()
                    .and_then(|e| e.get("message"))
                    .and_then(Value::as_str)
                    .unwrap_or(preview.as_str())
                    .to_owned();
                let current_span = tracing::Span::current();
                current_span.record("otel.status_code", "ERROR");
                current_span.record("inference.error_kind", "http_status_error");
                current_span.record("error.type", err_type.as_str());
                current_span.record("error.message", err_message.as_str());
                error!(
                    inference.profile = %self.profile_name,
                    inference.kind = self.profile.kind.as_str(),
                    inference.model = %model,
                    inference.status = status.as_u16(),
                    error.type = %err_type,
                    error.param = err_param.as_deref().unwrap_or(""),
                    error.message = %err_message,
                    response.preview = %preview,
                    "Inference endpoint returned non-success HTTP status"
                );
                bail!(
                    "Inference profile '{}' returned HTTP {} ({}{}): {}",
                    self.profile_name,
                    status.as_u16(),
                    err_type,
                    err_param
                        .as_deref()
                        .map(|p| format!(", param={p}"))
                        .unwrap_or_default(),
                    err_message
                );
            }
            if used_ollama {
                self.parse_ollama_response(&body)
            } else {
                self.parse_openai_response(&body, &tool_aliases)
            }
        }
        .instrument(span)
        .await
    }
}

fn default_request_timeout_secs() -> u64 {
    120
}

fn default_supports_tools() -> bool {
    true
}

#[cfg(test)]
mod tests {
    use std::{path::Path, time::Duration};

    use async_openai::types::chat::{
        ChatCompletionMessageToolCalls, ChatCompletionRequestMessage,
        ChatCompletionRequestSystemMessageArgs, ChatCompletionRequestUserMessageArgs,
        ChatCompletionTool, ChatCompletionTools, CreateChatCompletionRequest,
        CreateChatCompletionRequestArgs, FunctionObject,
    };
    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
    use serde_json::{Value, json};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
    };
    use tracing_subscriber::layer::SubscriberExt;

    use super::{
        APPLE_INTELLIGENCE_FIXED_MODEL_ID, DailyQuotaGuard, InferenceApiStyle, InferenceConfig,
        InferenceCooldownDecision, InferenceProfile, InferenceProfileKind, ProfiledInferenceClient,
        RateLimitCooldownError, classify_cooldown, parse_retry_after_ms, parse_toon_tool_calls,
    };
    use crate::agent::ChatCompletionClient;

    fn repository_inference_ron() -> String {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .join("config/inference.ron");
        std::fs::read_to_string(path).expect("config/inference.ron must exist")
    }

    fn base_profile(kind: InferenceProfileKind, model: Option<&str>) -> InferenceProfile {
        InferenceProfile {
            kind,
            base_url: "http://127.0.0.1:11434/v1".to_owned(),
            api_style: InferenceApiStyle::OpenAi,
            model: model.map(str::to_owned),
            auth_env: None,
            request_timeout_secs: 10,
            supports_tools: true,
            retry_after_header: false,
            daily_quota_guard: None,
            context_window_tokens: None,
        }
    }

    fn sample_request_with_tool() -> async_openai::types::chat::CreateChatCompletionRequest {
        let sys: ChatCompletionRequestMessage = ChatCompletionRequestSystemMessageArgs::default()
            .content("Trusted immutable system identity.")
            .build()
            .unwrap()
            .into();
        let user: ChatCompletionRequestMessage = ChatCompletionRequestUserMessageArgs::default()
            .content("List files")
            .build()
            .unwrap()
            .into();
        let tool = ChatCompletionTools::Function(ChatCompletionTool {
            function: FunctionObject {
                name: "read_file".to_owned(),
                description: Some("Read a file".to_owned()),
                parameters: None,
                strict: None,
            },
        });
        CreateChatCompletionRequestArgs::default()
            .model("ignored-override")
            .messages(vec![sys, user])
            .tools(vec![tool])
            .build()
            .unwrap()
    }

    async fn read_http_request(stream: &mut TcpStream) -> (String, String) {
        let mut buf = Vec::new();
        let mut chunk = [0u8; 4096];
        let header_end = loop {
            let read = stream.read(&mut chunk).await.unwrap();
            assert!(read > 0);
            buf.extend_from_slice(&chunk[..read]);
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos;
            }
        };
        let head = String::from_utf8_lossy(&buf[..header_end]).into_owned();
        let content_length = head
            .lines()
            .find_map(|line| {
                let (k, v) = line.split_once(':')?;
                k.eq_ignore_ascii_case("content-length")
                    .then(|| v.trim().parse::<usize>().ok())
                    .flatten()
            })
            .unwrap_or(0);
        let body_start = header_end + 4;
        while buf.len() < body_start + content_length {
            let read = stream.read(&mut chunk).await.unwrap();
            assert!(read > 0);
            buf.extend_from_slice(&chunk[..read]);
        }
        let body =
            String::from_utf8_lossy(&buf[body_start..body_start + content_length]).into_owned();
        (head, body)
    }

    #[test]
    fn parses_repository_inference_ron_and_switches_active_profile() {
        let raw = repository_inference_ron();
        let initial = InferenceConfig::parse_ron(&raw).unwrap();
        let active_key = initial.active_profile.clone();

        let gpu_raw = raw.replace(
            &format!("active_profile: \"{active_key}\""),
            "active_profile: \"local_gpu\"",
        );
        let gpu = InferenceConfig::parse_ron(&gpu_raw).unwrap();
        assert_eq!(gpu.active_profile, "local_gpu");
        assert_eq!(
            gpu.active().unwrap().1.kind,
            InferenceProfileKind::OpenAiCompatible
        );

        let apple_server_raw = raw.replace(
            &format!("active_profile: \"{active_key}\""),
            "active_profile: \"iOS_local_llm_server\"",
        );
        let apple_server = InferenceConfig::parse_ron(&apple_server_raw).unwrap();
        let (name, profile) = apple_server.active().unwrap();
        assert_eq!(name, "iOS_local_llm_server");
        assert_eq!(profile.kind, InferenceProfileKind::AppleLocalLlmServer);
        assert_eq!(profile.base_url, "http://10.15.186.101:8080/v1");
        assert_eq!(profile.api_style, InferenceApiStyle::OpenAiOrOllama);
        assert_eq!(profile.resolved_model(), "permissive");
        assert!(!profile.supports_tools);
        assert!(profile.retry_after_header);
        assert_eq!(profile.context_window_tokens, Some(8192));
        assert!(profile.auth_env.is_none());

        let ai_local_raw = raw.replace(
            &format!("active_profile: \"{active_key}\""),
            "active_profile: \"iOS_ai_local\"",
        );
        let ai_local = InferenceConfig::parse_ron(&ai_local_raw).unwrap();
        let (name, profile) = ai_local.active().unwrap();
        assert_eq!(name, "iOS_ai_local");
        assert_eq!(profile.kind, InferenceProfileKind::AppleAiLocal);
        assert_eq!(profile.api_style, InferenceApiStyle::OpenAi);
        assert!(profile.supports_tools);
        assert_eq!(profile.resolved_model(), "lfm2.5-1.2b-instruct-4bit");
    }

    #[test]
    fn validates_model_option_strictly_per_profile_kind() {
        assert!(
            base_profile(InferenceProfileKind::OpenAiCompatible, None)
                .validate("gpu")
                .is_err()
        );
        assert!(
            base_profile(InferenceProfileKind::OpenAiCompatible, Some("   "))
                .validate("gpu")
                .is_err()
        );
        assert!(
            base_profile(InferenceProfileKind::OpenAiCompatible, Some("gemma4\0:e4b"))
                .validate("gpu")
                .is_err()
        );
        assert!(
            base_profile(InferenceProfileKind::OpenAiCompatible, Some("gemma4:e4b"))
                .validate("gpu")
                .is_ok()
        );

        assert!(
            base_profile(InferenceProfileKind::AppleAiLocal, None)
                .validate("ai_local")
                .is_err()
        );
        assert!(
            base_profile(InferenceProfileKind::AppleAiLocal, Some(""))
                .validate("ai_local")
                .is_err()
        );
        assert!(
            base_profile(
                InferenceProfileKind::AppleAiLocal,
                Some("deadbydawn101/gemma-4-E2B-Heretic-Uncensored-mlx-4bit"),
            )
            .validate("ai_local")
            .is_ok()
        );

        let server = base_profile(InferenceProfileKind::AppleLocalLlmServer, None);
        assert!(server.validate("apple_server").is_ok());
        assert_eq!(server.resolved_model(), APPLE_INTELLIGENCE_FIXED_MODEL_ID);
        assert!(
            base_profile(InferenceProfileKind::AppleLocalLlmServer, Some(""))
                .validate("apple_server")
                .is_err()
        );
    }

    #[test]
    fn missing_auth_env_fails_closed() {
        let mut profile = base_profile(InferenceProfileKind::AppleLocalLlmServer, None);
        profile.auth_env = Some("MISSING_INFERENCE_TOKEN".to_owned());
        assert!(profile.resolve_auth_token_with(|_| None).is_err());
        assert!(
            profile
                .resolve_auth_token_with(|_| Some("   ".to_owned()))
                .is_err()
        );
        assert_eq!(
            profile
                .resolve_auth_token_with(|_| Some("secret-token".to_owned()))
                .unwrap()
                .as_deref(),
            Some("secret-token")
        );
    }

    #[test]
    fn retry_after_parser_is_bounded() {
        assert_eq!(parse_retry_after_ms(Some("2"), 60_000), 2_000);
        assert_eq!(parse_retry_after_ms(Some("99999"), 60_000), 60_000);
        assert_eq!(parse_retry_after_ms(Some("0"), 60_000), 1_000);
        assert_eq!(parse_retry_after_ms(Some("invalid"), 60_000), 1_000);
        assert_eq!(parse_retry_after_ms(None, 500), 500);
    }

    #[test]
    fn daily_quota_guard_tracks_and_decrements_without_failing() {
        let guard = DailyQuotaGuard::new("apple_local_llm_server", 3);
        assert_eq!(guard.record_request(), 2);
        assert_eq!(guard.record_request(), 1);
        assert_eq!(guard.record_request(), 0);
        assert_eq!(guard.record_request(), 0);
    }

    #[test]
    fn toon_tool_call_parser_extracts_valid_calls_and_ignores_plain_text() {
        assert!(parse_toon_tool_calls("Hello, world!").is_empty());
        let text = "Let me check.\ntool_call[1]{id,name,arguments}:\n\"call-9\",\"read_file\",\"{\\\"path\\\":\\\"a.rs\\\"}\"";
        let calls = parse_toon_tool_calls(text);
        assert_eq!(calls.len(), 1);
        let async_openai::types::chat::ChatCompletionMessageToolCalls::Function(call) = &calls[0]
        else {
            panic!("expected function tool call");
        };
        assert_eq!(call.id, "call-9");
        assert_eq!(call.function.name, "read_file");
        assert_eq!(call.function.arguments, r#"{"path":"a.rs"}"#);
    }

    #[tokio::test]
    async fn otel_retry_after_429_yields_without_burning_attempts() {
        let _lock = crate::test_telemetry::lock_test_subscriber();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let (head, _body) = read_http_request(&mut stream).await;
            assert!(
                head.to_ascii_lowercase()
                    .contains("authorization: bearer test-key")
            );
            let body = r#"{"error":"rate_limited"}"#;
            let response = format!(
                "HTTP/1.1 429 Too Many Requests\r\nRetry-After: 2\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
        });

        let profile = InferenceProfile {
            kind: InferenceProfileKind::AppleLocalLlmServer,
            base_url: format!("http://{addr}/v1"),
            api_style: InferenceApiStyle::OpenAi,
            model: None,
            auth_env: Some("TEST_TOKEN".to_owned()),
            request_timeout_secs: 5,
            supports_tools: false,
            retry_after_header: true,
            daily_quota_guard: Some(10),
            context_window_tokens: None,
        };
        let client = ProfiledInferenceClient::from_profile_with_token(
            "apple_local_llm_server",
            profile,
            Some("test-key".to_owned()),
        )
        .unwrap();

        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let tracer = provider.tracer("inference_test");
        let subscriber =
            tracing_subscriber::registry().with(tracing_opentelemetry::layer().with_tracer(tracer));
        let dispatch = tracing::Dispatch::new(subscriber);

        let err = {
            let _guard = tracing::dispatcher::set_default(&dispatch);
            client
                .complete(sample_request_with_tool())
                .await
                .unwrap_err()
        };
        server.await.unwrap();

        let rate_limit = RateLimitCooldownError::from_error(&err)
            .expect("HTTP 429 must produce RateLimitCooldownError");
        assert_eq!(rate_limit.status_code, 429);
        assert_eq!(rate_limit.retry_after, Duration::from_secs(2));
        assert_eq!(
            classify_cooldown(&err),
            InferenceCooldownDecision::Yield {
                retry_after: Duration::from_secs(2)
            }
        );

        let _ = provider.force_flush();
        let spans = exporter.get_finished_spans().unwrap();
        let req_span = spans
            .iter()
            .find(|s| s.name == "inference.request")
            .expect("inference.request span must be exported");
        let attr = |key: &str| {
            req_span
                .attributes
                .iter()
                .find(|kv| kv.key.as_str() == key)
                .map(|kv| kv.value.as_str().into_owned())
        };
        assert_eq!(
            attr("inference.profile").as_deref(),
            Some("apple_local_llm_server")
        );
        assert_eq!(
            attr("inference.kind").as_deref(),
            Some("apple_local_llm_server")
        );
        assert_eq!(
            attr("inference.model").as_deref(),
            Some(APPLE_INTELLIGENCE_FIXED_MODEL_ID)
        );
        assert_eq!(attr("inference.status").as_deref(), Some("429"));
        assert_eq!(attr("inference.retry_after_ms").as_deref(), Some("2000"));
        assert_eq!(attr("inference.quota_remaining").as_deref(), Some("9"));
    }

    #[tokio::test]
    async fn otel_supports_tools_false_strips_tools_and_parses_toon_fallback() {
        let _lock = crate::test_telemetry::lock_test_subscriber();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let (_head, body) = read_http_request(&mut stream).await;
            let sent: Value = serde_json::from_str(&body).unwrap();
            assert!(sent.get("tools").is_none(), "tools must be stripped");
            assert_eq!(sent["model"], APPLE_INTELLIGENCE_FIXED_MODEL_ID);
            // Trusted system identity at index 0 must remain untouched.
            assert_eq!(
                sent["messages"][0]["content"],
                "Trusted immutable system identity."
            );
            let reply = json!({
                "id": "apple-1",
                "object": "chat.completion",
                "created": 1,
                "model": APPLE_INTELLIGENCE_FIXED_MODEL_ID,
                "choices": [{
                    "index": 0,
                    "message": {
                        "role": "assistant",
                        "content": "tool_call[1]{id,name,arguments}:\n\"call-1\",\"read_file\",\"{\\\"path\\\":\\\"README.md\\\"}\""
                    },
                    "finish_reason": "stop"
                }]
            })
            .to_string();
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
                reply.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
        });

        let profile = InferenceProfile {
            kind: InferenceProfileKind::AppleLocalLlmServer,
            base_url: format!("http://{addr}/v1"),
            api_style: InferenceApiStyle::OpenAi,
            model: None,
            auth_env: None,
            request_timeout_secs: 5,
            supports_tools: false,
            retry_after_header: true,
            daily_quota_guard: Some(50),
            context_window_tokens: None,
        };
        let client =
            ProfiledInferenceClient::from_profile("apple_local_llm_server", profile).unwrap();

        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let tracer = provider.tracer("inference_test");
        let subscriber =
            tracing_subscriber::registry().with(tracing_opentelemetry::layer().with_tracer(tracer));
        let dispatch = tracing::Dispatch::new(subscriber);

        let response = {
            let _guard = tracing::dispatcher::set_default(&dispatch);
            client.complete(sample_request_with_tool()).await.unwrap()
        };
        server.await.unwrap();

        let tool_calls = response.choices[0]
            .message
            .tool_calls
            .as_ref()
            .expect("TOON fallback must produce synthetic tool calls");
        assert_eq!(tool_calls.len(), 1);

        let _ = provider.force_flush();
        let spans = exporter.get_finished_spans().unwrap();
        assert!(spans.iter().any(|s| s.name == "inference.request"));
    }

    #[tokio::test]
    async fn openai_or_ollama_falls_back_to_api_chat_on_404() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut s1, _) = listener.accept().await.unwrap();
            let (h1, _) = read_http_request(&mut s1).await;
            assert!(h1.starts_with("POST /v1/chat/completions "));
            s1.write_all(
                b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            )
            .await
            .unwrap();

            let (mut s2, _) = listener.accept().await.unwrap();
            let (h2, body2) = read_http_request(&mut s2).await;
            assert!(h2.starts_with("POST /api/chat "));
            let parsed: Value = serde_json::from_str(&body2).unwrap();
            assert_eq!(parsed["model"], APPLE_INTELLIGENCE_FIXED_MODEL_ID);
            let reply = r#"{"message":{"role":"assistant","content":"ok from ollama"}}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
                reply.len()
            );
            s2.write_all(resp.as_bytes()).await.unwrap();
        });

        let profile = InferenceProfile {
            kind: InferenceProfileKind::AppleLocalLlmServer,
            base_url: format!("http://{addr}/v1"),
            api_style: InferenceApiStyle::OpenAiOrOllama,
            model: None,
            auth_env: None,
            request_timeout_secs: 5,
            supports_tools: false,
            retry_after_header: true,
            daily_quota_guard: None,
            context_window_tokens: None,
        };
        let client =
            ProfiledInferenceClient::from_profile("apple_local_llm_server", profile).unwrap();
        let response = client.complete(sample_request_with_tool()).await.unwrap();
        server.await.unwrap();
        assert_eq!(
            response.choices[0].message.content.as_deref(),
            Some("ok from ollama")
        );
    }

    #[test]
    fn normalizes_openai_tool_names_to_64_chars_deterministically() {
        assert!(super::normalize_openai_tool_name("   ").is_err());

        let sanitized = super::normalize_openai_tool_name("mcp.server/tool:v1").unwrap();
        assert_eq!(sanitized, "mcp_server_tool_v1");

        let long_mcp = format!(
            "mcp__very_long_plugin_name__very_long_server_name__{}",
            "tool_segment_".repeat(4)
        );
        assert!(long_mcp.len() > super::MAX_OPENAI_TOOL_NAME_BYTES);
        let shortened_a = super::normalize_openai_tool_name(&long_mcp).unwrap();
        let shortened_b = super::normalize_openai_tool_name(&long_mcp).unwrap();
        assert_eq!(shortened_a, shortened_b);
        assert_eq!(shortened_a.len(), super::MAX_OPENAI_TOOL_NAME_BYTES);
        assert!(
            shortened_a
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        );
    }

    #[test]
    fn enforces_stop_sequence_cap_and_strips_legacy_fields() {
        let profile = base_profile(
            InferenceProfileKind::AppleAiLocal,
            Some("gemma-4-e2b-it-4bit"),
        );
        let client = ProfiledInferenceClient::from_profile("iOS_ai_local", profile).unwrap();

        #[allow(deprecated)]
        let valid_req = CreateChatCompletionRequestArgs::default()
            .model("ignored")
            .messages(vec![
                ChatCompletionRequestUserMessageArgs::default()
                    .content("hi")
                    .build()
                    .unwrap()
                    .into(),
            ])
            .stop(vec![
                "a".to_owned(),
                "b".to_owned(),
                "c".to_owned(),
                "d".to_owned(),
            ])
            .build()
            .unwrap();
        let payload = client.build_openai_payload(&valid_req).unwrap();
        assert!(payload.get("functions").is_none());
        assert!(payload.get("function_call").is_none());
        assert_eq!(payload["stop"].as_array().unwrap().len(), 4);

        let too_many_stops = CreateChatCompletionRequestArgs::default()
            .model("ignored")
            .messages(vec![
                ChatCompletionRequestUserMessageArgs::default()
                    .content("hi")
                    .build()
                    .unwrap()
                    .into(),
            ])
            .stop(vec![
                "1".to_owned(),
                "2".to_owned(),
                "3".to_owned(),
                "4".to_owned(),
                "5".to_owned(),
            ])
            .build()
            .unwrap();
        let err = client.build_openai_payload(&too_many_stops).unwrap_err();
        assert!(err.to_string().contains("at most 4"));
    }

    #[test]
    fn apple_foundation_model_rejects_images_and_non_user_final_turn_and_strips_tools() {
        let profile = base_profile(
            InferenceProfileKind::AppleAiLocal,
            Some(super::APPLE_FOUNDATION_MODEL_ID),
        );
        let client = ProfiledInferenceClient::from_profile("iOS_ai_local", profile).unwrap();

        // Strips tools on plain-text user turn.
        let mut tool_req = sample_request_with_tool();
        tool_req.messages = vec![
            ChatCompletionRequestSystemMessageArgs::default()
                .content("sys")
                .build()
                .unwrap()
                .into(),
            ChatCompletionRequestUserMessageArgs::default()
                .content("hello")
                .build()
                .unwrap()
                .into(),
        ];
        let payload = client.build_openai_payload(&tool_req).unwrap();
        assert!(payload.get("tools").is_none());
        assert!(payload.get("tool_choice").is_none());

        // Rejects non-user final non-system turn.
        let non_user_req: CreateChatCompletionRequest = serde_json::from_value(json!({
            "model": super::APPLE_FOUNDATION_MODEL_ID,
            "messages": [
                {"role": "system", "content": "sys"},
                {"role": "user", "content": "hello"},
                {"role": "assistant", "content": "hi there"}
            ]
        }))
        .unwrap();
        let err = client.build_openai_payload(&non_user_req).unwrap_err();
        assert!(err.to_string().contains("'user' turn"));

        // Rejects image inputs.
        let image_req: CreateChatCompletionRequest = serde_json::from_value(json!({
            "model": super::APPLE_FOUNDATION_MODEL_ID,
            "messages": [
                {
                    "role": "user",
                    "content": [
                        {"type": "text", "text": "describe"},
                        {"type": "image_url", "image_url": {"url": "https://example.com/a.png"}}
                    ]
                }
            ]
        }))
        .unwrap();
        let err = client.build_openai_payload(&image_req).unwrap_err();
        assert!(err.to_string().contains("image"));

        // Rejects tool-call history (role: "tool" and assistant tool_calls).
        let tool_history_req: CreateChatCompletionRequest = serde_json::from_value(json!({
            "model": super::APPLE_FOUNDATION_MODEL_ID,
            "messages": [
                {"role": "user", "content": "add 1 and 2"},
                {
                    "role": "assistant",
                    "content": null,
                    "tool_calls": [{
                        "id": "call_1",
                        "type": "function",
                        "function": {"name": "add", "arguments": "{}"}
                    }]
                },
                {"role": "tool", "tool_call_id": "call_1", "content": "3"},
                {"role": "user", "content": "thanks"}
            ]
        }))
        .unwrap();
        let err = client.build_openai_payload(&tool_history_req).unwrap_err();
        assert!(
            err.to_string().contains("tool-call history")
                || err
                    .to_string()
                    .contains("plain-text system, user, and assistant")
        );
    }

    #[tokio::test]
    async fn otel_ai_local_whitelists_chat_fields_and_parses_openai_error_envelope() {
        let profile = base_profile(
            InferenceProfileKind::AppleAiLocal,
            Some("lfm2.5-1.2b-instruct-4bit"),
        );
        let client = ProfiledInferenceClient::from_profile("iOS_ai_local", profile).unwrap();

        let req_with_extra: CreateChatCompletionRequest = serde_json::from_value(json!({
            "model": "ignored",
            "messages": [{"role": "user", "content": "ping"}],
            "max_tokens": 16,
            "seed": 42,
            "user": "tester"
        }))
        .unwrap();
        let payload = client.build_openai_payload(&req_with_extra).unwrap();
        assert!(payload.get("seed").is_none());
        assert!(payload.get("user").is_none());
        assert_eq!(payload["max_tokens"], 16);

        // Verify HTTP 400 OpenAI error envelope is parsed and recorded on OTel span.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let (_head, _body) = read_http_request(&mut stream).await;
            let reply = json!({
                "error": {
                    "message": "Unknown custom model 'custom/missing'.",
                    "type": "invalid_request_error",
                    "param": "model",
                    "code": "invalid_request_error"
                }
            })
            .to_string();
            let resp = format!(
                "HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
                reply.len()
            );
            stream.write_all(resp.as_bytes()).await.unwrap();
        });

        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let tracer = provider.tracer("inference_error_envelope_otel_test");
        let subscriber =
            tracing_subscriber::registry().with(tracing_opentelemetry::layer().with_tracer(tracer));
        let dispatch = tracing::Dispatch::new(subscriber);

        let err_profile = InferenceProfile {
            kind: InferenceProfileKind::AppleAiLocal,
            base_url: format!("http://{addr}/v1"),
            api_style: InferenceApiStyle::OpenAi,
            model: Some("custom/missing".to_owned()),
            auth_env: None,
            request_timeout_secs: 5,
            supports_tools: true,
            retry_after_header: false,
            daily_quota_guard: None,
            context_window_tokens: None,
        };
        let err_client =
            ProfiledInferenceClient::from_profile("iOS_ai_local", err_profile).unwrap();
        let err = {
            let _guard = tracing::dispatcher::set_default(&dispatch);
            err_client.complete(req_with_extra).await.unwrap_err()
        };
        server.await.unwrap();

        let msg = err.to_string();
        assert!(msg.contains("invalid_request_error"));
        assert!(msg.contains("param=model"));
        assert!(msg.contains("Unknown custom model"));

        let _ = provider.force_flush();
        let spans = exporter.get_finished_spans().unwrap();
        assert!(spans.iter().any(|s| {
            s.name == "inference.request"
                && s.attributes.iter().any(|kv| {
                    kv.key.as_str() == "error.type"
                        && kv.value.as_str().as_ref() == "invalid_request_error"
                })
        }));
    }

    #[tokio::test]
    async fn otel_connect_refused_classifies_as_endpoint_unreachable_and_logs_cached_tokens() {
        // First verify cached_tokens OTel attribute recording and tool-name alias restoration.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let long_tool_name = format!(
            "mcp__plugin_alpha__server_beta__{}",
            "very_long_tool_name_".repeat(3)
        );
        let expected_short = super::normalize_openai_tool_name(&long_tool_name).unwrap();
        let expected_short_server = expected_short.clone();

        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let (_head, body) = read_http_request(&mut stream).await;
            let parsed: Value = serde_json::from_str(&body).unwrap();
            assert_eq!(
                parsed["tools"][0]["function"]["name"],
                expected_short_server
            );

            let reply = json!({
                "id": "chatcmpl-cached",
                "object": "chat.completion",
                "created": 0,
                "model": "gemma-4-e2b-it-4bit",
                "usage": {
                    "prompt_tokens": 120,
                    "completion_tokens": 12,
                    "total_tokens": 132,
                    "prompt_tokens_details": {
                        "cached_tokens": 96
                    }
                },
                "choices": [{
                    "index": 0,
                    "message": {
                        "role": "assistant",
                        "content": null,
                        "tool_calls": [{
                            "id": "call_1",
                            "type": "function",
                            "function": {
                                "name": expected_short_server,
                                "arguments": "{\"path\":\"README.md\"}"
                            }
                        }]
                    },
                    "finish_reason": "tool_calls"
                }]
            })
            .to_string();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
                reply.len()
            );
            stream.write_all(resp.as_bytes()).await.unwrap();
        });

        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let tracer = provider.tracer("inference_otel_test");
        let subscriber =
            tracing_subscriber::registry().with(tracing_opentelemetry::layer().with_tracer(tracer));
        let dispatch = tracing::Dispatch::new(subscriber);

        let profile = InferenceProfile {
            kind: InferenceProfileKind::AppleAiLocal,
            base_url: format!("http://{addr}/v1"),
            api_style: InferenceApiStyle::OpenAi,
            model: Some("gemma-4-e2b-it-4bit".to_owned()),
            auth_env: None,
            request_timeout_secs: 5,
            supports_tools: true,
            retry_after_header: false,
            daily_quota_guard: None,
            context_window_tokens: None,
        };
        let client = ProfiledInferenceClient::from_profile("iOS_ai_local", profile).unwrap();
        let req = CreateChatCompletionRequestArgs::default()
            .model("ignored")
            .messages(vec![
                ChatCompletionRequestUserMessageArgs::default()
                    .content("run tool")
                    .build()
                    .unwrap()
                    .into(),
            ])
            .tools(vec![ChatCompletionTools::Function(ChatCompletionTool {
                function: FunctionObject {
                    name: long_tool_name.clone(),
                    description: Some("long mcp tool".to_owned()),
                    parameters: Some(json!({"type": "object"})),
                    strict: None,
                },
            })])
            .build()
            .unwrap();

        let response = {
            let _guard = tracing::dispatcher::set_default(&dispatch);
            client.complete(req).await.unwrap()
        };
        server.await.unwrap();

        let calls = response.choices[0].message.tool_calls.as_ref().unwrap();
        match &calls[0] {
            ChatCompletionMessageToolCalls::Function(call) => {
                assert_eq!(call.function.name, long_tool_name);
            }
            other => panic!("unexpected tool call variant: {other:?}"),
        }

        // Now verify Connect / Connection refused classifies as EndpointUnreachableError.
        let closed_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let closed_addr = closed_listener.local_addr().unwrap();
        drop(closed_listener);

        let unreachable_profile = InferenceProfile {
            kind: InferenceProfileKind::AppleAiLocal,
            base_url: format!("http://{closed_addr}/v1"),
            api_style: InferenceApiStyle::OpenAi,
            model: Some("gemma-4-e2b-it-4bit".to_owned()),
            auth_env: None,
            request_timeout_secs: 5,
            supports_tools: true,
            retry_after_header: false,
            daily_quota_guard: None,
            context_window_tokens: None,
        };
        let unreachable_client =
            ProfiledInferenceClient::from_profile("iOS_ai_local", unreachable_profile).unwrap();
        let err = {
            let _guard = tracing::dispatcher::set_default(&dispatch);
            unreachable_client
                .complete(sample_request_with_tool())
                .await
                .unwrap_err()
        };
        assert!(super::is_endpoint_unreachable(&err));

        let _ = provider.force_flush();
        let spans = exporter.get_finished_spans().unwrap();
        let has_cached = spans.iter().any(|s| {
            s.name == "inference.request"
                && s.attributes
                    .iter()
                    .any(|kv| kv.key.as_str() == "inference.cached_tokens")
        });
        assert!(
            has_cached,
            "expected inference.cached_tokens attribute on span"
        );
        let has_unreachable = spans.iter().any(|s| {
            s.name == "inference.request"
                && s.attributes.iter().any(|kv| {
                    kv.key.as_str() == "error.kind"
                        && kv.value.as_str().as_ref() == "endpoint_unreachable"
                })
        });
        assert!(
            has_unreachable,
            "expected error.kind = endpoint_unreachable attribute on span"
        );
    }

    #[test]
    fn validates_context_window_tokens_and_constructs_v1_chat_completions_url() {
        let mut invalid = base_profile(InferenceProfileKind::AppleLocalLlmServer, None);
        invalid.context_window_tokens = Some(0);
        assert!(invalid.validate("iOS_local_llm_server").is_err());

        let mut valid = base_profile(InferenceProfileKind::AppleLocalLlmServer, Some("base"));
        valid.base_url = "http://10.15.186.101:8080/v1/".to_owned();
        valid.context_window_tokens = Some(8192);
        assert!(valid.validate("iOS_local_llm_server").is_ok());

        let client = ProfiledInferenceClient::from_profile("iOS_local_llm_server", valid).unwrap();
        assert_eq!(
            client.openai_endpoint(),
            "http://10.15.186.101:8080/v1/chat/completions"
        );
        assert_eq!(
            client.ollama_endpoint(),
            "http://10.15.186.101:8080/api/chat"
        );
    }

    #[test]
    fn clamps_max_tokens_and_compacts_turns_within_context_window_tokens() {
        let mut profile = base_profile(
            InferenceProfileKind::AppleLocalLlmServer,
            Some("permissive"),
        );
        profile.context_window_tokens = Some(512);
        let client =
            ProfiledInferenceClient::from_profile("iOS_local_llm_server", profile).unwrap();

        let big_middle = "x".repeat(1600);
        let req: CreateChatCompletionRequest = serde_json::from_value(json!({
            "model": "permissive",
            "max_tokens": 2000,
            "messages": [
                {"role": "system", "content": "You are helpful."},
                {"role": "user", "content": big_middle},
                {"role": "assistant", "content": big_middle},
                {"role": "user", "content": "final question"}
            ]
        }))
        .unwrap();

        let payload = client.build_openai_payload(&req).unwrap();
        let clamped_max = payload["max_tokens"].as_u64().unwrap() as usize;
        assert!(clamped_max < 512);
        let msgs = payload["messages"].as_array().unwrap();
        assert!(msgs.len() <= 3);
        assert_eq!(msgs[0]["role"], "system");
        assert_eq!(msgs.last().unwrap()["content"], "final question");
        if msgs.len() == 3 {
            assert!(
                msgs[1]["content"]
                    .as_str()
                    .unwrap()
                    .contains("compacted_context")
            );
        }
    }

    #[tokio::test]
    async fn otel_local_llm_server_records_context_window_tokens_and_url() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let (head, body) = read_http_request(&mut stream).await;
            assert!(head.starts_with("POST /v1/chat/completions "));
            let parsed: Value = serde_json::from_str(&body).unwrap();
            assert_eq!(parsed["model"], "permissive");
            assert!(parsed["tools"].is_array());
            let reply = json!({
                "id": "chatcmpl-local-llm",
                "object": "chat.completion",
                "created": 0,
                "model": "permissive",
                "choices": [{
                    "index": 0,
                    "message": {
                        "role": "assistant",
                        "content": "hello from local llm server"
                    },
                    "finish_reason": "stop"
                }]
            })
            .to_string();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
                reply.len()
            );
            stream.write_all(resp.as_bytes()).await.unwrap();
        });

        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let tracer = provider.tracer("local_llm_server_otel_test");
        let subscriber =
            tracing_subscriber::registry().with(tracing_opentelemetry::layer().with_tracer(tracer));
        let dispatch = tracing::Dispatch::new(subscriber);

        let profile = InferenceProfile {
            kind: InferenceProfileKind::AppleLocalLlmServer,
            base_url: format!("http://{addr}/v1"),
            api_style: InferenceApiStyle::OpenAiOrOllama,
            model: Some("permissive".to_owned()),
            auth_env: None,
            request_timeout_secs: 5,
            supports_tools: true,
            retry_after_header: true,
            daily_quota_guard: Some(500),
            context_window_tokens: Some(8192),
        };
        let client =
            ProfiledInferenceClient::from_profile("iOS_local_llm_server", profile).unwrap();

        let response = {
            let _guard = tracing::dispatcher::set_default(&dispatch);
            client.complete(sample_request_with_tool()).await.unwrap()
        };
        server.await.unwrap();
        assert_eq!(
            response.choices[0].message.content.as_deref(),
            Some("hello from local llm server")
        );

        let _ = provider.force_flush();
        let spans = exporter.get_finished_spans().unwrap();
        assert!(spans.iter().any(|s| {
            s.name == "inference.request"
                && s.attributes.iter().any(|kv| {
                    kv.key.as_str() == "inference.context_window_tokens"
                        && kv.value.as_str().as_ref() == "8192"
                })
                && s.attributes.iter().any(|kv| {
                    kv.key.as_str() == "inference.status" && kv.value.as_str().as_ref() == "200"
                })
                && s.attributes.iter().any(|kv| {
                    kv.key.as_str() == "url.full"
                        && kv.value.as_str().as_ref().ends_with("/v1/chat/completions")
                })
        }));
    }

    #[tokio::test]
    async fn otel_url_joining_and_auth_env_none_omits_authorization_header() {
        for (base_url, expected_chat, expected_models) in [
            (
                "http://10.15.186.101:8080",
                "http://10.15.186.101:8080/v1/chat/completions",
                "http://10.15.186.101:8080/v1/models",
            ),
            (
                "http://10.15.186.101:8080/v1/",
                "http://10.15.186.101:8080/v1/chat/completions",
                "http://10.15.186.101:8080/v1/models",
            ),
            (
                "http://10.15.186.101:8080/v1/chat/completions",
                "http://10.15.186.101:8080/v1/chat/completions",
                "http://10.15.186.101:8080/v1/models",
            ),
        ] {
            let mut profile = base_profile(InferenceProfileKind::AppleLocalLlmServer, Some("base"));
            profile.base_url = base_url.to_owned();
            let client =
                ProfiledInferenceClient::from_profile("iOS_local_llm_server", profile).unwrap();
            assert_eq!(client.openai_endpoint(), expected_chat);
            assert_eq!(client.models_endpoint(), expected_models);
        }

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            // 1) GET /v1/models
            let (mut s1, _) = listener.accept().await.unwrap();
            let (h1, _) = read_http_request(&mut s1).await;
            assert!(h1.starts_with("GET /v1/models "));
            assert!(
                !h1.to_ascii_lowercase().contains("authorization:"),
                "auth_env: None must omit Authorization header, got:\n{h1}"
            );
            let models_body = r#"{"object":"list","data":[{"id":"permissive","object":"model"}]}"#;
            let resp1 = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{models_body}",
                models_body.len()
            );
            s1.write_all(resp1.as_bytes()).await.unwrap();

            // 2) POST /v1/chat/completions
            let (mut s2, _) = listener.accept().await.unwrap();
            let (h2, _b2) = read_http_request(&mut s2).await;
            assert!(h2.starts_with("POST /v1/chat/completions "));
            assert!(
                !h2.to_ascii_lowercase().contains("authorization:"),
                "auth_env: None must omit Authorization header, got:\n{h2}"
            );
            let chat_body = json!({
                "id": "chatcmpl-probe",
                "object": "chat.completion",
                "created": 0,
                "model": "permissive",
                "choices": [{
                    "index": 0,
                    "message": {"role": "assistant", "content": "pong"},
                    "finish_reason": "stop"
                }]
            })
            .to_string();
            let resp2 = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{chat_body}",
                chat_body.len()
            );
            s2.write_all(resp2.as_bytes()).await.unwrap();
        });

        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let tracer = provider.tracer("url_and_auth_otel_test");
        let subscriber =
            tracing_subscriber::registry().with(tracing_opentelemetry::layer().with_tracer(tracer));
        let dispatch = tracing::Dispatch::new(subscriber);

        let profile = InferenceProfile {
            kind: InferenceProfileKind::AppleLocalLlmServer,
            base_url: format!("http://{addr}/v1"),
            api_style: InferenceApiStyle::OpenAi,
            model: Some("permissive".to_owned()),
            auth_env: None,
            request_timeout_secs: 5,
            supports_tools: true,
            retry_after_header: true,
            daily_quota_guard: None,
            context_window_tokens: Some(8192),
        };
        let client =
            ProfiledInferenceClient::from_profile("iOS_local_llm_server", profile).unwrap();

        let summary = {
            let _guard = tracing::dispatcher::set_default(&dispatch);
            client.probe_inference().await.unwrap()
        };
        server.await.unwrap();
        assert!(summary.contains("reply=pong"));

        let _ = provider.force_flush();
        let spans = exporter.get_finished_spans().unwrap();
        assert!(spans.iter().any(|s| {
            s.name == "inference.probe"
                && s.attributes.iter().any(|kv| {
                    kv.key.as_str() == "inference.auth_present"
                        && kv.value.as_str().as_ref() == "false"
                })
                && s.attributes
                    .iter()
                    .any(|kv| kv.key.as_str() == "inference.duration_ms")
        }));
    }
}
