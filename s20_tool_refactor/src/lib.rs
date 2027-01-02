//! Core abstractions for typed TOON tools, risk tiers, and execution context.
//!
//! Provides [`ToolRisk`], [`ToolSource`], [`ToolOutcome`], [`ToolContext`],
//! [`ResourceMeter`], [`ToolSchemaField`], [`ToolDescriptor`], and
//! [`ToonToolInput`], along with the [`ToonToolInput`](derive@ToonToolInput)
//! derive macro re-exported from `s20_tool_refactor_macros`.

use std::{fmt, path::PathBuf};

use serde::{Deserialize, Serialize};

pub use s20_tool_refactor_macros::ToonToolInput;

/// Risk classification assigned to a tool for permission enforcement and telemetry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum ToolRisk {
    /// Read-only inspection tool.
    Read,
    /// State-mutating tool within bounded workspace resources.
    Write,
    /// High-risk execution tool (e.g. arbitrary subprocess execution).
    High,
}

impl ToolRisk {
    /// Returns the canonical lowercase risk label used in OTel spans and TOON payloads.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Write => "write",
            Self::High => "high",
        }
    }
}

impl fmt::Display for ToolRisk {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Source backend serving a routed tool call.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ToolSource {
    /// Built-in native Rust tool.
    Native,
    /// External `s19` MCP server tool.
    Mcp,
}

impl ToolSource {
    /// Returns the canonical lowercase source label for telemetry and TOON routing.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Native => "native",
            Self::Mcp => "mcp",
        }
    }
}

impl fmt::Display for ToolSource {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Terminal outcome of a routed tool invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ToolOutcome {
    /// Tool executed and returned a bounded TOON payload.
    Success,
    /// Tool call was denied by `PermissionManager` or a `PreToolUse` hook.
    Denied,
    /// Tool execution or validation failed with an error.
    Error,
}

impl ToolOutcome {
    /// Returns the canonical lowercase outcome label for OTel spans.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Denied => "denied",
            Self::Error => "error",
        }
    }
}

impl fmt::Display for ToolOutcome {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Compact prompt/context utilization snapshot supplied via [`ToolContext`].
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, Default)]
pub struct ResourceMeter {
    /// Prompt tokens consumed in the current turn, if known.
    pub prompt_tokens: Option<u32>,
    /// Active context window capacity in tokens, if known.
    pub context_window_tokens: Option<u64>,
}

impl ResourceMeter {
    /// Formats a compact, bounded resource meter string for TOON tool responses.
    #[must_use]
    pub fn compact_label(&self) -> String {
        match (self.prompt_tokens, self.context_window_tokens) {
            (Some(prompt), Some(capacity)) if capacity > 0 => {
                let pct = (f64::from(prompt) / capacity as f64) * 100.0;
                format!("{prompt}/{capacity} ({pct:.1}%)")
            }
            (Some(prompt), _) => format!("{prompt}/?"),
            (None, Some(capacity)) => format!("?/{capacity}"),
            (None, None) => "unavailable".to_owned(),
        }
    }
}

/// Unified execution context passed to routed tools, carrying `s17` worker lease
/// identity, `s18` worktree lane boundaries, active inference profile, trace ID,
/// and prompt/context usage.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ToolContext {
    /// Active agent team identifier (`s15`/`s17`).
    pub team_id: Option<String>,
    /// Active worker identifier (`s17`).
    pub worker_id: Option<String>,
    /// Leased durable task identifier (`s17`).
    pub task_id: Option<String>,
    /// Task lease attempt counter (`s17`/`s18`).
    pub attempt: Option<u32>,
    /// Task lease epoch fence (`s17`/`s18`).
    pub epoch: Option<u64>,
    /// Target `s18` worktree lane identifier.
    pub worktree_lane: Option<String>,
    /// Canonical or configured `s18` worktree lane root directory.
    pub worktree_lane_root: Option<PathBuf>,
    /// Optional sandboxed workspace root directory for file tools outside ACP mode.
    pub workspace_root: Option<PathBuf>,
    /// Active inference profile name (e.g. `"local_gpu"`, `"iOS_ai_local"`).
    pub inference_profile: Option<String>,
    /// Distributed trace identifier for cross-subsystem correlation.
    pub trace_id: Option<String>,
    /// Latest prompt/context utilization snapshot, when available.
    pub resource_meter: Option<ResourceMeter>,
}

impl ToolContext {
    /// Attaches the active team identifier.
    #[must_use]
    pub fn with_team_id(mut self, team_id: impl Into<String>) -> Self {
        self.team_id = Some(team_id.into());
        self
    }

    /// Attaches the active worker identifier.
    #[must_use]
    pub fn with_worker_id(mut self, worker_id: impl Into<String>) -> Self {
        self.worker_id = Some(worker_id.into());
        self
    }

    /// Attaches the active durable task identifier.
    #[must_use]
    pub fn with_task_id(mut self, task_id: impl Into<String>) -> Self {
        self.task_id = Some(task_id.into());
        self
    }

    /// Attaches the task lease attempt number.
    #[must_use]
    pub fn with_attempt(mut self, attempt: u32) -> Self {
        self.attempt = Some(attempt);
        self
    }

    /// Attaches the task lease epoch fence.
    #[must_use]
    pub fn with_epoch(mut self, epoch: u64) -> Self {
        self.epoch = Some(epoch);
        self
    }

    /// Attaches an `s18` worktree lane name.
    #[must_use]
    pub fn with_worktree_lane(mut self, lane: impl Into<String>) -> Self {
        self.worktree_lane = Some(lane.into());
        self
    }

    /// Attaches an `s18` worktree lane root directory to this context.
    #[must_use]
    pub fn with_worktree_lane_root(mut self, lane_root: impl Into<PathBuf>) -> Self {
        self.worktree_lane_root = Some(lane_root.into());
        self
    }

    /// Attaches a sandboxed workspace root directory for file tool containment.
    #[must_use]
    pub fn with_workspace_root(mut self, root: impl Into<PathBuf>) -> Self {
        self.workspace_root = Some(root.into());
        self
    }

    /// Attaches the active inference profile name to this context.
    #[must_use]
    pub fn with_inference_profile(mut self, profile: impl Into<String>) -> Self {
        self.inference_profile = Some(profile.into());
        self
    }

    /// Attaches an OpenTelemetry trace identifier.
    #[must_use]
    pub fn with_trace_id(mut self, trace_id: impl Into<String>) -> Self {
        self.trace_id = Some(trace_id.into());
        self
    }

    /// Attaches a prompt/context [`ResourceMeter`] to this context.
    #[must_use]
    pub fn with_resource_meter(mut self, meter: ResourceMeter) -> Self {
        self.resource_meter = Some(meter);
        self
    }

    /// Returns a compact resource meter string, or `"unavailable"` when absent.
    #[must_use]
    pub fn compact_resource_meter(&self) -> String {
        self.resource_meter
            .as_ref()
            .map_or_else(|| "unavailable".to_owned(), ResourceMeter::compact_label)
    }

    /// Returns the active inference profile label, or `"default"` when unset.
    #[must_use]
    pub fn inference_profile_label(&self) -> &str {
        self.inference_profile
            .as_deref()
            .filter(|profile| !profile.trim().is_empty())
            .unwrap_or("default")
    }

    /// Returns the active `worktree.lane` label, or `"none"` when unset.
    #[must_use]
    pub fn worktree_lane_label(&self) -> &str {
        self.worktree_lane
            .as_deref()
            .filter(|lane| !lane.trim().is_empty())
            .unwrap_or("none")
    }
}

/// Compile-time field schema metadata derived by [`ToonToolInput`](derive@ToonToolInput).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ToolSchemaField {
    /// Input field identifier.
    pub name: &'static str,
    /// Whether the field is required (non-`Option`).
    pub required: bool,
}

/// Static descriptor metadata for a typed TOON tool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ToolDescriptor {
    /// Registered tool name.
    pub name: &'static str,
    /// Assigned risk tier.
    pub risk: ToolRisk,
    /// TOON input signature.
    pub parameters_signature: &'static str,
    /// Ordered input field names.
    pub fields: &'static [&'static str],
    /// Schema metadata for each input field.
    pub schema_fields: &'static [ToolSchemaField],
}

/// Trait implemented by `#[derive(ToonToolInput)]` for typed tool payloads.
pub trait ToonToolInput {
    /// Returns the registered tool name.
    fn tool_name() -> &'static str;

    /// Returns the TOON parameters signature for this input struct.
    fn parameters_signature() -> &'static str;

    /// Returns the TOON signature (alias of [`ToonToolInput::parameters_signature`]).
    fn toon_signature() -> &'static str {
        Self::parameters_signature()
    }

    /// Returns the tool risk classification.
    fn risk() -> ToolRisk;

    /// Returns the ordered field names of this input struct.
    fn field_names() -> &'static [&'static str];

    /// Returns the compile-time schema metadata for each field.
    fn schema_fields() -> &'static [ToolSchemaField];

    /// Builds a [`ToolDescriptor`] from the derived metadata.
    #[must_use]
    fn descriptor() -> ToolDescriptor {
        ToolDescriptor {
            name: Self::tool_name(),
            risk: Self::risk(),
            parameters_signature: Self::parameters_signature(),
            fields: Self::field_names(),
            schema_fields: Self::schema_fields(),
        }
    }
}
