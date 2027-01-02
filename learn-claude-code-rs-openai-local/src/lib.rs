#![recursion_limit = "256"]

//! Core library crate for `learn-claude-code-rs-openai-local`.
//!
//! Exposes agent runtime, configuration, TOON serialization, MCP routing,
//! worktree isolation, and ACP modules so both the binary entrypoint and
//! embedded/mobile host applications can drive the agent directly.

#[cfg(feature = "acp")]
pub mod acp;
#[cfg(not(feature = "acp"))]
pub(crate) mod acp {
    pub(crate) struct TraceHeaders {
        pub(crate) traceparent: Option<String>,
        pub(crate) tracestate: Option<String>,
    }

    pub(crate) fn current_trace_headers() -> Option<TraceHeaders> {
        None
    }

    pub(crate) fn current_session_cwd() -> Option<std::path::PathBuf> {
        None
    }
}

pub mod agent;
#[cfg(feature = "process-tools")]
pub mod background;
pub mod builder;
pub mod compactor;
mod context_window;
pub mod cron;
pub mod error_recovery;
pub mod eval;
pub mod events;
pub mod graph;
pub mod hooks;
pub mod inference;
#[cfg(feature = "mcp")]
pub mod mcp;
pub mod memory;
pub mod permission;
pub mod prompt;
pub mod skills;
pub mod subagent;
pub mod tasks;
pub mod teams;
pub mod telemetry;
#[cfg(test)]
mod test_telemetry;
pub mod tools;
pub mod types;

pub use agent::{Agent, AgentRun, ToolCallRecord};
pub use builder::AgentBuilder;
pub use compactor::CompactionConfig;
pub use events::{AgentEvent, AgentObserver, CallbackObserver, ChannelObserver, NoopObserver};
#[cfg(feature = "cli")]
pub use permission::CliPermissionHandler;
pub use permission::{
    AllowAllPermissionHandler, CallbackPermissionHandler, DenyAllPermissionHandler,
    PermissionDecision, PermissionHandler, PermissionRequest,
};
pub use prompt::PromptManager;
pub use tools::ToonTool;
pub use types::{AgentRonConfig, TodoItem, TodoState, TodoStatus};
