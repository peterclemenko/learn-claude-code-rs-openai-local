#![recursion_limit = "256"]

//! Core library crate for `learn-claude-code-rs-openai-local`.
//!
//! Exposes agent runtime, configuration, TOON serialization, MCP routing,
//! worktree isolation, and ACP modules so both the binary entrypoint and
//! integration/property-based test suites can exercise production boundaries
//! directly.

pub mod acp;
pub mod agent;
pub mod background;
pub mod compactor;
mod context_window;
pub mod cron;
pub mod error_recovery;
pub mod eval;
pub mod graph;
pub mod hooks;
pub mod inference;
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
