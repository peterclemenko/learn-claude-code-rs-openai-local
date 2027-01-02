//! Structured agent lifecycle and execution events for embedded host applications.
//!
//! Host applications (desktop GUIs, mobile apps, or backend services) can subscribe
//! to [`AgentEvent`] notifications via [`AgentObserver`] or [`ChannelObserver`]
//! without coupling to terminal `stdout` or CLI prompts.

use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

/// Structured lifecycle and turn execution event emitted by [`crate::agent::Agent`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum AgentEvent {
    /// Emitted when an interactive or embedded session begins.
    SessionStarted,
    /// Emitted when an interactive or embedded session ends.
    SessionEnded,
    /// Emitted at the start of each model/tool loop iteration.
    TurnStarted {
        /// 1-based turn index within the current `run_turns` invocation.
        turn: usize,
    },
    /// Emitted when the model returns an assistant text message.
    AssistantMessage {
        /// 1-based turn index that produced this message.
        turn: usize,
        /// Assistant response text.
        content: String,
    },
    /// Emitted immediately before dispatching a tool call.
    ToolCallStarted {
        /// Provider-assigned tool call identifier.
        call_id: String,
        /// Registered tool name.
        tool_name: String,
        /// Raw JSON or TOON arguments passed to the tool.
        arguments: String,
    },
    /// Emitted after a tool call finishes (whether it succeeded or failed).
    ToolCallCompleted {
        /// Provider-assigned tool call identifier.
        call_id: String,
        /// Registered tool name.
        tool_name: String,
        /// Bounded tool output returned to the model.
        output: String,
        /// Execution duration in milliseconds.
        duration_ms: u64,
        /// Whether the tool execution succeeded.
        succeeded: bool,
    },
    /// Emitted when a tool call requires host/user permission confirmation.
    PermissionRequested {
        /// Name of the tool requesting permission.
        tool_name: String,
        /// Truncated preview of the tool payload.
        preview: String,
    },
    /// Emitted after a permission prompt resolves.
    PermissionResolved {
        /// Name of the tool that requested permission.
        tool_name: String,
        /// Whether execution was permitted.
        allowed: bool,
        /// Whether an `AlwaysAllow` rule was recorded.
        always_allow: bool,
    },
    /// Emitted when context compaction summarizes older conversation turns.
    CompactionTriggered {
        /// Estimated token count prior to compaction.
        before_tokens: usize,
        /// Estimated token count after compaction.
        after_tokens: usize,
    },
    /// Emitted at the end of a turn.
    TurnCompleted {
        /// 1-based turn index that completed.
        turn: usize,
    },
}

/// Synchronous, non-blocking observer interface for receiving [`AgentEvent`]s.
///
/// Implementations should return quickly (e.g. enqueue onto a channel or dispatch
/// to a UI thread) so they do not stall the async agent loop.
pub trait AgentObserver: Send + Sync {
    /// Handles a single [`AgentEvent`] emitted by the agent runtime.
    fn on_event(&self, event: AgentEvent);
}

/// Default no-op observer used when no host observer is configured.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopObserver;

impl AgentObserver for NoopObserver {
    fn on_event(&self, _event: AgentEvent) {}
}

/// [`AgentObserver`] that forwards events to an unbounded Tokio MPSC channel.
#[derive(Debug, Clone)]
pub struct ChannelObserver {
    sender: mpsc::UnboundedSender<AgentEvent>,
}

impl ChannelObserver {
    /// Creates a new [`ChannelObserver`] paired with an [`mpsc::UnboundedReceiver`].
    pub fn channel() -> (Arc<Self>, mpsc::UnboundedReceiver<AgentEvent>) {
        let (sender, receiver) = mpsc::unbounded_channel();
        (Arc::new(Self { sender }), receiver)
    }

    /// Wraps an existing [`mpsc::UnboundedSender`] as an [`AgentObserver`].
    pub fn from_sender(sender: mpsc::UnboundedSender<AgentEvent>) -> Self {
        Self { sender }
    }
}

impl AgentObserver for ChannelObserver {
    fn on_event(&self, event: AgentEvent) {
        let _ = self.sender.send(event);
    }
}

/// [`AgentObserver`] backed by a user-supplied closure.
pub struct CallbackObserver<F> {
    callback: F,
}

impl<F> CallbackObserver<F>
where
    F: Fn(AgentEvent) + Send + Sync,
{
    /// Wraps `callback` in a [`CallbackObserver`].
    pub fn new(callback: F) -> Self {
        Self { callback }
    }
}

impl<F> AgentObserver for CallbackObserver<F>
where
    F: Fn(AgentEvent) + Send + Sync,
{
    fn on_event(&self, event: AgentEvent) {
        (self.callback)(event);
    }
}
