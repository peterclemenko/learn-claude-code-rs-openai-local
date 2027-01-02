//! Minimal embedded-mode sample application demonstrating how to embed
//! `learn-claude-code-rs-openai-local` inside a desktop, mobile, or server host
//! without CLI dependencies, process-spawning tools, or on-disk `config/*.ron` files.
//!
//! Run in minimal mobile/embedded mode:
//! ```bash
//! cargo run -p learn-claude-code-rs-openai-local --example embedded_app --no-default-features
//! ```
//!
//! To also execute a live prompt against a local OpenAI-compatible server:
//! ```bash
//! EMBEDDED_LIVE=1 cargo run -p learn-claude-code-rs-openai-local --example embedded_app --no-default-features
//! ```

use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;
use learn_claude_code_rs_openai_local::{
    AgentBuilder, AgentEvent, ChannelObserver, PermissionDecision, PermissionHandler,
    PermissionRequest, ToonTool,
};

/// Example host-provided tool exposing a native app capability (e.g., device status)
/// without spawning shell processes.
struct DeviceStatusTool;

#[async_trait]
impl ToonTool for DeviceStatusTool {
    fn name(&self) -> &'static str {
        "device_status"
    }

    fn description(&self) -> &'static str {
        "Returns host device status (battery, locale, connectivity) as TOON."
    }

    fn parameters_signature(&self) -> &'static str {
        "device_status[1]{detail}:"
    }

    fn result_signature(&self) -> &'static str {
        "device_status[1]{battery_pct,network,locale}:"
    }

    async fn execute(&self, _payload: &str) -> Result<String> {
        Ok("device_status[1]{battery_pct,network,locale}:\n87,wifi,en-US".to_owned())
    }
}

/// Example async permission handler simulating a native mobile/desktop approval sheet.
struct HostAppPermissionHandler;

#[async_trait]
impl PermissionHandler for HostAppPermissionHandler {
    async fn request_permission(&self, request: PermissionRequest) -> Result<PermissionDecision> {
        println!(
            "[Host UI] Permission requested for '{}' ({})",
            request.tool_name, request.payload_preview
        );
        // In a real mobile/GUI app, await a UI sheet / channel response from the user.
        if request.tool_name == "device_status" {
            Ok(PermissionDecision::AllowOnce)
        } else {
            Ok(PermissionDecision::Deny)
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let base_url = std::env::var("EMBEDDED_BASE_URL")
        .unwrap_or_else(|_| "http://127.0.0.1:11434/v1".to_owned());
    let model = std::env::var("EMBEDDED_MODEL").unwrap_or_else(|_| "qwen2.5:0.5b".to_owned());
    let api_key = std::env::var("EMBEDDED_API_KEY").unwrap_or_default();

    // 1. Subscribe to structured AgentEvents via an async channel.
    let (observer, mut events) = ChannelObserver::channel();
    let event_task = tokio::spawn(async move {
        while let Some(event) = events.recv().await {
            match event {
                AgentEvent::SessionStarted => println!("[Event] Session started"),
                AgentEvent::TurnStarted { turn } => println!("[Event] Turn {turn} started"),
                AgentEvent::ToolCallStarted {
                    tool_name,
                    arguments,
                    ..
                } => println!("[Event] Tool call started: {tool_name} ({arguments})"),
                AgentEvent::ToolCallCompleted {
                    tool_name,
                    duration_ms,
                    succeeded,
                    ..
                } => println!(
                    "[Event] Tool call completed: {tool_name} in {duration_ms}ms (ok={succeeded})"
                ),
                AgentEvent::AssistantMessage { turn, content } => {
                    println!("[Event] Assistant message (turn {turn}): {content}");
                }
                AgentEvent::TurnCompleted { turn } => println!("[Event] Turn {turn} completed"),
                AgentEvent::SessionEnded => println!("[Event] Session ended"),
                other => println!("[Event] {other:?}"),
            }
        }
    });

    // 2. Build the Agent purely in memory (no config/*.ron files required).
    let mut agent = AgentBuilder::minimal(base_url, api_key, model)
        .observer(observer)
        .permission_handler(Arc::new(HostAppPermissionHandler))
        .with_tool(DeviceStatusTool)
        .build()?;

    // 3. Inspect registered tools in embedded mode.
    if let Some(tools_toon) = agent.handle_runtime_command("/tools").await? {
        println!("Registered embedded tools (TOON):\n{tools_toon}\n");
    }

    // 4. Optionally run a live prompt if EMBEDDED_LIVE=1 is set.
    if std::env::var("EMBEDDED_LIVE").as_deref() == Ok("1") {
        let run = agent
            .run("Check device_status and summarize the current host state.")
            .await?;
        println!(
            "\nFinal answer ({} turns, {} tool calls):\n{}",
            run.turns_completed,
            run.tool_calls.len(),
            run.final_answer
        );
    } else {
        agent.session_start().await;
        agent.session_end().await;
        println!(
            "Dry run complete. Set EMBEDDED_LIVE=1 to send a prompt to your local OpenAI-compatible endpoint."
        );
    }

    drop(agent);
    let _ = event_task.await;
    Ok(())
}
