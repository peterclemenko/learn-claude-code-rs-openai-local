# Embedding Guide (Library Mode)

`learn-claude-code-rs-openai-local` can be embedded directly into desktop GUIs, mobile apps (iOS / Android via Rust FFI), and backend services as a pure-Rust async library without spawning a CLI, reading `config/*.ron` files from disk, or pulling in process-spawning / broker dependencies.

For a complete, runnable example, see [`examples/embedded_app.rs`](../learn-claude-code-rs-openai-local/examples/embedded_app.rs).

---

## 1. Cargo Dependency & Feature Flags

By default, the crate enables `default = ["full"]` so the CLI binary and all desktop/server subsystems build out of the box. For embedded and mobile targets, disable default features and opt in only to what your host needs:

```toml
[dependencies]
learn-claude-code-rs-openai-local = { path = "../learn-claude-code-rs-openai-local", default-features = false }
tokio = { version = "1", features = ["rt-multi-thread", "macros", "sync"] }
async-trait = "0.1"
anyhow = "1"
```

### Feature Matrix

| Feature | Included in `full` | What it enables | Embedded / Mobile Guidance |
| :--- | :--- | :--- | :--- |
| `cli` | Yes | `clap`, `inquire`, `CliPermissionHandler`, and the CLI binary | **Disable** on mobile/GUI hosts |
| `acp` | Yes | `agent-client-protocol` stdio server (`acp` module) | **Disable** unless serving ACP over stdio |
| `process-tools` | Yes | `bash`, `shell_exec`, `background`, `worktree` tools/managers | **Disable** on iOS/Android (no `bash`/`git` subprocesses) |
| `mcp` | Yes (via `mcp-stdio`) | `rmcp` core client and `mcp` router module | Enable only if connecting to MCP servers |
| `mcp-stdio` | Yes | `rmcp/transport-child-process` (local subprocess MCP) | **Disable** on mobile |
| `mcp-streamable-http` | No | `rmcp` Streamable HTTP client (`reqwest` + `rustls`) | Safe for mobile/desktop remote MCP |
| `memory-stoolap` | Yes | `stoolap` embedded SQL/vector memory & `StoolapGrafeoStore` | Optional; omit for smaller binaries (`NoopMemoryBackend` / `NaiveMemorySystem` remain available) |
| `teams-nats` | Yes | `async-nats` team/graph transport | **Disable** unless using NATS |
| `teams-mqtt` | Yes | `rumqttc` team/graph transport | **Disable** unless using MQTT |
| `otel-otlp` | Yes | `opentelemetry-otlp` gRPC (`tonic`) exporters | Optional; `tracing` spans remain active without it |

---

## 2. Building an Agent In-Memory (`AgentBuilder`)

In library mode, you do **not** need `config/agent.ron`, `config/permissions/`, or `config/prompts/` on disk. Use [`AgentBuilder`](../learn-claude-code-rs-openai-local/src/builder.rs):

```rust
use std::sync::Arc;
use learn_claude_code_rs_openai_local::{AgentBuilder, ChannelObserver};

let (observer, mut events) = ChannelObserver::channel();

let mut agent = AgentBuilder::minimal(
    "http://127.0.0.1:11434/v1", // OpenAI-compatible base_url
    "",                          // api_key (empty for local Ollama)
    "qwen2.5:0.5b",              // model
)
.observer(observer)
.permission_handler(Arc::new(MyHostPermissionHandler))
.with_tool(MyNativeTool)
.build()?;
```

What `AgentBuilder::minimal(...).build()` configures automatically:
- **In-memory config**: `AgentRonConfig::minimal(...)` with `allowed_tools: ["todo_write", "memory"]` and `max_turns: 25`.
- **In-memory prompts**: `PromptManager::from_inline(...)` using `config.system_prompt` (customize via `.prompts(...)` or by modifying `AgentRonConfig::system_prompt`).
- **Safe permissions**: `DenyAllPermissionHandler` by default unless you supply `.permission_handler(...)`.
- **No-op persistence by default**: `NoopMemoryBackend` and `NoopTaskBackend` (override via `.memory_backend(...)` and `.task_backend(...)`).
- **TLS crypto provider**: installs `rustls::crypto::ring::default_provider()` automatically so `reqwest` / `async-openai` never panics in library-only hosts.

---

## 3. Handling Permissions in Host UI (`PermissionHandler`)

When a tool requires confirmation (`PermissionBehavior::Ask`), `ToolRegistry` drops its internal mutex lock and awaits your [`PermissionHandler`](../learn-claude-code-rs-openai-local/src/permission.rs):

```rust
use anyhow::Result;
use async_trait::async_trait;
use learn_claude_code-rs-openai-local::{
    PermissionDecision, PermissionHandler, PermissionRequest,
};

struct MyHostPermissionHandler;

#[async_trait]
impl PermissionHandler for MyHostPermissionHandler {
    async fn request_permission(&self, request: PermissionRequest) -> Result<PermissionDecision> {
        // Bridge to a Swift/Kotlin/React/Desktop dialog and await the user's choice:
        // - PermissionDecision::AllowOnce
        // - PermissionDecision::Deny
        // - PermissionDecision::AlwaysAllow
        Ok(PermissionDecision::AllowOnce)
    }
}
```

Built-in handlers:
- `DenyAllPermissionHandler` — default in `AgentBuilder`; safely denies any unapproved tool.
- `AllowAllPermissionHandler` — approves all `Ask` prompts (useful for trusted sandboxes or tests).
- `CallbackPermissionHandler::new(|req| ...)` — wraps a synchronous closure.

---

## 4. Streaming Turn & Tool Events (`AgentObserver`)

Subscribe to [`AgentEvent`](../learn-claude-code-rs-openai-local/src/events.rs) notifications using `ChannelObserver::channel()` (recommended for async UI loops) or `CallbackObserver::new(|event| ...)`:

- `AgentEvent::SessionStarted` / `SessionEnded`
- `AgentEvent::TurnStarted { turn }` / `TurnCompleted { turn }`
- `AgentEvent::ToolCallStarted { call_id, tool_name, arguments }`
- `AgentEvent::ToolCallCompleted { call_id, tool_name, output, duration_ms, succeeded }`
- `AgentEvent::CompactionTriggered { before_tokens, after_tokens }`
- `AgentEvent::AssistantMessage { turn, content }`

> **Note:** `AgentObserver::on_event` is synchronous and non-blocking so it never stalls the agent loop. Forward events over an MPSC channel or FFI callback queue to update your UI thread.

---

## 5. Registering Custom Host Tools (`ToonTool`)

Mobile and desktop apps can expose native capabilities (contacts, calendar, GPS, app state, local DB) by implementing [`ToonTool`](../learn-claude-code-rs-openai-local/src/tools/mod.rs) and passing it to `.with_tool(...)` or `.with_tool_arc(...)`:

```rust
use anyhow::Result;
use async_trait::async_trait;
use learn_claude_code_rs_openai_local::ToonTool;

struct MyNativeTool;

#[async_trait]
impl ToonTool for MyNativeTool {
    fn name(&self) -> &'static str { "device_status" }
    fn description(&self) -> &'static str { "Returns host device status as TOON." }
    fn parameters_signature(&self) -> &'static str { "device_status[1]{detail}:" }
    fn result_signature(&self) -> &'static str { "device_status[1]{battery_pct,network,locale}:" }

    async fn execute(&self, _payload: &str) -> Result<String> {
        Ok("device_status[1]{battery_pct,network,locale}:\n87,wifi,en-US".to_owned())
    }
}
```

---

## 6. Running Prompts & Multi-Turn Sessions

- **Single-shot run with trajectory metadata:**
  ```rust
  let run = agent.run("Check device_status and summarize.").await?;
  println!("Answer: {}", run.final_answer);
  ```
- **Multi-turn conversation loop:**
  Maintain a `Vec<ChatCompletionRequestMessage>` in your host state, call `agent.session_start().await`, push user messages, call `agent.run_turns(&mut messages).await?`, and call `agent.session_end().await` when finished.

---

## 7. Mobile (iOS / Android) Integration Notes

1. **Tokio Runtime Ownership:** Create one shared `tokio::runtime::Runtime` (e.g., inside a `OnceLock` or FFI handle struct) on the Rust side and use `runtime.spawn(...)` / `runtime.block_on(...)` from Swift/Kotlin.
2. **FFI / UniFFI Surface:** Wrap `Agent` + `tokio::sync::mpsc::UnboundedReceiver<AgentEvent>` + a `oneshot::Sender<PermissionDecision>` map in a thin FFI facade crate that depends on `learn-claude-code-rs-openai-local` with `default-features = false`.
3. **App Sandbox Paths:** If you enable `NaiveMemorySystem` on mobile, pass the app's sandboxed documents/application-support directory to `MemorySystemConfig::storage_dir` instead of a relative path.

---

## 8. Running the Sample App

Run the minimal embedded sample without any CLI or process-tool dependencies:

```bash
cargo run -p learn-claude-code-rs-openai-local --example embedded_app --no-default-features
```

To send a live prompt to a local OpenAI-compatible server (e.g. Ollama):

```bash
EMBEDDED_LIVE=1 \
EMBEDDED_BASE_URL=http://127.0.0.1:11434/v1 \
EMBEDDED_MODEL=qwen2.5:0.5b \
cargo run -p learn-claude-code-rs-openai-local --example embedded_app --no-default-features
```
