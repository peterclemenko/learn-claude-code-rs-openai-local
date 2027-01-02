# learn-claude-code-rs-openai-local

A local-first Rust AI agent harness targeting OpenAI-compatible endpoints (Ollama by default, as well as vLLM, llama.cpp, or other local servers).

Evolved from [`wulawulu/learn-claude-code-rs`](https://github.com/wulawulu/learn-claude-code-rs/tree/main), this repository is an actively developed harness rather than a tutorial. It pairs an interactive/headless agent loop with **RON** configuration, **TOON** (Token-Oriented Object Notation) tool serialization, granular tool permissions, subagent delegation, durable tasks, persistent memory, MCP/ACP integration, and **OpenTelemetry** observability.

## Quick Start

### Prerequisites

- **Nix + Flakes** (recommended): provides the Rust toolchain, `just`, `pre-commit`, and the local OpenTelemetry observability stack. Enable `direnv` or run commands inside `nix develop`.
- **Standard Rust toolchain**: Rust 2024 edition (`rust-toolchain.toml`) if running `cargo` directly without Nix.
- **Local LLM server**: defaults to Ollama at `http://localhost:11434/v1` (configured in [`config/agent.ron`](./config/agent.ron)).

### Running the Harness

```bash
# Start an interactive REPL session (builds and runs via Nix)
just run

# Or run directly with Cargo
cargo run -- --prompt "Summarize this repository's workspace layout"

# Start the Agent Client Protocol (ACP) server over stdio
cargo run -- --acp
```

Enter `exit()` (or press `Ctrl+C` / `Ctrl+D`) to quit the interactive REPL.

### CLI Options

| Flag | Default | Description |
| :--- | :--- | :--- |
| `--config <PATH>` | `config/agent.ron` | Path to the RON agent configuration |
| `--compaction-config <PATH>` | `config/compaction.ron` | Path to the RON context-compaction configuration |
| `--inference-config <PATH>` | — | Optional path to an inference profile switcher RON config |
| `-p, --prompt <TEXT>` | — | Run a single prompt and exit without starting the REPL |
| `--prompt-name <NAME>` | — | Active system prompt name or `.ron` filename (`--prompt-template`, `--system-prompt`) |
| `-v, --verbose` | `false` | Enable debug-level logs |
| `--acp` | `false` | Serve the Agent Client Protocol (ACP) over stdio |

### Interactive REPL Commands

Inside the interactive session, the following slash commands are available:

- `/rules` — Print active tool permission rules.
- `/mode <default|plan|auto>` — Switch the fallback permission mode.
- `/profile <name>` — Load permission overrides from `config/permissions/profiles/<name>/`.
- `/mcp` — Inspect or manage configured MCP servers.
- `/tools` — List registered tools and their availability.

## Workspace Architecture

The Cargo workspace is organized into three crates:

- [`learn-claude-code-rs-openai-local`](./learn-claude-code-rs-openai-local/Cargo.toml) — Core agent loop, inference client, tool registry, permissions, memory, tasks, teams, MCP/ACP, and OpenTelemetry instrumentation.
- [`s20_tool_refactor`](./s20_tool_refactor/Cargo.toml) — Typed tool descriptors, risk tiers, and execution context abstractions.
- [`s20_tool_refactor_macros`](./s20_tool_refactor_macros/Cargo.toml) — Procedural macros for deriving typed TOON tool input descriptors.

### Key Capabilities

- **TOON Tooling & Shell/File Operations**: Tools advertise TOON signatures and exchange TOON payloads while also accepting OpenAI-compatible JSON arguments. See [`docs/tools/toolguide.md`](./docs/tools/toolguide.md) for the full tool reference.
- **Granular Permissions**: Tool execution is gated by RON rules under [`config/permissions/`](./config/permissions/). Set `active_profile: Some("strict")` in [`config/permissions/default.ron`](./config/permissions/default.ron) to start in plan mode with strict bash checks. Choosing *"always allow this tool"* at a prompt persists a wildcard allow rule to the active profile (or current process if no profile is active).
- **Context Compaction & Window Tracking**: When estimated prompt size reaches the threshold in [`config/compaction.ron`](./config/compaction.ron), older turns are summarized using the configured model while preserving system instructions and recent turns. Active context size is queried from Ollama's `/api/ps` via `ContextWindowProvider`, falling back to `max_context_tokens`.
- **Subagent Delegation & Autonomous Teams**: `delegate_task` spawns isolated child loops with per-persona models, allowed tools, prompt templates, and inherited `max_depth` limits. Multi-agent teams ([`config/teams.ron`](./config/teams.ron)) support `naive`, MQTT, NATS, and A2A transports, plus git worktree isolation.
- **Dynamic Skills & System Prompts**: Skills in [`skills/`](./skills/) (each with a `skill.ron` manifest and Markdown instructions) are keyword-matched against the user task and injected when their required tools are available. System prompts live in [`config/prompts/`](./config/prompts/) and can be switched at runtime via `select_system_prompt`.
- **Persistent Memory & Durable Tasks**: Memory backends ([`config/memory.ron`](./config/memory.ron)) include `naive_memory_system`, `mempalace_stoolap` (Stoolap-backed vector/palace storage), and `noop`. Durable task tracking is configured in [`config/tasks.ron`](./config/tasks.ron).
- **Background Jobs, Cron, Hooks, & Recovery**: Supports asynchronous background commands, cron-scheduled prompts, lifecycle hooks, and structured error recovery.
- **MCP & ACP**: Connects to external MCP servers via [`config/mcp.ron`](./config/mcp.ron) (with optional `mcp-streamable-http` feature) and exposes an ACP stdio server (`--acp`).

## Configuration

All runtime behavior is driven by RON files in [`config/`](./config/):

| File | Purpose |
| :--- | :--- |
| [`config/agent.ron`](./config/agent.ron) | Endpoint (`base_url`, `api_key`, `model`), `max_turns`, `skills_dir`, `allowed_tools`, `subagents`, and telemetry settings |
| [`config/compaction.ron`](./config/compaction.ron) | Context compaction thresholds and fallback `max_context_tokens` |
| [`config/permissions/`](./config/permissions/) | Per-tool permission rules, fallback modes, and named profiles (e.g. `strict`) |
| [`config/prompts.ron`](./config/prompts.ron) | Default system prompt selection and [`config/prompts/`](./config/prompts/) presets |
| [`config/memory.ron`](./config/memory.ron) | Memory backend (`naive_memory_system`, `mempalace_stoolap`, `noop`), categories, and recall limits |
| [`config/tasks.ron`](./config/tasks.ron) | Durable task system configuration |
| [`config/teams.ron`](./config/teams.ron) | Multi-agent team transport (`naive`, MQTT, NATS, A2A) and autonomous worker settings |
| [`config/mcp.ron`](./config/mcp.ron) | MCP server allowlists and runner configuration |
| [`config/hooks.ron`](./config/hooks.ron) | Lifecycle hook definitions |
| [`config/cron.ron`](./config/cron.ron) | Scheduled cron job settings |
| [`config/background_tasks.ron`](./config/background_tasks.ron) | Background execution limits and polling |
| [`config/shell.ron`](./config/shell.ron) | Shell execution settings |
| [`config/inference.ron`](./config/inference.ron) | Inference profile definitions |
| [`config/error_recovery.ron`](./config/error_recovery.ron) | Retry and recovery policies |
| [`config/worktree_bridge.ron`](./config/worktree_bridge.ron) | Git worktree isolation bridge settings |
| [`config/eval_suites.ron`](./config/eval_suites.ron) | Evaluation suite definitions |

## Observability (OpenTelemetry)

Every agent turn, tool invocation, skill injection, model request, and subagent delegation emits structured `tracing` / OpenTelemetry spans.

Export is disabled by default; enable it by setting `OTEL_SDK_DISABLED=false` or `telemetry.enabled: true` in [`config/agent.ron`](./config/agent.ron).

A full Nix-managed local observability stack (OTel Collector, Tempo, Loki, Prometheus, Vector, and Grafana) is included under [`ops/otel/`](./ops/otel/):

```bash
# Start the local observability stack
just otel-up

# View the Grafana dashboard at:
# http://127.0.0.1:3000/d/agent-harness-debug

# Stop the stack
just otel-down
```

## Development & Testing

Common [`justfile`](./justfile) recipes (automatically run inside `nix develop`):

```bash
just build          # Build all workspace crates
just check          # Fast cargo check across the workspace
just test           # Run workspace tests (single-threaded, --nocapture)
just test-all       # Run property-based, OTel, and all-features workspace tests
just test-proptest  # Run offline property-based boundary tests
just test-otel      # Verify OpenTelemetry instrumentation
just test-toon      # Verify TOON serialization tests
just lint           # Run clippy with -D warnings
just fmt            # Format all crates with rustfmt
just ci             # Run fmt-check, lint, and test
```

You can also run the offline test suite directly without a running LLM service:

```bash
cargo test --workspace
```

### Nix Flakes

```bash
nix develop         # Enter the development shell
nix build           # Build the package
pre-commit run -a   # Run formatting and lint hooks
```

## Documentation

- **Embedding Guide (Library Mode)**: [`docs/embedding.md`](./docs/embedding.md) — embedding `learn-claude-code-rs-openai-local` in desktop, mobile, and server apps with `--no-default-features`, `AgentBuilder`, `PermissionHandler`, `AgentEvent`, and [`examples/embedded_app.rs`](./learn-claude-code-rs-openai-local/examples/embedded_app.rs).
- **Tool Guides**: [`docs/tools/toolguide.md`](./docs/tools/toolguide.md) — per-tool documentation for all agent tools (TOON/JSON inputs, outputs, permissions, and constraints).
- **Design Docs**: [`docs/design/`](./docs/design/) — architecture notes covering ACP, agent teams, autonomous agents, background tasks, cron scheduling, error recovery, MCP plugins, `s20_tool_refactor`, system prompts, and worktree isolation.

## License

MIT — see [`LICENSE`](./LICENSE).
