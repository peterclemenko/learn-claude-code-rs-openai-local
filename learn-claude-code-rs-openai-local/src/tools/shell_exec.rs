//! Native pure-Rust, FreeHand-style shell execution tool (`shell_exec`).
//!
//! Uses [`s20_tool_refactor`] and [`s20_tool_refactor_macros`] for typed TOON
//! input descriptors, `ToolRisk::High` classification, `s18` worktree lane
//! containment, process-group timeout kill/reap, and OpenTelemetry spans.

use std::{
    fs,
    path::{Path, PathBuf},
    process::Stdio,
    sync::{Arc, RwLock},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use s20_tool_refactor::{ToolContext, ToolDescriptor, ToolRisk, ToonToolInput};
use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    process::Command,
    time::timeout,
};
use tracing::{Instrument, info, info_span};

use crate::{
    teams::worktree::resolve_contained_lane_path,
    types::{toon_string, toon_table},
};

use super::{ToonTool, shell_config::ShellConfig};

const TRUNCATION_MARKER: &str = "...[truncated]";
const TOON_RESULT_SIGNATURE: &str =
    "tool[1]{exit_code,timed_out,duration_ms,stdout,stderr,resource_meter}:";

/// Typed input payload for [`ShellExecTool`], derived via [`ToonToolInput`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToonToolInput)]
#[tool_input(name = "shell_exec", risk = "High")]
pub struct ShellExecInput {
    /// Shell command string to execute via the configured non-interactive shell.
    pub command: String,
    /// Optional timeout override in seconds, clamped to `ShellConfig::max_timeout_secs`.
    pub timeout_secs: Option<u64>,
    /// Target `s18` worktree lane name; root-workspace fallback is prohibited.
    pub worktree_lane: String,
}

/// Native pure-Rust shell tool executing commands inside a contained `s18` worktree lane.
pub struct ShellExecTool {
    config: ShellConfig,
    context: Arc<RwLock<ToolContext>>,
}

impl ShellExecTool {
    /// Creates a new [`ShellExecTool`] with the given validated [`ShellConfig`] and shared [`ToolContext`].
    #[must_use]
    pub fn new(config: ShellConfig, context: Arc<RwLock<ToolContext>>) -> Self {
        Self { config, context }
    }

    /// Creates a new [`ShellExecTool`] with an isolated [`ToolContext`].
    #[must_use]
    pub fn with_context(config: ShellConfig, context: ToolContext) -> Self {
        Self {
            config,
            context: Arc::new(RwLock::new(context)),
        }
    }

    /// Returns the compile-time [`ToolDescriptor`] derived from [`ShellExecInput`].
    #[must_use]
    pub fn descriptor() -> ToolDescriptor {
        ShellExecInput::descriptor()
    }

    /// Returns the assigned [`ToolRisk`] (`ToolRisk::High`).
    #[must_use]
    pub fn risk(&self) -> ToolRisk {
        ShellExecInput::risk()
    }

    /// Returns a reference to the active [`ShellConfig`].
    #[must_use]
    pub fn config(&self) -> &ShellConfig {
        &self.config
    }

    /// Executes `payload` using an explicit [`ToolContext`] snapshot without
    /// mutating the shared context.
    ///
    /// # Errors
    /// Returns an error if `shell_exec` is disabled, `payload` is invalid,
    /// `worktree_lane` fails `s18` containment, or spawning the shell fails.
    pub async fn execute_with_context(
        &self,
        payload: &str,
        context: &ToolContext,
    ) -> Result<String> {
        if !self.config.enabled {
            bail!("shell_exec is disabled in shell configuration");
        }
        self.config.validate()?;

        let input = parse_shell_exec_input(payload)?;
        if input.command.trim().is_empty() {
            bail!("shell_exec command must not be empty");
        }

        let lane_root = context.worktree_lane_root.as_deref().context(
            "shell_exec requires an s18 worktree_lane_root; root-workspace fallback is prohibited",
        )?;
        let lane_dir = resolve_strict_lane_dir(lane_root, &input.worktree_lane)?;

        let effective_timeout = input
            .timeout_secs
            .unwrap_or(self.config.default_timeout_secs)
            .clamp(1, self.config.max_timeout_secs);
        let inference_profile = context.inference_profile_label().to_owned();
        let resource_meter = context.compact_resource_meter();

        let span = info_span!(
            "tool.shell_exec",
            tool.name = ShellExecInput::tool_name(),
            tool.risk = ShellExecInput::risk().as_str(),
            shell.kind = self.config.kind.as_str(),
            shell.timeout_secs = i64::try_from(effective_timeout).unwrap_or(i64::MAX),
            shell.exit_code = tracing::field::Empty,
            shell.timed_out = tracing::field::Empty,
            worktree.lane = %input.worktree_lane,
            inference.profile = %inference_profile,
        );

        let started_at = Instant::now();
        let exec_result = self
            .spawn_and_wait(&input.command, &lane_dir, effective_timeout)
            .instrument(span.clone())
            .await?;

        let duration_ms = started_at
            .elapsed()
            .as_millis()
            .try_into()
            .unwrap_or(u64::MAX);

        span.record("shell.exit_code", exec_result.exit_code);
        span.record("shell.timed_out", exec_result.timed_out);
        span.in_scope(|| {
            info!(
                tool.name = ShellExecInput::tool_name(),
                tool.risk = ShellExecInput::risk().as_str(),
                shell.kind = self.config.kind.as_str(),
                shell.timeout_secs = i64::try_from(effective_timeout).unwrap_or(i64::MAX),
                shell.exit_code = exec_result.exit_code,
                shell.timed_out = exec_result.timed_out,
                worktree.lane = %input.worktree_lane,
                inference.profile = %inference_profile,
                duration_ms,
                "Executed shell_exec command"
            );
        });

        Ok(format_bounded_toon_result(
            exec_result.exit_code,
            exec_result.timed_out,
            duration_ms,
            &exec_result.stdout,
            &exec_result.stderr,
            exec_result.stdout_truncated,
            exec_result.stderr_truncated,
            &resource_meter,
            self.config.max_output_bytes,
        ))
    }

    async fn spawn_and_wait(
        &self,
        command: &str,
        lane_dir: &Path,
        timeout_secs: u64,
    ) -> Result<ProcessOutput> {
        let binary = self.config.resolved_binary();
        let args = self.config.build_args(command);

        let mut process = Command::new(binary);
        process
            .args(&args)
            .current_dir(lane_dir)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        #[cfg(unix)]
        process.process_group(0);

        let mut child = process.spawn().with_context(|| {
            format!(
                "Failed to spawn {} shell '{}'",
                self.config.kind,
                binary.display()
            )
        })?;

        let mut pgid_guard = ProcessGroupGuard::new(child.id());

        let stdout = child
            .stdout
            .take()
            .context("shell_exec child stdout was not piped")?;
        let stderr = child
            .stderr
            .take()
            .context("shell_exec child stderr was not piped")?;

        let max_bytes = self.config.max_output_bytes;
        let stdout_task = tokio::spawn(read_bounded(stdout, max_bytes));
        let stderr_task = tokio::spawn(read_bounded(stderr, max_bytes));

        let wait_result = timeout(Duration::from_secs(timeout_secs), child.wait()).await;

        let (exit_code, timed_out) = match wait_result {
            Ok(status_result) => {
                let status = status_result.context("Failed waiting for shell_exec child")?;
                pgid_guard.disarm();
                (status.code().unwrap_or(-1), false)
            }
            Err(_) => {
                if let Some(pgid) = pgid_guard.take() {
                    kill_process_group(pgid);
                }
                let _ = child.start_kill();
                let _ = child.wait().await;
                (-1, true)
            }
        };

        let (stdout_bytes, stdout_truncated) = collect_pipe_task(stdout_task, timed_out).await;
        let (stderr_bytes, stderr_truncated) = collect_pipe_task(stderr_task, timed_out).await;

        Ok(ProcessOutput {
            exit_code,
            timed_out,
            stdout: stdout_bytes,
            stderr: stderr_bytes,
            stdout_truncated,
            stderr_truncated,
        })
    }
}

#[async_trait]
impl ToonTool for ShellExecTool {
    fn name(&self) -> &'static str {
        ShellExecInput::tool_name()
    }

    fn description(&self) -> &'static str {
        "Execute a bounded non-interactive shell command inside a validated s18 worktree lane."
    }

    fn parameters_signature(&self) -> &'static str {
        ShellExecInput::parameters_signature()
    }

    fn result_signature(&self) -> &'static str {
        TOON_RESULT_SIGNATURE
    }

    fn risk(&self) -> ToolRisk {
        ShellExecInput::risk()
    }

    async fn execute(&self, payload: &str) -> Result<String> {
        let context_snapshot = self
            .context
            .read()
            .map_err(|error| anyhow::anyhow!("ToolContext lock is poisoned: {error}"))?
            .clone();
        self.execute_with_context(payload, &context_snapshot).await
    }
}

struct ProcessOutput {
    exit_code: i32,
    timed_out: bool,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
    stdout_truncated: bool,
    stderr_truncated: bool,
}

/// RAII guard ensuring the spawned child process group is killed if the
/// executing future is dropped or cancelled before completion.
struct ProcessGroupGuard {
    pgid: Option<u32>,
}

impl ProcessGroupGuard {
    fn new(pgid: Option<u32>) -> Self {
        Self { pgid }
    }

    fn take(&mut self) -> Option<u32> {
        self.pgid.take()
    }

    fn disarm(&mut self) {
        self.pgid = None;
    }
}

impl Drop for ProcessGroupGuard {
    fn drop(&mut self) {
        if let Some(pgid) = self.pgid.take() {
            kill_process_group(pgid);
        }
    }
}

fn kill_process_group(pgid: u32) {
    #[cfg(unix)]
    {
        let _ = std::process::Command::new("kill")
            .args(["-KILL", &format!("-{pgid}")])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
    #[cfg(not(unix))]
    {
        let _ = pgid;
    }
}

async fn collect_pipe_task(
    mut handle: tokio::task::JoinHandle<Result<(Vec<u8>, bool)>>,
    timed_out: bool,
) -> (Vec<u8>, bool) {
    if timed_out {
        match timeout(Duration::from_millis(200), &mut handle).await {
            Ok(Ok(Ok(result))) => return result,
            Ok(_) => return (Vec::new(), false),
            Err(_) => {
                handle.abort();
                return (Vec::new(), false);
            }
        }
    }
    match handle.await {
        Ok(Ok(result)) => result,
        _ => (Vec::new(), false),
    }
}

async fn read_bounded<R: AsyncRead + Unpin>(
    mut reader: R,
    max_bytes: usize,
) -> Result<(Vec<u8>, bool)> {
    let mut captured = Vec::with_capacity(max_bytes.min(64 * 1024));
    let mut chunk = [0u8; 8192];
    let mut truncated = false;
    loop {
        let read = reader.read(&mut chunk).await?;
        if read == 0 {
            break;
        }
        let remaining = max_bytes.saturating_sub(captured.len());
        let keep = read.min(remaining);
        captured.extend_from_slice(&chunk[..keep]);
        truncated |= keep < read;
    }
    Ok((captured, truncated))
}

fn resolve_strict_lane_dir(lane_root: &Path, worktree_lane: &str) -> Result<PathBuf> {
    if worktree_lane.trim().is_empty() {
        bail!("worktree_lane must not be empty; root-workspace fallback is prohibited");
    }
    let resolved = resolve_contained_lane_path(lane_root, worktree_lane)?;
    let metadata = fs::metadata(&resolved).with_context(|| {
        format!(
            "Worktree lane '{}' does not exist at {}",
            worktree_lane,
            resolved.display()
        )
    })?;
    if !metadata.is_dir() {
        bail!(
            "Worktree lane '{}' at {} is not a directory",
            worktree_lane,
            resolved.display()
        );
    }
    Ok(resolved)
}

#[allow(clippy::too_many_arguments)]
fn format_bounded_toon_result(
    exit_code: i32,
    timed_out: bool,
    duration_ms: u64,
    stdout: &[u8],
    stderr: &[u8],
    stdout_was_truncated: bool,
    stderr_was_truncated: bool,
    resource_meter: &str,
    max_output_bytes: usize,
) -> String {
    let stdout = String::from_utf8_lossy(stdout);
    let stderr = String::from_utf8_lossy(stderr);
    let mut budget = stdout
        .len()
        .saturating_add(stderr.len())
        .min(max_output_bytes);

    loop {
        let stdout_budget = budget.div_ceil(2).min(stdout.len());
        let stderr_budget = budget.saturating_sub(stdout_budget).min(stderr.len());
        let stdout_budget = stdout_budget.saturating_add(
            budget
                .saturating_sub(stdout_budget)
                .saturating_sub(stderr_budget)
                .min(stdout.len().saturating_sub(stdout_budget)),
        );
        let stdout_end = char_boundary_at_or_before(&stdout, stdout_budget);
        let stderr_end = char_boundary_at_or_before(
            &stderr,
            budget.saturating_sub(stdout_end).min(stderr.len()),
        );
        let stdout_truncated = stdout_was_truncated || stdout_end < stdout.len();
        let stderr_truncated = stderr_was_truncated || stderr_end < stderr.len();
        let mut bounded_stdout = stdout[..stdout_end].to_owned();
        let mut bounded_stderr = stderr[..stderr_end].to_owned();
        if stdout_truncated {
            bounded_stdout.push_str(TRUNCATION_MARKER);
        }
        if stderr_truncated {
            bounded_stderr.push_str(TRUNCATION_MARKER);
        }
        let output = toon_table(
            "tool",
            &[
                "exit_code",
                "timed_out",
                "duration_ms",
                "stdout",
                "stderr",
                "resource_meter",
            ],
            &[
                exit_code.to_string(),
                timed_out.to_string(),
                duration_ms.to_string(),
                toon_string(&bounded_stdout),
                toon_string(&bounded_stderr),
                toon_string(resource_meter),
            ],
        );
        if output.len() <= max_output_bytes || budget == 0 {
            return output;
        }
        budget /= 2;
    }
}

fn char_boundary_at_or_before(value: &str, requested: usize) -> usize {
    let mut boundary = requested.min(value.len());
    while !value.is_char_boundary(boundary) {
        boundary -= 1;
    }
    boundary
}

/// Parses [`ShellExecInput`] from either JSON or TOON (`shell_exec[1]{...}:` or `key=value`).
pub(crate) fn parse_shell_exec_input(payload: &str) -> Result<ShellExecInput> {
    let trimmed = payload.trim();
    if trimmed.is_empty() {
        bail!("shell_exec payload must not be empty");
    }
    if trimmed.starts_with('{') {
        return serde_json::from_str(trimmed)
            .context("Failed to parse shell_exec JSON input payload");
    }

    if let Some((header, body)) = trimmed.split_once(':')
        && header.trim_start().starts_with(ShellExecInput::tool_name())
    {
        let row = body.trim();
        let cells = split_toon_row(row)?;
        if cells.len() == 3 {
            let command = unquote_toon_cell(&cells[0])?;
            let timeout_raw = cells[1].trim();
            let timeout_secs = if timeout_raw.is_empty() || timeout_raw == "null" {
                None
            } else {
                Some(
                    timeout_raw
                        .parse::<u64>()
                        .with_context(|| format!("Invalid timeout_secs '{timeout_raw}'"))?,
                )
            };
            let worktree_lane = unquote_toon_cell(&cells[2])?;
            return Ok(ShellExecInput {
                command,
                timeout_secs,
                worktree_lane,
            });
        }
    }

    // Fallback: key=value pairs separated by commas or newlines.
    let mut command: Option<String> = None;
    let mut timeout_secs: Option<u64> = None;
    let mut worktree_lane: Option<String> = None;
    let body = trimmed
        .split_once(':')
        .map_or(trimmed, |(_, rest)| rest.trim());
    for part in split_toon_row(body)? {
        if let Some((key, value)) = part.split_once('=') {
            let key = key.trim();
            let value = value.trim();
            match key {
                "command" => command = Some(unquote_toon_cell(value)?),
                "timeout_secs" => {
                    if !value.is_empty() && value != "null" {
                        timeout_secs = Some(
                            value
                                .parse::<u64>()
                                .with_context(|| format!("Invalid timeout_secs '{value}'"))?,
                        );
                    }
                }
                "worktree_lane" => worktree_lane = Some(unquote_toon_cell(value)?),
                _ => {}
            }
        }
    }

    Ok(ShellExecInput {
        command: command.context("Missing required field 'command'")?,
        timeout_secs,
        worktree_lane: worktree_lane.context("Missing required field 'worktree_lane'")?,
    })
}

fn split_toon_row(row: &str) -> Result<Vec<String>> {
    let mut cells = Vec::new();
    let mut current = String::new();
    let mut in_quotes = false;
    let mut escaped = false;

    for ch in row.chars() {
        if escaped {
            current.push(ch);
            escaped = false;
            continue;
        }
        if ch == '\\' && in_quotes {
            current.push(ch);
            escaped = true;
            continue;
        }
        if ch == '"' {
            in_quotes = !in_quotes;
            current.push(ch);
            continue;
        }
        if ch == ',' && !in_quotes {
            cells.push(current.trim().to_owned());
            current.clear();
            continue;
        }
        current.push(ch);
    }

    if in_quotes {
        bail!("Unterminated quoted string in TOON shell_exec payload");
    }
    if !current.is_empty() || !cells.is_empty() {
        cells.push(current.trim().to_owned());
    }
    Ok(cells)
}

fn unquote_toon_cell(cell: &str) -> Result<String> {
    let trimmed = cell.trim();
    if trimmed.starts_with('"') && trimmed.ends_with('"') && trimmed.len() >= 2 {
        serde_json::from_str(trimmed).context("Invalid quoted TOON string")
    } else {
        Ok(trimmed.to_owned())
    }
}

#[cfg(test)]
mod tests {
    use std::{
        fs,
        sync::{Arc, Mutex},
    };

    use opentelemetry::{Value, trace::TracerProvider as _};
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SpanData};
    use s20_tool_refactor::{ResourceMeter, ToolContext, ToolRisk, ToonToolInput};
    use tracing::instrument::WithSubscriber;
    use tracing_subscriber::prelude::*;

    use crate::{
        error_recovery::ErrorRecoveryEngine,
        hooks::{HookContext, HookDispatcher, HookSubscriber},
        permission::{PermissionBehavior, PermissionManager},
        tasks::{NoopTaskBackend, TaskBackend},
        teams::worktree::{WorktreeManager, WorktreeManagerConfig},
        tools::{
            ToolRegistry, ToonTool,
            shell_config::{ShellConfig, ShellKind},
        },
    };

    use super::{ShellExecInput, ShellExecTool, parse_shell_exec_input};

    #[test]
    fn macro_derives_descriptor_and_high_risk() {
        let descriptor = ShellExecTool::descriptor();
        assert_eq!(descriptor.name, "shell_exec");
        assert_eq!(descriptor.risk, ToolRisk::High);
        assert_eq!(
            descriptor.parameters_signature,
            "shell_exec[1]{command,timeout_secs,worktree_lane}:"
        );
        assert_eq!(
            descriptor.fields,
            &["command", "timeout_secs", "worktree_lane"]
        );
        assert_eq!(ShellExecInput::risk(), ToolRisk::High);
    }

    #[test]
    fn parses_json_and_toon_inputs() {
        let json_input = parse_shell_exec_input(
            r#"{"command":"echo a,b","timeout_secs":5,"worktree_lane":"lane-1"}"#,
        )
        .expect("JSON input should parse");
        assert_eq!(json_input.command, "echo a,b");
        assert_eq!(json_input.timeout_secs, Some(5));
        assert_eq!(json_input.worktree_lane, "lane-1");

        let toon_input = parse_shell_exec_input(
            r#"shell_exec[1]{command,timeout_secs,worktree_lane}: "echo a,b",12,"lane-2""#,
        )
        .expect("TOON input should parse");
        assert_eq!(toon_input.command, "echo a,b");
        assert_eq!(toon_input.timeout_secs, Some(12));
        assert_eq!(toon_input.worktree_lane, "lane-2");

        let toon_null_timeout = parse_shell_exec_input(
            r#"shell_exec[1]{command,timeout_secs,worktree_lane}: "pwd",,"lane-3""#,
        )
        .expect("TOON input with empty timeout should parse");
        assert_eq!(toon_null_timeout.timeout_secs, None);
        assert_eq!(toon_null_timeout.worktree_lane, "lane-3");
    }

    #[tokio::test]
    async fn enforces_s18_lane_containment_and_rejects_root_fallback_and_symlinks() {
        let temp = tempfile::tempdir().expect("tempdir");
        let lane_root = temp.path().join("lanes");
        let lane_dir = lane_root.join("lane-alpha");
        let outside_dir = temp.path().join("outside");
        fs::create_dir_all(&lane_dir).unwrap();
        fs::create_dir_all(&outside_dir).unwrap();

        #[cfg(unix)]
        std::os::unix::fs::symlink(&outside_dir, lane_root.join("escape-link")).unwrap();

        let tool = ShellExecTool::with_context(
            ShellConfig::default(),
            ToolContext::default()
                .with_worktree_lane_root(&lane_root)
                .with_inference_profile("local_gpu")
                .with_resource_meter(ResourceMeter {
                    prompt_tokens: Some(1024),
                    context_window_tokens: Some(32768),
                }),
        );

        // Missing worktree_lane_root must fail closed (no root-workspace fallback).
        let no_root = tool
            .execute_with_context(
                r#"{"command":"pwd","worktree_lane":"lane-alpha"}"#,
                &ToolContext::default(),
            )
            .await;
        assert!(no_root.is_err());

        // Empty lane must fail closed.
        let empty_lane = tool
            .execute(r#"{"command":"pwd","worktree_lane":""}"#)
            .await;
        assert!(empty_lane.is_err());

        // Traversal must fail closed.
        let traversal = tool
            .execute(r#"{"command":"pwd","worktree_lane":"../outside"}"#)
            .await;
        assert!(traversal.is_err());

        // Symlink escape must fail closed.
        #[cfg(unix)]
        {
            let symlink_escape = tool
                .execute(r#"{"command":"pwd","worktree_lane":"escape-link"}"#)
                .await;
            assert!(symlink_escape.is_err());
        }

        // Valid lane executes inside canonical lane_dir and emits TOON payload with resource meter.
        let output = tool
            .execute(r#"{"command":"pwd","worktree_lane":"lane-alpha"}"#)
            .await
            .expect("valid lane should execute");
        assert!(output.starts_with(
            "tool[1]{exit_code,timed_out,duration_ms,stdout,stderr,resource_meter}:\n\"0\",\"false\","
        ));
        let canonical_lane = fs::canonicalize(&lane_dir).unwrap();
        assert!(output.contains(&canonical_lane.display().to_string()));
        assert!(output.contains("1024/32768 (3.1%)"));
    }

    #[tokio::test]
    async fn rechecks_permissions_across_s17_wakes_and_denies_strict_and_plan_modes() {
        let temp = tempfile::tempdir().expect("tempdir");
        let perms_dir = temp.path().join("permissions");
        fs::create_dir_all(perms_dir.join("profiles/strict")).unwrap();
        fs::write(
            perms_dir.join("default.ron"),
            r#"PermissionDefaults(fallback_mode: Default, active_profile: None, persist_always_allow: false)"#,
        )
        .unwrap();
        fs::write(
            perms_dir.join("shell_exec.ron"),
            r#"ToolPermissionConfig(tool_name: "shell_exec", default_behavior: Allow, safety_checks_enabled: true, rules: [])"#,
        )
        .unwrap();
        fs::write(
            perms_dir.join("profiles/strict/profile.ron"),
            r#"ProfileConfig(name: "strict", description: "strict", fallback_mode: Plan, enforce_strict_bash_checks: true)"#,
        )
        .unwrap();

        let permissions = Arc::new(Mutex::new(PermissionManager::load(&perms_dir).unwrap()));
        let lane_root = temp.path().join("lanes");
        fs::create_dir_all(lane_root.join("lane-1")).unwrap();

        let mut registry = ToolRegistry::with_permissions_and_hooks(
            Arc::clone(&permissions),
            Arc::new(HookDispatcher::disabled()),
            Arc::new(ErrorRecoveryEngine::default()),
        );
        registry.register(ShellExecTool::with_context(
            ShellConfig::default(),
            ToolContext::default().with_worktree_lane_root(&lane_root),
        ));

        // Wake 1: Default mode with Allow rule permits execution.
        let wake_1 = registry
            .dispatch(
                "shell_exec",
                r#"{"command":"echo wake1","worktree_lane":"lane-1"}"#,
            )
            .await
            .expect("wake 1");
        assert!(wake_1.contains("wake1"));

        // Wake 2 (after s17 Idle): switch to plan mode -> must re-check and deny without caching.
        permissions
            .lock()
            .unwrap()
            .handle_command("/mode plan")
            .unwrap();
        let wake_2 = registry
            .dispatch(
                "shell_exec",
                r#"{"command":"echo wake2","worktree_lane":"lane-1"}"#,
            )
            .await
            .expect("wake 2");
        assert!(wake_2.contains("Permission denied for tool 'shell_exec'"));
        assert!(!wake_2.contains("wake2"));

        // Wake 3: switch back to default, then activate strict profile -> must deny.
        permissions
            .lock()
            .unwrap()
            .handle_command("/mode default")
            .unwrap();
        permissions
            .lock()
            .unwrap()
            .handle_command("/profile strict")
            .unwrap();
        let wake_3 = registry
            .dispatch(
                "shell_exec",
                r#"{"command":"echo wake3","worktree_lane":"lane-1"}"#,
            )
            .await
            .expect("wake 3");
        assert!(wake_3.contains("Permission denied for tool 'shell_exec'"));
        assert!(!wake_3.contains("wake3"));

        // Direct PermissionManager check_with_risk also denies High risk in strict/plan.
        let guard = permissions.lock().unwrap();
        let (behavior, _) = guard.check_with_risk(
            "shell_exec",
            r#"{"command":"echo x","worktree_lane":"lane-1"}"#,
            ToolRisk::High,
        );
        assert_eq!(behavior, PermissionBehavior::Deny);
    }

    #[tokio::test]
    async fn kills_and_reaps_process_group_on_timeout_and_bounds_output() {
        let temp = tempfile::tempdir().expect("tempdir");
        let lane_root = temp.path().join("lanes");
        let lane_dir = lane_root.join("lane-timeout");
        fs::create_dir_all(&lane_dir).unwrap();

        let config = ShellConfig {
            kind: ShellKind::Bash,
            default_timeout_secs: 1,
            max_timeout_secs: 2,
            max_output_bytes: 512,
            ..ShellConfig::default()
        };
        let tool = ShellExecTool::with_context(
            config,
            ToolContext::default().with_worktree_lane_root(&lane_root),
        );

        // Request timeout_secs=99 (clamped to max_timeout_secs=2) while spawning a background child.
        let marker_file = lane_dir.join("child_survived");
        let cmd = format!(
            "sh -c 'sleep 10 && touch {}' & sleep 10",
            marker_file.display()
        );
        let payload = serde_json::json!({
            "command": cmd,
            "timeout_secs": 99,
            "worktree_lane": "lane-timeout"
        })
        .to_string();

        let timed_out_result = tool.execute(&payload).await.expect("timeout returns TOON");
        assert!(timed_out_result.starts_with(
            "tool[1]{exit_code,timed_out,duration_ms,stdout,stderr,resource_meter}:\n\"-1\",\"true\","
        ));
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        assert!(
            !marker_file.exists(),
            "orphaned background process must be killed with its process group"
        );

        // Output truncation with separate stdout/stderr pipes (ACP stdout purity).
        let noisy_payload = serde_json::json!({
            "command": "printf 'out_'; printf '%2000s' x; printf 'err_' >&2; printf '%2000s' y >&2",
            "timeout_secs": 5,
            "worktree_lane": "lane-timeout"
        })
        .to_string();
        let noisy_result = tool.execute(&noisy_payload).await.expect("noisy command");
        assert!(noisy_result.len() <= 512);
        assert!(noisy_result.contains("...[truncated]"));
        assert!(noisy_result.contains("out_"));
        assert!(noisy_result.contains("err_"));
    }

    #[tokio::test]
    async fn lock_free_hooks_acquire_permission_task_and_worktree_locks_without_deadlock() {
        struct LockProbingHook {
            permissions: Arc<Mutex<PermissionManager>>,
            tasks: Arc<dyn TaskBackend>,
            worktrees: Arc<WorktreeManager>,
        }

        impl HookSubscriber for LockProbingHook {
            fn on_hook(&self, _context: &HookContext) {
                let _perms = self.permissions.lock().unwrap();
                let _list = self.worktrees.list_all();
                let _tasks = self.tasks.as_ref();
            }
        }

        let temp = tempfile::tempdir().expect("tempdir");
        let lane_root = temp.path().join("lanes");
        fs::create_dir_all(lane_root.join("lane-lock")).unwrap();

        let permissions = Arc::new(Mutex::new(PermissionManager::allow_all_for_tests()));
        let tasks: Arc<dyn TaskBackend> = Arc::new(NoopTaskBackend);
        let hooks = Arc::new(HookDispatcher::disabled());
        let worktrees = Arc::new(
            WorktreeManager::new(
                WorktreeManagerConfig::new(&lane_root, temp.path(), false),
                Arc::clone(&tasks),
                Arc::clone(&hooks),
                Arc::clone(&permissions),
            )
            .unwrap(),
        );
        hooks
            .register_subscriber(Arc::new(LockProbingHook {
                permissions: Arc::clone(&permissions),
                tasks: Arc::clone(&tasks),
                worktrees: Arc::clone(&worktrees),
            }))
            .unwrap();

        let mut registry = ToolRegistry::with_permissions_and_hooks(
            Arc::clone(&permissions),
            Arc::clone(&hooks),
            Arc::new(ErrorRecoveryEngine::default()),
        );
        registry.register(ShellExecTool::with_context(
            ShellConfig::default(),
            ToolContext::default().with_worktree_lane_root(&lane_root),
        ));

        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            registry.dispatch(
                "shell_exec",
                r#"{"command":"echo lock_ok","worktree_lane":"lane-lock"}"#,
            ),
        )
        .await
        .expect("hook execution must not deadlock")
        .expect("dispatch succeeds");
        assert!(result.contains("lock_ok"));
    }

    #[tokio::test]
    async fn otel_shell_exec_emits_required_span_attributes() {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let subscriber = tracing_subscriber::registry().with(
            tracing_opentelemetry::layer().with_tracer(provider.tracer("otel-shell-exec-tests")),
        );

        let temp = tempfile::tempdir().expect("tempdir");
        let lane_root = temp.path().join("lanes");
        fs::create_dir_all(lane_root.join("lane-otel")).unwrap();

        let tool = ShellExecTool::with_context(
            ShellConfig::default(),
            ToolContext::default()
                .with_worktree_lane_root(&lane_root)
                .with_inference_profile("iOS_ai_local"),
        );

        let output = tool
            .execute(r#"{"command":"echo otel_ok","timeout_secs":10,"worktree_lane":"lane-otel"}"#)
            .with_subscriber(subscriber)
            .await
            .expect("otel shell_exec should succeed");
        assert!(output.contains("otel_ok"));

        provider.force_flush().unwrap();
        let spans = exporter.get_finished_spans().unwrap();
        provider.shutdown().unwrap();

        let span = spans
            .iter()
            .find(|span| span.name.as_ref() == "tool.shell_exec")
            .expect("tool.shell_exec span must be exported");

        assert_attr(span, "tool.name", &Value::String("shell_exec".into()));
        assert_attr(span, "tool.risk", &Value::String("high".into()));
        assert_attr(span, "shell.kind", &Value::String("bash".into()));
        assert_attr(span, "shell.timeout_secs", &Value::I64(10));
        assert_attr(span, "shell.exit_code", &Value::I64(0));
        assert_attr(span, "shell.timed_out", &Value::Bool(false));
        assert_attr(span, "worktree.lane", &Value::String("lane-otel".into()));
        assert_attr(
            span,
            "inference.profile",
            &Value::String("iOS_ai_local".into()),
        );
    }

    fn assert_attr(span: &SpanData, key: &str, expected: &Value) {
        let actual = span
            .attributes
            .iter()
            .find(|attr| attr.key.as_str() == key)
            .map(|attr| &attr.value)
            .unwrap_or_else(|| panic!("missing span attribute '{key}'"));
        assert_eq!(actual, expected, "unexpected value for attribute '{key}'");
    }
}
