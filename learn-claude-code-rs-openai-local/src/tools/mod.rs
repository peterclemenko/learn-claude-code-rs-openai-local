#[cfg(feature = "process-tools")]
mod background;
#[cfg(feature = "process-tools")]
mod bash;
mod cron;
mod file;
mod memory;
pub mod shell_config;
#[cfg(feature = "process-tools")]
pub mod shell_exec;
mod system_prompt;
mod task_inspection;
mod tasks;
mod todo;
#[cfg(feature = "process-tools")]
mod worktree;
#[cfg(feature = "process-tools")]
pub use worktree::WorktreeTool;

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, RwLock},
    time::Instant,
};

#[cfg(feature = "mcp")]
use anyhow::Context;
use anyhow::Result;
use async_openai::types::chat::{ChatCompletionTool, ChatCompletionTools, FunctionObject};
use async_trait::async_trait;
use s20_tool_refactor::{ToolContext, ToolOutcome, ToolRisk, ToolSource};
use tracing::{Instrument, info, instrument};

#[cfg(feature = "mcp")]
use crate::mcp::{McpRisk, McpToolRouter, RegisteredMcpTool, normalized_call_toon};
use crate::{
    error_recovery::{ErrorKind, ErrorRecoveryEngine, RecoveryAction},
    events::{AgentEvent, AgentObserver, NoopObserver},
    hooks::{HookContext, HookDecision, HookDispatcher, HookEvent},
    permission::{PermissionBehavior, PermissionDecision, PermissionManager},
    types::toon_table,
};

/// Unified router alias for native and `s19` MCP tool dispatch.
pub type ToolRouter = ToolRegistry;

#[cfg(feature = "process-tools")]
pub(crate) use background::BackgroundTool;
#[cfg(feature = "process-tools")]
pub use bash::BashTool;
pub(crate) use cron::{GetCronTool, ListCronTool, ManageCronTool, ScheduleCronTool};
pub use file::{EditFileTool, ReadFileTool, WriteFileTool};
pub use memory::MemoryTool;
pub use shell_config::{ShellConfig, ShellKind};
#[cfg(feature = "process-tools")]
pub(crate) use shell_exec::parse_shell_exec_input;
#[cfg(feature = "process-tools")]
pub use shell_exec::{ShellExecInput, ShellExecTool};
pub use system_prompt::SelectSystemPromptTool;
pub use task_inspection::TaskInspectionTool;
pub use tasks::TaskManagementTool;
pub use todo::TodoTool;
mod autonomous;
pub(crate) use autonomous::{ClaimTaskTool, IdleWorkerTool};

#[async_trait]
pub trait ToonTool: Send + Sync {
    fn name(&self) -> &'static str;
    fn description(&self) -> &'static str;
    fn parameters_signature(&self) -> &'static str;
    fn result_signature(&self) -> &'static str;
    fn risk(&self) -> s20_tool_refactor::ToolRisk {
        s20_tool_refactor::ToolRisk::Read
    }
    async fn execute(&self, payload: &str) -> Result<String>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolExecutionMetrics {
    pub tool: String,
    pub duration_ms: u64,
    pub input_bytes: usize,
    pub estimated_input_tokens: usize,
    pub output_bytes: usize,
    pub estimated_output_tokens: usize,
    pub succeeded: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolExecution {
    pub output: String,
    pub metrics: ToolExecutionMetrics,
}

fn estimated_tokens(bytes: usize) -> usize {
    bytes.div_ceil(4)
}

pub struct ToolRegistry {
    tools: BTreeMap<&'static str, Arc<dyn ToonTool>>,
    permissions: Option<Arc<Mutex<PermissionManager>>>,
    hooks: Arc<HookDispatcher>,
    recovery: Arc<ErrorRecoveryEngine>,
    failure_attempts: Mutex<BTreeMap<String, u32>>,
    #[cfg(feature = "mcp")]
    mcp: Option<Arc<McpToolRouter>>,
    context: Arc<RwLock<ToolContext>>,
    observer: Arc<dyn AgentObserver>,
}

#[async_trait]
impl crate::cron::CronJobExecutor for ToolRegistry {
    async fn execute(
        &self,
        action: &crate::cron::CronAction,
        _timeout_secs: u64,
    ) -> Result<String> {
        match action {
            crate::cron::CronAction::Prompt(prompt) => {
                Ok(format!("bounded scheduled prompt: {prompt}"))
            }
            crate::cron::CronAction::Tool { name, payload } => self.dispatch(name, payload).await,
            crate::cron::CronAction::BackgroundShell(command) => {
                let payload = serde_json::json!({"command": command}).to_string();
                self.dispatch("bash", &payload).await
            }
            crate::cron::CronAction::Noop => Ok("scheduled action recorded".to_owned()),
        }
    }
}

#[cfg(test)]
impl Default for ToolRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl ToolRegistry {
    #[cfg(test)]
    pub fn new() -> Self {
        Self::with_recovery(Arc::new(ErrorRecoveryEngine::default()))
    }

    #[cfg(test)]
    fn with_recovery(recovery: Arc<ErrorRecoveryEngine>) -> Self {
        Self {
            tools: BTreeMap::new(),
            permissions: None,
            hooks: Arc::new(HookDispatcher::disabled()),
            recovery,
            failure_attempts: Mutex::new(BTreeMap::new()),
            #[cfg(feature = "mcp")]
            mcp: None,
            context: Arc::new(RwLock::new(ToolContext::default())),
            observer: Arc::new(NoopObserver),
        }
    }

    pub(crate) fn with_permissions_and_hooks(
        permissions: Arc<Mutex<PermissionManager>>,
        hooks: Arc<HookDispatcher>,
        recovery: Arc<ErrorRecoveryEngine>,
    ) -> Self {
        Self {
            tools: BTreeMap::new(),
            permissions: Some(permissions),
            hooks,
            recovery,
            failure_attempts: Mutex::new(BTreeMap::new()),
            #[cfg(feature = "mcp")]
            mcp: None,
            context: Arc::new(RwLock::new(ToolContext::default())),
            observer: Arc::new(NoopObserver),
        }
    }

    #[cfg(feature = "mcp")]
    pub(crate) fn with_mcp(
        permissions: Arc<Mutex<PermissionManager>>,
        hooks: Arc<HookDispatcher>,
        recovery: Arc<ErrorRecoveryEngine>,
        mcp: Arc<McpToolRouter>,
    ) -> Self {
        let mut registry = Self::with_permissions_and_hooks(permissions, hooks, recovery);
        registry.mcp = Some(mcp);
        registry
    }

    pub(crate) fn with_observer(mut self, observer: Arc<dyn AgentObserver>) -> Self {
        self.observer = observer;
        self
    }

    /// Registers a boxed/shared [`ToonTool`] instance in this registry.
    pub fn register_arc(&mut self, tool: Arc<dyn ToonTool>) {
        self.tools.insert(tool.name(), tool);
    }

    pub fn with_context(mut self, context: Arc<RwLock<ToolContext>>) -> Self {
        self.context = context;
        self
    }

    pub fn context_snapshot(&self) -> ToolContext {
        self.context
            .read()
            .map(|guard| guard.clone())
            .unwrap_or_default()
    }

    #[cfg(test)]
    pub(crate) fn set_worktree_lane(
        &self,
        lane: impl Into<String>,
        root: impl Into<std::path::PathBuf>,
    ) {
        let mut guard = self
            .context
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.worktree_lane = Some(lane.into());
        guard.worktree_lane_root = Some(root.into());
    }

    pub fn openai_tools_for_profile(
        &self,
        supports_tools: bool,
    ) -> Result<Option<Vec<ChatCompletionTools>>> {
        if !supports_tools {
            return Ok(None);
        }
        self.openai_tools().map(Some)
    }

    pub fn register(&mut self, tool: impl ToonTool + 'static) {
        self.tools.insert(tool.name(), Arc::new(tool));
    }

    pub fn openai_tools(&self) -> Result<Vec<ChatCompletionTools>> {
        #[allow(unused_mut)]
        let mut tools = self
            .tools
            .values()
            .map(|tool| {
                ChatCompletionTools::Function(ChatCompletionTool {
                    function: FunctionObject {
                        name: tool.name().to_owned(),
                        description: Some(format!(
                            "{} Input signature: {} Output signature: {}",
                            tool.description(),
                            tool.parameters_signature(),
                            tool.result_signature()
                        )),
                        parameters: None,
                        strict: None,
                    },
                })
            })
            .collect::<Vec<_>>();
        #[cfg(feature = "mcp")]
        if let Some(mcp) = &self.mcp {
            tools.extend(mcp.openai_tools()?);
        }
        Ok(tools)
    }

    pub(crate) fn summary_toon(&self) -> Result<String> {
        #[allow(unused_mut)]
        let mut rows = self
            .tools
            .values()
            .map(|tool| {
                toon_table(
                    "tool",
                    &["name", "source", "signature"],
                    &[
                        tool.name().to_owned(),
                        "native".to_owned(),
                        tool.parameters_signature().to_owned(),
                    ],
                )
            })
            .collect::<Vec<_>>();
        #[cfg(feature = "mcp")]
        if let Some(mcp) = &self.mcp {
            let mcp_rows = mcp.tools_summary_toon()?;
            if !mcp_rows.is_empty() {
                rows.push(mcp_rows);
            }
        }
        Ok(rows.join("\n"))
    }

    pub(crate) fn mcp_summary_toon(&self) -> Result<Option<String>> {
        #[cfg(feature = "mcp")]
        {
            return self.mcp.as_ref().map(|mcp| mcp.summary_toon()).transpose();
        }
        #[cfg(not(feature = "mcp"))]
        Ok(None)
    }

    pub(crate) async fn refresh_mcp_tools(&self) -> Result<()> {
        #[cfg(feature = "mcp")]
        if let Some(mcp) = &self.mcp {
            mcp.refresh_tools().await?;
        }
        Ok(())
    }

    #[instrument(name = "tool.dispatch", skip(self, payload), fields(tool = name))]
    pub async fn dispatch(&self, name: &str, payload: &str) -> Result<String> {
        Ok(self.dispatch_with_metrics(name, payload).await?.output)
    }

    pub async fn dispatch_with_metrics(&self, name: &str, payload: &str) -> Result<ToolExecution> {
        let context = self.context_snapshot();
        let result = self.dispatch_with_context(name, payload, &context).await;
        let outcome = if result.is_ok() { "ok" } else { "error" };
        crate::telemetry::record_tool_call_metric(name, outcome);
        result
    }

    pub async fn dispatch_with_context(
        &self,
        name: &str,
        payload: &str,
        context: &ToolContext,
    ) -> Result<ToolExecution> {
        #[cfg(feature = "mcp")]
        if let Some(mcp) = &self.mcp
            && let Some(registered) = mcp.get(name)?
        {
            return self
                .dispatch_mcp_with_metrics(mcp, &registered, payload, context)
                .await;
        }
        let worktree_lane = context.worktree_lane_label();
        let inference_profile = context.inference_profile_label();
        let Some(tool) = self.tools.get(name) else {
            let span = tracing::info_span!(
                "tool.execution",
                tool = name,
                tool.name = name,
                tool.source = ToolSource::Native.as_str(),
                tool.risk = ToolRisk::Read.as_str(),
                tool.outcome = ToolOutcome::Error.as_str(),
                tool.duration_ms = 0_i64,
                worktree.lane = worktree_lane,
                inference.profile = inference_profile,
                input_bytes = payload.len(),
                estimated_input_tokens = estimated_tokens(payload.len()),
                output_bytes = tracing::field::Empty,
                estimated_output_tokens = tracing::field::Empty,
                duration_ms = tracing::field::Empty,
                succeeded = tracing::field::Empty,
                error.kind = tracing::field::Empty,
                error.recoverable = tracing::field::Empty,
                recovery.action = tracing::field::Empty,
                recovery.attempt = tracing::field::Empty,
                recovery.outcome = tracing::field::Empty,
            );
            return self
                .handle_tool_error(name, payload, format!("Unknown tool '{name}'"), 0, &span)
                .instrument(span.clone())
                .await;
        };
        let mut effective_payload = payload.to_owned();
        let pre_hook = self
            .hooks
            .dispatch(HookContext {
                event: HookEvent::PreToolUse.as_name().to_owned(),
                tool_name: Some(name.to_owned()),
                tool_input: Some(payload.to_owned()),
                tool_output: None,
                prompt: None,
                subagent_name: None,
                recovery: None,
            })
            .await;
        if pre_hook.decision == HookDecision::Deny {
            let reason = pre_hook
                .reason
                .unwrap_or_else(|| "Denied by PreToolUse hook".to_owned());
            info!(tool = name, reason = %reason, "Tool call denied by hook");
            let output = format!("PreToolUse denied tool '{name}': {reason}");
            let metrics = ToolExecutionMetrics {
                tool: name.to_owned(),
                duration_ms: 0,
                input_bytes: payload.len(),
                estimated_input_tokens: estimated_tokens(payload.len()),
                output_bytes: output.len(),
                estimated_output_tokens: estimated_tokens(output.len()),
                succeeded: false,
            };
            return Ok(ToolExecution { output, metrics });
        }
        if let Some(arguments) = pre_hook.modified_arguments {
            effective_payload = arguments;
            info!(tool = name, "Tool input modified by PreToolUse hook");
        }

        let (allowed, denial_reason) = if let Some(permissions) = &self.permissions {
            let ask_handler = {
                let permissions = permissions.lock().map_err(|error| {
                    anyhow::anyhow!("Permission manager mutex is poisoned: {error}")
                })?;
                let (behavior, reason) =
                    permissions.check_with_risk(name, &effective_payload, tool.risk());
                match behavior {
                    PermissionBehavior::Allow => (true, None, None),
                    PermissionBehavior::Deny => {
                        info!(tool = name, reason = %reason, "Tool call denied by permission rules");
                        (false, Some(reason), None)
                    }
                    PermissionBehavior::Ask => (false, None, Some(permissions.handler())),
                }
            };
            if let Some(handler) = ask_handler.2 {
                let request = PermissionManager::build_request(name, &effective_payload);
                self.observer.on_event(AgentEvent::PermissionRequested {
                    tool_name: request.tool_name.clone(),
                    preview: request.payload_preview.clone(),
                });
                let decision = handler.request_permission(request).await?;
                let mut permissions = permissions.lock().map_err(|error| {
                    anyhow::anyhow!("Permission manager mutex is poisoned: {error}")
                })?;
                let allowed = permissions.record_decision(name, &effective_payload, decision)?;
                self.observer.on_event(AgentEvent::PermissionResolved {
                    tool_name: name.to_owned(),
                    allowed,
                    always_allow: matches!(decision, PermissionDecision::AlwaysAllow),
                });
                if !allowed {
                    info!(tool = name, "Tool call denied by user");
                }
                (allowed, (!allowed).then(|| "Denied by user".to_owned()))
            } else {
                (ask_handler.0, ask_handler.1)
            }
        } else {
            (true, None)
        };

        let input_bytes = effective_payload.len();
        let tool_risk = tool.risk();
        let span = tracing::info_span!(
            "tool.execution",
            tool = name,
            tool.name = name,
            tool.source = ToolSource::Native.as_str(),
            tool.risk = tool_risk.as_str(),
            tool.outcome = tracing::field::Empty,
            tool.duration_ms = tracing::field::Empty,
            worktree.lane = worktree_lane,
            inference.profile = inference_profile,
            input_bytes,
            estimated_input_tokens = estimated_tokens(input_bytes),
            output_bytes = tracing::field::Empty,
            estimated_output_tokens = tracing::field::Empty,
            duration_ms = tracing::field::Empty,
            succeeded = tracing::field::Empty,
            error.kind = tracing::field::Empty,
            error.recoverable = tracing::field::Empty,
            recovery.action = tracing::field::Empty,
            recovery.attempt = tracing::field::Empty,
            recovery.outcome = tracing::field::Empty,
        );
        let started_at = Instant::now();
        let result = if allowed {
            if matches!(name, "read_file" | "write_file" | "edit_file")
                && ((context.worktree_lane_root.is_some() && context.worktree_lane.is_some())
                    || context.workspace_root.is_some())
            {
                if let Ok(requested_path) =
                    crate::types::parse_toon_field(&effective_payload, name, "path")
                {
                    match file::resolve_file_path_for_context(
                        &requested_path,
                        context,
                        name == "write_file",
                    )
                    .await
                    {
                        Err(containment_err) => Err(containment_err),
                        Ok(_) => {
                            file::with_workspace_root(
                                context.workspace_root.clone(),
                                tool.execute(&effective_payload),
                            )
                            .instrument(span.clone())
                            .await
                        }
                    }
                } else {
                    file::with_workspace_root(
                        context.workspace_root.clone(),
                        tool.execute(&effective_payload),
                    )
                    .instrument(span.clone())
                    .await
                }
            } else {
                tool.execute(&effective_payload)
                    .instrument(span.clone())
                    .await
            }
        } else {
            Ok(format!(
                "Permission denied for tool '{name}': {}",
                denial_reason.unwrap_or_else(|| "No reason provided".to_owned())
            ))
        };
        let duration_ms = started_at
            .elapsed()
            .as_millis()
            .try_into()
            .unwrap_or(u64::MAX);
        let output = match result {
            Ok(output) => {
                if allowed {
                    self.reset_failure_attempts(name)?;
                }
                output
            }
            Err(tool_error) => {
                span.record("tool.outcome", ToolOutcome::Error.as_str());
                span.record(
                    "tool.duration_ms",
                    i64::try_from(duration_ms).unwrap_or(i64::MAX),
                );
                return self
                    .handle_tool_error(
                        name,
                        &effective_payload,
                        tool_error.to_string(),
                        duration_ms,
                        &span,
                    )
                    .instrument(span.clone())
                    .await;
            }
        };
        let post_hook = self
            .hooks
            .dispatch(HookContext {
                event: HookEvent::PostToolUse.as_name().to_owned(),
                tool_name: Some(name.to_owned()),
                tool_input: Some(effective_payload.clone()),
                tool_output: Some(output.clone()),
                prompt: None,
                subagent_name: None,
                recovery: None,
            })
            .await;
        let mut output = output;
        for reminder in post_hook.reminders {
            output.push_str("\n\nHook reminder (TOON):\n");
            output.push_str(&reminder);
        }
        let output_bytes = output.len();
        let estimated_output_tokens = estimated_tokens(output_bytes);
        let metrics = ToolExecutionMetrics {
            tool: name.to_owned(),
            duration_ms,
            input_bytes,
            estimated_input_tokens: estimated_tokens(input_bytes),
            output_bytes,
            estimated_output_tokens,
            succeeded: allowed,
        };
        span.record("output_bytes", metrics.output_bytes);
        span.record("estimated_output_tokens", metrics.estimated_output_tokens);
        span.record("duration_ms", metrics.duration_ms);
        span.record(
            "tool.duration_ms",
            i64::try_from(metrics.duration_ms).unwrap_or(i64::MAX),
        );
        span.record(
            "tool.outcome",
            if allowed {
                ToolOutcome::Success.as_str()
            } else {
                ToolOutcome::Denied.as_str()
            },
        );
        span.record("succeeded", metrics.succeeded);
        info!(
            parent: &span,
            tool = name,
            duration_ms = metrics.duration_ms,
            input_bytes = metrics.input_bytes,
            estimated_input_tokens = metrics.estimated_input_tokens,
            output_bytes = metrics.output_bytes,
            estimated_output_tokens = metrics.estimated_output_tokens,
            succeeded = metrics.succeeded,
            "Tool execution usage"
        );
        Ok(ToolExecution { output, metrics })
    }

    #[cfg(feature = "mcp")]
    async fn dispatch_mcp_with_metrics(
        &self,
        router: &McpToolRouter,
        registered: &RegisteredMcpTool,
        payload: &str,
        context: &ToolContext,
    ) -> Result<ToolExecution> {
        let lane = context.worktree_lane.clone().or_else(|| {
            crate::acp::current_session_cwd()
                .filter(|cwd| std::env::current_dir().is_ok_and(|root| root != *cwd))
                .map(|cwd| cwd.display().to_string())
        });
        let tool_risk = match registered.risk {
            McpRisk::Read => ToolRisk::Read,
            McpRisk::Write => ToolRisk::Write,
            McpRisk::High => ToolRisk::High,
        };
        let span = tracing::info_span!(
            "tool.execution",
            tool = %registered.exposed_name,
            tool.name = %registered.exposed_name,
            tool.source = ToolSource::Mcp.as_str(),
            tool.risk = tool_risk.as_str(),
            tool.outcome = tracing::field::Empty,
            tool.duration_ms = tracing::field::Empty,
            worktree.lane = lane.as_deref().unwrap_or("none"),
            inference.profile = context.inference_profile_label(),
        );
        let mut effective_payload = normalized_call_toon(registered, payload, lane.as_deref())?;
        let pre_hook = self
            .hooks
            .dispatch(HookContext {
                event: HookEvent::PreToolUse.as_name().to_owned(),
                tool_name: Some(registered.exposed_name.clone()),
                tool_input: Some(effective_payload.clone()),
                tool_output: None,
                prompt: None,
                subagent_name: None,
                recovery: None,
            })
            .await;
        if pre_hook.decision == HookDecision::Deny {
            let output = toon_table(
                "mcp_denied",
                &["tool", "reason"],
                &[
                    registered.exposed_name.clone(),
                    pre_hook
                        .reason
                        .unwrap_or_else(|| "Denied by PreToolUse hook".to_owned()),
                ],
            );
            return Ok(Self::mcp_execution(
                &registered.exposed_name,
                payload,
                output,
                0,
                false,
            ));
        }
        if let Some(modified) = pre_hook.modified_arguments {
            let value: serde_json::Value = serde_json::from_str(&modified)
                .context("MCP PreToolUse modifications must be a JSON object")?;
            anyhow::ensure!(
                value.is_object(),
                "MCP PreToolUse modifications must be a JSON object"
            );
            effective_payload = normalized_call_toon(registered, &modified, lane.as_deref())?;
        }

        let manager_payload = serde_json::json!({
            "source": "Mcp",
            "plugin": registered.plugin,
            "server": registered.server_name,
            "tool": registered.tool_name,
            "risk": format!("{:?}", registered.risk),
            "worktree_lane": lane,
            "arguments_toon": effective_payload,
        })
        .to_string();
        let (allowed, denial_reason) = if let Some(permissions) = &self.permissions {
            let ask_handler = {
                let manager = permissions.lock().map_err(|error| {
                    anyhow::anyhow!("Permission manager mutex is poisoned: {error}")
                })?;
                let (behavior, reason) = manager.check_mcp(
                    &registered.exposed_name,
                    &manager_payload,
                    registered.risk,
                    registered.server_is_approved(),
                );
                match behavior {
                    PermissionBehavior::Allow => (true, None, None),
                    PermissionBehavior::Deny => (false, Some(reason), None),
                    PermissionBehavior::Ask => (false, None, Some(manager.handler())),
                }
            };
            if let Some(handler) = ask_handler.2 {
                let request =
                    PermissionManager::build_request(&registered.exposed_name, &manager_payload);
                let decision = handler.request_permission(request).await?;
                let mut manager = permissions.lock().map_err(|error| {
                    anyhow::anyhow!("Permission manager mutex is poisoned: {error}")
                })?;
                let allowed = manager.record_decision(
                    &registered.exposed_name,
                    &manager_payload,
                    decision,
                )?;
                (allowed, (!allowed).then_some("Denied by user".to_owned()))
            } else {
                (ask_handler.0, ask_handler.1)
            }
        } else {
            (
                false,
                Some("MCP calls require PermissionManager".to_owned()),
            )
        };
        let started_at = Instant::now();
        let result = if allowed {
            let arguments: serde_json::Value =
                serde_json::from_str(payload).context("MCP arguments must be valid JSON")?;
            let arguments = arguments
                .as_object()
                .context("MCP arguments must be a JSON object")?
                .clone();
            router.call(registered, arguments).await
        } else {
            Ok(toon_table(
                "mcp_denied",
                &["tool", "reason"],
                &[
                    registered.exposed_name.clone(),
                    denial_reason.unwrap_or_else(|| "Denied".to_owned()),
                ],
            ))
        };
        let duration_ms = started_at
            .elapsed()
            .as_millis()
            .try_into()
            .unwrap_or(u64::MAX);
        let output = match result {
            Ok(output) => output,
            Err(error) => {
                span.record("tool.outcome", ToolOutcome::Error.as_str());
                span.record(
                    "tool.duration_ms",
                    i64::try_from(duration_ms).unwrap_or(i64::MAX),
                );
                return self
                    .handle_tool_error(
                        &registered.exposed_name,
                        &effective_payload,
                        error.to_string(),
                        duration_ms,
                        &span,
                    )
                    .instrument(span.clone())
                    .await;
            }
        };
        let post_hook = self
            .hooks
            .dispatch(HookContext {
                event: HookEvent::PostToolUse.as_name().to_owned(),
                tool_name: Some(registered.exposed_name.clone()),
                tool_input: Some(effective_payload),
                tool_output: Some(output.clone()),
                prompt: None,
                subagent_name: None,
                recovery: None,
            })
            .await;
        let mut output = output;
        for reminder in post_hook.reminders {
            output.push_str("\n\nHook reminder (TOON):\n");
            output.push_str(&reminder);
        }
        span.record(
            "tool.outcome",
            if allowed {
                ToolOutcome::Success.as_str()
            } else {
                ToolOutcome::Denied.as_str()
            },
        );
        span.record(
            "tool.duration_ms",
            i64::try_from(duration_ms).unwrap_or(i64::MAX),
        );
        Ok(Self::mcp_execution(
            &registered.exposed_name,
            payload,
            output,
            duration_ms,
            allowed,
        ))
    }

    fn next_failure_attempt(&self, name: &str) -> Result<u32> {
        let mut attempts = self
            .failure_attempts
            .lock()
            .map_err(|error| anyhow::anyhow!("Tool recovery attempt state is poisoned: {error}"))?;
        let attempt = attempts.entry(name.to_owned()).or_default();
        *attempt = attempt.saturating_add(1);
        Ok(*attempt)
    }

    #[cfg(feature = "mcp")]
    fn mcp_execution(
        name: &str,
        input: &str,
        output: String,
        duration_ms: u64,
        succeeded: bool,
    ) -> ToolExecution {
        ToolExecution {
            metrics: ToolExecutionMetrics {
                tool: name.to_owned(),
                duration_ms,
                input_bytes: input.len(),
                estimated_input_tokens: estimated_tokens(input.len()),
                output_bytes: output.len(),
                estimated_output_tokens: estimated_tokens(output.len()),
                succeeded,
            },
            output,
        }
    }

    fn reset_failure_attempts(&self, name: &str) -> Result<()> {
        self.failure_attempts
            .lock()
            .map_err(|error| anyhow::anyhow!("Tool recovery attempt state is poisoned: {error}"))?
            .remove(name);
        Ok(())
    }

    async fn handle_tool_error(
        &self,
        name: &str,
        payload: &str,
        message: String,
        duration_ms: u64,
        span: &tracing::Span,
    ) -> Result<ToolExecution> {
        let attempt = self.next_failure_attempt(name)?;
        let kind = ErrorKind::classify_tool_error(&message);
        let action = self.recovery.tool_action(kind, attempt);
        let outcome = action.outcome();
        let context_toon = toon_table(
            "recovery_context",
            &["tool", "error_kind", "attempt", "action", "outcome"],
            &[
                name.to_owned(),
                kind.as_str().to_owned(),
                attempt.to_string(),
                action.as_str().to_owned(),
                outcome.to_owned(),
            ],
        );
        let diagnostics = crate::hooks::RecoveryDiagnostics {
            error_kind: kind.as_str().to_owned(),
            recoverable: kind.is_recoverable(),
            recovery_action: action.as_str().to_owned(),
            attempt,
            outcome: outcome.to_owned(),
            message: message.clone(),
            context_toon: context_toon.clone(),
        };
        span.record("error.kind", kind.as_str());
        span.record("error.recoverable", kind.is_recoverable());
        span.record("recovery.action", action.as_str());
        span.record("recovery.attempt", i64::from(attempt));
        span.record("recovery.outcome", outcome);
        self.recovery
            .notify(
                &self.hooks,
                HookEvent::Error,
                Some(name.to_owned()),
                diagnostics.clone(),
            )
            .await;
        self.recovery
            .notify(
                &self.hooks,
                HookEvent::Recovery,
                Some(name.to_owned()),
                diagnostics.clone(),
            )
            .await;

        let mut output = toon_table("tool_error", &["error"], std::slice::from_ref(&message));
        output.push('\n');
        output.push_str(&context_toon);
        let post_hook = self
            .hooks
            .dispatch(HookContext {
                event: HookEvent::PostToolUse.as_name().to_owned(),
                tool_name: Some(name.to_owned()),
                tool_input: Some(payload.to_owned()),
                tool_output: Some(output.clone()),
                prompt: None,
                subagent_name: None,
                recovery: Some(diagnostics),
            })
            .await;
        for reminder in post_hook.reminders {
            output.push_str("\n\nHook reminder (TOON):\n");
            output.push_str(&reminder);
        }

        let metrics = ToolExecutionMetrics {
            tool: name.to_owned(),
            duration_ms,
            input_bytes: payload.len(),
            estimated_input_tokens: estimated_tokens(payload.len()),
            output_bytes: output.len(),
            estimated_output_tokens: estimated_tokens(output.len()),
            succeeded: false,
        };
        span.record("output_bytes", metrics.output_bytes);
        span.record("estimated_output_tokens", metrics.estimated_output_tokens);
        span.record("duration_ms", metrics.duration_ms);
        span.record("succeeded", false);
        info!(
            parent: span,
            tool = name,
            duration_ms = metrics.duration_ms,
            input_bytes = metrics.input_bytes,
            estimated_input_tokens = metrics.estimated_input_tokens,
            output_bytes = metrics.output_bytes,
            estimated_output_tokens = metrics.estimated_output_tokens,
            succeeded = false,
            "Tool execution usage"
        );

        if action == RecoveryAction::Escalate {
            anyhow::bail!("Tool '{name}' recovery exhausted after {attempt} failures: {message}");
        }
        Ok(ToolExecution { output, metrics })
    }
}

#[cfg(all(test, feature = "process-tools"))]
mod tests {
    use std::{
        fmt::Write as _,
        fs,
        sync::{Arc, Mutex},
        time::SystemTime,
    };

    use anyhow::{Result, bail};
    use async_openai::types::chat::ChatCompletionTools;
    use async_trait::async_trait;
    use tracing::{Event, Subscriber, field::Visit, instrument::WithSubscriber};
    use tracing_subscriber::{Layer, layer::Context, prelude::*};

    use super::{
        BackgroundTool, BashTool, EditFileTool, GetCronTool, ListCronTool, ManageCronTool,
        MemoryTool, ReadFileTool, ScheduleCronTool, TaskInspectionTool, TaskManagementTool,
        TodoTool, ToolExecutionMetrics, ToolRegistry, ToonTool, WriteFileTool,
    };
    use crate::{
        background::{BackgroundConfig, BackgroundManager},
        cron::{CronAction, CronScheduler, ScheduleSpec, config::CronConfig},
        error_recovery::{ErrorRecoveryConfig, ErrorRecoveryEngine},
        hooks::HookDispatcher,
        memory::NoopMemoryBackend,
        permission::{PermissionBehavior, PermissionManager},
        tasks::NoopTaskBackend,
        tasks::{NaiveTaskSystem, TaskBackend, TaskCreateInput, TaskSystemConfig},
        types::TodoState,
    };

    fn assert_usage(metrics: &ToolExecutionMetrics, name: &str, input: &str, output: &str) {
        assert_eq!(metrics.tool, name);
        assert!(metrics.succeeded);
        assert_eq!(metrics.input_bytes, input.len());
        assert_eq!(metrics.estimated_input_tokens, input.len().div_ceil(4));
        assert_eq!(metrics.output_bytes, output.len());
        assert_eq!(metrics.estimated_output_tokens, output.len().div_ceil(4));
    }

    fn builtin_registry() -> (ToolRegistry, Arc<Mutex<TodoState>>) {
        let state = Arc::new(Mutex::new(TodoState::default()));
        let mut registry = ToolRegistry::new();
        registry.register(BashTool);
        registry.register(ReadFileTool);
        registry.register(WriteFileTool);
        registry.register(EditFileTool);
        registry.register(TodoTool::new(Arc::clone(&state)));
        (registry, state)
    }

    #[test]
    fn openai_definitions_advertise_toon_signatures_without_json_schema() {
        let mut registry = ToolRegistry::new();
        registry.register(BashTool);
        registry.register(ReadFileTool);
        registry.register(TodoTool::new(Arc::new(Mutex::new(TodoState::default()))));
        registry.register(TaskInspectionTool::check(Arc::new(NoopTaskBackend)));
        registry.register(TaskInspectionTool::inspect(Arc::new(NoopTaskBackend)));
        let background = Arc::new(
            BackgroundManager::with_hooks(
                BackgroundConfig::default(),
                Arc::new(HookDispatcher::disabled()),
            )
            .unwrap(),
        );
        registry.register(BackgroundTool::run(Arc::clone(&background)));
        registry.register(BackgroundTool::check(background));
        let cron = Arc::new(
            crate::cron::CronScheduler::with_hooks(
                crate::cron::config::CronConfig::default(),
                Arc::new(HookDispatcher::disabled()),
            )
            .unwrap(),
        );
        registry.register(ScheduleCronTool::new(Arc::clone(&cron)));
        registry.register(ManageCronTool::new(Arc::clone(&cron)));
        registry.register(ListCronTool::new(Arc::clone(&cron)));
        registry.register(GetCronTool::new(cron));
        let tools = registry.openai_tools().unwrap();

        assert_eq!(tools.len(), 11);
        let bash_tool = tools
            .iter()
            .find_map(|tool| match tool {
                ChatCompletionTools::Function(tool) if tool.function.name == "bash" => Some(tool),
                _ => None,
            })
            .expect("Bash function tool should be registered");
        assert!(bash_tool.function.parameters.is_none());
        assert!(
            bash_tool
                .function
                .description
                .as_deref()
                .unwrap()
                .contains("bash[1]{command}:")
        );
        for (name, signature) in [
            (
                "check_tasks",
                "check_tasks[1]{status,ready_only,owner,tag,label,query,limit}:",
            ),
            ("inspect_task", "inspect_task[1]{id}:"),
            ("background_run", "background_run[1]{command}:"),
            ("check_background", "check_background[1]{id}:"),
            (
                "schedule_cron",
                "schedule_cron[1]{action,id,name,schedule}:",
            ),
            ("manage_cron", "manage_cron[1]{action,id}:"),
            ("list_cron", "list_cron[1]{id}:"),
            ("get_cron", "get_cron[1]{id}:"),
        ] {
            assert!(tools.iter().any(|tool| {
                let ChatCompletionTools::Function(tool) = tool else {
                    return false;
                };
                tool.function.name == name
                    && tool.function.parameters.is_none()
                    && tool
                        .function
                        .description
                        .as_deref()
                        .is_some_and(|description| description.contains(signature))
            }));
        }
    }

    #[tokio::test]
    async fn registry_reports_unknown_tools() {
        let registry = ToolRegistry::new();
        let result = registry.dispatch_with_metrics("missing", "").await.unwrap();
        assert!(result.output.contains("Unknown tool 'missing'"));
        assert!(result.output.contains("recovery_context[1]"));
        assert!(!result.metrics.succeeded);
    }

    #[tokio::test]
    async fn permission_denial_prevents_tool_execution() {
        crate::test_telemetry::run_async_test_case(
            "tools::tests::permission_denial_prevents_tool_execution",
            async {
                let permissions_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                    .parent()
                    .unwrap()
                    .join("config/permissions");
                let permissions = Arc::new(Mutex::new(
                    PermissionManager::load(permissions_dir).unwrap(),
                ));
                permissions
                    .lock()
                    .unwrap()
                    .handle_command("/profile strict")
                    .unwrap();
                let mut registry = ToolRegistry::with_permissions_and_hooks(
                    permissions,
                    Arc::new(HookDispatcher::disabled()),
                    Arc::new(ErrorRecoveryEngine::default()),
                );
                registry.register(BashTool);

                let execution = registry
                    .dispatch_with_metrics("bash", r#"{"command":"printf 'should-not-run'"}"#)
                    .await
                    .unwrap();

                assert!(execution.output.contains("Permission denied"));
                assert!(!execution.output.contains("should-not-run"));
                assert!(!execution.metrics.succeeded);
            },
        )
        .await;
    }

    #[tokio::test]
    async fn plan_and_strict_cron_denials_preserve_memory_and_persisted_schedule_state() {
        crate::test_telemetry::run_async_test_case(
            "tools::tests::plan_and_strict_cron_denials_preserve_memory_and_persisted_schedule_state",
            async {
                let permissions_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                    .parent()
                    .unwrap()
                    .join("config/permissions");

                for mode in ["/mode plan", "/profile strict"] {
                    let mut permission_manager =
                        PermissionManager::load(&permissions_dir).unwrap();
                    permission_manager.handle_command(mode).unwrap();
                    let permissions = Arc::new(Mutex::new(permission_manager));

                    let directory = tempfile::tempdir().unwrap();
                    let state_path = directory.path().join("cron.state.ron");
                    let scheduler = Arc::new(
                        CronScheduler::with_hooks(
                            CronConfig {
                                persist_state_path: state_path.clone(),
                                ..CronConfig::default()
                            },
                            Arc::new(HookDispatcher::disabled()),
                        )
                        .unwrap(),
                    );
                    let before = scheduler
                        .create_job(
                            "protected".to_owned(),
                            "Protected schedule".to_owned(),
                            ScheduleSpec::Interval { seconds: 60 },
                            true,
                            "UTC".to_owned(),
                            Some(10),
                            CronAction::Noop,
                        )
                        .unwrap();
                    let persisted_before = std::fs::read(&state_path).unwrap();

                    let mut registry = ToolRegistry::with_permissions_and_hooks(
                        permissions,
                        Arc::new(HookDispatcher::disabled()),
                        Arc::new(ErrorRecoveryEngine::default()),
                    );
                    registry.register(ManageCronTool::new(Arc::clone(&scheduler)));
                    let execution = registry
                        .dispatch_with_metrics(
                            "manage_cron",
                            r#"{"action":"pause","id":"protected"}"#,
                        )
                        .await
                        .unwrap();

                    assert!(
                        execution.output.contains("Permission denied"),
                        "{mode}: {}",
                        execution.output
                    );
                    assert!(!execution.metrics.succeeded);
                    assert_eq!(scheduler.get_job("protected").unwrap().unwrap(), before);
                    assert_eq!(std::fs::read(&state_path).unwrap(), persisted_before);
                }
            },
        )
        .await;
    }

    #[tokio::test]
    async fn background_tools_coexist_with_existing_builtin_tools_concurrently() {
        let storage_dir = std::env::temp_dir().join(format!(
            "background-tool-compat-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let task_config = TaskSystemConfig {
            backend: "naive_task_system".to_owned(),
            storage_dir: storage_dir.clone(),
            list_limit: 20,
            backend_options: Default::default(),
        };
        let backend = Arc::new(NaiveTaskSystem::open(&task_config).unwrap());
        backend
            .create_task(TaskCreateInput {
                id: Some("compat-task".to_owned()),
                subject: "Compatibility task".to_owned(),
                description: "Task backend remains usable".to_owned(),
                ..TaskCreateInput::default()
            })
            .await
            .unwrap();
        let backend: Arc<dyn TaskBackend> = backend;
        let read_path = std::env::temp_dir().join(format!(
            "background-tool-read-{}-{}.txt",
            std::process::id(),
            SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::write(&read_path, "file-read-ready").unwrap();

        let todo_state = Arc::new(Mutex::new(TodoState::default()));
        let manager = Arc::new(
            BackgroundManager::with_hooks(
                BackgroundConfig::default(),
                Arc::new(HookDispatcher::disabled()),
            )
            .unwrap(),
        );
        let mut registry = ToolRegistry::new();
        registry.register(BashTool);
        registry.register(ReadFileTool);
        registry.register(TodoTool::new(Arc::clone(&todo_state)));
        registry.register(MemoryTool::new(Arc::new(NoopMemoryBackend)));
        registry.register(TaskManagementTool::list(Arc::clone(&backend)));
        registry.register(TaskManagementTool::get(Arc::clone(&backend)));
        registry.register(TaskInspectionTool::check(Arc::clone(&backend)));
        registry.register(TaskInspectionTool::inspect(Arc::clone(&backend)));
        registry.register(BackgroundTool::run(Arc::clone(&manager)));
        registry.register(BackgroundTool::check(Arc::clone(&manager)));

        let path_payload = format!("read_file[1]{{path}}:\n{}", read_path.display());
        let (background, bash, file, todo, memory, task_list, task_get) = tokio::join!(
            registry.dispatch_with_metrics(
                "background_run",
                r#"{"command":"printf 'background-ready'"}"#
            ),
            registry.dispatch_with_metrics("bash", r#"{"command":"printf 'sync-ready'"}"#),
            registry.dispatch_with_metrics("read_file", &path_payload),
            registry.dispatch_with_metrics(
                "todo_write",
                "todo_write[1]{id,description,status}:\n1,Shared state remains isolated,Pending"
            ),
            registry.dispatch_with_metrics("memory", r#"{"action":"list"}"#),
            registry.dispatch_with_metrics("task_list", r#"{"limit":5}"#),
            registry.dispatch_with_metrics("task_get", r#"{"id":"compat-task"}"#),
        );

        assert!(background.unwrap().output.contains("background_job[1]"));
        assert!(bash.unwrap().output.contains("sync-ready"));
        assert!(file.unwrap().output.contains("file-read-ready"));
        assert!(
            todo.unwrap()
                .output
                .contains("Shared state remains isolated")
        );
        assert!(memory.unwrap().output.contains("memories[0]"));
        assert!(task_list.unwrap().output.contains("compat-task"));
        assert!(
            task_get
                .unwrap()
                .output
                .contains("Task backend remains usable")
        );
        assert_eq!(todo_state.lock().unwrap().tasks.len(), 1);
        let completed = tokio::time::timeout(std::time::Duration::from_secs(3), async {
            loop {
                if manager
                    .list_background()
                    .unwrap()
                    .iter()
                    .any(|job| job.status.as_str() == "completed")
                {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await;
        assert!(completed.is_ok());
        let background_list = registry
            .dispatch_with_metrics("check_background", "{}")
            .await
            .unwrap();
        assert!(background_list.output.contains("background-ready"));

        let _ = fs::remove_file(read_path);
        let _ = tokio::fs::remove_dir_all(storage_dir).await;
    }

    #[test]
    fn background_permissions_are_mode_aware_and_inspection_is_read_only() {
        let permissions_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .join("config/permissions");
        let mut permissions = PermissionManager::load(&permissions_dir).unwrap();
        assert_eq!(
            permissions.check("background_run", "printf safe").0,
            PermissionBehavior::Ask
        );
        for command in ["/mode plan", "/profile strict"] {
            permissions.handle_command(command).unwrap();
            assert_eq!(
                permissions
                    .check("background_run", r#"{"command":"printf safe"}"#)
                    .0,
                PermissionBehavior::Deny
            );
            assert_eq!(
                permissions.check("check_background", "{}").0,
                PermissionBehavior::Allow
            );
        }
    }

    #[tokio::test]
    async fn bash_executes_command_and_reports_execution_usage() {
        let (registry, _) = builtin_registry();
        let bash_input = r#"{"command":"printf 'bash-tool-ok'"}"#;
        let bash = registry
            .dispatch_with_metrics("bash", bash_input)
            .await
            .unwrap();
        assert!(bash.output.contains("bash-tool-ok"));
        assert!(bash.output.contains("0,"));
        assert_usage(&bash.metrics, "bash", bash_input, &bash.output);
    }

    #[tokio::test]
    async fn dispatch_bounds_large_shell_results_before_context_injection() {
        let (registry, _) = builtin_registry();
        let input = r#"{"command":"printf '%1000000s' x"}"#;
        let execution = registry.dispatch_with_metrics("bash", input).await.unwrap();
        assert!(execution.output.len() <= 64 * 1024);
        assert!(execution.output.contains("[truncated at 64 KiB]"));
        assert_usage(&execution.metrics, "bash", input, &execution.output);
    }

    #[tokio::test]
    async fn read_file_returns_contents_and_reports_execution_usage() {
        let (registry, _) = builtin_registry();
        let file_path = std::env::temp_dir().join(format!(
            "learn-claude-code-read-file-test-{}-{}.txt",
            std::process::id(),
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let file_content = "file-tool-content\n";
        fs::write(&file_path, file_content).unwrap();
        let file_input = serde_json::json!({"path": file_path}).to_string();
        let file = registry
            .dispatch_with_metrics("read_file", &file_input)
            .await
            .unwrap();
        assert!(file.output.contains(file_content.trim_end()));
        assert_usage(&file.metrics, "read_file", &file_input, &file.output);
        fs::remove_file(file_path).unwrap();
    }

    #[tokio::test]
    async fn file_tools_are_available_through_registry_dispatch() {
        let (registry, _) = builtin_registry();
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("dispatch.txt");
        let write_input = serde_json::json!({
            "path": path,
            "content": "before"
        })
        .to_string();
        let written = registry
            .dispatch_with_metrics("write_file", &write_input)
            .await
            .unwrap();
        assert!(written.output.contains("written"));
        assert_usage(
            &written.metrics,
            "write_file",
            &write_input,
            &written.output,
        );

        let edit_input = serde_json::json!({
            "path": path,
            "old_string": "before",
            "new_string": "after"
        })
        .to_string();
        let edited = registry
            .dispatch_with_metrics("edit_file", &edit_input)
            .await
            .unwrap();
        assert!(edited.output.contains("edited"));
        assert_eq!(fs::read_to_string(path).unwrap(), "after");
        assert_usage(&edited.metrics, "edit_file", &edit_input, &edited.output);
    }

    #[tokio::test]
    async fn todo_updates_shared_state_and_reports_execution_usage() {
        let (registry, state) = builtin_registry();
        let todo_input =
            r#"{"tasks":[{"id":1,"description":"Run tool tests","status":"Completed"}]}"#;
        let todo = registry
            .dispatch_with_metrics("todo_write", todo_input)
            .await
            .unwrap();
        assert!(todo.output.contains("1,Run tool tests,Completed"));
        assert_eq!(state.lock().unwrap().tasks.len(), 1);
        assert_usage(&todo.metrics, "todo_write", todo_input, &todo.output);
    }

    #[tokio::test]
    async fn registry_reports_usage_for_future_tools_and_failed_executions() {
        let mut registry = ToolRegistry::new();
        registry.register(ProbeTool {
            fail: false,
            message: "probe failure",
        });
        let input = "probe input";
        let output = registry
            .dispatch_with_metrics("probe", input)
            .await
            .unwrap();
        assert_eq!(output.output, "probe output");
        assert_usage(&output.metrics, "probe", input, "probe output");

        let mut registry = ToolRegistry::new();
        registry.register(ProbeTool {
            fail: true,
            message: "probe failure",
        });
        let failure = registry
            .dispatch_with_metrics("probe", input)
            .await
            .unwrap();
        assert!(!failure.metrics.succeeded);
        assert!(failure.output.contains("tool_error[1]{error}"));
    }

    #[tokio::test]
    async fn tool_errors_feed_toon_correction_then_escalate_after_budget() {
        let mut recovery_config = ErrorRecoveryConfig::default();
        recovery_config.tool.max_attempts = 1;
        let recovery = Arc::new(ErrorRecoveryEngine::new(recovery_config).unwrap());
        let mut registry = ToolRegistry::with_recovery(recovery);
        registry.register(ProbeTool {
            fail: true,
            message: "probe failure",
        });

        let feedback = registry
            .dispatch_with_metrics("probe", "bad input")
            .await
            .unwrap();
        assert!(!feedback.metrics.succeeded);
        assert!(feedback.output.contains("tool_error[1]{error}"));
        assert!(feedback.output.contains("recovery_context[1]"));
        assert!(feedback.output.contains("feedback_injected"));

        let escalated = registry.dispatch_with_metrics("probe", "bad input").await;
        assert!(escalated.is_err());

        let mut parse_config = ErrorRecoveryConfig::default();
        parse_config.parse.max_attempts = 1;
        let mut registry =
            ToolRegistry::with_recovery(Arc::new(ErrorRecoveryEngine::new(parse_config).unwrap()));
        registry.register(ProbeTool {
            fail: true,
            message: "Failed to parse tool arguments",
        });
        let feedback = registry
            .dispatch_with_metrics("probe", "malformed arguments")
            .await
            .unwrap();
        assert!(feedback.output.contains("parse"));
        assert!(feedback.output.contains("feedback_injected"));
    }

    #[tokio::test]
    async fn dispatch_emits_tool_usage_in_a_tracing_span() {
        let _subscriber_lock = crate::test_telemetry::lock_test_subscriber_async().await;
        let captured = Arc::new(Mutex::new(Vec::new()));
        let subscriber = tracing_subscriber::registry().with(CaptureLayer(Arc::clone(&captured)));
        let dispatch = tracing::Dispatch::new(subscriber);
        let mut registry = ToolRegistry::new();
        registry.register(ProbeTool {
            fail: false,
            message: "probe failure",
        });

        registry
            .dispatch_with_metrics("probe", "test input")
            .with_subscriber(dispatch)
            .await
            .unwrap();

        let captured = captured.lock().unwrap();
        assert!(
            captured
                .iter()
                .any(|entry| entry.contains("tool.execution"))
        );
        assert!(
            captured.iter().any(|entry| {
                entry.contains("Tool execution usage")
                    && entry.contains("estimated_input_tokens")
                    && entry.contains("estimated_output_tokens")
                    && entry.contains("duration_ms")
            }),
            "Captured tracing records: {captured:?}"
        );
    }

    #[derive(Clone)]
    struct CaptureLayer(Arc<Mutex<Vec<String>>>);

    impl<S: Subscriber> Layer<S> for CaptureLayer {
        fn on_new_span(
            &self,
            attributes: &tracing::span::Attributes<'_>,
            _id: &tracing::span::Id,
            _context: Context<'_, S>,
        ) {
            self.0
                .lock()
                .unwrap()
                .push(attributes.metadata().name().to_owned());
        }

        fn on_event(&self, event: &Event<'_>, _context: Context<'_, S>) {
            let mut fields = CapturedFields::default();
            event.record(&mut fields);
            self.0.lock().unwrap().push(fields.0);
        }
    }

    #[derive(Default)]
    struct CapturedFields(String);

    impl Visit for CapturedFields {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            let _ = write!(self.0, "{}={value:?};", field.name());
        }
    }

    struct ProbeTool {
        fail: bool,
        message: &'static str,
    }

    #[async_trait]
    impl ToonTool for ProbeTool {
        fn name(&self) -> &'static str {
            "probe"
        }

        fn description(&self) -> &'static str {
            "Test-only probe tool."
        }

        fn parameters_signature(&self) -> &'static str {
            "probe[1]{input}:"
        }

        fn result_signature(&self) -> &'static str {
            "probe_result[1]{output}:"
        }

        async fn execute(&self, _payload: &str) -> Result<String> {
            if self.fail {
                bail!("{}", self.message);
            }
            Ok("probe output".to_owned())
        }
    }
}

#[cfg(all(test, feature = "process-tools", feature = "mcp"))]
mod s20_tests {
    use std::{
        fs,
        sync::{Arc, Mutex, RwLock},
    };

    use opentelemetry::{Value, trace::TracerProvider as _};
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SpanData};
    use s20_tool_refactor::{ToolContext, ToolRisk, ToonToolInput};
    use tracing::instrument::WithSubscriber;
    use tracing_subscriber::prelude::*;

    use crate::{
        error_recovery::ErrorRecoveryEngine,
        hooks::{HookContext, HookDispatcher, HookSubscriber},
        mcp::McpToolRouter,
        permission::PermissionManager,
        tasks::{NoopTaskBackend, TaskBackend},
        teams::worktree::{WorktreeManager, WorktreeManagerConfig},
        tools::{
            BashTool, EditFileTool, ReadFileTool, ShellConfig, ShellExecInput, ShellExecTool,
            ToolRouter, WriteFileTool,
            bash::BashInput,
            file::{EditFileInput, ReadFileInput, WriteFileInput},
        },
    };

    #[test]
    fn macro_generated_spec_and_toon_parity() {
        assert_eq!(BashInput::tool_name(), "bash");
        assert_eq!(BashInput::risk(), ToolRisk::High);
        assert_eq!(BashInput::toon_signature(), "bash[1]{command}:");
        assert_eq!(BashInput::schema_fields().len(), 1);
        assert!(BashInput::schema_fields()[0].required);

        assert_eq!(ReadFileInput::tool_name(), "read_file");
        assert_eq!(ReadFileInput::risk(), ToolRisk::Read);
        assert_eq!(ReadFileInput::toon_signature(), "read_file[1]{path}:");

        assert_eq!(WriteFileInput::tool_name(), "write_file");
        assert_eq!(WriteFileInput::risk(), ToolRisk::Write);
        assert_eq!(
            WriteFileInput::toon_signature(),
            "write_file[1]{path,content}:"
        );

        assert_eq!(EditFileInput::tool_name(), "edit_file");
        assert_eq!(EditFileInput::risk(), ToolRisk::Write);
        assert_eq!(
            EditFileInput::toon_signature(),
            "edit_file[1]{path,old_string,new_string}:"
        );

        assert_eq!(ShellExecInput::tool_name(), "shell_exec");
        assert_eq!(ShellExecInput::risk(), ToolRisk::High);
        assert_eq!(
            ShellExecInput::toon_signature(),
            "shell_exec[1]{command,timeout_secs,worktree_lane}:"
        );
        let shell_fields = ShellExecInput::schema_fields();
        assert_eq!(shell_fields.len(), 3);
        assert!(shell_fields[0].required);
        assert!(!shell_fields[1].required);
        assert!(shell_fields[2].required);
    }

    #[tokio::test]
    async fn unified_router_rejects_invalid_inputs_and_s18_symlink_escapes() {
        let temp = tempfile::tempdir().expect("tempdir");
        let lane_root = temp.path().join("lanes");
        let lane_dir = lane_root.join("lane-a");
        let outside = temp.path().join("outside");
        fs::create_dir_all(&lane_dir).unwrap();
        fs::create_dir_all(&outside).unwrap();
        fs::write(outside.join("secret.txt"), "secret").unwrap();

        #[cfg(unix)]
        std::os::unix::fs::symlink(outside.join("secret.txt"), lane_dir.join("escape.txt"))
            .unwrap();

        let context = ToolContext::default()
            .with_worktree_lane_root(&lane_root)
            .with_worktree_lane("lane-a")
            .with_inference_profile("local_gpu")
            .with_team_id("team-1")
            .with_worker_id("worker-1")
            .with_task_id("task-1")
            .with_attempt(1)
            .with_epoch(2)
            .with_trace_id("trace-abc");

        let mut router = ToolRouter::with_permissions_and_hooks(
            Arc::new(Mutex::new(PermissionManager::allow_all_for_tests())),
            Arc::new(HookDispatcher::disabled()),
            Arc::new(ErrorRecoveryEngine::default()),
        );
        router.register(ReadFileTool);
        router.register(WriteFileTool);
        router.refresh_mcp_tools().await.unwrap();
        router.register(EditFileTool);
        router.register(ShellExecTool::with_context(
            ShellConfig::default(),
            context.clone(),
        ));

        // Invalid input on shell_exec is rejected.
        let bad_shell = router
            .dispatch_with_context(
                "shell_exec",
                r#"{"command":"","worktree_lane":"lane-a"}"#,
                &context,
            )
            .await
            .unwrap();
        assert!(bad_shell.output.contains("recovery_context"));

        // Symlink escape on read_file is rejected by s18 lane containment.
        #[cfg(unix)]
        {
            let escape_read = router
                .dispatch_with_context("read_file", r#"{"path":"escape.txt"}"#, &context)
                .await
                .unwrap();
            assert!(escape_read.output.contains("recovery_context"));
        }
    }

    #[tokio::test]
    async fn strict_and_plan_recheck_across_s17_wakes_for_native_and_mcp() {
        let temp = tempfile::tempdir().expect("tempdir");
        let perms_dir = temp.path().join("permissions");
        fs::create_dir_all(perms_dir.join("profiles/strict")).unwrap();
        fs::write(
            perms_dir.join("default.ron"),
            r#"PermissionDefaults(fallback_mode: Default, active_profile: None, persist_always_allow: false)"#,
        )
        .unwrap();
        fs::write(
            perms_dir.join("write_file.ron"),
            r#"ToolPermissionConfig(tool_name: "write_file", default_behavior: Allow, safety_checks_enabled: false, rules: [])"#,
        )
        .unwrap();
        fs::write(
            perms_dir.join("read_file.ron"),
            r#"ToolPermissionConfig(tool_name: "read_file", default_behavior: Allow, safety_checks_enabled: false, rules: [])"#,
        )
        .unwrap();
        fs::write(
            perms_dir.join("profiles/strict/profile.ron"),
            r#"ProfileConfig(name: "strict", description: "strict", fallback_mode: Plan, enforce_strict_bash_checks: true)"#,
        )
        .unwrap();

        let permissions = Arc::new(Mutex::new(PermissionManager::load(&perms_dir).unwrap()));
        let mcp = Arc::new(McpToolRouter::with_test_tools(
            "ext_unapproved",
            vec![rmcp::model::Tool::new(
                "ping",
                "Ping external server",
                Arc::new(serde_json::Map::new()),
            )],
        ));
        let mut router = ToolRouter::with_mcp(
            Arc::clone(&permissions),
            Arc::new(HookDispatcher::disabled()),
            Arc::new(ErrorRecoveryEngine::default()),
            mcp,
        );
        router.register(ReadFileTool);
        router.register(WriteFileTool);
        router.refresh_mcp_tools().await.unwrap();

        let target_file = temp.path().join("note.txt");
        let write_payload = serde_json::json!({
            "path": target_file.display().to_string(),
            "content": "hello"
        })
        .to_string();

        // Wake 1: Default mode allows WriteFileTool.
        let wake_1 = router.dispatch("write_file", &write_payload).await.unwrap();
        assert!(wake_1.contains("written"));

        // Wake 2 (after s17 Idle): switch to plan mode -> Write tool is denied without caching.
        permissions
            .lock()
            .unwrap()
            .handle_command("/mode plan")
            .unwrap();
        let wake_2 = router.dispatch("write_file", &write_payload).await.unwrap();
        assert!(wake_2.contains("Permission denied for tool 'write_file'"));

        // ReadFileTool remains allowed in plan mode.
        let read_payload = serde_json::json!({
            "path": target_file.display().to_string()
        })
        .to_string();
        let read_ok = router.dispatch("read_file", &read_payload).await.unwrap();
        assert!(read_ok.contains("hello"));

        // Unapproved MCP server is denied.
        let mcp_name = router
            .mcp
            .as_ref()
            .unwrap()
            .registered_tools()
            .unwrap()
            .into_iter()
            .next()
            .expect("registered MCP tool")
            .exposed_name;
        let mcp_denied = router.dispatch(&mcp_name, "{}").await.unwrap();
        assert!(mcp_denied.contains("mcp_denied"));
    }

    #[tokio::test]
    async fn unified_native_and_mcp_routing_respects_supports_tools_and_acp_purity() {
        let mcp = Arc::new(McpToolRouter::with_test_tools(
            "demo",
            vec![rmcp::model::Tool::new(
                "echo",
                "Echo",
                Arc::new(serde_json::Map::new()),
            )],
        ));
        let mut router = ToolRouter::with_mcp(
            Arc::new(Mutex::new(PermissionManager::allow_all_for_tests())),
            Arc::new(HookDispatcher::disabled()),
            Arc::new(ErrorRecoveryEngine::default()),
            mcp,
        );
        router.register(BashTool);
        router.register(ReadFileTool);
        router.refresh_mcp_tools().await.unwrap();

        // supports_tools: true returns OpenAI tool definitions for both native and MCP.
        let enabled = router.openai_tools_for_profile(true).unwrap();
        assert!(enabled.is_some());
        assert!(enabled.unwrap().len() >= 3);

        // supports_tools: false strips OpenAI tools and relies on compact TOON catalog.
        assert!(router.openai_tools_for_profile(false).unwrap().is_none());
        let catalog = router.summary_toon().unwrap();
        assert!(catalog.contains("bash"));
        assert!(catalog.contains("read_file"));
        assert!(catalog.contains("demo"));
        assert!(catalog.contains("echo"));
    }

    #[tokio::test]
    async fn lock_free_hook_dispatcher_reentry_on_router() {
        struct ReentrantSubscriber {
            permissions: Arc<Mutex<PermissionManager>>,
            tasks: Arc<dyn TaskBackend>,
            worktrees: Arc<WorktreeManager>,
        }

        impl HookSubscriber for ReentrantSubscriber {
            fn on_hook(&self, _context: &HookContext) {
                let _p = self.permissions.lock().unwrap();
                let _w = self.worktrees.list_all();
                let _t = self.tasks.as_ref();
            }
        }

        let temp = tempfile::tempdir().expect("tempdir");
        let file_path = temp.path().join("ok.txt");
        fs::write(&file_path, "reentry_ok").unwrap();

        let permissions = Arc::new(Mutex::new(PermissionManager::allow_all_for_tests()));
        let tasks: Arc<dyn TaskBackend> = Arc::new(NoopTaskBackend);
        let hooks = Arc::new(HookDispatcher::disabled());
        let worktrees = Arc::new(
            WorktreeManager::new(
                WorktreeManagerConfig::new(temp.path().join("lanes"), temp.path(), false),
                Arc::clone(&tasks),
                Arc::clone(&hooks),
                Arc::clone(&permissions),
            )
            .unwrap(),
        );
        hooks
            .register_subscriber(Arc::new(ReentrantSubscriber {
                permissions: Arc::clone(&permissions),
                tasks: Arc::clone(&tasks),
                worktrees: Arc::clone(&worktrees),
            }))
            .unwrap();

        let mut router = ToolRouter::with_permissions_and_hooks(
            Arc::clone(&permissions),
            Arc::clone(&hooks),
            Arc::new(ErrorRecoveryEngine::default()),
        );
        router.register(ReadFileTool);

        let payload = serde_json::json!({"path": file_path.display().to_string()}).to_string();
        let output = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            router.dispatch("read_file", &payload),
        )
        .await
        .expect("router hooks must not deadlock")
        .unwrap();
        assert!(output.contains("reentry_ok"));
    }

    #[tokio::test]
    async fn otel_unified_tool_router_emits_required_spans() {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("otel-s20-tests")));

        let temp = tempfile::tempdir().expect("tempdir");
        let file_path = temp.path().join("span.txt");
        fs::write(&file_path, "span_ok").unwrap();

        let context = Arc::new(RwLock::new(
            ToolContext::default()
                .with_worktree_lane("lane-otel")
                .with_inference_profile("iOS_ai_local"),
        ));
        let mut router = ToolRouter::with_permissions_and_hooks(
            Arc::new(Mutex::new(PermissionManager::allow_all_for_tests())),
            Arc::new(HookDispatcher::disabled()),
            Arc::new(ErrorRecoveryEngine::default()),
        )
        .with_context(context);
        router.register(ReadFileTool);

        let payload = serde_json::json!({"path": file_path.display().to_string()}).to_string();
        let execution = router
            .dispatch_with_metrics("read_file", &payload)
            .with_subscriber(subscriber)
            .await
            .unwrap();
        assert!(execution.output.contains("span_ok"));

        provider.force_flush().unwrap();
        let spans = exporter.get_finished_spans().unwrap();
        provider.shutdown().unwrap();

        let span = spans
            .iter()
            .find(|span| span.name.as_ref() == "tool.execution")
            .expect("tool.execution span must be exported");

        assert_attr(span, "tool.name", &Value::String("read_file".into()));
        assert_attr(span, "tool.source", &Value::String("native".into()));
        assert_attr(span, "tool.risk", &Value::String("read".into()));
        assert_attr(span, "tool.outcome", &Value::String("success".into()));
        assert_present(span, "tool.duration_ms");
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

    fn assert_present(span: &SpanData, key: &str) {
        assert!(
            span.attributes.iter().any(|attr| attr.key.as_str() == key),
            "missing span attribute '{key}'"
        );
    }
}
