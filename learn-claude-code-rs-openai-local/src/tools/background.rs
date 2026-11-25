use std::sync::Arc;

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use serde::Deserialize;
use tracing::instrument;

use crate::{
    background::{BackgroundJob, BackgroundManager},
    types::{parse_toon_table, toon_table},
};

use super::ToonTool;

const RUN_COLUMNS: &[&str] = &["command"];
const CHECK_COLUMNS: &[&str] = &["id"];
const JOB_COLUMNS: &[&str] = &[
    "id",
    "status",
    "command",
    "exit_code",
    "duration_ms",
    "timed_out",
    "output_truncated",
    "stdout",
    "stderr",
];

#[derive(Debug, Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct BackgroundToolRequest {
    #[serde(default)]
    command: Option<String>,
    #[serde(default)]
    id: Option<String>,
}

#[derive(Clone, Copy)]
enum BackgroundOperation {
    Run,
    Check,
}

impl BackgroundOperation {
    fn tool_name(self) -> &'static str {
        match self {
            Self::Run => "background_run",
            Self::Check => "check_background",
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Run => "run",
            Self::Check => "check",
        }
    }
}

pub(crate) struct BackgroundTool {
    manager: Arc<BackgroundManager>,
    operation: BackgroundOperation,
}

impl BackgroundTool {
    pub(crate) fn run(manager: Arc<BackgroundManager>) -> Self {
        Self {
            manager,
            operation: BackgroundOperation::Run,
        }
    }

    pub(crate) fn check(manager: Arc<BackgroundManager>) -> Self {
        Self {
            manager,
            operation: BackgroundOperation::Check,
        }
    }

    fn parse(payload: &str, operation: BackgroundOperation) -> Result<BackgroundToolRequest> {
        if payload.trim_start().starts_with('{') {
            let mut request: BackgroundToolRequest =
                serde_json::from_str(payload).context("Invalid JSON background tool arguments")?;
            if matches!(operation, BackgroundOperation::Check)
                && request.id.as_deref().is_some_and(|id| id.trim().is_empty())
            {
                request.id = None;
            }
            return Ok(request);
        }
        if matches!(operation, BackgroundOperation::Check) && payload.trim_end().ends_with(':') {
            return Ok(BackgroundToolRequest::default());
        }
        let (table_name, columns) = match operation {
            BackgroundOperation::Run => ("background_run", RUN_COLUMNS),
            BackgroundOperation::Check => ("check_background", CHECK_COLUMNS),
        };
        let rows = parse_toon_table(payload, table_name, columns)?;
        if rows.len() != 1 {
            bail!("{} expects exactly one TOON row", operation.tool_name());
        }
        let row = rows
            .first()
            .context("Background tool requires one TOON row")?;
        Ok(match operation {
            BackgroundOperation::Run => BackgroundToolRequest {
                command: (!row[0].trim().is_empty()).then(|| row[0].clone()),
                id: None,
            },
            BackgroundOperation::Check => BackgroundToolRequest {
                command: None,
                id: (!row[0].trim().is_empty()).then(|| row[0].clone()),
            },
        })
    }
}

#[async_trait]
impl ToonTool for BackgroundTool {
    fn name(&self) -> &'static str {
        self.operation.tool_name()
    }

    fn description(&self) -> &'static str {
        match self.operation {
            BackgroundOperation::Run => {
                "Start a bounded background shell job. Execution is subject to permissions and returns a job ID."
            }
            BackgroundOperation::Check => {
                "Inspect a background job by ID, or list all retained jobs when id is empty."
            }
        }
    }

    fn parameters_signature(&self) -> &'static str {
        match self.operation {
            BackgroundOperation::Run => "background_run[1]{command}:",
            BackgroundOperation::Check => "check_background[1]{id}:",
        }
    }

    fn result_signature(&self) -> &'static str {
        match self.operation {
            BackgroundOperation::Run => "background_job[1]{id,status}:",
            BackgroundOperation::Check => {
                "background_jobs[N]{id,status,command,exit_code,duration_ms,timed_out,output_truncated,stdout,stderr}:"
            }
        }
    }

    #[instrument(
        name = "tool.background",
        skip(self, payload),
        fields(
            bg.backend = "tokio_process",
            bg.operation = tracing::field::Empty,
            bg.id = tracing::field::Empty,
            bg.count = tracing::field::Empty,
            bg.duration_ms = tracing::field::Empty,
            bg.outcome = tracing::field::Empty
        )
    )]
    async fn execute(&self, payload: &str) -> Result<String> {
        let started_at = std::time::Instant::now();
        let operation = self.operation.name();
        tracing::Span::current().record("bg.operation", operation);
        let request = Self::parse(payload, self.operation)?;
        let output = match self.operation {
            BackgroundOperation::Run => {
                let command = request
                    .command
                    .context("background_run requires a non-empty command")?;
                let job = self.manager.spawn_background(&command).await?;
                tracing::Span::current().record("bg.id", job.id.as_str());
                tracing::Span::current().record("bg.count", 1i64);
                toon_table(
                    "background_job",
                    &["id", "status"],
                    &[job.id, job.status.as_str().to_owned()],
                )
            }
            BackgroundOperation::Check => {
                if let Some(id) = request.id {
                    let job = self
                        .manager
                        .check_background(&id)?
                        .with_context(|| format!("Background job '{id}' was not found"))?;
                    tracing::Span::current().record("bg.id", id.as_str());
                    tracing::Span::current().record("bg.count", 1i64);
                    render_job(&job)
                } else {
                    let jobs = self.manager.list_background()?;
                    tracing::Span::current().record("bg.count", jobs.len());
                    render_jobs(&jobs)
                }
            }
        };
        tracing::Span::current().record("bg.duration_ms", elapsed_ms(started_at));
        tracing::Span::current().record("bg.outcome", "success");
        Ok(output)
    }
}

fn render_job(job: &BackgroundJob) -> String {
    toon_table(
        "background_job",
        JOB_COLUMNS,
        &[
            job.id.clone(),
            job.status.as_str().to_owned(),
            job.command.clone(),
            job.exit_code
                .map_or_else(String::new, |code| code.to_string()),
            job.duration_ms.to_string(),
            job.timed_out.to_string(),
            job.output_truncated.to_string(),
            job.stdout.clone(),
            job.stderr.clone(),
        ],
    )
}

fn render_jobs(jobs: &[BackgroundJob]) -> String {
    let columns = JOB_COLUMNS.join(",");
    if jobs.is_empty() {
        return format!("background_jobs[0]{{{columns}}}:\nNo background jobs.");
    }
    let rows = jobs
        .iter()
        .map(|job| {
            render_job(job)
                .split_once('\n')
                .map(|(_, row)| row.to_owned())
                .unwrap_or_default()
        })
        .collect::<Vec<_>>()
        .join("\n");
    format!("background_jobs[{}]{{{columns}}}:\n{rows}", jobs.len())
}

fn elapsed_ms(started_at: std::time::Instant) -> u64 {
    started_at
        .elapsed()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{Arc, Mutex},
        time::Duration,
    };

    use super::super::ToonTool;
    use crate::{
        background::{BackgroundConfig, BackgroundJobStatus, BackgroundManager},
        error_recovery::ErrorRecoveryEngine,
        hooks::{
            HookConfig, HookContext, HookDispatcher, HookEvent,
            config::{FailureMode, HookBackend, HookMatcher, HookRule},
            dispatcher::{NativeHook, NativeHookRegistry},
            runner::HookResponse,
        },
        permission::PermissionManager,
        tools::ToolRegistry,
    };
    use async_trait::async_trait;

    use super::BackgroundTool;

    #[tokio::test]
    async fn background_tools_accept_toon_and_json_and_report_missing_ids() {
        let manager = Arc::new(
            BackgroundManager::with_hooks(
                BackgroundConfig::default(),
                Arc::new(HookDispatcher::disabled()),
            )
            .unwrap(),
        );
        let run = BackgroundTool::run(Arc::clone(&manager));
        let check = BackgroundTool::check(Arc::clone(&manager));

        let json_output = run
            .execute(r#"{"command":"printf 'json-command'"}"#)
            .await
            .unwrap();
        let json_job = manager
            .list_background()
            .unwrap()
            .into_iter()
            .find(|job| job.command == "printf 'json-command'")
            .unwrap();
        assert!(json_output.contains("background_job[1]{id,status}:"));

        let toon_output = run
            .execute("background_run[1]{command}:\nprintf 'toon-command'")
            .await
            .unwrap();
        let toon_job = manager
            .list_background()
            .unwrap()
            .into_iter()
            .find(|job| job.command == "printf 'toon-command'")
            .unwrap();
        assert!(toon_output.contains(&toon_job.id));

        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if manager
                    .check_background(&json_job.id)
                    .unwrap()
                    .is_some_and(|job| job.status.is_terminal())
                    && manager
                        .check_background(&toon_job.id)
                        .unwrap()
                        .is_some_and(|job| job.status.is_terminal())
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("tool-started background jobs did not finish");

        let checked = check
            .execute(&format!("check_background[1]{{id}}:\n{}", json_job.id))
            .await
            .unwrap();
        assert!(checked.contains("json-command"));
        assert!(checked.contains(BackgroundJobStatus::Completed.as_str()));
        assert!(
            check
                .execute("check_background[1]{id}:")
                .await
                .unwrap()
                .contains("background_jobs[2]")
        );
        assert!(
            check
                .execute(r#"{"id":"missing-background-id"}"#)
                .await
                .is_err()
        );
    }

    #[derive(Clone, Default)]
    struct HookCapture(Arc<Mutex<Vec<HookContext>>>);

    #[async_trait]
    impl NativeHook for HookCapture {
        async fn execute(&self, context: HookContext) -> anyhow::Result<HookResponse> {
            self.0.lock().unwrap().push(context);
            Ok(HookResponse::default())
        }
    }

    #[tokio::test]
    async fn inspection_tool_uses_permission_and_pre_post_hook_pipeline() {
        let permissions_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .join("config/permissions");
        let mut permissions = PermissionManager::load(permissions_dir).unwrap();
        permissions.handle_command("/mode plan").unwrap();

        let captured = Arc::new(Mutex::new(Vec::new()));
        let mut native = NativeHookRegistry::default();
        native.register("capture", HookCapture(Arc::clone(&captured)));
        let rules = [HookEvent::PreToolUse, HookEvent::PostToolUse]
            .into_iter()
            .map(|event| HookRule {
                id: format!("background-{}", event.as_name()),
                name: format!("Capture {}", event.as_name()),
                event,
                matcher: HookMatcher::Glob("check_background".to_owned()),
                timeout_ms: 1000,
                failure_mode: FailureMode::FailOpen,
                backend: HookBackend::Native {
                    name: "capture".to_owned(),
                },
            })
            .collect();
        let hooks = Arc::new(HookDispatcher::from_config(HookConfig { rules }).with_native(native));
        let manager = Arc::new(
            BackgroundManager::with_hooks(BackgroundConfig::default(), Arc::clone(&hooks)).unwrap(),
        );
        let permissions = Arc::new(Mutex::new(permissions));
        let mut registry = ToolRegistry::with_permissions_and_hooks(
            Arc::clone(&permissions),
            hooks,
            Arc::new(ErrorRecoveryEngine::default()),
        );
        registry.register(BackgroundTool::run(Arc::clone(&manager)));
        registry.register(BackgroundTool::check(manager));

        let denied = registry
            .dispatch_with_metrics("background_run", r#"{"command":"printf 'must-not-run'"}"#)
            .await
            .unwrap();
        assert!(!denied.metrics.succeeded);
        assert!(denied.output.contains("Permission denied"));
        let inspected = registry
            .dispatch_with_metrics("check_background", "{}")
            .await
            .unwrap();
        assert!(inspected.metrics.succeeded);
        assert!(inspected.output.contains("background_jobs[0]"));

        let events = captured.lock().unwrap();
        assert!(events.iter().any(|context| {
            context.event == "PreToolUse"
                && context.tool_name.as_deref() == Some("check_background")
        }));
        assert!(events.iter().any(|context| {
            context.event == "PostToolUse"
                && context.tool_name.as_deref() == Some("check_background")
        }));
        assert!(!events.iter().any(|context| {
            context.tool_name.as_deref() == Some("background_run") && context.event == "PostToolUse"
        }));
    }
}
