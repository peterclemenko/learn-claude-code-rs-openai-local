use std::{str::FromStr, sync::Arc, time::Instant};

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use serde::Deserialize;
use tracing::{error, instrument};

use crate::{
    tasks::{TaskBackend, TaskFilter, TaskItem, TaskStatus},
    types::{parse_toon_table, toon_table},
};

const CHECK_COLUMNS: &[&str] = &[
    "status",
    "ready_only",
    "owner",
    "tag",
    "label",
    "query",
    "limit",
];
const INSPECT_COLUMNS: &[&str] = &["id"];
const TASK_LIST_COLUMNS: &[&str] = &[
    "id",
    "status",
    "priority",
    "subject",
    "blocker_count",
    "owner",
    "tags",
];
const TASK_DETAIL_COLUMNS: &[&str] = &[
    "id",
    "subject",
    "description",
    "status",
    "priority",
    "issue_type",
    "owner",
    "tags",
    "blocked_by",
    "blocks",
    "notes",
    "comments",
    "metadata",
    "created_at",
    "updated_at",
];

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct CheckTasksRequest {
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    ready_only: bool,
    #[serde(default)]
    owner: Option<String>,
    #[serde(default)]
    tag: Option<String>,
    #[serde(default)]
    label: Option<String>,
    #[serde(default)]
    query: Option<String>,
    #[serde(default)]
    limit: Option<usize>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct InspectTaskRequest {
    id: String,
}

#[derive(Clone, Copy)]
enum InspectionOperation {
    Check,
    Inspect,
}

impl InspectionOperation {
    fn name(self) -> &'static str {
        match self {
            Self::Check => "check_tasks",
            Self::Inspect => "inspect_task",
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Check => "list",
            Self::Inspect => "get",
        }
    }

    fn columns(self) -> &'static [&'static str] {
        match self {
            Self::Check => CHECK_COLUMNS,
            Self::Inspect => INSPECT_COLUMNS,
        }
    }
}

pub struct TaskInspectionTool {
    backend: Arc<dyn TaskBackend>,
    operation: InspectionOperation,
}

impl TaskInspectionTool {
    pub fn check(backend: Arc<dyn TaskBackend>) -> Self {
        Self {
            backend,
            operation: InspectionOperation::Check,
        }
    }

    pub fn inspect(backend: Arc<dyn TaskBackend>) -> Self {
        Self {
            backend,
            operation: InspectionOperation::Inspect,
        }
    }

    fn parse<T: for<'de> Deserialize<'de>>(&self, payload: &str) -> Result<T> {
        let payload = payload.trim();
        if payload.starts_with('{') {
            return serde_json::from_str(payload).context("Invalid JSON task inspection arguments");
        }

        let rows = parse_toon_table(payload, self.operation.name(), self.operation.columns())?;
        if rows.len() != 1 {
            bail!("{} expects exactly one TOON row", self.operation.name());
        }
        let row = rows
            .first()
            .context("Task inspection requires one TOON row")?;
        let mut object = serde_json::Map::new();
        for (column, value) in self.operation.columns().iter().zip(row) {
            if value.is_empty() || value == "-" {
                continue;
            }
            let value = match *column {
                "ready_only" => serde_json::Value::Bool(
                    value
                        .parse::<bool>()
                        .with_context(|| "ready_only must be true or false")?,
                ),
                "limit" => {
                    let limit = value
                        .parse::<u64>()
                        .with_context(|| "limit must be a positive integer")?;
                    serde_json::Value::Number(limit.into())
                }
                _ => serde_json::Value::String(value.clone()),
            };
            object.insert((*column).to_owned(), value);
        }
        serde_json::from_value(serde_json::Value::Object(object))
            .context("Invalid TOON task inspection arguments")
    }

    async fn check_tasks(&self, payload: &str) -> Result<(String, usize)> {
        let request: CheckTasksRequest = self.parse(payload)?;
        let status = parse_status(request.status.as_deref())?;
        let list_limit = self.backend.max_list_limit();
        if list_limit == 0 {
            bail!("Configured task list limit must be greater than zero");
        }
        let requested_limit = request.limit.unwrap_or(list_limit);
        if requested_limit == 0 {
            bail!("Task inspection limit must be greater than zero");
        }
        let display_limit = requested_limit.min(list_limit);
        let limit_capped = requested_limit > list_limit;

        let mut tags = Vec::new();
        for tag in [request.tag, request.label].into_iter().flatten() {
            if !tag.trim().is_empty() && !tags.contains(&tag) {
                tags.push(tag);
            }
        }
        let query = request.query.filter(|query| !query.trim().is_empty());
        let mut tasks = self
            .backend
            .list_tasks(TaskFilter {
                status,
                owner: request.owner.clone(),
                text: query.clone(),
                tags: tags.clone(),
                ready_only: request.ready_only,
                limit: Some(list_limit),
            })
            .await?;

        tasks.retain(|task| {
            status.is_none_or(|status| task.status == status)
                && request
                    .owner
                    .as_ref()
                    .is_none_or(|owner| task.owner.as_ref() == Some(owner))
                && query.as_ref().is_none_or(|query| {
                    let query = query.to_lowercase();
                    task.subject.to_lowercase().contains(&query)
                        || task.description.to_lowercase().contains(&query)
                })
                && tags.iter().all(|tag| task.tags.contains(tag))
                && (!request.ready_only
                    || (task.status == TaskStatus::Pending && task.blocked_by.is_empty()))
        });
        tasks.truncate(display_limit);

        let count = tasks.len();
        let message = if count == 0 {
            "No tasks match the requested filters."
        } else if limit_capped {
            "Requested limit was capped at the configured maximum."
        } else {
            ""
        };
        let mut output = toon_table(
            "task_query",
            &[
                "count",
                "limit",
                "max_limit",
                "ready_only",
                "limit_capped",
                "message",
            ],
            &[
                count.to_string(),
                display_limit.to_string(),
                list_limit.to_string(),
                request.ready_only.to_string(),
                limit_capped.to_string(),
                message.to_owned(),
            ],
        );
        output.push('\n');
        output.push_str(&format_task_list(&tasks));
        Ok((output, count))
    }

    async fn inspect_task(&self, id: &str) -> Result<(String, String)> {
        let task = self
            .backend
            .get_task(id)
            .await?
            .with_context(|| format!("Task '{id}' does not exist"))?;
        let status = task.status.to_string();
        Ok((format_task_detail(&task)?, status))
    }
}

#[async_trait]
impl super::ToonTool for TaskInspectionTool {
    fn name(&self) -> &'static str {
        self.operation.name()
    }

    fn description(&self) -> &'static str {
        match self.operation {
            InspectionOperation::Check => {
                "Check and filter tasks by status, readiness, owner, label, query, and limit. Inputs may be JSON or one TOON row."
            }
            InspectionOperation::Inspect => {
                "Inspect a task's complete details, dependencies, metadata, and timestamps by ID. Inputs may be JSON or one TOON row."
            }
        }
    }

    fn parameters_signature(&self) -> &'static str {
        match self.operation {
            InspectionOperation::Check => {
                "check_tasks[1]{status,ready_only,owner,tag,label,query,limit}:"
            }
            InspectionOperation::Inspect => "inspect_task[1]{id}:",
        }
    }

    fn result_signature(&self) -> &'static str {
        match self.operation {
            InspectionOperation::Check => {
                "task_query[1]{count,limit,max_limit,ready_only,limit_capped,message}:\ntasks[N]{id,status,priority,subject,blocker_count,owner,tags}:"
            }
            InspectionOperation::Inspect => {
                "task_detail[1]{id,subject,description,status,priority,issue_type,owner,tags,blocked_by,blocks,notes,comments,metadata,created_at,updated_at}:"
            }
        }
    }

    #[instrument(name = "tool.task_inspection", skip(self, payload), fields(task.backend = %self.backend.backend_name(), task.operation = self.operation.label(), task.id = tracing::field::Empty, task.status = tracing::field::Empty, task.count = tracing::field::Empty, task.duration_ms = tracing::field::Empty, task.outcome = tracing::field::Empty))]
    async fn execute(&self, payload: &str) -> Result<String> {
        let started_at = Instant::now();
        let mut task_id = String::new();
        let mut task_status = String::new();
        let result = match self.operation {
            InspectionOperation::Check => self
                .check_tasks(payload)
                .await
                .map(|(output, count)| (output, count)),
            InspectionOperation::Inspect => {
                let parsed = self.parse::<InspectTaskRequest>(payload);
                match parsed {
                    Ok(request) => {
                        task_id = request.id.clone();
                        match self.inspect_task(&request.id).await {
                            Ok((output, status)) => {
                                task_status = status;
                                Ok((output, 1))
                            }
                            Err(error) => Err(error),
                        }
                    }
                    Err(error) => Err(error),
                }
            }
        };
        let span = tracing::Span::current();
        let (output, count) = match result {
            Ok(result) => result,
            Err(failure) => {
                span.record("task.id", task_id.as_str());
                span.record("task.status", task_status.as_str());
                span.record("task.count", 0_usize);
                span.record(
                    "task.duration_ms",
                    started_at
                        .elapsed()
                        .as_millis()
                        .try_into()
                        .unwrap_or(u64::MAX),
                );
                span.record("task.outcome", "error");
                error!(
                    task.backend = %self.backend.backend_name(),
                    task.operation = self.operation.label(),
                    task.id = task_id.as_str(),
                    error = %failure,
                    "Task inspection failed"
                );
                return Err(failure);
            }
        };
        span.record("task.id", task_id.as_str());
        span.record("task.status", task_status.as_str());
        span.record("task.count", count);
        span.record(
            "task.duration_ms",
            started_at
                .elapsed()
                .as_millis()
                .try_into()
                .unwrap_or(u64::MAX),
        );
        span.record("task.outcome", "ok");
        Ok(output)
    }
}

fn parse_status(status: Option<&str>) -> Result<Option<TaskStatus>> {
    let Some(status) = status else {
        return Ok(None);
    };
    match status.trim().to_ascii_lowercase().as_str() {
        "" | "all" => Ok(None),
        "open" => Ok(Some(TaskStatus::Pending)),
        "closed" => Ok(Some(TaskStatus::Completed)),
        "deferred" => Ok(Some(TaskStatus::Cancelled)),
        _ => TaskStatus::from_str(status).map(Some),
    }
}

fn priority_label(priority: Option<i32>) -> String {
    priority.map_or_else(String::new, |priority| {
        if (0..=4).contains(&priority) {
            format!("P{priority}")
        } else {
            priority.to_string()
        }
    })
}

fn format_task_list(tasks: &[TaskItem]) -> String {
    let rows = tasks
        .iter()
        .map(|task| {
            vec![
                task.id.clone(),
                task.status.to_string(),
                priority_label(task.priority),
                task.subject.clone(),
                task.blocked_by.len().to_string(),
                task.owner.clone().unwrap_or_default(),
                task.tags.join(";"),
            ]
        })
        .collect::<Vec<_>>();
    let mut output = format!("tasks[{}]{{{}}}:", rows.len(), TASK_LIST_COLUMNS.join(","));
    for row in rows {
        output.push('\n');
        output.push_str(
            &row.iter()
                .map(|value| crate::types::toon_string(value))
                .collect::<Vec<_>>()
                .join(","),
        );
    }
    output
}

fn format_task_detail(task: &TaskItem) -> Result<String> {
    let metadata =
        serde_json::to_string(&task.metadata).context("Failed to encode task metadata")?;
    let values = [
        task.id.clone(),
        task.subject.clone(),
        task.description.clone(),
        task.status.to_string(),
        priority_label(task.priority),
        task.metadata.get("issue_type").cloned().unwrap_or_default(),
        task.owner.clone().unwrap_or_default(),
        task.tags.join(";"),
        task.blocked_by.join(";"),
        task.blocks.join(";"),
        task.metadata.get("notes").cloned().unwrap_or_default(),
        task.metadata.get("comments").cloned().unwrap_or_default(),
        metadata,
        task.created_at.clone(),
        task.updated_at.clone(),
    ];
    Ok(toon_table("task_detail", TASK_DETAIL_COLUMNS, &values))
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeMap,
        path::PathBuf,
        sync::{Arc, Mutex},
        time::{SystemTime, UNIX_EPOCH},
    };

    use async_trait::async_trait;
    use opentelemetry::{Value, trace::TracerProvider as _};
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
    use tracing::instrument::WithSubscriber;
    use tracing_subscriber::prelude::*;

    use crate::{
        error_recovery::ErrorRecoveryEngine,
        hooks::{
            HookConfig, HookContext, HookDispatcher, HookEvent,
            config::{FailureMode, HookBackend, HookMatcher, HookRule},
            dispatcher::{NativeHook, NativeHookRegistry},
            runner::HookResponse,
        },
        permission::{PermissionBehavior, PermissionManager},
        tasks::{TaskBackend, TaskCreateInput, TaskRegistry, TaskSystemConfig},
        tools::{ToolRegistry, ToonTool},
    };

    use super::TaskInspectionTool;

    fn config(backend: &str, list_limit: usize) -> (TaskSystemConfig, PathBuf) {
        let path = std::env::temp_dir().join(format!(
            "task-inspection-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        (
            TaskSystemConfig {
                backend: backend.to_owned(),
                storage_dir: path.clone(),
                list_limit,
                backend_options: BTreeMap::new(),
            },
            path,
        )
    }

    async fn backend(backend_name: &str, limit: usize) -> (Arc<dyn TaskBackend>, PathBuf) {
        let (config, path) = config(backend_name, limit);
        (TaskRegistry::new().build(&config).unwrap(), path)
    }

    async fn create(
        backend: &Arc<dyn TaskBackend>,
        subject: &str,
        description: &str,
        tags: &[&str],
        blocked_by: Vec<String>,
    ) -> crate::tasks::TaskItem {
        backend
            .create_task(TaskCreateInput {
                subject: subject.to_owned(),
                description: description.to_owned(),
                tags: tags.iter().map(|tag| (*tag).to_owned()).collect(),
                blocked_by,
                priority: Some(1),
                owner: Some("worker".to_owned()),
                metadata: BTreeMap::from([
                    ("issue_type".to_owned(), "feature".to_owned()),
                    ("notes".to_owned(), "keep the migration safe".to_owned()),
                    ("custom".to_owned(), "metadata-value".to_owned()),
                ]),
                ..TaskCreateInput::default()
            })
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn inspection_filters_and_details_work_for_each_persistent_backend() {
        for backend_name in ["naive_task_system", "beads_ron"] {
            let (backend, path) = backend(backend_name, 10).await;
            let blocker = create(
                &backend,
                "Rust blocker",
                "Build prerequisite",
                &["infra"],
                vec![],
            )
            .await;
            let ready = create(
                &backend,
                "Rust guide",
                "Ready documentation",
                &["rust"],
                vec![],
            )
            .await;
            let blocked = create(
                &backend,
                "Rust blocked item",
                "Waits for the blocker",
                &["rust"],
                vec![blocker.id.clone()],
            )
            .await;

            let check = TaskInspectionTool::check(Arc::clone(&backend));
            let output = check
                .execute(
                    r#"{"status":"open","ready_only":true,"tag":"rust","query":"Rust","limit":5}"#,
                )
                .await
                .unwrap();
            assert!(
                output.contains("tasks[1]{id,status,priority,subject,blocker_count,owner,tags}")
            );
            assert!(output.contains("Rust guide"));
            assert!(output.contains(&ready.id));
            assert!(!output.contains("Rust blocked item"));

            let filtered = check
                .execute(r#"{"label":"rust","query":"Rust","limit":1}"#)
                .await
                .unwrap();
            assert!(filtered.contains("tasks[1]{"));
            assert!(filtered.contains("Rust guide") || filtered.contains("Rust blocked item"));

            let toon_filter = crate::types::toon_table(
                "check_tasks",
                &[
                    "status",
                    "ready_only",
                    "owner",
                    "tag",
                    "label",
                    "query",
                    "limit",
                ],
                &[
                    "open".to_owned(),
                    "true".to_owned(),
                    "worker".to_owned(),
                    "rust".to_owned(),
                    String::new(),
                    "guide".to_owned(),
                    "1".to_owned(),
                ],
            );
            let toon_output = check.execute(&toon_filter).await.unwrap();
            assert!(toon_output.contains(&ready.id));

            let detail = TaskInspectionTool::inspect(Arc::clone(&backend))
                .execute(&crate::types::toon_table(
                    "inspect_task",
                    &["id"],
                    std::slice::from_ref(&blocked.id),
                ))
                .await
                .unwrap();
            assert!(detail.contains("Waits for the blocker"));
            assert!(detail.contains(&blocker.id));
            assert!(detail.contains("metadata-value"));
            assert!(detail.contains("keep the migration safe"));
            assert!(detail.contains("feature"));
            assert!(detail.contains("Rust blocked item"));

            if backend_name == "beads_ron" {
                let default_type = backend
                    .create_task(TaskCreateInput {
                        subject: "Default type bead".to_owned(),
                        description: "Uses the Beads task type by default".to_owned(),
                        ..TaskCreateInput::default()
                    })
                    .await
                    .unwrap();
                let default_detail = TaskInspectionTool::inspect(Arc::clone(&backend))
                    .execute(&serde_json::json!({"id": default_type.id}).to_string())
                    .await
                    .unwrap();
                assert!(
                    default_detail
                        .lines()
                        .nth(1)
                        .is_some_and(|row| row.split(',').any(|cell| cell == "\"task\""))
                );
            }
            std::fs::remove_dir_all(path).unwrap();
        }
    }

    #[tokio::test]
    async fn inspection_reports_empty_and_missing_tasks_on_noop_backend() {
        let (backend, _) = backend("noop", 10).await;
        let list = TaskInspectionTool::check(Arc::clone(&backend))
            .execute(r#"{"ready_only":true}"#)
            .await
            .unwrap();
        assert!(list.contains("No tasks match the requested filters."));
        assert!(list.contains("tasks[0]{id,status,priority,subject,blocker_count,owner,tags}:"));
        let signature = TaskInspectionTool::check(Arc::clone(&backend)).result_signature();
        assert!(signature.contains("task_query[1]{"));
        assert!(signature.contains("tasks[N]{"));
        let missing = TaskInspectionTool::inspect(backend)
            .execute(r#"{"id":"missing"}"#)
            .await
            .unwrap_err();
        assert!(missing.to_string().contains("does not exist"));
    }

    #[tokio::test]
    async fn configured_list_limit_caps_task_inspection_results() {
        let (backend, path) = backend("naive_task_system", 2).await;
        for subject in ["first task", "second task", "third task"] {
            create(&backend, subject, "A description", &[], vec![]).await;
        }
        let output = TaskInspectionTool::check(backend)
            .execute(r#"{"limit":99}"#)
            .await
            .unwrap();
        assert!(output.contains("limit_capped"));
        assert!(output.contains("true"));
        assert!(output.contains("\"2\",\"2\""));
        assert!(output.contains("tasks[2]{"));
        std::fs::remove_dir_all(path).unwrap();
    }

    #[derive(Clone, Default)]
    struct HookCapture {
        contexts: Arc<Mutex<Vec<HookContext>>>,
    }

    #[async_trait]
    impl NativeHook for HookCapture {
        async fn execute(&self, context: HookContext) -> anyhow::Result<HookResponse> {
            self.contexts.lock().unwrap().push(context);
            Ok(HookResponse::default())
        }
    }

    #[tokio::test]
    async fn otel_task_inspection_uses_permissions_hooks_and_emits_span() {
        let _subscriber_lock = crate::test_telemetry::lock_test_subscriber();
        let permissions_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .join("config/permissions");
        let mut permissions = PermissionManager::load(permissions_dir).unwrap();
        assert_eq!(
            permissions.check("check_tasks", "{}").0,
            PermissionBehavior::Allow
        );
        assert_eq!(
            permissions.check("inspect_task", r#"{"id":"x"}"#).0,
            PermissionBehavior::Allow
        );
        permissions.handle_command("/profile strict").unwrap();
        assert_eq!(
            permissions.check("check_tasks", "{}").0,
            PermissionBehavior::Allow
        );
        assert_eq!(
            permissions.check("inspect_task", r#"{"id":"x"}"#).0,
            PermissionBehavior::Allow
        );

        let capture = HookCapture::default();
        let contexts = Arc::clone(&capture.contexts);
        let mut native = NativeHookRegistry::default();
        native.register("capture", capture);
        let rules = [HookEvent::PreToolUse, HookEvent::PostToolUse]
            .into_iter()
            .map(|event| HookRule {
                id: format!("capture-{}", event.as_name()),
                name: format!("Capture {}", event.as_name()),
                event,
                matcher: HookMatcher::All,
                timeout_ms: 1000,
                failure_mode: FailureMode::FailOpen,
                backend: HookBackend::Native {
                    name: "capture".to_owned(),
                },
            })
            .collect();
        let hooks = Arc::new(HookDispatcher::from_config(HookConfig { rules }).with_native(native));
        let (backend, _) = backend("noop", 10).await;
        let permissions = Arc::new(Mutex::new(permissions));
        let mut registry = ToolRegistry::with_permissions_and_hooks(
            Arc::clone(&permissions),
            hooks,
            Arc::new(ErrorRecoveryEngine::default()),
        );
        registry.register(TaskInspectionTool::check(Arc::clone(&backend)));
        registry.register(TaskInspectionTool::inspect(backend));

        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let make_subscriber = || {
            tracing_subscriber::registry().with(
                tracing_opentelemetry::layer()
                    .with_tracer(provider.tracer("task-inspection-tests")),
            )
        };
        let output = registry
            .dispatch("check_tasks", r#"{"ready_only":true}"#)
            .with_subscriber(make_subscriber())
            .await
            .unwrap();
        assert!(output.contains("No tasks match"));
        let output = registry
            .dispatch("inspect_task", r#"{"id":"missing"}"#)
            .with_subscriber(make_subscriber())
            .await
            .unwrap();
        assert!(output.contains("does not exist"));

        let captured = contexts.lock().unwrap();
        assert!(
            captured.iter().any(|context| context.event == "PreToolUse")
                && captured
                    .iter()
                    .any(|context| context.event == "PostToolUse")
        );
        drop(captured);

        provider.force_flush().unwrap();
        let spans = exporter.get_finished_spans().unwrap();
        provider.shutdown().unwrap();
        let list_span = spans
            .iter()
            .find(|span| {
                span.name.as_ref() == "tool.task_inspection"
                    && span.attributes.iter().any(|attribute| {
                        attribute.key.as_str() == "task.operation"
                            && matches!(&attribute.value, Value::String(value) if value.as_str() == "list")
                    })
            })
            .expect("task list inspection OpenTelemetry span");
        let list_attribute = |name: &str| {
            list_span
                .attributes
                .iter()
                .find(|attribute| attribute.key.as_str() == name)
                .map(|attribute| &attribute.value)
        };
        assert!(matches!(
            list_attribute("task.backend"),
            Some(Value::String(value)) if value.as_str() == "noop"
        ));
        assert!(matches!(
            list_attribute("task.operation"),
            Some(Value::String(value)) if value.as_str() == "list"
        ));
        assert!(list_attribute("task.count").is_some());
        assert!(list_attribute("task.duration_ms").is_some());
        assert!(matches!(
            list_attribute("task.outcome"),
            Some(Value::String(value)) if value.as_str() == "ok"
        ));
        let inspect_span = spans
            .iter()
            .find(|span| {
                span.name.as_ref() == "tool.task_inspection"
                    && span.attributes.iter().any(|attribute| {
                        attribute.key.as_str() == "task.operation"
                            && matches!(&attribute.value, Value::String(value) if value.as_str() == "get")
                    })
            })
            .expect("missing-task inspection OpenTelemetry span");
        assert!(inspect_span.attributes.iter().any(|attribute| {
            attribute.key.as_str() == "task.id"
                && matches!(&attribute.value, Value::String(value) if value.as_str() == "missing")
        }));
        assert!(inspect_span.attributes.iter().any(|attribute| {
            attribute.key.as_str() == "task.outcome"
                && matches!(&attribute.value, Value::String(value) if value.as_str() == "error")
        }));
    }
}
