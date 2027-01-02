use std::{collections::BTreeMap, sync::Arc, time::Instant};

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use serde::Deserialize;
use tracing::instrument;

use crate::{
    tasks::{TaskBackend, TaskCreateInput, TaskFilter, TaskStatus, TaskUpdateInput},
    types::{parse_toon_table, toon_table},
};

const TASK_COLUMNS: &[&str] = &[
    "id",
    "subject",
    "description",
    "status",
    "owner",
    "required_role",
    "blocked_by",
    "priority",
    "tags",
    "metadata",
    "text",
    "limit",
];

#[derive(Debug, Default)]
enum PatchValue<T> {
    #[default]
    Missing,
    Null,
    Value(T),
}

impl<'de, T> Deserialize<'de> for PatchValue<T>
where
    T: Deserialize<'de>,
{
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        Ok(match Option::<T>::deserialize(deserializer)? {
            Some(value) => Self::Value(value),
            None => Self::Null,
        })
    }
}

impl<T> PatchValue<T> {
    fn into_update(self) -> Option<Option<T>> {
        match self {
            Self::Missing => None,
            Self::Null => Some(None),
            Self::Value(value) => Some(Some(value)),
        }
    }

    fn into_value(self) -> Option<T> {
        match self {
            Self::Value(value) => Some(value),
            Self::Missing | Self::Null => None,
        }
    }
}

#[derive(Debug, Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct TaskToolRequest {
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    subject: Option<String>,
    #[serde(default)]
    description: Option<String>,
    #[serde(default)]
    status: Option<TaskStatus>,
    #[serde(default)]
    owner: PatchValue<String>,
    #[serde(default)]
    required_role: PatchValue<String>,
    #[serde(default)]
    blocked_by: Option<Vec<String>>,
    #[serde(default)]
    priority: PatchValue<i32>,
    #[serde(default)]
    tags: Option<Vec<String>>,
    #[serde(default)]
    metadata: Option<BTreeMap<String, String>>,
    #[serde(default)]
    text: Option<String>,
    #[serde(default)]
    limit: Option<usize>,
}

#[derive(Clone, Copy)]
enum TaskOperation {
    Create,
    Get,
    List,
    Update,
    Delete,
}

impl TaskOperation {
    fn name(self) -> &'static str {
        match self {
            Self::Create => "task_create",
            Self::Get => "task_get",
            Self::List => "task_list",
            Self::Update => "task_update",
            Self::Delete => "task_delete",
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Create => "create",
            Self::Get => "get",
            Self::List => "list",
            Self::Update => "update",
            Self::Delete => "delete",
        }
    }
}

pub struct TaskManagementTool {
    backend: Arc<dyn TaskBackend>,
    operation: TaskOperation,
}

impl TaskManagementTool {
    pub fn create(backend: Arc<dyn TaskBackend>) -> Self {
        Self {
            backend,
            operation: TaskOperation::Create,
        }
    }

    pub fn get(backend: Arc<dyn TaskBackend>) -> Self {
        Self {
            backend,
            operation: TaskOperation::Get,
        }
    }

    pub fn list(backend: Arc<dyn TaskBackend>) -> Self {
        Self {
            backend,
            operation: TaskOperation::List,
        }
    }

    pub fn update(backend: Arc<dyn TaskBackend>) -> Self {
        Self {
            backend,
            operation: TaskOperation::Update,
        }
    }

    pub fn delete(backend: Arc<dyn TaskBackend>) -> Self {
        Self {
            backend,
            operation: TaskOperation::Delete,
        }
    }

    fn parse(payload: &str, operation: TaskOperation) -> Result<TaskToolRequest> {
        if payload.trim_start().starts_with('{') {
            return serde_json::from_str(payload).context("Invalid JSON task tool arguments");
        }
        let rows = parse_toon_table(payload, operation.name(), TASK_COLUMNS)?;
        if rows.len() != 1 {
            bail!("{} expects exactly one TOON row", operation.name());
        }
        let row = rows.first().context("Task tool requires one TOON row")?;
        let mut object = serde_json::Map::new();
        for (column, value) in TASK_COLUMNS.iter().zip(row) {
            match *column {
                "status" if !value.is_empty() => {
                    object.insert(column.to_string(), serde_json::Value::String(value.clone()));
                }
                "owner" if value == "~" => {
                    object.insert(column.to_string(), serde_json::Value::Null);
                }
                "owner" if value != "-" && !value.is_empty() => {
                    object.insert(column.to_string(), serde_json::Value::String(value.clone()));
                }
                "required_role" if value == "~" => {
                    object.insert(column.to_string(), serde_json::Value::Null);
                }
                "required_role" if value != "-" && !value.is_empty() => {
                    object.insert(column.to_string(), serde_json::Value::String(value.clone()));
                }
                "blocked_by" | "tags" if !value.is_empty() => {
                    object.insert(
                        column.to_string(),
                        serde_json::from_str(value).with_context(|| {
                            format!("Task {column} must be a JSON string array")
                        })?,
                    );
                }
                "metadata" if !value.is_empty() => {
                    object.insert(
                        column.to_string(),
                        serde_json::from_str(value)
                            .context("Task metadata must be a JSON string map")?,
                    );
                }
                "priority" if value == "~" => {
                    object.insert(column.to_string(), serde_json::Value::Null);
                }
                "priority" | "limit" if !value.is_empty() => {
                    let parsed = value
                        .parse::<i64>()
                        .with_context(|| format!("Task {column} must be an integer"))?;
                    object.insert(column.to_string(), serde_json::Value::Number(parsed.into()));
                }
                _ if !value.is_empty() => {
                    object.insert(column.to_string(), serde_json::Value::String(value.clone()));
                }
                _ => {}
            }
        }
        serde_json::from_value(serde_json::Value::Object(object))
            .context("Invalid TOON task tool arguments")
    }
}

#[async_trait]
impl super::ToonTool for TaskManagementTool {
    fn name(&self) -> &'static str {
        self.operation.name()
    }

    fn description(&self) -> &'static str {
        match self.operation {
            TaskOperation::Create => {
                "Create a durable task with optional owner, tags, metadata and blocked_by dependencies. Inputs may be JSON or one TOON row."
            }
            TaskOperation::Get => {
                "Retrieve a durable task by id as a TOON table. Inputs may be JSON or one TOON row."
            }
            TaskOperation::List => {
                "List durable tasks with optional status, owner, text and tag filters as TOON. Inputs may be JSON or one TOON row."
            }
            TaskOperation::Update => {
                "Update a durable task. Use JSON null to clear owner or priority; TOON uses ~ to clear and - for unchanged. Inputs may be JSON or one TOON row."
            }
            TaskOperation::Delete => {
                "Delete a durable task and remove its dependency references. Inputs may be JSON or one TOON row."
            }
        }
    }

    fn parameters_signature(&self) -> &'static str {
        "task[1]{id,subject,description,status,owner,required_role,blocked_by,priority,tags,metadata,text,limit}:"
    }

    fn result_signature(&self) -> &'static str {
        "tasks[N]{id,subject,description,status,owner,claimed_at,claim_source,claim_role,required_role,blocked_by,blocks,priority,tags,metadata,created_at,updated_at}:"
    }

    #[instrument(name = "tool.task", skip(self, payload), fields(task.backend = %self.backend.backend_name(), task.operation = self.operation.label(), task.id = tracing::field::Empty, task.status = tracing::field::Empty, task.count = tracing::field::Empty, task.duration_ms = tracing::field::Empty, task.outcome = tracing::field::Empty))]
    async fn execute(&self, payload: &str) -> Result<String> {
        let started_at = Instant::now();
        let mut task_id = String::new();
        let mut task_status = String::new();
        let mut task_count = 0_usize;
        let result = async {
            let request = Self::parse(payload, self.operation)?;
            match self.operation {
                TaskOperation::Create => {
                    let subject = request.subject.context("task_create requires subject")?;
                    let task = self
                        .backend
                        .create_task(TaskCreateInput {
                            id: request.id,
                            subject,
                            description: request.description.unwrap_or_default(),
                            status: request.status,
                            owner: request.owner.into_value(),
                            required_role: request.required_role.into_value(),
                            max_attempts: 0,
                            blocked_by: request.blocked_by.unwrap_or_default(),
                            priority: request.priority.into_value(),
                            tags: request.tags.unwrap_or_default(),
                            metadata: request.metadata.unwrap_or_default(),
                        })
                        .await?;
                    task_id = task.id.clone();
                    task_status = task.status.to_string();
                    task_count = 1;
                    Ok(self.backend.format_for_context(&[task]).await?)
                }
                TaskOperation::Get => {
                    let id = request.id.context("task_get requires id")?;
                    task_id = id.clone();
                    let task = self
                        .backend
                        .get_task(&id)
                        .await?
                        .with_context(|| format!("Task '{id}' does not exist"))?;
                    task_status = task.status.to_string();
                    task_count = 1;
                    Ok(self.backend.format_for_context(&[task]).await?)
                }
                TaskOperation::List => {
                    let tasks = self
                        .backend
                        .list_tasks(TaskFilter {
                            status: request.status,
                            owner: request.owner.into_value(),
                            text: request.text,
                            tags: request.tags.unwrap_or_default(),
                            ready_only: false,
                            limit: request.limit,
                        })
                        .await?;
                    task_count = tasks.len();
                    Ok(self.backend.format_for_context(&tasks).await?)
                }
                TaskOperation::Update => {
                    let id = request.id.context("task_update requires id")?;
                    task_id = id.clone();
                    let task = self
                        .backend
                        .update_task(
                            &id,
                            TaskUpdateInput {
                                subject: request.subject,
                                description: request.description,
                                status: request.status,
                                owner: request.owner.into_update(),
                                lease_expires_at: None,
                                attempt_count: None,
                                max_attempts: None,
                                claimed_at: None,
                                claim_source: None,
                                claim_role: None,
                                required_role: request.required_role.into_update(),
                                blocked_by: request.blocked_by,
                                priority: request.priority.into_update(),
                                tags: request.tags,
                                metadata: request.metadata,
                                worktree: None,
                                worktree_state: None,
                                last_worktree: None,
                                closeout: None,
                                binding_epoch: None,
                                binding_attempt: None,
                            },
                        )
                        .await?;
                    task_status = task.status.to_string();
                    task_count = 1;
                    Ok(self.backend.format_for_context(&[task]).await?)
                }
                TaskOperation::Delete => {
                    let id = request.id.context("task_delete requires id")?;
                    task_id = id.clone();
                    let deleted = self.backend.delete_task(&id).await?;
                    task_count = usize::from(deleted);
                    Ok(toon_table(
                        "task_deleted",
                        &["id", "deleted"],
                        &[id, deleted.to_string()],
                    ))
                }
            }
        }
        .await;

        let span = tracing::Span::current();
        span.record("task.id", task_id.as_str());
        span.record("task.status", task_status.as_str());
        span.record("task.count", task_count);
        span.record(
            "task.duration_ms",
            started_at
                .elapsed()
                .as_millis()
                .try_into()
                .unwrap_or(u64::MAX),
        );
        span.record("task.outcome", if result.is_ok() { "ok" } else { "error" });
        if let Err(failure) = &result {
            tracing::error!(
                task.operation = self.operation.label(),
                error = %failure,
                "Task tool operation failed"
            );
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::SystemTime};

    use crate::tasks::{NaiveTaskSystem, TaskBackend, TaskSystemConfig};

    use super::{super::ToonTool, TaskManagementTool};

    fn backend() -> (Arc<dyn TaskBackend>, std::path::PathBuf) {
        let config = TaskSystemConfig {
            storage_dir: std::env::temp_dir().join(format!(
                "task-tool-{}-{}",
                std::process::id(),
                SystemTime::now()
                    .duration_since(SystemTime::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            )),
            ..TaskSystemConfig::default()
        };
        (
            Arc::new(NaiveTaskSystem::open(&config).unwrap()),
            config.storage_dir,
        )
    }

    #[tokio::test]
    async fn create_get_update_list_and_delete_tools_use_toon_and_json() {
        let (backend, path) = backend();
        let create = TaskManagementTool::create(Arc::clone(&backend));
        let created = create
            .execute(
                r#"{"subject":"Persist task","description":"Across sessions","tags":["rust"]}"#,
            )
            .await
            .unwrap();
        assert!(created.contains("tasks[1]{id,subject,description,status"));
        let id = created
            .lines()
            .nth(1)
            .unwrap()
            .split(',')
            .next()
            .unwrap()
            .trim_matches('"')
            .to_owned();

        let update = TaskManagementTool::update(Arc::clone(&backend));
        update
            .execute(&format!(
                r#"{{"id":"{id}","status":"InProgress","owner":"worker"}}"#
            ))
            .await
            .unwrap();
        let get = TaskManagementTool::get(Arc::clone(&backend));
        assert!(
            get.execute(&format!(r#"{{"id":"{id}"}}"#))
                .await
                .unwrap()
                .contains("InProgress")
        );

        let list = TaskManagementTool::list(Arc::clone(&backend));
        assert!(
            list.execute(r#"{"text":"persist"}"#)
                .await
                .unwrap()
                .contains("Persist task")
        );
        let delete = TaskManagementTool::delete(backend);
        assert!(
            delete
                .execute(&format!(r#"{{"id":"{id}"}}"#))
                .await
                .unwrap()
                .contains("true")
        );
        drop(create);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn task_tools_reject_missing_required_fields_and_unknown_ids() {
        let (backend, path) = backend();
        let create = TaskManagementTool::create(Arc::clone(&backend));
        assert!(create.execute("{}").await.is_err());

        let get = TaskManagementTool::get(Arc::clone(&backend));
        let missing = get.execute(r#"{"id":"nonexistent-id"}"#).await;
        assert!(missing.is_err() || missing.unwrap().contains("false"));

        drop(create);
        drop(get);
        std::fs::remove_dir_all(path).unwrap();
    }
}
