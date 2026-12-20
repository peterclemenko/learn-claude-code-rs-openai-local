mod beads_ron;
mod naive_task_system;

pub mod config;
pub mod registry;

use std::{collections::BTreeMap, str::FromStr, sync::Arc, time::Instant};

use anyhow::{Result, bail};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tracing::{error, info, instrument};

use crate::{
    hooks::{HookContext, HookDecision, HookDispatcher, HookEvent},
    types::toon_table,
};

pub use beads_ron::{
    BeadEdge, BeadEdgeType, BeadGraphStore, BeadRecord, BeadStatus, BeadsRonTaskSystem,
};
pub use config::TaskSystemConfig;
pub use naive_task_system::{NaiveTaskSystem, NoopTaskBackend};
pub use registry::{
    TaskRegistry, build_task_system_from_config, register_task_backend,
    register_task_backend_with_validator,
};

pub type TaskError = anyhow::Error;
pub type TaskResult<T> = Result<T>;

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
pub enum TaskStatus {
    Pending,
    InProgress,
    Completed,
    Blocked,
    Cancelled,
    Failed,
    Quarantined,
}

impl TaskStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "Pending",
            Self::InProgress => "InProgress",
            Self::Completed => "Completed",
            Self::Blocked => "Blocked",
            Self::Cancelled => "Cancelled",
            Self::Failed => "Failed",
            Self::Quarantined => "Quarantined",
        }
    }
}

impl std::fmt::Display for TaskStatus {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl FromStr for TaskStatus {
    type Err = TaskError;

    fn from_str(status: &str) -> TaskResult<Self> {
        match status.trim().to_ascii_lowercase().as_str() {
            "pending" => Ok(Self::Pending),
            "inprogress" | "in_progress" => Ok(Self::InProgress),
            "completed" => Ok(Self::Completed),
            "blocked" => Ok(Self::Blocked),
            "cancelled" | "canceled" => Ok(Self::Cancelled),
            "failed" => Ok(Self::Failed),
            "quarantined" => Ok(Self::Quarantined),
            _ => bail!("Unknown task status '{status}'"),
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct TaskRecord {
    pub id: String,
    pub subject: String,
    pub description: String,
    pub status: TaskStatus,
    #[serde(default)]
    pub worktree: Option<String>,
    #[serde(default)]
    pub worktree_state: Option<String>,
    #[serde(default)]
    pub last_worktree: Option<String>,
    #[serde(default)]
    pub closeout: Option<String>,
    #[serde(default)]
    pub binding_epoch: u64,
    #[serde(default)]
    pub binding_attempt: u32,
    #[serde(default)]
    pub blocked_by: Vec<String>,
    #[serde(default)]
    pub blocks: Vec<String>,
    #[serde(default)]
    pub owner: Option<String>,
    #[serde(default)]
    pub claimed_at: Option<String>,
    #[serde(default)]
    pub lease_expires_at: Option<String>,
    #[serde(default)]
    pub claim_source: Option<String>,
    #[serde(default)]
    pub claim_role: Option<String>,
    #[serde(default)]
    pub required_role: Option<String>,
    #[serde(default)]
    pub max_attempts: u32,
    #[serde(default)]
    pub attempt_count: u32,
    #[serde(default)]
    pub priority: Option<i32>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub metadata: BTreeMap<String, String>,
    pub created_at: String,
    pub updated_at: String,
}

pub type TaskItem = TaskRecord;

#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
pub struct TaskFilter {
    #[serde(default)]
    pub status: Option<TaskStatus>,
    #[serde(default)]
    pub owner: Option<String>,
    #[serde(default)]
    pub text: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub ready_only: bool,
    #[serde(default)]
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
pub struct TaskQuery {
    #[serde(default)]
    pub filter: TaskFilter,
    #[serde(default)]
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
pub struct TaskCreateInput {
    /// Optional caller-specified ID; persistent backends generate one if omitted.
    #[serde(default)]
    pub id: Option<String>,
    pub subject: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub status: Option<TaskStatus>,
    #[serde(default)]
    pub owner: Option<String>,
    #[serde(default)]
    pub required_role: Option<String>,
    #[serde(default)]
    pub max_attempts: u32,
    #[serde(default)]
    pub blocked_by: Vec<String>,
    #[serde(default)]
    pub priority: Option<i32>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub metadata: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
pub struct TaskUpdateInput {
    #[serde(default)]
    pub subject: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub status: Option<TaskStatus>,
    #[serde(default)]
    pub owner: Option<Option<String>>,
    #[serde(default)]
    pub claimed_at: Option<Option<String>>,
    #[serde(default)]
    pub claim_source: Option<Option<String>>,
    #[serde(default)]
    pub claim_role: Option<Option<String>>,
    #[serde(default)]
    pub required_role: Option<Option<String>>,
    #[serde(default)]
    pub lease_expires_at: Option<Option<String>>,
    #[serde(default)]
    pub worktree: Option<Option<String>>,
    #[serde(default)]
    pub worktree_state: Option<Option<String>>,
    #[serde(default)]
    pub last_worktree: Option<Option<String>>,
    #[serde(default)]
    pub closeout: Option<Option<String>>,
    #[serde(default)]
    pub binding_epoch: Option<u64>,
    #[serde(default)]
    pub binding_attempt: Option<u32>,
    #[serde(default)]
    pub attempt_count: Option<u32>,
    #[serde(default)]
    pub max_attempts: Option<u32>,
    #[serde(default)]
    pub blocked_by: Option<Vec<String>>,
    #[serde(default)]
    pub priority: Option<Option<i32>>,
    #[serde(default)]
    pub tags: Option<Vec<String>>,
    #[serde(default)]
    pub metadata: Option<BTreeMap<String, String>>,
}

#[async_trait]
pub trait TaskBackend: Send + Sync {
    fn backend_name(&self) -> &str;
    fn max_list_limit(&self) -> usize {
        100
    }
    async fn create_task(&self, input: TaskCreateInput) -> TaskResult<TaskItem>;
    async fn get_task(&self, id: &str) -> TaskResult<Option<TaskItem>>;
    async fn update_task(&self, id: &str, update: TaskUpdateInput) -> TaskResult<TaskItem>;
    async fn delete_task(&self, id: &str) -> TaskResult<bool>;
    async fn list_tasks(&self, filter: TaskFilter) -> TaskResult<Vec<TaskItem>>;

    async fn renew_task_lease(
        &self,
        id: &str,
        owner: &str,
        lease_secs: u64,
    ) -> TaskResult<Option<TaskItem>> {
        let Some(mut task) = self.get_task(id).await? else {
            return Ok(None);
        };
        if task.owner.as_deref() != Some(owner) {
            return Ok(None);
        }
        let expires = chrono::Utc::now()
            + chrono::Duration::seconds(lease_secs.try_into().unwrap_or(i64::MAX));
        task.lease_expires_at = Some(expires.to_rfc3339_opts(chrono::SecondsFormat::Millis, true));
        Ok(Some(
            self.update_task(
                id,
                TaskUpdateInput {
                    lease_expires_at: Some(Some(task.lease_expires_at.clone().unwrap())),
                    ..Default::default()
                },
            )
            .await?,
        ))
    }

    async fn quarantine_task(&self, id: &str) -> TaskResult<Option<TaskItem>> {
        let Some(_task) = self.get_task(id).await? else {
            return Ok(None);
        };
        Ok(Some(
            self.update_task(
                id,
                TaskUpdateInput {
                    status: Some(TaskStatus::Quarantined),
                    owner: Some(None),
                    lease_expires_at: Some(None),
                    ..Default::default()
                },
            )
            .await?,
        ))
    }

    async fn claim_task(
        &self,
        id: &str,
        agent_id: &str,
        role: &str,
        claim_source: &str,
    ) -> TaskResult<Option<TaskItem>> {
        let Some(task) = self.get_task(id).await? else {
            return Ok(None);
        };
        if task.status != TaskStatus::Pending
            || !task.blocked_by.is_empty()
            || task.owner.is_some()
            || task
                .required_role
                .as_deref()
                .is_some_and(|required| required != role)
        {
            return Ok(None);
        }
        let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        Ok(Some(
            self.update_task(
                id,
                TaskUpdateInput {
                    owner: Some(Some(agent_id.to_owned())),
                    claimed_at: Some(Some(now)),
                    claim_source: Some(Some(claim_source.to_owned())),
                    claim_role: Some(Some(role.to_owned())),
                    ..Default::default()
                },
            )
            .await?,
        ))
    }

    async fn auto_claim_task(&self, agent_id: &str, role: &str) -> TaskResult<Option<TaskItem>> {
        let ready = self
            .list_tasks(TaskFilter {
                status: Some(TaskStatus::Pending),
                ready_only: true,
                limit: Some(self.max_list_limit()),
                ..Default::default()
            })
            .await?;
        for task in ready {
            let lease_expired = task
                .lease_expires_at
                .as_deref()
                .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
                .is_some_and(|expires| expires <= chrono::Utc::now().fixed_offset());
            if (task.owner.is_none() || lease_expired)
                && task
                    .required_role
                    .as_deref()
                    .is_none_or(|required| required == role)
            {
                if let Some(claimed) = self.claim_task(&task.id, agent_id, role, "auto").await? {
                    return Ok(Some(claimed));
                }
            }
        }
        Ok(None)
    }

    async fn format_for_context(&self, tasks: &[TaskItem]) -> TaskResult<String> {
        Ok(format_tasks_as_toon(tasks))
    }

    async fn health_check(&self) -> TaskResult<()>;
}

pub fn format_tasks_as_toon(tasks: &[TaskItem]) -> String {
    let columns = "id,subject,description,status,owner,claimed_at,lease_expires_at,claim_source,claim_role,required_role,attempt_count,max_attempts,worktree,worktree_state,last_worktree,closeout,binding_epoch,binding_attempt,blocked_by,blocks,priority,tags,metadata,created_at,updated_at";
    let header = format!("tasks[{}]{{{columns}}}:", tasks.len());
    if tasks.is_empty() {
        return header;
    }
    let rows = tasks
        .iter()
        .map(|task| {
            [
                task.id.clone(),
                task.subject.clone(),
                task.description.clone(),
                task.status.to_string(),
                task.owner.clone().unwrap_or_default(),
                task.claimed_at.clone().unwrap_or_default(),
                task.lease_expires_at.clone().unwrap_or_default(),
                task.claim_source.clone().unwrap_or_default(),
                task.claim_role.clone().unwrap_or_default(),
                task.required_role.clone().unwrap_or_default(),
                task.attempt_count.to_string(),
                task.max_attempts.to_string(),
                task.worktree.clone().unwrap_or_default(),
                task.worktree_state.clone().unwrap_or_default(),
                task.last_worktree.clone().unwrap_or_default(),
                task.closeout.clone().unwrap_or_default(),
                task.binding_epoch.to_string(),
                task.binding_attempt.to_string(),
                task.blocked_by.join(";"),
                task.blocks.join(";"),
                task.priority
                    .map_or_else(String::new, |value| value.to_string()),
                task.tags.join(";"),
                task.metadata
                    .iter()
                    .map(|(key, value)| format!("{key}={value}"))
                    .collect::<Vec<_>>()
                    .join(";"),
                task.created_at.clone(),
                task.updated_at.clone(),
            ]
            .iter()
            .map(|value| crate::types::toon_string(value))
            .collect::<Vec<_>>()
            .join(",")
        })
        .collect::<Vec<_>>()
        .join("\n");
    format!("{header}\n{rows}")
}

#[cfg(test)]
pub(crate) fn observed_backend(inner: Arc<dyn TaskBackend>) -> Arc<dyn TaskBackend> {
    let list_limit = inner.max_list_limit();
    observed_backend_with_limit(inner, list_limit)
}

pub(crate) fn observed_backend_with_limit(
    inner: Arc<dyn TaskBackend>,
    list_limit: usize,
) -> Arc<dyn TaskBackend> {
    Arc::new(ObservedTaskBackend { inner, list_limit })
}

pub(crate) fn hooked_backend(
    inner: Arc<dyn TaskBackend>,
    hooks: Arc<HookDispatcher>,
) -> Arc<dyn TaskBackend> {
    Arc::new(HookedTaskBackend { inner, hooks })
}

struct ObservedTaskBackend {
    inner: Arc<dyn TaskBackend>,
    list_limit: usize,
}

struct HookedTaskBackend {
    inner: Arc<dyn TaskBackend>,
    hooks: Arc<HookDispatcher>,
}

impl HookedTaskBackend {
    #[instrument(
        name = "task.hook.dispatch",
        skip(self, task, detail),
        fields(
            task.backend = %self.backend_name(),
            task.operation = %event.as_name(),
            task.id = %id,
            task.status = status.map(TaskStatus::as_str).unwrap_or(""),
            task.count = count,
            task.duration_ms = tracing::field::Empty,
            task.outcome = outcome
        )
    )]
    async fn dispatch_lifecycle_event(
        &self,
        event: HookEvent,
        tool_name: &'static str,
        task: Option<&TaskItem>,
        id: &str,
        status: Option<TaskStatus>,
        count: usize,
        outcome: &'static str,
        detail: String,
    ) {
        let started_at = Instant::now();
        let input = task.map_or_else(
            || {
                toon_table(
                    "task_operation",
                    &["tool", "id"],
                    &[tool_name.to_owned(), id.to_owned()],
                )
            },
            |task| format_tasks_as_toon(std::slice::from_ref(task)),
        );
        let result = self
            .hooks
            .dispatch(HookContext {
                event: event.as_name().to_owned(),
                tool_name: Some(tool_name.to_owned()),
                tool_input: Some(input),
                tool_output: Some(detail),
                prompt: None,
                subagent_name: None,
                recovery: None,
            })
            .await;
        let duration_ms = started_at
            .elapsed()
            .as_millis()
            .try_into()
            .unwrap_or(u64::MAX);
        tracing::Span::current().record("task.duration_ms", duration_ms);
        match result.decision {
            HookDecision::Deny | HookDecision::Error => tracing::warn!(
                task.backend = %self.backend_name(),
                task.operation = event.as_name(),
                task.id = id,
                task.status = status.map(TaskStatus::as_str).unwrap_or(""),
                task.count = count,
                task.duration_ms = duration_ms,
                task.outcome = outcome,
                hook.decision = ?result.decision,
                reason = ?result.reason,
                "Task lifecycle hook reported a blocking decision after the state change"
            ),
            _ => tracing::info!(
                task.backend = %self.backend_name(),
                task.operation = event.as_name(),
                task.id = id,
                task.status = status.map(TaskStatus::as_str).unwrap_or(""),
                task.count = count,
                task.duration_ms = duration_ms,
                task.outcome = outcome,
                hook.decision = ?result.decision,
                "Task lifecycle hook dispatch completed"
            ),
        }
    }

    async fn dispatch_error(&self, operation: &'static str, id: &str, failure: &TaskError) {
        let detail = toon_table(
            "task_error",
            &["operation", "id", "error"],
            &[operation.to_owned(), id.to_owned(), format!("{failure:#}")],
        );
        self.dispatch_lifecycle_event(
            HookEvent::Error,
            operation,
            None,
            id,
            None,
            0,
            "error",
            detail,
        )
        .await;
    }

    async fn dispatch_task_event(
        &self,
        event: HookEvent,
        operation: &'static str,
        task: &TaskItem,
    ) {
        let detail = format_tasks_as_toon(std::slice::from_ref(task));
        self.dispatch_lifecycle_event(
            event,
            operation,
            Some(task),
            &task.id,
            Some(task.status),
            1,
            "ok",
            detail,
        )
        .await;
    }

    async fn dispatch_unblocked(&self, operation: &'static str, task: &TaskItem, blocker_id: &str) {
        let detail = toon_table(
            "task_unblocked",
            &["id", "blocker_id", "status"],
            &[
                task.id.clone(),
                blocker_id.to_owned(),
                task.status.to_string(),
            ],
        );
        self.dispatch_lifecycle_event(
            HookEvent::TaskUnblocked,
            operation,
            Some(task),
            &task.id,
            Some(task.status),
            1,
            "ok",
            detail,
        )
        .await;
    }

    async fn snapshot_dependents(&self, blocker: &TaskItem) -> Vec<(String, Option<TaskItem>)> {
        let mut dependents = Vec::with_capacity(blocker.blocks.len());
        for id in &blocker.blocks {
            match self.inner.get_task(id).await {
                Ok(task) => dependents.push((id.clone(), task)),
                Err(failure) => {
                    self.dispatch_error("task_get", id, &failure).await;
                    dependents.push((id.clone(), None));
                }
            }
        }
        dependents
    }
}

#[async_trait]
impl TaskBackend for HookedTaskBackend {
    fn backend_name(&self) -> &str {
        self.inner.backend_name()
    }

    fn max_list_limit(&self) -> usize {
        self.inner.max_list_limit()
    }

    async fn create_task(&self, input: TaskCreateInput) -> TaskResult<TaskItem> {
        let result = self.inner.create_task(input).await;
        match &result {
            Ok(task) => {
                self.dispatch_task_event(HookEvent::TaskCreated, "task_create", task)
                    .await;
                if !task.blocked_by.is_empty() {
                    self.dispatch_task_event(HookEvent::TaskBlocked, "task_create", task)
                        .await;
                }
            }
            Err(failure) => self.dispatch_error("task_create", "", failure).await,
        }
        result
    }

    async fn get_task(&self, id: &str) -> TaskResult<Option<TaskItem>> {
        let result = self.inner.get_task(id).await;
        if let Err(failure) = &result {
            self.dispatch_error("task_get", id, failure).await;
        }
        result
    }

    async fn update_task(&self, id: &str, update: TaskUpdateInput) -> TaskResult<TaskItem> {
        let previous = match self.inner.get_task(id).await {
            Ok(previous) => previous,
            Err(failure) => {
                self.dispatch_error("task_update", id, &failure).await;
                return Err(failure);
            }
        };
        let dependent_snapshots = if update.status == Some(TaskStatus::Completed) {
            match previous.as_ref() {
                Some(task) => self.snapshot_dependents(task).await,
                None => Vec::new(),
            }
        } else {
            Vec::new()
        };
        let result = self.inner.update_task(id, update).await;
        let task = match result {
            Ok(task) => task,
            Err(failure) => {
                self.dispatch_error("task_update", id, &failure).await;
                return Err(failure);
            }
        };
        self.dispatch_task_event(HookEvent::TaskUpdated, "task_update", &task)
            .await;

        if let Some(previous) = previous.as_ref() {
            if previous.status != task.status {
                self.dispatch_task_event(HookEvent::TaskStatusChanged, "task_update", &task)
                    .await;
            }
            if previous.status != TaskStatus::Completed && task.status == TaskStatus::Completed {
                self.dispatch_task_event(HookEvent::TaskCompleted, "task_update", &task)
                    .await;
            }
            if previous
                .blocked_by
                .iter()
                .any(|dependency| !task.blocked_by.contains(dependency))
            {
                self.dispatch_unblocked("task_update", &task, id).await;
            }
            if previous.status != TaskStatus::Completed && task.status == TaskStatus::Completed {
                for (dependent_id, before) in dependent_snapshots {
                    match self.inner.get_task(&dependent_id).await {
                        Ok(Some(dependent)) => {
                            if before
                                .as_ref()
                                .is_some_and(|before| before.status != dependent.status)
                            {
                                self.dispatch_task_event(
                                    HookEvent::TaskStatusChanged,
                                    "task_update",
                                    &dependent,
                                )
                                .await;
                            }
                            if !dependent
                                .blocked_by
                                .iter()
                                .any(|blocked_by| blocked_by == id)
                            {
                                self.dispatch_unblocked("task_update", &dependent, id).await;
                            }
                        }
                        Ok(_) => {}
                        Err(failure) => {
                            self.dispatch_error("task_get", &dependent_id, &failure)
                                .await;
                        }
                    }
                }
            }
            if task
                .blocked_by
                .iter()
                .any(|dependency| !previous.blocked_by.contains(dependency))
            {
                self.dispatch_task_event(HookEvent::TaskBlocked, "task_update", &task)
                    .await;
            }
        }
        Ok(task)
    }

    async fn delete_task(&self, id: &str) -> TaskResult<bool> {
        let previous = match self.inner.get_task(id).await {
            Ok(previous) => previous,
            Err(failure) => {
                self.dispatch_error("task_delete", id, &failure).await;
                return Err(failure);
            }
        };
        let dependent_snapshots = match previous.as_ref() {
            Some(task) => self.snapshot_dependents(task).await,
            None => Vec::new(),
        };
        let result = self.inner.delete_task(id).await;
        let deleted = match result {
            Ok(deleted) => deleted,
            Err(failure) => {
                self.dispatch_error("task_delete", id, &failure).await;
                return Err(failure);
            }
        };
        if deleted {
            if let Some(task) = previous.as_ref() {
                self.dispatch_task_event(HookEvent::TaskDeleted, "task_delete", task)
                    .await;
                for (dependent_id, before) in dependent_snapshots {
                    match self.inner.get_task(&dependent_id).await {
                        Ok(Some(dependent)) => {
                            if before
                                .as_ref()
                                .is_some_and(|before| before.status != dependent.status)
                            {
                                self.dispatch_task_event(
                                    HookEvent::TaskStatusChanged,
                                    "task_delete",
                                    &dependent,
                                )
                                .await;
                            }
                            if !dependent
                                .blocked_by
                                .iter()
                                .any(|blocked_by| blocked_by == id)
                            {
                                self.dispatch_unblocked("task_delete", &dependent, id).await;
                            }
                        }
                        Ok(_) => {}
                        Err(failure) => {
                            self.dispatch_error("task_get", &dependent_id, &failure)
                                .await;
                        }
                    }
                }
            }
        }
        Ok(deleted)
    }

    async fn list_tasks(&self, filter: TaskFilter) -> TaskResult<Vec<TaskItem>> {
        let result = self.inner.list_tasks(filter).await;
        if let Err(failure) = &result {
            self.dispatch_error("task_list", "", failure).await;
        }
        result
    }

    async fn claim_task(
        &self,
        id: &str,
        agent_id: &str,
        role: &str,
        claim_source: &str,
    ) -> TaskResult<Option<TaskItem>> {
        let result = self
            .inner
            .claim_task(id, agent_id, role, claim_source)
            .await;
        match &result {
            Ok(Some(task)) => {
                self.dispatch_task_event(HookEvent::TaskUpdated, "task_claim", task)
                    .await;
            }
            Ok(None) => {}
            Err(failure) => self.dispatch_error("task_claim", id, failure).await,
        }
        result
    }

    async fn auto_claim_task(&self, agent_id: &str, role: &str) -> TaskResult<Option<TaskItem>> {
        let result = self.inner.auto_claim_task(agent_id, role).await;
        match &result {
            Ok(Some(task)) => {
                if task.status == TaskStatus::Quarantined {
                    self.dispatch_task_event(
                        HookEvent::WorkerTaskQuarantined,
                        "task_auto_claim",
                        task,
                    )
                    .await;
                } else {
                    self.dispatch_task_event(HookEvent::TaskUpdated, "task_auto_claim", task)
                        .await;
                }
            }
            Ok(None) => {}
            Err(failure) => self.dispatch_error("task_auto_claim", "", failure).await,
        }
        result
    }

    async fn format_for_context(&self, tasks: &[TaskItem]) -> TaskResult<String> {
        let result = self.inner.format_for_context(tasks).await;
        if let Err(failure) = &result {
            self.dispatch_error("task_format", "", failure).await;
        }
        result
    }

    async fn health_check(&self) -> TaskResult<()> {
        let result = self.inner.health_check().await;
        if let Err(failure) = &result {
            self.dispatch_error("task_health_check", "", failure).await;
        }
        result
    }
}

fn record_operation(
    started_at: Instant,
    count: usize,
    id: Option<&str>,
    status: Option<TaskStatus>,
    failure: Option<&TaskError>,
) {
    let duration_ms = started_at
        .elapsed()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX);
    let outcome = if failure.is_some() { "error" } else { "ok" };
    let span = tracing::Span::current();
    span.record("task.count", count);
    span.record("task.duration_ms", duration_ms);
    span.record("task.outcome", outcome);
    span.record("task.id", id.unwrap_or(""));
    span.record("task.status", status.map(TaskStatus::as_str).unwrap_or(""));
    if let Some(failure) = failure {
        error!(
            task.count = count,
            task.duration_ms = duration_ms,
            task.outcome = outcome,
            error = %failure,
            "Task backend operation failed"
        );
    } else {
        info!(
            task.count = count,
            task.duration_ms = duration_ms,
            task.outcome = outcome,
            "Task backend operation completed"
        );
    }
}

#[async_trait]
impl TaskBackend for ObservedTaskBackend {
    fn backend_name(&self) -> &str {
        self.inner.backend_name()
    }

    fn max_list_limit(&self) -> usize {
        self.list_limit
    }

    #[instrument(name = "task.create", skip(self, input), fields(task.backend = %self.backend_name(), task.operation = "create", task.id = tracing::field::Empty, task.status = tracing::field::Empty, task.count = tracing::field::Empty, task.duration_ms = tracing::field::Empty, task.outcome = tracing::field::Empty))]
    async fn create_task(&self, input: TaskCreateInput) -> TaskResult<TaskItem> {
        let started_at = Instant::now();
        let result = self.inner.create_task(input).await;
        match &result {
            Ok(task) => record_operation(started_at, 1, Some(&task.id), Some(task.status), None),
            Err(error) => record_operation(started_at, 0, None, None, Some(error)),
        }
        result
    }

    #[instrument(name = "task.get", skip(self, id), fields(task.backend = %self.backend_name(), task.operation = "get", task.id = %id, task.status = tracing::field::Empty, task.count = tracing::field::Empty, task.duration_ms = tracing::field::Empty, task.outcome = tracing::field::Empty))]
    async fn get_task(&self, id: &str) -> TaskResult<Option<TaskItem>> {
        let started_at = Instant::now();
        let result = self.inner.get_task(id).await;
        match &result {
            Ok(task) => record_operation(
                started_at,
                usize::from(task.is_some()),
                Some(id),
                task.as_ref().map(|task| task.status),
                None,
            ),
            Err(error) => record_operation(started_at, 0, Some(id), None, Some(error)),
        }
        result
    }

    #[instrument(name = "task.update", skip(self, id, update), fields(task.backend = %self.backend_name(), task.operation = "update", task.id = %id, task.status = tracing::field::Empty, task.count = tracing::field::Empty, task.duration_ms = tracing::field::Empty, task.outcome = tracing::field::Empty))]
    async fn update_task(&self, id: &str, update: TaskUpdateInput) -> TaskResult<TaskItem> {
        let started_at = Instant::now();
        let result = self.inner.update_task(id, update).await;
        match &result {
            Ok(task) => record_operation(started_at, 1, Some(id), Some(task.status), None),
            Err(error) => record_operation(started_at, 0, Some(id), None, Some(error)),
        }
        result
    }

    #[instrument(name = "task.delete", skip(self, id), fields(task.backend = %self.backend_name(), task.operation = "delete", task.id = %id, task.status = tracing::field::Empty, task.count = tracing::field::Empty, task.duration_ms = tracing::field::Empty, task.outcome = tracing::field::Empty))]
    async fn delete_task(&self, id: &str) -> TaskResult<bool> {
        let started_at = Instant::now();
        let result = self.inner.delete_task(id).await;
        match &result {
            Ok(deleted) => {
                record_operation(started_at, usize::from(*deleted), Some(id), None, None)
            }
            Err(error) => record_operation(started_at, 0, Some(id), None, Some(error)),
        }
        result
    }

    #[instrument(name = "task.list", skip(self, filter), fields(task.backend = %self.backend_name(), task.operation = "list", task.id = tracing::field::Empty, task.status = tracing::field::Empty, task.count = tracing::field::Empty, task.duration_ms = tracing::field::Empty, task.outcome = tracing::field::Empty))]
    async fn list_tasks(&self, mut filter: TaskFilter) -> TaskResult<Vec<TaskItem>> {
        let started_at = Instant::now();
        filter.limit = Some(filter.limit.unwrap_or(self.list_limit).min(self.list_limit));
        let result = self.inner.list_tasks(filter).await;
        match &result {
            Ok(tasks) => record_operation(started_at, tasks.len(), None, None, None),
            Err(error) => record_operation(started_at, 0, None, None, Some(error)),
        }
        result
    }

    async fn claim_task(
        &self,
        id: &str,
        agent_id: &str,
        role: &str,
        claim_source: &str,
    ) -> TaskResult<Option<TaskItem>> {
        let started_at = Instant::now();
        let result = self
            .inner
            .claim_task(id, agent_id, role, claim_source)
            .await;
        match &result {
            Ok(task) => record_operation(
                started_at,
                usize::from(task.is_some()),
                Some(id),
                task.as_ref().map(|task| task.status),
                None,
            ),
            Err(error) => record_operation(started_at, 0, Some(id), None, Some(error)),
        }
        result
    }

    async fn auto_claim_task(&self, agent_id: &str, role: &str) -> TaskResult<Option<TaskItem>> {
        let started_at = Instant::now();
        let result = self.inner.auto_claim_task(agent_id, role).await;
        match &result {
            Ok(task) => record_operation(
                started_at,
                usize::from(task.is_some()),
                task.as_ref().map(|task| task.id.as_str()),
                task.as_ref().map(|task| task.status),
                None,
            ),
            Err(error) => record_operation(started_at, 0, None, None, Some(error)),
        }
        result
    }

    #[instrument(name = "task.format_context", skip(self, tasks), fields(task.backend = %self.backend_name(), task.operation = "format_for_context", task.id = tracing::field::Empty, task.status = tracing::field::Empty, task.count = tasks.len(), task.duration_ms = tracing::field::Empty, task.outcome = tracing::field::Empty))]
    async fn format_for_context(&self, tasks: &[TaskItem]) -> TaskResult<String> {
        let started_at = Instant::now();
        let result = self.inner.format_for_context(tasks).await;
        match &result {
            Ok(_) => record_operation(started_at, tasks.len(), None, None, None),
            Err(error) => record_operation(started_at, tasks.len(), None, None, Some(error)),
        }
        result
    }

    #[instrument(name = "task.health_check", skip(self), fields(task.backend = %self.backend_name(), task.operation = "health_check", task.id = tracing::field::Empty, task.status = tracing::field::Empty, task.count = tracing::field::Empty, task.duration_ms = tracing::field::Empty, task.outcome = tracing::field::Empty))]
    async fn health_check(&self) -> TaskResult<()> {
        let started_at = Instant::now();
        let result = self.inner.health_check().await;
        match &result {
            Ok(()) => record_operation(started_at, 0, None, None, None),
            Err(error) => record_operation(started_at, 0, None, None, Some(error)),
        }
        result
    }
}

#[cfg(test)]
mod hook_tests {
    use std::{
        path::PathBuf,
        sync::{Arc, Mutex as StdMutex},
        time::SystemTime,
    };

    use async_trait::async_trait;
    use opentelemetry::{Value, trace::TracerProvider as _};
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
    use tracing::instrument::WithSubscriber;
    use tracing_subscriber::prelude::*;

    use super::*;
    use crate::hooks::{
        config::{HookBackend, HookMatcher, HookRule},
        dispatcher::{NativeHook, NativeHookRegistry},
        runner::{HookContext, HookResponse},
    };

    #[derive(Default)]
    struct CapturingHook {
        contexts: Arc<StdMutex<Vec<HookContext>>>,
    }

    #[async_trait]
    impl NativeHook for CapturingHook {
        async fn execute(&self, context: HookContext) -> anyhow::Result<HookResponse> {
            self.contexts.lock().unwrap().push(context);
            Ok(HookResponse::default())
        }
    }

    fn temp_storage() -> PathBuf {
        std::env::temp_dir().join(format!(
            "task-hook-tests-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    fn hooked_naive_backend(
        storage_dir: PathBuf,
        hooks: Arc<HookDispatcher>,
    ) -> Arc<dyn TaskBackend> {
        let config = TaskSystemConfig {
            storage_dir,
            ..TaskSystemConfig::default()
        };
        let backend: Arc<dyn TaskBackend> = Arc::new(NaiveTaskSystem::open(&config).unwrap());
        hooked_backend(observed_backend(backend), hooks)
    }

    fn capturing_dispatcher(capture: CapturingHook) -> (Arc<HookDispatcher>, CapturingHook) {
        let hook = CapturingHook {
            contexts: Arc::clone(&capture.contexts),
        };
        let mut native = NativeHookRegistry::default();
        native.register("capture", hook);
        let events = [
            HookEvent::TaskCreated,
            HookEvent::TaskBlocked,
            HookEvent::TaskUpdated,
            HookEvent::TaskStatusChanged,
            HookEvent::TaskCompleted,
            HookEvent::TaskUnblocked,
            HookEvent::TaskDeleted,
            HookEvent::Error,
        ];
        let rules = events
            .into_iter()
            .map(|event| HookRule {
                id: format!("capture-{}", event.as_name()),
                name: format!("Capture {}", event.as_name()),
                event,
                matcher: HookMatcher::All,
                timeout_ms: 1000,
                failure_mode: crate::hooks::config::FailureMode::FailOpen,
                backend: HookBackend::Native {
                    name: "capture".to_owned(),
                },
            })
            .collect();
        let dispatcher =
            HookDispatcher::from_config(crate::hooks::HookConfig { rules }).with_native(native);
        (Arc::new(dispatcher), capture)
    }

    #[tokio::test]
    async fn task_hook_dispatch_covers_lifecycle_unblocking_and_errors() {
        let capture = CapturingHook::default();
        let (dispatcher, capture) = capturing_dispatcher(capture);
        let root = temp_storage();
        let backend = hooked_naive_backend(root.clone(), dispatcher);

        let blocker = backend
            .create_task(TaskCreateInput {
                subject: "blocker".to_owned(),
                ..TaskCreateInput::default()
            })
            .await
            .unwrap();
        let dependent = backend
            .create_task(TaskCreateInput {
                subject: "dependent".to_owned(),
                blocked_by: vec![blocker.id.clone()],
                ..TaskCreateInput::default()
            })
            .await
            .unwrap();
        backend
            .update_task(
                &dependent.id,
                TaskUpdateInput {
                    status: Some(TaskStatus::Blocked),
                    ..TaskUpdateInput::default()
                },
            )
            .await
            .unwrap();
        backend
            .update_task(
                &blocker.id,
                TaskUpdateInput {
                    status: Some(TaskStatus::Completed),
                    ..TaskUpdateInput::default()
                },
            )
            .await
            .unwrap();

        let second_blocker = backend
            .create_task(TaskCreateInput {
                subject: "second blocker".to_owned(),
                ..TaskCreateInput::default()
            })
            .await
            .unwrap();
        let deleted_dependent = backend
            .create_task(TaskCreateInput {
                subject: "deleted blocker dependent".to_owned(),
                blocked_by: vec![second_blocker.id.clone()],
                ..TaskCreateInput::default()
            })
            .await
            .unwrap();
        backend
            .update_task(
                &deleted_dependent.id,
                TaskUpdateInput {
                    status: Some(TaskStatus::Blocked),
                    ..TaskUpdateInput::default()
                },
            )
            .await
            .unwrap();
        backend.delete_task(&second_blocker.id).await.unwrap();
        assert!(backend.get_task("missing-task").await.unwrap().is_none());
        assert!(
            backend
                .update_task("missing-task", TaskUpdateInput::default())
                .await
                .is_err()
        );

        let contexts = capture.contexts.lock().unwrap();
        let events = contexts
            .iter()
            .map(|context| context.event.as_str())
            .collect::<Vec<_>>();
        for expected in [
            "TaskCreated",
            "TaskBlocked",
            "TaskUpdated",
            "TaskStatusChanged",
            "TaskCompleted",
            "TaskUnblocked",
            "TaskDeleted",
            "Error",
        ] {
            assert!(events.contains(&expected), "missing hook event {expected}");
        }
        let unblocked = contexts
            .iter()
            .find(|context| {
                context.event == "TaskUnblocked"
                    && context.tool_output.as_deref().is_some_and(|output| {
                        output.contains(&dependent.id) && output.contains(&blocker.id)
                    })
            })
            .expect("dependent task unblocked event includes the blocker");
        assert!(
            unblocked
                .tool_input
                .as_deref()
                .unwrap()
                .starts_with("tasks[1]")
        );
        assert!(contexts.iter().any(|context| {
            context.event == "TaskStatusChanged"
                && context.tool_output.as_deref().is_some_and(|output| {
                    output.contains(&dependent.id) && output.contains("Pending")
                })
        }));

        drop(contexts);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn otel_task_lifecycle_hook_records_task_attributes() {
        let _subscriber_lock = crate::test_telemetry::lock_test_subscriber();
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let subscriber = tracing_subscriber::registry().with(
            tracing_opentelemetry::layer().with_tracer(provider.tracer("task-hook-otel-tests")),
        );
        let root = temp_storage();
        let backend = hooked_naive_backend(root.clone(), Arc::new(HookDispatcher::disabled()));
        let task = backend
            .create_task(TaskCreateInput {
                subject: "otel task".to_owned(),
                ..TaskCreateInput::default()
            })
            .with_subscriber(subscriber)
            .await
            .unwrap();

        provider.force_flush().unwrap();
        let spans = exporter.get_finished_spans().unwrap();
        provider.shutdown().unwrap();
        assert!(exporter.is_shutdown_called());
        let span = spans
            .iter()
            .find(|span| span.name.as_ref() == "task.hook.dispatch")
            .expect("task lifecycle hook span");
        let attribute = |name: &str| {
            span.attributes
                .iter()
                .find(|attribute| attribute.key.as_str() == name)
                .map(|attribute| &attribute.value)
        };
        assert!(matches!(
            attribute("task.backend"),
            Some(Value::String(value)) if value.as_str() == "naive_task_system"
        ));
        assert!(matches!(
            attribute("task.operation"),
            Some(Value::String(value)) if value.as_str() == "TaskCreated"
        ));
        assert!(matches!(
            attribute("task.id"),
            Some(Value::String(value)) if value.as_str() == task.id
        ));
        assert!(attribute("task.count").is_some());
        assert!(attribute("task.duration_ms").is_some());
        assert!(matches!(
            attribute("task.outcome"),
            Some(Value::String(value)) if value.as_str() == "ok"
        ));
        std::fs::remove_dir_all(root).unwrap();
    }
}
