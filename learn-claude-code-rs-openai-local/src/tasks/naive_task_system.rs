use std::{
    cmp::Ordering,
    path::{Component, Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering as AtomicOrdering},
};

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use chrono::{SecondsFormat, Utc};
use tokio::{fs, sync::Mutex};
use tracing::instrument;

use super::{
    TaskBackend, TaskCreateInput, TaskFilter, TaskItem, TaskRecord, TaskResult, TaskStatus,
    TaskSystemConfig, TaskUpdateInput,
};

static NEXT_TASK_ID: AtomicU64 = AtomicU64::new(1);

pub struct NaiveTaskSystem {
    config: TaskSystemConfig,
    path: PathBuf,
    records: Mutex<Vec<TaskRecord>>,
}

impl NaiveTaskSystem {
    pub fn open(config: &TaskSystemConfig) -> Result<Self> {
        config.validate()?;
        let file_name = Path::new(config.file_name());
        let mut components = file_name.components();
        if !matches!(components.next(), Some(Component::Normal(_))) || components.next().is_some() {
            bail!("Naive task file_name must be a plain relative file name");
        }
        std::fs::create_dir_all(&config.storage_dir).with_context(|| {
            format!(
                "Failed to create task storage directory {}",
                config.storage_dir.display()
            )
        })?;
        let path = config.storage_dir.join(file_name);
        let records = match std::fs::read_to_string(&path) {
            Ok(contents) => ron::from_str(&contents)
                .with_context(|| format!("Failed to parse task store {}", path.display()))?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(error) => {
                return Err(error)
                    .with_context(|| format!("Failed to read task store {}", path.display()));
            }
        };
        validate_loaded_records(&records)?;
        Ok(Self {
            config: config.clone(),
            path,
            records: Mutex::new(records),
        })
    }

    async fn persist(&self, records: &[TaskRecord]) -> Result<()> {
        let contents = ron::ser::to_string(records).context("Failed to serialize task store")?;
        let temporary_path = self.path.with_extension(format!(
            "ron.tmp-{}-{}",
            std::process::id(),
            NEXT_TASK_ID.fetch_add(1, AtomicOrdering::Relaxed)
        ));
        fs::write(&temporary_path, contents)
            .await
            .with_context(|| {
                format!(
                    "Failed to write temporary task store {}",
                    temporary_path.display()
                )
            })?;
        if let Err(error) = fs::rename(&temporary_path, &self.path).await {
            if let Err(cleanup_error) = fs::remove_file(&temporary_path).await {
                tracing::warn!(
                    temporary_path = %temporary_path.display(),
                    error = %cleanup_error,
                    "Failed to remove temporary task store after persist failure"
                );
            }
            return Err(error)
                .with_context(|| format!("Failed to replace task store {}", self.path.display()));
        }
        Ok(())
    }
}

#[async_trait]
impl TaskBackend for NaiveTaskSystem {
    fn backend_name(&self) -> &str {
        "naive_task_system"
    }

    fn max_list_limit(&self) -> usize {
        self.config.list_limit
    }

    #[instrument(name = "task.naive.create", skip(self, input), fields(task.subject_bytes = input.subject.len()))]
    async fn create_task(&self, input: TaskCreateInput) -> TaskResult<TaskItem> {
        validate_text(&input.subject, "subject")?;
        if input
            .status
            .is_some_and(|status| status != TaskStatus::Pending)
        {
            bail!("New tasks must start with Pending status");
        }
        let mut records = self.records.lock().await;
        let id = input.id.unwrap_or_else(new_task_id);
        validate_text(&id, "id")?;
        if records.iter().any(|task| task.id == id) {
            bail!("Task identifier '{id}' already exists");
        }
        validate_dependencies(&records, &id, &input.blocked_by)?;
        let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
        let task = TaskRecord {
            id,
            subject: input.subject.trim().to_owned(),
            description: input.description,
            status: TaskStatus::Pending,
            worktree: None,
            worktree_state: None,
            last_worktree: None,
            closeout: None,
            binding_epoch: 0,
            binding_attempt: 0,
            blocked_by: input.blocked_by,
            blocks: Vec::new(),
            owner: normalize_optional(input.owner),
            claimed_at: None,
            lease_expires_at: None,
            claim_source: None,
            claim_role: None,
            required_role: normalize_optional(input.required_role),
            attempt_count: 0,
            max_attempts: if input.max_attempts == 0 {
                3
            } else {
                input.max_attempts
            },
            priority: input.priority,
            tags: input.tags,
            metadata: input.metadata,
            created_at: now.clone(),
            updated_at: now,
        };
        let mut updated = records.clone();
        for dependency in &task.blocked_by {
            let dependency_task = updated
                .iter_mut()
                .find(|candidate| candidate.id == *dependency)
                .expect("dependencies validated while holding the task lock");
            push_unique(&mut dependency_task.blocks, task.id.clone());
            dependency_task.updated_at = task.updated_at.clone();
        }
        updated.push(task.clone());
        self.persist(&updated).await?;
        *records = updated;
        Ok(task)
    }

    #[instrument(name = "task.naive.get", skip(self, id))]
    async fn get_task(&self, id: &str) -> TaskResult<Option<TaskItem>> {
        Ok(self
            .records
            .lock()
            .await
            .iter()
            .find(|task| task.id == id)
            .cloned())
    }

    #[instrument(name = "task.naive.update", skip(self, id, update))]
    async fn update_task(&self, id: &str, update: TaskUpdateInput) -> TaskResult<TaskItem> {
        let mut records = self.records.lock().await;
        let index = records
            .iter()
            .position(|task| task.id == id)
            .with_context(|| format!("Task '{id}' does not exist"))?;
        let old_dependencies = records[index].blocked_by.clone();
        let new_dependencies = update
            .blocked_by
            .clone()
            .unwrap_or_else(|| old_dependencies.clone());
        validate_dependencies(&records, id, &new_dependencies)?;

        let mut updated = records.clone();
        let task = &mut updated[index];
        if let Some(subject) = update.subject {
            validate_text(&subject, "subject")?;
            task.subject = subject.trim().to_owned();
        }
        if let Some(description) = update.description {
            task.description = description;
        }
        if let Some(owner) = update.owner {
            task.owner = normalize_optional(owner);
        }
        if let Some(claimed_at) = update.claimed_at {
            task.claimed_at = claimed_at;
        }
        if let Some(lease_expires_at) = update.lease_expires_at {
            task.lease_expires_at = lease_expires_at;
        }
        if let Some(worktree) = update.worktree {
            task.worktree = worktree;
        }
        if let Some(worktree_state) = update.worktree_state {
            task.worktree_state = worktree_state;
        }
        if let Some(last_worktree) = update.last_worktree {
            task.last_worktree = last_worktree;
        }
        if let Some(closeout) = update.closeout {
            task.closeout = closeout;
        }
        if let Some(binding_epoch) = update.binding_epoch {
            task.binding_epoch = binding_epoch;
        }
        if let Some(binding_attempt) = update.binding_attempt {
            task.binding_attempt = binding_attempt;
        }
        if let Some(attempt_count) = update.attempt_count {
            task.attempt_count = attempt_count;
        }
        if let Some(max_attempts) = update.max_attempts {
            task.max_attempts = max_attempts;
        }
        if let Some(claim_source) = update.claim_source {
            task.claim_source = claim_source;
        }
        if let Some(claim_role) = update.claim_role {
            task.claim_role = claim_role;
        }
        if let Some(required_role) = update.required_role {
            task.required_role = required_role;
        }
        if let Some(priority) = update.priority {
            task.priority = priority;
        }
        if let Some(tags) = update.tags {
            task.tags = tags;
        }
        if let Some(metadata) = update.metadata {
            task.metadata = metadata;
        }
        if update.blocked_by.is_some() {
            task.blocked_by = new_dependencies.clone();
        }
        if let Some(status) = update.status {
            if status == TaskStatus::InProgress && !task.blocked_by.is_empty() {
                bail!(
                    "Task '{id}' cannot start while blocked by {:?}",
                    task.blocked_by
                );
            }
            task.status = status;
        }
        task.updated_at = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
        let mut updated_task = task.clone();

        for dependency in old_dependencies
            .iter()
            .filter(|dependency| !new_dependencies.contains(dependency))
        {
            if let Some(parent) = updated
                .iter_mut()
                .find(|candidate| candidate.id == *dependency)
            {
                parent.blocks.retain(|blocked| blocked != id);
                parent.updated_at = updated_task.updated_at.clone();
            }
        }
        for dependency in new_dependencies
            .iter()
            .filter(|dependency| !old_dependencies.contains(dependency))
        {
            if let Some(parent) = updated
                .iter_mut()
                .find(|candidate| candidate.id == *dependency)
            {
                push_unique(&mut parent.blocks, id.to_owned());
                parent.updated_at = updated_task.updated_at.clone();
            }
        }
        if updated_task.status == TaskStatus::Completed {
            for other in &mut updated {
                if other.id != id && other.blocked_by.iter().any(|blocked| blocked == id) {
                    other.blocked_by.retain(|blocked| blocked != id);
                    if other.status == TaskStatus::Blocked && other.blocked_by.is_empty() {
                        other.status = TaskStatus::Pending;
                    }
                    other.updated_at = updated_task.updated_at.clone();
                }
            }
        }
        updated_task = updated
            .iter()
            .find(|candidate| candidate.id == id)
            .expect("updated task remains in the task store")
            .clone();

        self.persist(&updated).await?;
        *records = updated;
        Ok(updated_task)
    }

    #[instrument(name = "task.naive.delete", skip(self, id))]
    async fn delete_task(&self, id: &str) -> TaskResult<bool> {
        let mut records = self.records.lock().await;
        if !records.iter().any(|task| task.id == id) {
            return Ok(false);
        }
        let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
        let mut updated = records
            .iter()
            .filter(|task| task.id != id)
            .cloned()
            .collect::<Vec<_>>();
        for task in &mut updated {
            let had_dependency = task.blocked_by.iter().any(|blocked| blocked == id);
            let had_blocker = task.blocks.iter().any(|blocked| blocked == id);
            if had_dependency {
                task.blocked_by.retain(|blocked| blocked != id);
            }
            if had_blocker {
                task.blocks.retain(|blocked| blocked != id);
            }
            if had_dependency && task.status == TaskStatus::Blocked && task.blocked_by.is_empty() {
                task.status = TaskStatus::Pending;
            }
            if had_dependency || had_blocker {
                task.updated_at = now.clone();
            }
        }
        self.persist(&updated).await?;
        *records = updated;
        Ok(true)
    }

    #[instrument(
        name = "task.naive.claim",
        skip(self, id, agent_id, role, claim_source)
    )]
    async fn claim_task(
        &self,
        id: &str,
        agent_id: &str,
        role: &str,
        claim_source: &str,
    ) -> TaskResult<Option<TaskItem>> {
        let mut records = self.records.lock().await;
        let Some(index) = records.iter().position(|task| task.id == id) else {
            return Ok(None);
        };
        let task = &mut records[index];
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
        let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
        let lease = Utc::now() + chrono::Duration::seconds(300);
        let lease_expires = lease.to_rfc3339_opts(SecondsFormat::Millis, true);
        task.owner = Some(agent_id.to_owned());
        task.claimed_at = Some(now.clone());
        task.lease_expires_at = Some(lease_expires);
        task.claim_source = Some(claim_source.to_owned());
        task.claim_role = Some(role.to_owned());
        task.attempt_count = task.attempt_count.saturating_add(1);
        task.updated_at = now;
        let claimed = task.clone();
        let updated = records.clone();
        self.persist(&updated).await?;
        Ok(Some(claimed))
    }

    #[instrument(name = "task.naive.auto_claim", skip(self, agent_id, role))]
    async fn auto_claim_task(&self, agent_id: &str, role: &str) -> TaskResult<Option<TaskItem>> {
        let mut records = self.records.lock().await;
        let Some(index) = records.iter().position(|task| {
            let lease_expired = task
                .lease_expires_at
                .as_deref()
                .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
                .is_some_and(|expires| expires <= Utc::now().fixed_offset());
            task.status == TaskStatus::Pending
                && task.blocked_by.is_empty()
                && task
                    .required_role
                    .as_deref()
                    .is_none_or(|required| required == role)
                && (task.owner.is_none() || lease_expired)
                && !matches!(task.status, TaskStatus::Failed | TaskStatus::Quarantined)
        }) else {
            return Ok(None);
        };
        let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
        let lease = Utc::now() + chrono::Duration::seconds(300);
        let task = &mut records[index];
        let next_attempt = task.attempt_count.saturating_add(1);
        let max_attempts = if task.max_attempts == 0 {
            3
        } else {
            task.max_attempts
        };
        if next_attempt >= max_attempts && task.owner.is_some() {
            task.status = TaskStatus::Quarantined;
            task.owner = None;
            task.lease_expires_at = None;
            task.attempt_count = next_attempt;
            task.updated_at = now;
            let quarantined = task.clone();
            let updated = records.clone();
            self.persist(&updated).await?;
            return Ok(Some(quarantined));
        }
        task.owner = Some(agent_id.to_owned());
        task.claimed_at = Some(now.clone());
        task.lease_expires_at = Some(lease.to_rfc3339_opts(SecondsFormat::Millis, true));
        task.claim_source = Some("auto".to_owned());
        task.claim_role = Some(role.to_owned());
        task.attempt_count = next_attempt;
        task.updated_at = now;
        let claimed = task.clone();
        let updated = records.clone();
        self.persist(&updated).await?;
        Ok(Some(claimed))
    }

    #[instrument(name = "task.naive.list", skip(self, filter))]
    async fn list_tasks(&self, filter: TaskFilter) -> TaskResult<Vec<TaskItem>> {
        if filter
            .limit
            .is_some_and(|limit| limit == 0 || limit > i64::MAX as usize)
        {
            bail!("Task filter limit must be in the range 1..=i64::MAX");
        }
        let mut tasks = self
            .records
            .lock()
            .await
            .iter()
            .filter(|task| filter.status.is_none_or(|status| task.status == status))
            .filter(|task| {
                filter
                    .owner
                    .as_ref()
                    .is_none_or(|owner| task.owner.as_ref() == Some(owner))
            })
            .filter(|task| {
                filter.text.as_ref().is_none_or(|text| {
                    let text = text.to_lowercase();
                    task.subject.to_lowercase().contains(&text)
                        || task.description.to_lowercase().contains(&text)
                })
            })
            .filter(|task| filter.tags.iter().all(|tag| task.tags.contains(tag)))
            .filter(|task| {
                !filter.ready_only
                    || (task.status == TaskStatus::Pending && task.blocked_by.is_empty())
            })
            .cloned()
            .collect::<Vec<_>>();
        tasks.sort_by(|left, right| match right.updated_at.cmp(&left.updated_at) {
            Ordering::Equal => left.id.cmp(&right.id),
            ordering => ordering,
        });
        tasks.truncate(filter.limit.unwrap_or(self.config.list_limit));
        Ok(tasks)
    }

    #[instrument(name = "task.naive.health_check", skip(self))]
    async fn health_check(&self) -> TaskResult<()> {
        fs::metadata(&self.config.storage_dir)
            .await
            .with_context(|| {
                format!(
                    "Task storage directory {} is unavailable",
                    self.config.storage_dir.display()
                )
            })?;
        Ok(())
    }
}

#[derive(Default)]
pub struct NoopTaskBackend;

#[async_trait]
impl TaskBackend for NoopTaskBackend {
    fn backend_name(&self) -> &str {
        "noop"
    }

    async fn create_task(&self, input: TaskCreateInput) -> TaskResult<TaskItem> {
        validate_text(&input.subject, "subject")?;
        let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
        Ok(TaskRecord {
            id: "noop".to_owned(),
            subject: input.subject,
            description: input.description,
            status: TaskStatus::Pending,
            worktree: None,
            worktree_state: None,
            last_worktree: None,
            closeout: None,
            binding_epoch: 0,
            binding_attempt: 0,
            blocked_by: Vec::new(),
            blocks: Vec::new(),
            owner: input.owner,
            claimed_at: None,
            lease_expires_at: None,
            claim_source: None,
            claim_role: None,
            required_role: input.required_role,
            attempt_count: 0,
            max_attempts: if input.max_attempts == 0 {
                3
            } else {
                input.max_attempts
            },
            priority: input.priority,
            tags: input.tags,
            metadata: input.metadata,
            created_at: now.clone(),
            updated_at: now,
        })
    }

    async fn get_task(&self, _id: &str) -> TaskResult<Option<TaskItem>> {
        Ok(None)
    }

    async fn update_task(&self, _id: &str, _update: TaskUpdateInput) -> TaskResult<TaskItem> {
        bail!("Noop task backend does not persist tasks")
    }

    async fn delete_task(&self, _id: &str) -> TaskResult<bool> {
        Ok(false)
    }

    async fn list_tasks(&self, _filter: TaskFilter) -> TaskResult<Vec<TaskItem>> {
        Ok(Vec::new())
    }

    async fn health_check(&self) -> TaskResult<()> {
        Ok(())
    }
}

fn validate_text(value: &str, field: &str) -> Result<()> {
    if value.trim().is_empty() {
        bail!("Task {field} must not be empty");
    }
    Ok(())
}

fn normalize_optional(value: Option<String>) -> Option<String> {
    value.and_then(|value| {
        let value = value.trim();
        (!value.is_empty()).then(|| value.to_owned())
    })
}

fn validate_dependencies(records: &[TaskRecord], id: &str, dependencies: &[String]) -> Result<()> {
    let mut unique = std::collections::BTreeSet::new();
    for dependency in dependencies {
        if dependency == id {
            bail!("Task '{id}' cannot depend on itself");
        }
        if !unique.insert(dependency) {
            bail!("Task dependency '{dependency}' is listed more than once");
        }
        if !records.iter().any(|task| task.id == *dependency) {
            bail!("Task dependency '{dependency}' does not exist");
        }
        if creates_dependency_cycle(records, id, dependency) {
            bail!("Task dependency '{dependency}' would create a cycle");
        }
    }
    Ok(())
}

fn creates_dependency_cycle(records: &[TaskRecord], id: &str, dependency: &str) -> bool {
    let mut pending = vec![dependency];
    let mut visited = std::collections::BTreeSet::new();
    while let Some(current) = pending.pop() {
        if current == id {
            return true;
        }
        if visited.insert(current)
            && let Some(task) = records.iter().find(|task| task.id == current)
        {
            pending.extend(task.blocked_by.iter().map(String::as_str));
        }
    }
    false
}

fn validate_loaded_records(records: &[TaskRecord]) -> Result<()> {
    let ids = records
        .iter()
        .map(|task| task.id.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    if ids.len() != records.len() {
        bail!("Task store contains duplicate task identifiers");
    }
    for task in records {
        validate_text(&task.id, "id")?;
        validate_text(&task.subject, "subject")?;
        for dependency in &task.blocked_by {
            if !ids.contains(dependency.as_str()) {
                bail!(
                    "Task '{}' references missing dependency '{dependency}'",
                    task.id
                );
            }
        }
        for blocked in &task.blocks {
            if !ids.contains(blocked.as_str()) {
                bail!(
                    "Task '{}' references missing blocked task '{blocked}'",
                    task.id
                );
            }
        }
    }
    Ok(())
}

fn push_unique(values: &mut Vec<String>, value: String) {
    if !values.contains(&value) {
        values.push(value);
    }
}

fn new_task_id() -> String {
    let timestamp = Utc::now().timestamp_millis();
    let sequence = NEXT_TASK_ID.fetch_add(1, AtomicOrdering::Relaxed);
    format!("task-{timestamp}-{sequence}")
}

#[cfg(test)]
mod tests {
    use std::{path::PathBuf, time::SystemTime};

    use opentelemetry::{Value, trace::TracerProvider as _};
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SpanData};
    use tracing_subscriber::prelude::*;

    use crate::tasks::{
        TaskBackend, TaskCreateInput, TaskFilter, TaskStatus, TaskSystemConfig, TaskUpdateInput,
    };

    use super::NaiveTaskSystem;

    fn store_path() -> PathBuf {
        std::env::temp_dir().join(format!(
            "naive-task-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    fn open(path: &std::path::Path) -> NaiveTaskSystem {
        NaiveTaskSystem::open(&TaskSystemConfig {
            storage_dir: path.to_path_buf(),
            ..TaskSystemConfig::default()
        })
        .unwrap()
    }

    #[tokio::test]
    async fn naive_task_system_tracks_dependencies_and_persists_completion_cleanup() {
        let path = store_path();
        let first = open(&path);
        let prerequisite = first
            .create_task(TaskCreateInput {
                subject: "Prerequisite".to_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        let blocked = first
            .create_task(TaskCreateInput {
                subject: "Dependent".to_owned(),
                blocked_by: vec![prerequisite.id.clone()],
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(
            first
                .get_task(&prerequisite.id)
                .await
                .unwrap()
                .unwrap()
                .blocks,
            std::slice::from_ref(&blocked.id)
        );
        first
            .update_task(
                &blocked.id,
                TaskUpdateInput {
                    status: Some(TaskStatus::Blocked),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        first
            .update_task(
                &prerequisite.id,
                TaskUpdateInput {
                    status: Some(TaskStatus::Completed),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        drop(first);

        let restarted = open(&path);
        let restored = restarted.get_task(&blocked.id).await.unwrap().unwrap();
        assert!(restored.blocked_by.is_empty());
        assert_eq!(restored.status, TaskStatus::Pending);
        let listed = restarted
            .list_tasks(TaskFilter {
                text: Some("dependent".to_owned()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(listed.len(), 1);
        drop(restarted);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn naive_task_system_rejects_missing_cyclic_and_active_dependencies() {
        let path = store_path();
        let backend = open(&path);
        let first = backend
            .create_task(TaskCreateInput {
                subject: "First".to_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(
            backend
                .create_task(TaskCreateInput {
                    subject: "Missing reference".to_owned(),
                    blocked_by: vec!["missing".to_owned()],
                    ..Default::default()
                })
                .await
                .is_err()
        );
        let second = backend
            .create_task(TaskCreateInput {
                subject: "Second".to_owned(),
                blocked_by: vec![first.id.clone()],
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(
            backend
                .update_task(
                    &first.id,
                    TaskUpdateInput {
                        blocked_by: Some(vec![second.id.clone()]),
                        ..Default::default()
                    },
                )
                .await
                .is_err()
        );
        assert!(
            backend
                .update_task(
                    &second.id,
                    TaskUpdateInput {
                        status: Some(TaskStatus::InProgress),
                        ..Default::default()
                    },
                )
                .await
                .is_err()
        );
        drop(backend);
        std::fs::remove_dir_all(path).unwrap();
    }

    fn attribute<'a>(span: &'a SpanData, name: &str) -> Option<&'a Value> {
        span.attributes
            .iter()
            .find(|attribute| attribute.key.as_str() == name)
            .map(|attribute| &attribute.value)
    }

    #[tokio::test]
    async fn otel_task_operations_export_backend_operation_and_outcome_attributes() {
        let _subscriber_lock = crate::test_telemetry::lock_test_subscriber_async().await;
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("task-otel-test")));
        let _guard = tracing::subscriber::set_default(subscriber);
        let path = store_path();
        std::fs::create_dir_all(&path).unwrap();
        let config_path = path.join("tasks.ron");
        std::fs::write(
            &config_path,
            r#"(
                    backend: "naive_task_system",
                    storage_dir: "data",
                    list_limit: 20,
                    backend_options: {},
                )"#,
        )
        .unwrap();
        let config = TaskSystemConfig::load(&config_path).unwrap();
        let backend = crate::tasks::TaskRegistry::new().build(&config).unwrap();
        backend.health_check().await.unwrap();
        let task = backend
            .create_task(TaskCreateInput {
                subject: "OTel task".to_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        backend.get_task(&task.id).await.unwrap();
        backend
            .update_task(
                &task.id,
                TaskUpdateInput {
                    status: Some(TaskStatus::InProgress),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let tasks = backend.list_tasks(TaskFilter::default()).await.unwrap();
        backend.format_for_context(&tasks).await.unwrap();
        backend.delete_task(&task.id).await.unwrap();

        provider.force_flush().unwrap();
        let spans = exporter.get_finished_spans().unwrap();
        for operation in [
            "health_check",
            "create",
            "get",
            "update",
            "list",
            "format_for_context",
            "delete",
        ] {
            let span = spans
                .iter()
                .find(|span| {
                    matches!(
                        attribute(span, "task.operation"),
                        Some(Value::String(value)) if value.as_str() == operation
                    )
                })
                .unwrap_or_else(|| panic!("missing OTel span for task operation {operation}"));
            assert!(attribute(span, "task.backend").is_some());
            assert!(attribute(span, "task.id").is_some());
            assert!(attribute(span, "task.status").is_some());
            assert!(attribute(span, "task.count").is_some());
            assert!(attribute(span, "task.duration_ms").is_some());
            assert!(matches!(
                attribute(span, "task.outcome"),
                Some(Value::String(value)) if value.as_str() == "ok"
            ));
        }
        for operation in ["config.load", "registry.build"] {
            let span = spans
                .iter()
                .find(|span| {
                    matches!(
                        attribute(span, "task.operation"),
                        Some(Value::String(value)) if value.as_str() == operation
                    )
                })
                .unwrap_or_else(|| panic!("missing OTel task setup span for {operation}"));
            assert!(matches!(
                attribute(span, "task.operation"),
                Some(Value::String(value)) if value.as_str() == operation
            ));
            for name in [
                "task.backend",
                "task.id",
                "task.status",
                "task.count",
                "task.duration_ms",
                "task.outcome",
            ] {
                assert!(
                    attribute(span, name).is_some(),
                    "missing {name} on {operation}"
                );
            }
        }
        let created = spans
            .iter()
            .find(|span| {
                matches!(
                    attribute(span, "task.operation"),
                    Some(Value::String(value)) if value.as_str() == "create"
                )
            })
            .unwrap();
        assert!(matches!(
            attribute(created, "task.status"),
            Some(Value::String(value)) if value.as_str() == "Pending"
        ));
        drop(_guard);
        provider.shutdown().unwrap();
        std::fs::remove_dir_all(path).unwrap();
    }
}
