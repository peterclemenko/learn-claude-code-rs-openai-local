use std::{
    collections::{BTreeMap, BTreeSet, hash_map::DefaultHasher},
    hash::{Hash, Hasher},
    path::{Component, Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    time::{Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use chrono::{SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use tokio::{fs, sync::Mutex};
use tracing::{error, info, instrument};

use super::{
    TaskBackend, TaskCreateInput, TaskFilter, TaskItem, TaskRecord, TaskResult, TaskStatus,
    TaskSystemConfig, TaskUpdateInput,
};

const DEFAULT_STORE_FILE: &str = "beads.ron";
const DEFAULT_ID_PREFIX: &str = "bd";
const VALID_ISSUE_TYPES: &[&str] = &["task", "bug", "feature", "epic", "chore"];
static NEXT_TEMP_ID: AtomicU64 = AtomicU64::new(1);

/// One persisted bead, including Beads-specific issue fields.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct BeadRecord {
    /// Task fields exposed through the shared backend API.
    pub task: TaskRecord,
    /// Beads lifecycle status, retaining its native RON representation.
    pub status: BeadStatus,
    /// Issue category such as `task`, `bug`, `feature`, `epic`, or `chore`.
    pub issue_type: String,
    /// Free-form issue notes.
    pub notes: String,
    /// Comments retained with the bead.
    #[serde(default)]
    pub comments: Vec<String>,
    /// Whether this bead was marked blocked by unresolved dependency edges.
    #[serde(default)]
    pub dependency_blocked: bool,
}

/// Native lifecycle statuses for Beads records.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
pub enum BeadStatus {
    /// Open work, exposed as `TaskStatus::Pending`.
    Open,
    /// Work currently being handled.
    InProgress,
    /// Work waiting on blocking dependencies.
    Blocked,
    /// Finished work, exposed as `TaskStatus::Completed`.
    Closed,
    /// Deferred work, exposed as `TaskStatus::Cancelled`.
    Deferred,
}

impl BeadStatus {
    fn from_task_status(status: TaskStatus) -> Self {
        match status {
            TaskStatus::Pending => Self::Open,
            TaskStatus::InProgress => Self::InProgress,
            TaskStatus::Completed => Self::Closed,
            TaskStatus::Blocked => Self::Blocked,
            TaskStatus::Cancelled => Self::Deferred,
            TaskStatus::Failed => Self::Deferred,
            TaskStatus::Quarantined => Self::Deferred,
        }
    }

    fn as_task_status(self) -> TaskStatus {
        match self {
            Self::Open => TaskStatus::Pending,
            Self::InProgress => TaskStatus::InProgress,
            Self::Blocked => TaskStatus::Blocked,
            Self::Closed => TaskStatus::Completed,
            Self::Deferred => TaskStatus::Cancelled,
        }
    }

    fn parse(value: &str) -> Result<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "open" | "pending" => Ok(Self::Open),
            "in_progress" | "inprogress" => Ok(Self::InProgress),
            "blocked" => Ok(Self::Blocked),
            "closed" | "completed" => Ok(Self::Closed),
            "deferred" | "cancelled" | "canceled" => Ok(Self::Deferred),
            _ => bail!("Unknown beads status '{value}'"),
        }
    }

    fn is_resolved(self) -> bool {
        self == Self::Closed
    }
}

/// Relationship types stored in the task graph.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
pub enum BeadEdgeType {
    /// A source bead must close before its target becomes ready.
    Blocks,
    /// A directed parent-to-child hierarchy edge.
    ParentChild,
    /// A non-blocking association between two beads.
    Related,
}

/// A durable directed relationship between two bead IDs.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct BeadEdge {
    /// Source bead ID.
    pub from: String,
    /// Target bead ID.
    pub to: String,
    /// Relationship semantics.
    pub kind: BeadEdgeType,
}

/// Deterministically ordered snapshot persisted as human-readable RON.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct BeadGraphStore {
    /// Store format version.
    #[serde(default = "store_version")]
    pub version: u32,
    /// Beads keyed by their stable IDs.
    #[serde(default)]
    pub beads: BTreeMap<String, BeadRecord>,
    /// DAG and association edges.
    #[serde(default)]
    pub edges: BTreeSet<BeadEdge>,
}

impl Default for BeadGraphStore {
    fn default() -> Self {
        Self {
            version: store_version(),
            beads: BTreeMap::new(),
            edges: BTreeSet::new(),
        }
    }
}

fn store_version() -> u32 {
    1
}

/// Persistent, pure-Rust task backend using a RON-backed Beads-style DAG.
pub struct BeadsRonTaskSystem {
    path: PathBuf,
    id_prefix: String,
    auto_unblock: bool,
    ready_only_default: bool,
    list_limit: usize,
    store: Mutex<BeadGraphStore>,
}

impl BeadsRonTaskSystem {
    /// Opens or initializes a Beads RON graph store using validated task options.
    #[instrument(name = "task.beads.open", skip(config), fields(task.backend = "beads_ron", task.operation = "open", task.id = "", task.status = "", task.ready_count = 0, task.duration_ms = tracing::field::Empty, task.outcome = tracing::field::Empty))]
    pub fn open(config: &TaskSystemConfig) -> Result<Self> {
        let started_at = Instant::now();
        let result = Self::open_inner(config);
        let duration_ms = started_at
            .elapsed()
            .as_millis()
            .try_into()
            .unwrap_or(u64::MAX);
        let span = tracing::Span::current();
        span.record("task.duration_ms", duration_ms);
        span.record("task.outcome", if result.is_ok() { "ok" } else { "error" });
        if let Err(failure) = &result {
            error!(
                task.backend = "beads_ron",
                task.operation = "open",
                task.duration_ms = duration_ms,
                task.outcome = "error",
                error = %failure,
                "Failed to open Beads RON task store"
            );
        }
        result
    }

    fn open_inner(config: &TaskSystemConfig) -> Result<Self> {
        config.validate()?;
        if config.backend != "beads_ron" {
            bail!("BeadsRonTaskSystem requires backend 'beads_ron'");
        }
        validate_beads_options(config)?;
        let store_file = config
            .backend_options
            .get("store_file")
            .map(String::as_str)
            .unwrap_or(DEFAULT_STORE_FILE);
        validate_plain_file_name(store_file)?;
        std::fs::create_dir_all(&config.storage_dir).with_context(|| {
            format!(
                "Failed to create Beads storage directory {}",
                config.storage_dir.display()
            )
        })?;
        let path = config.storage_dir.join(store_file);
        let mut store = match std::fs::read_to_string(&path) {
            Ok(contents) => ron::from_str::<BeadGraphStore>(&contents)
                .with_context(|| format!("Failed to parse Beads RON store {}", path.display()))?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => BeadGraphStore::default(),
            Err(error) => {
                return Err(error)
                    .with_context(|| format!("Failed to read Beads RON store {}", path.display()));
            }
        };
        validate_graph(&store)?;
        refresh_task_relations(&mut store, true);
        Ok(Self {
            path,
            id_prefix: config
                .backend_options
                .get("id_prefix")
                .cloned()
                .unwrap_or_else(|| DEFAULT_ID_PREFIX.to_owned()),
            auto_unblock: parse_bool_option(config, "auto_unblock", true)?,
            ready_only_default: parse_bool_option(config, "ready_only_default", false)?,
            list_limit: config.list_limit,
            store: Mutex::new(store),
        })
    }

    async fn persist(&self, store: &BeadGraphStore) -> Result<()> {
        let contents = ron::ser::to_string_pretty(store, ron::ser::PrettyConfig::default())
            .context("Failed to serialize Beads graph as RON")?;
        let temporary_path = self.path.with_extension(format!(
            "ron.tmp-{}-{}",
            std::process::id(),
            NEXT_TEMP_ID.fetch_add(1, Ordering::Relaxed)
        ));
        fs::write(&temporary_path, contents)
            .await
            .with_context(|| {
                format!(
                    "Failed to write temporary Beads store {}",
                    temporary_path.display()
                )
            })?;
        if let Err(failure) = fs::rename(&temporary_path, &self.path).await {
            if let Err(cleanup_error) = fs::remove_file(&temporary_path).await {
                tracing::warn!(
                    temporary_path = %temporary_path.display(),
                    error = %cleanup_error,
                    "Failed to remove temporary Beads store after write failure"
                );
            }
            return Err(failure)
                .with_context(|| format!("Failed to replace Beads store {}", self.path.display()));
        }
        Ok(())
    }

    async fn current_ready_count(&self) -> usize {
        let store = self.store.lock().await;
        ready_beads(&store).len()
    }

    async fn create(&self, input: TaskCreateInput) -> TaskResult<TaskItem> {
        let mut current = self.store.lock().await;
        let mut next = current.clone();
        let id = input
            .id
            .clone()
            .unwrap_or_else(|| generate_id(&self.id_prefix, &next.beads));
        validate_id(&id)?;
        if next.beads.contains_key(&id) {
            bail!("Bead identifier '{id}' already exists");
        }
        validate_subject(&input.subject)?;
        let issue_type = issue_type_from(&input.metadata)?;
        let status = input
            .metadata
            .get("beads_status")
            .map(|value| BeadStatus::parse(value))
            .transpose()?
            .unwrap_or_else(|| {
                input
                    .status
                    .map(BeadStatus::from_task_status)
                    .unwrap_or(BeadStatus::Open)
            });
        if status == BeadStatus::InProgress && !input.blocked_by.is_empty() {
            bail!("A bead with unresolved blockers cannot start in progress");
        }
        let priority = priority_from(input.priority, &input.metadata)?;
        let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
        let task = TaskRecord {
            id: id.clone(),
            subject: input.subject.trim().to_owned(),
            description: input.description,
            status: status.as_task_status(),
            worktree: None,
            worktree_state: None,
            last_worktree: None,
            closeout: None,
            binding_epoch: 0,
            binding_attempt: 0,
            blocked_by: Vec::new(),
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
            priority,
            tags: input.tags,
            metadata: input.metadata.clone(),
            created_at: now.clone(),
            updated_at: now,
        };
        next.beads.insert(
            id.clone(),
            BeadRecord {
                task,
                status,
                issue_type,
                notes: input.metadata.get("notes").cloned().unwrap_or_default(),
                comments: comments_from(&input.metadata),
                dependency_blocked: false,
            },
        );
        for blocker in input.blocked_by {
            insert_edge(
                &mut next,
                BeadEdge {
                    from: blocker,
                    to: id.clone(),
                    kind: BeadEdgeType::Blocks,
                },
            )?;
        }
        insert_metadata_edges(&mut next, &id, &input.metadata)?;
        refresh_task_relations(&mut next, self.auto_unblock);
        validate_graph(&next)?;
        self.persist(&next).await?;
        let task = task_for(&next, &id).context("Created bead was not present in the graph")?;
        *current = next;
        Ok(task)
    }

    async fn update(&self, id: &str, update: TaskUpdateInput) -> TaskResult<TaskItem> {
        let mut current = self.store.lock().await;
        let mut next = current.clone();
        next.beads
            .get(id)
            .with_context(|| format!("Bead '{id}' does not exist"))?;
        let old_dependencies = next
            .edges
            .iter()
            .filter(|edge| edge.kind == BeadEdgeType::Blocks && edge.to == id)
            .map(|edge| edge.from.clone())
            .collect::<BTreeSet<_>>();
        let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);

        if let Some(subject) = update.subject {
            validate_subject(&subject)?;
            next.beads.get_mut(id).unwrap().task.subject = subject.trim().to_owned();
        }
        if let Some(description) = update.description {
            next.beads.get_mut(id).unwrap().task.description = description;
        }
        if let Some(owner) = update.owner {
            next.beads.get_mut(id).unwrap().task.owner = normalize_optional(owner);
        }
        if let Some(claimed_at) = update.claimed_at {
            next.beads.get_mut(id).unwrap().task.claimed_at = claimed_at;
        }
        if let Some(lease_expires_at) = update.lease_expires_at {
            next.beads.get_mut(id).unwrap().task.lease_expires_at = lease_expires_at;
        }
        if let Some(worktree) = update.worktree {
            next.beads.get_mut(id).unwrap().task.worktree = worktree;
        }
        if let Some(worktree_state) = update.worktree_state {
            next.beads.get_mut(id).unwrap().task.worktree_state = worktree_state;
        }
        if let Some(last_worktree) = update.last_worktree {
            next.beads.get_mut(id).unwrap().task.last_worktree = last_worktree;
        }
        if let Some(closeout) = update.closeout {
            next.beads.get_mut(id).unwrap().task.closeout = closeout;
        }
        if let Some(binding_epoch) = update.binding_epoch {
            next.beads.get_mut(id).unwrap().task.binding_epoch = binding_epoch;
        }
        if let Some(binding_attempt) = update.binding_attempt {
            next.beads.get_mut(id).unwrap().task.binding_attempt = binding_attempt;
        }
        if let Some(claim_source) = update.claim_source {
            next.beads.get_mut(id).unwrap().task.claim_source = claim_source;
        }
        if let Some(claim_role) = update.claim_role {
            next.beads.get_mut(id).unwrap().task.claim_role = claim_role;
        }
        if let Some(required_role) = update.required_role {
            next.beads.get_mut(id).unwrap().task.required_role = required_role;
        }
        if let Some(attempt_count) = update.attempt_count {
            next.beads.get_mut(id).unwrap().task.attempt_count = attempt_count;
        }
        if let Some(max_attempts) = update.max_attempts {
            next.beads.get_mut(id).unwrap().task.max_attempts = max_attempts;
        }
        if let Some(priority) = update.priority {
            next.beads.get_mut(id).unwrap().task.priority =
                priority_from(priority, &BTreeMap::new())?;
        }
        if let Some(tags) = update.tags {
            next.beads.get_mut(id).unwrap().task.tags = tags;
        }
        if let Some(metadata) = update.metadata {
            let issue_type = issue_type_from(&metadata)?;
            let priority = priority_from(
                next.beads.get(id).and_then(|bead| bead.task.priority),
                &metadata,
            )?;
            let bead = next.beads.get_mut(id).unwrap();
            bead.notes = metadata.get("notes").cloned().unwrap_or_default();
            bead.comments = comments_from(&metadata);
            bead.issue_type = issue_type;
            bead.task.priority = priority;
            bead.task.metadata = metadata.clone();
            next.edges.retain(|edge| {
                !((edge.kind == BeadEdgeType::ParentChild && edge.to == id)
                    || (edge.kind == BeadEdgeType::Related && (edge.from == id || edge.to == id)))
            });
            insert_metadata_edges(&mut next, id, &metadata)?;
        }
        if let Some(status) = update.status {
            let dependencies = update
                .blocked_by
                .as_ref()
                .map(|dependencies| dependencies.iter().collect::<BTreeSet<_>>())
                .unwrap_or_else(|| old_dependencies.iter().collect::<BTreeSet<_>>());
            if status == TaskStatus::InProgress
                && dependencies.iter().any(|dependency| {
                    next.beads
                        .get(dependency.as_str())
                        .is_some_and(|blocker| !blocker.status.is_resolved())
                })
            {
                bail!("A bead with unresolved blockers cannot start in progress");
            }
            let bead = next.beads.get_mut(id).unwrap();
            bead.status = BeadStatus::from_task_status(status);
            bead.dependency_blocked = false;
        }
        if let Some(dependencies) = update.blocked_by {
            next.edges
                .retain(|edge| !(edge.kind == BeadEdgeType::Blocks && edge.to == id));
            let mut unique = BTreeSet::new();
            for blocker in dependencies {
                if !unique.insert(blocker.clone()) {
                    bail!("Bead dependency '{blocker}' is listed more than once");
                }
                insert_edge(
                    &mut next,
                    BeadEdge {
                        from: blocker,
                        to: id.to_owned(),
                        kind: BeadEdgeType::Blocks,
                    },
                )?;
            }
        }
        next.beads.get_mut(id).unwrap().task.updated_at = now;
        let new_dependencies = next
            .edges
            .iter()
            .filter(|edge| edge.kind == BeadEdgeType::Blocks && edge.to == id)
            .map(|edge| edge.from.clone())
            .collect::<BTreeSet<_>>();
        if old_dependencies != new_dependencies {
            next.beads.get_mut(id).unwrap().dependency_blocked = false;
        }
        refresh_task_relations(&mut next, self.auto_unblock);
        validate_graph(&next)?;
        self.persist(&next).await?;
        let task = task_for(&next, id).context("Updated bead was not present in the graph")?;
        *current = next;
        Ok(task)
    }

    async fn delete(&self, id: &str) -> TaskResult<bool> {
        let mut current = self.store.lock().await;
        if !current.beads.contains_key(id) {
            return Ok(false);
        }
        let mut next = current.clone();
        next.beads.remove(id);
        next.edges.retain(|edge| edge.from != id && edge.to != id);
        refresh_task_relations(&mut next, self.auto_unblock);
        self.persist(&next).await?;
        *current = next;
        Ok(true)
    }
}

#[async_trait]
impl TaskBackend for BeadsRonTaskSystem {
    fn backend_name(&self) -> &str {
        "beads_ron"
    }

    fn max_list_limit(&self) -> usize {
        self.list_limit
    }

    #[instrument(name = "task.beads.create", skip(self, input), fields(task.backend = "beads_ron", task.operation = "create", task.id = tracing::field::Empty, task.status = tracing::field::Empty, task.ready_count = tracing::field::Empty, task.duration_ms = tracing::field::Empty, task.outcome = tracing::field::Empty))]
    async fn create_task(&self, input: TaskCreateInput) -> TaskResult<TaskItem> {
        let started_at = Instant::now();
        let result = self.create(input).await;
        let ready_count = self.current_ready_count().await;
        record_beads_operation(
            started_at,
            result.as_ref().ok().map(|task| task.id.as_str()),
            result.as_ref().ok().map(|task| task.status),
            ready_count,
            result.as_ref().err(),
        );
        if let Ok(task) = &result {
            info!(
                task.backend = "beads_ron",
                task.operation = "created",
                task.id = %task.id,
                task.status = %task.status,
                task.ready_count = ready_count,
                "Bead created"
            );
        }
        result
    }

    #[instrument(name = "task.beads.get", skip(self, id), fields(task.backend = "beads_ron", task.operation = "get", task.id = %id, task.status = tracing::field::Empty, task.ready_count = tracing::field::Empty, task.duration_ms = tracing::field::Empty, task.outcome = tracing::field::Empty))]
    async fn get_task(&self, id: &str) -> TaskResult<Option<TaskItem>> {
        let started_at = Instant::now();
        let result: TaskResult<Option<TaskItem>> = {
            let store = self.store.lock().await;
            Ok(task_for(&store, id))
        };
        let ready_count = self.current_ready_count().await;
        record_beads_operation(
            started_at,
            Some(id),
            result
                .as_ref()
                .ok()
                .and_then(|task| task.as_ref().map(|task| task.status)),
            ready_count,
            result.as_ref().err(),
        );
        result
    }

    #[instrument(name = "task.beads.update", skip(self, id, update), fields(task.backend = "beads_ron", task.operation = "update", task.id = %id, task.status = tracing::field::Empty, task.ready_count = tracing::field::Empty, task.duration_ms = tracing::field::Empty, task.outcome = tracing::field::Empty))]
    async fn update_task(&self, id: &str, update: TaskUpdateInput) -> TaskResult<TaskItem> {
        let started_at = Instant::now();
        let result = self.update(id, update).await;
        let ready_count = self.current_ready_count().await;
        record_beads_operation(
            started_at,
            Some(id),
            result.as_ref().ok().map(|task| task.status),
            ready_count,
            result.as_ref().err(),
        );
        if let Ok(task) = &result {
            info!(
                task.backend = "beads_ron",
                task.operation = "updated",
                task.id = %task.id,
                task.status = %task.status,
                task.ready_count = ready_count,
                "Bead state updated"
            );
        }
        result
    }

    #[instrument(name = "task.beads.delete", skip(self, id), fields(task.backend = "beads_ron", task.operation = "delete", task.id = %id, task.status = tracing::field::Empty, task.ready_count = tracing::field::Empty, task.duration_ms = tracing::field::Empty, task.outcome = tracing::field::Empty))]
    async fn delete_task(&self, id: &str) -> TaskResult<bool> {
        let started_at = Instant::now();
        let result = self.delete(id).await;
        let ready_count = self.current_ready_count().await;
        record_beads_operation(
            started_at,
            Some(id),
            None,
            ready_count,
            result.as_ref().err(),
        );
        if matches!(result, Ok(true)) {
            info!(
                task.backend = "beads_ron",
                task.operation = "deleted",
                task.id = id,
                task.ready_count = ready_count,
                "Bead deleted"
            );
        }
        result
    }

    #[instrument(name = "task.beads.list", skip(self, filter), fields(task.backend = "beads_ron", task.operation = "list", task.id = "", task.status = "", task.ready_count = tracing::field::Empty, task.duration_ms = tracing::field::Empty, task.outcome = tracing::field::Empty))]
    async fn list_tasks(&self, filter: TaskFilter) -> TaskResult<Vec<TaskItem>> {
        let started_at = Instant::now();
        let result = {
            let store = self.store.lock().await;
            let ready = ready_beads(&store);
            let mut tasks = store
                .beads
                .values()
                .filter(|bead| {
                    filter
                        .status
                        .is_none_or(|status| bead.status.as_task_status() == status)
                })
                .filter(|bead| {
                    filter
                        .owner
                        .as_ref()
                        .is_none_or(|owner| bead.task.owner.as_ref() == Some(owner))
                })
                .filter(|bead| {
                    filter.text.as_ref().is_none_or(|text| {
                        let text = text.to_lowercase();
                        bead.task.subject.to_lowercase().contains(&text)
                            || bead.task.description.to_lowercase().contains(&text)
                            || bead.notes.to_lowercase().contains(&text)
                    })
                })
                .filter(|bead| {
                    filter
                        .tags
                        .iter()
                        .all(|tag| bead.task.tags.iter().any(|label| label == tag))
                })
                .filter(|bead| {
                    !filter.ready_only
                        || ready
                            .iter()
                            .any(|ready_bead| ready_bead.task.id == bead.task.id)
                })
                .filter(|bead| {
                    !self.ready_only_default
                        || filter.status.is_some()
                        || ready
                            .iter()
                            .any(|ready_bead| ready_bead.task.id == bead.task.id)
                })
                .map(|bead| task_item(bead))
                .collect::<Vec<_>>();
            sort_tasks_by_priority_and_creation(&mut tasks);
            let limit = filter.limit.unwrap_or(self.list_limit);
            if limit == 0 || limit > i64::MAX as usize {
                bail!("Task filter limit must be in the range 1..=i64::MAX");
            }
            tasks.truncate(limit);
            Ok(tasks)
        };
        let ready_count = self.current_ready_count().await;
        record_beads_operation(started_at, None, None, ready_count, result.as_ref().err());
        result
    }

    #[instrument(
        name = "task.beads.claim",
        skip(self, id, agent_id, role, claim_source)
    )]
    async fn claim_task(
        &self,
        id: &str,
        agent_id: &str,
        role: &str,
        claim_source: &str,
    ) -> TaskResult<Option<TaskItem>> {
        let mut current = self.store.lock().await;
        let mut next = current.clone();
        let Some(bead) = next.beads.get_mut(id) else {
            return Ok(None);
        };
        let task = &mut bead.task;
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
        task.owner = Some(agent_id.to_owned());
        task.claimed_at = Some(now.clone());
        task.lease_expires_at = Some(lease.to_rfc3339_opts(SecondsFormat::Millis, true));
        task.claim_source = Some(claim_source.to_owned());
        task.claim_role = Some(role.to_owned());
        task.attempt_count = task.attempt_count.saturating_add(1);
        task.updated_at = now;
        refresh_task_relations(&mut next, self.auto_unblock);
        validate_graph(&next)?;
        self.persist(&next).await?;
        let claimed = task_for(&next, id);
        *current = next;
        Ok(claimed)
    }

    #[instrument(name = "task.beads.auto_claim", skip(self, agent_id, role))]
    async fn auto_claim_task(&self, agent_id: &str, role: &str) -> TaskResult<Option<TaskItem>> {
        let mut current = self.store.lock().await;
        let mut next = current.clone();
        let candidate = next
            .beads
            .values()
            .find(|bead| {
                let task = &bead.task;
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
            })
            .map(|bead| bead.task.id.clone());
        let Some(id) = candidate else {
            return Ok(None);
        };
        let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
        let lease = Utc::now() + chrono::Duration::seconds(300);
        let task = &mut next.beads.get_mut(&id).expect("candidate exists").task;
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
            refresh_task_relations(&mut next, self.auto_unblock);
            validate_graph(&next)?;
            self.persist(&next).await?;
            let quarantined = task_for(&next, &id);
            *current = next;
            return Ok(quarantined);
        }
        task.owner = Some(agent_id.to_owned());
        task.claimed_at = Some(now.clone());
        task.lease_expires_at = Some(lease.to_rfc3339_opts(SecondsFormat::Millis, true));
        task.claim_source = Some("auto".to_owned());
        task.claim_role = Some(role.to_owned());
        task.attempt_count = next_attempt;
        task.updated_at = now;
        refresh_task_relations(&mut next, self.auto_unblock);
        validate_graph(&next)?;
        self.persist(&next).await?;
        let claimed = task_for(&next, &id);
        *current = next;
        Ok(claimed)
    }

    #[instrument(name = "task.beads.format_context", skip(self, tasks), fields(task.backend = "beads_ron", task.operation = "format_for_context", task.id = "", task.status = "", task.ready_count = tracing::field::Empty, task.duration_ms = tracing::field::Empty, task.outcome = tracing::field::Empty))]
    async fn format_for_context(&self, tasks: &[TaskItem]) -> TaskResult<String> {
        let started_at = Instant::now();
        let ready = tasks
            .iter()
            .filter(|task| task.status == TaskStatus::Pending && task.blocked_by.is_empty())
            .cloned()
            .collect::<Vec<_>>();
        let blocked_count = tasks
            .iter()
            .filter(|task| task.status == TaskStatus::Blocked || !task.blocked_by.is_empty())
            .count();
        let active_count = tasks
            .iter()
            .filter(|task| !matches!(task.status, TaskStatus::Completed | TaskStatus::Cancelled))
            .count();
        let ready_count = ready.len();
        let summary = crate::types::toon_table(
            "beads_summary",
            &["ready_count", "blocked_count", "active_count"],
            &[
                ready_count.to_string(),
                blocked_count.to_string(),
                active_count.to_string(),
            ],
        );
        let ready_toon = format_priority_table("ready", &ready);
        let all_toon = format_priority_table("beads", tasks);
        let result = Ok(format!("{summary}\n{ready_toon}\n{all_toon}"));
        record_beads_operation(started_at, None, None, ready_count, None);
        result
    }

    #[instrument(name = "task.beads.health_check", skip(self), fields(task.backend = "beads_ron", task.operation = "health_check", task.id = "", task.status = "", task.ready_count = tracing::field::Empty, task.duration_ms = tracing::field::Empty, task.outcome = tracing::field::Empty))]
    async fn health_check(&self) -> TaskResult<()> {
        let started_at = Instant::now();
        let result = fs::metadata(
            self.path
                .parent()
                .context("Beads store path has no parent directory")?,
        )
        .await
        .with_context(|| {
            format!(
                "Beads storage directory {} is unavailable",
                self.path.display()
            )
        })
        .map(|_| ());
        let ready_count = self.current_ready_count().await;
        record_beads_operation(started_at, None, None, ready_count, result.as_ref().err());
        result
    }
}

/// Validates the Beads backend's strict option allowlist and option values.
pub fn validate_beads_options(config: &TaskSystemConfig) -> Result<()> {
    let allowed = [
        "store_file",
        "id_prefix",
        "auto_unblock",
        "ready_only_default",
    ];
    let unknown = config
        .backend_options
        .keys()
        .filter(|key| !allowed.contains(&key.as_str()))
        .cloned()
        .collect::<Vec<_>>();
    if !unknown.is_empty() {
        bail!(
            "Backend 'beads_ron' does not accept options {:?}; valid options are {:?}",
            unknown,
            allowed
        );
    }
    if let Some(file_name) = config.backend_options.get("store_file") {
        validate_plain_file_name(file_name)?;
    }
    if let Some(prefix) = config.backend_options.get("id_prefix") {
        if prefix.is_empty()
            || prefix.len() > 12
            || !prefix
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        {
            bail!("Beads id_prefix must be 1..=12 ASCII letters, digits, or hyphens");
        }
    }
    parse_bool_option(config, "auto_unblock", true)?;
    parse_bool_option(config, "ready_only_default", false)?;
    Ok(())
}

fn parse_bool_option(config: &TaskSystemConfig, name: &str, default: bool) -> Result<bool> {
    match config.backend_options.get(name).map(String::as_str) {
        None => Ok(default),
        Some("true") => Ok(true),
        Some("false") => Ok(false),
        Some(value) => bail!("Beads option '{name}' must be 'true' or 'false', got '{value}'"),
    }
}

fn validate_plain_file_name(file_name: &str) -> Result<()> {
    let path = Path::new(file_name);
    let mut components = path.components();
    if !matches!(components.next(), Some(Component::Normal(_))) || components.next().is_some() {
        bail!("Beads store_file must be a plain relative file name");
    }
    Ok(())
}

fn validate_id(id: &str) -> Result<()> {
    if id.trim().is_empty() || id.contains('/') || id.contains('\\') {
        bail!("Bead id must be a non-empty path-safe identifier");
    }
    Ok(())
}

fn validate_subject(subject: &str) -> Result<()> {
    if subject.trim().is_empty() {
        bail!("Task subject must not be empty");
    }
    Ok(())
}

fn issue_type_from(metadata: &BTreeMap<String, String>) -> Result<String> {
    let issue_type = metadata
        .get("issue_type")
        .or_else(|| metadata.get("type"))
        .map(|value| value.trim().to_ascii_lowercase())
        .unwrap_or_else(|| "task".to_owned());
    if !VALID_ISSUE_TYPES.contains(&issue_type.as_str()) {
        bail!(
            "Unsupported Beads issue_type '{issue_type}'; expected one of {:?}",
            VALID_ISSUE_TYPES
        );
    }
    Ok(issue_type)
}

fn priority_from(
    priority: Option<i32>,
    metadata: &BTreeMap<String, String>,
) -> Result<Option<i32>> {
    let parsed = match priority {
        Some(priority) => Some(priority),
        None => metadata
            .get("priority")
            .map(|value| parse_priority(value))
            .transpose()?,
    };
    if parsed.is_some_and(|priority| !(0..=4).contains(&priority)) {
        bail!("Beads priority must be between P0 and P4");
    }
    Ok(parsed)
}

fn parse_priority(value: &str) -> Result<i32> {
    let normalized = value.trim().to_ascii_lowercase();
    match normalized.as_str() {
        "p0" | "critical" | "urgent" => Ok(0),
        "p1" | "high" => Ok(1),
        "p2" | "medium" | "normal" => Ok(2),
        "p3" | "low" => Ok(3),
        "p4" | "minor" | "trivial" => Ok(4),
        _ => {
            let priority = normalized
                .parse::<i32>()
                .with_context(|| format!("Unrecognized Beads priority '{value}'"))?;
            if !(0..=4).contains(&priority) {
                bail!("Beads priority must be between P0 and P4");
            }
            Ok(priority)
        }
    }
}

fn comments_from(metadata: &BTreeMap<String, String>) -> Vec<String> {
    metadata
        .get("comments")
        .into_iter()
        .flat_map(|comments| comments.split('|'))
        .map(str::trim)
        .filter(|comment| !comment.is_empty())
        .map(str::to_owned)
        .collect()
}

fn normalize_optional(value: Option<String>) -> Option<String> {
    value.and_then(|value| {
        let value = value.trim();
        (!value.is_empty()).then(|| value.to_owned())
    })
}

fn insert_metadata_edges(
    store: &mut BeadGraphStore,
    id: &str,
    metadata: &BTreeMap<String, String>,
) -> Result<()> {
    if let Some(parent) = metadata.get("parent_id") {
        insert_edge(
            store,
            BeadEdge {
                from: parent.clone(),
                to: id.to_owned(),
                kind: BeadEdgeType::ParentChild,
            },
        )?;
    }
    if let Some(related) = metadata.get("related_ids") {
        for related_id in related
            .split(';')
            .map(str::trim)
            .filter(|id| !id.is_empty())
        {
            let (from, to) = if id <= related_id {
                (id.to_owned(), related_id.to_owned())
            } else {
                (related_id.to_owned(), id.to_owned())
            };
            insert_edge(
                store,
                BeadEdge {
                    from,
                    to,
                    kind: BeadEdgeType::Related,
                },
            )?;
        }
    }
    Ok(())
}

fn insert_edge(store: &mut BeadGraphStore, edge: BeadEdge) -> Result<()> {
    validate_id(&edge.from)?;
    validate_id(&edge.to)?;
    if edge.from == edge.to {
        bail!("Bead '{}' cannot have an edge to itself", edge.from);
    }
    if !store.beads.contains_key(&edge.from) || !store.beads.contains_key(&edge.to) {
        bail!(
            "Bead edge references a missing endpoint ('{}' -> '{}')",
            edge.from,
            edge.to
        );
    }
    if edge.kind != BeadEdgeType::Related && creates_cycle(store, &edge) {
        bail!(
            "Bead edge '{}' -> '{}' would create a dependency cycle",
            edge.from,
            edge.to
        );
    }
    store.edges.insert(edge);
    Ok(())
}

fn creates_cycle(store: &BeadGraphStore, edge: &BeadEdge) -> bool {
    let mut pending = vec![edge.to.as_str()];
    let mut visited = BTreeSet::new();
    while let Some(current) = pending.pop() {
        if current == edge.from {
            return true;
        }
        if visited.insert(current) {
            pending.extend(
                store
                    .edges
                    .iter()
                    .filter(|existing| {
                        existing.from == current && existing.kind != BeadEdgeType::Related
                    })
                    .map(|existing| existing.to.as_str()),
            );
        }
    }
    false
}

fn validate_graph(store: &BeadGraphStore) -> Result<()> {
    if store.version != store_version() {
        bail!("Unsupported Beads graph store version {}", store.version);
    }
    for (id, bead) in &store.beads {
        validate_id(id)?;
        if bead.task.id != *id {
            bail!("Bead map key '{id}' does not match the record ID");
        }
        validate_subject(&bead.task.subject)?;
        if !VALID_ISSUE_TYPES.contains(&bead.issue_type.as_str()) {
            bail!("Bead '{id}' has invalid issue type '{}'", bead.issue_type);
        }
        if bead
            .task
            .priority
            .is_some_and(|priority| !(0..=4).contains(&priority))
        {
            bail!("Bead '{id}' has a priority outside P0..=P4");
        }
    }
    let mut unique = BTreeSet::new();
    for edge in &store.edges {
        if edge.from == edge.to
            || !store.beads.contains_key(&edge.from)
            || !store.beads.contains_key(&edge.to)
        {
            bail!(
                "Bead graph has an invalid edge '{}' -> '{}'",
                edge.from,
                edge.to
            );
        }
        if !unique.insert(edge.clone()) {
            bail!("Bead graph contains a duplicate edge");
        }
        if edge.kind != BeadEdgeType::Related && creates_cycle_without(store, edge) {
            bail!("Bead graph contains a dependency cycle");
        }
    }
    Ok(())
}

fn creates_cycle_without(store: &BeadGraphStore, edge: &BeadEdge) -> bool {
    let mut graph = store.clone();
    graph.edges.remove(edge);
    creates_cycle(&graph, edge)
}

fn refresh_task_relations(store: &mut BeadGraphStore, auto_unblock: bool) {
    for bead in store.beads.values_mut() {
        bead.task.blocked_by.clear();
        bead.task.blocks.clear();
    }
    let blocking_edges = store
        .edges
        .iter()
        .filter(|edge| edge.kind == BeadEdgeType::Blocks)
        .cloned()
        .collect::<Vec<_>>();
    for edge in blocking_edges {
        if let Some(blocker) = store.beads.get_mut(&edge.from) {
            blocker.task.blocks.push(edge.to.clone());
        }
        let unresolved = store
            .beads
            .get(&edge.from)
            .is_some_and(|bead| !bead.status.is_resolved());
        if unresolved && let Some(dependent) = store.beads.get_mut(&edge.to) {
            dependent.task.blocked_by.push(edge.from.clone());
        }
    }
    for bead in store.beads.values_mut() {
        bead.task.blocked_by.sort();
        bead.task.blocks.sort();
        if !bead.task.blocked_by.is_empty() && bead.status == BeadStatus::Open {
            bead.status = BeadStatus::Blocked;
            bead.dependency_blocked = true;
        } else if !bead.task.blocked_by.is_empty() && bead.status == BeadStatus::Blocked {
            bead.dependency_blocked = true;
        } else if bead.task.blocked_by.is_empty()
            && bead.dependency_blocked
            && bead.status == BeadStatus::Blocked
            && auto_unblock
        {
            bead.status = BeadStatus::Open;
            bead.dependency_blocked = false;
        }
        bead.task.status = bead.status.as_task_status();
    }
}

fn task_for(store: &BeadGraphStore, id: &str) -> Option<TaskItem> {
    store.beads.get(id).map(task_item)
}

fn task_item(bead: &BeadRecord) -> TaskItem {
    let mut task = bead.task.clone();
    task.status = bead.status.as_task_status();
    task.metadata
        .insert("issue_type".to_owned(), bead.issue_type.clone());
    task.metadata.insert("notes".to_owned(), bead.notes.clone());
    task.metadata
        .insert("comments".to_owned(), bead.comments.join("|"));
    task
}

fn ready_beads(store: &BeadGraphStore) -> Vec<&BeadRecord> {
    let mut ready = store
        .beads
        .values()
        .filter(|bead| bead.status == BeadStatus::Open && bead.task.blocked_by.is_empty())
        .collect::<Vec<_>>();
    ready.sort_by(|left, right| {
        compare_priority(left.task.priority, right.task.priority)
            .then_with(|| left.task.created_at.cmp(&right.task.created_at))
            .then_with(|| left.task.id.cmp(&right.task.id))
    });
    ready
}

fn sort_tasks_by_priority_and_creation(tasks: &mut [TaskItem]) {
    tasks.sort_by(|left, right| {
        compare_priority(left.priority, right.priority)
            .then_with(|| left.created_at.cmp(&right.created_at))
            .then_with(|| left.id.cmp(&right.id))
    });
}

fn compare_priority(left: Option<i32>, right: Option<i32>) -> std::cmp::Ordering {
    left.unwrap_or(i32::MAX).cmp(&right.unwrap_or(i32::MAX))
}

fn format_priority_table(label: &str, tasks: &[TaskItem]) -> String {
    let columns = "id,subject,status,priority,labels,blocked_by";
    let header = format!("{label}[{}]{{{columns}}}:", tasks.len());
    if tasks.is_empty() {
        return header;
    }
    let rows = tasks
        .iter()
        .map(|task| {
            [
                task.id.clone(),
                task.subject.clone(),
                task.status.to_string(),
                task.priority
                    .map_or_else(|| "-".to_owned(), |priority| format!("P{priority}")),
                task.tags.join(";"),
                task.blocked_by.join(";"),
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

fn generate_id(prefix: &str, beads: &BTreeMap<String, BeadRecord>) -> String {
    loop {
        let sequence = NEXT_TEMP_ID.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let seed = (std::process::id(), nanos, sequence);
        let mut hasher = DefaultHasher::new();
        seed.hash(&mut hasher);
        let id = format!("{prefix}-{:016x}", hasher.finish());
        if !beads.contains_key(&id) {
            return id;
        }
    }
}

fn record_beads_operation(
    started_at: Instant,
    id: Option<&str>,
    status: Option<TaskStatus>,
    ready_count: usize,
    failure: Option<&anyhow::Error>,
) {
    let duration_ms = started_at
        .elapsed()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX);
    let outcome = if failure.is_some() { "error" } else { "ok" };
    let span = tracing::Span::current();
    span.record("task.id", id.unwrap_or(""));
    span.record("task.status", status.map(TaskStatus::as_str).unwrap_or(""));
    span.record("task.ready_count", ready_count);
    span.record("task.duration_ms", duration_ms);
    span.record("task.outcome", outcome);
    if let Some(failure) = failure {
        error!(
            task.backend = "beads_ron",
            task.id = id.unwrap_or(""),
            task.status = status.map(TaskStatus::as_str).unwrap_or(""),
            task.ready_count = ready_count,
            task.duration_ms = duration_ms,
            task.outcome = outcome,
            error = %failure,
            "Beads task operation failed"
        );
    } else {
        info!(
            task.backend = "beads_ron",
            task.id = id.unwrap_or(""),
            task.status = status.map(TaskStatus::as_str).unwrap_or(""),
            task.ready_count = ready_count,
            task.duration_ms = duration_ms,
            task.outcome = outcome,
            "Beads task operation completed"
        );
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeMap,
        path::PathBuf,
        sync::{Arc, Mutex as StdMutex},
        time::SystemTime,
    };

    use async_trait::async_trait;
    use opentelemetry::{Value, trace::TracerProvider as _};
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SpanData};
    use tracing::instrument::WithSubscriber;
    use tracing_subscriber::prelude::*;

    use super::*;
    use crate::hooks::{
        HookConfig,
        config::{HookBackend, HookEvent, HookMatcher, HookRule},
        dispatcher::{HookDispatcher, NativeHook, NativeHookRegistry},
        runner::{HookContext, HookResponse},
    };

    fn temp_dir() -> PathBuf {
        std::env::temp_dir().join(format!(
            "beads-ron-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    fn config(path: PathBuf) -> TaskSystemConfig {
        TaskSystemConfig {
            backend: "beads_ron".to_owned(),
            storage_dir: path,
            list_limit: 100,
            backend_options: BTreeMap::new(),
        }
    }

    fn open(path: &Path) -> BeadsRonTaskSystem {
        BeadsRonTaskSystem::open(&config(path.to_owned())).unwrap()
    }

    async fn run_conformance(backend: &dyn TaskBackend) {
        backend.health_check().await.unwrap();
        let prerequisite = backend
            .create_task(TaskCreateInput {
                id: Some("user-provided-1".to_owned()),
                subject: "Prerequisite".to_owned(),
                priority: Some(0),
                tags: vec!["urgent".to_owned()],
                ..TaskCreateInput::default()
            })
            .await
            .unwrap();
        assert_eq!(prerequisite.id, "user-provided-1");
        let dependent = backend
            .create_task(TaskCreateInput {
                subject: "Dependent".to_owned(),
                blocked_by: vec![prerequisite.id.clone()],
                metadata: BTreeMap::from([
                    ("issue_type".to_owned(), "bug".to_owned()),
                    ("priority".to_owned(), "P1".to_owned()),
                    ("notes".to_owned(), "needs investigation".to_owned()),
                ]),
                ..TaskCreateInput::default()
            })
            .await
            .unwrap();
        let low_priority = backend
            .create_task(TaskCreateInput {
                subject: "Low-priority ready work".to_owned(),
                priority: Some(4),
                ..TaskCreateInput::default()
            })
            .await
            .unwrap();
        assert!(matches!(
            dependent.status,
            TaskStatus::Blocked | TaskStatus::Pending
        ));
        if backend.backend_name() == "beads_ron" {
            assert_eq!(dependent.priority, Some(1));
            assert!(dependent.id.starts_with("bd-"));
        }
        assert!(backend.get_task(&dependent.id).await.unwrap().is_some());
        let ready = backend.list_tasks(TaskFilter::default()).await.unwrap();
        assert!(ready.iter().any(|task| task.id == prerequisite.id));
        assert!(ready.iter().any(|task| task.id == dependent.id));
        let context = backend.format_for_context(&ready).await.unwrap();
        if backend.backend_name() == "beads_ron" {
            assert!(context.contains("ready_count"));
            assert!(context.contains("P0"));
            let ready_section = context.split("beads[").next().unwrap_or_default();
            assert!(ready_section.contains(&prerequisite.id));
            assert!(!ready_section.contains(&dependent.id));
            let priority_order = ready
                .iter()
                .map(|task| task.id.as_str())
                .collect::<Vec<_>>();
            assert!(
                priority_order
                    .iter()
                    .position(|id| *id == prerequisite.id)
                    .unwrap()
                    < priority_order
                        .iter()
                        .position(|id| *id == low_priority.id)
                        .unwrap()
            );
        }

        backend
            .update_task(
                &prerequisite.id,
                TaskUpdateInput {
                    status: Some(TaskStatus::Completed),
                    ..TaskUpdateInput::default()
                },
            )
            .await
            .unwrap();
        let dependent = backend.get_task(&dependent.id).await.unwrap().unwrap();
        assert_eq!(dependent.status, TaskStatus::Pending);
        assert!(dependent.blocked_by.is_empty());
        backend
            .update_task(
                &dependent.id,
                TaskUpdateInput {
                    status: Some(TaskStatus::InProgress),
                    ..TaskUpdateInput::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(
            backend
                .list_tasks(TaskFilter {
                    status: Some(TaskStatus::InProgress),
                    ..TaskFilter::default()
                })
                .await
                .unwrap()
                .len(),
            1
        );
        assert!(backend.delete_task(&dependent.id).await.unwrap());
    }

    #[tokio::test]
    async fn beads_ron_conforms_to_task_backend_and_generates_short_ids() {
        let beads_path = temp_dir();
        let beads = open(&beads_path);
        run_conformance(&beads).await;
        drop(beads);
        std::fs::remove_dir_all(beads_path).unwrap();

        let naive_path = temp_dir();
        let naive = crate::tasks::NaiveTaskSystem::open(&TaskSystemConfig {
            storage_dir: naive_path.clone(),
            ..TaskSystemConfig::default()
        })
        .unwrap();
        run_conformance(&naive).await;
        drop(naive);
        std::fs::remove_dir_all(naive_path).unwrap();
    }

    #[tokio::test]
    async fn beads_ron_rejects_cycles_unblocks_and_persists_dag_edges() {
        let path = temp_dir();
        let backend = open(&path);
        let first = backend
            .create_task(TaskCreateInput {
                subject: "first".to_owned(),
                ..TaskCreateInput::default()
            })
            .await
            .unwrap();
        let second = backend
            .create_task(TaskCreateInput {
                subject: "second".to_owned(),
                blocked_by: vec![first.id.clone()],
                ..TaskCreateInput::default()
            })
            .await
            .unwrap();
        let child = backend
            .create_task(TaskCreateInput {
                subject: "child".to_owned(),
                metadata: BTreeMap::from([
                    ("parent_id".to_owned(), first.id.clone()),
                    ("related_ids".to_owned(), second.id.clone()),
                    ("issue_type".to_owned(), "feature".to_owned()),
                    ("notes".to_owned(), "preserve graph context".to_owned()),
                    ("comments".to_owned(), "first note|second note".to_owned()),
                ]),
                ..TaskCreateInput::default()
            })
            .await
            .unwrap();
        assert!(
            backend
                .update_task(
                    &first.id,
                    TaskUpdateInput {
                        blocked_by: Some(vec![second.id.clone()]),
                        ..TaskUpdateInput::default()
                    }
                )
                .await
                .is_err()
        );
        assert!(
            backend
                .update_task(
                    &first.id,
                    TaskUpdateInput {
                        metadata: Some(BTreeMap::from([(
                            "parent_id".to_owned(),
                            child.id.clone(),
                        )])),
                        ..TaskUpdateInput::default()
                    },
                )
                .await
                .is_err()
        );
        backend
            .update_task(
                &first.id,
                TaskUpdateInput {
                    status: Some(TaskStatus::Completed),
                    ..TaskUpdateInput::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(
            backend.get_task(&second.id).await.unwrap().unwrap().status,
            TaskStatus::Pending
        );
        drop(backend);

        let contents = std::fs::read_to_string(path.join(DEFAULT_STORE_FILE)).unwrap();
        assert!(contents.contains("version"));
        assert!(contents.contains("Blocks"));
        assert!(contents.contains("ParentChild"));
        assert!(contents.contains("Related"));
        let persisted: BeadGraphStore = ron::from_str(&contents).unwrap();
        let child_record = &persisted.beads[&child.id];
        assert_eq!(child_record.issue_type, "feature");
        assert_eq!(child_record.notes, "preserve graph context");
        assert_eq!(child_record.comments, ["first note", "second note"]);
        let reopened = open(&path);
        assert_eq!(
            reopened
                .get_task(&second.id)
                .await
                .unwrap()
                .unwrap()
                .blocked_by,
            Vec::<String>::new()
        );
        drop(reopened);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn beads_ron_config_switching_validates_backend_options() {
        let path = temp_dir();
        let registry = crate::tasks::TaskRegistry::new();
        assert!(
            registry
                .available_backends()
                .contains(&"beads_ron".to_owned())
        );
        for backend_name in ["naive_task_system", "beads_ron"] {
            let mut config = config(path.join(backend_name));
            config.backend = backend_name.to_owned();
            let built = registry.build(&config).unwrap();
            assert_eq!(built.backend_name(), backend_name);
        }
        let mut invalid = config(path.clone());
        invalid
            .backend_options
            .insert("ready_only_default".to_owned(), "sometimes".to_owned());
        assert!(registry.build(&invalid).is_err());
        invalid.backend_options.clear();
        invalid
            .backend_options
            .insert("unknown_option".to_owned(), "x".to_owned());
        assert!(registry.build(&invalid).is_err());
        let mut ready_config = config(path.join("ready-only"));
        ready_config
            .backend_options
            .insert("ready_only_default".to_owned(), "true".to_owned());
        let ready_backend = registry.build(&ready_config).unwrap();
        let blocker = ready_backend
            .create_task(TaskCreateInput {
                subject: "ready blocker".to_owned(),
                ..TaskCreateInput::default()
            })
            .await
            .unwrap();
        ready_backend
            .create_task(TaskCreateInput {
                subject: "not ready".to_owned(),
                blocked_by: vec![blocker.id],
                ..TaskCreateInput::default()
            })
            .await
            .unwrap();
        assert_eq!(
            ready_backend
                .list_tasks(TaskFilter::default())
                .await
                .unwrap()
                .len(),
            1
        );
        drop(ready_backend);

        let mut no_unblock_config = config(path.join("manual-unblock"));
        no_unblock_config
            .backend_options
            .insert("auto_unblock".to_owned(), "false".to_owned());
        let no_unblock_backend = registry.build(&no_unblock_config).unwrap();
        let blocker = no_unblock_backend
            .create_task(TaskCreateInput {
                subject: "manual blocker".to_owned(),
                ..TaskCreateInput::default()
            })
            .await
            .unwrap();
        let dependent = no_unblock_backend
            .create_task(TaskCreateInput {
                subject: "manual dependent".to_owned(),
                blocked_by: vec![blocker.id.clone()],
                ..TaskCreateInput::default()
            })
            .await
            .unwrap();
        no_unblock_backend
            .update_task(
                &blocker.id,
                TaskUpdateInput {
                    status: Some(TaskStatus::Completed),
                    ..TaskUpdateInput::default()
                },
            )
            .await
            .unwrap();
        let dependent = no_unblock_backend
            .get_task(&dependent.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(dependent.status, TaskStatus::Blocked);
        assert!(dependent.blocked_by.is_empty());
        drop(no_unblock_backend);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[derive(Default)]
    struct HookCapture(Arc<StdMutex<Vec<HookContext>>>);

    #[async_trait]
    impl NativeHook for HookCapture {
        async fn execute(&self, context: HookContext) -> anyhow::Result<HookResponse> {
            self.0.lock().unwrap().push(context);
            Ok(HookResponse::default())
        }
    }

    #[tokio::test]
    async fn beads_ron_task_mutations_dispatch_lifecycle_hooks() {
        let capture = HookCapture::default();
        let mut native = NativeHookRegistry::default();
        native.register("capture", HookCapture(Arc::clone(&capture.0)));
        let rules = [
            HookEvent::TaskCreated,
            HookEvent::TaskBlocked,
            HookEvent::TaskCompleted,
            HookEvent::TaskUnblocked,
            HookEvent::Error,
        ]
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
        let hooks = Arc::new(HookDispatcher::from_config(HookConfig { rules }).with_native(native));
        let path = temp_dir();
        let backend: Arc<dyn TaskBackend> = Arc::new(open(&path));
        let backend = crate::tasks::hooked_backend(crate::tasks::observed_backend(backend), hooks);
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
                &blocker.id,
                TaskUpdateInput {
                    status: Some(TaskStatus::Completed),
                    ..TaskUpdateInput::default()
                },
            )
            .await
            .unwrap();
        assert!(
            backend
                .update_task("missing", TaskUpdateInput::default())
                .await
                .is_err()
        );
        let events = capture
            .0
            .lock()
            .unwrap()
            .iter()
            .map(|context| context.event.clone())
            .collect::<Vec<_>>();
        for event in [
            "TaskCreated",
            "TaskBlocked",
            "TaskCompleted",
            "TaskUnblocked",
            "Error",
        ] {
            assert!(events.iter().any(|seen| seen == event), "missing {event}");
        }
        assert!(
            backend
                .get_task(&dependent.id)
                .await
                .unwrap()
                .unwrap()
                .blocked_by
                .is_empty()
        );
        drop(backend);
        std::fs::remove_dir_all(path).unwrap();
    }

    fn find_attribute<'a>(span: &'a SpanData, name: &str) -> Option<&'a Value> {
        span.attributes
            .iter()
            .find(|attribute| attribute.key.as_str() == name)
            .map(|attribute| &attribute.value)
    }

    #[tokio::test]
    async fn otel_beads_ron_operations_record_ready_frontier_attributes() {
        let _subscriber_lock = crate::test_telemetry::lock_test_subscriber();
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let subscriber = tracing_subscriber::registry().with(
            tracing_opentelemetry::layer().with_tracer(provider.tracer("beads-ron-otel-tests")),
        );
        let path = temp_dir();
        let backend = open(&path);
        let task = backend
            .create_task(TaskCreateInput {
                subject: "otel ready task".to_owned(),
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
            .find(|span| span.name.as_ref() == "task.beads.create")
            .expect("Beads create span");
        assert!(matches!(
            find_attribute(span, "task.backend"),
            Some(Value::String(value)) if value.as_str() == "beads_ron"
        ));
        assert!(matches!(
            find_attribute(span, "task.id"),
            Some(Value::String(value)) if value.as_str() == task.id
        ));
        assert!(find_attribute(span, "task.ready_count").is_some());
        assert!(find_attribute(span, "task.duration_ms").is_some());
        assert!(matches!(
            find_attribute(span, "task.outcome"),
            Some(Value::String(value)) if value.as_str() == "ok"
        ));
        drop(backend);
        std::fs::remove_dir_all(path).unwrap();
    }
}
