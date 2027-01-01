use std::{
    collections::BTreeMap,
    fs::{self, OpenOptions},
    path::{Path, PathBuf},
    process::Stdio,
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use tokio::{process::Command, time::timeout};
use tracing::instrument;

use crate::{
    hooks::{HookContext, HookDispatcher, HookEvent},
    permission::{PermissionBehavior, PermissionManager},
    tasks::{TaskBackend, TaskUpdateInput},
};

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
pub enum WorktreeState {
    Created,
    Entered,
    Running,
    Closed,
    Quarantined,
    DirtyRetained,
}

impl WorktreeState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Created => "Created",
            Self::Entered => "Entered",
            Self::Running => "Running",
            Self::Closed => "Closed",
            Self::Quarantined => "Quarantined",
            Self::DirtyRetained => "DirtyRetained",
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct WorktreeCloseout {
    pub removed: bool,
    pub dirty: bool,
    pub force: bool,
    pub outcome: String,
    pub closed_at: String,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct WorktreeRecord {
    pub name: String,
    pub path: PathBuf,
    pub branch: String,
    pub task_id: Option<String>,
    pub attempt: u32,
    pub status: WorktreeState,
    pub last_entered_at: Option<String>,
    pub last_command_preview: Option<String>,
    pub closeout: Option<WorktreeCloseout>,
    #[serde(default)]
    pub active_worker: Option<String>,
    #[serde(default)]
    pub active_epoch: u64,
    #[serde(default)]
    pub lease_expires_at: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct WorktreeEvent {
    pub at: String,
    pub event: String,
    pub lane: String,
    pub task_id: Option<String>,
    pub worker_id: Option<String>,
    pub attempt: u32,
    pub epoch: u64,
    pub detail: String,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq, Default)]
struct WorktreeIndex {
    #[serde(default)]
    lanes: BTreeMap<String, WorktreeRecord>,
    #[serde(default)]
    events: Vec<WorktreeEvent>,
    #[serde(default)]
    persisted_event_count: usize,
}

#[derive(Debug, Clone)]
pub struct WorktreeManagerConfig {
    pub lane_root: PathBuf,
    pub repository_root: PathBuf,
    pub allow_root_fallback: bool,
    pub command_timeout_secs: u64,
}

impl WorktreeManagerConfig {
    pub(crate) fn new(
        lane_root: impl AsRef<Path>,
        repository_root: impl AsRef<Path>,
        allow_root_fallback: bool,
    ) -> Self {
        Self {
            lane_root: lane_root.as_ref().to_path_buf(),
            repository_root: repository_root.as_ref().to_path_buf(),
            allow_root_fallback,
            command_timeout_secs: 30,
        }
    }
}

pub struct WorktreeManager {
    config: WorktreeManagerConfig,
    tasks: Arc<dyn TaskBackend>,
    hooks: Arc<HookDispatcher>,
    permissions: Arc<Mutex<PermissionManager>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopedSubagent {
    pub prompt: String,
    pub task_id: Option<String>,
    pub worktree: Option<String>,
}

/// Validates a worktree lane identifier against traversal, separator, and control-byte attacks.
///
/// # Errors
/// Returns an error if `name` is empty, `.` or `..`, contains `/`, `\`, NUL, or any control
/// character, or does not represent a single normal path component.
pub fn validate_lane_name(name: &str) -> Result<()> {
    if name.is_empty()
        || name
            .chars()
            .any(|c| matches!(c, '/' | '\\') || c.is_control())
        || name == "."
        || name == ".."
    {
        bail!("Invalid worktree lane name '{name}'");
    }
    let mut components = Path::new(name).components();
    match (components.next(), components.next()) {
        (Some(std::path::Component::Normal(_)), None) => Ok(()),
        _ => bail!("Invalid worktree lane name '{name}'"),
    }
}

/// Resolves `candidate` strictly beneath canonical `lane_root`, rejecting traversal and
/// symlinks (including dangling symlinks) that point outside `lane_root`.
///
/// # Errors
/// Returns an error if `candidate` fails [`validate_lane_name`], `lane_root` cannot be
/// canonicalized, or the resolved path (or symlink target) escapes `lane_root`.
#[tracing::instrument(
    name = "worktree.resolve_contained_lane_path",
    skip(lane_root, candidate),
    fields(worktree.lane = %candidate)
)]
pub fn resolve_contained_lane_path(lane_root: &Path, candidate: &str) -> Result<PathBuf> {
    validate_lane_name(candidate)?;
    let root = fs::canonicalize(lane_root)
        .with_context(|| format!("Lane root {} is unavailable", lane_root.display()))?;
    let lexical = root.join(candidate);
    if lexical == root || !lexical.starts_with(&root) {
        bail!("Worktree path escapes canonical lane root");
    }
    match fs::symlink_metadata(&lexical) {
        Ok(metadata) => {
            if metadata.file_type().is_symlink() {
                match fs::canonicalize(&lexical) {
                    Ok(canonical) if canonical != root && canonical.starts_with(&root) => {
                        Ok(canonical)
                    }
                    Ok(_) => bail!("Worktree symlink escapes canonical lane root"),
                    Err(_) => {
                        // Dangling symlink: reject unconditionally because the target cannot be
                        // verified to reside inside canonical lane_root.
                        bail!(
                            "Worktree symlink target is unresolved or escapes canonical lane root"
                        )
                    }
                }
            } else {
                let canonical = fs::canonicalize(&lexical).with_context(|| {
                    format!("Failed to resolve lane path {}", lexical.display())
                })?;
                if canonical == root || !canonical.starts_with(&root) {
                    bail!("Worktree path escapes canonical lane root");
                }
                Ok(canonical)
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(lexical),
        Err(error) => Err(error).with_context(|| {
            format!(
                "Failed to inspect candidate lane path {}",
                lexical.display()
            )
        }),
    }
}

impl WorktreeManager {
    pub(crate) fn new(
        config: WorktreeManagerConfig,
        tasks: Arc<dyn TaskBackend>,
        hooks: Arc<HookDispatcher>,
        permissions: Arc<Mutex<PermissionManager>>,
    ) -> Result<Self> {
        fs::create_dir_all(&config.lane_root).with_context(|| {
            format!("Failed to create lane root {}", config.lane_root.display())
        })?;
        fs::create_dir_all(config.lane_root.join(".worktree"))
            .context("Failed to create worktree metadata directory")?;
        Ok(Self {
            config,
            tasks,
            hooks,
            permissions,
        })
    }

    fn lockfile(&self) -> PathBuf {
        self.config.lane_root.join(".worktree/index.lock")
    }

    fn index_path(&self) -> PathBuf {
        self.config.lane_root.join(".worktree/index.ron")
    }

    fn event_path(&self) -> PathBuf {
        self.config.lane_root.join("events.ronl")
    }

    fn validate_lane_name(name: &str) -> Result<()> {
        validate_lane_name(name)
    }

    fn contain_path(&self, candidate: &Path) -> Result<PathBuf> {
        let name = candidate
            .to_str()
            .context("Worktree lane path must be valid UTF-8")?;
        resolve_contained_lane_path(&self.config.lane_root, name)
    }

    fn lock(&self) -> Result<std::fs::File> {
        let path = self.lockfile();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)?;
        file.lock()
            .with_context(|| "Failed to acquire worktree index lock")?;
        Ok(file)
    }

    fn unlock(file: &std::fs::File) -> Result<()> {
        file.unlock()
            .with_context(|| "Failed to release worktree index lock")
    }

    fn read_index(&self) -> Result<WorktreeIndex> {
        let path = self.index_path();
        if !path.exists() {
            return Ok(WorktreeIndex::default());
        }
        let text = fs::read_to_string(&path)?;
        ron::from_str(&text).context("Failed to parse worktree RON index")
    }

    fn atomic_write(path: &Path, text: &str) -> Result<()> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let temp = path.with_extension(format!(
            "{}.{}.tmp",
            path.extension().and_then(|v| v.to_str()).unwrap_or("ron"),
            nonce
        ));
        fs::write(&temp, text)?;
        fs::rename(&temp, path)
            .with_context(|| format!("Failed to atomically replace {}", path.display()))
    }

    fn write_index(&self, index: &mut WorktreeIndex) -> Result<()> {
        let event_path = self.event_path();
        if let Some(parent) = event_path.parent() {
            fs::create_dir_all(parent)?;
        }
        let mut event_file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&event_path)
            .with_context(|| {
                format!(
                    "Failed to open authoritative event log {}",
                    event_path.display()
                )
            })?;
        for event in index.events.iter().skip(index.persisted_event_count) {
            let line = ron::to_string(event).context("Failed to serialize worktree event")?;
            use std::io::Write;
            writeln!(event_file, "{line}").context("Failed to append worktree event")?;
        }
        event_file
            .sync_data()
            .context("Failed to flush worktree event log")?;
        index.persisted_event_count = index.events.len();
        let text = ron::ser::to_string_pretty(index, ron::ser::PrettyConfig::new())
            .context("Failed to serialize worktree RON index")?;
        Self::atomic_write(&self.index_path(), &text)
    }

    fn now() -> String {
        chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
    }

    #[allow(clippy::too_many_arguments)]
    fn emit_span(
        name: &str,
        lane: &str,
        task_id: Option<&str>,
        worker_id: Option<&str>,
        attempt: u32,
        epoch: u64,
        state: WorktreeState,
        outcome: &str,
        started: Instant,
    ) {
        let span = tracing::info_span!(
            "worktree.lane",
            worktree.operation = name,
            worktree.lane = lane,
            task.id = task_id.unwrap_or_default(),
            task.attempt = attempt,
            worker.id = worker_id.unwrap_or_default(),
            worktree.branch = tracing::field::Empty,
            worktree.state = state.as_str(),
            worktree.outcome = outcome,
            worktree.duration_ms = tracing::field::Empty,
        );
        let _guard = span.enter();
        span.record(
            "worktree.duration_ms",
            started.elapsed().as_millis().try_into().unwrap_or(u64::MAX),
        );
        let _ = epoch;
    }

    async fn dispatch(
        &self,
        event: HookEvent,
        record: &WorktreeRecord,
        worker_id: Option<&str>,
        detail: &str,
    ) {
        let summary = format!(
            "worktree_events[1]{{lane,task_id,attempt,worker_id,state,outcome}}:{},{},{},{},{},{}",
            crate::types::toon_string(&record.name),
            crate::types::toon_string(record.task_id.as_deref().unwrap_or_default()),
            record.attempt,
            crate::types::toon_string(worker_id.unwrap_or_default()),
            crate::types::toon_string(record.status.as_str()),
            crate::types::toon_string(detail),
        );
        let _ = self
            .hooks
            .dispatch(HookContext {
                event: event.as_name().to_owned(),
                tool_name: Some("worktree".to_owned()),
                tool_input: Some(format!(
                    "worktree_summary[1]{{task_id,attempt,epoch,state,outcome}}:{},{},{},{},{}",
                    crate::types::toon_string(record.task_id.as_deref().unwrap_or_default()),
                    record.attempt,
                    record.active_epoch,
                    crate::types::toon_string(record.status.as_str()),
                    crate::types::toon_string(detail),
                )),
                tool_output: Some(summary),
                prompt: None,
                subagent_name: worker_id.map(str::to_owned),
                recovery: None,
            })
            .await;
    }

    fn append_event(
        index: &mut WorktreeIndex,
        record: &WorktreeRecord,
        event: &str,
        worker_id: Option<&str>,
        detail: &str,
    ) {
        index.events.push(WorktreeEvent {
            at: Self::now(),
            event: event.to_owned(),
            lane: record.name.clone(),
            task_id: record.task_id.clone(),
            worker_id: worker_id.map(str::to_owned),
            attempt: record.attempt,
            epoch: record.active_epoch,
            detail: detail.to_owned(),
        });
        if index.events.len() > 256 {
            let excess = index.events.len() - 256;
            index.events.drain(..excess);
        }
    }

    #[instrument(name = "worktree.create", skip(self, task_id), fields(worktree.lane = %name, task.id = task_id.unwrap_or_default(), task.attempt = attempt))]
    pub async fn create(
        &self,
        name: &str,
        task_id: Option<&str>,
        attempt: u32,
    ) -> Result<WorktreeRecord> {
        let started = Instant::now();
        Self::validate_lane_name(name)?;
        let lane_path = self.contain_path(Path::new(name))?;
        if lane_path.exists() {
            bail!("Worktree lane '{}' already exists", name);
        }
        let branch = format!("lane/{name}");
        let output = timeout(
            Duration::from_secs(self.config.command_timeout_secs),
            Command::new("git")
                .arg("-C")
                .arg(&self.config.repository_root)
                .args(["worktree", "add", "-b"])
                .arg(&branch)
                .arg(&lane_path)
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .output(),
        )
        .await
        .with_context(|| "Timed out while creating git worktree")?
        .with_context(|| "Failed to spawn git worktree add")?;
        if !output.status.success() {
            bail!(
                "git worktree add failed: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            );
        }

        let record = WorktreeRecord {
            name: name.to_owned(),
            path: lane_path,
            branch,
            task_id: task_id.map(str::to_owned),
            attempt,
            status: WorktreeState::Created,
            last_entered_at: None,
            last_command_preview: None,
            closeout: None,
            active_worker: None,
            active_epoch: 0,
            lease_expires_at: None,
        };
        let file = self.lock()?;
        let mut index = self.read_index()?;
        index.lanes.insert(name.to_owned(), record.clone());
        Self::append_event(&mut index, &record, "create", None, "lane_created");
        self.write_index(&mut index)?;
        Self::unlock(&file)?;
        Self::emit_span(
            "create",
            name,
            task_id,
            None,
            attempt,
            0,
            WorktreeState::Created,
            "ok",
            started,
        );
        self.dispatch(
            HookEvent::WorktreeLaneCreated,
            &record,
            None,
            "lane_created",
        )
        .await;
        Ok(record)
    }

    pub fn list_all(&self) -> Result<Vec<WorktreeRecord>> {
        let file = self.lock()?;
        let result = self.read_index().map(|i| i.lanes.into_values().collect());
        Self::unlock(&file)?;
        result
    }

    pub fn status(&self, name: &str) -> Result<Option<WorktreeRecord>> {
        let file = self.lock()?;
        let result = self.read_index().map(|i| i.lanes.get(name).cloned());
        Self::unlock(&file)?;
        result
    }

    #[instrument(name = "worktree.enter", skip(self), fields(worktree.lane = %name, task.id = %task_id, task.attempt = attempt, worker.id = %worker_id))]
    pub async fn enter(
        &self,
        name: &str,
        task_id: &str,
        worker_id: &str,
        attempt: u32,
        epoch: u64,
    ) -> Result<WorktreeRecord> {
        let started = Instant::now();
        let file = self.lock()?;
        let index = self.read_index()?;
        let record = index.lanes.get(name).cloned();
        let Some(mut record) = record else {
            Self::unlock(&file)?;
            bail!("Worktree lane '{}' does not exist", name);
        };
        if record
            .task_id
            .as_deref()
            .is_some_and(|bound| bound != task_id)
        {
            Self::unlock(&file)?;
            bail!("Lane/task binding mismatch");
        }
        if record.attempt != attempt {
            Self::unlock(&file)?;
            bail!(
                "Lane attempt mismatch: lane={} call={}",
                record.attempt,
                attempt
            );
        }
        Self::unlock(&file)?;
        let task = self.tasks.get_task(task_id).await?;
        let Some(task) = task else {
            bail!("Task '{}' does not exist", task_id);
        };
        if task
            .owner
            .as_deref()
            .is_some_and(|owner| owner != worker_id)
            || task.binding_attempt != attempt
            || (task.binding_epoch != 0 && task.binding_epoch != epoch)
        {
            bail!("Stale worker/task binding rejected");
        }
        let _ = self
            .tasks
            .update_task(
                task_id,
                TaskUpdateInput {
                    worktree: Some(Some(name.to_owned())),
                    worktree_state: Some(Some(WorktreeState::Entered.as_str().to_owned())),
                    binding_epoch: Some(epoch),
                    binding_attempt: Some(attempt),
                    lease_expires_at: None,
                    ..Default::default()
                },
            )
            .await?;
        record.task_id = Some(task_id.to_owned());
        record.attempt = attempt;
        record.status = WorktreeState::Entered;
        record.last_entered_at = Some(Self::now());
        record.active_worker = Some(worker_id.to_owned());
        record.active_epoch = epoch;
        let file = self.lock()?;
        let mut index = self.read_index()?;
        index.lanes.insert(name.to_owned(), record.clone());
        Self::append_event(
            &mut index,
            &record,
            "enter",
            Some(worker_id),
            "lane_entered",
        );
        self.write_index(&mut index)?;
        Self::unlock(&file)?;
        Self::emit_span(
            "enter",
            name,
            Some(task_id),
            Some(worker_id),
            attempt,
            epoch,
            WorktreeState::Entered,
            "ok",
            started,
        );
        self.dispatch(
            HookEvent::WorktreeLaneEntered,
            &record,
            Some(worker_id),
            "lane_entered",
        )
        .await;
        Ok(record)
    }

    #[allow(clippy::too_many_arguments)]
    #[instrument(name = "worktree.run", skip(self, command), fields(worktree.lane = %name, task.id = %task_id, task.attempt = attempt, worker.id = %worker_id))]
    pub async fn run(
        &self,
        name: &str,
        task_id: &str,
        worker_id: &str,
        attempt: u32,
        epoch: u64,
        command: &str,
        args: &[String],
    ) -> Result<std::process::Output> {
        let started = Instant::now();
        let record = self.status(name)?.context("Worktree lane does not exist")?;
        if record.task_id.as_deref() != Some(task_id)
            || record.attempt != attempt
            || record.active_worker.as_deref() != Some(worker_id)
            || record.active_epoch != epoch
        {
            bail!("Worktree lane/worker/attempt mismatch");
        }
        let task = self.tasks.get_task(task_id).await?;
        let Some(task) = task else {
            bail!("Task '{}' does not exist", task_id);
        };
        if task.owner.as_deref() != Some(worker_id)
            || task.binding_attempt != attempt
            || task.binding_epoch != epoch
        {
            bail!("Stale task lease rejected");
        }

        let preview: String = std::iter::once(command)
            .chain(args.iter().map(String::as_str))
            .collect::<Vec<_>>()
            .join(" ");
        let preview = preview.chars().take(256).collect::<String>();
        let file = self.lock()?;
        let mut index = self.read_index()?;
        if let Some(record) = index.lanes.get_mut(name) {
            record.status = WorktreeState::Running;
            record.last_command_preview = Some(preview.clone());
        }
        self.write_index(&mut index)?;
        Self::unlock(&file)?;

        let output = timeout(
            Duration::from_secs(self.config.command_timeout_secs),
            Command::new(command)
                .args(args)
                .current_dir(&record.path)
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .output(),
        )
        .await
        .with_context(|| "Timed out while running worktree command")?
        .with_context(|| "Failed to spawn worktree command")?;

        let state = if output.status.success() {
            WorktreeState::Entered
        } else {
            WorktreeState::Quarantined
        };
        let file = self.lock()?;
        let mut index = self.read_index()?;
        let event_record = if let Some(record) = index.lanes.get_mut(name) {
            record.status = state;
            record.clone()
        } else {
            record.clone()
        };
        Self::append_event(
            &mut index,
            &event_record,
            "run",
            Some(worker_id),
            if output.status.success() {
                "succeeded"
            } else {
                "failed"
            },
        );
        self.write_index(&mut index)?;
        Self::unlock(&file)?;
        let outcome = if output.status.success() {
            "ok"
        } else {
            "error"
        };
        Self::emit_span(
            "run",
            name,
            Some(task_id),
            Some(worker_id),
            attempt,
            epoch,
            state,
            outcome,
            started,
        );
        if output.status.success() {
            self.dispatch(
                HookEvent::WorktreeLaneRun,
                &record,
                Some(worker_id),
                "run_succeeded",
            )
            .await;
        } else {
            self.dispatch(
                HookEvent::WorktreeLaneFailure,
                &record,
                Some(worker_id),
                "run_failed",
            )
            .await;
        }
        Ok(output)
    }

    fn dirty(&self, record: &WorktreeRecord) -> Result<bool> {
        let output = std::process::Command::new("git")
            .arg("-C")
            .arg(&record.path)
            .args(["status", "--porcelain"])
            .output()
            .context("Failed to inspect worktree dirty state")?;
        Ok(!output.stdout.is_empty())
    }

    #[allow(clippy::too_many_arguments)]
    #[instrument(name = "worktree.closeout", skip(self), fields(worktree.lane = %name, task.id = %task_id, task.attempt = attempt, worker.id = %worker_id))]
    pub async fn closeout(
        &self,
        name: &str,
        task_id: &str,
        worker_id: &str,
        attempt: u32,
        epoch: u64,
        remove: bool,
        force: bool,
    ) -> Result<WorktreeRecord> {
        let started = Instant::now();
        let file = self.lock()?;
        let index = self.read_index()?;
        let mut record = index
            .lanes
            .get(name)
            .cloned()
            .context("Worktree lane does not exist")?;
        if record.task_id.as_deref() != Some(task_id)
            || record.attempt != attempt
            || record.active_worker.as_deref() != Some(worker_id)
            || record.active_epoch != epoch
        {
            Self::unlock(&file)?;
            bail!("Stale lane closeout rejected");
        }
        Self::unlock(&file)?;
        let task = self.tasks.get_task(task_id).await?;
        let Some(task) = task else {
            bail!("Task '{}' does not exist", task_id);
        };
        if task.owner.as_deref() != Some(worker_id)
            || task.binding_attempt != attempt
            || task.binding_epoch != epoch
        {
            bail!("Stale task lease closeout rejected");
        }
        if record.status == WorktreeState::Running {
            bail!("Active lane execution prevents closeout");
        }
        let dirty = self.dirty(&record)?;
        if remove && dirty && !force {
            record.status = WorktreeState::DirtyRetained;
            record.closeout = Some(WorktreeCloseout {
                removed: false,
                dirty: true,
                force: false,
                outcome: "dirty_retained".to_owned(),
                closed_at: Self::now(),
            });
            let file = self.lock()?;
            let mut index = self.read_index()?;
            index.lanes.insert(name.to_owned(), record.clone());
            Self::append_event(
                &mut index,
                &record,
                "dirty_retained",
                Some(worker_id),
                "remove_refused_dirty",
            );
            self.write_index(&mut index)?;
            Self::unlock(&file)?;
            self.dispatch(
                HookEvent::WorktreeLaneDirtyRetained,
                &record,
                Some(worker_id),
                "dirty_retained",
            )
            .await;
            bail!("Dirty worktree lane '{}' was retained", name);
        }
        if remove && dirty && force {
            let allowed = self
                .permissions
                .lock()
                .map(|manager| {
                    matches!(
                        manager
                            .check(
                                "worktree_closeout",
                                &format!(r#"{{"name":"{}","force":true,"remove":true}}"#, name)
                            )
                            .0,
                        PermissionBehavior::Allow
                    )
                })
                .unwrap_or(false);
            if !allowed {
                Self::unlock(&file)?;
                bail!("Permission denied for force removal of dirty lane");
            }
        }
        if remove {
            let mut command = std::process::Command::new("git");
            command
                .arg("-C")
                .arg(&self.config.repository_root)
                .args(["worktree", "remove"]);
            if force {
                command.arg("--force");
            }
            command.arg(&record.path);
            let output = command.output().context("Failed to remove git worktree")?;
            if !output.status.success() {
                record.status = WorktreeState::Quarantined;
                record.closeout = Some(WorktreeCloseout {
                    removed: false,
                    dirty,
                    force,
                    outcome: "quarantined".to_owned(),
                    closed_at: Self::now(),
                });
                let file = self.lock()?;
                let mut index = self.read_index()?;
                index.lanes.insert(name.to_owned(), record.clone());
                Self::append_event(
                    &mut index,
                    &record,
                    "quarantine",
                    Some(worker_id),
                    "remove_failed",
                );
                self.write_index(&mut index)?;
                Self::unlock(&file)?;
                self.dispatch(
                    HookEvent::WorktreeLaneQuarantine,
                    &record,
                    Some(worker_id),
                    "remove_failed",
                )
                .await;
                bail!("git worktree remove failed");
            }
        }
        record.status = WorktreeState::Closed;
        record.closeout = Some(WorktreeCloseout {
            removed: remove,
            dirty,
            force,
            outcome: "closed".to_owned(),
            closed_at: Self::now(),
        });
        record.active_worker = None;
        record.active_epoch = 0;
        let file = self.lock()?;
        let mut index = self.read_index()?;
        index.lanes.insert(name.to_owned(), record.clone());
        Self::append_event(
            &mut index,
            &record,
            "closeout",
            Some(worker_id),
            record
                .closeout
                .as_ref()
                .map(|c| c.outcome.as_str())
                .unwrap_or("closed"),
        );
        self.write_index(&mut index)?;
        Self::unlock(&file)?;

        self.tasks
            .update_task(
                task_id,
                TaskUpdateInput {
                    worktree: Some(None),
                    worktree_state: Some(None),
                    last_worktree: Some(Some(record.name.clone())),
                    closeout: Some(
                        record
                            .closeout
                            .as_ref()
                            .map(ron::ser::to_string)
                            .transpose()?,
                    ),
                    binding_epoch: Some(0),
                    binding_attempt: Some(attempt),
                    ..Default::default()
                },
            )
            .await?;

        Self::emit_span(
            "closeout",
            name,
            Some(task_id),
            Some(worker_id),
            attempt,
            epoch,
            record.status,
            "ok",
            started,
        );
        self.dispatch(
            HookEvent::WorktreeLaneCloseout,
            &record,
            Some(worker_id),
            "closed",
        )
        .await;
        Ok(record)
    }

    pub fn events(&self, limit: Option<usize>) -> Result<Vec<WorktreeEvent>> {
        let file = self.lock()?;
        let log = self.event_path();
        let content = match fs::read_to_string(&log) {
            Ok(content) => content,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => String::new(),
            Err(error) => return Err(error.into()),
        };
        let mut events = content
            .lines()
            .map(|line| {
                ron::from_str::<WorktreeEvent>(line)
                    .context("Invalid event in append-only worktree log")
            })
            .collect::<Result<Vec<_>>>()?;
        if let Some(limit) = limit {
            let start = events.len().saturating_sub(limit);
            events.drain(..start);
        }
        Self::unlock(&file)?;
        Ok(events)
    }

    pub fn sub_agent(
        &self,
        prompt: &str,
        task_id: Option<&str>,
        worktree: Option<&str>,
    ) -> Result<ScopedSubagent> {
        if let (Some(task_id), Some(worktree)) = (task_id, worktree) {
            let lane = self
                .status(worktree)?
                .context("Scoped worktree lane does not exist")?;
            if lane.task_id.as_deref() != Some(task_id) {
                bail!("sub_agent task_id/worktree mismatch");
            }
        }
        if let Some(task_id) = task_id {
            let lane = self
                .list_all()?
                .into_iter()
                .find(|lane| lane.task_id.as_deref() == Some(task_id));
            if lane.is_none() {
                bail!("Task '{}' is not bound to a worktree lane", task_id);
            }
        }
        if let Some(worktree) = worktree
            && self.status(worktree)?.is_none()
        {
            bail!("Worktree lane '{}' does not exist", worktree);
        }
        if task_id.is_none() && worktree.is_none() && !self.config.allow_root_fallback {
            bail!("Root-workspace fallback is disabled; specify task_id or worktree");
        }
        Ok(ScopedSubagent {
            prompt: prompt.to_owned(),
            task_id: task_id.map(str::to_owned),
            worktree: worktree.map(str::to_owned),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::{
        fs,
        process::Command,
        sync::{Arc, Mutex},
        time::{SystemTime, UNIX_EPOCH},
    };

    use crate::{
        hooks::HookDispatcher,
        permission::PermissionManager,
        tasks::{NaiveTaskSystem, TaskBackend, TaskCreateInput, TaskSystemConfig},
    };

    use super::{WorktreeManager, WorktreeManagerConfig};

    fn temp_root(label: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!(
            "worktree-{label}-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    fn git(root: &std::path::Path, args: &[&str]) {
        let output = Command::new("git")
            .arg("-C")
            .arg(root)
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    async fn setup(label: &str) -> (std::path::PathBuf, Arc<NaiveTaskSystem>, WorktreeManager) {
        let root = temp_root(label);
        fs::create_dir_all(&root).unwrap();
        git(&root, &["init", "-q"]);
        git(&root, &["config", "user.email", "worktree@example.invalid"]);
        git(&root, &["config", "user.name", "Worktree Test"]);
        fs::write(root.join("README"), "base").unwrap();
        git(&root, &["add", "README"]);
        git(
            &root,
            &["-c", "commit.gpgsign=false", "commit", "-qm", "initial"],
        );

        let lane_root = root.join(".lanes");
        fs::create_dir_all(&lane_root).unwrap();
        let task_dir = root.join("tasks");
        let task_config = TaskSystemConfig {
            backend: "naive_task_system".to_owned(),
            storage_dir: task_dir,
            ..TaskSystemConfig::default()
        };
        let tasks = Arc::new(NaiveTaskSystem::open(&task_config).unwrap());
        let manager = WorktreeManager::new(
            WorktreeManagerConfig::new(&lane_root, &root, false),
            tasks.clone(),
            Arc::new(HookDispatcher::disabled()),
            Arc::new(Mutex::new(PermissionManager::allow_all_for_tests())),
        )
        .unwrap();
        (root, tasks, manager)
    }

    async fn seed_bound_lane(
        tasks: &Arc<NaiveTaskSystem>,
        manager: &WorktreeManager,
        lane_name: &str,
        worker_id: &str,
        epoch: u64,
    ) -> (String, u32) {
        let task = tasks
            .create_task(TaskCreateInput {
                subject: format!("task for {lane_name}"),
                ..Default::default()
            })
            .await
            .unwrap();
        let task = tasks
            .claim_task(&task.id, worker_id, "builder", "test")
            .await
            .unwrap()
            .unwrap();
        let attempt = task.attempt_count.max(1);
        tasks
            .update_task(
                &task.id,
                crate::tasks::TaskUpdateInput {
                    binding_epoch: Some(epoch),
                    binding_attempt: Some(attempt),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        manager
            .create(lane_name, Some(&task.id), attempt)
            .await
            .unwrap();
        manager
            .enter(lane_name, &task.id, worker_id, attempt, epoch)
            .await
            .unwrap();
        (task.id, attempt)
    }

    #[tokio::test]
    async fn otel_lane_creation_and_task_binding_rejects_mismatches() {
        let (_root, tasks, manager) = setup("binding").await;
        let task = tasks
            .create_task(TaskCreateInput {
                subject: "isolated task".to_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        let task = tasks
            .claim_task(&task.id, "worker-a", "builder", "test")
            .await
            .unwrap()
            .unwrap();
        tasks
            .update_task(
                &task.id,
                crate::tasks::TaskUpdateInput {
                    binding_epoch: Some(7),
                    binding_attempt: Some(task.attempt_count.max(1)),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let lane = manager
            .create("lane-a", Some(&task.id), task.attempt_count.max(1))
            .await
            .unwrap();
        assert_eq!(lane.status, super::WorktreeState::Created);

        let mismatch = manager
            .enter(
                "lane-a",
                "other-task",
                "worker-a",
                task.attempt_count.max(1),
                7,
            )
            .await;
        assert!(mismatch.is_err());
        assert!(
            manager
                .sub_agent("prompt", Some("other-task"), Some("lane-a"))
                .is_err()
        );
    }

    #[tokio::test]
    async fn otel_stale_closeout_and_dirty_retained_rules() {
        let (_root, tasks, manager) = setup("closeout").await;
        let task = tasks
            .create_task(TaskCreateInput {
                subject: "dirty task".to_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        let task = tasks
            .claim_task(&task.id, "worker-a", "builder", "test")
            .await
            .unwrap()
            .unwrap();
        let attempt = task.attempt_count.max(1);
        tasks
            .update_task(
                &task.id,
                crate::tasks::TaskUpdateInput {
                    binding_epoch: Some(3),
                    binding_attempt: Some(attempt),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let lane = manager
            .create("lane-dirty", Some(&task.id), attempt)
            .await
            .unwrap();
        manager
            .enter("lane-dirty", &task.id, "worker-a", attempt, 3)
            .await
            .unwrap();

        let stale = manager
            .closeout("lane-dirty", &task.id, "worker-b", attempt, 3, false, false)
            .await;
        assert!(stale.is_err());

        fs::write(lane.path.join("untracked.txt"), "dirty").unwrap();
        let retained = manager
            .closeout("lane-dirty", &task.id, "worker-a", attempt, 3, true, false)
            .await;
        assert!(retained.is_err());
        assert_eq!(
            manager.status("lane-dirty").unwrap().unwrap().status,
            super::WorktreeState::DirtyRetained
        );
        assert!(lane.path.exists());
        assert_eq!(
            fs::read_to_string(lane.path.join("untracked.txt")).unwrap(),
            "dirty"
        );
        let retained = manager.status("lane-dirty").unwrap().unwrap();
        let closeout = retained.closeout.unwrap();
        assert!(!closeout.removed);
        assert!(closeout.dirty);
        assert!(!closeout.force);
        assert_eq!(closeout.outcome, "dirty_retained");

        let forced = manager
            .closeout("lane-dirty", &task.id, "worker-a", attempt, 3, true, true)
            .await;
        assert!(forced.is_ok(), "forced closeout failed: {:?}", forced.err());
    }

    #[tokio::test]
    async fn otel_lease_reclaim_fences_stale_worktree_worker_epoch() {
        let (root, tasks, manager) = setup("stale-epoch").await;
        let old_epoch = 7;
        let new_epoch = 8;
        let (task_id, old_attempt) =
            seed_bound_lane(&tasks, &manager, "lane-old", "worker-old", old_epoch).await;
        tasks
            .update_task(
                &task_id,
                crate::tasks::TaskUpdateInput {
                    lease_expires_at: Some(Some("2000-01-01T00:00:00Z".to_owned())),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        let reclaimed = tasks
            .auto_claim_task("worker-new", "builder")
            .await
            .unwrap()
            .expect("expired lease should be reclaimed");
        assert_eq!(reclaimed.attempt_count, old_attempt + 1);
        assert_eq!(reclaimed.owner.as_deref(), Some("worker-new"));
        let new_attempt = reclaimed.attempt_count;
        tasks
            .update_task(
                &task_id,
                crate::tasks::TaskUpdateInput {
                    binding_epoch: Some(new_epoch),
                    binding_attempt: Some(new_attempt),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        manager
            .create("lane-new", Some(&task_id), new_attempt)
            .await
            .unwrap();
        manager
            .enter("lane-new", &task_id, "worker-new", new_attempt, new_epoch)
            .await
            .unwrap();

        let stale_run = manager
            .run(
                "lane-old",
                &task_id,
                "worker-old",
                old_attempt,
                old_epoch,
                "true",
                &[],
            )
            .await;
        assert!(stale_run.is_err());
        let stale_closeout = manager
            .closeout(
                "lane-old",
                &task_id,
                "worker-old",
                old_attempt,
                old_epoch,
                false,
                false,
            )
            .await;
        assert!(stale_closeout.is_err());
        assert_eq!(
            manager.status("lane-old").unwrap().unwrap().status,
            super::WorktreeState::Entered
        );

        drop(manager);
        drop(tasks);
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn otel_symlink_traversal_environment_escape_and_root_fallback_are_rejected() {
        let (root, tasks, manager) = setup("escape").await;
        let outside = root.join("outside");
        fs::create_dir_all(&outside).unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(&outside, manager.config.lane_root.join("linked-outside"))
            .unwrap();

        assert!(manager.create("../escape", None, 1).await.is_err());
        assert!(
            manager
                .create("$HOME/../../outside", None, 1)
                .await
                .is_err()
        );
        #[cfg(unix)]
        assert!(manager.create("linked-outside", None, 1).await.is_err());
        assert!(!outside.join(".git").exists());
        assert!(manager.sub_agent("prompt", None, None).is_err());

        let environment_name = "$HOME";
        let literal_lane = manager
            .create(environment_name, None, 1)
            .await
            .expect("environment-variable text must not expand outside the lane root");
        assert_eq!(
            literal_lane.path,
            manager.config.lane_root.join(environment_name)
        );
        assert!(literal_lane.path.starts_with(&manager.config.lane_root));
        git(
            &root,
            &[
                "worktree",
                "remove",
                "--force",
                literal_lane.path.to_str().unwrap(),
            ],
        );

        drop(manager);
        drop(tasks);
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn otel_sub_agent_rejects_scope_mismatch_and_requires_approved_root_fallback() {
        let (root, tasks, manager) = setup("sub-agent-scope").await;
        manager
            .create("lane-scoped", Some("task-a"), 1)
            .await
            .unwrap();
        let mismatch = manager.sub_agent("prompt", Some("task-b"), Some("lane-scoped"));
        assert!(mismatch.is_err());
        assert!(manager.sub_agent("prompt", None, None).is_err());

        let approved_manager = WorktreeManager::new(
            WorktreeManagerConfig::new(&manager.config.lane_root, &root, true),
            tasks.clone(),
            Arc::new(HookDispatcher::disabled()),
            Arc::new(Mutex::new(PermissionManager::allow_all_for_tests())),
        )
        .unwrap();
        let fallback = approved_manager.sub_agent("prompt", None, None).unwrap();
        assert_eq!(fallback.task_id, None);
        assert_eq!(fallback.worktree, None);

        drop(approved_manager);
        drop(manager);
        drop(tasks);
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn otel_concurrent_index_events_lock_and_round_trip() {
        let (_root, _tasks, manager) = setup("concurrent").await;
        let manager = Arc::new(manager);
        let mut handles = Vec::new();
        for index in 0..4 {
            let manager = Arc::clone(&manager);
            handles.push(tokio::spawn(async move {
                manager.create(&format!("lane-{index}"), None, 1).await
            }));
        }
        for handle in handles {
            assert!(handle.await.unwrap().is_ok());
        }
        assert_eq!(manager.list_all().unwrap().len(), 4);
        assert!(!manager.events(None).unwrap().is_empty());
        let event_log = manager.config.lane_root.join("events.ronl");
        let event_count = fs::read_to_string(&event_log).unwrap().lines().count();
        assert_eq!(event_count, 4);
        assert_eq!(manager.events(Some(1)).unwrap().len(), 1);
        assert_eq!(
            fs::read_to_string(&event_log).unwrap().lines().count(),
            event_count
        );
    }

    #[tokio::test]
    async fn otel_parallel_creates_and_closeouts_preserve_index_and_event_log() {
        let (root, tasks, manager) = setup("mixed-index-contention").await;
        let manager = Arc::new(manager);
        let closeout_count = 2;
        let mut closeouts = Vec::new();
        for index in 0..closeout_count {
            let lane_name = format!("closing-{index}");
            let worker_id = format!("worker-{index}");
            let (task_id, attempt) =
                seed_bound_lane(&tasks, &manager, &lane_name, &worker_id, index as u64 + 10).await;
            closeouts.push((lane_name, worker_id, task_id, attempt, index as u64 + 10));
        }

        let create_count = 4;
        let barrier = Arc::new(tokio::sync::Barrier::new(
            create_count + closeouts.len() + 1,
        ));
        let mut jobs = Vec::new();
        for index in 0..create_count {
            let manager = Arc::clone(&manager);
            let barrier = Arc::clone(&barrier);
            jobs.push(tokio::spawn(async move {
                barrier.wait().await;
                manager.create(&format!("creating-{index}"), None, 1).await
            }));
        }
        for (lane_name, worker_id, task_id, attempt, epoch) in closeouts {
            let manager = Arc::clone(&manager);
            let barrier = Arc::clone(&barrier);
            jobs.push(tokio::spawn(async move {
                barrier.wait().await;
                manager
                    .closeout(
                        &lane_name, &task_id, &worker_id, attempt, epoch, true, false,
                    )
                    .await
            }));
        }
        barrier.wait().await;
        for job in jobs {
            job.await.unwrap().unwrap();
        }

        let lanes = manager.list_all().unwrap();
        assert_eq!(lanes.len(), create_count + closeout_count);
        assert_eq!(
            lanes
                .iter()
                .filter(|lane| lane.status == super::WorktreeState::Closed)
                .count(),
            closeout_count
        );
        assert_eq!(
            lanes
                .iter()
                .filter(|lane| lane.status == super::WorktreeState::Created)
                .count(),
            create_count
        );

        let events = manager.events(None).unwrap();
        assert_eq!(events.len(), create_count + closeout_count * 3);
        assert_eq!(
            events
                .iter()
                .filter(|event| event.event == "create")
                .count(),
            create_count + closeout_count
        );
        assert_eq!(
            events.iter().filter(|event| event.event == "enter").count(),
            closeout_count
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| event.event == "closeout")
                .count(),
            closeout_count
        );
        let event_log = manager.config.lane_root.join("events.ronl");
        assert_eq!(
            fs::read_to_string(&event_log).unwrap().lines().count(),
            events.len()
        );

        drop(manager);
        drop(tasks);
        fs::remove_dir_all(root).unwrap();
    }
}
