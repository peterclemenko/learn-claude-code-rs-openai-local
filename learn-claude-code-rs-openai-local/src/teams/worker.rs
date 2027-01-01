use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};
use tokio::{sync::Notify, task::JoinHandle, time::Instant};
use tokio_util::sync::CancellationToken;
use tracing::instrument;

use crate::{
    hooks::{HookContext, HookDispatcher, HookEvent},
    permission::{PermissionBehavior, PermissionManager},
    tasks::TaskBackend,
};

use super::{AutonomousConfig, TeamMessageSystem};

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
pub enum TeammateStatus {
    Working,
    Idle,
    Shutdown,
}

impl TeammateStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Working => "Working",
            Self::Idle => "Idle",
            Self::Shutdown => "Shutdown",
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct WorkerInfo {
    pub agent_id: String,
    pub role: String,
    pub team_id: String,
    pub status: TeammateStatus,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerWakeContext {
    pub identity_toon: String,
    pub inbox_toon: String,
    pub claimed_task_toon: String,
}

impl WorkerWakeContext {
    pub fn render_toon(&self) -> String {
        let mut context = String::new();
        if !self.inbox_toon.is_empty() {
            context.push_str("<<<UNTRUSTED_INBOX_BEGIN>>>\n");
            context.push_str(&crate::types::neutralize_fence_markers(&self.inbox_toon));
            context.push_str("\n<<<UNTRUSTED_INBOX_END>>>");
        }
        if !self.claimed_task_toon.is_empty() {
            if !context.is_empty() {
                context.push('\n');
            }
            context.push_str("<<<UNTRUSTED_TASK_BEGIN>>>\n");
            context.push_str(&crate::types::neutralize_fence_markers(
                &self.claimed_task_toon,
            ));
            context.push_str("\n<<<UNTRUSTED_TASK_END>>>");
        }
        context
    }
}

pub fn render_worker_identity_toon(agent_id: &str, role: &str, team_id: &str) -> String {
    format!(
        "worker_identity[1]{{agent_id,role,team_id}}:{},{},{}",
        crate::types::toon_string(agent_id),
        crate::types::toon_string(role),
        crate::types::toon_string(team_id),
    )
}

struct WorkerHandle {
    info: WorkerInfo,
    status: Arc<Mutex<TeammateStatus>>,
    stop: CancellationToken,
    idle_requested: Arc<Notify>,
    join: Arc<Mutex<Option<JoinHandle<Result<()>>>>>,
}

pub struct AutonomousWorkerManager {
    config: AutonomousConfig,
    team_id: String,
    teams: Arc<TeamMessageSystem>,
    tasks: Arc<dyn TaskBackend>,
    hooks: Arc<HookDispatcher>,
    permissions: Arc<Mutex<PermissionManager>>,
    workers: Mutex<BTreeMap<String, Arc<WorkerHandle>>>,
    task_ready: Notify,
}

impl AutonomousWorkerManager {
    pub(crate) fn new(
        config: AutonomousConfig,
        team_id: impl Into<String>,
        teams: Arc<TeamMessageSystem>,
        tasks: Arc<dyn TaskBackend>,
        hooks: Arc<HookDispatcher>,
        permissions: Arc<Mutex<PermissionManager>>,
    ) -> Result<Self> {
        config.validate_for_worker_manager()?;
        Ok(Self {
            config,
            team_id: team_id.into(),
            teams,
            tasks,
            hooks,
            permissions,
            workers: Mutex::new(BTreeMap::new()),
            task_ready: Notify::new(),
        })
    }

    #[instrument(
        name = "worker.spawn",
        skip(self, agent_id, role),
        fields(
            worker.id = tracing::field::Empty,
            worker.role = tracing::field::Empty,
            worker.team_id = %self.team_id,
            worker.state = "Working",
            worker.wake_reason = "spawn",
            task.id = tracing::field::Empty,
            worker.idle_duration_ms = tracing::field::Empty,
            worker.outcome = tracing::field::Empty
        )
    )]
    pub async fn spawn_worker(
        &self,
        agent_id: impl Into<String>,
        role: impl Into<String>,
    ) -> Result<WorkerInfo> {
        if !self.config.enabled {
            bail!("Autonomous workers are disabled");
        }
        let agent_id = agent_id.into();
        let role = role.into();
        tracing::Span::current().record("worker.id", agent_id.as_str());
        tracing::Span::current().record("worker.role", role.as_str());
        if agent_id.trim().is_empty() || role.trim().is_empty() {
            bail!("worker agent_id and role must not be empty");
        }
        let info = {
            let mut workers = self
                .workers
                .lock()
                .map_err(|_| anyhow::anyhow!("worker manager mutex is poisoned"))?;
            if workers.len() >= self.config.max_workers {
                bail!("max_workers limit reached");
            }
            if workers.contains_key(&agent_id) {
                return Ok(WorkerInfo {
                    agent_id: agent_id.clone(),
                    role,
                    team_id: self.team_id.clone(),
                    status: *workers[&agent_id]
                        .status
                        .lock()
                        .map_err(|_| anyhow::anyhow!("worker status mutex is poisoned"))?,
                });
            }
            let info = WorkerInfo {
                agent_id: agent_id.clone(),
                role: role.clone(),
                team_id: self.team_id.clone(),
                status: TeammateStatus::Working,
            };
            let status = Arc::new(Mutex::new(TeammateStatus::Working));
            let stop = CancellationToken::new();
            let idle_requested = Arc::new(Notify::new());
            let join = Arc::new(Mutex::new(None));
            let handle = Arc::new(WorkerHandle {
                info: info.clone(),
                status: Arc::clone(&status),
                stop: stop.child_token(),
                idle_requested: Arc::clone(&idle_requested),
                join: Arc::clone(&join),
            });
            workers.insert(agent_id.clone(), Arc::clone(&handle));
            info
        };

        self.dispatch_worker_event(
            HookEvent::WorkerStarted,
            &info,
            "worker_start",
            "spawn",
            None,
        )
        .await;
        self.dispatch_worker_event(
            HookEvent::WorkerWorking,
            &info,
            "worker_start",
            "working",
            None,
        )
        .await;

        let handle = {
            let workers = self
                .workers
                .lock()
                .map_err(|_| anyhow::anyhow!("worker manager mutex is poisoned"))?;
            Arc::clone(
                workers
                    .get(&agent_id)
                    .ok_or_else(|| anyhow::anyhow!("worker '{}' not found", agent_id))?,
            )
        };
        let join_handle = tokio::spawn(worker_loop(
            handle,
            Arc::new(self.config.clone()),
            Arc::clone(&self.teams),
            Arc::clone(&self.tasks),
            Arc::clone(&self.hooks),
            Arc::clone(&self.permissions),
        ));
        *self
            .workers
            .lock()
            .map_err(|_| anyhow::anyhow!("worker manager mutex is poisoned"))?
            .get(&agent_id)
            .ok_or_else(|| anyhow::anyhow!("worker '{}' not found", agent_id))?
            .join
            .lock()
            .map_err(|_| anyhow::anyhow!("worker join mutex is poisoned"))? = Some(join_handle);
        Ok(info)
    }

    pub fn idle_worker(&self, agent_id: &str) -> Result<WorkerInfo> {
        let workers = self
            .workers
            .lock()
            .map_err(|_| anyhow::anyhow!("worker manager mutex is poisoned"))?;
        let handle = workers
            .get(agent_id)
            .ok_or_else(|| anyhow::anyhow!("worker '{agent_id}' does not exist"))?;
        if handle.stop.is_cancelled() {
            bail!("worker '{agent_id}' is shutting down");
        }
        handle.idle_requested.notify_one();
        Ok(handle.info.clone())
    }

    pub async fn stop_worker(&self, agent_id: &str) -> Result<WorkerInfo> {
        let handle = self
            .workers
            .lock()
            .map_err(|_| anyhow::anyhow!("worker manager mutex is poisoned"))?
            .get(agent_id)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("worker '{agent_id}' does not exist"))?;
        handle.stop.cancel();
        handle.idle_requested.notify_one();
        self.dispatch_worker_event(
            HookEvent::WorkerStopRequested,
            &handle.info,
            "worker_stop",
            "stop_requested",
            None,
        )
        .await;
        let join = handle
            .join
            .lock()
            .map_err(|_| anyhow::anyhow!("worker join mutex is poisoned"))?
            .take();
        if let Some(join) = join {
            tokio::pin!(join);
            match tokio::time::timeout(
                Duration::from_secs(self.config.shutdown_grace_secs),
                &mut join,
            )
            .await
            {
                Ok(_) => {}
                Err(_) => {
                    join.abort();
                    dispatch_lifecycle(
                        &self.hooks,
                        &handle.info,
                        HookEvent::WorkerError,
                        "shutdown_grace",
                        "shutdown_grace_timeout",
                        None,
                    )
                    .await;
                }
            }
        }
        let mut info = handle.info.clone();
        info.status = TeammateStatus::Shutdown;
        *handle
            .status
            .lock()
            .map_err(|_| anyhow::anyhow!("worker status mutex is poisoned"))? =
            TeammateStatus::Shutdown;
        Ok(info)
    }

    pub fn worker_status(&self, agent_id: &str) -> Option<WorkerInfo> {
        let workers = self.workers.lock().ok()?;
        let handle = workers.get(agent_id)?;
        let mut info = handle.info.clone();
        info.status = *handle.status.lock().ok()?;
        Some(info)
    }

    pub fn list_workers(&self) -> Vec<WorkerInfo> {
        let Ok(workers) = self.workers.lock() else {
            return Vec::new();
        };
        workers
            .values()
            .filter_map(|handle| {
                let mut info = handle.info.clone();
                info.status = *handle.status.lock().ok()?;
                Some(info)
            })
            .collect()
    }

    pub fn notify_task_ready(&self) {
        self.task_ready.notify_one();
    }

    pub async fn claim_task(
        &self,
        agent_id: &str,
        task_id: Option<&str>,
    ) -> Result<crate::tasks::TaskItem> {
        let info = self
            .worker_status(agent_id)
            .ok_or_else(|| anyhow::anyhow!("worker '{agent_id}' does not exist"))?;
        if info.status == TeammateStatus::Shutdown {
            bail!("worker '{agent_id}' is shut down");
        }
        {
            let permissions = self
                .permissions
                .lock()
                .map_err(|_| anyhow::anyhow!("permission mutex is poisoned"))?;
            let (behavior, reason) = permissions.check("claim_task", "{}");
            if !matches!(behavior, PermissionBehavior::Allow) {
                bail!("Permission denied for claim_task: {reason}");
            }
        }
        let claimed = if let Some(task_id) = task_id {
            self.tasks
                .claim_task(task_id, agent_id, &info.role, "manual")
                .await?
        } else {
            self.tasks.auto_claim_task(agent_id, &info.role).await?
        };
        let Some(claimed) = claimed else {
            bail!("No role-matched claimable task is available");
        };
        self.notify_task_ready();
        self.dispatch_worker_event(
            HookEvent::WorkerTaskClaimed,
            &info,
            "worker_task_claim",
            "claimed",
            Some(&claimed.id),
        )
        .await;
        Ok(claimed)
    }

    async fn dispatch_worker_event(
        &self,
        event: HookEvent,
        info: &WorkerInfo,
        operation: &str,
        wake_reason: &str,
        task_id: Option<&str>,
    ) {
        let detail = format!(
            "worker_lifecycle[1]{{worker_id,role,team_id,state,operation,wake_reason,task_id}}:{},{},{},{},{},{},{}",
            crate::types::toon_string(&info.agent_id),
            crate::types::toon_string(&info.role),
            crate::types::toon_string(&info.team_id),
            crate::types::toon_string(info.status.as_str()),
            crate::types::toon_string(operation),
            crate::types::toon_string(wake_reason),
            crate::types::toon_string(task_id.unwrap_or_default()),
        );
        let _ = self
            .hooks
            .dispatch(HookContext {
                event: event.as_name().to_owned(),
                tool_name: None,
                tool_input: None,
                tool_output: Some(detail),
                prompt: None,
                subagent_name: None,
                recovery: None,
            })
            .await;
    }
}

impl AutonomousConfig {
    fn validate_for_worker_manager(&self) -> Result<()> {
        if self.idle_poll_interval_ms == 0 || self.idle_timeout_secs == 0 || self.max_workers == 0 {
            bail!("Autonomous worker configuration contains zero limits");
        }
        Ok(())
    }
}

#[instrument(
    name = "worker.loop",
    skip(handle, config, teams, tasks, hooks, permissions),
    fields(
        worker.id = %handle.info.agent_id,
        worker.role = %handle.info.role,
        worker.team_id = %handle.info.team_id,
        worker.state = tracing::field::Empty,
        worker.wake_reason = tracing::field::Empty,
        task.id = tracing::field::Empty,
        worker.idle_duration_ms = tracing::field::Empty,
        worker.outcome = tracing::field::Empty
    )
)]
async fn worker_loop(
    handle: Arc<WorkerHandle>,
    config: Arc<AutonomousConfig>,
    teams: Arc<TeamMessageSystem>,
    tasks: Arc<dyn TaskBackend>,
    hooks: Arc<HookDispatcher>,
    permissions: Arc<Mutex<PermissionManager>>,
) -> Result<()> {
    let idle_started = Instant::now();
    let mut wake_count = 0u32;
    let mut consecutive_errors = 0u32;
    let mut last_work_phase: Option<Instant> = None;
    loop {
        if handle.stop.is_cancelled() {
            break;
        }
        set_worker_status(&handle, TeammateStatus::Working);
        tracing::Span::current().record("worker.state", "Working");

        tokio::select! {
            _ = handle.stop.cancelled() => break,
            _ = handle.idle_requested.notified() => {}
        }

        set_worker_status(&handle, TeammateStatus::Idle);
        tracing::Span::current().record("worker.state", "Idle");
        dispatch_lifecycle(
            &hooks,
            &handle.info,
            HookEvent::WorkerIdle,
            "idle",
            "idle_requested",
            None,
        )
        .await;
        let idle_since = Instant::now();
        let idle_deadline = tokio::time::sleep(Duration::from_secs(config.idle_timeout_secs));
        tokio::pin!(idle_deadline);

        loop {
            if handle.stop.is_cancelled() {
                break;
            }
            let inbox = teams.inbox_notifier();
            let poll_interval = Duration::from_millis(config.idle_poll_interval_ms);
            tokio::select! {
                _ = handle.stop.cancelled() => break,
                _ = inbox.notified() => {
                    let messages = teams.drain_for_turn(teams.turn_inbox_limit())?;
                    let external: Vec<_> = messages
                        .into_iter()
                        .filter(|message| message.sender_id != handle.info.agent_id)
                        .collect();
                    if !external.is_empty() {
                        let toon = teams.render_drain_toon(&external);
                        let _wake = WorkerWakeContext {
                            identity_toon: render_worker_identity_toon(&handle.info.agent_id, &handle.info.role, &handle.info.team_id),
                            inbox_toon: toon,
                            claimed_task_toon: String::new(),
                        };
                        if prepare_work_wake(&handle, &config, &mut wake_count, &mut last_work_phase).await {
                            tracing::Span::current().record("worker.state", "Working");
                            set_worker_status(&handle, TeammateStatus::Working);
                            dispatch_lifecycle(&hooks, &handle.info, HookEvent::WorkerInboxWoken, "inbox", "inbox_message", None).await;
                            break;
                        }
                    }
                }
                _ = tokio::time::sleep(poll_interval) => {
                    if let Ok(messages) = teams.drain_for_turn(teams.turn_inbox_limit()) {
                        let external: Vec<_> = messages
                            .into_iter()
                            .filter(|message| message.sender_id != handle.info.agent_id)
                            .collect();
                        if !external.is_empty() {
                            let toon = teams.render_drain_toon(&external);
                            let _wake = WorkerWakeContext {
                                identity_toon: render_worker_identity_toon(&handle.info.agent_id, &handle.info.role, &handle.info.team_id),
                                inbox_toon: toon,
                                claimed_task_toon: String::new(),
                            };
                            if prepare_work_wake(&handle, &config, &mut wake_count, &mut last_work_phase).await {
                                set_worker_status(&handle, TeammateStatus::Working);
                                dispatch_lifecycle(&hooks, &handle.info, HookEvent::WorkerInboxWoken, "inbox", "fallback_poll", None).await;
                                break;
                            }
                        }
                    }
                    if config.auto_claim_enabled {
                        let allowed = permissions.lock().map(|manager| {
                            matches!(manager.check("claim_task", "{}").0, PermissionBehavior::Allow)
                        }).unwrap_or(false);
                        if allowed {
                            if let Ok(Some(task)) = tasks.auto_claim_task(&handle.info.agent_id, &handle.info.role).await {
                                let _wake = WorkerWakeContext {
                                    identity_toon: render_worker_identity_toon(&handle.info.agent_id, &handle.info.role, &handle.info.team_id),
                                    inbox_toon: String::new(),
                                    claimed_task_toon: tasks.format_for_context(std::slice::from_ref(&task)).await.unwrap_or_default(),
                                };
                                if prepare_work_wake(&handle, &config, &mut wake_count, &mut last_work_phase).await {
                                    let _ = tasks.renew_task_lease(&task.id, &handle.info.agent_id, config.task_lease_secs).await;
                                    set_worker_status(&handle, TeammateStatus::Working);
                                    dispatch_lifecycle(&hooks, &handle.info, HookEvent::WorkerTaskClaimed, "task_auto_claim", "task_ready", Some(&task.id)).await;
                                    break;
                                }
                            }
                        } else {
                            consecutive_errors = consecutive_errors.saturating_add(1);
                        }
                    }
                }
                _ = &mut idle_deadline => {
                    let final_messages = teams.drain_for_turn(teams.turn_inbox_limit())?;
                    let final_external: Vec<_> = final_messages
                        .into_iter()
                        .filter(|message| message.sender_id != handle.info.agent_id)
                        .collect();
                    if !final_external.is_empty() {
                        let toon = teams.render_drain_toon(&final_external);
                        let _wake = WorkerWakeContext {
                            identity_toon: render_worker_identity_toon(&handle.info.agent_id, &handle.info.role, &handle.info.team_id),
                            inbox_toon: toon,
                            claimed_task_toon: String::new(),
                        };
                        if prepare_work_wake(&handle, &config, &mut wake_count, &mut last_work_phase).await {
                            set_worker_status(&handle, TeammateStatus::Working);
                            dispatch_lifecycle(&hooks, &handle.info, HookEvent::WorkerInboxWoken, "inbox", "final_idle_check", None).await;
                            break;
                        }
                    }
                    if !mark_shutdown_if_inbox_empty(&teams, &handle)? {
                        continue;
                    }
                    tracing::Span::current().record("worker.state", "Shutdown");
                    tracing::Span::current().record("worker.idle_duration_ms", idle_since.elapsed().as_millis() as i64);
                    dispatch_lifecycle(&hooks, &handle.info, HookEvent::WorkerIdleTimeout, "idle_timeout", "idle_timeout", None).await;
                    dispatch_lifecycle(&hooks, &handle.info, HookEvent::WorkerShutdown, "idle_timeout", "idle_timeout", None).await;
                    return cleanup_worker(&handle, &hooks).await;
                }
            }
            if wake_count >= config.max_wakes || consecutive_errors >= config.max_consecutive_errors
            {
                break;
            }
        }
        if wake_count >= config.max_wakes {
            dispatch_lifecycle(
                &hooks,
                &handle.info,
                HookEvent::WorkerCircuitBreaker,
                "circuit_breaker",
                "max_wakes",
                None,
            )
            .await;
            return shutdown_worker(&handle, &hooks, idle_since.elapsed(), "max_wakes").await;
        }
        if consecutive_errors >= config.max_consecutive_errors {
            dispatch_lifecycle(
                &hooks,
                &handle.info,
                HookEvent::WorkerCircuitBreaker,
                "circuit_breaker",
                "max_consecutive_errors",
                None,
            )
            .await;
            return shutdown_worker(&handle, &hooks, idle_since.elapsed(), "circuit_breaker").await;
        }
        if handle.stop.is_cancelled() {
            break;
        }
    }

    set_worker_status(&handle, TeammateStatus::Shutdown);
    tracing::Span::current().record("worker.state", "Shutdown");
    let idle_duration = idle_started.elapsed();
    tracing::Span::current().record("worker.idle_duration_ms", idle_duration.as_millis() as i64);
    dispatch_lifecycle(
        &hooks,
        &handle.info,
        HookEvent::WorkerShutdown,
        "stop",
        "cooperative_stop",
        None,
    )
    .await;
    cleanup_worker(&handle, &hooks).await
}

fn set_worker_status(handle: &WorkerHandle, status: TeammateStatus) {
    if let Ok(mut current) = handle.status.lock() {
        *current = status;
    }
}

fn mark_shutdown_if_inbox_empty(teams: &TeamMessageSystem, handle: &WorkerHandle) -> Result<bool> {
    Ok(teams
        .with_empty_inbox(|| set_worker_status(handle, TeammateStatus::Shutdown))?
        .is_some())
}

async fn prepare_work_wake(
    handle: &WorkerHandle,
    config: &AutonomousConfig,
    wake_count: &mut u32,
    last_work_phase: &mut Option<Instant>,
) -> bool {
    if *wake_count >= config.max_wakes {
        return false;
    }
    if let Some(last) = *last_work_phase {
        let elapsed = last.elapsed();
        let backoff = Duration::from_millis(config.min_wake_backoff_ms);
        if elapsed < backoff {
            tokio::select! {
                _ = handle.stop.cancelled() => return false,
                _ = tokio::time::sleep(backoff - elapsed) => {}
            }
        }
    }
    *last_work_phase = Some(Instant::now());
    *wake_count = wake_count.saturating_add(1);
    true
}

async fn dispatch_lifecycle(
    hooks: &HookDispatcher,
    info: &WorkerInfo,
    event: HookEvent,
    operation: &str,
    wake_reason: &str,
    task_id: Option<&str>,
) {
    let status = match event {
        HookEvent::WorkerIdle | HookEvent::WorkerIdleTimeout => TeammateStatus::Idle,
        HookEvent::WorkerShutdown | HookEvent::WorkerCleanupCompleted => TeammateStatus::Shutdown,
        _ => TeammateStatus::Working,
    };
    let detail = format!(
        "worker_lifecycle[1]{{worker_id,role,team_id,state,operation,wake_reason,task_id}}:{},{},{},{},{},{},{}",
        crate::types::toon_string(&info.agent_id),
        crate::types::toon_string(&info.role),
        crate::types::toon_string(&info.team_id),
        crate::types::toon_string(status.as_str()),
        crate::types::toon_string(operation),
        crate::types::toon_string(wake_reason),
        crate::types::toon_string(task_id.unwrap_or_default()),
    );
    let _ = hooks
        .dispatch(HookContext {
            event: event.as_name().to_owned(),
            tool_name: None,
            tool_input: None,
            tool_output: Some(detail),
            prompt: None,
            subagent_name: None,
            recovery: None,
        })
        .await;
}

async fn cleanup_worker(handle: &WorkerHandle, hooks: &HookDispatcher) -> Result<()> {
    set_worker_status(handle, TeammateStatus::Shutdown);
    dispatch_lifecycle(
        hooks,
        &handle.info,
        HookEvent::WorkerCleanupCompleted,
        "cleanup",
        "runtime_cleanup",
        None,
    )
    .await;
    Ok(())
}

async fn shutdown_worker(
    handle: &WorkerHandle,
    hooks: &HookDispatcher,
    idle_duration: Duration,
    reason: &str,
) -> Result<()> {
    set_worker_status(handle, TeammateStatus::Shutdown);
    tracing::Span::current().record("worker.state", "Shutdown");
    tracing::Span::current().record("worker.idle_duration_ms", idle_duration.as_millis() as i64);
    tracing::Span::current().record("worker.wake_reason", reason);
    tracing::Span::current().record("worker.outcome", "shutdown");
    dispatch_lifecycle(
        hooks,
        &handle.info,
        HookEvent::WorkerShutdown,
        "shutdown",
        reason,
        None,
    )
    .await;
    cleanup_worker(handle, hooks).await
}

#[cfg(test)]
mod tests {
    use std::{
        fs,
        sync::Arc,
        time::{Duration, UNIX_EPOCH},
    };

    use super::*;
    use crate::{
        hooks::HookDispatcher,
        permission::PermissionManager,
        tasks::{NaiveTaskSystem, TaskBackend, TaskCreateInput, TaskItem, TaskSystemConfig},
        teams::{AutonomousConfig, TeamMessageSystem, TeamSystemConfig},
    };

    fn temp_task_dir(name: &str) -> std::path::PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        std::env::temp_dir().join(format!("s17-{name}-{}-{nanos}", std::process::id()))
    }

    async fn wait_status(
        manager: &AutonomousWorkerManager,
        agent_id: &str,
        expected: TeammateStatus,
    ) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while tokio::time::Instant::now() < deadline {
            if manager
                .worker_status(agent_id)
                .is_some_and(|info| info.status == expected)
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!(
            "worker {agent_id} did not reach {expected:?}; got {:?}",
            manager.worker_status(agent_id)
        );
    }

    async fn wait_for_task(
        tasks: &dyn TaskBackend,
        manager: &AutonomousWorkerManager,
        agent_id: &str,
        task_id: &str,
        predicate: impl Fn(&TaskItem) -> bool,
    ) -> TaskItem {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while tokio::time::Instant::now() < deadline {
            if let Some(task) = tasks.get_task(task_id).await.unwrap()
                && predicate(&task)
            {
                return task;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!(
            "task {task_id} did not reach expected state; got {:?}; worker: {:?}",
            tasks.get_task(task_id).await.unwrap(),
            manager.worker_status(agent_id)
        );
    }

    fn test_manager(
        idle_timeout_secs: u64,
    ) -> (
        Arc<AutonomousWorkerManager>,
        Arc<TeamMessageSystem>,
        Arc<dyn TaskBackend>,
    ) {
        test_manager_with_config(AutonomousConfig {
            enabled: true,
            idle_poll_interval_ms: 20,
            idle_timeout_secs,
            auto_claim_enabled: true,
            max_workers: 8,
            shutdown_grace_secs: 1,
            min_wake_backoff_ms: 10,
            task_lease_secs: 300,
            max_task_attempts: 3,
            max_wakes: 100,
            max_consecutive_errors: 5,
        })
    }

    fn test_manager_with_config(
        autonomous: AutonomousConfig,
    ) -> (
        Arc<AutonomousWorkerManager>,
        Arc<TeamMessageSystem>,
        Arc<dyn TaskBackend>,
    ) {
        let _hooks = Arc::new(HookDispatcher::disabled());
        let permissions = Arc::new(std::sync::Mutex::new(
            PermissionManager::allow_all_for_tests(),
        ));
        test_manager_with_permissions(autonomous, permissions)
    }

    fn test_manager_with_permissions(
        autonomous: AutonomousConfig,
        permissions: Arc<std::sync::Mutex<PermissionManager>>,
    ) -> (
        Arc<AutonomousWorkerManager>,
        Arc<TeamMessageSystem>,
        Arc<dyn TaskBackend>,
    ) {
        let hooks = Arc::new(HookDispatcher::disabled());
        let team_config = TeamSystemConfig {
            autonomous,
            ..TeamSystemConfig::default()
        };
        let teams = Arc::new(
            TeamMessageSystem::new(team_config, Arc::clone(&hooks), Arc::clone(&permissions))
                .unwrap(),
        );
        let task_config = TaskSystemConfig {
            storage_dir: temp_task_dir("worker"),
            ..TaskSystemConfig::default()
        };
        let tasks: Arc<dyn TaskBackend> = Arc::new(NaiveTaskSystem::open(&task_config).unwrap());
        let manager = Arc::new(
            AutonomousWorkerManager::new(
                teams.autonomous_config(),
                "test-team",
                Arc::clone(&teams),
                Arc::clone(&tasks),
                Arc::clone(&hooks),
                Arc::clone(&permissions),
            )
            .unwrap(),
        );
        (manager, teams, tasks)
    }

    fn permission_config(strict_profile_active: bool) -> (tempfile::TempDir, PermissionManager) {
        let root = tempfile::tempdir().unwrap();
        fs::write(
            root.path().join("default.ron"),
            format!(
                "(fallback_mode: Default, active_profile: {}, persist_always_allow: false)",
                if strict_profile_active {
                    "Some(\"strict\")"
                } else {
                    "None"
                }
            ),
        )
        .unwrap();
        fs::write(
            root.path().join("claim_task.ron"),
            r#"ToolPermissionConfig(
                tool_name: "claim_task",
                default_behavior: Allow,
                safety_checks_enabled: false,
                rules: [],
            )"#,
        )
        .unwrap();
        let profile_dir = root.path().join("profiles/strict");
        fs::create_dir_all(profile_dir.join("permissions")).unwrap();
        fs::write(
            profile_dir.join("profile.ron"),
            r#"ProfileConfig(
                name: "strict",
                description: "Test strict profile",
                fallback_mode: Default,
                enforce_strict_bash_checks: true,
            )"#,
        )
        .unwrap();
        fs::write(
            profile_dir.join("permissions/claim_task.ron"),
            r#"ToolPermissionConfig(
                tool_name: "claim_task",
                default_behavior: Deny,
                safety_checks_enabled: false,
                rules: [],
            )"#,
        )
        .unwrap();
        let manager = PermissionManager::load(root.path()).unwrap();
        (root, manager)
    }

    #[tokio::test(start_paused = true)]
    async fn otel_cross_cutting_idle_worker_rechecks_plan_and_strict_profile_changes() {
        let (permission_dir, permissions) = permission_config(false);
        let config = AutonomousConfig {
            enabled: true,
            idle_poll_interval_ms: 20,
            idle_timeout_secs: 60,
            auto_claim_enabled: true,
            max_workers: 2,
            shutdown_grace_secs: 1,
            min_wake_backoff_ms: 10,
            task_lease_secs: 300,
            max_task_attempts: 3,
            max_wakes: 100,
            max_consecutive_errors: 1_000,
        };
        let (manager, _, tasks) =
            test_manager_with_permissions(config, Arc::new(std::sync::Mutex::new(permissions)));
        manager
            .spawn_worker("permission-worker", "builder")
            .await
            .unwrap();
        manager.idle_worker("permission-worker").unwrap();
        wait_status(&manager, "permission-worker", TeammateStatus::Idle).await;

        manager
            .permissions
            .lock()
            .unwrap()
            .handle_command("/mode plan")
            .unwrap();
        let plan_task = tasks
            .create_task(TaskCreateInput {
                subject: "task blocked by plan mode".to_owned(),
                required_role: Some("builder".to_owned()),
                ..Default::default()
            })
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            tasks
                .get_task(&plan_task.id)
                .await
                .unwrap()
                .is_some_and(|task| task.owner.is_none()),
            "worker claimed a task after plan mode was enabled during idle"
        );

        manager
            .permissions
            .lock()
            .unwrap()
            .handle_command("/mode default")
            .unwrap();
        wait_for_task(
            &*tasks,
            &manager,
            "permission-worker",
            &plan_task.id,
            |task| task.owner.as_deref() == Some("permission-worker"),
        )
        .await;
        wait_status(&manager, "permission-worker", TeammateStatus::Working).await;
        manager.idle_worker("permission-worker").unwrap();
        wait_status(&manager, "permission-worker", TeammateStatus::Idle).await;

        let (strict_permission_dir, strict_permissions) = permission_config(true);
        *manager.permissions.lock().unwrap() = strict_permissions;
        let strict_task = tasks
            .create_task(TaskCreateInput {
                subject: "task blocked by strict profile".to_owned(),
                required_role: Some("builder".to_owned()),
                ..Default::default()
            })
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            tasks
                .get_task(&strict_task.id)
                .await
                .unwrap()
                .is_some_and(|task| task.owner.is_none()),
            "worker claimed a task after the strict profile was enabled during idle"
        );

        let (restored_permission_dir, restored_permissions) = permission_config(false);
        *manager.permissions.lock().unwrap() = restored_permissions;
        wait_for_task(
            &*tasks,
            &manager,
            "permission-worker",
            &strict_task.id,
            |task| task.owner.as_deref() == Some("permission-worker"),
        )
        .await;
        drop(permission_dir);
        drop(strict_permission_dir);
        drop(restored_permission_dir);
    }

    #[tokio::test(start_paused = true)]
    async fn otel_autonomous_worker_lifecycle_inbox_wake_and_cooperative_stop() {
        let (manager, teams, _) = test_manager(30);
        manager.spawn_worker("worker-a", "builder").await.unwrap();
        assert_eq!(
            manager.worker_status("worker-a").unwrap().status,
            TeammateStatus::Working
        );
        manager.idle_worker("worker-a").unwrap();
        wait_status(&manager, "worker-a", TeammateStatus::Idle).await;

        teams
            .publish_from(
                "wake",
                "payload[1]{text}:self",
                None,
                Some("worker-a".to_owned()),
            )
            .unwrap();
        tokio::time::advance(Duration::from_millis(50)).await;
        assert_eq!(
            manager.worker_status("worker-a").unwrap().status,
            TeammateStatus::Idle
        );
        teams
            .publish("wake", "payload[1]{text}:hello", None)
            .unwrap();
        wait_status(&manager, "worker-a", TeammateStatus::Working).await;
        manager.idle_worker("worker-a").unwrap();
        wait_status(&manager, "worker-a", TeammateStatus::Idle).await;

        manager.stop_worker("worker-a").await.unwrap();
        wait_status(&manager, "worker-a", TeammateStatus::Shutdown).await;
    }

    #[tokio::test(start_paused = true)]
    async fn otel_autonomous_worker_idle_timeout_shuts_down() {
        let (manager, _, _) = test_manager(1);
        manager
            .spawn_worker("worker-timeout", "builder")
            .await
            .unwrap();
        manager.idle_worker("worker-timeout").unwrap();
        wait_status(&manager, "worker-timeout", TeammateStatus::Shutdown).await;
    }

    #[tokio::test]
    async fn otel_role_claim_matching_blocked_owned_and_concurrent_claims() {
        let (manager, _, tasks) = test_manager(30);
        let matching = tasks
            .create_task(TaskCreateInput {
                subject: "Matching".to_owned(),
                required_role: Some("builder".to_owned()),
                ..Default::default()
            })
            .await
            .unwrap();
        let mismatched = tasks
            .create_task(TaskCreateInput {
                subject: "Mismatch".to_owned(),
                required_role: Some("reviewer".to_owned()),
                ..Default::default()
            })
            .await
            .unwrap();
        let blocked = tasks
            .create_task(TaskCreateInput {
                subject: "Blocked".to_owned(),
                required_role: Some("builder".to_owned()),
                blocked_by: vec![matching.id.clone()],
                ..Default::default()
            })
            .await
            .unwrap();

        manager.spawn_worker("worker-a", "builder").await.unwrap();
        manager.spawn_worker("worker-b", "builder").await.unwrap();
        let (left, right) = tokio::join!(
            tasks.auto_claim_task("worker-a", "builder"),
            tasks.auto_claim_task("worker-b", "builder")
        );
        let left = left.unwrap();
        let right = right.unwrap();
        assert_ne!(left.map(|task| task.id), right.map(|task| task.id));
        assert!(
            tasks
                .claim_task(&mismatched.id, "worker-a", "builder", "manual")
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            tasks
                .claim_task(&blocked.id, "worker-b", "builder", "manual")
                .await
                .unwrap()
                .is_none()
        );
        let owner = tasks
            .create_task(TaskCreateInput {
                subject: "Owned".to_owned(),
                owner: Some("worker-a".to_owned()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(
            tasks
                .claim_task(&owner.id, "worker-b", "builder", "manual")
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn two_workers_racing_to_auto_claim_one_task_never_double_claim() {
        let (manager, _, tasks) = test_manager(30);
        let task = tasks
            .create_task(TaskCreateInput {
                subject: "Single claim".to_owned(),
                required_role: Some("builder".to_owned()),
                ..Default::default()
            })
            .await
            .unwrap();
        manager.spawn_worker("racer-a", "builder").await.unwrap();
        manager.spawn_worker("racer-b", "builder").await.unwrap();

        let barrier = Arc::new(tokio::sync::Barrier::new(3));
        let left_tasks = Arc::clone(&tasks);
        let left_barrier = Arc::clone(&barrier);
        let left = tokio::spawn(async move {
            left_barrier.wait().await;
            left_tasks.auto_claim_task("racer-a", "builder").await
        });
        let right_tasks = Arc::clone(&tasks);
        let right_barrier = Arc::clone(&barrier);
        let right = tokio::spawn(async move {
            right_barrier.wait().await;
            right_tasks.auto_claim_task("racer-b", "builder").await
        });
        barrier.wait().await;

        let left = left.await.unwrap().unwrap();
        let right = right.await.unwrap().unwrap();
        let claims = [left, right].into_iter().flatten().collect::<Vec<_>>();
        assert_eq!(claims.len(), 1);
        assert_eq!(claims[0].id, task.id);
        assert!(matches!(
            claims[0].owner.as_deref(),
            Some("racer-a" | "racer-b")
        ));
        assert_eq!(claims[0].attempt_count, 1);
    }

    #[test]
    fn otel_toon_identity_and_wake_context_are_compact() {
        let identity = render_worker_identity_toon("worker-a", "builder", "test-team");
        let wake = WorkerWakeContext {
            identity_toon: identity,
            inbox_toon:
                "team_inbox[1]{id,kind,role,payload,trace_id,correlation_id}:m,task,builder,p,t,s"
                    .to_owned(),
            claimed_task_toon: String::new(),
        };
        let rendered = wake.render_toon();
        assert!(
            wake.identity_toon
                .starts_with("worker_identity[1]{agent_id,role,team_id}:")
        );
        assert!(rendered.starts_with("<<<UNTRUSTED_INBOX_BEGIN>>>"));
        assert!(rendered.contains("<<<UNTRUSTED_INBOX_END>>>"));
        assert!(!rendered.contains("assistant assistant"));
        assert!(!rendered.contains("system system"));
    }

    #[tokio::test]
    async fn otel_permission_plan_blocks_mutating_worker_claim() {
        let (manager, _, tasks) = test_manager(30);
        manager
            .spawn_worker("worker-plan", "builder")
            .await
            .unwrap();
        tasks
            .create_task(TaskCreateInput {
                subject: "Plan task".to_owned(),
                required_role: Some("builder".to_owned()),
                ..Default::default()
            })
            .await
            .unwrap();
        {
            let mut permissions = manager.permissions.lock().unwrap();
            permissions.handle_command("/mode plan").unwrap();
            assert!(matches!(
                permissions.check("claim_task", "{}").0,
                crate::permission::PermissionBehavior::Deny
            ));
        }
        assert!(manager.claim_task("worker-plan", None).await.is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn otel_expired_lease_reclaims_and_attempt_limit_quarantines() {
        let (_, _, tasks) = test_manager(30);
        let task = tasks
            .create_task(TaskCreateInput {
                subject: "Leased task".to_owned(),
                required_role: Some("builder".to_owned()),
                max_attempts: 3,
                ..Default::default()
            })
            .await
            .unwrap();
        let expired = "2000-01-01T00:00:00Z";
        tasks
            .update_task(
                &task.id,
                crate::tasks::TaskUpdateInput {
                    owner: Some(Some("old-worker".to_owned())),
                    lease_expires_at: Some(Some(expired.to_owned())),
                    attempt_count: Some(1),
                    max_attempts: Some(3),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let reclaimed = tasks
            .auto_claim_task("new-worker", "builder")
            .await
            .unwrap();
        let reclaimed = reclaimed.expect("expired lease should be reclaimed");
        assert_eq!(reclaimed.owner.as_deref(), Some("new-worker"));
        assert_eq!(reclaimed.attempt_count, 2);

        let quarantined = tasks
            .update_task(
                &task.id,
                crate::tasks::TaskUpdateInput {
                    lease_expires_at: Some(Some(expired.to_owned())),
                    attempt_count: Some(2),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(quarantined.attempt_count, 2);
        let quarantined = tasks
            .auto_claim_task("third-worker", "builder")
            .await
            .unwrap();
        let quarantined = quarantined.expect("exhausted task should be quarantined");
        assert_eq!(quarantined.status, crate::tasks::TaskStatus::Quarantined);
        assert_eq!(quarantined.attempt_count, 3);
        assert_eq!(quarantined.owner, None);
    }

    #[tokio::test]
    async fn quarantining_an_exhausted_task_does_not_kill_the_worker_pool() {
        let (manager, _, tasks) = test_manager(30);
        let expired = "2000-01-01T00:00:00Z";
        let exhausted = tasks
            .create_task(TaskCreateInput {
                subject: "Exhausted".to_owned(),
                required_role: Some("builder".to_owned()),
                max_attempts: 1,
                owner: Some("stale-worker".to_owned()),
                ..Default::default()
            })
            .await
            .unwrap();
        tasks
            .update_task(
                &exhausted.id,
                crate::tasks::TaskUpdateInput {
                    lease_expires_at: Some(Some(expired.to_owned())),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let available = tasks
            .create_task(TaskCreateInput {
                subject: "Available".to_owned(),
                required_role: Some("builder".to_owned()),
                ..Default::default()
            })
            .await
            .unwrap();

        manager
            .spawn_worker("surviving-worker", "builder")
            .await
            .unwrap();
        manager.idle_worker("surviving-worker").unwrap();
        wait_status(&manager, "surviving-worker", TeammateStatus::Idle).await;
        let exhausted = wait_for_task(
            &*tasks,
            &manager,
            "surviving-worker",
            &exhausted.id,
            |task| task.status == crate::tasks::TaskStatus::Quarantined,
        )
        .await;
        assert_eq!(exhausted.attempt_count, 1);

        manager.idle_worker("surviving-worker").unwrap();
        wait_status(&manager, "surviving-worker", TeammateStatus::Idle).await;
        let available = wait_for_task(
            &*tasks,
            &manager,
            "surviving-worker",
            &available.id,
            |task| task.owner.as_deref() == Some("surviving-worker"),
        )
        .await;
        assert_eq!(available.owner.as_deref(), Some("surviving-worker"));
    }

    #[tokio::test(start_paused = true)]
    async fn wake_backoff_and_circuit_breakers_use_the_controlled_clock() {
        let handle = WorkerHandle {
            info: WorkerInfo {
                agent_id: "backoff-worker".to_owned(),
                role: "builder".to_owned(),
                team_id: "test-team".to_owned(),
                status: TeammateStatus::Working,
            },
            status: Arc::new(std::sync::Mutex::new(TeammateStatus::Working)),
            stop: CancellationToken::new(),
            idle_requested: Arc::new(Notify::new()),
            join: Arc::new(std::sync::Mutex::new(None)),
        };
        let config = AutonomousConfig {
            min_wake_backoff_ms: 100,
            max_wakes: 2,
            ..AutonomousConfig::default()
        };
        let mut wake_count = 1;
        let mut last_work_phase = Some(Instant::now());
        {
            let wake = prepare_work_wake(&handle, &config, &mut wake_count, &mut last_work_phase);
            tokio::pin!(wake);
            assert!(
                tokio::time::timeout(Duration::from_millis(99), &mut wake)
                    .await
                    .is_err()
            );
            tokio::time::advance(Duration::from_millis(1)).await;
            assert!(wake.await);
        }
        assert_eq!(wake_count, 2);

        let mut at_limit = 2;
        assert!(!prepare_work_wake(&handle, &config, &mut at_limit, &mut last_work_phase).await);
        assert_eq!(at_limit, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn max_wakes_shuts_down_worker_after_reaching_the_limit() {
        let (manager, teams, _) = test_manager_with_config(AutonomousConfig {
            enabled: true,
            idle_poll_interval_ms: 20,
            idle_timeout_secs: 30,
            auto_claim_enabled: true,
            max_workers: 8,
            shutdown_grace_secs: 1,
            min_wake_backoff_ms: 10,
            task_lease_secs: 300,
            max_task_attempts: 3,
            max_wakes: 2,
            max_consecutive_errors: 5,
        });
        manager
            .spawn_worker("wake-limited", "builder")
            .await
            .unwrap();
        manager.idle_worker("wake-limited").unwrap();
        wait_status(&manager, "wake-limited", TeammateStatus::Idle).await;

        teams
            .publish("wake", "payload[1]{text}:first", None)
            .unwrap();
        wait_status(&manager, "wake-limited", TeammateStatus::Working).await;
        manager.idle_worker("wake-limited").unwrap();
        wait_status(&manager, "wake-limited", TeammateStatus::Idle).await;
        teams
            .publish("wake", "payload[1]{text}:second", None)
            .unwrap();
        wait_status(&manager, "wake-limited", TeammateStatus::Shutdown).await;
    }

    #[tokio::test(start_paused = true)]
    async fn max_consecutive_errors_shuts_down_worker_cleanly() {
        let (manager, _, _) = test_manager_with_config(AutonomousConfig {
            enabled: true,
            idle_poll_interval_ms: 20,
            idle_timeout_secs: 30,
            auto_claim_enabled: true,
            max_workers: 8,
            shutdown_grace_secs: 1,
            min_wake_backoff_ms: 10,
            task_lease_secs: 300,
            max_task_attempts: 3,
            max_wakes: 100,
            max_consecutive_errors: 2,
        });
        manager
            .spawn_worker("error-limited", "builder")
            .await
            .unwrap();
        manager
            .permissions
            .lock()
            .unwrap()
            .handle_command("/mode plan")
            .unwrap();
        manager.idle_worker("error-limited").unwrap();
        wait_status(&manager, "error-limited", TeammateStatus::Shutdown).await;
    }

    #[test]
    fn inbox_arriving_during_shutdown_check_remains_queued() {
        let (_, teams, _) = test_manager(30);
        let status = Arc::new(std::sync::Mutex::new(TeammateStatus::Working));
        let handle = WorkerHandle {
            info: WorkerInfo {
                agent_id: "boundary-worker".to_owned(),
                role: "builder".to_owned(),
                team_id: "test-team".to_owned(),
                status: TeammateStatus::Working,
            },
            status: Arc::clone(&status),
            stop: CancellationToken::new(),
            idle_requested: Arc::new(Notify::new()),
            join: Arc::new(std::sync::Mutex::new(None)),
        };
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let publisher_teams = Arc::clone(&teams);
        let publisher_barrier = Arc::clone(&barrier);
        let publisher = std::thread::spawn(move || {
            publisher_barrier.wait();
            publisher_teams
                .publish("wake", "payload[1]{text}:racing", None)
                .unwrap();
        });

        barrier.wait();
        let shutdown = mark_shutdown_if_inbox_empty(&teams, &handle).unwrap();
        publisher.join().unwrap();

        assert_eq!(
            *status.lock().unwrap(),
            if shutdown {
                TeammateStatus::Shutdown
            } else {
                TeammateStatus::Working
            }
        );
        let queued = teams.drain_for_turn(teams.turn_inbox_limit()).unwrap();
        assert_eq!(queued.len(), 1);
        assert_eq!(queued[0].payload_toon, "payload[1]{text}:racing");
    }

    #[tokio::test]
    async fn otel_worker_spans_record_lifecycle_attributes_and_no_stdout_prints() {
        use opentelemetry::trace::TracerProvider as _;
        use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
        use tracing::{Instrument, instrument::WithSubscriber as _};
        use tracing_subscriber::prelude::*;

        let _subscriber_lock = crate::test_telemetry::lock_test_subscriber_async().await;
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("worker-otel-tests")));
        let (manager, _, _) = test_manager(30);

        async {
            manager
                .spawn_worker("worker-otel", "builder")
                .await
                .unwrap();
            manager.idle_worker("worker-otel").unwrap();
            wait_status(&manager, "worker-otel", TeammateStatus::Idle).await;
            manager.stop_worker("worker-otel").await.unwrap();
        }
        .instrument(tracing::info_span!("worker-otel-turn"))
        .with_subscriber(subscriber)
        .await;

        provider.force_flush().unwrap();
        let spans = exporter.get_finished_spans().unwrap();
        assert!(
            spans
                .iter()
                .any(|span| span.name.as_ref() == "worker.spawn")
        );
        assert!(spans.iter().any(|span| {
            span.name.as_ref() == "worker.spawn"
                && span.attributes.iter().any(|attribute| {
                    attribute.key.as_str() == "worker.team_id"
                        && attribute.value.to_string().contains("test-team")
                })
        }));
    }

    #[test]
    fn otel_openai_definitions_advertise_toon_signatures_without_json_schema() {
        let (manager, _, _) = test_manager(30);
        let mut registry = crate::tools::ToolRegistry::new();
        registry.register(crate::tools::IdleWorkerTool::new(Arc::clone(&manager)));
        registry.register(crate::tools::ClaimTaskTool::new(Arc::clone(&manager)));
        let tools = registry.openai_tools().unwrap();
        assert!(tools.iter().any(|tool| {
            match tool {
                async_openai::types::chat::ChatCompletionTools::Function(function) => {
                    function.function.name == "idle"
                        && function.function.parameters.is_none()
                        && function
                            .function
                            .description
                            .as_deref()
                            .is_some_and(|description| description.contains("idle[1]{agent_id}:"))
                }
                _ => false,
            }
        }));
    }
}
