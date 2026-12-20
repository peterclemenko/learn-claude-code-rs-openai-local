use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;
use serde_json::Value;

use crate::{teams::worktree::WorktreeManager, types::toon_string};

use super::ToonTool;

#[derive(Debug, Clone, Copy)]
pub enum WorktreeOperation {
    Create,
    List,
    Enter,
    Status,
    Run,
    Closeout,
    Events,
}

pub struct WorktreeTool {
    operation: WorktreeOperation,
    manager: Arc<WorktreeManager>,
}

impl WorktreeTool {
    pub fn create(manager: Arc<WorktreeManager>) -> Self {
        Self {
            operation: WorktreeOperation::Create,
            manager,
        }
    }
    pub fn list(manager: Arc<WorktreeManager>) -> Self {
        Self {
            operation: WorktreeOperation::List,
            manager,
        }
    }
    pub fn enter(manager: Arc<WorktreeManager>) -> Self {
        Self {
            operation: WorktreeOperation::Enter,
            manager,
        }
    }
    pub fn status(manager: Arc<WorktreeManager>) -> Self {
        Self {
            operation: WorktreeOperation::Status,
            manager,
        }
    }
    pub fn run(manager: Arc<WorktreeManager>) -> Self {
        Self {
            operation: WorktreeOperation::Run,
            manager,
        }
    }
    pub fn closeout(manager: Arc<WorktreeManager>) -> Self {
        Self {
            operation: WorktreeOperation::Closeout,
            manager,
        }
    }
    pub fn events(manager: Arc<WorktreeManager>) -> Self {
        Self {
            operation: WorktreeOperation::Events,
            manager,
        }
    }
}

fn fields(payload: &str) -> Result<std::collections::BTreeMap<String, String>> {
    if let Ok(Value::Object(object)) = serde_json::from_str(payload) {
        return Ok(object
            .into_iter()
            .map(|(key, value)| {
                let value = match value {
                    Value::String(text) => text,
                    other => other.to_string(),
                };
                (key, value)
            })
            .collect());
    }
    let mut fields = std::collections::BTreeMap::new();
    let body = payload.split_once(':').map_or(payload, |(_, body)| body);
    for item in body.split(',') {
        let item = item.trim();
        if item.is_empty() {
            continue;
        }
        if let Some((key, value)) = item.split_once('=') {
            fields.insert(
                key.trim().to_owned(),
                value.trim().trim_matches('"').to_owned(),
            );
        }
    }
    Ok(fields)
}

fn required(fields: &std::collections::BTreeMap<String, String>, key: &str) -> Result<String> {
    fields
        .get(key)
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("Missing required field '{key}'"))
}

fn optional_u32(
    fields: &std::collections::BTreeMap<String, String>,
    key: &str,
    default: u32,
) -> u32 {
    fields
        .get(key)
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn optional_u64(
    fields: &std::collections::BTreeMap<String, String>,
    key: &str,
    default: u64,
) -> u64 {
    fields
        .get(key)
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn bool_field(fields: &std::collections::BTreeMap<String, String>, key: &str) -> bool {
    fields
        .get(key)
        .is_some_and(|v| matches!(v.to_ascii_lowercase().as_str(), "true" | "1" | "yes"))
}

#[async_trait]
impl ToonTool for WorktreeTool {
    fn name(&self) -> &'static str {
        match self.operation {
            WorktreeOperation::Create => "worktree_create",
            WorktreeOperation::List => "worktree_list",
            WorktreeOperation::Enter => "worktree_enter",
            WorktreeOperation::Status => "worktree_status",
            WorktreeOperation::Run => "worktree_run",
            WorktreeOperation::Closeout => "worktree_closeout",
            WorktreeOperation::Events => "worktree_events",
        }
    }

    fn description(&self) -> &'static str {
        match self.operation {
            WorktreeOperation::Create => "Create a repository worktree lane.",
            WorktreeOperation::List => "List persisted worktree lanes.",
            WorktreeOperation::Enter => "Bind a task and worker to a worktree lane.",
            WorktreeOperation::Status => "Get worktree lane status.",
            WorktreeOperation::Run => "Run a command in a bound worktree lane.",
            WorktreeOperation::Closeout => "Close out or remove a worktree lane.",
            WorktreeOperation::Events => "Read bounded worktree lifecycle events.",
        }
    }

    fn parameters_signature(&self) -> &'static str {
        match self.operation {
            WorktreeOperation::Create => "worktree_create[1]{name,task_id,attempt}:",
            WorktreeOperation::List => "worktree_list[1]{}:",
            WorktreeOperation::Enter => "worktree_enter[1]{name,task_id,worker_id,attempt,epoch}:",
            WorktreeOperation::Status => "worktree_status[1]{name}:",
            WorktreeOperation::Run => {
                "worktree_run[1]{name,task_id,worker_id,attempt,epoch,command,args}:"
            }
            WorktreeOperation::Closeout => {
                "worktree_closeout[1]{name,task_id,worker_id,attempt,epoch,remove,force}:"
            }
            WorktreeOperation::Events => "worktree_events[1]{limit}:",
        }
    }

    fn result_signature(&self) -> &'static str {
        match self.operation {
            WorktreeOperation::Create
            | WorktreeOperation::Enter
            | WorktreeOperation::Status
            | WorktreeOperation::Closeout => {
                "worktree[1]{name,path,branch,task_id,attempt,status,last_entered_at,last_command_preview}:"
            }
            WorktreeOperation::List => "worktrees[N]{name,path,branch,task_id,attempt,status}:",
            WorktreeOperation::Run => "worktree_run[1]{success,exit_code,stdout,stderr}:",
            WorktreeOperation::Events => {
                "worktree_events[N]{at,event,lane,task_id,worker_id,attempt,epoch,detail}:"
            }
        }
    }

    async fn execute(&self, payload: &str) -> Result<String> {
        let fields = fields(payload).map_err(|error| anyhow::anyhow!("{error:#}"))?;
        match self.operation {
            WorktreeOperation::Create => {
                let name = required(&fields, "name")?;
                let task_id = fields
                    .get("task_id")
                    .filter(|v| !v.is_empty())
                    .map(String::as_str);
                let attempt = optional_u32(&fields, "attempt", 1);
                let record = self.manager.create(&name, task_id, attempt).await?;
                Ok(format!(
                    "worktree[1]{{name,path,branch,task_id,attempt,status,last_entered_at,last_command_preview}}:{},{},{},{},{},{},{},{}",
                    toon_string(&record.name),
                    toon_string(&record.path.display().to_string()),
                    toon_string(&record.branch),
                    toon_string(record.task_id.as_deref().unwrap_or_default()),
                    record.attempt,
                    toon_string(record.status.as_str()),
                    toon_string(record.last_entered_at.as_deref().unwrap_or_default()),
                    toon_string(record.last_command_preview.as_deref().unwrap_or_default())
                ))
            }
            WorktreeOperation::List => {
                let lanes = self.manager.list_all()?;
                if lanes.is_empty() {
                    return Ok("worktrees[0]{name,path,branch,task_id,attempt,status}:".to_owned());
                }
                let rows = lanes
                    .iter()
                    .map(|r| {
                        format!(
                            "{},{},{},{},{},{}",
                            toon_string(&r.name),
                            toon_string(&r.path.display().to_string()),
                            toon_string(&r.branch),
                            toon_string(r.task_id.as_deref().unwrap_or_default()),
                            r.attempt,
                            toon_string(r.status.as_str())
                        )
                    })
                    .collect::<Vec<_>>()
                    .join("\n");
                Ok(format!(
                    "worktrees[{}]{{name,path,branch,task_id,attempt,status}}:\n{}",
                    lanes.len(),
                    rows
                ))
            }
            WorktreeOperation::Enter => {
                let name = required(&fields, "name")?;
                let task_id = required(&fields, "task_id")?;
                let worker_id = required(&fields, "worker_id")?;
                let record = self
                    .manager
                    .enter(
                        &name,
                        &task_id,
                        &worker_id,
                        optional_u32(&fields, "attempt", 1),
                        optional_u64(&fields, "epoch", 0),
                    )
                    .await?;
                Ok(format!(
                    "worktree_enter[1]{{name,status,attempt,epoch}}:{},{},{},{}",
                    toon_string(&record.name),
                    toon_string(record.status.as_str()),
                    record.attempt,
                    record.active_epoch
                ))
            }
            WorktreeOperation::Status => {
                let name = required(&fields, "name")?;
                let record = self
                    .manager
                    .status(&name)?
                    .ok_or_else(|| anyhow::anyhow!("Worktree lane '{}' does not exist", name))?;
                Ok(format!(
                    "worktree[1]{{name,path,branch,task_id,attempt,status}}:{},{},{},{},{},{}",
                    toon_string(&record.name),
                    toon_string(&record.path.display().to_string()),
                    toon_string(&record.branch),
                    toon_string(record.task_id.as_deref().unwrap_or_default()),
                    record.attempt,
                    toon_string(record.status.as_str())
                ))
            }
            WorktreeOperation::Run => {
                let name = required(&fields, "name")?;
                let task_id = required(&fields, "task_id")?;
                let worker_id = required(&fields, "worker_id")?;
                let command = required(&fields, "command")?;
                let args = fields
                    .get("args")
                    .map(|v| v.split_whitespace().map(str::to_owned).collect::<Vec<_>>())
                    .unwrap_or_default();
                let output = self
                    .manager
                    .run(
                        &name,
                        &task_id,
                        &worker_id,
                        optional_u32(&fields, "attempt", 1),
                        optional_u64(&fields, "epoch", 0),
                        &command,
                        &args,
                    )
                    .await?;
                let success = output.status.success();
                Ok(format!(
                    "worktree_run[1]{{success,exit_code,stdout,stderr}}:{},{},{},{}",
                    success,
                    output.status.code().unwrap_or(-1),
                    toon_string(&String::from_utf8_lossy(&output.stdout)),
                    toon_string(&String::from_utf8_lossy(&output.stderr))
                ))
            }
            WorktreeOperation::Closeout => {
                let name = required(&fields, "name")?;
                let task_id = required(&fields, "task_id")?;
                let worker_id = required(&fields, "worker_id")?;
                let record = self
                    .manager
                    .closeout(
                        &name,
                        &task_id,
                        &worker_id,
                        optional_u32(&fields, "attempt", 1),
                        optional_u64(&fields, "epoch", 0),
                        bool_field(&fields, "remove"),
                        bool_field(&fields, "force"),
                    )
                    .await?;
                Ok(format!(
                    "worktree_closeout[1]{{name,status,removed,dirty}}:{},{},{},{}",
                    toon_string(&record.name),
                    toon_string(record.status.as_str()),
                    record.closeout.as_ref().is_some_and(|c| c.removed),
                    record.closeout.as_ref().is_some_and(|c| c.dirty)
                ))
            }
            WorktreeOperation::Events => {
                let limit = fields.get("limit").and_then(|v| v.parse().ok());
                let events = self.manager.events(limit)?;
                if events.is_empty() {
                    return Ok(
                        "worktree_events[0]{at,event,lane,task_id,worker_id,attempt,epoch,detail}:"
                            .to_owned(),
                    );
                }
                let rows = events
                    .iter()
                    .map(|e| {
                        format!(
                            "{},{},{},{},{},{},{},{}",
                            toon_string(&e.at),
                            toon_string(&e.event),
                            toon_string(&e.lane),
                            toon_string(e.task_id.as_deref().unwrap_or_default()),
                            toon_string(e.worker_id.as_deref().unwrap_or_default()),
                            e.attempt,
                            e.epoch,
                            toon_string(&e.detail)
                        )
                    })
                    .collect::<Vec<_>>()
                    .join("\n");
                Ok(format!(
                    "worktree_events[{}]{{at,event,lane,task_id,worker_id,attempt,epoch,detail}}:\n{}",
                    events.len(),
                    rows
                ))
            }
        }
    }
}
