use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;
use serde::Deserialize;

use super::ToonTool;
use crate::{
    teams::worker::AutonomousWorkerManager,
    types::{parse_toon_field, parse_toon_table},
};

#[derive(Deserialize)]
struct WorkerPayload {
    #[serde(default)]
    agent_id: Option<String>,
    #[serde(default)]
    task_id: Option<String>,
}

fn parse_worker_payload(payload: &str, tool_name: &str) -> Result<WorkerPayload> {
    if payload.trim().is_empty() {
        return Ok(WorkerPayload {
            agent_id: None,
            task_id: None,
        });
    }
    if payload.trim_start().starts_with('{') {
        return Ok(serde_json::from_str(payload)?);
    }
    let agent_id = parse_toon_field(payload, tool_name, "agent_id").ok();
    let task_id = parse_toon_field(payload, tool_name, "task_id").ok();
    if agent_id.is_none() && task_id.is_none() {
        let table_name = if tool_name == "idle" {
            "idle"
        } else {
            "claim_task"
        };
        let columns = if tool_name == "idle" {
            &["agent_id"][..]
        } else {
            &["agent_id", "task_id"][..]
        };
        let rows = parse_toon_table(payload, table_name, columns)?;
        let row = rows
            .first()
            .ok_or_else(|| anyhow::anyhow!("{tool_name} requires one TOON row"))?;
        return Ok(WorkerPayload {
            agent_id: row
                .first()
                .cloned()
                .filter(|value| !value.trim().is_empty()),
            task_id: (tool_name == "claim_task")
                .then(|| row.get(1).cloned())
                .flatten()
                .filter(|value| !value.trim().is_empty()),
        });
    }
    Ok(WorkerPayload { agent_id, task_id })
}

pub struct IdleWorkerTool {
    workers: Arc<AutonomousWorkerManager>,
}

impl IdleWorkerTool {
    pub fn new(workers: Arc<AutonomousWorkerManager>) -> Self {
        Self { workers }
    }
}

#[async_trait]
impl ToonTool for IdleWorkerTool {
    fn name(&self) -> &'static str {
        "idle"
    }

    fn description(&self) -> &'static str {
        "Transition a worker cleanly from Working to Idle."
    }

    fn parameters_signature(&self) -> &'static str {
        "idle[1]{agent_id}:"
    }

    fn result_signature(&self) -> &'static str {
        "worker_status[1]{agent_id,role,team_id,state}:"
    }

    async fn execute(&self, payload: &str) -> Result<String> {
        let request = parse_worker_payload(payload, "idle")?;
        let agent_id = request
            .agent_id
            .ok_or_else(|| anyhow::anyhow!("idle requires agent_id"))?;
        let info = self.workers.idle_worker(&agent_id)?;
        Ok(format!(
            "worker_status[1]{{agent_id,role,team_id,state}}:{},{},{},{}",
            crate::types::toon_string(&info.agent_id),
            crate::types::toon_string(&info.role),
            crate::types::toon_string(&info.team_id),
            crate::types::toon_string(info.status.as_str()),
        ))
    }
}

pub struct ClaimTaskTool {
    workers: Arc<AutonomousWorkerManager>,
}

impl ClaimTaskTool {
    pub fn new(workers: Arc<AutonomousWorkerManager>) -> Self {
        Self { workers }
    }
}

#[async_trait]
impl ToonTool for ClaimTaskTool {
    fn name(&self) -> &'static str {
        "claim_task"
    }

    fn description(&self) -> &'static str {
        "Manually claim a ready role-matched task for an autonomous worker."
    }

    fn parameters_signature(&self) -> &'static str {
        "claim_task[1]{agent_id,task_id}:"
    }

    fn result_signature(&self) -> &'static str {
        "task_claim[1]{id,owner,role,claimed_at,claim_source,required_role}:"
    }

    async fn execute(&self, payload: &str) -> Result<String> {
        let request = parse_worker_payload(payload, "claim_task")?;
        let agent_id = request
            .agent_id
            .ok_or_else(|| anyhow::anyhow!("claim_task requires agent_id"))?;
        let task = self
            .workers
            .claim_task(&agent_id, request.task_id.as_deref())
            .await?;
        Ok(format!(
            "task_claim[1]{{id,owner,role,claimed_at,claim_source,required_role}}:{},{},{},{},{},{}",
            crate::types::toon_string(&task.id),
            crate::types::toon_string(task.owner.as_deref().unwrap_or_default()),
            crate::types::toon_string(task.claim_role.as_deref().unwrap_or_default()),
            crate::types::toon_string(task.claimed_at.as_deref().unwrap_or_default()),
            crate::types::toon_string(task.claim_source.as_deref().unwrap_or_default()),
            crate::types::toon_string(task.required_role.as_deref().unwrap_or_default()),
        ))
    }
}
