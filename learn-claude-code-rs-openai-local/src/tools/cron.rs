//! Cron scheduler agent tools.

use std::sync::Arc;

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use serde::Deserialize;
use tracing::instrument;

use crate::{
    cron::{CronAction, CronJob, CronScheduler, ScheduleSpec},
    types::{parse_toon_field, parse_toon_table, toon_table},
};

use super::ToonTool;

#[derive(Debug, Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct CronRequest {
    #[serde(default)]
    action: Option<String>,
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    schedule: Option<String>,
    #[serde(default)]
    schedule_kind: Option<String>,
    #[serde(default)]
    timezone: Option<String>,
    #[serde(default)]
    enabled: Option<bool>,
    #[serde(default)]
    timeout_secs: Option<u64>,
    #[serde(default)]
    action_type: Option<String>,
    #[serde(default)]
    action_payload: Option<String>,
    #[serde(default)]
    tool_name: Option<String>,
    #[serde(default)]
    tool_payload: Option<String>,
}

fn parse_request(payload: &str, operation: &str) -> Result<CronRequest> {
    if payload.trim_start().starts_with('{') {
        return serde_json::from_str(payload).context("Invalid JSON cron tool arguments");
    }
    let (name, columns) = match operation {
        "schedule_cron" => ("schedule_cron", &["action", "id", "name", "schedule"][..]),
        "manage_cron" => ("manage_cron", &["action", "id"][..]),
        "list_cron" => ("list_cron", &["id"][..]),
        "get_cron" => ("get_cron", &["id"][..]),
        _ => bail!("Unknown cron tool operation"),
    };
    let rows = parse_toon_table(payload, name, columns)?;
    if rows.len() != 1 {
        bail!("{operation} expects exactly one TOON row");
    }
    let row = &rows[0];
    if operation == "schedule_cron" {
        Ok(CronRequest {
            action: (!row[0].is_empty()).then(|| row[0].clone()),
            id: (!row[1].is_empty()).then(|| row[1].clone()),
            name: (!row[2].is_empty()).then(|| row[2].clone()),
            schedule: (!row[3].is_empty()).then(|| row[3].clone()),
            schedule_kind: Some("cron".to_owned()),
            timezone: Some("UTC".to_owned()),
            enabled: Some(true),
            ..Default::default()
        })
    } else if matches!(operation, "manage_cron") {
        Ok(CronRequest {
            action: (!row[0].is_empty()).then(|| row[0].clone()),
            id: (!row[1].is_empty()).then(|| row[1].clone()),
            ..Default::default()
        })
    } else {
        Ok(CronRequest {
            id: (!row[0].is_empty()).then(|| row[0].clone()),
            ..Default::default()
        })
    }
}

fn parse_schedule(request: &CronRequest) -> Result<ScheduleSpec> {
    let schedule = request
        .schedule
        .as_deref()
        .context("Cron schedule is required")?;
    match request.schedule_kind.as_deref().unwrap_or("cron") {
        "cron" => Ok(ScheduleSpec::Cron(schedule.to_owned())),
        "interval" => {
            let seconds = schedule
                .parse::<u64>()
                .context("Interval schedule must be seconds")?;
            Ok(ScheduleSpec::Interval { seconds })
        }
        "once" => Ok(ScheduleSpec::OneShot {
            at: schedule.to_owned(),
        }),
        kind => bail!("Unknown cron schedule_kind '{kind}'"),
    }
}

fn parse_action(request: &CronRequest) -> Result<CronAction> {
    match request.action_type.as_deref().unwrap_or("noop") {
        "noop" => Ok(CronAction::Noop),
        "prompt" => Ok(CronAction::Prompt(
            request.action_payload.clone().unwrap_or_default(),
        )),
        "tool" => Ok(CronAction::Tool {
            name: request
                .tool_name
                .clone()
                .or_else(|| request.action_payload.clone())
                .unwrap_or_default(),
            payload: request.tool_payload.clone().unwrap_or_default(),
        }),
        "background_shell" => Ok(CronAction::BackgroundShell(
            request.action_payload.clone().unwrap_or_default(),
        )),
        kind => bail!("Unknown cron action_type '{kind}'"),
    }
}

fn job_toon(job: &CronJob) -> String {
    toon_table(
        "cron_job",
        &[
            "id",
            "name",
            "schedule",
            "enabled",
            "last_run_status",
            "next_run_at",
            "run_count",
        ],
        &[
            job.id.clone(),
            job.name.clone(),
            job.schedule.as_string(),
            job.enabled.to_string(),
            job.last_run_status.clone(),
            job.next_run_at.clone().unwrap_or_default(),
            job.run_count.to_string(),
        ],
    )
}

pub(crate) struct ScheduleCronTool {
    scheduler: Arc<CronScheduler>,
}

impl ScheduleCronTool {
    pub(crate) fn new(scheduler: Arc<CronScheduler>) -> Self {
        Self { scheduler }
    }
}

#[async_trait]
impl ToonTool for ScheduleCronTool {
    fn name(&self) -> &'static str {
        "schedule_cron"
    }
    fn description(&self) -> &'static str {
        "Create or remove a scheduled cron/interval/one-shot job. Mutating schedule calls require permission."
    }
    fn parameters_signature(&self) -> &'static str {
        "schedule_cron[1]{action,id,name,schedule}: or JSON action=create|delete"
    }
    fn result_signature(&self) -> &'static str {
        "cron_job[1]{id,name,schedule,enabled,last_run_status,next_run_at,run_count}:"
    }

    #[instrument(name = "tool.schedule_cron", skip(self, payload))]
    async fn execute(&self, payload: &str) -> Result<String> {
        let request = parse_request(payload, "schedule_cron")?;
        let action = request
            .action
            .as_deref()
            .unwrap_or("create")
            .to_ascii_lowercase();
        match action.as_str() {
            "create" => {
                let id = request
                    .id
                    .as_deref()
                    .context("schedule_cron create requires id")?;
                let name = request
                    .name
                    .as_deref()
                    .context("schedule_cron create requires name")?;
                let job = self.scheduler.create_job(
                    id.to_owned(),
                    name.to_owned(),
                    parse_schedule(&request)?,
                    request.enabled.unwrap_or(true),
                    request.timezone.as_deref().unwrap_or("UTC").to_owned(),
                    request.timeout_secs,
                    parse_action(&request)?,
                )?;
                Ok(job_toon(&job))
            }
            "delete" | "remove" => {
                let id = request
                    .id
                    .as_deref()
                    .context("schedule_cron delete requires id")?;
                let job = self.scheduler.delete_job(id)?;
                Ok(job_toon(&job))
            }
            _ => bail!("schedule_cron action must be create or delete"),
        }
    }
}

pub(crate) struct ManageCronTool {
    scheduler: Arc<CronScheduler>,
}

impl ManageCronTool {
    pub(crate) fn new(scheduler: Arc<CronScheduler>) -> Self {
        Self { scheduler }
    }
}

#[async_trait]
impl ToonTool for ManageCronTool {
    fn name(&self) -> &'static str {
        "manage_cron"
    }
    fn description(&self) -> &'static str {
        "Update, pause, resume, or manually trigger a cron job."
    }
    fn parameters_signature(&self) -> &'static str {
        "manage_cron[1]{action,id}: or JSON action=update|pause|resume|trigger"
    }
    fn result_signature(&self) -> &'static str {
        "cron_job[1]{id,name,schedule,enabled,last_run_status,next_run_at,run_count}:"
    }

    #[instrument(name = "tool.manage_cron", skip(self, payload))]
    async fn execute(&self, payload: &str) -> Result<String> {
        let request = parse_request(payload, "manage_cron")?;
        let action = request
            .action
            .as_deref()
            .context("manage_cron requires action")?
            .to_ascii_lowercase();
        let id = request.id.as_deref().context("manage_cron requires id")?;
        match action.as_str() {
            "pause" => Ok(job_toon(&self.scheduler.pause_job(id)?)),
            "resume" => Ok(job_toon(&self.scheduler.resume_job(id)?)),
            "trigger" => {
                let notification = self.scheduler.trigger_now(id).await?;
                Ok(toon_table(
                    "cron_run",
                    &["job_id", "status", "message", "duration_ms"],
                    &[
                        notification.job_id,
                        notification.status,
                        notification.message,
                        notification.duration_ms.to_string(),
                    ],
                ))
            }
            "update" => {
                let schedule = request
                    .schedule
                    .as_deref()
                    .map(|_| parse_schedule(&request))
                    .transpose()?;
                let action = request
                    .action_type
                    .as_deref()
                    .map(|_| parse_action(&request))
                    .transpose()?;
                let job = self.scheduler.update_job(
                    id,
                    request.name,
                    schedule,
                    request.enabled,
                    request.timezone,
                    request.timeout_secs,
                    action,
                )?;
                Ok(job_toon(&job))
            }
            _ => bail!("manage_cron action must be update, pause, resume, or trigger"),
        }
    }
}

pub(crate) struct ListCronTool {
    scheduler: Arc<CronScheduler>,
}

impl ListCronTool {
    pub(crate) fn new(scheduler: Arc<CronScheduler>) -> Self {
        Self { scheduler }
    }
}

#[async_trait]
impl ToonTool for ListCronTool {
    fn name(&self) -> &'static str {
        "list_cron"
    }
    fn description(&self) -> &'static str {
        "List scheduled jobs in compact TOON format."
    }
    fn parameters_signature(&self) -> &'static str {
        "list_cron[1]{id}: or {}"
    }
    fn result_signature(&self) -> &'static str {
        "cron_jobs[N]{id,name,schedule,enabled,last_run_status,next_run_at,run_count}:"
    }
    async fn execute(&self, _payload: &str) -> Result<String> {
        Ok(CronScheduler::format_jobs(&self.scheduler.list_jobs()?))
    }
}

pub(crate) struct GetCronTool {
    scheduler: Arc<CronScheduler>,
}

impl GetCronTool {
    pub(crate) fn new(scheduler: Arc<CronScheduler>) -> Self {
        Self { scheduler }
    }
}

#[async_trait]
impl ToonTool for GetCronTool {
    fn name(&self) -> &'static str {
        "get_cron"
    }
    fn description(&self) -> &'static str {
        "Get full details for a scheduled job."
    }
    fn parameters_signature(&self) -> &'static str {
        "get_cron[1]{id}: or {\"id\":\"...\"}"
    }
    fn result_signature(&self) -> &'static str {
        "cron_job[1]{id,name,schedule,enabled,last_run_status,next_run_at,run_count}:"
    }
    async fn execute(&self, payload: &str) -> Result<String> {
        let id = if payload.trim_start().starts_with('{') {
            let request: CronRequest =
                serde_json::from_str(payload).context("Invalid JSON get_cron arguments")?;
            request.id.context("get_cron requires id")?
        } else if payload.trim().is_empty() || payload.trim_end().ends_with(':') {
            bail!("get_cron requires id")
        } else {
            parse_toon_field(payload, "get_cron", "id")?
        };
        let job = self.scheduler.get_job(&id)?.context("Cron job not found")?;
        Ok(job_toon(&job))
    }
}
