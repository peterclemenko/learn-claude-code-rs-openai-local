//! RON configuration types for the cron scheduler.

use std::{fs, path::Path};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

use super::{CronAction, ScheduleSpec};

/// Misfire behavior used when a scheduled deadline was reached after a tick.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
pub enum MisfirePolicy {
    Skip,
    RunOnce,
    CatchUpBounded,
}

impl Default for MisfirePolicy {
    fn default() -> Self {
        Self::Skip
    }
}

/// Behavior when a job is triggered while it is already running or capacity is full.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
pub enum OverlapPolicy {
    /// Record an overlapping trigger as skipped.
    Skip,
    /// Retain one pending trigger per job until a worker slot is available.
    Queue,
}

impl Default for OverlapPolicy {
    fn default() -> Self {
        Self::Skip
    }
}

/// A predefined cron job loaded from `config/cron.ron`.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct StarterCronJob {
    pub id: String,
    pub name: String,
    pub schedule: ScheduleSpec,
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_timezone")]
    pub timezone: String,
    #[serde(default)]
    pub timeout_secs: Option<u64>,
    pub action: CronAction,
}

fn default_timezone() -> String {
    "UTC".to_owned()
}

/// Top-level cron scheduler RON configuration.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CronConfig {
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    #[serde(default = "default_tick_interval_ms")]
    pub tick_interval_ms: u64,
    #[serde(default = "default_max_concurrent_jobs")]
    pub max_concurrent_jobs: usize,
    #[serde(default = "default_max_jobs")]
    pub max_jobs: usize,
    #[serde(default)]
    pub misfire_policy: MisfirePolicy,
    /// Controls what happens when a scheduled job overlaps or all worker slots are busy.
    #[serde(default)]
    pub overlap_policy: OverlapPolicy,
    /// Maximum number of distinct pending jobs retained by [`OverlapPolicy::Queue`].
    #[serde(default = "default_max_queued_runs")]
    pub max_queued_runs: usize,
    #[serde(default = "default_timeout_secs")]
    pub default_timeout_secs: u64,
    #[serde(default = "default_persist_state_path")]
    pub persist_state_path: std::path::PathBuf,
    #[serde(default)]
    pub jobs: Vec<StarterCronJob>,
}

fn default_enabled() -> bool {
    true
}
fn default_tick_interval_ms() -> u64 {
    1000
}
fn default_max_concurrent_jobs() -> usize {
    4
}
fn default_max_jobs() -> usize {
    100
}
fn default_max_queued_runs() -> usize {
    100
}
fn default_timeout_secs() -> u64 {
    300
}
fn default_persist_state_path() -> std::path::PathBuf {
    std::path::PathBuf::from("config/cron.state.ron")
}

impl Default for CronConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            tick_interval_ms: 1000,
            max_concurrent_jobs: 4,
            max_jobs: 100,
            misfire_policy: MisfirePolicy::Skip,
            overlap_policy: OverlapPolicy::Skip,
            max_queued_runs: default_max_queued_runs(),
            default_timeout_secs: 300,
            persist_state_path: default_persist_state_path(),
            jobs: Vec::new(),
        }
    }
}

impl CronConfig {
    /// Loads cron configuration from RON or returns safe defaults when absent.
    pub fn load_or_default(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        if !path.exists() {
            return Ok(Self::default());
        }
        let contents = fs::read_to_string(path)
            .with_context(|| format!("Failed to read cron config {}", path.display()))?;
        let config: Self = ron::from_str(&contents)
            .with_context(|| format!("Failed to parse RON cron config {}", path.display()))?;
        config.validate()?;
        Ok(config)
    }

    /// Validates all scheduler limits and predefined jobs.
    pub fn validate(&self) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }
        if self.tick_interval_ms == 0 {
            bail!("Cron tick_interval_ms must be greater than zero");
        }
        if self.max_concurrent_jobs == 0 {
            bail!("Cron max_concurrent_jobs must be greater than zero");
        }
        if self.max_jobs == 0 {
            bail!("Cron max_jobs must be greater than zero");
        }
        if self.overlap_policy == OverlapPolicy::Queue && self.max_queued_runs == 0 {
            bail!("Cron max_queued_runs must be greater than zero when overlap_policy is Queue");
        }
        if self.default_timeout_secs == 0 {
            bail!("Cron default_timeout_secs must be greater than zero");
        }
        if self.jobs.len() > self.max_jobs {
            bail!("Cron starter jobs exceed max_jobs");
        }
        let mut ids = std::collections::BTreeSet::new();
        for job in &self.jobs {
            if job.id.trim().is_empty() || job.name.trim().is_empty() {
                bail!("Cron starter job id and name must not be empty");
            }
            if !ids.insert(job.id.clone()) {
                bail!("Duplicate cron starter job id '{}'", job.id);
            }
            job.schedule.validate()?;
            job.action.validate()?;
        }
        Ok(())
    }
}
