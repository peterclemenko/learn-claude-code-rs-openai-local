use std::{
    collections::BTreeMap,
    fs,
    io::ErrorKind,
    path::{Path, PathBuf},
    time::Instant,
};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use tracing::{error, info, instrument};

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TaskSystemConfig {
    pub backend: String,
    pub storage_dir: PathBuf,
    pub list_limit: usize,
    #[serde(default)]
    pub backend_options: BTreeMap<String, String>,
}

impl TaskSystemConfig {
    #[instrument(name = "task.config.load", skip(path), fields(task.backend = tracing::field::Empty, task.operation = "config.load", task.id = tracing::field::Empty, task.status = tracing::field::Empty, task.count = tracing::field::Empty, task.duration_ms = tracing::field::Empty, task.outcome = tracing::field::Empty))]
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let started_at = Instant::now();
        let path = path.as_ref();
        let contents = match fs::read_to_string(path) {
            Ok(contents) => contents,
            Err(error) => {
                Self::record_config_event(started_at, "error");
                error!(error = %error, config_path = %path.display(), "Failed to read task configuration");
                return Err(error).with_context(|| {
                    format!("Failed to read task configuration {}", path.display())
                });
            }
        };
        let config: Self = match ron::from_str(&contents) {
            Ok(config) => config,
            Err(error) => {
                Self::record_config_event(started_at, "error");
                error!(error = %error, config_path = %path.display(), "Failed to parse task configuration");
                return Err(error).with_context(|| {
                    format!("Failed to parse task configuration {}", path.display())
                });
            }
        };
        let config = config.resolve_storage_dir(path);
        if let Err(error) = config.validate() {
            Self::record_config_event(started_at, "error");
            error!(error = %error, config_path = %path.display(), "Task configuration validation failed");
            return Err(error);
        }
        tracing::Span::current().record("task.backend", config.backend.as_str());
        Self::record_config_event(started_at, "ok");
        info!(task.backend = %config.backend, "Loaded task configuration");
        Ok(config)
    }

    #[instrument(name = "task.config.load_or_default", skip(path), fields(task.backend = tracing::field::Empty, task.operation = "config.load_or_default", task.id = tracing::field::Empty, task.status = tracing::field::Empty, task.count = tracing::field::Empty, task.duration_ms = tracing::field::Empty, task.outcome = tracing::field::Empty))]
    pub fn load_or_default(path: impl AsRef<Path>) -> Result<Self> {
        let started_at = Instant::now();
        let path = path.as_ref();
        match fs::metadata(path) {
            Ok(_) => {
                let result = Self::load(path);
                Self::record_config_event(started_at, if result.is_ok() { "ok" } else { "error" });
                result
            }
            Err(failure) if failure.kind() == ErrorKind::NotFound => {
                let config = Self::default();
                if let Err(error) = config.validate() {
                    Self::record_config_event(started_at, "error");
                    error!(error = %error, "Fallback task configuration validation failed");
                    return Err(error);
                }
                tracing::Span::current().record("task.backend", config.backend.as_str());
                Self::record_config_event(started_at, "default");
                info!(
                    config_path = %path.display(),
                    task.backend = %config.backend,
                    "Task configuration is absent; using defaults"
                );
                Ok(config)
            }
            Err(failure) => {
                Self::record_config_event(started_at, "error");
                error!(error = %failure, "Failed to inspect task configuration");
                Err(failure).with_context(|| {
                    format!("Failed to inspect task configuration {}", path.display())
                })
            }
        }
    }

    #[instrument(name = "task.config.validate", skip(self), fields(task.backend = %self.backend, task.operation = "config.validate", task.id = tracing::field::Empty, task.status = tracing::field::Empty, task.count = tracing::field::Empty, task.duration_ms = tracing::field::Empty, task.outcome = tracing::field::Empty))]
    pub fn validate(&self) -> Result<()> {
        let started_at = Instant::now();
        let result = self.validate_values();
        Self::record_config_event(started_at, if result.is_ok() { "ok" } else { "error" });
        if let Err(failure) = &result {
            error!(task.backend = %self.backend, error = %failure, "Task configuration validation failed");
        }
        result
    }

    fn record_config_event(started_at: Instant, outcome: &str) {
        let span = tracing::Span::current();
        span.record("task.id", "");
        span.record("task.status", "");
        span.record("task.count", 0_usize);
        span.record(
            "task.duration_ms",
            started_at
                .elapsed()
                .as_millis()
                .try_into()
                .unwrap_or(u64::MAX),
        );
        span.record("task.outcome", outcome);
    }

    fn validate_values(&self) -> Result<()> {
        if self.backend.trim().is_empty() {
            bail!("Task backend name must not be empty");
        }
        if self.storage_dir.as_os_str().is_empty() {
            bail!("Task storage_dir must not be empty");
        }
        if self.list_limit == 0 || i64::try_from(self.list_limit).is_err() {
            bail!("Task list_limit must be in the range 1..=i64::MAX");
        }
        Ok(())
    }

    fn resolve_storage_dir(mut self, config_path: &Path) -> Self {
        if self.storage_dir.is_relative()
            && let Some(parent) = config_path.parent()
        {
            self.storage_dir = parent.join(&self.storage_dir);
        }
        self
    }

    pub(crate) fn file_name(&self) -> &str {
        self.backend_options
            .get("file_name")
            .map(String::as_str)
            .unwrap_or("tasks.ron")
    }
}

impl Default for TaskSystemConfig {
    fn default() -> Self {
        Self {
            backend: "naive_task_system".to_owned(),
            storage_dir: PathBuf::from(".local/tasks"),
            list_limit: 100,
            backend_options: BTreeMap::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        fs,
        path::{Path, PathBuf},
        time::SystemTime,
    };

    use super::TaskSystemConfig;

    fn temp_dir() -> PathBuf {
        std::env::temp_dir().join(format!(
            "task-config-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    #[test]
    fn task_config_resolves_relative_storage_and_applies_validated_defaults() {
        let root = temp_dir();
        fs::create_dir_all(&root).unwrap();
        let path = root.join("tasks.ron");
        fs::write(
            &path,
            r#"(
                backend: "naive_task_system",
                storage_dir: "store",
                list_limit: 12,
                backend_options: {"file_name": "records.ron"},
            )"#,
        )
        .unwrap();
        let config = TaskSystemConfig::load(&path).unwrap();
        assert_eq!(config.storage_dir, root.join("store"));
        assert_eq!(config.list_limit, 12);
        assert_eq!(config.file_name(), "records.ron");
        fs::remove_dir_all(root).unwrap();

        let defaults = TaskSystemConfig::load_or_default(temp_dir().join("missing.ron")).unwrap();
        assert_eq!(defaults.backend, "naive_task_system");
        assert_eq!(defaults.list_limit, 100);
        defaults.validate().unwrap();
    }

    #[test]
    fn task_config_rejects_unknown_fields_and_invalid_limits() {
        let root = temp_dir();
        fs::create_dir_all(&root).unwrap();
        let path = root.join("invalid.ron");
        fs::write(
            &path,
            r#"(
                backend: "naive_task_system",
                storage_dir: "store",
                list_limit: 5,
                typo: true,
            )"#,
        )
        .unwrap();
        assert!(TaskSystemConfig::load(path).is_err());
        fs::remove_dir_all(root).unwrap();

        let config = TaskSystemConfig {
            list_limit: 0,
            ..TaskSystemConfig::default()
        };
        assert!(config.validate().is_err());
    }

    #[test]
    fn checked_in_tasks_config_parses_and_switches_registered_backends() {
        let config_path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .join("config/tasks.ron");
        let checked_in = TaskSystemConfig::load(config_path).unwrap();
        let registry = crate::tasks::TaskRegistry::new();
        let backends = registry.available_backends();
        assert!(backends.contains(&checked_in.backend));
        checked_in.validate().unwrap();

        for backend_name in backends {
            let storage_dir = temp_dir().join(&backend_name);
            let mut config = checked_in.clone();
            config.backend = backend_name.clone();
            config.storage_dir = storage_dir.clone();
            config.backend_options.clear();
            let backend = registry.build(&config).unwrap();
            assert_eq!(backend.backend_name(), backend_name);
            drop(backend);
            if storage_dir.exists() {
                fs::remove_dir_all(storage_dir).unwrap();
            }
        }
    }
}
