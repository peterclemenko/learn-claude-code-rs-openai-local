use std::{
    collections::BTreeMap,
    sync::{Arc, OnceLock, RwLock},
    time::Instant,
};

use anyhow::{Context, Result, bail};
use tracing::{error, info, instrument};

use super::{
    BeadsRonTaskSystem, NaiveTaskSystem, NoopTaskBackend, TaskBackend, TaskResult,
    TaskSystemConfig, beads_ron::validate_beads_options, observed_backend_with_limit,
};

type BackendBuilder =
    Arc<dyn Fn(&TaskSystemConfig) -> TaskResult<Arc<dyn TaskBackend>> + Send + Sync>;
type BackendValidator = Arc<dyn Fn(&TaskSystemConfig) -> TaskResult<()> + Send + Sync>;

#[derive(Clone)]
struct BackendRegistration {
    builder: BackendBuilder,
    validate: BackendValidator,
}

#[derive(Clone, Default)]
pub struct TaskRegistry {
    builders: BTreeMap<String, BackendRegistration>,
}

static DEFAULT_REGISTRY: OnceLock<RwLock<TaskRegistry>> = OnceLock::new();

fn default_registry() -> &'static RwLock<TaskRegistry> {
    DEFAULT_REGISTRY.get_or_init(|| RwLock::new(TaskRegistry::new()))
}

impl TaskRegistry {
    pub fn new() -> Self {
        let mut registry = Self::default();
        registry.builders.insert(
            "naive_task_system".to_owned(),
            BackendRegistration {
                builder: Arc::new(|config| Ok(Arc::new(NaiveTaskSystem::open(config)?))),
                validate: Arc::new(|config| validate_backend_options(config, &["file_name"])),
            },
        );
        registry.builders.insert(
            "noop".to_owned(),
            BackendRegistration {
                builder: Arc::new(|_| Ok(Arc::new(NoopTaskBackend))),
                validate: Arc::new(|config| validate_backend_options(config, &[])),
            },
        );
        registry.builders.insert(
            "beads_ron".to_owned(),
            BackendRegistration {
                builder: Arc::new(|config| Ok(Arc::new(BeadsRonTaskSystem::open(config)?))),
                validate: Arc::new(validate_beads_options),
            },
        );
        registry
    }

    pub fn available_backends(&self) -> Vec<String> {
        self.builders.keys().cloned().collect()
    }

    #[instrument(name = "task.backend.register_local", skip(self, name, builder), fields(task.backend = tracing::field::Empty, task.operation = "registry.register", task.id = tracing::field::Empty, task.status = tracing::field::Empty, task.count = tracing::field::Empty, task.duration_ms = tracing::field::Empty, task.outcome = tracing::field::Empty))]
    pub fn register(
        &mut self,
        name: impl Into<String>,
        builder: impl Fn(&TaskSystemConfig) -> TaskResult<Arc<dyn TaskBackend>> + Send + Sync + 'static,
    ) -> Result<()> {
        self.register_with_validator(name, builder, |_| Ok(()))
    }

    #[instrument(name = "task.backend.register_validated", skip(self, name, builder, validator), fields(task.backend = tracing::field::Empty, task.operation = "registry.register", task.id = tracing::field::Empty, task.status = tracing::field::Empty, task.count = tracing::field::Empty, task.duration_ms = tracing::field::Empty, task.outcome = tracing::field::Empty))]
    pub fn register_with_validator(
        &mut self,
        name: impl Into<String>,
        builder: impl Fn(&TaskSystemConfig) -> TaskResult<Arc<dyn TaskBackend>> + Send + Sync + 'static,
        validator: impl Fn(&TaskSystemConfig) -> TaskResult<()> + Send + Sync + 'static,
    ) -> Result<()> {
        let started_at = Instant::now();
        let name = name.into();
        tracing::Span::current().record("task.backend", name.as_str());
        if name.trim().is_empty() {
            record_registry_event(started_at, "error");
            let failure = anyhow::anyhow!("Task backend name must not be empty");
            error!(error = %failure, "Task backend registration failed");
            return Err(failure);
        }
        if self.builders.contains_key(&name) {
            record_registry_event(started_at, "error");
            let failure = anyhow::anyhow!("Task backend '{name}' is already registered");
            error!(task.backend = %name, error = %failure, "Task backend registration failed");
            return Err(failure);
        }
        self.builders.insert(
            name,
            BackendRegistration {
                builder: Arc::new(builder),
                validate: Arc::new(validator),
            },
        );
        record_registry_event(started_at, "ok");
        Ok(())
    }

    #[instrument(name = "task.backend.build", skip(self, config), fields(task.backend = %config.backend, task.operation = "registry.build", task.id = tracing::field::Empty, task.status = tracing::field::Empty, task.count = tracing::field::Empty, task.duration_ms = tracing::field::Empty, task.outcome = tracing::field::Empty))]
    pub fn build(&self, config: &TaskSystemConfig) -> Result<Arc<dyn TaskBackend>> {
        let started_at = Instant::now();
        if let Err(failure) = config.validate() {
            record_registry_event(started_at, "error");
            error!(error = %failure, "Task backend configuration is invalid");
            return Err(failure);
        }
        let Some(registration) = self.builders.get(&config.backend) else {
            let failure = anyhow::anyhow!(
                "Unknown task backend '{}'. Registered backends: {:?}",
                config.backend,
                self.available_backends()
            );
            record_registry_event(started_at, "error");
            error!(error = %failure, "Task backend is not registered");
            return Err(failure);
        };
        if let Err(failure) = (registration.validate)(config) {
            let failure = anyhow::anyhow!(
                "Invalid configuration for task backend '{}': {failure:#}",
                config.backend
            );
            record_registry_event(started_at, "error");
            error!(error = %failure, "Task backend configuration validation failed");
            return Err(failure);
        }
        let backend = match (registration.builder)(config)
            .with_context(|| format!("Failed to construct task backend '{}'", config.backend))
        {
            Ok(backend) => backend,
            Err(failure) => {
                record_registry_event(started_at, "error");
                error!(error = %failure, "Task backend construction failed");
                return Err(failure);
            }
        };
        record_registry_event(started_at, "ok");
        info!(task.backend = %backend.backend_name(), "Selected task backend");
        Ok(observed_backend_with_limit(backend, config.list_limit))
    }
}

fn record_registry_event(started_at: Instant, outcome: &str) {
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

fn validate_backend_options(config: &TaskSystemConfig, valid_options: &[&str]) -> TaskResult<()> {
    let invalid = config
        .backend_options
        .keys()
        .filter(|option| !valid_options.contains(&option.as_str()))
        .cloned()
        .collect::<Vec<_>>();
    if !invalid.is_empty() {
        bail!(
            "Backend '{}' does not accept backend_options keys {:?}; valid options are {:?}",
            config.backend,
            invalid,
            valid_options
        );
    }
    Ok(())
}

#[instrument(name = "task.backend.register", skip(name, builder), fields(task.backend = tracing::field::Empty, task.operation = "registry.register_global", task.id = tracing::field::Empty, task.status = tracing::field::Empty, task.count = tracing::field::Empty, task.duration_ms = tracing::field::Empty, task.outcome = tracing::field::Empty))]
pub fn register_task_backend(
    name: impl AsRef<str>,
    builder: impl Fn(&TaskSystemConfig) -> TaskResult<Arc<dyn TaskBackend>> + Send + Sync + 'static,
) -> Result<()> {
    register_task_backend_with_validator(name, builder, |_| Ok(()))
}

#[instrument(name = "task.backend.register_validated", skip(name, builder, validator), fields(task.backend = tracing::field::Empty, task.operation = "registry.register_global", task.id = tracing::field::Empty, task.status = tracing::field::Empty, task.count = tracing::field::Empty, task.duration_ms = tracing::field::Empty, task.outcome = tracing::field::Empty))]
pub fn register_task_backend_with_validator(
    name: impl AsRef<str>,
    builder: impl Fn(&TaskSystemConfig) -> TaskResult<Arc<dyn TaskBackend>> + Send + Sync + 'static,
    validator: impl Fn(&TaskSystemConfig) -> TaskResult<()> + Send + Sync + 'static,
) -> Result<()> {
    let started_at = Instant::now();
    let name = name.as_ref().to_owned();
    tracing::Span::current().record("task.backend", name.as_str());
    let result = match default_registry().write() {
        Ok(mut registry) => registry.register_with_validator(name, builder, validator),
        Err(error) => {
            let failure = anyhow::anyhow!("Task registry lock is poisoned: {error}");
            error!(error = %failure, "Task registry lookup failed");
            Err(failure)
        }
    };
    record_registry_event(started_at, if result.is_ok() { "ok" } else { "error" });
    result
}

#[instrument(name = "task.backend.select", skip(config), fields(task.backend = %config.backend, task.operation = "registry.select", task.id = tracing::field::Empty, task.status = tracing::field::Empty, task.count = tracing::field::Empty, task.duration_ms = tracing::field::Empty, task.outcome = tracing::field::Empty))]
pub fn build_task_system_from_config(config: &TaskSystemConfig) -> Result<Arc<dyn TaskBackend>> {
    let started_at = Instant::now();
    let result = match default_registry().read() {
        Ok(registry) => registry
            .clone()
            .build(config)
            .context("Failed to build configured task backend"),
        Err(error) => {
            let failure = anyhow::anyhow!("Task registry lock is poisoned: {error}");
            error!(task.backend = %config.backend, error = %failure, "Task registry lookup failed");
            Err(failure)
        }
    };
    record_registry_event(started_at, if result.is_ok() { "ok" } else { "error" });
    result
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::SystemTime};

    use super::{TaskRegistry, build_task_system_from_config};
    use crate::tasks::{NoopTaskBackend, TaskSystemConfig};

    #[test]
    fn registry_switches_between_noop_and_persistent_backends() {
        let registry = TaskRegistry::new();
        let mut config = TaskSystemConfig {
            backend: "noop".to_owned(),
            ..TaskSystemConfig::default()
        };
        assert_eq!(registry.build(&config).unwrap().backend_name(), "noop");

        config.backend = "naive_task_system".to_owned();
        config.storage_dir = std::env::temp_dir().join(format!(
            "task-registry-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let backend = registry.build(&config).unwrap();
        assert_eq!(backend.backend_name(), "naive_task_system");
        std::fs::remove_dir_all(&config.storage_dir).unwrap();
    }

    #[test]
    fn registry_reports_unknown_backend_and_invalid_options() {
        let registry = TaskRegistry::new();
        let mut config = TaskSystemConfig {
            backend: "custom_missing".to_owned(),
            ..TaskSystemConfig::default()
        };
        let error = registry.build(&config).err().unwrap().to_string();
        assert!(error.contains("naive_task_system"));
        assert!(error.contains("beads_ron"));
        assert!(error.contains("noop"));

        config.backend = "noop".to_owned();
        config
            .backend_options
            .insert("typo".to_owned(), "x".to_owned());
        assert!(
            registry
                .build(&config)
                .err()
                .unwrap()
                .to_string()
                .contains("typo")
        );
    }

    #[test]
    fn registry_accepts_custom_builder_and_validator() {
        let mut registry = TaskRegistry::new();
        registry
            .register_with_validator(
                "custom",
                |_| Ok(Arc::new(NoopTaskBackend)),
                |config| {
                    if config.backend_options.contains_key("endpoint") {
                        Ok(())
                    } else {
                        anyhow::bail!("endpoint is required")
                    }
                },
            )
            .unwrap();
        let mut config = TaskSystemConfig {
            backend: "custom".to_owned(),
            ..TaskSystemConfig::default()
        };
        assert!(registry.build(&config).is_err());
        config
            .backend_options
            .insert("endpoint".to_owned(), "local".to_owned());
        assert_eq!(registry.build(&config).unwrap().backend_name(), "noop");
    }

    #[test]
    fn global_registry_accepts_custom_backends() {
        super::register_task_backend("test_task_backend", |_| Ok(Arc::new(NoopTaskBackend)))
            .unwrap();
        let config = TaskSystemConfig {
            backend: "test_task_backend".to_owned(),
            ..TaskSystemConfig::default()
        };
        assert_eq!(
            build_task_system_from_config(&config)
                .unwrap()
                .backend_name(),
            "noop"
        );
    }
}
