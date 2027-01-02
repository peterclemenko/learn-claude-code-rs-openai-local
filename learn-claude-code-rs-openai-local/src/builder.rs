//! Ergonomic in-memory [`AgentBuilder`] for embedding [`Agent`] in desktop,
//! mobile, or server applications without requiring on-disk `config/*.ron` files.

use std::sync::{Arc, Mutex};

use anyhow::Result;
use tokio::sync::mpsc;
use tracing::instrument;

use crate::{
    agent::{Agent, AgentRuntime, ChatCompletionClient, openai_chat_client},
    compactor::CompactionConfig,
    context_window::{ContextWindowProvider, OllamaContextWindowProvider},
    cron::CronScheduler,
    error_recovery::{ErrorRecoveryConfig, ErrorRecoveryEngine},
    events::{AgentEvent, AgentObserver, ChannelObserver, NoopObserver},
    hooks::HookDispatcher,
    inference::{InferenceConfig, ProfiledInferenceClient},
    memory::{MemoryBackend, NoopMemoryBackend},
    permission::{DenyAllPermissionHandler, PermissionHandler, PermissionManager},
    prompt::PromptManager,
    skills::SkillRegistry,
    tasks::{NoopTaskBackend, TaskBackend, hooked_backend},
    teams::{TeamMessageSystem, TeamSystemConfig, worker::AutonomousWorkerManager},
    tools::{ShellConfig, ToonTool},
    types::{AgentRonConfig, TodoState},
};

/// Fluent builder for constructing an embedded [`Agent`] with in-memory defaults.
///
/// Unlike [`Agent::new_with_prompts`], [`AgentBuilder`] does not read `config/*.ron`
/// files from the current working directory, making it safe for mobile apps,
/// desktop GUIs, and sandboxed libraries.
pub struct AgentBuilder {
    config: AgentRonConfig,
    compaction_config: CompactionConfig,
    inference_config: Option<InferenceConfig>,
    todo_state: Option<Arc<Mutex<TodoState>>>,
    memory: Option<Arc<dyn MemoryBackend>>,
    tasks: Option<Arc<dyn TaskBackend>>,
    prompts: Option<Arc<PromptManager>>,
    permission_handler: Option<Arc<dyn PermissionHandler>>,
    observer: Option<Arc<dyn AgentObserver>>,
    extra_tools: Vec<Arc<dyn ToonTool>>,
    hooks: Option<HookDispatcher>,
    context_window_provider: Option<Arc<dyn ContextWindowProvider>>,
}

impl AgentBuilder {
    /// Starts a builder from an explicit [`AgentRonConfig`].
    pub fn new(config: AgentRonConfig) -> Self {
        Self {
            config,
            compaction_config: CompactionConfig::default(),
            inference_config: None,
            todo_state: None,
            memory: None,
            tasks: None,
            prompts: None,
            permission_handler: None,
            observer: None,
            extra_tools: Vec::new(),
            hooks: None,
            context_window_provider: None,
        }
    }

    /// Starts a builder with minimal in-memory defaults for an OpenAI-compatible endpoint.
    ///
    /// # Arguments
    /// * `base_url` - OpenAI-compatible API base URL.
    /// * `api_key` - API key or bearer token (can be empty for local servers).
    /// * `model` - Target model identifier.
    pub fn minimal(
        base_url: impl Into<String>,
        api_key: impl Into<String>,
        model: impl Into<String>,
    ) -> Self {
        Self::new(AgentRonConfig::minimal(base_url, api_key, model))
    }

    /// Sets the context compaction configuration.
    pub fn compaction_config(mut self, compaction_config: CompactionConfig) -> Self {
        self.compaction_config = compaction_config;
        self
    }

    /// Sets an explicit [`InferenceConfig`] profile switcher.
    pub fn inference_config(mut self, inference_config: InferenceConfig) -> Self {
        self.inference_config = Some(inference_config);
        self
    }

    /// Supplies a shared [`TodoState`] handle for host inspection.
    pub fn todo_state(mut self, todo_state: Arc<Mutex<TodoState>>) -> Self {
        self.todo_state = Some(todo_state);
        self
    }

    /// Sets the [`MemoryBackend`] (defaults to [`NoopMemoryBackend`]).
    pub fn memory_backend(mut self, memory: Arc<dyn MemoryBackend>) -> Self {
        self.memory = Some(memory);
        self
    }

    /// Sets the [`TaskBackend`] (defaults to [`NoopTaskBackend`]).
    pub fn task_backend(mut self, tasks: Arc<dyn TaskBackend>) -> Self {
        self.tasks = Some(tasks);
        self
    }

    /// Sets a custom [`PromptManager`] (defaults to an inline manager using `config.system_prompt`).
    pub fn prompts(mut self, prompts: Arc<PromptManager>) -> Self {
        self.prompts = Some(prompts);
        self
    }

    /// Sets the [`PermissionHandler`] invoked when a tool requires confirmation.
    ///
    /// Defaults to [`DenyAllPermissionHandler`] in embedded mode.
    pub fn permission_handler(mut self, handler: Arc<dyn PermissionHandler>) -> Self {
        self.permission_handler = Some(handler);
        self
    }

    /// Sets an [`AgentObserver`] for receiving structured [`AgentEvent`] notifications.
    pub fn observer(mut self, observer: Arc<dyn AgentObserver>) -> Self {
        self.observer = Some(observer);
        self
    }

    /// Forwards structured [`AgentEvent`] notifications to the given MPSC sender.
    pub fn event_channel(self, sender: mpsc::UnboundedSender<AgentEvent>) -> Self {
        self.observer(Arc::new(ChannelObserver::from_sender(sender)))
    }

    /// Registers a custom host-provided [`ToonTool`] on the agent.
    pub fn with_tool(mut self, tool: impl ToonTool + 'static) -> Self {
        self.extra_tools.push(Arc::new(tool));
        self
    }

    /// Registers a shared [`ToonTool`] trait object on the agent.
    pub fn with_tool_arc(mut self, tool: Arc<dyn ToonTool>) -> Self {
        self.extra_tools.push(tool);
        self
    }

    /// Appends a built-in tool name to `config.allowed_tools`.
    pub fn allow_tool(mut self, tool_name: impl Into<String>) -> Self {
        let name = tool_name.into();
        if !self.config.allowed_tools.contains(&name) {
            self.config.allowed_tools.push(name);
        }
        self
    }

    /// Overrides the [`HookDispatcher`] (defaults to disabled hooks).
    #[allow(dead_code)]
    pub(crate) fn hooks(mut self, hooks: HookDispatcher) -> Self {
        self.hooks = Some(hooks);
        self
    }

    /// Overrides the [`ContextWindowProvider`].
    #[allow(dead_code)]
    pub(crate) fn context_window_provider(
        mut self,
        provider: Arc<dyn ContextWindowProvider>,
    ) -> Self {
        self.context_window_provider = Some(provider);
        self
    }

    /// Builds the configured [`Agent`] without reading any `config/*.ron` files from disk.
    ///
    /// # Errors
    /// Returns an error if configuration validation fails or an inference client cannot be constructed.
    #[instrument(name = "agent.builder.build", skip(self), fields(agent = %self.config.name))]
    pub fn build(self) -> Result<Agent> {
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let mut config = self.config;
        self.compaction_config.validate()?;

        let (client, inference_profile): (Arc<dyn ChatCompletionClient>, Option<String>) =
            if let Some(inference_config) = &self.inference_config {
                inference_config.validate()?;
                let (profile_name, profile) = inference_config.active()?;
                config.model = profile.resolved_model().to_owned();
                config.base_url = profile.base_url.clone();
                let client: Arc<dyn ChatCompletionClient> = if profile_name == "legacy_agent" {
                    openai_chat_client(&config.base_url, &config.api_key)
                } else {
                    Arc::new(ProfiledInferenceClient::from_profile(
                        profile_name,
                        profile.clone(),
                    )?)
                };
                (client, Some(profile_name.to_owned()))
            } else {
                (openai_chat_client(&config.base_url, &config.api_key), None)
            };

        let context_window_provider = self
            .context_window_provider
            .unwrap_or_else(|| Arc::new(OllamaContextWindowProvider::new(&config.ollama_base_url)));
        let todo_state = self
            .todo_state
            .unwrap_or_else(|| Arc::new(Mutex::new(TodoState::default())));
        let hooks = Arc::new(self.hooks.unwrap_or_else(HookDispatcher::disabled));
        let recovery = Arc::new(ErrorRecoveryEngine::new(ErrorRecoveryConfig::default())?);
        let memory = self.memory.unwrap_or_else(|| Arc::new(NoopMemoryBackend));
        let tasks = hooked_backend(
            self.tasks.unwrap_or_else(|| Arc::new(NoopTaskBackend)),
            Arc::clone(&hooks),
        );
        let prompts = self.prompts.unwrap_or_else(|| {
            Arc::new(PromptManager::from_inline(
                config.name.clone(),
                config.system_prompt.clone(),
            ))
        });
        let permission_handler = self
            .permission_handler
            .unwrap_or_else(|| Arc::new(DenyAllPermissionHandler));
        let permissions = Arc::new(Mutex::new(PermissionManager::default_embedded(
            permission_handler,
        )));
        let cron = Arc::new(CronScheduler::with_hooks(
            Default::default(),
            Arc::clone(&hooks),
        )?);
        let teams = Arc::new(TeamMessageSystem::new(
            TeamSystemConfig::default(),
            Arc::clone(&hooks),
            Arc::clone(&permissions),
        )?);
        let workers = Arc::new(AutonomousWorkerManager::new(
            teams.autonomous_config(),
            teams.transport_status()?.team_id,
            Arc::clone(&teams),
            Arc::clone(&tasks),
            Arc::clone(&hooks),
            Arc::clone(&permissions),
        )?);
        let mut tool_context = s20_tool_refactor::ToolContext::default();
        tool_context.inference_profile = inference_profile;
        let tool_context = Arc::new(std::sync::RwLock::new(tool_context));

        let runtime = AgentRuntime {
            client,
            context_window_provider,
            compaction_config: Arc::new(self.compaction_config),
            recovery,
            subagents: Arc::new(config.subagents.clone()),
            skills: Arc::new(SkillRegistry::default()),
            permissions,
            hooks,
            memory,
            tasks,
            #[cfg(feature = "process-tools")]
            backgrounds: None,
            prompts,
            cron,
            teams,
            workers,
            #[cfg(feature = "process-tools")]
            worktrees: None,
            #[cfg(feature = "mcp")]
            mcp: None,
            shell_config: ShellConfig::default(),
            tool_context,
            observer: self.observer.unwrap_or_else(|| Arc::new(NoopObserver)),
            extra_tools: Arc::new(self.extra_tools),
        };

        let allowed_tools = config.allowed_tools.clone();
        Ok(Agent::from_runtime(
            config,
            todo_state,
            runtime,
            0,
            None,
            allowed_tools,
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use anyhow::Result;
    use async_trait::async_trait;

    use super::AgentBuilder;
    use crate::{AllowAllPermissionHandler, ChannelObserver, ToonTool};

    struct PingTool;

    #[async_trait]
    impl ToonTool for PingTool {
        fn name(&self) -> &'static str {
            "mobile_ping"
        }

        fn description(&self) -> &'static str {
            "Returns pong for embedded smoke tests"
        }

        fn parameters_signature(&self) -> &'static str {
            "ping{}"
        }

        fn result_signature(&self) -> &'static str {
            "pong{}"
        }

        async fn execute(&self, _payload: &str) -> Result<String> {
            Ok("pong".to_owned())
        }
    }

    #[tokio::test]
    async fn embedded_builder_builds_without_disk_configs() -> Result<()> {
        let (observer, mut rx) = ChannelObserver::channel();
        let agent = AgentBuilder::minimal("http://127.0.0.1:11434/v1", "", "qwen2.5:0.5b")
            .observer(observer)
            .permission_handler(Arc::new(AllowAllPermissionHandler))
            .with_tool(PingTool)
            .build()?;

        let summary = agent.handle_runtime_command("/tools").await?.unwrap();
        assert!(summary.contains("mobile_ping"));
        agent.session_start().await;
        agent.session_end().await;
        assert_eq!(rx.recv().await, Some(crate::AgentEvent::SessionStarted));
        assert_eq!(rx.recv().await, Some(crate::AgentEvent::SessionEnded));
        Ok(())
    }
}
