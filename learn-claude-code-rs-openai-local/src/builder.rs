//! Ergonomic in-memory [`AgentBuilder`] for embedding [`Agent`] in desktop,
//! mobile, or server applications without requiring on-disk `config/*.ron` files.

use std::sync::{Arc, Mutex};

use anyhow::{Context, Result};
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
    workspace_root: Option<std::path::PathBuf>,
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
            workspace_root: None,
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

    /// Confines file tools (`read_file`, `write_file`, `edit_file`) to `root`.
    pub fn workspace_root(mut self, root: impl Into<std::path::PathBuf>) -> Self {
        self.workspace_root = Some(root.into());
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
        anyhow::ensure!(
            config.max_turns > 0,
            "Agent max_turns must be greater than zero"
        );
        anyhow::ensure!(
            !config.model.trim().is_empty() || self.inference_config.is_some(),
            "Agent model must not be empty when no InferenceConfig is provided"
        );
        if self.inference_config.is_none() {
            reqwest::Url::parse(&config.base_url)
                .with_context(|| format!("Invalid Agent base_url '{}'", config.base_url))?;
        }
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
        tool_context.workspace_root = self.workspace_root;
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
    use std::{
        collections::VecDeque,
        sync::{Arc, Mutex},
    };

    use anyhow::{Context, Result};
    use async_openai::types::chat::{
        ChatChoice, ChatCompletionMessageToolCalls, ChatCompletionResponseMessage,
        CreateChatCompletionRequest, CreateChatCompletionResponse, FinishReason, FunctionCall,
        Role,
    };
    use async_trait::async_trait;

    use super::AgentBuilder;
    use crate::{
        AgentEvent, AllowAllPermissionHandler, CallbackPermissionHandler, ChannelObserver,
        PermissionDecision, ToonTool, agent::ChatCompletionClient,
    };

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

    struct ScriptedClient {
        responses: Mutex<VecDeque<CreateChatCompletionResponse>>,
    }

    impl ScriptedClient {
        fn new(responses: Vec<CreateChatCompletionResponse>) -> Self {
            Self {
                responses: Mutex::new(responses.into()),
            }
        }
    }

    #[async_trait]
    impl ChatCompletionClient for ScriptedClient {
        async fn complete(
            &self,
            _request: CreateChatCompletionRequest,
        ) -> Result<CreateChatCompletionResponse> {
            self.responses
                .lock()
                .unwrap()
                .pop_front()
                .ok_or_else(|| anyhow::anyhow!("No scripted responses remaining"))
        }
    }

    #[allow(deprecated)]
    fn mock_response(
        content: Option<&str>,
        tool_calls: Vec<ChatCompletionMessageToolCalls>,
    ) -> CreateChatCompletionResponse {
        CreateChatCompletionResponse {
            id: "resp-1".to_owned(),
            choices: vec![ChatChoice {
                index: 0,
                message: ChatCompletionResponseMessage {
                    role: Role::Assistant,
                    content: content.map(str::to_owned),
                    tool_calls: (!tool_calls.is_empty()).then_some(tool_calls),
                    refusal: None,
                    audio: None,
                    function_call: None,
                    annotations: None,
                },
                finish_reason: Some(FinishReason::Stop),
                logprobs: None,
            }],
            created: 0,
            model: "mock".to_owned(),
            service_tier: None,
            system_fingerprint: None,
            object: "chat.completion".to_owned(),
            usage: None,
            metadata: None,
            moderation: None,
        }
    }

    fn ping_tool_call(id: &str) -> ChatCompletionMessageToolCalls {
        ChatCompletionMessageToolCalls::Function(
            async_openai::types::chat::ChatCompletionMessageToolCall {
                id: id.to_owned(),
                function: FunctionCall {
                    name: "mobile_ping".to_owned(),
                    arguments: "{}".to_owned(),
                },
            },
        )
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
        assert_eq!(rx.recv().await, Some(AgentEvent::SessionStarted));
        assert_eq!(rx.recv().await, Some(AgentEvent::SessionEnded));
        Ok(())
    }

    #[tokio::test]
    async fn embedded_agent_emits_turn_and_tool_events_and_respects_permission_handler()
    -> Result<()> {
        let (observer, mut rx) = ChannelObserver::channel();
        let client = Arc::new(ScriptedClient::new(vec![
            mock_response(None, vec![ping_tool_call("call-1")]),
            mock_response(Some("Ping succeeded."), vec![]),
        ]));
        let mut agent = AgentBuilder::minimal("http://127.0.0.1:11434/v1", "", "mock")
            .observer(observer)
            .permission_handler(Arc::new(CallbackPermissionHandler::new(|req| {
                assert_eq!(req.tool_name, "mobile_ping");
                PermissionDecision::AllowOnce
            })))
            .with_tool(PingTool)
            .build()?;
        agent.set_client_for_tests(client);

        let run = agent.run("ping").await?;
        assert_eq!(run.final_answer, "Ping succeeded.");
        assert_eq!(run.tool_calls.len(), 1);
        assert_eq!(run.tool_calls[0].output, "pong");

        let mut collected = Vec::new();
        while let Ok(ev) = rx.try_recv() {
            collected.push(ev);
        }
        assert!(matches!(
            collected.first(),
            Some(AgentEvent::SessionStarted)
        ));
        assert!(collected.iter().any(|e| matches!(
            e,
            AgentEvent::ToolCallStarted { tool_name, .. } if tool_name == "mobile_ping"
        )));
        assert!(collected.iter().any(|e| matches!(
            e,
            AgentEvent::ToolCallCompleted { tool_name, succeeded: true, .. } if tool_name == "mobile_ping"
        )));
        assert!(collected.iter().any(|e| matches!(
            e,
            AgentEvent::AssistantMessage { content, .. } if content == "Ping succeeded."
        )));
        assert!(matches!(collected.last(), Some(AgentEvent::SessionEnded)));
        Ok(())
    }

    #[tokio::test]
    async fn embedded_agent_defaults_to_deny_all_permission_handler() -> Result<()> {
        let client = Arc::new(ScriptedClient::new(vec![
            mock_response(None, vec![ping_tool_call("call-deny")]),
            mock_response(Some("Tool was denied."), vec![]),
        ]));
        let mut agent = AgentBuilder::minimal("http://127.0.0.1:11434/v1", "", "mock")
            .with_tool(PingTool)
            .build()?;
        agent.set_client_for_tests(client);

        let run = agent.run("ping").await?;
        assert_eq!(run.tool_calls.len(), 1);
        assert!(run.tool_calls[0].output.contains("Denied"));
        Ok(())
    }

    #[tokio::test]
    async fn embedded_builder_rejects_zero_max_turns_and_empty_model() {
        let mut zero_turns = crate::AgentRonConfig::minimal("http://127.0.0.1:11434/v1", "", "m");
        zero_turns.max_turns = 0;
        assert!(AgentBuilder::new(zero_turns).build().is_err());

        assert!(
            AgentBuilder::minimal("http://127.0.0.1:11434/v1", "", "   ")
                .build()
                .is_err()
        );
        assert!(
            AgentBuilder::minimal("not-a-valid-url", "", "mock")
                .build()
                .is_err()
        );
    }

    #[tokio::test]
    async fn fail_mode_permission_handler_error_propagates_and_emits_session_ended() -> Result<()> {
        struct FailingPermissionHandler;
        #[async_trait]
        impl crate::PermissionHandler for FailingPermissionHandler {
            async fn request_permission(
                &self,
                _request: crate::PermissionRequest,
            ) -> Result<PermissionDecision> {
                anyhow::bail!("host permission sheet cancelled")
            }
        }

        let (observer, mut rx) = ChannelObserver::channel();
        let client = Arc::new(ScriptedClient::new(vec![mock_response(
            None,
            vec![ping_tool_call("call-err")],
        )]));
        let mut agent = AgentBuilder::minimal("http://127.0.0.1:11434/v1", "", "mock")
            .observer(observer)
            .permission_handler(Arc::new(FailingPermissionHandler))
            .with_tool(PingTool)
            .build()?;
        agent.set_client_for_tests(client);

        let err = agent.run("ping").await.unwrap_err();
        assert!(err.to_string().contains("host permission sheet cancelled"));
        let mut events = Vec::new();
        while let Ok(ev) = rx.try_recv() {
            events.push(ev);
        }
        assert!(matches!(events.first(), Some(AgentEvent::SessionStarted)));
        assert!(matches!(events.last(), Some(AgentEvent::SessionEnded)));
        Ok(())
    }

    #[tokio::test]
    async fn fail_mode_max_turns_and_empty_choices_still_emit_session_ended() -> Result<()> {
        // 1. max_turns exceeded
        let (observer, mut rx) = ChannelObserver::channel();
        let client = Arc::new(ScriptedClient::new(vec![mock_response(
            None,
            vec![ping_tool_call("call-loop")],
        )]));
        let mut cfg = crate::AgentRonConfig::minimal("http://127.0.0.1:11434/v1", "", "mock");
        cfg.max_turns = 1;
        let mut agent = AgentBuilder::new(cfg)
            .observer(observer)
            .permission_handler(Arc::new(AllowAllPermissionHandler))
            .with_tool(PingTool)
            .build()?;
        agent.set_client_for_tests(client);
        let err = agent.run("loop").await.unwrap_err();
        assert!(err.to_string().contains("max_turns"));
        let mut events = Vec::new();
        while let Ok(ev) = rx.try_recv() {
            events.push(ev);
        }
        assert!(matches!(events.first(), Some(AgentEvent::SessionStarted)));
        assert!(matches!(events.last(), Some(AgentEvent::SessionEnded)));

        // 2. Empty choices from provider
        let (observer2, mut rx2) = ChannelObserver::channel();
        #[allow(deprecated)]
        let empty_choices = CreateChatCompletionResponse {
            id: "empty".to_owned(),
            choices: vec![],
            created: 0,
            model: "mock".to_owned(),
            service_tier: None,
            system_fingerprint: None,
            object: "chat.completion".to_owned(),
            usage: None,
            metadata: None,
            moderation: None,
        };
        let mut agent2 = AgentBuilder::minimal("http://127.0.0.1:11434/v1", "", "mock")
            .observer(observer2)
            .build()?;
        agent2.set_client_for_tests(Arc::new(ScriptedClient::new(vec![empty_choices])));
        let err2 = agent2.run("hello").await.unwrap_err();
        assert!(err2.to_string().contains("no completion choices"));
        let mut events2 = Vec::new();
        while let Ok(ev) = rx2.try_recv() {
            events2.push(ev);
        }
        assert!(matches!(events2.first(), Some(AgentEvent::SessionStarted)));
        assert!(matches!(events2.last(), Some(AgentEvent::SessionEnded)));
        Ok(())
    }

    #[tokio::test]
    async fn permission_requested_and_resolved_events_are_emitted() -> Result<()> {
        let (observer, mut rx) = ChannelObserver::channel();
        let client = Arc::new(ScriptedClient::new(vec![
            mock_response(None, vec![ping_tool_call("call-perm")]),
            mock_response(Some("ok"), vec![]),
        ]));
        let mut agent = AgentBuilder::minimal("http://127.0.0.1:11434/v1", "", "mock")
            .observer(observer)
            .permission_handler(Arc::new(CallbackPermissionHandler::new(|_| {
                PermissionDecision::AllowOnce
            })))
            .with_tool(PingTool)
            .build()?;
        agent.set_client_for_tests(client);
        agent.run("ping").await?;

        let mut events = Vec::new();
        while let Ok(ev) = rx.try_recv() {
            events.push(ev);
        }
        assert!(events.iter().any(|e| matches!(
            e,
            AgentEvent::PermissionRequested { tool_name, .. } if tool_name == "mobile_ping"
        )));
        assert!(events.iter().any(|e| matches!(
            e,
            AgentEvent::PermissionResolved { tool_name, allowed: true, always_allow: false } if tool_name == "mobile_ping"
        )));
        Ok(())
    }
}
