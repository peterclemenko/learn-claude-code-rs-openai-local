use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Context, Result};
use async_openai::types::chat::{
    ChatCompletionRequestMessage, ChatCompletionRequestSystemMessageArgs,
    ChatCompletionRequestUserMessageArgs,
};
use clap::Parser;
use inquire::Text;
use learn_claude_code_rs_openai_local::{
    acp,
    agent::Agent,
    compactor::CompactionConfig,
    prompt::{PromptChangeSource, PromptConfig, PromptManager},
    telemetry::init_telemetry,
    types::{AgentRonConfig, TodoState},
};

#[derive(Debug, Parser)]
#[command(author, version, about)]
struct Args {
    /// Path to the RON agent configuration
    #[arg(long, default_value = "config/agent.ron")]
    config: PathBuf,

    /// Path to the RON context-compaction configuration
    #[arg(long, default_value = "config/compaction.ron")]
    compaction_config: PathBuf,

    /// Optional path to the RON inference profile switcher configuration
    #[arg(long)]
    inference_config: Option<PathBuf>,

    /// Prompt to send without starting the interactive session
    #[arg(short, long)]
    prompt: Option<String>,

    /// Name or .ron filename of the active system prompt
    #[arg(long, alias = "prompt-template", alias = "system-prompt")]
    prompt_name: Option<String>,

    /// Enable debug-level logs
    #[arg(short, long)]
    verbose: bool,

    /// Serve the Agent Client Protocol over stdio
    #[arg(long)]
    acp: bool,

    /// Run a pre-flight inference probe (GET /v1/models + minimal POST /v1/chat/completions)
    #[arg(long)]
    probe_inference: bool,
}

async fn run_prompt(agent: &Agent, prompt: &str) -> Result<()> {
    let answer = agent.run_prompt(prompt).await?;
    println!("{answer}");
    Ok(())
}

async fn run_repl(agent: &Agent, config: &AgentRonConfig) -> Result<()> {
    agent.session_start().await;
    let result = async {
        let mut messages: Vec<ChatCompletionRequestMessage> = vec![
            ChatCompletionRequestSystemMessageArgs::default()
                .content(config.system_prompt.as_str())
                .build()?
                .into(),
        ];

        loop {
            let prompt = match Text::new("--- How can I help you?").prompt() {
                Ok(prompt) => prompt,
                Err(error) if is_normal_repl_exit(&error) => {
                    tracing::info!(reason = %error, "Interactive session ended by user");
                    break;
                }
                Err(error) => return Err(error).context("Failed to read prompt"),
            };
            if prompt.trim() == "exit()" {
                break;
            }

            if matches!(
                prompt.split_whitespace().next(),
                Some("/rules" | "/mode" | "/profile" | "/mcp" | "/tools")
            ) {
                let output = match prompt.split_whitespace().next() {
                    Some("/mode" | "/mcp" | "/tools") => {
                        agent.handle_runtime_command(&prompt).await
                    }
                    _ => agent.handle_permission_command(&prompt).map(Some),
                };
                match output {
                    Ok(Some(output)) => println!("{output}"),
                    Ok(None) => {}
                    Err(error) => eprintln!("{error:#}"),
                }
                continue;
            }

            messages.push(
                ChatCompletionRequestUserMessageArgs::default()
                    .content(prompt)
                    .build()?
                    .into(),
            );
            let answer = agent.run_turns(&mut messages).await?;
            println!("--- Final response:\n{answer}");
        }
        Ok(())
    }
    .await;
    agent.session_end().await;
    result
}

fn is_normal_repl_exit(error: &inquire::error::InquireError) -> bool {
    matches!(
        error,
        inquire::error::InquireError::OperationInterrupted
            | inquire::error::InquireError::OperationCanceled
    )
}

async fn run() -> Result<()> {
    let args = Args::parse();
    let config = AgentRonConfig::load(&args.config)?;
    let compaction_config = CompactionConfig::load(&args.compaction_config)?;
    let prompt_config = PromptConfig::load("config/prompts.ron")?;
    let telemetry = init_telemetry(
        config.telemetry.enabled,
        &config.telemetry.service_name,
        &config.telemetry.otlp_endpoint,
        args.acp,
        args.verbose,
    )?;
    if args.probe_inference {
        let inference_path = args
            .inference_config
            .as_deref()
            .unwrap_or_else(|| std::path::Path::new("config/inference.ron"));
        let inference =
            learn_claude_code_rs_openai_local::inference::InferenceConfig::load(inference_path)?;
        let (profile_name, profile) = inference.active()?;
        let client =
            learn_claude_code_rs_openai_local::inference::ProfiledInferenceClient::from_profile(
                profile_name,
                profile.clone(),
            )?;
        let probe_result = client.probe_inference().await;
        if let Err(err) = telemetry.shutdown() {
            tracing::warn!(error = %err, "Failed to flush OpenTelemetry spans during shutdown");
        }
        let summary = probe_result?;
        println!("{summary}");
        return Ok(());
    }
    let todo_state = Arc::new(Mutex::new(TodoState::default()));
    let prompt_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .join("config/prompts");
    let prompt_manager = Arc::new(PromptManager::new(
        prompt_dir,
        &prompt_config.default_prompt,
    )?);
    let agent = match args.inference_config.as_deref() {
        Some(path) => {
            let inference =
                learn_claude_code_rs_openai_local::inference::InferenceConfig::load(path)?;
            Agent::new_with_prompts_and_inference(
                config.clone(),
                Arc::clone(&todo_state),
                compaction_config.clone(),
                Arc::clone(&prompt_manager),
                &inference,
            )?
        }
        None if std::path::Path::new("config/inference.ron").exists() => {
            let inference = learn_claude_code_rs_openai_local::inference::InferenceConfig::load(
                "config/inference.ron",
            )?;
            Agent::new_with_prompts_and_inference(
                config.clone(),
                Arc::clone(&todo_state),
                compaction_config.clone(),
                Arc::clone(&prompt_manager),
                &inference,
            )?
        }
        None => Agent::new_with_prompts(
            config.clone(),
            Arc::clone(&todo_state),
            compaction_config.clone(),
            Arc::clone(&prompt_manager),
        )?,
    };
    if let Some(prompt_name) = config.active_prompt.as_deref() {
        prompt_manager
            .select_prompt(prompt_name, PromptChangeSource::Config)
            .await?;
    }
    if let Some(prompt_name) = args.prompt_name.as_deref() {
        prompt_manager
            .select_prompt(prompt_name, PromptChangeSource::CliFlag)
            .await?;
    }

    let result = if args.acp {
        acp::serve_stdio(Arc::new(agent))
            .await
            .map_err(anyhow::Error::from)
    } else if let Some(prompt) = args.prompt {
        run_prompt(&agent, &prompt).await
    } else {
        run_repl(&agent, &config).await
    };

    if let Err(err) = telemetry.shutdown() {
        tracing::warn!(error = %err, "Failed to flush OpenTelemetry spans during shutdown");
    }
    result
}

#[tokio::main]
async fn main() -> Result<()> {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    tokio::time::timeout(Duration::from_secs(3600), run())
        .await
        .context("Agent session exceeded the one-hour timeout")?
}

#[cfg(test)]
mod tests {
    use inquire::error::InquireError;

    use super::is_normal_repl_exit;

    #[test]
    fn prompt_interruptions_and_cancellations_are_normal_repl_exits() {
        assert!(is_normal_repl_exit(&InquireError::OperationInterrupted));
        assert!(is_normal_repl_exit(&InquireError::OperationCanceled));
        assert!(!is_normal_repl_exit(&InquireError::NotTTY));
    }
}
