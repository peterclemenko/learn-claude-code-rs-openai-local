use std::{
    collections::BTreeMap,
    fmt, fs,
    path::{Path, PathBuf},
    sync::{Arc, RwLock},
};

use anyhow::Result;
use serde::Deserialize;
use tracing::{info, instrument};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PromptChangeSource {
    Config,
    CliFlag,
    ProgrammaticApi,
    AgentTool,
}

impl fmt::Display for PromptChangeSource {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Config => "Config",
            Self::CliFlag => "CliFlag",
            Self::ProgrammaticApi => "ProgrammaticApi",
            Self::AgentTool => "AgentTool",
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PromptSwitchOutcome {
    pub name: String,
    pub path: PathBuf,
    pub rendered_prompt: String,
}

#[derive(Debug)]
pub enum PromptError {
    InvalidSelection(String),
    PathTraversal(String),
    NotFound(String),
    Io(String),
    Parse(String),
    Render(String),
}

impl fmt::Display for PromptError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidSelection(message)
            | Self::PathTraversal(message)
            | Self::NotFound(message)
            | Self::Io(message)
            | Self::Parse(message)
            | Self::Render(message) => formatter.write_str(message),
        }
    }
}

impl std::error::Error for PromptError {}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PromptMetadata {
    pub name: String,
    pub description: String,
    #[serde(default)]
    pub version: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct PromptRenderContext {
    #[serde(default)]
    pub workspace_path: String,
    #[serde(default)]
    pub operating_system: String,
    #[serde(default)]
    pub runtime: String,
    #[serde(default)]
    pub variables: BTreeMap<String, String>,
}

impl PromptRenderContext {
    pub fn from_current_environment() -> Self {
        Self {
            workspace_path: std::env::current_dir()
                .ok()
                .and_then(|path| path.to_str().map(str::to_owned))
                .unwrap_or_else(|| ".".to_owned()),
            operating_system: std::env::consts::OS.to_owned(),
            runtime: "rust".to_owned(),
            variables: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PromptTemplate {
    pub metadata: PromptMetadata,
    pub identity: String,
    pub instructions: String,
    pub tool_guidelines: String,
    pub safety_and_constraints: String,
    #[serde(default)]
    pub custom_sections: BTreeMap<String, String>,
    #[serde(default)]
    pub variables: BTreeMap<String, String>,
}

impl PromptTemplate {
    #[instrument(name = "prompt.load", skip(path))]
    pub fn load(path: impl AsRef<Path>) -> Result<Self, PromptError> {
        let path = path.as_ref();
        let contents = fs::read_to_string(path).map_err(|error| {
            PromptError::Io(format!("Failed to read prompt {}: {error}", path.display()))
        })?;
        let template: Self = ron::from_str(&contents).map_err(|error| {
            PromptError::Parse(format!(
                "Failed to parse prompt RON {}: {error}",
                path.display()
            ))
        })?;
        if template.metadata.name.trim().is_empty() {
            return Err(PromptError::InvalidSelection(
                "Prompt metadata name must not be empty".to_owned(),
            ));
        }
        let expected_name = path
            .file_stem()
            .and_then(|stem| stem.to_str())
            .ok_or_else(|| {
                PromptError::InvalidSelection(format!(
                    "Prompt path {} does not have a valid filename",
                    path.display()
                ))
            })?;
        if template.metadata.name != expected_name {
            return Err(PromptError::InvalidSelection(format!(
                "Prompt metadata name '{}' does not match filename '{expected_name}'",
                template.metadata.name
            )));
        }
        info!(
            prompt.name = %template.metadata.name,
            prompt.path = %path.display(),
            "Prompt template loaded"
        );
        Ok(template)
    }

    #[instrument(
        name = "prompt.render",
        fields(prompt.name = %self.metadata.name),
        skip(self, context)
    )]
    pub fn render(&self, context: &PromptRenderContext) -> Result<String, PromptError> {
        let mut output = format!("# {}\n\n{}", self.metadata.name, self.metadata.description,);
        if let Some(version) = &self.metadata.version {
            output.push_str("\n\nPrompt version: ");
            output.push_str(version);
        }
        if !self.metadata.tags.is_empty() {
            output.push_str("\nPrompt tags: ");
            output.push_str(&self.metadata.tags.join(", "));
        }
        output.push_str(&format!(
            "\n\n## Identity\n{}\n\n## Instructions\n{}\n\n## Tool Guidelines\n{}\n\n## Safety and Constraints\n{}",
            self.substitute(&self.identity, context),
            self.substitute(&self.instructions, context),
            self.substitute(&self.tool_guidelines, context),
            self.substitute(&self.safety_and_constraints, context),
        ));
        for (name, content) in &self.custom_sections {
            output.push_str("\n\n## ");
            output.push_str(name);
            output.push('\n');
            output.push_str(&self.substitute(content, context));
        }
        info!(
            prompt.name = %self.metadata.name,
            prompt.outcome = "rendered",
            "Prompt template rendered"
        );
        Ok(output)
    }

    fn substitute(&self, text: &str, context: &PromptRenderContext) -> String {
        let mut rendered = text
            .replace("{workspace_path}", &context.workspace_path)
            .replace("{operating_system}", &context.operating_system)
            .replace("{runtime}", &context.runtime);
        for (key, value) in &self.variables {
            rendered = rendered.replace(&format!("{{{key}}}"), value);
        }
        for (key, value) in &context.variables {
            rendered = rendered.replace(&format!("{{{key}}}"), value);
        }
        rendered
    }
}

#[derive(Debug, Clone)]
struct ActivePromptState {
    name: String,
    template: PromptTemplate,
}

#[derive(Debug, Clone)]
pub struct PromptManager {
    directory: Arc<PathBuf>,
    active: Arc<RwLock<ActivePromptState>>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
/// Prompt configuration selecting the initial named prompt slot.
pub struct PromptConfig {
    /// Filename stem or `.ron` filename of the initial prompt template.
    pub default_prompt: String,
}

impl PromptConfig {
    /// Loads the configured default prompt name from a RON file.
    ///
    /// # Arguments
    /// * `path` - Path to the RON prompt-selection configuration.
    ///
    /// # Errors
    /// Returns [`PromptError::Io`] when the file cannot be read,
    /// [`PromptError::Parse`] when its RON does not match this schema, or
    /// [`PromptError::InvalidSelection`] when `default_prompt` is empty.
    #[instrument(name = "prompt.config.load", skip(path))]
    pub fn load(path: impl AsRef<Path>) -> Result<Self, PromptError> {
        let path = path.as_ref();
        let contents = fs::read_to_string(path).map_err(|error| {
            PromptError::Io(format!(
                "Failed to read prompt config {}: {error}",
                path.display()
            ))
        })?;
        let config: Self = ron::from_str(&contents).map_err(|error| {
            PromptError::Parse(format!(
                "Failed to parse prompt config {}: {error}",
                path.display()
            ))
        })?;
        if config.default_prompt.trim().is_empty() {
            return Err(PromptError::InvalidSelection(
                "Prompt config default_prompt must not be empty".to_owned(),
            ));
        }
        Ok(config)
    }
}

#[instrument(
    name = "prompt.selection.resolve_path",
    skip(directory),
    fields(prompt.selection = %selection)
)]
fn resolve_prompt_selection(
    directory: &Path,
    selection: &str,
) -> Result<(String, PathBuf), PromptError> {
    let selection = selection.trim();
    if selection.is_empty() {
        return Err(PromptError::InvalidSelection(
            "Prompt name must not be empty".to_owned(),
        ));
    }
    if selection.contains('\\')
        || selection.contains('/')
        || selection.starts_with('.')
        || Path::new(selection).is_absolute()
    {
        return Err(PromptError::PathTraversal(format!(
            "Prompt selection '{selection}' must be a filename inside the prompt directory"
        )));
    }
    let name = selection.strip_suffix(".ron").unwrap_or(selection);
    if name.is_empty() || name.contains("..") {
        return Err(PromptError::PathTraversal(format!(
            "Prompt selection '{selection}' contains traversal or is invalid"
        )));
    }
    if name
        .chars()
        .any(|character| !character.is_ascii_alphanumeric() && !matches!(character, '-' | '_'))
    {
        return Err(PromptError::InvalidSelection(format!(
            "Prompt name '{name}' contains invalid characters"
        )));
    }
    let path = directory.join(format!("{name}.ron"));
    let canonical = fs::canonicalize(&path).map_err(|error| {
        PromptError::NotFound(format!(
            "Prompt '{}' was not found in {}: {error}",
            name,
            directory.display()
        ))
    })?;
    if canonical.parent().is_none_or(|parent| parent != directory) {
        return Err(PromptError::PathTraversal(format!(
            "Prompt '{}' resolves outside the prompt directory",
            name
        )));
    }
    Ok((name.to_owned(), canonical))
}

impl PromptManager {
    pub fn select_prompt_sync(
        &self,
        selection: &str,
        source: PromptChangeSource,
    ) -> Result<PromptSwitchOutcome, PromptError> {
        let (name, path) = self.resolve_selection(selection)?;
        let template = PromptTemplate::load(&path)?;
        let rendered = template.render(&PromptRenderContext::from_current_environment())?;
        let mut active = self.active.write().map_err(|error| {
            PromptError::Render(format!("Prompt manager lock is poisoned: {error}"))
        })?;
        *active = ActivePromptState {
            name: name.clone(),
            template,
        };
        info!(
            prompt.name = %name,
            prompt.path = %path.display(),
            prompt.source = %source,
            prompt.outcome = "switched",
            "Active system prompt switched"
        );
        Ok(PromptSwitchOutcome {
            name,
            path,
            rendered_prompt: rendered,
        })
    }
    /// Loads the configured default prompt from a prompt directory.
    ///
    /// # Arguments
    /// * `directory` - Directory containing named RON prompt slots.
    /// * `default_prompt` - Filename stem or `.ron` filename selected by config.
    ///
    /// # Errors
    /// Returns [`PromptError`] when the directory or selected prompt is invalid,
    /// unreadable, or has metadata that does not match its filename.
    #[instrument(
        name = "prompt.manager.load",
        skip(directory),
        fields(prompt.default = %default_prompt)
    )]
    pub fn new(directory: impl AsRef<Path>, default_prompt: &str) -> Result<Self, PromptError> {
        let directory = directory.as_ref();
        let directory = fs::canonicalize(directory).map_err(|error| {
            PromptError::Io(format!(
                "Failed to resolve prompt directory {}: {error}",
                directory.display()
            ))
        })?;
        if !directory.is_dir() {
            return Err(PromptError::NotFound(format!(
                "Prompt directory {} is not a directory",
                directory.display()
            )));
        }
        let (name, path) = resolve_prompt_selection(&directory, default_prompt)?;
        let template = PromptTemplate::load(&path)?;
        Ok(Self {
            directory: Arc::new(directory),
            active: Arc::new(RwLock::new(ActivePromptState { name, template })),
        })
    }

    /// Creates an in-memory [`PromptManager`] from an inline system prompt string without
    /// reading any files from disk.
    ///
    /// # Arguments
    /// * `name` - Logical identifier for the inline prompt.
    /// * `system_prompt` - Full system prompt text to render for the agent.
    #[instrument(name = "prompt.manager.inline", skip(name, system_prompt))]
    pub fn from_inline(name: impl Into<String>, system_prompt: impl Into<String>) -> Self {
        let name = name.into();
        let template = PromptTemplate {
            metadata: PromptMetadata {
                name: name.clone(),
                description: "Inline embedded prompt".to_owned(),
                version: None,
                tags: Vec::new(),
            },
            identity: system_prompt.into(),
            instructions: String::new(),
            tool_guidelines: String::new(),
            safety_and_constraints: String::new(),
            custom_sections: BTreeMap::new(),
            variables: BTreeMap::new(),
        };
        Self {
            directory: Arc::new(PathBuf::new()),
            active: Arc::new(RwLock::new(ActivePromptState { name, template })),
        }
    }

    #[instrument(
        name = "prompt.selection.resolve",
        skip(self),
        fields(prompt.selection = %selection)
    )]
    pub fn resolve_selection(&self, selection: &str) -> Result<(String, PathBuf), PromptError> {
        resolve_prompt_selection(self.directory.as_path(), selection)
    }

    pub fn list_available(&self) -> Result<Vec<String>, PromptError> {
        let entries = fs::read_dir(self.directory.as_ref()).map_err(|error| {
            PromptError::Io(format!("Failed to list prompt directory: {error}"))
        })?;
        let mut names = Vec::new();
        for entry in entries {
            let entry = entry.map_err(|error| {
                PromptError::Io(format!("Failed to inspect prompt directory: {error}"))
            })?;
            let path = entry.path();
            if path.extension().is_some_and(|extension| extension == "ron")
                && let Some(name) = path.file_stem().and_then(|stem| stem.to_str())
            {
                names.push(name.to_owned());
            }
        }
        names.sort();
        info!(
            prompt.count = names.len(),
            "Available prompt templates listed"
        );
        Ok(names)
    }

    #[instrument(
        name = "prompt.switch",
        fields(prompt.selection = selection, prompt.source = %source)
    )]
    pub async fn select_prompt(
        &self,
        selection: &str,
        source: PromptChangeSource,
    ) -> Result<PromptSwitchOutcome, PromptError> {
        let (name, path) = self.resolve_selection(selection)?;
        let template = PromptTemplate::load(&path)?;
        let rendered = template.render(&PromptRenderContext::from_current_environment())?;
        let mut active = self.active.write().map_err(|error| {
            PromptError::Render(format!("Prompt manager lock is poisoned: {error}"))
        })?;
        *active = ActivePromptState {
            name: name.clone(),
            template,
        };
        info!(
            prompt.name = %name,
            prompt.path = %path.display(),
            prompt.source = %source,
            prompt.outcome = "switched",
            "Active system prompt switched"
        );
        Ok(PromptSwitchOutcome {
            name,
            path,
            rendered_prompt: rendered,
        })
    }

    pub fn active_name(&self) -> Result<String, PromptError> {
        self.active
            .read()
            .map(|active| active.name.clone())
            .map_err(|error| {
                PromptError::Render(format!("Prompt manager lock is poisoned: {error}"))
            })
    }

    pub fn render_active(&self) -> Result<String, PromptError> {
        let active = self.active.read().map_err(|error| {
            PromptError::Render(format!("Prompt manager lock is poisoned: {error}"))
        })?;
        active
            .template
            .render(&PromptRenderContext::from_current_environment())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
    use tracing_subscriber::prelude::*;

    fn project_prompt_dir() -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .join("config/prompts")
    }

    #[test]
    fn loads_configured_coding_prompt_and_switches_to_concise() {
        crate::test_telemetry::run_test_case(
            "prompt::tests::loads_configured_coding_prompt_and_switches_to_concise",
            || {
                let prompt_dir = project_prompt_dir();
                let config =
                    PromptConfig::load(prompt_dir.parent().unwrap().join("prompts.ron")).unwrap();
                assert_eq!(config.default_prompt, "coding");
                assert!(!prompt_dir.join("default.ron").exists());
                let manager = PromptManager::new(prompt_dir, &config.default_prompt).unwrap();
                assert_eq!(manager.active_name().unwrap(), "coding");
                let initial = manager.render_active().unwrap();
                assert!(initial.contains("## Identity"));
                assert!(initial.contains("helpful local coding assistant"));

                let switched = manager
                    .select_prompt_sync("concise.ron", PromptChangeSource::ProgrammaticApi)
                    .unwrap();
                assert_eq!(switched.name, "concise");
                assert!(
                    switched
                        .rendered_prompt
                        .contains("concise local coding assistant")
                );
                assert_eq!(manager.active_name().unwrap(), "concise");
            },
        );
    }

    #[test]
    fn loads_snarky_joker_prompt() {
        crate::test_telemetry::run_test_case("prompt::tests::loads_snarky_joker_prompt", || {
            let path = project_prompt_dir().join("snarky_joker.ron");
            let template = PromptTemplate::load(path).unwrap();
            let rendered = template
                .render(&PromptRenderContext::from_current_environment())
                .unwrap();
            assert!(rendered.contains("The Glitch"));
            assert!(rendered.contains("Catchphrases"));
        });
    }

    #[test]
    fn rejects_prompt_path_traversal() {
        crate::test_telemetry::run_test_case(
            "prompt::tests::rejects_prompt_path_traversal",
            || {
                let manager = PromptManager::new(project_prompt_dir(), "coding").unwrap();
                for selection in ["../coding", "/etc/passwd", r"..\coding", "coding/other"] {
                    assert!(matches!(
                        manager.resolve_selection(selection),
                        Err(PromptError::PathTraversal(_))
                    ));
                }
            },
        );
    }

    #[test]
    fn rejects_prompt_metadata_that_does_not_match_its_slot() {
        crate::test_telemetry::run_test_case(
            "prompt::tests::rejects_prompt_metadata_that_does_not_match_its_slot",
            || {
                let directory = std::env::temp_dir().join(format!(
                    "prompt-slot-validation-{}-{}",
                    std::process::id(),
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap()
                        .as_nanos()
                ));
                std::fs::create_dir_all(&directory).unwrap();
                std::fs::copy(
                    project_prompt_dir().join("snarky_joker.ron"),
                    directory.join("coding.ron"),
                )
                .unwrap();

                assert!(matches!(
                    PromptManager::new(&directory, "coding"),
                    Err(PromptError::InvalidSelection(message))
                        if message.contains("does not match filename")
                ));
                std::fs::remove_dir_all(directory).unwrap();
            },
        );
    }

    #[test]
    fn otel_switch_emits_prompt_span_in_memory() {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("otel-prompt-tests")));

        let manager = PromptManager::new(project_prompt_dir(), "coding").unwrap();
        let _subscriber_guard = tracing::subscriber::set_default(subscriber);
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            manager
                .select_prompt("concise", PromptChangeSource::CliFlag)
                .await
                .unwrap();
        });

        provider.force_flush().unwrap();
        let spans = exporter.get_finished_spans().unwrap();
        assert!(
            spans
                .iter()
                .any(|span| span.name.as_ref() == "prompt.switch")
        );
    }
}
