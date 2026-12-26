use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Component, Path, PathBuf},
};

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
pub enum McpRisk {
    Read,
    Write,
    High,
}

impl Default for McpRisk {
    fn default() -> Self {
        Self::High
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct McpManifest {
    #[serde(default = "default_plugin")]
    pub plugin: String,
    #[serde(default)]
    pub allow_unpinned_runners: bool,
    #[serde(default)]
    pub approved_servers: BTreeSet<String>,
    #[serde(default)]
    pub allowed_http_hosts: BTreeSet<String>,
    #[serde(default)]
    pub servers: Vec<McpServerConfig>,
}

impl Default for McpManifest {
    fn default() -> Self {
        Self {
            plugin: default_plugin(),
            allow_unpinned_runners: false,
            approved_servers: BTreeSet::new(),
            allowed_http_hosts: BTreeSet::new(),
            servers: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct McpServerConfig {
    pub name: String,
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default = "default_connect_timeout")]
    pub connect_timeout_secs: u64,
    #[serde(default = "default_call_timeout")]
    pub call_timeout_secs: u64,
    #[serde(default = "default_max_concurrency")]
    pub max_concurrency: usize,
    #[serde(default = "default_max_failures")]
    pub max_failures: u32,
    #[serde(default = "default_quarantine_backoff")]
    pub quarantine_backoff_secs: u64,
    #[serde(default)]
    pub risk_default: McpRisk,
}

impl McpManifest {
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let content = fs::read_to_string(path)
            .with_context(|| format!("Failed to read MCP manifest {}", path.display()))?;
        Self::parse_ron(&content, path.parent().unwrap_or_else(|| Path::new(".")))
            .with_context(|| format!("Failed to parse RON MCP manifest {}", path.display()))
    }

    /// Parses and validates an MCP RON manifest string within byte and NUL-byte bounds.
    pub fn parse_ron(content: &str, base_dir: &Path) -> Result<Self> {
        let manifest: Self = crate::types::parse_ron_bounded(
            content,
            crate::types::MAX_RON_MANIFEST_BYTES,
            "MCP manifest",
        )?;
        manifest.validate(base_dir)?;
        Ok(manifest)
    }

    pub fn validate(&self, base_dir: &Path) -> Result<()> {
        ensure!(
            !self.plugin.trim().is_empty(),
            "MCP plugin name must not be empty"
        );
        validate_component(&self.plugin, "plugin")?;
        let mut names = BTreeSet::new();
        for server in &self.servers {
            ensure!(
                names.insert(server.name.as_str()),
                "Duplicate MCP server name '{}'",
                server.name
            );
            validate_component(&server.name, "server")?;
            ensure!(
                !server.command.trim().is_empty(),
                "MCP server '{}' command must not be empty",
                server.name
            );
            validate_command_path(&server.command, base_dir)?;
            validate_environment(&server.env, &server.name)?;
            ensure!(
                server.connect_timeout_secs > 0
                    && server.call_timeout_secs > 0
                    && server.max_concurrency > 0
                    && server.max_failures > 0
                    && server.quarantine_backoff_secs > 0,
                "MCP server '{}' timeouts, concurrency, failures, and backoff must be greater than zero",
                server.name
            );
            if !self.allow_unpinned_runners && is_unpinned_runner(&server.command) {
                bail!(
                    "MCP server '{}' uses an unpinned package runner; set allow_unpinned_runners explicitly to enable it",
                    server.name
                );
            }
        }
        for server in &self.approved_servers {
            validate_component(server, "approved server")?;
        }
        for host in &self.allowed_http_hosts {
            ensure!(
                !host.trim().is_empty()
                    && !host.contains('/')
                    && !host.contains('@')
                    && !host.contains(':'),
                "Invalid MCP HTTP allowlisted host '{host}'"
            );
        }
        Ok(())
    }

    pub(crate) fn server_is_approved(&self, server: &str) -> bool {
        self.approved_servers.contains(server)
    }
}

fn validate_component(value: &str, label: &str) -> Result<()> {
    ensure!(
        !value.trim().is_empty(),
        "MCP {label} name must not be empty"
    );
    ensure!(
        value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-')),
        "MCP {label} name '{value}' contains unsupported characters"
    );
    ensure!(
        value.len() <= super::router::MAX_MCP_COMPONENT_BYTES,
        "MCP {label} name '{value}' exceeds maximum length of {} bytes",
        super::router::MAX_MCP_COMPONENT_BYTES
    );
    ensure!(
        !value.contains("__"),
        "MCP {label} name '{value}' must not contain the '__' tool-name delimiter"
    );
    Ok(())
}

fn validate_command_path(command: &str, base_dir: &Path) -> Result<()> {
    let path = PathBuf::from(command);
    if path
        .components()
        .any(|component| component == Component::ParentDir)
    {
        bail!("MCP command '{command}' must not contain '..' path components");
    }
    if path.components().count() > 1 && !path.is_absolute() {
        let base = base_dir.canonicalize().with_context(|| {
            format!(
                "Failed to canonicalize MCP manifest directory {}",
                base_dir.display()
            )
        })?;
        let resolved = base.join(&path);
        if resolved.exists() {
            let canonical = resolved.canonicalize().with_context(|| {
                format!(
                    "Failed to canonicalize MCP command path {}",
                    resolved.display()
                )
            })?;
            ensure!(
                canonical.starts_with(&base),
                "MCP command '{command}' resolves outside the manifest directory"
            );
        }
    }
    Ok(())
}

fn validate_environment(env: &BTreeMap<String, String>, server: &str) -> Result<()> {
    for key in env.keys() {
        let normalized = key.to_ascii_uppercase();
        ensure!(
            !matches!(
                normalized.as_str(),
                "PATH" | "LD_PRELOAD" | "LD_LIBRARY_PATH" | "DYLD_INSERT_LIBRARIES"
            ) && !["SECRET", "TOKEN", "PASSWORD", "API_KEY", "PRIVATE_KEY"]
                .iter()
                .any(|fragment| normalized.contains(fragment)),
            "MCP server '{server}' environment override '{key}' is not allowed"
        );
    }
    Ok(())
}

fn is_unpinned_runner(command: &str) -> bool {
    let runner = Path::new(command)
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or(command)
        .trim_end_matches(".cmd")
        .trim_end_matches(".exe")
        .to_ascii_lowercase();
    matches!(
        runner.as_str(),
        "npx" | "pnpx" | "bunx" | "uvx" | "pipx" | "yarn"
    )
}

fn default_plugin() -> String {
    "local".to_owned()
}

fn default_enabled() -> bool {
    true
}

fn default_connect_timeout() -> u64 {
    10
}

fn default_call_timeout() -> u64 {
    30
}

fn default_max_concurrency() -> usize {
    4
}

fn default_max_failures() -> u32 {
    3
}

fn default_quarantine_backoff() -> u64 {
    5
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, path::Path};

    use super::{McpManifest, McpRisk, McpServerConfig};

    fn server(command: &str) -> McpServerConfig {
        McpServerConfig {
            name: "files".to_owned(),
            enabled: true,
            command: command.to_owned(),
            args: Vec::new(),
            env: BTreeMap::new(),
            connect_timeout_secs: 1,
            call_timeout_secs: 1,
            max_concurrency: 1,
            max_failures: 1,
            quarantine_backoff_secs: 1,
            risk_default: McpRisk::High,
        }
    }

    fn manifest(server: McpServerConfig) -> McpManifest {
        McpManifest {
            servers: vec![server],
            ..McpManifest::default()
        }
    }

    #[test]
    fn manifest_rejects_empty_command() {
        assert!(manifest(server(" ")).validate(Path::new(".")).is_err());
    }

    #[test]
    fn manifest_rejects_parent_path_escape() {
        assert!(
            manifest(server("../outside"))
                .validate(Path::new("."))
                .is_err()
        );
    }

    #[test]
    fn manifest_rejects_secret_and_path_environment_overrides() {
        for key in [
            "PATH",
            "path",
            "LD_PRELOAD",
            "LD_LIBRARY_PATH",
            "DYLD_INSERT_LIBRARIES",
            "SERVICE_TOKEN",
            "API_KEY",
            "PRIVATE_KEY",
        ] {
            let mut server = server("safe-mcp");
            server.env.insert(key.to_owned(), "unsafe".to_owned());
            assert!(manifest(server).validate(Path::new(".")).is_err(), "{key}");
        }
    }

    #[test]
    fn manifest_rejects_unpinned_npx_by_default() {
        let mut server = server("npx");
        server.args = vec!["-y".to_owned(), "unverified-package".to_owned()];
        assert!(
            manifest(server)
                .validate(Path::new("."))
                .unwrap_err()
                .to_string()
                .contains("allow_unpinned_runners")
        );
    }

    #[test]
    fn manifest_allows_unpinned_runners_only_after_opt_in() {
        let mut npx = server("npx");
        npx.args = vec!["-y".to_owned(), "unverified-package".to_owned()];
        let mut manifest = manifest(npx);
        manifest.allow_unpinned_runners = true;
        assert!(manifest.validate(Path::new(".")).is_ok());
    }

    #[test]
    fn manifest_rejects_duplicate_server_names_and_delimiter_components() {
        let mut first = server("first-mcp");
        let mut duplicate = server("second-mcp");
        duplicate.name = first.name.clone();
        let duplicate_names = McpManifest {
            servers: vec![first.clone(), duplicate],
            ..McpManifest::default()
        };
        assert!(
            duplicate_names
                .validate(Path::new("."))
                .unwrap_err()
                .to_string()
                .contains("Duplicate MCP server name")
        );

        first.name = "files__admin".to_owned();
        assert!(manifest(first).validate(Path::new(".")).is_err());
        let delimiter_plugin = McpManifest {
            plugin: "local__admin".to_owned(),
            ..McpManifest::default()
        };
        assert!(delimiter_plugin.validate(Path::new(".")).is_err());
    }
}
