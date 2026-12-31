//! RON configuration and validation for the native `shell_exec` tool.
//!
//! Supports `Bash`, `Nu` (Nushell), and `Posh` (PowerShell / `pwsh`) with
//! non-interactive default argument prefixes and strict load-time validation.

use std::{
    fmt, fs,
    path::{Component, Path, PathBuf},
};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

/// Supported native shell backends for [`crate::tools::ShellExecTool`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ShellKind {
    /// GNU Bash (`bash`).
    Bash,
    /// Nushell (`nu`).
    Nu,
    /// PowerShell (`pwsh`).
    Posh,
}

impl ShellKind {
    /// Returns the canonical lowercase identifier for telemetry and TOON labels.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Bash => "bash",
            Self::Nu => "nu",
            Self::Posh => "posh",
        }
    }

    /// Returns the default executable name for this shell backend.
    #[must_use]
    pub const fn default_binary(self) -> &'static str {
        match self {
            Self::Bash => "bash",
            Self::Nu => "nu",
            Self::Posh => "pwsh",
        }
    }

    /// Returns the default non-interactive argument prefix so user profiles and
    /// dotfiles do not pollute tool output.
    #[must_use]
    pub const fn default_args_prefix(self) -> &'static [&'static str] {
        match self {
            Self::Bash => &["--noprofile", "--norc", "-c"],
            Self::Nu => &["--no-config-file", "-c"],
            Self::Posh => &["-NoLogo", "-NoProfile", "-NonInteractive", "-Command"],
        }
    }

    /// Returns the inline-command flag required immediately before the command
    /// string for this shell backend.
    #[must_use]
    pub const fn inline_command_flag(self) -> &'static str {
        match self {
            Self::Bash | Self::Nu => "-c",
            Self::Posh => "-Command",
        }
    }
}

impl fmt::Display for ShellKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Validated RON configuration for [`crate::tools::ShellExecTool`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShellConfig {
    /// Whether `shell_exec` is enabled for opt-in profiles.
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    /// Selected shell backend (`Bash`, `Nu`, or `Posh`).
    pub kind: ShellKind,
    /// Optional explicit binary path (for example, a Nix store path).
    #[serde(default)]
    pub binary_path: Option<PathBuf>,
    /// Default command timeout in seconds when the caller omits `timeout_secs`.
    pub default_timeout_secs: u64,
    /// Maximum permitted command timeout in seconds; caller values are clamped.
    pub max_timeout_secs: u64,
    /// Maximum combined output budget in bytes for the bounded TOON response.
    pub max_output_bytes: usize,
    /// Optional custom argument prefix overriding the shell's default non-interactive flags.
    #[serde(default)]
    pub args_prefix: Option<Vec<String>>,
}

const fn default_enabled() -> bool {
    true
}

impl Default for ShellConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            kind: ShellKind::Bash,
            binary_path: None,
            default_timeout_secs: 30,
            max_timeout_secs: 300,
            max_output_bytes: 32_768,
            args_prefix: None,
        }
    }
}

impl ShellConfig {
    /// Parses and validates a [`ShellConfig`] from a RON string.
    ///
    /// # Errors
    /// Returns an error if RON deserialization fails or [`ShellConfig::validate`] rejects any field.
    pub fn from_ron_str(raw: &str) -> Result<Self> {
        let config: Self = ron::from_str(raw).context("Failed to parse shell RON configuration")?;
        config.validate()?;
        Ok(config)
    }

    /// Loads and validates a [`ShellConfig`] from `path`.
    ///
    /// # Errors
    /// Returns an error if reading `path`, parsing RON, or validation fails.
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let raw = fs::read_to_string(path)
            .with_context(|| format!("Failed to read shell config {}", path.display()))?;
        Self::from_ron_str(&raw).with_context(|| format!("Invalid shell config {}", path.display()))
    }

    /// Loads and validates a [`ShellConfig`] from `path`, or returns [`ShellConfig::default`]
    /// when `path` does not exist.
    ///
    /// # Errors
    /// Returns an error if `path` exists but cannot be read, parsed, or validated.
    pub fn load_or_default(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        if !path.exists() {
            let defaults = Self::default();
            defaults.validate()?;
            return Ok(defaults);
        }
        Self::load(path)
    }

    /// Validates timeout bounds, output byte limits, `binary_path`, and `args_prefix`.
    ///
    /// # Errors
    /// Returns an error if:
    /// - `default_timeout_secs` or `max_timeout_secs` is zero,
    /// - `default_timeout_secs > max_timeout_secs`,
    /// - `max_output_bytes` is zero,
    /// - `binary_path` is empty, contains NUL bytes, or contains a `..` component, or
    /// - `args_prefix` contains NUL bytes.
    pub fn validate(&self) -> Result<()> {
        if self.default_timeout_secs == 0 {
            bail!("ShellConfig default_timeout_secs must be greater than zero");
        }
        if self.max_timeout_secs == 0 {
            bail!("ShellConfig max_timeout_secs must be greater than zero");
        }
        if self.default_timeout_secs > self.max_timeout_secs {
            bail!(
                "ShellConfig default_timeout_secs ({}) must not exceed max_timeout_secs ({})",
                self.default_timeout_secs,
                self.max_timeout_secs
            );
        }
        if self.max_output_bytes == 0 {
            bail!("ShellConfig max_output_bytes must be greater than zero");
        }
        if let Some(binary_path) = &self.binary_path {
            let raw = binary_path.to_string_lossy();
            if binary_path.as_os_str().is_empty() || raw.trim().is_empty() {
                bail!("ShellConfig binary_path must not be empty");
            }
            if raw.contains('\0') {
                bail!("ShellConfig binary_path must not contain NUL bytes");
            }
            if binary_path
                .components()
                .any(|component| matches!(component, Component::ParentDir))
            {
                bail!(
                    "ShellConfig binary_path '{}' must not contain '..' parent-directory components",
                    binary_path.display()
                );
            }
        }
        if let Some(prefix) = &self.args_prefix {
            for arg in prefix {
                if arg.contains('\0') {
                    bail!("ShellConfig args_prefix must not contain NUL bytes");
                }
            }
        }
        Ok(())
    }

    /// Returns the resolved executable path for spawning the configured shell.
    #[must_use]
    pub fn resolved_binary(&self) -> &Path {
        self.binary_path
            .as_deref()
            .unwrap_or_else(|| Path::new(self.kind.default_binary()))
    }

    /// Builds the full argument vector for executing `command`.
    ///
    /// When a custom `args_prefix` omits the shell's inline-command flag (`-c` for
    /// `Bash`/`Nu`, `-Command` for `Posh`), this method inserts it before `command`.
    #[must_use]
    pub fn build_args(&self, command: &str) -> Vec<String> {
        let mut args = match &self.args_prefix {
            Some(prefix) => {
                let mut custom = prefix.clone();
                let flag = self.kind.inline_command_flag();
                if !custom.iter().any(|arg| arg == flag) {
                    custom.push(flag.to_owned());
                }
                custom
            }
            None => self
                .kind
                .default_args_prefix()
                .iter()
                .map(|arg| (*arg).to_owned())
                .collect(),
        };
        args.push(command.to_owned());
        args
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::{ShellConfig, ShellKind};

    #[test]
    fn parses_repository_shell_ron_and_shell_kind_defaults() {
        let repo_root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .expect("workspace parent");
        let config = ShellConfig::load(repo_root.join("config/shell.ron"))
            .expect("repository config/shell.ron should parse and validate");
        assert!(config.enabled);
        assert_eq!(config.kind, ShellKind::Bash);
        assert_eq!(config.default_timeout_secs, 30);
        assert_eq!(config.max_timeout_secs, 300);
        assert_eq!(config.max_output_bytes, 32_768);

        assert_eq!(ShellKind::Bash.default_binary(), "bash");
        assert_eq!(
            ShellKind::Bash.default_args_prefix(),
            &["--noprofile", "--norc", "-c"]
        );
        assert_eq!(ShellKind::Nu.default_binary(), "nu");
        assert_eq!(
            ShellKind::Nu.default_args_prefix(),
            &["--no-config-file", "-c"]
        );
        assert_eq!(ShellKind::Posh.default_binary(), "pwsh");
        assert_eq!(
            ShellKind::Posh.default_args_prefix(),
            &["-NoLogo", "-NoProfile", "-NonInteractive", "-Command"]
        );
    }

    #[test]
    fn parses_nu_and_posh_ron_variants_with_nix_store_binary_path() {
        let nu = ShellConfig::from_ron_str(
            r#"
            ShellConfig(
                enabled: true,
                kind: Nu,
                binary_path: Some("/nix/store/00000000000000000000000000000000-nushell/bin/nu"),
                default_timeout_secs: 15,
                max_timeout_secs: 120,
                max_output_bytes: 16384,
                args_prefix: None,
            )
            "#,
        )
        .expect("Nu config should validate");
        assert_eq!(nu.kind, ShellKind::Nu);
        assert_eq!(
            nu.resolved_binary(),
            Path::new("/nix/store/00000000000000000000000000000000-nushell/bin/nu")
        );
        assert_eq!(
            nu.build_args("version"),
            vec!["--no-config-file", "-c", "version"]
        );

        let posh = ShellConfig::from_ron_str(
            r#"
            ShellConfig(
                enabled: true,
                kind: Posh,
                binary_path: None,
                default_timeout_secs: 20,
                max_timeout_secs: 60,
                max_output_bytes: 8192,
                args_prefix: Some(["-NoLogo", "-NoProfile"]),
            )
            "#,
        )
        .expect("Posh config should validate");
        assert_eq!(posh.kind, ShellKind::Posh);
        assert_eq!(posh.resolved_binary(), Path::new("pwsh"));
        assert_eq!(
            posh.build_args("Get-Date"),
            vec!["-NoLogo", "-NoProfile", "-Command", "Get-Date"]
        );
    }

    #[test]
    fn inserts_inline_command_flag_only_when_omitted_in_custom_prefix() {
        let bash_omitted = ShellConfig {
            kind: ShellKind::Bash,
            args_prefix: Some(vec!["--norc".to_owned()]),
            ..ShellConfig::default()
        };
        assert_eq!(
            bash_omitted.build_args("echo hi"),
            vec!["--norc", "-c", "echo hi"]
        );

        let bash_present = ShellConfig {
            kind: ShellKind::Bash,
            args_prefix: Some(vec!["--norc".to_owned(), "-c".to_owned()]),
            ..ShellConfig::default()
        };
        assert_eq!(
            bash_present.build_args("echo hi"),
            vec!["--norc", "-c", "echo hi"]
        );

        let nu_omitted = ShellConfig {
            kind: ShellKind::Nu,
            args_prefix: Some(vec!["--no-config-file".to_owned()]),
            ..ShellConfig::default()
        };
        assert_eq!(
            nu_omitted.build_args("1 + 1"),
            vec!["--no-config-file", "-c", "1 + 1"]
        );

        let posh_present = ShellConfig {
            kind: ShellKind::Posh,
            args_prefix: Some(vec!["-NoLogo".to_owned(), "-Command".to_owned()]),
            ..ShellConfig::default()
        };
        assert_eq!(
            posh_present.build_args("1 + 1"),
            vec!["-NoLogo", "-Command", "1 + 1"]
        );
    }

    #[test]
    fn rejects_invalid_timeouts_output_budget_and_binary_paths() {
        let zero_default = ShellConfig {
            default_timeout_secs: 0,
            ..ShellConfig::default()
        };
        assert!(zero_default.validate().is_err());

        let zero_max = ShellConfig {
            max_timeout_secs: 0,
            ..ShellConfig::default()
        };
        assert!(zero_max.validate().is_err());

        let inverted_timeouts = ShellConfig {
            default_timeout_secs: 60,
            max_timeout_secs: 30,
            ..ShellConfig::default()
        };
        assert!(inverted_timeouts.validate().is_err());

        let zero_output = ShellConfig {
            max_output_bytes: 0,
            ..ShellConfig::default()
        };
        assert!(zero_output.validate().is_err());

        let empty_binary = ShellConfig {
            binary_path: Some("   ".into()),
            ..ShellConfig::default()
        };
        assert!(empty_binary.validate().is_err());

        let traversal_binary = ShellConfig {
            binary_path: Some("/usr/local/../bin/bash".into()),
            ..ShellConfig::default()
        };
        assert!(traversal_binary.validate().is_err());
    }
}
