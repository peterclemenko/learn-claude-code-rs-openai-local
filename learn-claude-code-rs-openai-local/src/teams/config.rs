use std::{collections::BTreeMap, fs, path::Path};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TransportBackend {
    #[default]
    Naive,
    Mqtt,
    Nats,
    A2a,
}

impl Serialize for TransportBackend {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for TransportBackend {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        Self::parse(&value).map_err(serde::de::Error::custom)
    }
}

impl TransportBackend {
    pub fn parse(value: &str) -> Result<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "naive" => Ok(Self::Naive),
            "mqtt" => Ok(Self::Mqtt),
            "nats" => Ok(Self::Nats),
            "a2a" => Ok(Self::A2a),
            other => bail!("Unknown team transport backend '{other}'"),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Naive => "naive",
            Self::Mqtt => "mqtt",
            Self::Nats => "nats",
            Self::A2a => "a2a",
        }
    }
}

impl From<TransportBackend> for String {
    fn from(value: TransportBackend) -> Self {
        value.as_str().to_owned()
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct MqttTopics {
    #[serde(default = "default_mqtt_publish_topic")]
    pub publish: String,
    #[serde(default = "default_mqtt_subscribe_topic")]
    pub subscribe: String,
}

impl Default for MqttTopics {
    fn default() -> Self {
        Self {
            publish: default_mqtt_publish_topic(),
            subscribe: default_mqtt_subscribe_topic(),
        }
    }
}

fn default_mqtt_publish_topic() -> String {
    "teams/events".to_owned()
}
fn default_mqtt_subscribe_topic() -> String {
    "teams/#".to_owned()
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq, Default)]
#[serde(deny_unknown_fields)]
pub struct MqttTlsConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub ca_cert: Option<String>,
    #[serde(default)]
    pub client_cert: Option<String>,
    #[serde(default)]
    pub client_key: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct MqttConfig {
    #[serde(default = "default_mqtt_broker")]
    pub broker_url: String,
    #[serde(default)]
    pub topics: MqttTopics,
    #[serde(default)]
    pub qos: u8,
    #[serde(default)]
    pub tls: MqttTlsConfig,
}

impl Default for MqttConfig {
    fn default() -> Self {
        Self {
            broker_url: default_mqtt_broker(),
            topics: MqttTopics::default(),
            qos: 0,
            tls: MqttTlsConfig::default(),
        }
    }
}

fn default_mqtt_broker() -> String {
    "mqtt://127.0.0.1:1883".to_owned()
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct NatsJetStreamConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_nats_stream")]
    pub stream: String,
    #[serde(default = "default_nats_consumer")]
    pub consumer: String,
}

impl Default for NatsJetStreamConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            stream: default_nats_stream(),
            consumer: default_nats_consumer(),
        }
    }
}

fn default_nats_stream() -> String {
    "teams".to_owned()
}
fn default_nats_consumer() -> String {
    "agents".to_owned()
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct NatsConfig {
    #[serde(default = "default_nats_servers")]
    pub servers: Vec<String>,
    #[serde(default = "default_nats_subject")]
    pub subject_prefix: String,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    #[serde(default)]
    pub jetstream: NatsJetStreamConfig,
}

impl Default for NatsConfig {
    fn default() -> Self {
        Self {
            servers: default_nats_servers(),
            subject_prefix: default_nats_subject(),
            headers: BTreeMap::new(),
            jetstream: NatsJetStreamConfig::default(),
        }
    }
}

fn default_nats_servers() -> Vec<String> {
    vec!["nats://127.0.0.1:4222".to_owned()]
}
fn default_nats_subject() -> String {
    "teams".to_owned()
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct A2aPeer {
    pub name: String,
    pub url: String,
    #[serde(default)]
    pub role: String,
    #[serde(default)]
    pub discovery_url: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct A2aConfig {
    #[serde(default)]
    pub peers: Vec<A2aPeer>,
    #[serde(default = "default_true")]
    pub discovery: bool,
    #[serde(default = "default_a2a_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default)]
    pub role_mappings: BTreeMap<String, String>,
}

impl Default for A2aConfig {
    fn default() -> Self {
        Self {
            peers: Vec::new(),
            discovery: true,
            timeout_ms: default_a2a_timeout_ms(),
            role_mappings: BTreeMap::new(),
        }
    }
}

fn default_true() -> bool {
    true
}
fn default_a2a_timeout_ms() -> u64 {
    5000
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AutonomousConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_idle_poll_interval_ms")]
    pub idle_poll_interval_ms: u64,
    #[serde(default = "default_idle_timeout_secs")]
    pub idle_timeout_secs: u64,
    #[serde(default = "default_true")]
    pub auto_claim_enabled: bool,
    #[serde(default = "default_max_workers")]
    pub max_workers: usize,
    #[serde(default = "default_shutdown_grace_secs")]
    pub shutdown_grace_secs: u64,
    #[serde(default = "default_min_wake_backoff_ms")]
    pub min_wake_backoff_ms: u64,
    #[serde(default = "default_task_lease_secs")]
    pub task_lease_secs: u64,
    #[serde(default = "default_max_task_attempts")]
    pub max_task_attempts: u32,
    #[serde(default = "default_max_wakes")]
    pub max_wakes: u32,
    #[serde(default = "default_max_consecutive_errors")]
    pub max_consecutive_errors: u32,
}

impl Default for AutonomousConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            idle_poll_interval_ms: default_idle_poll_interval_ms(),
            idle_timeout_secs: default_idle_timeout_secs(),
            auto_claim_enabled: true,
            max_workers: default_max_workers(),
            shutdown_grace_secs: default_shutdown_grace_secs(),
            min_wake_backoff_ms: default_min_wake_backoff_ms(),
            task_lease_secs: default_task_lease_secs(),
            max_task_attempts: default_max_task_attempts(),
            max_wakes: default_max_wakes(),
            max_consecutive_errors: default_max_consecutive_errors(),
        }
    }
}

fn default_idle_poll_interval_ms() -> u64 {
    500
}
fn default_idle_timeout_secs() -> u64 {
    300
}
fn default_max_workers() -> usize {
    8
}
fn default_shutdown_grace_secs() -> u64 {
    10
}
fn default_min_wake_backoff_ms() -> u64 {
    250
}
fn default_task_lease_secs() -> u64 {
    300
}
fn default_max_task_attempts() -> u32 {
    3
}
fn default_max_wakes() -> u32 {
    100
}
fn default_max_consecutive_errors() -> u32 {
    5
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TeamSystemConfig {
    #[serde(default)]
    pub backend: TransportBackend,
    #[serde(default)]
    pub team_id: String,
    #[serde(default = "default_team_role")]
    pub role: String,
    #[serde(default = "default_max_queue")]
    pub max_queue_depth: usize,
    #[serde(default = "default_turn_limit")]
    pub turn_inbox_limit: usize,
    #[serde(default)]
    pub mqtt: MqttConfig,
    #[serde(default)]
    pub nats: NatsConfig,
    #[serde(default)]
    pub a2a: A2aConfig,
    #[serde(default)]
    pub autonomous: AutonomousConfig,
}

impl Default for TeamSystemConfig {
    fn default() -> Self {
        Self {
            backend: TransportBackend::Naive,
            team_id: "default-team".to_owned(),
            role: default_team_role(),
            max_queue_depth: default_max_queue(),
            turn_inbox_limit: default_turn_limit(),
            mqtt: MqttConfig::default(),
            nats: NatsConfig::default(),
            a2a: A2aConfig::default(),
            autonomous: AutonomousConfig::default(),
        }
    }
}

fn default_team_role() -> String {
    "leader".to_owned()
}
fn default_max_queue() -> usize {
    128
}
fn default_turn_limit() -> usize {
    16
}

impl TeamSystemConfig {
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let text = fs::read_to_string(path)
            .with_context(|| format!("Failed to read team config {}", path.display()))?;
        let config: Self = ron::from_str(&text)
            .with_context(|| format!("Failed to parse RON team config {}", path.display()))?;
        config.validate()?;
        Ok(config)
    }

    pub fn load_or_default(path: impl AsRef<Path>) -> Result<Self> {
        if path.as_ref().exists() {
            Self::load(path)
        } else {
            let config = Self::default();
            config.validate()?;
            Ok(config)
        }
    }

    pub fn validate(&self) -> Result<()> {
        if !self.team_id.trim().is_empty() && self.team_id.len() > 128 {
            bail!("team_id must be at most 128 characters");
        }
        if self.role.trim().is_empty() {
            bail!("team role must not be empty");
        }
        if self.max_queue_depth == 0 || self.max_queue_depth > 10_000 {
            bail!("max_queue_depth must be between 1 and 10000");
        }
        if self.turn_inbox_limit == 0 || self.turn_inbox_limit > self.max_queue_depth {
            bail!("turn_inbox_limit must be between 1 and max_queue_depth");
        }
        if self.mqtt.qos > 2 {
            bail!("mqtt qos must be 0, 1, or 2");
        }
        if self.mqtt.topics.publish.trim().is_empty()
            || self.mqtt.topics.subscribe.trim().is_empty()
        {
            bail!("mqtt publish and subscribe topics must not be empty");
        }
        validate_url("mqtt broker", &self.mqtt.broker_url, &["mqtt", "mqtts"])?;
        if self.mqtt.tls.client_cert.is_some() != self.mqtt.tls.client_key.is_some() {
            bail!("mqtt TLS client_cert and client_key must be set together");
        }
        if self.mqtt.tls.ca_cert.is_some()
            || self.mqtt.tls.client_cert.is_some()
            || self.mqtt.tls.client_key.is_some()
        {
            bail!("Custom MQTT certificates are not supported by the team transport");
        }
        if self.nats.servers.is_empty() {
            bail!("nats servers must not be empty");
        }
        for server in &self.nats.servers {
            validate_url("nats server", server, &["nats", "tls"])?;
        }
        if self.nats.subject_prefix.trim().is_empty() {
            bail!("nats subject_prefix must not be empty");
        }
        if self.a2a.timeout_ms == 0 || self.a2a.timeout_ms > 300_000 {
            bail!("a2a timeout_ms must be between 1 and 300000");
        }
        for peer in &self.a2a.peers {
            validate_a2a_peer(peer)?;
        }
        if self.autonomous.idle_poll_interval_ms == 0
            || self.autonomous.idle_poll_interval_ms > 60_000
        {
            bail!("idle_poll_interval_ms must be between 1 and 60000");
        }
        if self.autonomous.idle_timeout_secs == 0 || self.autonomous.idle_timeout_secs > 86_400 {
            bail!("idle_timeout_secs must be between 1 and 86400");
        }
        if self.autonomous.max_workers == 0 || self.autonomous.max_workers > 256 {
            bail!("max_workers must be between 1 and 256");
        }
        if self.autonomous.shutdown_grace_secs > 300 {
            bail!("shutdown_grace_secs must be at most 300");
        }
        if self.autonomous.min_wake_backoff_ms > 60_000 {
            bail!("min_wake_backoff_ms must be at most 60000");
        }
        if self.autonomous.task_lease_secs == 0 || self.autonomous.task_lease_secs > 86_400 {
            bail!("task_lease_secs must be between 1 and 86400");
        }
        if self.autonomous.max_task_attempts == 0 || self.autonomous.max_task_attempts > 100 {
            bail!("max_task_attempts must be between 1 and 100");
        }
        if self.autonomous.max_wakes == 0 || self.autonomous.max_wakes > 10_000 {
            bail!("max_wakes must be between 1 and 10000");
        }
        if self.autonomous.max_consecutive_errors == 0
            || self.autonomous.max_consecutive_errors > 10_000
        {
            bail!("max_consecutive_errors must be between 1 and 10000");
        }
        Ok(())
    }
}

pub fn validate_a2a_peer(peer: &A2aPeer) -> Result<()> {
    if peer.name.trim().is_empty() {
        bail!("A2A peer name must not be empty");
    }
    validate_url("A2A peer", &peer.url, &["http", "https"])?;
    if let Some(discovery) = peer.discovery_url.as_deref()
        && !discovery.trim().is_empty()
    {
        validate_url("A2A discovery", discovery, &["http", "https"])?;
    }
    Ok(())
}

fn validate_url(label: &str, value: &str, schemes: &[&str]) -> Result<()> {
    let value = value.trim();
    if value.is_empty() {
        bail!("{label} URL must not be empty");
    }
    let url = reqwest::Url::parse(value)
        .with_context(|| format!("{label} URL '{value}' is malformed"))?;
    if !schemes.contains(&url.scheme()) {
        bail!(
            "{label} URL '{value}' uses an unsupported scheme '{}'",
            url.scheme()
        );
    }
    let Some(host) = url.host_str() else {
        bail!("{label} URL '{value}' must include a host");
    };
    if matches!(url.scheme(), "http" | "https") {
        let lower = host.to_ascii_lowercase();
        if lower == "metadata.google.internal"
            || lower == "metadata"
            || lower.starts_with("169.254.")
        {
            bail!("{label} URL '{value}' targets blocked link-local/metadata host '{host}'");
        }
        if let Ok(std::net::IpAddr::V4(v4)) = host.parse::<std::net::IpAddr>()
            && v4.is_link_local()
        {
            bail!("{label} URL '{value}' targets blocked link-local IP '{host}'");
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{A2aPeer, validate_a2a_peer};

    #[test]
    fn validate_a2a_peer_rejects_metadata_and_link_local_urls() {
        for bad_url in [
            "http://169.254.169.254/latest/meta-data/",
            "http://metadata.google.internal/computeMetadata/v1/",
            "file:///etc/passwd",
        ] {
            let peer = A2aPeer {
                name: "peer-1".to_owned(),
                url: bad_url.to_owned(),
                discovery_url: None,
                role: "worker".to_owned(),
            };
            assert!(
                validate_a2a_peer(&peer).is_err(),
                "expected err for {bad_url}"
            );
        }

        let good_peer = A2aPeer {
            name: "peer-1".to_owned(),
            url: "http://127.0.0.1:8080/a2a".to_owned(),
            discovery_url: Some("https://agent.example.com/.well-known/agent.json".to_owned()),
            role: "worker".to_owned(),
        };
        validate_a2a_peer(&good_peer).unwrap();
    }
}
