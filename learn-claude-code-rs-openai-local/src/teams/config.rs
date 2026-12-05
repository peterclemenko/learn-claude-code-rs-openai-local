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
        validate_url("mqtt broker", &self.mqtt.broker_url, &["mqtt:", "mqtts:"])?;
        if self.nats.servers.is_empty() {
            bail!("nats servers must not be empty");
        }
        for server in &self.nats.servers {
            validate_url("nats server", server, &["nats:", "tls:"])?;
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
        Ok(())
    }
}

pub fn validate_a2a_peer(peer: &A2aPeer) -> Result<()> {
    if peer.name.trim().is_empty() {
        bail!("A2A peer name must not be empty");
    }
    validate_url("A2A peer", &peer.url, &["http:", "https:"])?;
    if let Some(discovery) = peer.discovery_url.as_deref()
        && !discovery.trim().is_empty()
    {
        validate_url("A2A discovery", discovery, &["http:", "https:"])?;
    }
    Ok(())
}

fn validate_url(label: &str, value: &str, schemes: &[&str]) -> Result<()> {
    let value = value.trim();
    if value.is_empty() {
        bail!("{label} URL must not be empty");
    }
    if !schemes.iter().any(|scheme| value.starts_with(scheme)) {
        bail!("{label} URL '{value}' uses an unsupported scheme");
    }
    Ok(())
}
