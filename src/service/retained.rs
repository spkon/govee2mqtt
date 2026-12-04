//! Retained discovery ownership, scoped to one broker and discovery prefix.

use anyhow::{ensure, Context};
use mosquitto_rs::{Client, QoS};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;

pub type Configs = BTreeMap<String, Value>;
type Owned = BTreeMap<String, BTreeSet<String>>;

#[derive(Clone)]
pub struct RetainedPublisher {
    client: Client,
    slots: Arc<Semaphore>,
    timeout: Duration,
}

impl RetainedPublisher {
    pub fn new(client: Client) -> Self {
        Self {
            client,
            slots: Arc::new(Semaphore::new(20)),
            timeout: Duration::from_secs(5),
        }
    }

    pub async fn publish(&self, topic: &str, payload: impl AsRef<[u8]>) -> anyhow::Result<()> {
        let permit = tokio::time::timeout(self.timeout, self.slots.clone().acquire_owned())
            .await
            .context("MQTT publication queue is full")??;
        let client = self.client.clone();
        let topic = topic.to_string();
        let payload = payload.as_ref().to_vec();
        // mosquitto-rs disconnects explicitly if an ACK receiver is dropped. Keep
        // draining ACKs after a caller timeout/cancellation, with bounded in-flight work.
        let mut acknowledgement = tokio::spawn(async move {
            let _permit = permit;
            client
                .publish(topic, payload, QoS::AtLeastOnce, true)
                .await
                .map(|_| ())
        });
        tokio::time::timeout(self.timeout, &mut acknowledgement)
            .await
            .context("MQTT retained publication timed out")???;
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn with_timeout(client: Client, timeout: Duration) -> Self {
        Self {
            timeout,
            ..Self::new(client)
        }
    }
}

#[derive(Default, Deserialize, Serialize)]
struct Manifest {
    schema: u8,
    configs: Owned,
}

pub struct RetainedDiscovery {
    path: PathBuf,
    prefix: String,
    owned: Owned,
}

pub fn state_topic(topic: &str) -> bool {
    let parts: Vec<_> = topic.split('/').collect();
    if parts.iter().any(|p| p.is_empty() || *p == "command") || topic.contains(['+', '#', '\0']) {
        return false;
    }
    matches!(
        parts.as_slice(),
        ["gv2mqtt", "light", _, "state"]
            | ["gv2mqtt", "light", _, "state", _]
            | ["gv2mqtt", "switch", _, _, "state"]
            | ["gv2mqtt", "sensor", _, "state" | "attributes"]
            | ["gv2mqtt", "number", _, "state", _]
            | [
                "gv2mqtt",
                "humidifier",
                _,
                "state" | "notify-target" | "notify-mode"
            ]
            | [
                "gv2mqtt",
                _,
                "notify-work-mode" | "notify-mode-scene" | "advise-set-temperature"
            ]
    )
}

impl RetainedDiscovery {
    pub fn open(path: PathBuf, prefix: String) -> anyhow::Result<Self> {
        ensure!(
            !prefix.is_empty() && !prefix.contains(['+', '#', '\0']),
            "Invalid discovery prefix"
        );
        let owned = match std::fs::read(&path) {
            Ok(data) => {
                ensure!(
                    data.len() <= 4 * 1024 * 1024,
                    "Discovery ownership manifest is too large"
                );
                let manifest: Manifest = serde_json::from_slice(&data)
                    .context("Reading discovery ownership manifest")?;
                ensure!(
                    manifest.schema == 1,
                    "Unsupported discovery ownership manifest"
                );
                manifest.configs
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Owned::new(),
            Err(error) => return Err(error).context("Opening discovery ownership manifest"),
        };
        let result = Self {
            path,
            prefix,
            owned,
        };
        for (topic, states) in &result.owned {
            ensure!(
                result.config_topic(topic) && states.iter().all(|t| state_topic(t)),
                "Invalid discovery ownership entry"
            );
        }
        Ok(result)
    }

    fn config_topic(&self, topic: &str) -> bool {
        let Some(suffix) = topic.strip_prefix(&format!("{}/", self.prefix)) else {
            return false;
        };
        let parts: Vec<_> = suffix.split('/').collect();
        parts.len() == 3
            && parts[2] == "config"
            && !parts[1].is_empty()
            && matches!(
                parts[0],
                "light"
                    | "switch"
                    | "sensor"
                    | "button"
                    | "scene"
                    | "climate"
                    | "cover"
                    | "humidifier"
                    | "number"
                    | "select"
            )
            && !topic.contains(['+', '#', '\0'])
    }

    fn ownership(&self, configs: &Configs) -> anyhow::Result<Owned> {
        let mut result = Owned::new();
        for (topic, config) in configs {
            ensure!(
                self.config_topic(topic)
                    && config["origin"]["name"] == "gv2mqtt"
                    && config["availability_topic"] == "gv2mqtt/availability"
                    && config["unique_id"]
                        .as_str()
                        .is_some_and(|id| topic.ends_with(&format!("/{id}/config"))),
                "Refusing discovery outside this bridge's ownership"
            );
            let mut states = BTreeSet::new();
            for (key, value) in config
                .as_object()
                .context("Discovery config must be an object")?
            {
                if key.ends_with("state_topic") || key == "json_attributes_topic" {
                    if let Some(topic) = value.as_str() {
                        ensure!(
                            state_topic(topic),
                            "Refusing to retain a command or foreign state topic"
                        );
                        states.insert(topic.to_string());
                    }
                }
            }
            result.insert(topic.to_string(), states);
        }
        Ok(result)
    }

    pub fn states(&self, configs: &Configs) -> anyhow::Result<BTreeSet<String>> {
        Ok(self.ownership(configs)?.into_values().flatten().collect())
    }

    fn save(&self, configs: &Owned) -> anyhow::Result<()> {
        let parent = self
            .path
            .parent()
            .context("Manifest requires a parent directory")?;
        std::fs::create_dir_all(parent)?;
        let pending = self.path.with_extension("pending");
        let bytes = serde_json::to_vec(&Manifest {
            schema: 1,
            configs: configs.clone(),
        })?;
        // Persist ownership before publication so a crash cannot orphan new configs.
        let mut file = std::fs::File::create(&pending)?;
        std::io::Write::write_all(&mut file, &bytes)?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(pending, &self.path).context("Saving discovery ownership manifest")
    }

    pub async fn publish(
        &mut self,
        publisher: &RetainedPublisher,
        configs: &Configs,
        complete: bool,
    ) -> anyhow::Result<()> {
        let current = self.ownership(configs)?;
        let mut union = self.owned.clone();
        for (topic, states) in &current {
            union
                .entry(topic.clone())
                .or_default()
                .extend(states.clone());
        }
        self.save(&union)?;
        self.owned = union;
        for (topic, payload) in configs {
            publisher
                .publish(topic, serde_json::to_vec(payload)?)
                .await?;
        }
        // Partial scene/inventory results must not remove previously owned entities.
        if !complete {
            return Ok(());
        }
        for topic in self.owned.keys().filter(|t| !current.contains_key(*t)) {
            publisher.publish(topic, "").await?;
        }
        let active_states: BTreeSet<_> = current.values().flatten().collect();
        let old_states: BTreeSet<_> = self.owned.values().flatten().collect();
        for topic in old_states.difference(&active_states) {
            publisher.publish(topic, "").await?;
        }
        self.save(&current)?;
        self.owned = current;
        Ok(())
    }
}

pub fn manifest_path(host: &str, port: u16, prefix: &str) -> anyhow::Result<PathBuf> {
    let root = std::env::var_os("GOVEE_CACHE_DIR")
        .map(PathBuf::from)
        .or_else(dirs_next::cache_dir)
        .context("No cache directory for discovery ownership")?;
    let scope = uuid::Uuid::new_v5(
        &uuid::Uuid::NAMESPACE_URL,
        format!("mqtt://{host}:{port}/{prefix}").as_bytes(),
    );
    Ok(root.join(format!("govee2mqtt-discovery-{}.json", scope.simple())))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_foreign_and_command_ownership() {
        let discovery = RetainedDiscovery::open(
            std::env::temp_dir().join(format!("{}.json", uuid::Uuid::new_v4())),
            "homeassistant".into(),
        )
        .unwrap();
        let config = serde_json::json!({"origin":{"name":"gv2mqtt"}, "availability_topic":"gv2mqtt/availability", "unique_id":"example", "state_topic":"gv2mqtt/light/example/state"});
        let mut configs = Configs::from([("homeassistant/light/example/config".into(), config)]);
        assert!(discovery.ownership(&configs).is_ok());
        configs.values_mut().next().unwrap()["state_topic"] =
            "gv2mqtt/light/example/command".into();
        assert!(discovery.ownership(&configs).is_err());
        configs.values_mut().next().unwrap()["origin"]["name"] = "another-integration".into();
        assert!(discovery.ownership(&configs).is_err());
        assert!(!state_topic("gv2mqtt/light/+/state"));
        assert!(!state_topic("another/light/example/state"));
        for topic in [
            "gv2mqtt/light/example/state/0",
            "gv2mqtt/number/example/state/speed",
            "gv2mqtt/switch/example/power/state",
            "gv2mqtt/humidifier/example/notify-target",
            "gv2mqtt/humidifier/example/notify-mode",
            "gv2mqtt/example/notify-work-mode",
            "gv2mqtt/example/notify-mode-scene",
            "gv2mqtt/example/advise-set-temperature",
            "gv2mqtt/sensor/example/attributes",
        ] {
            assert!(state_topic(topic), "{topic}");
        }
    }
}
