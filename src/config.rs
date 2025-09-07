use std::path::Path;
use bindings::sdk::{DbConnectionBuilder, __codegen::SpacetimeModule};
use anyhow::Result;
use std::collections::HashMap;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Default)]
pub struct Config {
    webhook_url: String,
    entity_name: HashMap<u64, String>,
    // optional bind address (ip:port). If not set, default to 127.0.0.1:3030
    bind: Option<String>,
    cluster_url: String,
    region:      String,
    token:       String,
}
impl Config {
    pub fn from(path: &str) -> Result<Self> {
        let path = Path::new(path);
        if !path.exists() {
            let config = Config::default();
            let content = serde_json::to_string_pretty(&config)?;
            std::fs::write(path, content)?;
            Ok(config)
        } else {
            let content = std::fs::read(path)?;
            let config = serde_json::from_slice(&content)?;
            Ok(config)
        }
    }

    pub fn is_empty(&self) -> bool {
        self.cluster_url.is_empty() || self.region.is_empty() || self.token.is_empty()
    }

    pub fn webhook_url(&self) -> String { self.webhook_url.clone() }
    pub fn entity_name(&self) -> HashMap<u64, String> { self.entity_name.clone() }
    /// Returns the bind address to use for the HTTP server.
    /// If unset in the config, returns the default 127.0.0.1:3030
    pub fn bind(&self) -> String { self.bind.clone().unwrap_or_else(|| "127.0.0.1:3030".to_string()) }
}

pub trait Configurable {
    fn configure(self, config: &Config) -> Self;
}
impl <M: SpacetimeModule> Configurable for DbConnectionBuilder<M> {
    fn configure(self, config: &Config) -> Self {
        self.with_uri(&config.cluster_url)
            .with_module_name(&config.region)
            .with_token(Some(&config.token))
    }
}
