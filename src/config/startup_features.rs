use std::io::{self, Write};
use std::net::SocketAddr;
use std::path::Path;

use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};

use super::{Config, LocalApiConfig, SearchVectorQuantization};

const FILE_NAME: &str = "startup-features.json";

/// Overrides saved by the panel. Missing values inherit the startup configuration.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct StartupFeatures {
    pub search_vector_quantization: Option<SearchVectorQuantization>,
    pub pitr_enabled: Option<bool>,
    pub pitr_interval_secs: Option<u64>,
    pub pitr_retention_hours: Option<u64>,
    pub redis_bind: Option<String>,
    pub redis_default_ns: Option<String>,
    pub s3_bind: Option<String>,
    pub otlp_enabled: Option<bool>,
    pub offsite_enabled: Option<bool>,
}

impl StartupFeatures {
    pub fn load(data_dir: &Path) -> Result<Self> {
        match std::fs::read(data_dir.join(FILE_NAME)) {
            Ok(bytes) => serde_json::from_slice(&bytes).context("read startup settings"),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(Self::default()),
            Err(err) => Err(err).context("open startup settings"),
        }
    }

    pub fn save(&self, data_dir: &Path) -> Result<()> {
        let mut file = tempfile::NamedTempFile::new_in(data_dir)?;
        serde_json::to_writer_pretty(&mut file, self)?;
        file.write_all(b"\n")?;
        file.as_file().sync_all()?;
        file.persist(data_dir.join(FILE_NAME))?;
        Ok(())
    }

    fn listener(value: Option<&str>, default: Option<SocketAddr>) -> Result<Option<SocketAddr>> {
        match value {
            None => Ok(default),
            Some("off") => Ok(None),
            Some(value) => {
                let address: SocketAddr = value
                    .parse()
                    .context("expected IP:port, [IPv6]:port, or off")?;
                ensure!(address.port() > 0, "port must be greater than zero");
                Ok(Some(address))
            }
        }
    }

    pub fn apply(&self, config: &mut Config) -> Result<()> {
        ensure!(
            self.pitr_interval_secs
                .is_none_or(|value| (1..=86400).contains(&value)),
            "PITR interval must be between 1 and 86400 seconds"
        );
        ensure!(
            self.pitr_retention_hours
                .is_none_or(|value| (1..=87600).contains(&value)),
            "PITR retention must be between 1 and 87600 hours"
        );
        if let Some(namespace) = &self.redis_default_ns {
            ensure!(
                !namespace.is_empty()
                    && namespace.len() <= 128
                    && !namespace
                        .chars()
                        .any(|c| c.is_whitespace() || c.is_control()),
                "Redis default namespace must be 1–128 bytes without whitespace"
            );
            config.redis_default_ns.clone_from(namespace);
        }

        let (redis, s3) = *config
            .startup_listener_defaults
            .get_or_insert((config.redis_bind, config.s3_bind));
        config.redis_bind = Self::listener(self.redis_bind.as_deref(), redis)?;
        config.s3_bind = Self::listener(self.s3_bind.as_deref(), s3)?;
        if let Some(value) = self.search_vector_quantization {
            config.search_vector_quantization = value;
        }
        if let Some(value) = self.pitr_enabled {
            config.pitr.enabled = value;
        }
        if let Some(value) = self.pitr_interval_secs {
            config.pitr.interval_secs = value;
        }
        if let Some(value) = self.pitr_retention_hours {
            config.pitr.retention_hours = value;
        }
        ensure!(
            self.otlp_enabled != Some(true) || config.otlp.endpoint.is_some(),
            "configure the OTLP collector at startup before enabling export"
        );
        ensure!(
            self.offsite_enabled != Some(true) || config.offsite_backup.is_enabled(),
            "configure the offsite destination at startup before enabling backup"
        );
        config.startup_features = self.clone();
        Ok(())
    }

    pub fn validate_listeners(config: &Config, https_bind: Option<SocketAddr>) -> Result<()> {
        let mut listeners = vec![("HTTP", config.bind_addr)];
        if let Some(address) = https_bind {
            listeners.push(("HTTPS", address));
        }
        for (name, address) in [("Redis RESP", config.redis_bind), ("S3", config.s3_bind)] {
            if let Some(address) = address {
                for (other, bound) in &listeners {
                    ensure!(
                        address.port() != bound.port()
                            || (address.ip() != bound.ip()
                                && !address.ip().is_unspecified()
                                && !bound.ip().is_unspecified()),
                        "{name} listener {address} conflicts with {other} listener {bound}"
                    );
                }
                listeners.push((name, address));
            }
        }
        if let Some(local) = &config.local_api {
            LocalApiConfig::validated(
                &local.host,
                Some(&local.prefix),
                local.upstream,
                &listeners
                    .iter()
                    .map(|(_, address)| *address)
                    .collect::<Vec<_>>(),
            )?;
        }
        Ok(())
    }
}
