use crate::{
    batch::Runtime,
    model::{Selector, StorageConfig},
    network::NetworkConfig,
};
use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use std::{
    env, fs,
    path::{Path, PathBuf},
};

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DiscoveryConfig {
    pub refresh_seconds: u64,
    pub metadata_cache_seconds: u64,
}
impl Default for DiscoveryConfig {
    fn default() -> Self {
        Self {
            refresh_seconds: 60,
            metadata_cache_seconds: 300,
        }
    }
}
#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub network: NetworkConfig,
    pub storage: StorageConfig,
    pub runtime: Runtime,
    pub discovery: DiscoveryConfig,
    pub collectors: Vec<Selector>,
    pub selectors: Vec<Selector>,
}
pub fn expand(path: &Path) -> PathBuf {
    if let Ok(tail) = path.strip_prefix("~")
        && let Some(home) = env::var_os("HOME")
    {
        return PathBuf::from(home).join(tail);
    }
    path.into()
}
fn merge(base: &mut toml::Value, overlay: toml::Value) {
    match (base, overlay) {
        (toml::Value::Table(base), toml::Value::Table(overlay)) => {
            for (k, v) in overlay {
                if let Some(old) = base.get_mut(&k) {
                    merge(old, v)
                } else {
                    base.insert(k, v);
                }
            }
        }
        (base, new) => *base = new,
    }
}
impl Config {
    pub fn load(path: Option<&Path>) -> Result<Self> {
        let base = env::var_os("XDG_CONFIG_HOME")
            .map(PathBuf::from)
            .unwrap_or_else(|| expand(Path::new("~/.config")))
            .join("polymarket-orderbook-collect/local.toml");
        Self::from_paths(&base, path)
    }
    fn from_paths(local: &Path, path: Option<&Path>) -> Result<Self> {
        let read = |p: &Path| -> Result<toml::Value> {
            toml::from_str(&fs::read_to_string(p).with_context(|| format!("read {}", p.display()))?)
                .context("invalid configuration")
        };
        let mut base = if local.try_exists()? {
            read(local)?
        } else {
            toml::Value::Table(Default::default())
        };
        let locked = base
            .get("network")
            .filter(|t| t.get("require_proxy").and_then(toml::Value::as_bool) == Some(true))
            .cloned();
        if let Some(path) = path {
            merge(&mut base, read(&expand(path))?);
        }
        if let Some(lock) = locked {
            base["network"] = lock;
        }
        let cfg: Self = base.try_into()?;
        cfg.runtime.check()?;
        ensure!(
            cfg.discovery.refresh_seconds > 0 && cfg.discovery.metadata_cache_seconds > 0,
            "positive refresh intervals required"
        );
        Ok(cfg)
    }
}
#[cfg(test)]
mod test {
    use super::*;
    #[test]
    fn locked_proxy_is_not_replaced_by_job() {
        let root = tempfile::tempdir().unwrap();
        let local = root.path().join("local.toml");
        let other = root.path().join("job.toml");
        fs::write(
            &local,
            "[network]\nrequire_proxy=true\nproxy='socks5h://127.0.0.1:1234'\n",
        )
        .unwrap();
        fs::write(&other,"[network]\nrequire_proxy=false\nproxy='socks5h://127.0.0.1:9999'\n[runtime]\nbatch_rows=11").unwrap();
        let cfg = Config::from_paths(&local, Some(&other)).unwrap();
        assert_eq!(
            cfg.network.proxy.as_deref(),
            Some("socks5h://127.0.0.1:1234")
        );
        assert!(cfg.network.require_proxy);
        assert_eq!(cfg.runtime.batch_rows, 11);
    }
}
