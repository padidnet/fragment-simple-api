use std::collections::HashSet;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arc_swap::ArcSwap;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;

#[cfg(feature = "mtproto-reauth")]
pub use crate::config_types::MtprotoAuthConfig;
pub use crate::config_types::{
    AlertLevel, LiteServerConfig, RoutingStrategy, RuntimeConfig, SessionConfig, TonConfig,
    WalletRole, nano_to_ton, ton_to_nano,
};
use crate::error::AppError;

impl RuntimeConfig {
    /// Parses TOML text and validates all configuration invariants.
    pub fn from_toml_str(raw: &str) -> Result<Self, AppError> {
        let cfg: Self = toml::from_str(raw)
            .map_err(|e| AppError::bad_request("CONFIG_PARSE", format!("invalid TOML: {e}")))?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Reads and validates configuration from disk.
    pub fn load_from_path(path: &Path) -> Result<Self, AppError> {
        let raw = std::fs::read_to_string(path).map_err(|e| {
            AppError::Internal(format!("failed to read config {}: {e}", path.display()))
        })?;
        Self::from_toml_str(&raw)
    }

    fn validate(&self) -> Result<(), AppError> {
        if self.server.secret.trim().is_empty() {
            return Err(AppError::bad_request(
                "CONFIG_INVALID",
                "server.secret is empty",
            ));
        }
        self.validate_ton()?;
        self.validate_queue_and_pooling()?;
        let wallet_roles = self.validate_wallets()?;
        self.validate_sessions(&wallet_roles)?;
        Ok(())
    }

    fn validate_ton(&self) -> Result<(), AppError> {
        if !self.ton.use_default_mainnet && self.ton.liteservers.is_empty() {
            return Err(AppError::bad_request(
                "CONFIG_INVALID",
                "enable use_default_mainnet or provide custom liteservers",
            ));
        }
        for ls in &self.ton.liteservers {
            ls.ip.parse::<IpAddr>().map_err(|e| {
                AppError::bad_request(
                    "CONFIG_INVALID",
                    format!("bad liteserver ip {}: {e}", ls.ip),
                )
            })?;
            let decoded = STANDARD.decode(ls.public_key.trim()).map_err(|e| {
                AppError::bad_request("CONFIG_INVALID", format!("bad liteserver pubkey: {e}"))
            })?;
            if decoded.len() != 32 {
                return Err(AppError::bad_request(
                    "CONFIG_INVALID",
                    "liteserver public_key must decode to 32 bytes",
                ));
            }
        }
        Ok(())
    }

    fn validate_queue_and_pooling(&self) -> Result<(), AppError> {
        if self.queue.balance_poll_ms < 250 || self.pooling.max_orders_per_plan == 0 {
            return Err(AppError::bad_request(
                "CONFIG_INVALID",
                "invalid queue.balance_poll_ms or pooling.max_orders_per_plan",
            ));
        }
        Ok(())
    }

    fn validate_wallets(&self) -> Result<Vec<(String, WalletRole)>, AppError> {
        let mut names = HashSet::new();
        let mut roles = Vec::with_capacity(self.wallets.len());
        for w in &self.wallets {
            if !names.insert(w.name.as_str()) {
                return Err(AppError::bad_request(
                    "CONFIG_INVALID",
                    format!("duplicate wallet {}", w.name),
                ));
            }
            if w.mnemonic.split_whitespace().count() != 24 {
                return Err(AppError::bad_request(
                    "CONFIG_INVALID",
                    format!("wallet {} needs 24-word mnemonic", w.name),
                ));
            }
            if w.reserve_ton < 0.05 {
                return Err(AppError::bad_request(
                    "CONFIG_INVALID",
                    format!("wallet {} reserve_ton < 0.05", w.name),
                ));
            }
            roles.push((w.name.clone(), w.role));
        }
        Ok(roles)
    }

    fn validate_sessions(&self, wallets: &[(String, WalletRole)]) -> Result<(), AppError> {
        let mut names = HashSet::new();
        for s in &self.sessions {
            if !names.insert(s.name.as_str()) {
                return Err(AppError::bad_request(
                    "CONFIG_INVALID",
                    format!("duplicate session {}", s.name),
                ));
            }
            if !s.enabled {
                continue;
            }
            if let Some(ref bw) = s.bound_wallet {
                let bound = wallets.iter().find(|(n, _)| n == bw);
                let Some((_, role)) = bound else {
                    return Err(AppError::bad_request(
                        "CONFIG_INVALID",
                        format!("session {} unknown bound_wallet", s.name),
                    ));
                };
                if !role.allows_bound() {
                    return Err(AppError::bad_request(
                        "CONFIG_INVALID",
                        format!("wallet {bw} role cannot bind"),
                    ));
                }
            }
            validate_session_auth(s)?;
        }
        Ok(())
    }
}

fn validate_session_auth(s: &SessionConfig) -> Result<(), AppError> {
    let mt = s.mtproto_config();
    let mtproto_on = mt.as_ref().is_some_and(|m| m.enabled);
    if !mtproto_on && (s.stel_ssid.trim().is_empty() || s.stel_token.trim().is_empty()) {
        return Err(AppError::bad_request(
            "CONFIG_INVALID",
            format!(
                "session {} requires stel_ssid/stel_token or mtproto",
                s.name
            ),
        ));
    }
    if let Some(m) = &mt
        && m.enabled
        && (m.api_id <= 0
            || m.api_hash.trim().is_empty()
            || m.session_file.trim().is_empty()
            || m.phone.trim().is_empty())
    {
        return Err(AppError::bad_request(
            "CONFIG_INVALID",
            format!("session {} mtproto config is incomplete", s.name),
        ));
    }
    Ok(())
}

/// Thread-safe holder enabling zero-downtime `SIGHUP` configuration reloads.
#[derive(Clone)]
pub struct ConfigHolder {
    path: PathBuf,
    inner: Arc<ArcSwap<RuntimeConfig>>,
}

impl ConfigHolder {
    /// Creates a new `ConfigHolder` from an initial validated config and path.
    #[must_use]
    pub fn new(path: PathBuf, initial: RuntimeConfig) -> Self {
        Self {
            path,
            inner: Arc::new(ArcSwap::from_pointee(initial)),
        }
    }

    /// Returns an `Arc` snapshot of the current active configuration.
    #[must_use]
    pub fn get(&self) -> Arc<RuntimeConfig> {
        self.inner.load_full()
    }

    /// Reloads and validates TOML from disk, keeping the active config if invalid.
    pub fn reload(&self) -> Result<Arc<RuntimeConfig>, AppError> {
        let next = Arc::new(RuntimeConfig::load_from_path(&self.path)?);
        self.inner.store(Arc::clone(&next));
        Ok(next)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn example_config_parses_and_validates() -> Result<(), Box<dyn std::error::Error>> {
        let raw = include_str!("../config.example.toml");
        let cfg = RuntimeConfig::from_toml_str(raw)?;
        assert_eq!(cfg.sessions.len(), 1);
        assert_eq!(cfg.wallets.len(), 2);
        assert_eq!(ton_to_nano(0.1), 100_000_000);
        Ok(())
    }

    #[test]
    fn invalid_reload_keeps_previous_config() -> Result<(), Box<dyn std::error::Error>> {
        let raw = include_str!("../config.example.toml");
        let cfg = RuntimeConfig::from_toml_str(raw)?;
        let holder = ConfigHolder::new(PathBuf::from("/nonexistent/config.toml"), cfg);
        assert!(holder.reload().is_err());
        assert_eq!(holder.get().server.secret, "sk_live_change_me");
        Ok(())
    }

    #[test]
    fn validates_mtproto_session_fallback() -> Result<(), Box<dyn std::error::Error>> {
        let raw = include_str!("../config.example.toml")
            .replace("stel_ssid = \"replace_with_stel_ssid\"", "stel_ssid = \"\"")
            .replace(
                "stel_token = \"replace_with_stel_token\"",
                "stel_token = \"\"",
            );
        assert!(RuntimeConfig::from_toml_str(&raw).is_err());

        let with_direct_mtproto = raw.replace(
            "stel_dt = \"0\"",
            concat!(
                "stel_dt = \"0\"\n",
                "api_id = 123456\n",
                "api_hash = \"abc\"\n",
                "session_file = \"./s.json\"\n",
                "phone = \"+15550001111\"",
            ),
        );
        let parsed = RuntimeConfig::from_toml_str(&with_direct_mtproto)?;
        assert!(parsed.server.default_anonymous);
        assert!(
            parsed.sessions[0]
                .mtproto_config()
                .is_some_and(|m| m.enabled)
        );
        Ok(())
    }
}
