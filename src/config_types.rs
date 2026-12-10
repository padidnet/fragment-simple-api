use serde::Deserialize;

pub const NANOTON_PER_TON: i64 = 1_000_000_000;

/// Converts a TON amount to integer nanotons, rounding to the nearest nanoton.
#[must_use]
pub fn ton_to_nano(ton: f64) -> i64 {
    if !ton.is_finite() || ton <= 0.0 {
        return 0;
    }
    (ton * 1_000_000_000.0).round() as i64
}

/// Converts integer nanotons to floating-point TON for JSON/display boundaries.
#[must_use]
pub fn nano_to_ton(nano: i64) -> f64 {
    (nano as f64) / 1_000_000_000.0
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RoutingStrategy {
    Priority,
    RoundRobin,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AlertLevel {
    Debug,
    Info,
    Warn,
    Error,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WalletRole {
    Payout,
    Bound,
    Both,
}

impl WalletRole {
    #[must_use]
    pub const fn allows_payout(self) -> bool {
        matches!(self, Self::Payout | Self::Both)
    }

    #[must_use]
    pub const fn allows_bound(self) -> bool {
        matches!(self, Self::Bound | Self::Both)
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct ServerConfig {
    pub bind: String,
    pub secret: String,
    #[serde(default = "default_routing")]
    pub routing: RoutingStrategy,
    #[serde(default = "default_db_path")]
    pub db_path: String,
    #[serde(default = "default_true")]
    pub default_anonymous: bool,
}

const fn default_routing() -> RoutingStrategy {
    RoutingStrategy::Priority
}

fn default_db_path() -> String {
    "./fragment-simple-api.db".to_owned()
}

#[derive(Debug, Clone, Deserialize)]
pub struct LiteServerConfig {
    pub ip: String,
    pub port: u16,
    pub public_key: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TonConfig {
    #[serde(default = "default_true")]
    pub use_default_mainnet: bool,
    #[serde(default)]
    pub liteservers: Vec<LiteServerConfig>,
}

const fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Deserialize)]
pub struct QueueConfig {
    #[serde(default = "default_true")]
    pub allow_pending_on_low_balance: bool,
    #[serde(default = "default_pending_ttl")]
    pub pending_ttl_sec: u64,
    #[serde(default = "default_balance_poll")]
    pub balance_poll_ms: u64,
    #[serde(default = "default_batch_wait")]
    pub batch_wait_ms: u64,
    #[serde(default = "default_max_retries")]
    pub max_retries: u32,
}

const fn default_pending_ttl() -> u64 {
    1800
}
const fn default_balance_poll() -> u64 {
    2500
}
const fn default_batch_wait() -> u64 {
    300
}
const fn default_max_retries() -> u32 {
    5
}

#[derive(Debug, Clone, Deserialize)]
pub struct PoolingConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_min_sweep")]
    pub min_sweep_ton: f64,
    #[serde(default = "default_max_orders_per_plan")]
    pub max_orders_per_plan: usize,
    #[serde(default = "default_sweep_gas_buffer")]
    pub sweep_gas_buffer_ton: f64,
}

const fn default_min_sweep() -> f64 {
    0.25
}
const fn default_max_orders_per_plan() -> usize {
    12
}
const fn default_sweep_gas_buffer() -> f64 {
    0.015
}

#[derive(Debug, Clone, Deserialize)]
pub struct AlertsConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub bot_token: String,
    #[serde(default)]
    pub chat_ids: Vec<i64>,
    #[serde(default = "default_alert_level")]
    pub level: AlertLevel,
    #[serde(default = "default_cooldown")]
    pub cooldown_sec: u64,
}

const fn default_alert_level() -> AlertLevel {
    AlertLevel::Warn
}
const fn default_cooldown() -> u64 {
    300
}

#[derive(Debug, Clone, Deserialize)]
pub struct MtprotoAuthConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    pub api_id: i32,
    pub api_hash: String,
    pub session_file: String,
    pub phone: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SessionConfig {
    pub name: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub stel_ssid: String,
    #[serde(default)]
    pub stel_token: String,
    #[serde(default = "default_stel_dt")]
    pub stel_dt: String,
    #[serde(default)]
    pub bound_wallet: Option<String>,
    #[serde(default)]
    pub proxy: Option<String>,
    #[serde(default)]
    pub browser_profile: Option<String>,
    #[serde(default)]
    pub api_id: Option<i32>,
    #[serde(default)]
    pub api_hash: Option<String>,
    #[serde(default)]
    pub session_file: Option<String>,
    #[serde(default)]
    pub phone: Option<String>,
    #[serde(default)]
    pub mtproto_reauth: Option<bool>,
    #[serde(default)]
    pub mtproto: Option<MtprotoAuthConfig>,
}

impl SessionConfig {
    /// Resolves direct `[[sessions]]` MTProto fields or legacy `[sessions.mtproto]`.
    #[must_use]
    pub fn mtproto_config(&self) -> Option<MtprotoAuthConfig> {
        if let (Some(api_id), Some(api_hash), Some(session_file), Some(phone)) = (
            self.api_id,
            &self.api_hash,
            &self.session_file,
            &self.phone,
        ) {
            return Some(MtprotoAuthConfig {
                enabled: self.mtproto_reauth.unwrap_or(true),
                api_id,
                api_hash: api_hash.clone(),
                session_file: session_file.clone(),
                phone: phone.clone(),
            });
        }
        self.mtproto.clone()
    }
}

fn default_stel_dt() -> String {
    "0".to_owned()
}

#[derive(Debug, Clone, Deserialize)]
pub struct WalletConfig {
    pub name: String,
    pub role: WalletRole,
    #[serde(default)]
    pub pool: bool,
    pub mnemonic: String,
    #[serde(default = "default_reserve_ton")]
    pub reserve_ton: f64,
    #[serde(default)]
    pub warn_below_ton: Option<f64>,
}

const fn default_reserve_ton() -> f64 {
    0.1
}

#[derive(Debug, Clone, Deserialize)]
pub struct RuntimeConfig {
    pub server: ServerConfig,
    pub ton: TonConfig,
    pub queue: QueueConfig,
    pub pooling: PoolingConfig,
    pub alerts: AlertsConfig,
    #[serde(default)]
    pub sessions: Vec<SessionConfig>,
    #[serde(default)]
    pub wallets: Vec<WalletConfig>,
}
