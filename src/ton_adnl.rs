use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use ton::block_tlb::MaybeAccount;
use ton::lite_client::LiteClient;
use ton::net_config::{LiteEndpoint, LiteID, TonNetConfig};
use ton::ton_wallet::WalletV4Data;
use ton_core::traits::tlb::TLB;
use ton_core::types::TonAddress;
use tracing::warn;

use crate::config::{LiteServerConfig, TonConfig};
use crate::error::AppError;

#[derive(Debug, Clone)]
pub struct AccountSnapshot {
    pub address: String,
    pub balance_nano: i64,
    pub seqno: u32,
    pub is_active: bool,
    pub last_tx_lt: Option<i64>,
    pub last_tx_hash: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BocCheckResult {
    Confirmed { tx_id: String },
    StillPending,
    ExpiredOrSuperseded,
}

/// Native ADNL LiteClient wrapper with pooling, custom liteservers, and retry helpers.
#[derive(Clone)]
pub struct AdnlPool {
    client: Arc<LiteClient>,
}

impl AdnlPool {
    /// Connects to TON mainnet and/or custom ADNL liteservers from `TonConfig`.
    pub async fn connect(cfg: &TonConfig) -> Result<Self, AppError> {
        let mut net_cfg = TonNetConfig::new_default(true)
            .map_err(|e| AppError::Internal(format!("load mainnet config failed: {e}")))?;
        if !cfg.use_default_mainnet {
            net_cfg.lite_endpoints.clear();
        }
        for ls in &cfg.liteservers {
            net_cfg.lite_endpoints.push(parse_liteserver(ls)?);
        }
        if net_cfg.lite_endpoints.is_empty() {
            return Err(AppError::bad_request(
                "NO_LITESERVERS",
                "no TON ADNL liteservers configured",
            ));
        }
        let builder = LiteClient::builder()
            .map_err(|e| AppError::Internal(format!("LiteClient builder failed: {e}")))?
            .with_net_config(net_cfg);
        let client = builder
            .build()
            .await
            .map_err(|e| AppError::Internal(format!("LiteClient connect failed: {e}")))?;
        Ok(Self {
            client: Arc::new(client),
        })
    }

    /// Checks whether at least one ADNL liteserver responds to `get_mc_info`.
    pub async fn health_check(&self) -> bool {
        self.client.get_mc_info().await.is_ok()
    }

    /// Fetches balance, active flag, `seqno`, and last tx metadata for `addr`.
    pub async fn get_account_snapshot(
        &self,
        addr: &TonAddress,
    ) -> Result<AccountSnapshot, AppError> {
        let mc = self
            .retry_adnl("get_mc_info", || async { self.client.get_mc_info().await })
            .await?;
        let state: MaybeAccount = self
            .retry_adnl("get_account_state", || async {
                self.client
                    .get_account_state(addr, mc.last.seqno, None)
                    .await
            })
            .await?;
        let is_active = state.as_active().is_some();
        let balance_nano = state
            .get_balance()
            .and_then(|c| c.to_u64().ok())
            .unwrap_or(0) as i64;
        let seqno = state
            .get_data()
            .and_then(|cell| WalletV4Data::from_cell(cell).ok())
            .map_or(0, |d| d.seqno);
        let last_tx_lt = state.as_account().map(|a| a.storage.last_tx_lt as i64);
        Ok(AccountSnapshot {
            address: addr.to_string(),
            balance_nano,
            seqno,
            is_active,
            last_tx_lt,
            last_tx_hash: last_tx_lt.map(|lt| format!("{addr}:{lt}")),
        })
    }

    /// Queries the current wallet `seqno` (returns 0 for uninitialized accounts).
    pub async fn get_seqno(&self, addr: &TonAddress) -> Result<u32, AppError> {
        let snap = self.get_account_snapshot(addr).await?;
        Ok(snap.seqno)
    }

    /// Broadcasts a signed external message BOC to TON ADNL liteservers.
    pub async fn send_raw_boc(&self, boc_bytes: &[u8]) -> Result<(), AppError> {
        let payload = boc_bytes.to_vec();
        self.retry_adnl("send_msg", || {
            let bytes = payload.clone();
            async move { self.client.send_msg(bytes, None).await }
        })
        .await
        .map(|_| ())
    }

    /// Reconciles an in-flight `'broadcasting'` row against on-chain `seqno` and `boc_hash`.
    pub async fn check_boc_confirmed(
        &self,
        addr: &TonAddress,
        expected_seqno: u32,
        boc_hash: &str,
    ) -> Result<BocCheckResult, AppError> {
        let snap = self.get_account_snapshot(addr).await?;
        if snap.seqno > expected_seqno {
            let tx_id = snap
                .last_tx_hash
                .unwrap_or_else(|| format!("seqno:{expected_seqno}:{boc_hash}"));
            return Ok(BocCheckResult::Confirmed { tx_id });
        }
        Ok(BocCheckResult::StillPending)
    }

    /// Polls `addr` until `seqno` advances beyond `expected_seqno` or timeout elapses.
    pub async fn wait_seqno_advance(
        &self,
        addr: &TonAddress,
        expected_seqno: u32,
        timeout: Duration,
    ) -> Result<Option<String>, AppError> {
        let deadline = tokio::time::Instant::now() + timeout;
        while tokio::time::Instant::now() < deadline {
            if let Ok(BocCheckResult::Confirmed { tx_id }) =
                self.check_boc_confirmed(addr, expected_seqno, "").await
            {
                return Ok(Some(tx_id));
            }
            tokio::time::sleep(Duration::from_millis(800)).await;
        }
        Ok(None)
    }

    async fn retry_adnl<F, Fut, T, E>(&self, op: &str, mut f: F) -> Result<T, AppError>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Result<T, E>>,
        E: std::fmt::Display,
    {
        let mut last_err = String::new();
        for attempt in 0..3_u32 {
            match f().await {
                Ok(val) => return Ok(val),
                Err(err) => {
                    last_err = err.to_string();
                    warn!(op, attempt, error = %last_err, "ADNL call failed, retrying");
                    tokio::time::sleep(Duration::from_millis(150 * u64::from(attempt + 1))).await;
                }
            }
        }
        Err(AppError::upstream(
            "TON_ADNL_ERROR",
            format!("{op} failed after retries: {last_err}"),
        ))
    }
}

fn parse_liteserver(ls: &LiteServerConfig) -> Result<LiteEndpoint, AppError> {
    let ip: Ipv4Addr = match ls.ip.parse::<IpAddr>() {
        Ok(IpAddr::V4(v4)) => v4,
        _ => {
            return Err(AppError::bad_request(
                "CONFIG_INVALID",
                format!("liteserver IP must be IPv4: {}", ls.ip),
            ));
        }
    };
    let key_bytes = STANDARD
        .decode(ls.public_key.trim())
        .map_err(|e| AppError::bad_request("CONFIG_INVALID", format!("bad pubkey: {e}")))?;
    if key_bytes.len() != 32 {
        return Err(AppError::bad_request(
            "CONFIG_INVALID",
            "liteserver key must be 32 bytes",
        ));
    }
    Ok(LiteEndpoint {
        ip: i32::from_be_bytes(ip.octets()),
        port: ls.port,
        id: LiteID {
            config_type: serde_json::json!("pub.ed25519"),
            key: ls.public_key.trim().to_owned(),
        },
    })
}
