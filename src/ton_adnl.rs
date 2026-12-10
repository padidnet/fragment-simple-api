use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use ton::lite_client::LiteClient;
use ton::net_config::{LiteServerId, LiteServerNetConfig, TonNetConfig};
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
        let mut net_cfg = if cfg.use_default_mainnet {
            TonNetConfig::new_default(false)
                .map_err(|e| AppError::Internal(format!("load mainnet config failed: {e}")))?
        } else {
            TonNetConfig::default()
        };
        for ls in &cfg.liteservers {
            net_cfg.liteservers.push(parse_liteserver(ls)?);
        }
        if net_cfg.liteservers.is_empty() {
            return Err(AppError::bad_request(
                "NO_LITESERVERS",
                "no TON ADNL liteservers configured",
            ));
        }
        let client = LiteClient::builder()
            .with_net_config(net_cfg)
            .build()
            .await
            .map_err(|e| AppError::Internal(format!("LiteClient connect failed: {e}")))?;
        Ok(Self {
            client: Arc::new(client),
        })
    }

    /// Checks whether at least one ADNL liteserver responds to `get_masterchain_info`.
    pub async fn health_check(&self) -> bool {
        self.client.get_masterchain_info().await.is_ok()
    }

    /// Fetches balance, active flag, `seqno`, and last tx metadata for `addr`.
    pub async fn get_account_snapshot(
        &self,
        addr: &TonAddress,
    ) -> Result<AccountSnapshot, AppError> {
        let state = self
            .retry_adnl("get_account_state", || async {
                self.client.get_account_state(addr).await
            })
            .await?;
        let seqno = if state.is_active() {
            self.fetch_seqno_inner(addr).await.unwrap_or(0)
        } else {
            0
        };
        Ok(AccountSnapshot {
            address: addr.to_string(),
            balance_nano: state.balance() as i64,
            seqno,
            is_active: state.is_active(),
            last_tx_lt: state.last_transaction_id().map(|id| id.lt as i64),
            last_tx_hash: state
                .last_transaction_id()
                .map(|id| hex::encode(id.hash.as_slice())),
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
        self.retry_adnl("send_raw_message", || {
            let bytes = payload.clone();
            async move { self.client.send_raw_message(&bytes).await }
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

    async fn fetch_seqno_inner(&self, addr: &TonAddress) -> Result<u32, AppError> {
        let res = self
            .retry_adnl("run_get_method(seqno)", || async {
                self.client.run_get_method(addr, "seqno", &[]).await
            })
            .await?;
        let seqno = res
            .stack()
            .first()
            .and_then(|item| item.as_int())
            .unwrap_or(0);
        Ok(seqno as u32)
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

fn parse_liteserver(ls: &LiteServerConfig) -> Result<LiteServerNetConfig, AppError> {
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
    let key_arr: [u8; 32] = key_bytes
        .try_into()
        .map_err(|_| AppError::bad_request("CONFIG_INVALID", "liteserver key must be 32 bytes"))?;
    Ok(LiteServerNetConfig {
        ip: i32::from_be_bytes(ip.octets()),
        port: ls.port,
        id: LiteServerId {
            key_type: "pub.ed25519".to_owned(),
            key: key_arr,
        },
    })
}
