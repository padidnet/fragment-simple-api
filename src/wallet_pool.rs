use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use tokio::sync::{Mutex as AsyncMutex, RwLock, mpsc};
use tracing::warn;

use crate::alerts::AlertDispatcher;
use crate::config::{ConfigHolder, WalletRole, nano_to_ton, ton_to_nano};
use crate::db::Db;
use crate::db_models::{OrderRow, OrderStatus};
use crate::error::AppError;
use crate::fragment::FragmentManager;
use crate::ton_adnl::AdnlPool;
use crate::ton_wallet::WalletHandle;
use crate::wallet_worker::run_wallet_worker;

pub const GIFT_BOUND_MIN_GAS_NANO: i64 = 80_000_000;

#[derive(Debug, Clone)]
pub struct WalletJob {
    pub order_id: String,
    pub reserved_nano: i64,
    pub is_gift_step2: bool,
    pub bound_gas_wallet: Option<String>,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct WalletBalances {
    pub on_chain_nano: i64,
    pub reserved_nano: i64,
}

pub struct WalletSlot {
    pub handle: WalletHandle,
    pub role: WalletRole,
    pub pool: bool,
    pub reserve_nano: i64,
    pub warn_below_nano: Option<i64>,
    balances: Mutex<WalletBalances>,
    /// Serializes `get_seqno` -> `sign` -> `send_raw_boc` -> `wait_seqno_advance` per wallet.
    pub tx_mutex: AsyncMutex<()>,
    pub tx: mpsc::Sender<WalletJob>,
}

impl WalletSlot {
    /// Returns an atomic snapshot of `(on_chain_nano, reserved_nano, spendable_nano)`.
    #[must_use]
    pub fn balance_snapshot(&self) -> (i64, i64, i64) {
        let Ok(b) = self.balances.lock() else {
            return (0, 0, 0);
        };
        let spendable = (b.on_chain_nano - b.reserved_nano - self.reserve_nano).max(0);
        (b.on_chain_nano, b.reserved_nano, spendable)
    }

    #[must_use]
    pub fn spendable_nano(&self) -> i64 {
        self.balance_snapshot().2
    }

    pub fn set_on_chain_nano(&self, val: i64) {
        if let Ok(mut b) = self.balances.lock() {
            b.on_chain_nano = val;
        }
    }

    /// Atomically reserves `amount_nano` without ever breaching `reserve_nano`.
    pub fn try_reserve(&self, amount_nano: i64) -> bool {
        if amount_nano <= 0 {
            return true;
        }
        let Ok(mut b) = self.balances.lock() else {
            return false;
        };
        let Some(next) = b.reserved_nano.checked_add(amount_nano) else {
            return false;
        };
        if b.on_chain_nano - next >= self.reserve_nano {
            b.reserved_nano = next;
            true
        } else {
            false
        }
    }

    pub fn release(&self, amount_nano: i64) {
        if amount_nano <= 0 {
            return;
        }
        if let Ok(mut b) = self.balances.lock() {
            b.reserved_nano = (b.reserved_nano - amount_nano).max(0);
        }
    }

    /// Atomically releases `reserved_nano` and updates `on_chain_nano` after broadcast.
    pub fn release_after_spend(
        &self,
        reserved_nano: i64,
        observed_on_chain: Option<i64>,
        spent_fallback: i64,
    ) {
        if let Ok(mut b) = self.balances.lock() {
            b.reserved_nano = (b.reserved_nano - reserved_nano).max(0);
            b.on_chain_nano =
                observed_on_chain.unwrap_or_else(|| (b.on_chain_nano - spent_fallback).max(0));
        }
    }
}

#[derive(Clone)]
pub struct WalletPool {
    pub config: ConfigHolder,
    pub db: Db,
    pub adnl: AdnlPool,
    pub fragment: FragmentManager,
    pub alerts: AlertDispatcher,
    slots: Arc<RwLock<HashMap<String, Arc<WalletSlot>>>>,
    handles: Arc<RwLock<HashMap<String, WalletHandle>>>,
}

impl WalletPool {
    /// Initializes all configured wallets, refreshes on-chain balances, and spawns workers.
    pub async fn init(
        config: ConfigHolder,
        db: Db,
        adnl: AdnlPool,
        fragment: FragmentManager,
        alerts: AlertDispatcher,
    ) -> Result<Self, AppError> {
        let pool = Self {
            config,
            db,
            adnl,
            fragment,
            alerts,
            slots: Arc::new(RwLock::new(HashMap::new())),
            handles: Arc::new(RwLock::new(HashMap::new())),
        };
        pool.build_wallets().await?;
        pool.refresh_all_balances().await;
        Ok(pool)
    }

    async fn build_wallets(&self) -> Result<(), AppError> {
        let cfg = self.config.get();
        let mut slots = HashMap::new();
        let mut handles = HashMap::new();
        for w in &cfg.wallets {
            let handle = WalletHandle::from_mnemonic(w.name.clone(), &w.mnemonic)?;
            let (tx, rx) = mpsc::channel(256);
            let slot = Arc::new(WalletSlot {
                handle: handle.clone(),
                role: w.role,
                pool: w.pool,
                reserve_nano: ton_to_nano(w.reserve_ton),
                warn_below_nano: w.warn_below_ton.map(ton_to_nano),
                balances: Mutex::new(WalletBalances::default()),
                tx_mutex: AsyncMutex::new(()),
                tx,
            });
            handles.insert(w.name.clone(), handle);
            slots.insert(w.name.clone(), slot.clone());
            tokio::spawn(run_wallet_worker(self.clone(), slot, rx));
        }
        *self.handles.write().await = handles;
        *self.slots.write().await = slots;
        Ok(())
    }

    pub async fn handles_snapshot(&self) -> HashMap<String, WalletHandle> {
        self.handles.read().await.clone()
    }

    pub async fn slots_snapshot(&self) -> Vec<Arc<WalletSlot>> {
        self.slots.read().await.values().cloned().collect()
    }

    pub async fn get_slot(&self, name: &str) -> Option<Arc<WalletSlot>> {
        self.slots.read().await.get(name).cloned()
    }

    pub async fn active_count(&self) -> usize {
        self.slots.read().await.len()
    }

    /// Refreshes on-chain ADNL balance for a single wallet slot.
    pub async fn refresh_wallet_balance(&self, slot: &WalletSlot) -> Option<i64> {
        match self.adnl.get_account_snapshot(&slot.handle.address).await {
            Ok(snap) => {
                slot.set_on_chain_nano(snap.balance_nano);
                if let Some(warn_nano) = slot.warn_below_nano
                    && snap.balance_nano < warn_nano
                {
                    self.alerts.warn(
                        format!("low_bal:{}", slot.handle.name),
                        format!(
                            "Wallet {} balance {:.4} TON is below warn threshold {:.4} TON",
                            slot.handle.name,
                            nano_to_ton(snap.balance_nano),
                            nano_to_ton(warn_nano)
                        ),
                    );
                }
                Some(snap.balance_nano)
            }
            Err(err) => {
                warn!(wallet = %slot.handle.name, "balance poll failed: {err}");
                None
            }
        }
    }

    /// Refreshes on-chain ADNL balances for every wallet and emits low-balance warnings.
    pub async fn refresh_all_balances(&self) {
        for slot in self.slots_snapshot().await {
            let _ = self.refresh_wallet_balance(&slot).await;
        }
    }

    /// Atomically reserves >= 0.08 TON on the session's `bound_wallet` for Gift Step 2.
    pub async fn reserve_bound_wallet_gas(&self, session_name: &str) -> Result<String, AppError> {
        let cfg = self.config.get();
        let session = cfg
            .sessions
            .iter()
            .find(|s| s.name == session_name && s.enabled)
            .ok_or_else(|| AppError::upstream("SESSION_NOT_FOUND", "session not active"))?;
        let bound_name = session.bound_wallet.as_deref().ok_or_else(|| {
            AppError::bad_request(
                "BOUND_WALLET_MISSING",
                format!("session {session_name} requires bound_wallet for Fragment NFT gifts"),
            )
        })?;
        let slot = self
            .get_slot(bound_name)
            .await
            .ok_or_else(|| AppError::Internal("bound wallet missing".to_owned()))?;
        if !slot.try_reserve(GIFT_BOUND_MIN_GAS_NANO) {
            return Err(AppError::InsufficientBalance(format!(
                "bound wallet {} has {:.4} TON spendable (< 0.08 TON required for gift delivery)",
                slot.handle.name,
                nano_to_ton(slot.spendable_nano())
            )));
        }
        Ok(bound_name.to_owned())
    }

    pub async fn release_bound_wallet_gas(&self, wallet_name: &str) {
        if let Some(slot) = self.get_slot(wallet_name).await {
            slot.release(GIFT_BOUND_MIN_GAS_NANO);
        }
    }

    /// Atomically reserves funds, optionally claims DB state, and enqueues for execution.
    pub async fn try_reserve_and_enqueue(
        &self,
        order: &OrderRow,
        claim_from: Option<OrderStatus>,
        bound_gas_wallet: Option<String>,
    ) -> Result<bool, AppError> {
        let needed = order.item_price_nano + order.gas_fee_nano;
        let mut candidates: Vec<_> = self
            .slots_snapshot()
            .await
            .into_iter()
            .filter(|s| s.role.allows_payout())
            .collect();
        candidates.sort_by_key(|s| std::cmp::Reverse(s.spendable_nano()));

        for slot in candidates {
            if !slot.try_reserve(needed) {
                continue;
            }
            if let Some(from) = claim_from
                && !self.db.claim_order_for_dispatch(&order.id, from).await?
            {
                slot.release(needed);
                return Ok(false);
            }
            let job = WalletJob {
                order_id: order.id.clone(),
                reserved_nano: needed,
                is_gift_step2: false,
                bound_gas_wallet: bound_gas_wallet.clone(),
            };
            if slot.tx.send(job).await.is_err() {
                slot.release(needed);
                if let Some(from) = claim_from {
                    let _ = self.db.set_order_status(&order.id, from).await;
                }
                return Err(AppError::Internal(
                    "wallet worker channel closed".to_owned(),
                ));
            }
            return Ok(true);
        }
        Ok(false)
    }

    /// Dispatches a pre-reserved order directly to a specific wallet worker.
    pub async fn dispatch_to_wallet(
        &self,
        wallet_name: &str,
        job: WalletJob,
    ) -> Result<(), AppError> {
        let slot = self
            .get_slot(wallet_name)
            .await
            .ok_or_else(|| AppError::Internal(format!("wallet {wallet_name} missing")))?;
        slot.tx
            .send(job)
            .await
            .map_err(|_| AppError::Internal("wallet worker closed".to_owned()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ton_wallet::WalletHandle;

    const TEST_MNEMONIC: &str = "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon art";

    #[tokio::test]
    async fn atomic_reserve_and_deduct_never_breaches_floor()
    -> Result<(), Box<dyn std::error::Error>> {
        let handle = WalletHandle::from_mnemonic("w1".to_owned(), TEST_MNEMONIC)?;
        let (tx, _rx) = mpsc::channel(4);
        let slot = WalletSlot {
            handle,
            role: WalletRole::Payout,
            pool: true,
            reserve_nano: 100_000_000,
            warn_below_nano: None,
            balances: Mutex::new(WalletBalances {
                on_chain_nano: 500_000_000,
                reserved_nano: 0,
            }),
            tx_mutex: AsyncMutex::new(()),
            tx,
        };
        assert_eq!(slot.spendable_nano(), 400_000_000);
        assert!(slot.try_reserve(300_000_000));
        assert!(!slot.try_reserve(150_000_000));
        slot.release_after_spend(300_000_000, None, 300_000_000);
        assert_eq!(slot.spendable_nano(), 100_000_000);
        Ok(())
    }
}
