use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Mutex;
use tracing::{info, warn};

use crate::alerts::AlertDispatcher;
use crate::config::{ConfigHolder, nano_to_ton, ton_to_nano};
use crate::db::Db;
use crate::db_models::{OrderRow, OrderStatus};
use crate::error::AppError;
use crate::ton_adnl::AdnlPool;
use crate::ton_wallet::OutTransfer;
use crate::wallet_pool::{WalletJob, WalletPool, WalletSlot};

const SWEEP_CONFIRM_WAIT_SECS: u64 = 67;

/// Single-threaded coordinator for batch-aware liquidity sweeps across `pool = true` wallets.
#[derive(Clone)]
pub struct LiquidityCoordinator {
    lock: Arc<Mutex<()>>,
    config: ConfigHolder,
    db: Db,
    adnl: AdnlPool,
    pool: WalletPool,
    alerts: AlertDispatcher,
}

impl LiquidityCoordinator {
    #[must_use]
    pub fn new(
        config: ConfigHolder,
        db: Db,
        adnl: AdnlPool,
        pool: WalletPool,
        alerts: AlertDispatcher,
    ) -> Self {
        Self {
            lock: Arc::new(Mutex::new(())),
            config,
            db,
            adnl,
            pool,
            alerts,
        }
    }

    /// Evaluates `pending_funds` orders, sweeps donor liquidity to the hub if needed, and dispatches.
    pub async fn process_pending_funds(&self) -> Result<(), AppError> {
        let Ok(_guard) = self.lock.try_lock() else {
            return Ok(());
        };
        let pending = self.db.list_by_status(OrderStatus::PendingFunds).await?;
        if pending.is_empty() {
            return Ok(());
        }
        let remaining = self.dispatch_direct_fit(pending).await?;
        if remaining.is_empty() || !self.config.get().pooling.enabled {
            return Ok(());
        }
        self.plan_and_sweep(remaining).await
    }

    async fn dispatch_direct_fit(&self, orders: Vec<OrderRow>) -> Result<Vec<OrderRow>, AppError> {
        let mut leftover = Vec::new();
        for order in orders {
            let bound_gas = if order.product_type == "gift"
                && let Some(ref s) = order.session_name
            {
                match self.pool.reserve_bound_wallet_gas(s).await {
                    Ok(bw) => Some(bw),
                    Err(_) => {
                        leftover.push(order);
                        continue;
                    }
                }
            } else {
                None
            };
            let enqueued = self
                .pool
                .try_reserve_and_enqueue(&order, Some(OrderStatus::PendingFunds), bound_gas.clone())
                .await?;
            if !enqueued {
                if let Some(bw) = bound_gas {
                    self.pool.release_bound_wallet_gas(&bw).await;
                }
                leftover.push(order);
            }
        }
        Ok(leftover)
    }

    async fn plan_and_sweep(&self, pending: Vec<OrderRow>) -> Result<(), AppError> {
        let cfg = self.config.get();
        let min_sweep = ton_to_nano(cfg.pooling.min_sweep_ton);
        let gas_buf = ton_to_nano(cfg.pooling.sweep_gas_buffer_ton);
        let mut pool_wallets: Vec<Arc<WalletSlot>> = self
            .pool
            .slots_snapshot()
            .await
            .into_iter()
            .filter(|s| s.pool && s.role.allows_payout())
            .collect();
        pool_wallets.sort_by_key(|s| std::cmp::Reverse(s.spendable_nano()));
        if pool_wallets.len() < 2 {
            return Ok(());
        }
        let hub = pool_wallets[0].clone();
        let donors = &pool_wallets[1..];
        let donor_avail: i64 = donors
            .iter()
            .map(|d| (d.spendable_nano() - gas_buf).max(0))
            .filter(|&a| a >= min_sweep)
            .sum();
        let planned = select_wave(
            &pending,
            cfg.pooling.max_orders_per_plan,
            hub.spendable_nano() + donor_avail,
        );
        let total_needed: i64 = planned
            .iter()
            .map(|o| o.item_price_nano + o.gas_fee_nano)
            .sum();
        let deficit = total_needed - hub.spendable_nano();
        if planned.is_empty() || deficit <= 0 {
            return Ok(());
        }
        self.execute_sweeps(&hub, donors, planned, deficit, min_sweep, gas_buf)
            .await
    }

    async fn execute_sweeps(
        &self,
        hub: &Arc<WalletSlot>,
        donors: &[Arc<WalletSlot>],
        planned: Vec<OrderRow>,
        deficit: i64,
        min_sweep: i64,
        gas_buf: i64,
    ) -> Result<(), AppError> {
        let reservations = reserve_donors(donors, deficit, min_sweep, gas_buf);
        if reservations.is_empty() {
            return Ok(());
        }
        let mut claimed = Vec::with_capacity(planned.len());
        for order in planned {
            if self.db.claim_order_for_dispatch(&order.id, OrderStatus::PendingFunds).await? {
                let _ = self.db.set_order_status(&order.id, OrderStatus::Consolidating).await;
                claimed.push(order);
            }
        }
        if claimed.is_empty() {
            for (d, amt) in reservations {
                d.release(amt + gas_buf);
            }
            return Ok(());
        }
        let swept_ok = self.broadcast_and_wait_sweeps(hub, reservations, gas_buf).await;
        if !swept_ok {
            self.revert_consolidating(&claimed).await;
            return Ok(());
        }
        let _ = self.pool.refresh_wallet_balance(hub).await;
        self.dispatch_planned_to_hub(hub, claimed).await
    }

    async fn broadcast_and_wait_sweeps(
        &self,
        hub: &Arc<WalletSlot>,
        sweeps: Vec<(Arc<WalletSlot>, i64)>,
        gas_buf: i64,
    ) -> bool {
        let mut all_ok = true;
        for (donor, amount) in sweeps {
            if !self.execute_single_serialized_sweep(hub, &donor, amount, gas_buf).await {
                all_ok = false;
                break;
            }
        }
        all_ok
    }

    async fn execute_single_serialized_sweep(
        &self,
        hub: &Arc<WalletSlot>,
        donor: &Arc<WalletSlot>,
        amount: i64,
        gas_buf: i64,
    ) -> bool {
        let _tx_guard = donor.tx_mutex.lock().await;
        let reserved = amount + gas_buf;
        let Some(seqno) = self.sign_and_send_sweep(hub, donor, amount).await else {
            donor.release(reserved);
            return false;
        };
        let confirmed = self
            .adnl
            .wait_seqno_advance(&donor.handle.address, seqno, Duration::from_secs(SWEEP_CONFIRM_WAIT_SECS))
            .await
            .ok()
            .flatten()
            .is_some();
        let observed = self.pool.refresh_wallet_balance(donor).await;
        donor.release_after_spend(reserved, observed, amount);
        if !confirmed {
            self.alerts.warn(
                format!("sweep_timeout:{}", donor.handle.name),
                format!("Liquidity sweep from {} timed out", donor.handle.name),
            );
        }
        confirmed
    }

    async fn sign_and_send_sweep(
        &self,
        hub: &Arc<WalletSlot>,
        donor: &Arc<WalletSlot>,
        amount: i64,
    ) -> Option<u32> {
        let seqno = self.adnl.get_seqno(&donor.handle.address).await.ok()?;
        let transfer = OutTransfer {
            destination: hub.handle.address.clone(),
            amount_nano: amount as u64,
            bounce: false,
            payload: None,
        };
        let signed = donor.handle.build_signed_batch(seqno, &[transfer]).ok()?;
        if let Err(err) = self.adnl.send_raw_boc(&signed.boc_bytes).await {
            warn!(donor = %donor.handle.name, "sweep send failed: {err}");
            return None;
        }
        info!(from = %donor.handle.name, to = %hub.handle.name, amount_ton = nano_to_ton(amount), "sweep sent");
        Some(seqno)
    }

    async fn revert_consolidating(&self, planned: &[OrderRow]) {
        for order in planned {
            let _ = self.db.set_order_status(&order.id, OrderStatus::PendingFunds).await;
        }
    }

    async fn dispatch_planned_to_hub(
        &self,
        hub: &Arc<WalletSlot>,
        planned: Vec<OrderRow>,
    ) -> Result<(), AppError> {
        for order in planned {
            self.dispatch_one_to_hub(hub, order).await?;
        }
        Ok(())
    }

    async fn dispatch_one_to_hub(&self, hub: &Arc<WalletSlot>, order: OrderRow) -> Result<(), AppError> {
        let needed = order.item_price_nano + order.gas_fee_nano;
        let bound_gas = if order.product_type == "gift"
            && let Some(ref s) = order.session_name
        {
            match self.pool.reserve_bound_wallet_gas(s).await {
                Ok(bw) => Some(bw),
                Err(_) => {
                    let _ = self.db.set_order_status(&order.id, OrderStatus::PendingFunds).await;
                    return Ok(());
                }
            }
        } else {
            None
        };
        if hub.try_reserve(needed) {
            if self.db.claim_order_for_dispatch(&order.id, OrderStatus::Consolidating).await? {
                let job = WalletJob {
                    order_id: order.id.clone(),
                    reserved_nano: needed,
                    is_gift_step2: false,
                    bound_gas_wallet: bound_gas.clone(),
                };
                if self.pool.dispatch_to_wallet(&hub.handle.name, job).await.is_ok() {
                    return Ok(());
                }
            }
            hub.release(needed);
        }
        if let Some(bw) = bound_gas {
            self.pool.release_bound_wallet_gas(&bw).await;
        }
        let _ = self.db.set_order_status(&order.id, OrderStatus::PendingFunds).await;
        Ok(())
    }
}

fn reserve_donors(
    donors: &[Arc<WalletSlot>],
    mut deficit: i64,
    min_sweep: i64,
    gas_buf: i64,
) -> Vec<(Arc<WalletSlot>, i64)> {
    let mut out = Vec::new();
    for donor in donors {
        if deficit <= 0 {
            break;
        }
        let avail = donor.spendable_nano() - gas_buf;
        if avail < min_sweep {
            continue;
        }
        let take = avail.min(deficit);
        if donor.try_reserve(take + gas_buf) {
            out.push((donor.clone(), take));
            deficit -= take;
        }
    }
    if deficit > 0 {
        for (d, amt) in out {
            d.release(amt + gas_buf);
        }
        return Vec::new();
    }
    out
}

/// Selects up to `max_orders` pending orders whose total cost fits within `budget_nano`.
#[must_use]
pub fn select_wave(pending: &[OrderRow], max_orders: usize, budget_nano: i64) -> Vec<OrderRow> {
    let mut wave = Vec::new();
    let mut running = 0_i64;
    for order in pending {
        if wave.len() >= max_orders {
            break;
        }
        let cost = order.item_price_nano + order.gas_fee_nano;
        if running + cost <= budget_nano {
            running += cost;
            wave.push(order.clone());
        }
    }
    wave
}
