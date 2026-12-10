use std::time::Duration;

use chrono::Utc;
use tokio::sync::Notify;
use tracing::{info, warn};

use crate::alerts::AlertDispatcher;
use crate::config::ConfigHolder;
use crate::db::Db;
use crate::db_models::{OrderRow, OrderStatus};
use crate::error::AppError;
use crate::ton_adnl::{AdnlPool, BocCheckResult};
use crate::ton_sweep::LiquidityCoordinator;
use crate::ton_wallet::parse_ton_address;
use crate::wallet_pool::WalletPool;
use crate::wallet_step2::{deliver_telegram_gift_step2, enqueue_gift_step2};

const V4R2_EXPIRY_WINDOW_SECS: i64 = 66;

/// Reconciles any in-flight `'broadcasting'` or `'consolidating'` orders left over from a crash.
pub async fn reconcile_startup(
    db: &Db,
    adnl: &AdnlPool,
    pool: &WalletPool,
    alerts: &AlertDispatcher,
) -> Result<(), AppError> {
    for order in db.list_by_status(OrderStatus::Queued).await? {
        let target = if order.gift_step >= 1 {
            OrderStatus::Step1Confirmed
        } else {
            OrderStatus::PendingFunds
        };
        db.set_order_status(&order.id, target).await?;
        info!(order_id = %order.id, "reverted orphaned queued order at startup");
    }
    for order in db.list_by_status(OrderStatus::Consolidating).await? {
        db.set_order_status(&order.id, OrderStatus::PendingFunds)
            .await?;
        info!(order_id = %order.id, "reverted interrupted consolidating order");
    }
    for order in db.list_by_status(OrderStatus::Broadcasting).await? {
        reconcile_one_broadcasting(db, adnl, alerts, &order).await?;
    }
    resume_step1_confirmed_orders(db, pool).await;
    Ok(())
}

async fn reconcile_one_broadcasting(
    db: &Db,
    adnl: &AdnlPool,
    alerts: &AlertDispatcher,
    order: &OrderRow,
) -> Result<(), AppError> {
    if order.product_type == "telegram_gift" && order.gift_step >= 2 {
        db.mark_retry_or_failed(
            &order.id,
            OrderStatus::Failed,
            "RECOVERY_AMBIGUOUS_TG_SEND",
            "crashed during MTProto SendStarsForm; manual check required to avoid duplicate gift",
        )
        .await?;
        alerts.error(
            format!("ambiguous_tg:{}", order.id),
            format!(
                "Order {} crashed during Telegram Star Gift send; inspect manually",
                order.id
            ),
        );
        return Ok(());
    }
    let (Some(addr_str), Some(seqno), Some(boc_hash)) =
        (&order.wallet_address, order.seqno, &order.boc_hash)
    else {
        return db
            .set_order_status(&order.id, OrderStatus::PendingRetry)
            .await;
    };
    let addr = parse_ton_address(addr_str)?;
    match adnl
        .check_boc_confirmed(&addr, seqno as u32, boc_hash)
        .await?
    {
        BocCheckResult::Confirmed { tx_id } => mark_recovered_confirmed(db, order, &tx_id).await,
        BocCheckResult::StillPending | BocCheckResult::ExpiredOrSuperseded => {
            reconcile_still_pending(db, adnl, alerts, order, &addr, seqno as u32, boc_hash).await
        }
    }
}

async fn mark_recovered_confirmed(db: &Db, order: &OrderRow, tx_id: &str) -> Result<(), AppError> {
    if order.gift_step == 1 {
        db.mark_step1_confirmed(&order.id, tx_id).await?;
    } else {
        db.mark_confirmed(&order.id, tx_id, order.gift_step).await?;
    }
    info!(order_id = %order.id, tx_id, "crash recovery confirmed broadcasting order");
    Ok(())
}

async fn reconcile_still_pending(
    db: &Db,
    adnl: &AdnlPool,
    alerts: &AlertDispatcher,
    order: &OrderRow,
    addr: &ton_core::types::TonAddress,
    seqno: u32,
    boc_hash: &str,
) -> Result<(), AppError> {
    let wait_secs = remaining_boc_wait_secs(order);
    if wait_secs > 0 {
        if let Some(tx_id) = adnl
            .wait_seqno_advance(addr, seqno, Duration::from_secs(wait_secs as u64))
            .await?
        {
            return mark_recovered_confirmed(db, order, &tx_id).await;
        }
    }
    let fallback = if order.gift_step >= 2 {
        OrderStatus::Step1Confirmed
    } else {
        OrderStatus::PendingRetry
    };
    db.mark_retry_or_failed(
        &order.id,
        fallback,
        "RECOVERY_RETRY",
        "V4R2 valid_until expired before confirmation; safe to retry",
    )
    .await?;
    alerts.info(
        format!("recover_retry:{}", order.id),
        format!("Crash recovery moved order {} to {:?}", order.id, fallback),
    );
    Ok(())
}

fn remaining_boc_wait_secs(order: &OrderRow) -> i64 {
    let Ok(updated) = chrono::DateTime::parse_from_rfc3339(&order.updated_at) else {
        return 0;
    };
    (V4R2_EXPIRY_WINDOW_SECS - (Utc::now().timestamp() - updated.timestamp())).max(0)
}

/// Spawns the background ADNL balance poller, pending-order dispatcher, and TTL expiry loop.
pub fn spawn_background_pollers(
    config: ConfigHolder,
    db: Db,
    pool: WalletPool,
    coordinator: LiquidityCoordinator,
    alerts: AlertDispatcher,
    wake: std::sync::Arc<Notify>,
) {
    tokio::spawn(async move {
        loop {
            let poll_ms = config.get().queue.balance_poll_ms;
            let _ = tokio::time::timeout(Duration::from_millis(poll_ms), wake.notified()).await;
            pool.refresh_all_balances().await;
            expire_and_alert(&db, &alerts).await;
            resume_step1_confirmed_orders(&db, &pool).await;
            retry_pending_orders(&config, &db, &pool, &alerts).await;
            if let Err(err) = coordinator.process_pending_funds().await {
                warn!("liquidity coordinator pass failed: {err}");
            }
        }
    });
}

async fn resume_step1_confirmed_orders(db: &Db, pool: &WalletPool) {
    let Ok(rows) = db.list_by_status(OrderStatus::Step1Confirmed).await else {
        return;
    };
    for order in rows {
        if order.product_type == "telegram_gift" {
            let Ok(true) = db
                .claim_order_for_dispatch(&order.id, OrderStatus::Step1Confirmed)
                .await
            else {
                continue;
            };
            deliver_telegram_gift_step2(pool, &order).await;
        } else {
            let buy_tx = order.gift_buy_tx_id.clone().unwrap_or_default();
            enqueue_gift_step2(pool, &order, &buy_tx, None).await;
        }
    }
}

async fn expire_and_alert(db: &Db, alerts: &AlertDispatcher) {
    let now = Utc::now().timestamp();
    match db.expire_stale_pending(now).await {
        Ok(expired) => {
            for order in expired {
                alerts.error(
                    format!("pending_ttl:{}", order.id),
                    format!(
                        "Order {} ({} for {}) expired unfunded after pending_ttl_sec",
                        order.id, order.item_name, order.recipient
                    ),
                );
            }
        }
        Err(err) => warn!("expire_stale_pending failed: {err}"),
    }
}

async fn retry_pending_orders(
    config: &ConfigHolder,
    db: &Db,
    pool: &WalletPool,
    alerts: &AlertDispatcher,
) {
    let Ok(retries) = db.list_by_status(OrderStatus::PendingRetry).await else {
        return;
    };
    let max_retries = i64::from(config.get().queue.max_retries);
    for order in retries {
        retry_single_order(db, pool, alerts, &order, max_retries).await;
    }
}

async fn retry_single_order(
    db: &Db,
    pool: &WalletPool,
    alerts: &AlertDispatcher,
    order: &OrderRow,
    max_retries: i64,
) {
    if order.retry_count >= max_retries {
        let _ = db
            .mark_retry_or_failed(
                &order.id,
                OrderStatus::Failed,
                "MAX_RETRIES",
                "exceeded max_retries",
            )
            .await;
        alerts.error(
            format!("max_retries:{}", order.id),
            format!(
                "Order {} failed after {} retries",
                order.id, order.retry_count
            ),
        );
        return;
    }
    let bound_gas = if order.product_type == "gift"
        && let Some(ref s) = order.session_name
    {
        match pool.reserve_bound_wallet_gas(s).await {
            Ok(b) => Some(b),
            Err(_) => return,
        }
    } else {
        None
    };
    let enqueued = pool
        .try_reserve_and_enqueue(order, Some(OrderStatus::PendingRetry), bound_gas.clone())
        .await;
    if !matches!(enqueued, Ok(true))
        && let Some(bw) = bound_gas
    {
        pool.release_bound_wallet_gas(&bw).await;
    }
}
