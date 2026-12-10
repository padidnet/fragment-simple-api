use crate::db_models::{OrderRow, OrderStatus};
use crate::error::AppError;
use crate::tg_gifts;
use crate::wallet_pool::{GIFT_BOUND_MIN_GAS_NANO, WalletJob, WalletPool, WalletSlot};

/// Marks Step 1 confirmed, claims Step 2 atomically, and spawns async `MTProto` delivery.
pub async fn spawn_telegram_gift_step2(pool: &WalletPool, order: &OrderRow, buy_tx_id: &str) {
    let _ = pool.db.mark_step1_confirmed(&order.id, buy_tx_id).await;
    if !matches!(
        pool.db
            .claim_order_for_dispatch(&order.id, OrderStatus::Step1Confirmed)
            .await,
        Ok(true)
    ) {
        return;
    }
    let pool_cloned = pool.clone();
    let order_cloned = order.clone();
    tokio::spawn(async move {
        deliver_telegram_gift_step2(&pool_cloned, &order_cloned).await;
    });
}

/// Completes Step 2 of a `telegram_gift` order (expects order already claimed to `queued`).
pub async fn deliver_telegram_gift_step2(pool: &WalletPool, order: &OrderRow) {
    let Ok(session) = pool
        .fragment
        .select_session(order.session_name.as_deref())
        .await
    else {
        let err = AppError::Internal("session missing for telegram_gift step 2".to_owned());
        return handle_job_failure(pool, &order.id, &err).await;
    };
    let _stars_guard = session.tg_stars_lock.lock().await;
    let required_stars = order.months.unwrap_or(50);
    if let Err(err) = tg_gifts::wait_for_stars_balance(&session, required_stars).await {
        return handle_job_failure(pool, &order.id, &err).await;
    }
    if !matches!(
        pool.db
            .lock_tg_gift_sending(&order.id, OrderStatus::Queued)
            .await,
        Ok(true)
    ) {
        return;
    }
    execute_tg_gift_send(pool, &session, order).await;
}

async fn execute_tg_gift_send(
    pool: &WalletPool,
    session: &crate::fragment::FragmentSession,
    order: &OrderRow,
) {
    let gift_id = order
        .gift_name
        .as_deref()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let hide = order.hide_name != 0;
    match tg_gifts::send_star_gift(session, &order.recipient, gift_id, hide).await {
        Ok(tg_tx_id) => {
            let _ = pool.db.mark_confirmed(&order.id, &tg_tx_id, 2).await;
        }
        Err(err) if err.code() == "TG_SEND_STARS" => {
            let _ = pool
                .db
                .mark_retry_or_failed(
                    &order.id,
                    OrderStatus::Failed,
                    "AMBIGUOUS_TG_SEND",
                    &err.to_string(),
                )
                .await;
            pool.alerts.error(
                format!("ambiguous_tg:{}", order.id),
                format!("Order {} SendStarsForm ambiguous: {err}", order.id),
            );
        }
        Err(err) => {
            let _ = pool
                .db
                .mark_retry_or_failed(
                    &order.id,
                    OrderStatus::Step1Confirmed,
                    err.code(),
                    &err.to_string(),
                )
                .await;
        }
    }
}

/// Dispatches Step 2 (TEP-62 NFT transfer) of a Fragment `gift` order onto `bound_wallet`.
pub async fn enqueue_gift_step2(
    pool: &WalletPool,
    order: &OrderRow,
    buy_tx_id: &str,
    pre_reserved_bound: Option<String>,
) {
    let _ = pool.db.mark_step1_confirmed(&order.id, buy_tx_id).await;
    let bound_name = match pre_reserved_bound {
        Some(name) => Some(name),
        None => match order.session_name.as_deref() {
            Some(s) => pool.reserve_bound_wallet_gas(s).await.ok(),
            None => None,
        },
    };
    let Some(bound_name) = bound_name else {
        let err = AppError::Internal("bound wallet missing/low gas for gift step 2".to_owned());
        return handle_job_failure(pool, &order.id, &err).await;
    };
    if !matches!(
        pool.db
            .claim_order_for_dispatch(&order.id, OrderStatus::Step1Confirmed)
            .await,
        Ok(true)
    ) {
        pool.release_bound_wallet_gas(&bound_name).await;
        return;
    }
    let job = WalletJob {
        order_id: order.id.clone(),
        reserved_nano: GIFT_BOUND_MIN_GAS_NANO,
        is_gift_step2: true,
        bound_gas_wallet: None,
    };
    if let Err(err) = pool.dispatch_to_wallet(&bound_name, job).await {
        pool.release_bound_wallet_gas(&bound_name).await;
        handle_job_failure(pool, &order.id, &err).await;
    }
}

pub async fn release_job_resources(pool: &WalletPool, slot: &WalletSlot, job: &WalletJob) {
    slot.release(job.reserved_nano);
    if let Some(ref bw) = job.bound_gas_wallet {
        pool.release_bound_wallet_gas(bw).await;
    }
}

pub async fn handle_job_failure(pool: &WalletPool, order_id: &str, err: &AppError) {
    let max_retries = i64::from(pool.config.get().queue.max_retries);
    let current = pool.db.get_order_by_id(order_id).await.ok();
    let (retries, gift_step) = current.map_or((0, 0), |o| (o.retry_count, o.gift_step));
    let next_status = if retries + 1 >= max_retries {
        pool.alerts.error(
            format!("order_failed:{order_id}"),
            format!("Order {order_id} permanently failed: {err}"),
        );
        OrderStatus::Failed
    } else if gift_step >= 1 {
        OrderStatus::Step1Confirmed
    } else {
        OrderStatus::PendingRetry
    };
    let _ = pool
        .db
        .mark_retry_or_failed(order_id, next_status, err.code(), &err.to_string())
        .await;
}
