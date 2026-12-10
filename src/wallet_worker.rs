use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use tokio::sync::mpsc;
use tracing::{error, info};

use crate::db_models::{BroadcastLock, OrderRow, OrderStatus, ProductType};
use crate::error::AppError;
use crate::fragment::FragmentSession;
use crate::fragment_products::{
    FragmentPaymentLink, PurchaseParams, init_and_get_link, init_gift_transfer_link,
};
use crate::tg_gifts;
use crate::ton_wallet::{
    MAX_V4R2_BATCH, OutTransfer, SignedExternalBoc, build_comment_payload,
    build_tep62_transfer_body, parse_ton_address,
};
use crate::wallet_pool::{WalletJob, WalletPool, WalletSlot};
use crate::wallet_step2::{
    enqueue_gift_step2, handle_job_failure, release_job_resources, spawn_telegram_gift_step2,
};

const QUOTE_REFRESH_BUFFER_SECS: i64 = 60;

struct PreparedTransfer {
    job: WalletJob,
    order: OrderRow,
    link: FragmentPaymentLink,
    transfer: OutTransfer,
    gift_step: i64,
}

/// Per-wallet `mpsc` worker loop packing up to 4 payout messages per `V4R2` transaction.
pub async fn run_wallet_worker(
    pool: WalletPool,
    slot: Arc<WalletSlot>,
    mut rx: mpsc::Receiver<WalletJob>,
) {
    while let Some(first) = rx.recv().await {
        let mut batch = vec![first];
        let wait_ms = pool.config.get().queue.batch_wait_ms;
        if slot.role.allows_payout() && wait_ms > 0 {
            let deadline = tokio::time::Instant::now() + Duration::from_millis(wait_ms);
            while batch.len() < MAX_V4R2_BATCH {
                match tokio::time::timeout_at(deadline, rx.recv()).await {
                    Ok(Some(next)) => batch.push(next),
                    _ => break,
                }
            }
        }
        process_wallet_batch(&pool, &slot, batch).await;
    }
}

async fn process_wallet_batch(pool: &WalletPool, slot: &Arc<WalletSlot>, jobs: Vec<WalletJob>) {
    let mut prepared = Vec::with_capacity(jobs.len());
    for job in jobs {
        match prepare_job(pool, slot, &job).await {
            Ok(Some(item)) => prepared.push(item),
            Ok(None) => release_job_resources(pool, slot, &job).await,
            Err(err) => {
                release_job_resources(pool, slot, &job).await;
                handle_job_failure(pool, &job.order_id, &err).await;
            }
        }
    }
    if !prepared.is_empty() {
        broadcast_prepared_batch(pool, slot, prepared).await;
    }
}

async fn prepare_job(
    pool: &WalletPool,
    slot: &Arc<WalletSlot>,
    job: &WalletJob,
) -> Result<Option<PreparedTransfer>, AppError> {
    let order = pool.db.get_order_by_id(&job.order_id).await?;
    if !is_valid_job_state(&order, job.is_gift_step2) {
        return Ok(None);
    }
    let session = pool
        .fragment
        .select_session(order.session_name.as_deref())
        .await?;
    let gift_step = match (job.is_gift_step2, order.product_type.as_str()) {
        (true, _) => 2,
        (false, "gift" | "telegram_gift") => 1,
        _ => 0,
    };
    let link = refresh_quote_if_needed(pool, &session, &order, job.is_gift_step2).await?;
    let mut updated_job = job.clone();
    ensure_slippage_covered(slot, &mut updated_job, link.amount_nano)?;
    let transfer = build_out_transfer(slot, &link, job.is_gift_step2)?;
    Ok(Some(PreparedTransfer {
        job: updated_job,
        order,
        link,
        transfer,
        gift_step,
    }))
}

fn is_valid_job_state(order: &OrderRow, is_gift_step2: bool) -> bool {
    if is_gift_step2 {
        order.status == OrderStatus::Queued.as_str() && order.gift_step == 1
    } else {
        (order.status == OrderStatus::Queued.as_str()
            || order.status == OrderStatus::Consolidating.as_str())
            && order.gift_step == 0
    }
}

fn build_out_transfer(
    slot: &WalletSlot,
    link: &FragmentPaymentLink,
    is_gift_step2: bool,
) -> Result<OutTransfer, AppError> {
    let dest = parse_ton_address(&link.destination)?;
    let payload = if is_gift_step2 && link.payload.is_empty() {
        Some(build_tep62_transfer_body(0, &dest, &slot.handle.address)?)
    } else {
        build_comment_payload(&link.payload)?
    };
    Ok(OutTransfer {
        destination: dest,
        amount_nano: link.amount_nano.max(0) as u64,
        bounce: true,
        payload,
    })
}

fn ensure_slippage_covered(
    slot: &WalletSlot,
    job: &mut WalletJob,
    actual_amount_nano: i64,
) -> Result<(), AppError> {
    let needed = actual_amount_nano + 15_000_000;
    if needed <= job.reserved_nano {
        return Ok(());
    }
    let extra = needed - job.reserved_nano;
    if slot.try_reserve(extra) {
        job.reserved_nano = needed;
        return Ok(());
    }
    Err(AppError::InsufficientBalance(
        "refreshed quote exceeded reserved balance".to_owned(),
    ))
}

async fn refresh_quote_if_needed(
    pool: &WalletPool,
    session: &FragmentSession,
    order: &OrderRow,
    is_gift_step2: bool,
) -> Result<FragmentPaymentLink, AppError> {
    if is_gift_step2 {
        let slug = order.gift_name.as_deref().unwrap_or_default();
        return init_gift_transfer_link(&pool.fragment, session, slug, &order.recipient).await;
    }
    if let Some(cached) = cached_payment_link(order) {
        return Ok(cached);
    }
    let pt = ProductType::parse(&order.product_type)?;
    let self_user = if pt == ProductType::TelegramGift {
        Some(tg_gifts::inspect_account(session).await?.self_username)
    } else {
        None
    };
    let recipient = self_user.as_deref().unwrap_or(&order.recipient);
    let params = PurchaseParams {
        product_type: pt,
        recipient,
        quantity: order.quantity_param.as_deref(),
        months: order.months,
        amount: order.quantity_param.as_deref(),
        gift_name: order.gift_name.as_deref(),
        hide_name: order.hide_name != 0,
    };
    init_and_get_link(&pool.fragment, session, &params).await
}

fn cached_payment_link(order: &OrderRow) -> Option<FragmentPaymentLink> {
    let now = Utc::now().timestamp();
    let (Some(dest), Some(amt), Some(payload), Some(req_id), Some(exp)) = (
        &order.payment_dest,
        order.payment_amount_nano,
        &order.payment_payload,
        &order.fragment_req_id,
        order.quote_expires_at,
    ) else {
        return None;
    };
    if exp - now < QUOTE_REFRESH_BUFFER_SECS {
        return None;
    }
    Some(FragmentPaymentLink {
        req_id: req_id.clone(),
        destination: dest.clone(),
        amount_nano: amt,
        payload: payload.clone(),
        expires_at: exp,
    })
}

async fn broadcast_prepared_batch(
    pool: &WalletPool,
    slot: &Arc<WalletSlot>,
    items: Vec<PreparedTransfer>,
) {
    let _tx_guard = slot.tx_mutex.lock().await;
    let seqno = match pool.adnl.get_seqno(&slot.handle.address).await {
        Ok(s) => s,
        Err(err) => return fail_all_prepared(pool, slot, &items, &err).await,
    };
    let (locked, signed) = match lock_and_sign(pool, slot, items, seqno).await {
        Some(pair) => pair,
        None => return,
    };
    if let Err(err) = pool.adnl.send_raw_boc(&signed.boc_bytes).await {
        error!(wallet = %slot.handle.name, boc = %signed.boc_hash, "send_raw_boc failed after lock: {err}");
    } else {
        for item in &locked {
            let _ = pool
                .db
                .mark_broadcasted(&item.order.id, &signed.boc_hash, item.gift_step)
                .await;
        }
    }
    // Always wait past valid_until + 6s before treating an unconfirmed BOC as dead.
    let wait_secs =
        (i64::from(signed.valid_until) + 6 - Utc::now().timestamp()).clamp(1, 75) as u64;
    let confirmed = pool
        .adnl
        .wait_seqno_advance(&slot.handle.address, seqno, Duration::from_secs(wait_secs))
        .await
        .ok()
        .flatten();
    let observed = pool.refresh_wallet_balance(slot).await;
    finalize_batch_confirmation(pool, slot, locked, confirmed, observed, &signed.boc_hash).await;
}

async fn lock_and_sign(
    pool: &WalletPool,
    slot: &Arc<WalletSlot>,
    items: Vec<PreparedTransfer>,
    seqno: u32,
) -> Option<(Vec<PreparedTransfer>, SignedExternalBoc)> {
    let transfers: Vec<OutTransfer> = items.iter().map(|i| i.transfer.clone()).collect();
    let mut signed = match slot.handle.build_signed_batch(seqno, &transfers) {
        Ok(s) => s,
        Err(err) => {
            fail_all_prepared(pool, slot, &items, &err).await;
            return None;
        }
    };
    let mut locked = Vec::with_capacity(items.len());
    for item in items {
        if lock_single_item(pool, slot, &item, seqno, &signed.boc_hash).await {
            locked.push(item);
        } else {
            release_job_resources(pool, slot, &item.job).await;
        }
    }
    if locked.is_empty() {
        return None;
    }
    if locked.len() < transfers.len() {
        let sub: Vec<OutTransfer> = locked.iter().map(|i| i.transfer.clone()).collect();
        signed = slot.handle.build_signed_batch(seqno, &sub).ok()?;
    }
    Some((locked, signed))
}

async fn lock_single_item(
    pool: &WalletPool,
    slot: &WalletSlot,
    item: &PreparedTransfer,
    seqno: u32,
    boc_hash: &str,
) -> bool {
    let lock = BroadcastLock {
        order_id: &item.order.id,
        wallet_name: &slot.handle.name,
        wallet_address: &slot.handle.address_str,
        seqno: i64::from(seqno),
        boc_hash,
        payment_dest: &item.link.destination,
        payment_amount_nano: item.link.amount_nano,
        payment_payload: &item.link.payload,
        fragment_req_id: &item.link.req_id,
        quote_expires_at: item.link.expires_at,
        gift_step: item.gift_step,
    };
    match pool.db.lock_for_broadcast(&lock).await {
        Ok(won) => won,
        Err(err) => {
            error!(order_id = %item.order.id, "write-ahead lock failed: {err}");
            false
        }
    }
}

async fn fail_all_prepared(
    pool: &WalletPool,
    slot: &Arc<WalletSlot>,
    items: &[PreparedTransfer],
    err: &AppError,
) {
    for item in items {
        release_job_resources(pool, slot, &item.job).await;
        handle_job_failure(pool, &item.order.id, err).await;
    }
}

async fn finalize_batch_confirmation(
    pool: &WalletPool,
    slot: &Arc<WalletSlot>,
    items: Vec<PreparedTransfer>,
    confirmed_tx: Option<String>,
    observed_balance: Option<i64>,
    boc_hash: &str,
) {
    let total_reserved: i64 = items.iter().map(|i| i.job.reserved_nano).sum();
    let total_spent: i64 = items.iter().map(|i| i.link.amount_nano).sum();
    slot.release_after_spend(total_reserved, observed_balance, total_spent);

    for item in items {
        if let Some(ref tx_id) = confirmed_tx {
            if item.gift_step == 1 && item.order.product_type == "telegram_gift" {
                spawn_telegram_gift_step2(pool, &item.order, tx_id).await;
            } else if item.gift_step == 1 {
                enqueue_gift_step2(pool, &item.order, tx_id, item.job.bound_gas_wallet).await;
            } else {
                let _ = pool
                    .db
                    .mark_confirmed(&item.order.id, tx_id, item.gift_step)
                    .await;
            }
            info!(order_id = %item.order.id, tx_id, "order TX confirmed");
        } else {
            if let Some(ref bw) = item.job.bound_gas_wallet {
                pool.release_bound_wallet_gas(bw).await;
            }
            let err = AppError::upstream("TX_CONFIRM_TIMEOUT", format!("BOC {boc_hash} timed out"));
            handle_job_failure(pool, &item.order.id, &err).await;
        }
    }
}
