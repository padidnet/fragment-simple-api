use chrono::Utc;
use sqlx::SqlitePool;

use crate::db_models::{BroadcastLock, NewOrderParams, OrderRow, OrderStatus};
use crate::error::AppError;

pub async fn execute_insert_order(pool: &SqlitePool, p: &NewOrderParams) -> Result<u64, AppError> {
    let now = Utc::now().to_rfc3339();
    let sql = "INSERT OR IGNORE INTO orders (
        id, idempotency_key, product_type, recipient, item_name, item_quantity,
        item_price_nano, gas_fee_nano, quantity_param, months, gift_name, hide_name,
        status, session_name, payment_dest, payment_amount_nano, payment_payload,
        fragment_req_id, quote_expires_at, created_at, updated_at, expires_at
    ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)";
    let res = sqlx::query(sql)
        .bind(&p.id)
        .bind(&p.idempotency_key)
        .bind(p.product_type.as_str())
        .bind(&p.recipient)
        .bind(&p.item_name)
        .bind(p.item_quantity)
        .bind(p.item_price_nano)
        .bind(p.gas_fee_nano)
        .bind(&p.quantity_param)
        .bind(p.months)
        .bind(&p.gift_name)
        .bind(i64::from(p.hide_name))
        .bind(p.status.as_str())
        .bind(&p.session_name)
        .bind(&p.payment_dest)
        .bind(p.payment_amount_nano)
        .bind(&p.payment_payload)
        .bind(&p.fragment_req_id)
        .bind(p.quote_expires_at)
        .bind(&now)
        .bind(&now)
        .bind(p.expires_at)
        .execute(pool)
        .await
        .map_err(|e| AppError::Internal(format!("insert order failed: {e}")))?;
    Ok(res.rows_affected())
}

/// Atomically claims an order for worker dispatch (`allowed_from` -> `queued`).
pub async fn claim_order_for_dispatch(
    pool: &SqlitePool,
    id: &str,
    from: OrderStatus,
) -> Result<bool, AppError> {
    let now = Utc::now().to_rfc3339();
    let res = sqlx::query(
        "UPDATE orders SET status = 'queued', updated_at = ? WHERE id = ? AND status = ?",
    )
    .bind(now)
    .bind(id)
    .bind(from.as_str())
    .execute(pool)
    .await
    .map_err(|e| AppError::Internal(format!("claim order failed: {e}")))?;
    Ok(res.rows_affected() == 1)
}

/// Write-ahead lock persisted atomically before external `V4R2` BOC broadcast.
/// Returns `true` only if the order was still in `queued` or `consolidating`.
pub async fn lock_for_broadcast(
    pool: &SqlitePool,
    lock: &BroadcastLock<'_>,
) -> Result<bool, AppError> {
    let now = Utc::now().to_rfc3339();
    let sql = "UPDATE orders SET
        status = 'broadcasting',
        wallet_name = ?, wallet_address = ?, seqno = ?, boc_hash = ?,
        payment_dest = ?, payment_amount_nano = ?, payment_payload = ?,
        fragment_req_id = ?, quote_expires_at = ?, gift_step = ?, updated_at = ?
        WHERE id = ? AND status IN ('queued', 'consolidating')";
    let res = sqlx::query(sql)
        .bind(lock.wallet_name)
        .bind(lock.wallet_address)
        .bind(lock.seqno)
        .bind(lock.boc_hash)
        .bind(lock.payment_dest)
        .bind(lock.payment_amount_nano)
        .bind(lock.payment_payload)
        .bind(lock.fragment_req_id)
        .bind(lock.quote_expires_at)
        .bind(lock.gift_step)
        .bind(now)
        .bind(lock.order_id)
        .execute(pool)
        .await
        .map_err(|e| AppError::Internal(format!("lock broadcast failed: {e}")))?;
    Ok(res.rows_affected() == 1)
}

pub async fn lock_tg_gift_sending(
    pool: &SqlitePool,
    id: &str,
    from: OrderStatus,
) -> Result<bool, AppError> {
    let now = Utc::now().to_rfc3339();
    let res = sqlx::query(
        "UPDATE orders SET status = 'broadcasting', gift_step = 2, updated_at = ?
         WHERE id = ? AND status = ?",
    )
    .bind(now)
    .bind(id)
    .bind(from.as_str())
    .execute(pool)
    .await
    .map_err(|e| AppError::Internal(format!("lock tg gift failed: {e}")))?;
    Ok(res.rows_affected() == 1)
}

pub async fn mark_step1_confirmed(
    pool: &SqlitePool,
    id: &str,
    tx_id: &str,
) -> Result<(), AppError> {
    let now = Utc::now().to_rfc3339();
    sqlx::query(
        "UPDATE orders SET status = 'step1_confirmed', ton_tx_id = ?,
         gift_buy_tx_id = ?, gift_step = 1, updated_at = ? WHERE id = ?",
    )
    .bind(tx_id)
    .bind(tx_id)
    .bind(now)
    .bind(id)
    .execute(pool)
    .await
    .map_err(|e| AppError::Internal(format!("mark step1 confirmed failed: {e}")))?;
    Ok(())
}

pub async fn update_tx_status(
    pool: &SqlitePool,
    id: &str,
    status: OrderStatus,
    tx_id: &str,
    gift_step: i64,
) -> Result<(), AppError> {
    let now = Utc::now().to_rfc3339();
    let (buy_id, xfer_id) = match gift_step {
        1 => (Some(tx_id), None),
        2 => (None, Some(tx_id)),
        _ => (None, None),
    };
    let sql = "UPDATE orders SET status = ?, ton_tx_id = ?,
        gift_buy_tx_id = COALESCE(?, gift_buy_tx_id),
        gift_transfer_tx_id = COALESCE(?, gift_transfer_tx_id),
        updated_at = ? WHERE id = ?";
    sqlx::query(sql)
        .bind(status.as_str())
        .bind(tx_id)
        .bind(buy_id)
        .bind(xfer_id)
        .bind(now)
        .bind(id)
        .execute(pool)
        .await
        .map_err(|e| AppError::Internal(format!("update tx status failed: {e}")))?;
    Ok(())
}

pub async fn mark_retry_or_failed(
    pool: &SqlitePool,
    id: &str,
    status: OrderStatus,
    code: &str,
    msg: &str,
) -> Result<(), AppError> {
    let now = Utc::now().to_rfc3339();
    sqlx::query(
        "UPDATE orders SET status = ?, retry_count = retry_count + 1,
         error_code = ?, error_message = ?, updated_at = ? WHERE id = ?",
    )
    .bind(status.as_str())
    .bind(code)
    .bind(msg)
    .bind(now)
    .bind(id)
    .execute(pool)
    .await
    .map_err(|e| AppError::Internal(format!("mark retry/failed failed: {e}")))?;
    Ok(())
}

pub async fn expire_stale_pending(
    pool: &SqlitePool,
    now_ts: i64,
) -> Result<Vec<OrderRow>, AppError> {
    let candidates = sqlx::query_as::<_, OrderRow>(
        "SELECT * FROM orders WHERE status IN ('pending_funds', 'pending_retry')
         AND expires_at IS NOT NULL AND expires_at <= ?",
    )
    .bind(now_ts)
    .fetch_all(pool)
    .await
    .map_err(|e| AppError::Internal(format!("query stale pending failed: {e}")))?;
    let now = Utc::now().to_rfc3339();
    let mut expired = Vec::new();
    for row in candidates {
        let res = sqlx::query(
            "UPDATE orders SET status = 'failed', error_code = 'PENDING_TTL_EXPIRED',
             error_message = 'order expired waiting for funds', updated_at = ?
             WHERE id = ? AND status IN ('pending_funds', 'pending_retry')",
        )
        .bind(&now)
        .bind(&row.id)
        .execute(pool)
        .await
        .map_err(|e| AppError::Internal(format!("expire pending failed: {e}")))?;
        if res.rows_affected() == 1 {
            expired.push(row);
        }
    }
    Ok(expired)
}
