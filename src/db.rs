use std::path::Path;
use std::str::FromStr;

use chrono::Utc;
use sqlx::SqlitePool;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};

use crate::db_models::{BroadcastLock, NewOrderParams, OrderRow, OrderStatus, SessionStateRow};
use crate::error::AppError;
use crate::{db_sessions, db_transitions};

#[derive(Clone)]
pub struct Db {
    pool: SqlitePool,
}

impl Db {
    /// Connects to SQLite in WAL mode and runs embedded migrations.
    pub async fn connect(path: &str) -> Result<Self, AppError> {
        if path != ":memory:"
            && let Some(parent) = Path::new(path).parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)
                .map_err(|e| AppError::Internal(format!("create db dir failed: {e}")))?;
        }
        let opts = SqliteConnectOptions::from_str(path)
            .map_err(|e| AppError::Internal(format!("invalid db path {path}: {e}")))?
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Normal)
            .busy_timeout(std::time::Duration::from_secs(5));
        let pool = SqlitePoolOptions::new()
            .max_connections(8)
            .connect_with(opts)
            .await
            .map_err(|e| AppError::Internal(format!("sqlite connect failed: {e}")))?;
        sqlx::migrate!("./migrations")
            .run(&pool)
            .await
            .map_err(|e| AppError::Internal(format!("sqlite migration failed: {e}")))?;
        Ok(Self { pool })
    }

    /// Atomically inserts an order or returns the existing row if `idempotency_key` collides.
    pub async fn insert_order_idempotent(
        &self,
        p: &NewOrderParams,
    ) -> Result<(OrderRow, bool), AppError> {
        let affected = db_transitions::execute_insert_order(&self.pool, p).await?;
        if affected == 1 {
            return Ok((self.get_order_by_id(&p.id).await?, true));
        }
        if let Some(ref key) = p.idempotency_key
            && let Some(existing) = self.get_order_by_idempotency_key(key).await?
        {
            return Ok((existing, false));
        }
        Err(AppError::Conflict("order already exists".to_owned()))
    }

    pub async fn get_order_by_id(&self, id: &str) -> Result<OrderRow, AppError> {
        sqlx::query_as::<_, OrderRow>("SELECT * FROM orders WHERE id = ?")
            .bind(id)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| AppError::Internal(format!("query order failed: {e}")))?
            .ok_or_else(|| AppError::NotFound(format!("order {id} not found")))
    }

    pub async fn get_order_by_idempotency_key(
        &self,
        key: &str,
    ) -> Result<Option<OrderRow>, AppError> {
        sqlx::query_as::<_, OrderRow>("SELECT * FROM orders WHERE idempotency_key = ?")
            .bind(key)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| AppError::Internal(format!("query idempotency failed: {e}")))
    }

    pub async fn list_orders(&self, limit: i64, offset: i64) -> Result<Vec<OrderRow>, AppError> {
        sqlx::query_as::<_, OrderRow>(
            "SELECT * FROM orders ORDER BY created_at DESC LIMIT ? OFFSET ?",
        )
        .bind(limit)
        .bind(offset)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| AppError::Internal(format!("list orders failed: {e}")))
    }

    pub async fn set_order_status(&self, id: &str, status: OrderStatus) -> Result<(), AppError> {
        let now = Utc::now().to_rfc3339();
        sqlx::query("UPDATE orders SET status = ?, updated_at = ? WHERE id = ?")
            .bind(status.as_str())
            .bind(now)
            .bind(id)
            .execute(&self.pool)
            .await
            .map_err(|e| AppError::Internal(format!("set status failed: {e}")))?;
        Ok(())
    }

    pub async fn claim_order_for_dispatch(
        &self,
        id: &str,
        from: OrderStatus,
    ) -> Result<bool, AppError> {
        db_transitions::claim_order_for_dispatch(&self.pool, id, from).await
    }

    pub async fn lock_for_broadcast(&self, lock: &BroadcastLock<'_>) -> Result<bool, AppError> {
        db_transitions::lock_for_broadcast(&self.pool, lock).await
    }

    pub async fn lock_tg_gift_sending(
        &self,
        id: &str,
        from: OrderStatus,
    ) -> Result<bool, AppError> {
        db_transitions::lock_tg_gift_sending(&self.pool, id, from).await
    }

    pub async fn set_status_if(
        &self,
        id: &str,
        from: OrderStatus,
        to: OrderStatus,
    ) -> Result<bool, AppError> {
        let now = Utc::now().to_rfc3339();
        let res =
            sqlx::query("UPDATE orders SET status = ?, updated_at = ? WHERE id = ? AND status = ?")
                .bind(to.as_str())
                .bind(now)
                .bind(id)
                .bind(from.as_str())
                .execute(&self.pool)
                .await
                .map_err(|e| AppError::Internal(format!("conditional set status failed: {e}")))?;
        Ok(res.rows_affected() == 1)
    }

    pub async fn mark_step1_confirmed(&self, id: &str, tx_id: &str) -> Result<(), AppError> {
        db_transitions::mark_step1_confirmed(&self.pool, id, tx_id).await
    }

    pub async fn mark_broadcasted(
        &self,
        id: &str,
        tx_id: &str,
        gift_step: i64,
    ) -> Result<(), AppError> {
        db_transitions::update_tx_status(&self.pool, id, OrderStatus::Broadcasted, tx_id, gift_step)
            .await
    }

    pub async fn mark_confirmed(
        &self,
        id: &str,
        tx_id: &str,
        gift_step: i64,
    ) -> Result<(), AppError> {
        db_transitions::update_tx_status(&self.pool, id, OrderStatus::Confirmed, tx_id, gift_step)
            .await
    }

    pub async fn mark_retry_or_failed(
        &self,
        id: &str,
        status: OrderStatus,
        code: &str,
        msg: &str,
    ) -> Result<(), AppError> {
        db_transitions::mark_retry_or_failed(&self.pool, id, status, code, msg).await
    }

    /// Atomically cancels an order if it is in `pending_funds` or `pending_retry`.
    pub async fn cancel_order(&self, id: &str) -> Result<OrderRow, AppError> {
        let now = Utc::now().to_rfc3339();
        let res = sqlx::query(
            "UPDATE orders SET status = 'cancelled', updated_at = ?
             WHERE id = ? AND status IN ('pending_funds', 'pending_retry')",
        )
        .bind(now)
        .bind(id)
        .execute(&self.pool)
        .await
        .map_err(|e| AppError::Internal(format!("cancel order failed: {e}")))?;
        if res.rows_affected() == 1 {
            return self.get_order_by_id(id).await;
        }
        let existing = self.get_order_by_id(id).await?;
        Err(AppError::Conflict(format!(
            "order {id} cannot be cancelled in status '{}'",
            existing.status
        )))
    }

    pub async fn list_by_status(&self, status: OrderStatus) -> Result<Vec<OrderRow>, AppError> {
        sqlx::query_as::<_, OrderRow>(
            "SELECT * FROM orders WHERE status = ? ORDER BY created_at ASC",
        )
        .bind(status.as_str())
        .fetch_all(&self.pool)
        .await
        .map_err(|e| AppError::Internal(format!("list by status failed: {e}")))
    }

    pub async fn expire_stale_pending(&self, now_ts: i64) -> Result<Vec<OrderRow>, AppError> {
        db_transitions::expire_stale_pending(&self.pool, now_ts).await
    }

    pub async fn load_session_state(
        &self,
        name: &str,
    ) -> Result<Option<SessionStateRow>, AppError> {
        db_sessions::load_session_state(&self.pool, name).await
    }

    pub async fn upsert_session_cookies(&self, name: &str, json: &str) -> Result<(), AppError> {
        db_sessions::upsert_session_cookies(&self.pool, name, json).await
    }

    pub async fn upsert_session_hash(
        &self,
        name: &str,
        json: &str,
        hash: &str,
        fetched_at: i64,
    ) -> Result<(), AppError> {
        db_sessions::upsert_session_hash(&self.pool, name, json, hash, fetched_at).await
    }

    pub async fn load_ton_proof_token(
        &self,
        s: &str,
        addr: &str,
    ) -> Result<Option<String>, AppError> {
        db_sessions::load_ton_proof_token(&self.pool, s, addr).await
    }

    pub async fn upsert_ton_proof_token(
        &self,
        s: &str,
        addr: &str,
        tok: &str,
    ) -> Result<(), AppError> {
        db_sessions::upsert_ton_proof_token(&self.pool, s, addr, tok).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db_models::ProductType;

    #[tokio::test]
    async fn atomic_idempotent_insert_and_claim() -> Result<(), Box<dyn std::error::Error>> {
        let db = Db::connect(":memory:").await?;
        let params = NewOrderParams {
            id: "ord-1".to_owned(),
            idempotency_key: Some("idem-1".to_owned()),
            product_type: ProductType::Stars,
            recipient: "durov".to_owned(),
            item_name: "100 Stars".to_owned(),
            item_quantity: 100,
            item_price_nano: 1_000_000_000,
            gas_fee_nano: 20_000_000,
            quantity_param: Some("100".to_owned()),
            months: None,
            gift_name: None,
            hide_name: true,
            status: OrderStatus::PendingFunds,
            session_name: Some("uk-main".to_owned()),
            payment_dest: None,
            payment_amount_nano: None,
            payment_payload: None,
            fragment_req_id: None,
            quote_expires_at: None,
            expires_at: Some(9_999_999_999),
        };
        let (row1, created1) = db.insert_order_idempotent(&params).await?;
        assert!(created1);
        let mut dup = params;
        dup.id = "ord-2".to_owned();
        let (row2, created2) = db.insert_order_idempotent(&dup).await?;
        assert!(!created2);
        assert_eq!(row1.id, row2.id);

        assert!(
            db.claim_order_for_dispatch("ord-1", OrderStatus::PendingFunds)
                .await?
        );
        assert!(
            !db.claim_order_for_dispatch("ord-1", OrderStatus::PendingFunds)
                .await?
        );
        assert!(db.cancel_order("ord-1").await.is_err());
        Ok(())
    }
}
