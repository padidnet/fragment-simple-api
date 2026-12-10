use chrono::Utc;
use sqlx::SqlitePool;

use crate::db_models::SessionStateRow;
use crate::error::AppError;

pub async fn load_session_state(
    pool: &SqlitePool,
    name: &str,
) -> Result<Option<SessionStateRow>, AppError> {
    sqlx::query_as::<_, SessionStateRow>("SELECT * FROM session_state WHERE session_name = ?")
        .bind(name)
        .fetch_optional(pool)
        .await
        .map_err(|e| AppError::Internal(format!("load session state failed: {e}")))
}

pub async fn upsert_session_cookies(
    pool: &SqlitePool,
    name: &str,
    cookies_json: &str,
) -> Result<(), AppError> {
    let now = Utc::now().to_rfc3339();
    sqlx::query(
        "INSERT INTO session_state (session_name, cookies_json, updated_at)
         VALUES (?, ?, ?)
         ON CONFLICT(session_name) DO UPDATE SET
            cookies_json = excluded.cookies_json, updated_at = excluded.updated_at",
    )
    .bind(name)
    .bind(cookies_json)
    .bind(now)
    .execute(pool)
    .await
    .map_err(|e| AppError::Internal(format!("upsert cookies failed: {e}")))?;
    Ok(())
}

pub async fn upsert_session_hash(
    pool: &SqlitePool,
    name: &str,
    cookies_json: &str,
    api_hash: &str,
    fetched_at: i64,
) -> Result<(), AppError> {
    let now = Utc::now().to_rfc3339();
    sqlx::query(
        "INSERT INTO session_state (session_name, cookies_json, api_hash, hash_fetched_at, updated_at)
         VALUES (?, ?, ?, ?, ?)
         ON CONFLICT(session_name) DO UPDATE SET
            api_hash = excluded.api_hash,
            hash_fetched_at = excluded.hash_fetched_at,
            updated_at = excluded.updated_at",
    )
    .bind(name)
    .bind(cookies_json)
    .bind(api_hash)
    .bind(fetched_at)
    .bind(now)
    .execute(pool)
    .await
    .map_err(|e| AppError::Internal(format!("upsert session hash failed: {e}")))?;
    Ok(())
}

pub async fn load_ton_proof_token(
    pool: &SqlitePool,
    session_name: &str,
    wallet_address: &str,
) -> Result<Option<String>, AppError> {
    let row: Option<(String,)> = sqlx::query_as(
        "SELECT stel_ton_token FROM ton_proof_tokens
         WHERE session_name = ? AND wallet_address = ?",
    )
    .bind(session_name)
    .bind(wallet_address)
    .fetch_optional(pool)
    .await
    .map_err(|e| AppError::Internal(format!("load ton_proof failed: {e}")))?;
    Ok(row.map(|(t,)| t))
}

pub async fn upsert_ton_proof_token(
    pool: &SqlitePool,
    session_name: &str,
    wallet_address: &str,
    token: &str,
) -> Result<(), AppError> {
    let now = Utc::now().to_rfc3339();
    sqlx::query(
        "INSERT INTO ton_proof_tokens (session_name, wallet_address, stel_ton_token, updated_at)
         VALUES (?, ?, ?, ?)
         ON CONFLICT(session_name, wallet_address) DO UPDATE SET
            stel_ton_token = excluded.stel_ton_token, updated_at = excluded.updated_at",
    )
    .bind(session_name)
    .bind(wallet_address)
    .bind(token)
    .bind(now)
    .execute(pool)
    .await
    .map_err(|e| AppError::Internal(format!("upsert ton_proof failed: {e}")))?;
    Ok(())
}
