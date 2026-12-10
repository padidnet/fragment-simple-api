use axum::Json;
use axum::extract::{Path, Query, State};

use crate::error::AppError;
use crate::route_types::{CancelResponse, HistoryQuery, HistoryResponse, TransactionDto};
use crate::routes::AppState;

pub async fn get_history(
    State(state): State<AppState>,
    Query(q): Query<HistoryQuery>,
) -> Result<Json<HistoryResponse>, AppError> {
    let limit = q.limit.unwrap_or(50).clamp(1, 200);
    let offset = q.offset.unwrap_or(0).max(0);
    let rows = state.db.list_orders(limit, offset).await?;
    Ok(Json(HistoryResponse {
        transactions: rows.into_iter().map(TransactionDto::from).collect(),
        limit,
        offset,
    }))
}

pub async fn get_tx_by_id(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<TransactionDto>, AppError> {
    let row = state.db.get_order_by_id(&id).await?;
    Ok(Json(TransactionDto::from(row)))
}

pub async fn get_tx_by_idempotency(
    State(state): State<AppState>,
    Path(key): Path<String>,
) -> Result<Json<TransactionDto>, AppError> {
    let row = state
        .db
        .get_order_by_idempotency_key(&key)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("order for key '{key}' not found")))?;
    Ok(Json(TransactionDto::from(row)))
}

pub async fn cancel_by_id(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<CancelResponse>, AppError> {
    let updated = state.db.cancel_order(&id).await?;
    Ok(Json(CancelResponse {
        transaction_id: updated.id,
        status: updated.status,
        cancelled: true,
    }))
}

pub async fn cancel_by_idempotency(
    State(state): State<AppState>,
    Path(key): Path<String>,
) -> Result<Json<CancelResponse>, AppError> {
    let existing = state
        .db
        .get_order_by_idempotency_key(&key)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("order for key '{key}' not found")))?;
    let updated = state.db.cancel_order(&existing.id).await?;
    Ok(Json(CancelResponse {
        transaction_id: updated.id,
        status: updated.status,
        cancelled: true,
    }))
}
