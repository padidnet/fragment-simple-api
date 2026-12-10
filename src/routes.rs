use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Query, Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::routing::{get, post};
use axum::{Json, Router};
use subtle::ConstantTimeEq;
use tokio::sync::Notify;
use tower_http::cors::CorsLayer;
use tower_http::timeout::TimeoutLayer;
use tower_http::trace::TraceLayer;

use crate::config::{ConfigHolder, nano_to_ton};
use crate::db::Db;
use crate::db_models::ProductType;
use crate::error::AppError;
use crate::fragment::FragmentManager;
use crate::fragment_products::{PurchaseParams, quote_price, search_product};
use crate::route_types::{
    BalanceResponse, HealthResponse, PriceQuery, PriceResponse, SearchRequest, SearchResponse,
    WalletBalanceDto,
};
use crate::routes_history::{
    cancel_by_id, cancel_by_idempotency, get_history, get_tx_by_id, get_tx_by_idempotency,
};
use crate::routes_purchase::post_purchase;
use crate::ton_adnl::AdnlPool;
use crate::wallet_pool::WalletPool;

#[derive(Clone)]
pub struct AppState {
    pub config: ConfigHolder,
    pub db: Db,
    pub adnl: AdnlPool,
    pub fragment: FragmentManager,
    pub pool: WalletPool,
    pub wake_poller: Arc<Notify>,
}

/// Builds the Axum router with unauthenticated `/health` and secret-protected `/api/*`.
pub fn build_router(state: AppState) -> Router {
    let api_routes = Router::new()
        .route("/balance", get(get_balance))
        .route("/search", post(post_search))
        .route("/prices", get(get_prices))
        .route("/prices/list", get(get_prices_list))
        .route("/purchase", post(post_purchase))
        .route("/purchase/history", get(get_history))
        .route("/purchase/transaction/{id}", get(get_tx_by_id))
        .route(
            "/purchase/by-idempotency-key/{key}",
            get(get_tx_by_idempotency),
        )
        .route("/purchase/transaction/{id}/cancel", post(cancel_by_id))
        .route(
            "/purchase/by-idempotency-key/{key}/cancel",
            post(cancel_by_idempotency),
        )
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            require_api_secret,
        ));

    Router::new()
        .route("/health", get(get_health))
        .nest("/api", api_routes)
        .layer(TraceLayer::new_for_http())
        .layer(TimeoutLayer::with_status_code(
            StatusCode::REQUEST_TIMEOUT,
            Duration::from_secs(30),
        ))
        .layer(CorsLayer::permissive())
        .with_state(state)
}

async fn require_api_secret(
    State(state): State<AppState>,
    req: Request,
    next: Next,
) -> Result<Response, AppError> {
    let provided = extract_secret(req.headers()).ok_or(AppError::Unauthorized)?;
    let expected = state.config.get().server.secret.clone();
    if !constant_time_eq(provided.as_bytes(), expected.as_bytes()) {
        return Err(AppError::Unauthorized);
    }
    Ok(next.run(req).await)
}

fn extract_secret(headers: &HeaderMap) -> Option<&str> {
    if let Some(val) = headers.get("x-api-key").and_then(|v| v.to_str().ok()) {
        return Some(val.trim());
    }
    headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .map(str::trim)
}

#[must_use]
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && bool::from(a.ct_eq(b))
}

async fn get_health(State(state): State<AppState>) -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok",
        adnl_connected: state.adnl.health_check().await,
        active_sessions: state.fragment.active_count().await,
        active_wallets: state.pool.active_count().await,
    })
}

async fn get_balance(State(state): State<AppState>) -> Json<BalanceResponse> {
    state.pool.refresh_all_balances().await;
    let slots = state.pool.slots_snapshot().await;
    let mut total_nano = 0_i64;
    let mut wallets = Vec::with_capacity(slots.len());
    for s in slots {
        let (on_chain, reserved, spendable) = s.balance_snapshot();
        total_nano += on_chain;
        wallets.push(WalletBalanceDto {
            name: s.handle.name.clone(),
            address: s.handle.address_str.clone(),
            role: format!("{:?}", s.role).to_ascii_lowercase(),
            pool: s.pool,
            balance_ton: nano_to_ton(on_chain),
            spendable_ton: nano_to_ton(spendable),
            reserved_ton: nano_to_ton(reserved),
            reserve_ton: nano_to_ton(s.reserve_nano),
        });
    }
    Json(BalanceResponse {
        mainnet_balance: nano_to_ton(total_nano),
        wallets,
    })
}

async fn post_search(
    State(state): State<AppState>,
    Json(req): Json<SearchRequest>,
) -> Result<Json<SearchResponse>, AppError> {
    let pt = ProductType::parse(&req.product_type)?;
    let session = state.fragment.select_session(None).await?;
    let qty = req.quantity.as_deref().or(req.amount.as_deref());
    let (found, gift_found) =
        search_product(&state.fragment, &session, pt, &req.query, qty, req.months).await?;
    Ok(Json(SearchResponse {
        ok: true,
        found,
        gift_found,
    }))
}

async fn get_prices(
    State(state): State<AppState>,
    Query(q): Query<PriceQuery>,
) -> Result<Json<PriceResponse>, AppError> {
    let pt = ProductType::parse(&q.product_type)?;
    let session = state.fragment.select_session(None).await?;
    let params = PurchaseParams {
        product_type: pt,
        recipient: "telegram",
        quantity: q.quantity.as_deref(),
        months: q.months,
        amount: q.amount.as_deref(),
        gift_name: q.gift_name.as_deref(),
        hide_name: true,
    };
    let quote = quote_price(&state.fragment, &session, &params).await?;
    Ok(Json(PriceResponse {
        currency: "TON",
        product_type: pt.as_str().to_owned(),
        item_name: quote.item_name,
        price: nano_to_ton(quote.price_nano),
        gas_fee: nano_to_ton(quote.gas_fee_nano),
        total: nano_to_ton(quote.price_nano + quote.gas_fee_nano),
    }))
}

async fn get_prices_list(
    State(state): State<AppState>,
) -> Result<Json<Vec<PriceResponse>>, AppError> {
    let session = state.fragment.select_session(None).await?;
    let presets = [
        (ProductType::Stars, Some("100"), None),
        (ProductType::Stars, Some("500"), None),
        (ProductType::Premium, None, Some(3_i64)),
        (ProductType::Premium, None, Some(6_i64)),
        (ProductType::Premium, None, Some(12_i64)),
    ];
    let mut out = Vec::with_capacity(presets.len());
    for (pt, qty, months) in presets {
        let params = PurchaseParams {
            product_type: pt,
            recipient: "telegram",
            quantity: qty,
            months,
            amount: None,
            gift_name: None,
            hide_name: true,
        };
        if let Ok(q) = quote_price(&state.fragment, &session, &params).await {
            out.push(PriceResponse {
                currency: "TON",
                product_type: pt.as_str().to_owned(),
                item_name: q.item_name,
                price: nano_to_ton(q.price_nano),
                gas_fee: nano_to_ton(q.gas_fee_nano),
                total: nano_to_ton(q.price_nano + q.gas_fee_nano),
            });
        }
    }
    Ok(Json(out))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constant_time_secret_comparison() {
        assert!(constant_time_eq(b"sk_live_123", b"sk_live_123"));
        assert!(!constant_time_eq(b"sk_live_123", b"sk_live_124"));
        assert!(!constant_time_eq(b"short", b"longer"));
    }
}
