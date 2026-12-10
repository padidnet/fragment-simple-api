use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use chrono::Utc;
use uuid::Uuid;

use crate::db_models::{NewOrderParams, OrderRow, OrderStatus, ProductType};
use crate::error::AppError;
use crate::fragment::FragmentSession;
use crate::fragment_products::{
    FragmentPaymentLink, PurchaseParams, describe_item, init_and_get_link,
};
use crate::route_types::{PurchaseRequest, TransactionDto};
use crate::routes::AppState;
use crate::tg_gifts;

pub async fn post_purchase(
    State(state): State<AppState>,
    Json(req): Json<PurchaseRequest>,
) -> Result<Response, AppError> {
    if let Some(ref key) = req.idempotency_key
        && let Some(existing) = state.db.get_order_by_idempotency_key(key).await?
    {
        return Ok((StatusCode::OK, Json(TransactionDto::from(existing))).into_response());
    }
    let pt = ProductType::parse(&req.product_type)?;
    let hide_name = req
        .hide_name
        .unwrap_or_else(|| state.config.get().server.default_anonymous);
    if pt == ProductType::TelegramGift {
        return handle_telegram_gift_purchase(&state, req, hide_name).await;
    }
    let session = state.fragment.select_session(None).await?;
    let bound_gas = if pt == ProductType::Gift {
        Some(
            state
                .pool
                .reserve_bound_wallet_gas(&session.cfg.name)
                .await?,
        )
    } else {
        None
    };
    let res = create_quote_and_insert(&state, &session, req, pt, hide_name).await;
    match res {
        Ok((order, true)) => dispatch_or_pend(&state, order, bound_gas).await,
        Ok((existing, false)) => {
            if let Some(bw) = bound_gas {
                state.pool.release_bound_wallet_gas(&bw).await;
            }
            Ok((StatusCode::OK, Json(TransactionDto::from(existing))).into_response())
        }
        Err(err) => {
            if let Some(bw) = bound_gas {
                state.pool.release_bound_wallet_gas(&bw).await;
            }
            Err(err)
        }
    }
}

async fn handle_telegram_gift_purchase(
    state: &AppState,
    req: PurchaseRequest,
    hide_name: bool,
) -> Result<Response, AppError> {
    let session = state.fragment.select_mtproto_session().await?;
    let gift_q = req
        .gift_name
        .as_deref()
        .or(req.quantity.as_deref())
        .ok_or_else(|| {
            AppError::bad_request(
                "MISSING_GIFT_NAME",
                "gift_name is required for telegram_gift",
            )
        })?;
    let gift = tg_gifts::find_star_gift(&session, gift_q).await?;
    if gift.sold_out {
        return Err(AppError::unprocessable(
            "GIFT_SOLD_OUT",
            "Star Gift is sold out",
        ));
    }
    tg_gifts::validate_recipient(&session, &req.recipient).await?;
    let _stars_guard = session.tg_stars_lock.lock().await;
    let acct = tg_gifts::inspect_account(&session).await?;
    if acct.stars_balance >= gift.stars {
        return fulfill_direct_telegram_gift(state, &session, req, gift, hide_name).await;
    }
    queue_topup_telegram_gift(
        state,
        &session,
        req,
        gift,
        &acct.self_username,
        acct.stars_balance,
        hide_name,
    )
    .await
}

async fn fulfill_direct_telegram_gift(
    state: &AppState,
    session: &FragmentSession,
    req: PurchaseRequest,
    gift: tg_gifts::StarGiftInfo,
    hide_name: bool,
) -> Result<Response, AppError> {
    let ttl = state.config.get().queue.pending_ttl_sec as i64;
    let params = build_tg_order_params(
        req.clone(),
        &session.cfg.name,
        &gift,
        None,
        None,
        hide_name,
        ttl,
    );
    let (order, created) = state.db.insert_order_idempotent(&params).await?;
    if !created {
        return Ok((StatusCode::OK, Json(TransactionDto::from(order))).into_response());
    }
    if !state
        .db
        .lock_tg_gift_sending(&order.id, OrderStatus::Queued)
        .await?
    {
        let latest = state.db.get_order_by_id(&order.id).await?;
        return Ok((StatusCode::OK, Json(TransactionDto::from(latest))).into_response());
    }
    match tg_gifts::send_star_gift(session, &req.recipient, gift.gift_id, hide_name).await {
        Ok(tx_id) => {
            state.db.mark_confirmed(&order.id, &tx_id, 2).await?;
            let confirmed = state.db.get_order_by_id(&order.id).await?;
            Ok((StatusCode::CREATED, Json(TransactionDto::from(confirmed))).into_response())
        }
        Err(err) => {
            let _ = state
                .db
                .mark_retry_or_failed(&order.id, OrderStatus::Failed, err.code(), &err.to_string())
                .await;
            Err(err)
        }
    }
}

async fn queue_topup_telegram_gift(
    state: &AppState,
    session: &FragmentSession,
    req: PurchaseRequest,
    gift: tg_gifts::StarGiftInfo,
    self_username: &str,
    stars_balance: i64,
    hide_name: bool,
) -> Result<Response, AppError> {
    let deficit = (gift.stars - stars_balance).max(50).to_string();
    let stars_params = PurchaseParams {
        product_type: ProductType::Stars,
        recipient: self_username,
        quantity: Some(&deficit),
        months: None,
        amount: None,
        gift_name: None,
        hide_name,
    };
    let link = init_and_get_link(&state.fragment, session, &stars_params).await?;
    let ttl = state.config.get().queue.pending_ttl_sec as i64;
    let params = build_tg_order_params(
        req,
        &session.cfg.name,
        &gift,
        Some(deficit),
        Some(link),
        hide_name,
        ttl,
    );
    let (order, created) = state.db.insert_order_idempotent(&params).await?;
    if !created {
        return Ok((StatusCode::OK, Json(TransactionDto::from(order))).into_response());
    }
    dispatch_or_pend(state, order, None).await
}

fn build_tg_order_params(
    req: PurchaseRequest,
    session_name: &str,
    gift: &tg_gifts::StarGiftInfo,
    deficit: Option<String>,
    link: Option<FragmentPaymentLink>,
    hide_name: bool,
    ttl: i64,
) -> NewOrderParams {
    let (price_nano, gas_nano, dest, amt, payload, req_id, exp) = match link {
        Some(l) => (
            l.amount_nano,
            15_000_000,
            Some(l.destination),
            Some(l.amount_nano),
            Some(l.payload),
            Some(l.req_id),
            Some(l.expires_at),
        ),
        None => (0, 0, None, None, None, None, None),
    };
    NewOrderParams {
        id: Uuid::new_v4().to_string(),
        idempotency_key: req.idempotency_key,
        product_type: ProductType::TelegramGift,
        recipient: req.recipient,
        item_name: format!("Telegram Star Gift ({})", gift.gift_id),
        item_quantity: 1,
        item_price_nano: price_nano,
        gas_fee_nano: gas_nano,
        quantity_param: deficit,
        months: Some(gift.stars),
        gift_name: Some(gift.gift_id.to_string()),
        hide_name,
        status: OrderStatus::Queued,
        session_name: Some(session_name.to_owned()),
        payment_dest: dest,
        payment_amount_nano: amt,
        payment_payload: payload,
        fragment_req_id: req_id,
        quote_expires_at: exp,
        expires_at: Some(Utc::now().timestamp() + ttl),
    }
}

async fn create_quote_and_insert(
    state: &AppState,
    session: &FragmentSession,
    req: PurchaseRequest,
    pt: ProductType,
    hide_name: bool,
) -> Result<(OrderRow, bool), AppError> {
    let (link, meta) = {
        let params = PurchaseParams {
            product_type: pt,
            recipient: &req.recipient,
            quantity: req.quantity.as_deref(),
            months: req.months,
            amount: req.amount.as_deref(),
            gift_name: req.gift_name.as_deref(),
            hide_name,
        };
        let link = init_and_get_link(&state.fragment, session, &params).await?;
        let (item_name, item_quantity) = describe_item(&params);
        (link, (item_name, item_quantity, hide_name))
    };
    let ttl = state.config.get().queue.pending_ttl_sec as i64;
    let new_order = build_new_order(req, pt, meta, &session.cfg.name, link, ttl);
    state.db.insert_order_idempotent(&new_order).await
}

fn build_new_order(
    req: PurchaseRequest,
    pt: ProductType,
    meta: (String, i64, bool),
    session_name: &str,
    link: FragmentPaymentLink,
    ttl: i64,
) -> NewOrderParams {
    let (item_name, item_quantity, hide_name) = meta;
    let gas_fee_nano = if pt == ProductType::Gift {
        80_000_000
    } else {
        15_000_000
    };
    NewOrderParams {
        id: Uuid::new_v4().to_string(),
        idempotency_key: req.idempotency_key,
        product_type: pt,
        recipient: req.recipient,
        item_name,
        item_quantity,
        item_price_nano: link.amount_nano,
        gas_fee_nano,
        quantity_param: req.quantity.or(req.amount),
        months: req.months,
        gift_name: req.gift_name,
        hide_name,
        status: OrderStatus::Queued,
        session_name: Some(session_name.to_owned()),
        payment_dest: Some(link.destination),
        payment_amount_nano: Some(link.amount_nano),
        payment_payload: Some(link.payload),
        fragment_req_id: Some(link.req_id),
        quote_expires_at: Some(link.expires_at),
        expires_at: Some(Utc::now().timestamp() + ttl),
    }
}

async fn dispatch_or_pend(
    state: &AppState,
    order: OrderRow,
    bound_gas: Option<String>,
) -> Result<Response, AppError> {
    if state
        .pool
        .try_reserve_and_enqueue(&order, None, bound_gas.clone())
        .await?
    {
        return Ok((StatusCode::CREATED, Json(TransactionDto::from(order))).into_response());
    }
    if let Some(bw) = bound_gas {
        state.pool.release_bound_wallet_gas(&bw).await;
    }
    if state.config.get().queue.allow_pending_on_low_balance {
        let _ = state
            .db
            .set_status_if(&order.id, OrderStatus::Queued, OrderStatus::PendingFunds)
            .await?;
        state.wake_poller.notify_one();
        let updated = state.db.get_order_by_id(&order.id).await?;
        return Ok((StatusCode::ACCEPTED, Json(TransactionDto::from(updated))).into_response());
    }
    let _ = state
        .db
        .mark_retry_or_failed(
            &order.id,
            OrderStatus::Failed,
            "INSUFFICIENT_BALANCE",
            "insufficient spendable TON balance",
        )
        .await;
    Err(AppError::InsufficientBalance(
        "insufficient spendable TON across payout wallets".to_owned(),
    ))
}
