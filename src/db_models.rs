use serde::{Deserialize, Serialize};
use sqlx::FromRow;

use crate::error::AppError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProductType {
    Stars,
    Premium,
    Ads,
    Gift,
    TelegramGift,
}

impl ProductType {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Stars => "stars",
            Self::Premium => "premium",
            Self::Ads => "ads",
            Self::Gift => "gift",
            Self::TelegramGift => "telegram_gift",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, AppError> {
        match raw {
            "stars" => Ok(Self::Stars),
            "premium" => Ok(Self::Premium),
            "ads" => Ok(Self::Ads),
            "gift" => Ok(Self::Gift),
            "telegram_gift" => Ok(Self::TelegramGift),
            _ => Err(AppError::bad_request(
                "INVALID_PRODUCT_TYPE",
                format!("unsupported product_type '{raw}'"),
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderStatus {
    Queued,
    PendingFunds,
    PendingRetry,
    Consolidating,
    Broadcasting,
    Broadcasted,
    Step1Confirmed,
    Confirmed,
    Failed,
    Cancelled,
}

impl OrderStatus {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::PendingFunds => "pending_funds",
            Self::PendingRetry => "pending_retry",
            Self::Consolidating => "consolidating",
            Self::Broadcasting => "broadcasting",
            Self::Broadcasted => "broadcasted",
            Self::Step1Confirmed => "step1_confirmed",
            Self::Confirmed => "confirmed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    #[must_use]
    pub const fn is_cancellable(self) -> bool {
        matches!(self, Self::PendingFunds | Self::PendingRetry)
    }
}

#[derive(Debug, Clone, FromRow)]
pub struct OrderRow {
    pub id: String,
    pub idempotency_key: Option<String>,
    pub product_type: String,
    pub recipient: String,
    pub item_name: String,
    pub item_quantity: i64,
    pub item_price_nano: i64,
    pub gas_fee_nano: i64,
    pub quantity_param: Option<String>,
    pub months: Option<i64>,
    pub gift_name: Option<String>,
    pub hide_name: i64,
    pub status: String,
    pub session_name: Option<String>,
    pub wallet_name: Option<String>,
    pub wallet_address: Option<String>,
    pub seqno: Option<i64>,
    pub boc_hash: Option<String>,
    pub ton_tx_id: Option<String>,
    pub gift_buy_tx_id: Option<String>,
    pub gift_transfer_tx_id: Option<String>,
    pub gift_step: i64,
    pub payment_dest: Option<String>,
    pub payment_amount_nano: Option<i64>,
    pub payment_payload: Option<String>,
    pub fragment_req_id: Option<String>,
    pub quote_expires_at: Option<i64>,
    pub retry_count: i64,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
    pub created_at: String,
    pub updated_at: String,
    pub expires_at: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct NewOrderParams {
    pub id: String,
    pub idempotency_key: Option<String>,
    pub product_type: ProductType,
    pub recipient: String,
    pub item_name: String,
    pub item_quantity: i64,
    pub item_price_nano: i64,
    pub gas_fee_nano: i64,
    pub quantity_param: Option<String>,
    pub months: Option<i64>,
    pub gift_name: Option<String>,
    pub hide_name: bool,
    pub status: OrderStatus,
    pub session_name: Option<String>,
    pub payment_dest: Option<String>,
    pub payment_amount_nano: Option<i64>,
    pub payment_payload: Option<String>,
    pub fragment_req_id: Option<String>,
    pub quote_expires_at: Option<i64>,
    pub expires_at: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct BroadcastLock<'a> {
    pub order_id: &'a str,
    pub wallet_name: &'a str,
    pub wallet_address: &'a str,
    pub seqno: i64,
    pub boc_hash: &'a str,
    pub payment_dest: &'a str,
    pub payment_amount_nano: i64,
    pub payment_payload: &'a str,
    pub fragment_req_id: &'a str,
    pub quote_expires_at: i64,
    pub gift_step: i64,
}

#[derive(Debug, Clone, FromRow)]
pub struct SessionStateRow {
    pub session_name: String,
    pub cookies_json: String,
    pub api_hash: Option<String>,
    pub hash_fetched_at: Option<i64>,
    pub updated_at: String,
}
