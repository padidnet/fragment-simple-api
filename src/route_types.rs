use serde::{Deserialize, Serialize};

use crate::config::nano_to_ton;
use crate::db_models::OrderRow;
use crate::fragment_products::{FoundGift, FoundRecipient};

#[derive(Debug, Serialize)]
pub struct HealthResponse {
    pub status: &'static str,
    pub adnl_connected: bool,
    pub active_sessions: usize,
    pub active_wallets: usize,
}

#[derive(Debug, Serialize)]
pub struct WalletBalanceDto {
    pub name: String,
    pub address: String,
    pub role: String,
    pub pool: bool,
    pub balance_ton: f64,
    pub spendable_ton: f64,
    pub reserved_ton: f64,
    pub reserve_ton: f64,
}

#[derive(Debug, Serialize)]
pub struct BalanceResponse {
    pub mainnet_balance: f64,
    pub wallets: Vec<WalletBalanceDto>,
}

#[derive(Debug, Deserialize)]
pub struct SearchRequest {
    pub product_type: String,
    pub query: String,
    pub quantity: Option<String>,
    pub months: Option<i64>,
    pub amount: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct SearchResponse {
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub found: Option<FoundRecipient>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gift_found: Option<FoundGift>,
}

#[derive(Debug, Deserialize)]
pub struct PriceQuery {
    pub product_type: String,
    pub quantity: Option<String>,
    pub months: Option<i64>,
    pub amount: Option<String>,
    pub gift_name: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct PriceResponse {
    pub currency: &'static str,
    pub product_type: String,
    pub item_name: String,
    pub price: f64,
    pub gas_fee: f64,
    pub total: f64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PurchaseRequest {
    pub product_type: String,
    pub recipient: String,
    pub quantity: Option<String>,
    pub months: Option<i64>,
    pub amount: Option<String>,
    pub gift_name: Option<String>,
    pub hide_name: Option<bool>,
    pub idempotency_key: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct TransactionDto {
    pub transaction_id: String,
    pub status: String,
    pub product_type: String,
    pub recipient: String,
    pub item_name: String,
    pub item_quantity: i64,
    pub item_price: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ton_tx_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gift_buy_tx_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gift_transfer_tx_id: Option<String>,
    pub created_at: String,
}

impl From<OrderRow> for TransactionDto {
    fn from(o: OrderRow) -> Self {
        Self {
            transaction_id: o.id,
            status: o.status,
            product_type: o.product_type,
            recipient: o.recipient,
            item_name: o.item_name,
            item_quantity: o.item_quantity,
            item_price: nano_to_ton(o.item_price_nano),
            ton_tx_id: o.ton_tx_id,
            gift_buy_tx_id: o.gift_buy_tx_id,
            gift_transfer_tx_id: o.gift_transfer_tx_id,
            created_at: o.created_at,
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct HistoryQuery {
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}

#[derive(Debug, Serialize)]
pub struct HistoryResponse {
    pub transactions: Vec<TransactionDto>,
    pub limit: i64,
    pub offset: i64,
}

#[derive(Debug, Serialize)]
pub struct CancelResponse {
    pub transaction_id: String,
    pub status: String,
    pub cancelled: bool,
}
