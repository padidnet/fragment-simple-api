use chrono::Utc;
use serde::Serialize;
use serde_json::Value;

use crate::config::{nano_to_ton, ton_to_nano};
use crate::db_models::ProductType;
use crate::error::AppError;

const DEFAULT_QUOTE_TTL_SECS: i64 = 180;

#[derive(Debug, Clone, Serialize)]
pub struct FoundRecipient {
    pub recipient: String,
    pub name: String,
    pub photo: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct FoundGift {
    pub slug: String,
    pub title: String,
    pub price_ton: f64,
    pub available: bool,
}

#[derive(Debug, Clone)]
pub struct PriceQuote {
    pub item_name: String,
    pub item_quantity: i64,
    pub price_nano: i64,
    pub gas_fee_nano: i64,
}

#[derive(Debug, Clone)]
pub struct FragmentPaymentLink {
    pub req_id: String,
    pub destination: String,
    pub amount_nano: i64,
    pub payload: String,
    pub expires_at: i64,
}

#[derive(Debug, Clone)]
pub struct PurchaseParams<'a> {
    pub product_type: ProductType,
    pub recipient: &'a str,
    pub quantity: Option<&'a str>,
    pub months: Option<i64>,
    pub amount: Option<&'a str>,
    pub gift_name: Option<&'a str>,
    pub hide_name: bool,
}

#[must_use]
pub fn describe_item(params: &PurchaseParams<'_>) -> (String, i64) {
    match params.product_type {
        ProductType::Stars => {
            let qty = params.quantity.and_then(|s| s.parse().ok()).unwrap_or(0);
            (format!("{qty} Telegram Stars"), qty)
        }
        ProductType::Premium => {
            let m = params.months.unwrap_or(3);
            (format!("Telegram Premium ({m} Months)"), m)
        }
        ProductType::Ads => {
            let amt = params.amount.and_then(|s| s.parse().ok()).unwrap_or(0);
            (format!("Telegram Ads Top-up ({amt} TON)"), amt)
        }
        ProductType::Gift => {
            let slug = params.gift_name.unwrap_or("gift");
            (format!("Fragment NFT Gift ({slug})"), 1)
        }
        ProductType::TelegramGift => {
            let id = params.gift_name.unwrap_or("star_gift");
            (format!("Telegram Star Gift ({id})"), 1)
        }
    }
}

pub fn parse_found_recipient(val: &Value) -> Result<Option<FoundRecipient>, AppError> {
    let Some(found) = val.get("found") else {
        return Err(AppError::unprocessable(
            "RECIPIENT_INELIGIBLE",
            "recipient not found or ineligible",
        ));
    };
    let recipient = found
        .get("recipient")
        .and_then(Value::as_str)
        .ok_or_else(|| AppError::unprocessable("RECIPIENT_INELIGIBLE", "missing recipient id"))?;
    let name = found
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or(recipient)
        .to_owned();
    let photo = found
        .get("photo")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    Ok(Some(FoundRecipient {
        recipient: recipient.to_owned(),
        name,
        photo,
    }))
}

#[must_use]
pub fn parse_found_gift(slug: &str, val: &Value) -> FoundGift {
    let price_nano = val
        .get("amount")
        .and_then(Value::as_i64)
        .or_else(|| val.get("price").and_then(Value::as_f64).map(ton_to_nano))
        .unwrap_or(0);
    let available = val
        .get("available")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    let title = val
        .get("title")
        .and_then(Value::as_str)
        .unwrap_or(slug)
        .to_owned();
    FoundGift {
        slug: slug.to_owned(),
        title,
        price_ton: nano_to_ton(price_nano),
        available,
    }
}

pub fn extract_req_id(val: &Value) -> Result<String, AppError> {
    val.get("req_id")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned)
        .ok_or_else(|| AppError::upstream("FRAGMENT_NO_REQ_ID", "Fragment missing req_id"))
}

pub fn parse_payment_link(req_id: &str, val: &Value) -> Result<FragmentPaymentLink, AppError> {
    let msg = val
        .get("transaction")
        .and_then(|tx| tx.get("messages"))
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .unwrap_or(val);
    let destination = msg
        .get("address")
        .and_then(Value::as_str)
        .ok_or_else(|| AppError::upstream("FRAGMENT_NO_ADDRESS", "missing payment address"))?
        .to_owned();
    let amount_nano = msg
        .get("amount")
        .and_then(|v| {
            v.as_i64()
                .or_else(|| v.as_str().and_then(|s| s.parse::<i64>().ok()))
        })
        .ok_or_else(|| AppError::upstream("FRAGMENT_NO_AMOUNT", "missing payment amount"))?;
    let payload = msg
        .get("payload")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let valid_until = val
        .get("transaction")
        .and_then(|tx| tx.get("validUntil"))
        .and_then(Value::as_i64)
        .unwrap_or_else(|| Utc::now().timestamp() + DEFAULT_QUOTE_TTL_SECS);
    Ok(FragmentPaymentLink {
        req_id: req_id.to_owned(),
        destination,
        amount_nano,
        payload,
        expires_at: valid_until,
    })
}
