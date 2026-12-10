use crate::config::nano_to_ton;
use crate::db_models::ProductType;
use crate::error::AppError;
use crate::fragment::{FragmentManager, FragmentSession};
pub use crate::fragment_types::{
    FoundGift, FoundRecipient, FragmentPaymentLink, PriceQuote, PurchaseParams, describe_item,
};
use crate::fragment_types::{
    extract_req_id, parse_found_gift, parse_found_recipient, parse_payment_link,
};
use crate::tg_gifts;

const STANDARD_GAS_FEE_NANO: i64 = 15_000_000;
const GIFT_GAS_FEE_NANO: i64 = 80_000_000;

/// Searches Fragment or Telegram Star Gifts for a recipient or collectible gift.
pub async fn search_product(
    fragment: &FragmentManager,
    session: &FragmentSession,
    product_type: ProductType,
    query: &str,
    quantity: Option<&str>,
    months: Option<i64>,
) -> Result<(Option<FoundRecipient>, Option<FoundGift>), AppError> {
    match product_type {
        ProductType::Stars => search_stars(fragment, session, query, quantity).await,
        ProductType::Premium => search_premium(fragment, session, query, months).await,
        ProductType::Ads => {
            let resp = fragment
                .post_rpc(session, &[("method", "searchAdsAccount"), ("query", query)])
                .await?;
            Ok((parse_found_recipient(&resp)?, None))
        }
        ProductType::Gift => {
            let resp = fragment
                .post_rpc(session, &[("method", "searchCollectibles"), ("query", query)])
                .await?;
            Ok((None, Some(parse_found_gift(query, &resp))))
        }
        ProductType::TelegramGift => search_telegram_gift(fragment, session, query).await,
    }
}

async fn search_telegram_gift(
    fragment: &FragmentManager,
    session: &FragmentSession,
    query: &str,
) -> Result<(Option<FoundRecipient>, Option<FoundGift>), AppError> {
    let mt_session = fragment.select_mtproto_session().await.unwrap_or_else(|_| session.clone());
    let info = tg_gifts::find_star_gift(&mt_session, query).await?;
    let stars_str = info.stars.max(50).to_string();
    let stars_params = PurchaseParams {
        product_type: ProductType::Stars,
        recipient: "telegram",
        quantity: Some(&stars_str),
        months: None,
        amount: None,
        gift_name: None,
        hide_name: true,
    };
    let price_ton = quote_price(fragment, &mt_session, &stars_params)
        .await
        .map_or(0.0, |q| nano_to_ton(q.price_nano));
    Ok((
        None,
        Some(FoundGift {
            slug: info.gift_id.to_string(),
            title: format!("Telegram Star Gift #{} ({} Stars)", info.gift_id, info.stars),
            price_ton,
            available: !info.sold_out,
        }),
    ))
}

async fn search_stars(
    fragment: &FragmentManager,
    session: &FragmentSession,
    query: &str,
    quantity: Option<&str>,
) -> Result<(Option<FoundRecipient>, Option<FoundGift>), AppError> {
    let qty = quantity.unwrap_or("50");
    let resp = fragment
        .post_rpc(
            session,
            &[
                ("method", "searchStarsRecipient"),
                ("query", query),
                ("quantity", qty),
            ],
        )
        .await?;
    Ok((parse_found_recipient(&resp)?, None))
}

async fn search_premium(
    fragment: &FragmentManager,
    session: &FragmentSession,
    query: &str,
    months: Option<i64>,
) -> Result<(Option<FoundRecipient>, Option<FoundGift>), AppError> {
    let m = months.unwrap_or(3).to_string();
    let resp = fragment
        .post_rpc(
            session,
            &[
                ("method", "searchPremiumGiftRecipient"),
                ("query", query),
                ("months", &m),
            ],
        )
        .await?;
    Ok((parse_found_recipient(&resp)?, None))
}

/// Computes or queries a Fragment price quote in nanotons.
pub async fn quote_price(
    fragment: &FragmentManager,
    session: &FragmentSession,
    params: &PurchaseParams<'_>,
) -> Result<PriceQuote, AppError> {
    if params.product_type == ProductType::TelegramGift {
        return quote_telegram_gift_price(fragment, session, params).await;
    }
    let link = init_and_get_link(fragment, session, params).await?;
    let (item_name, item_quantity) = describe_item(params);
    let gas_fee_nano = match params.product_type {
        ProductType::Gift => GIFT_GAS_FEE_NANO,
        _ => STANDARD_GAS_FEE_NANO,
    };
    Ok(PriceQuote {
        item_name,
        item_quantity,
        price_nano: link.amount_nano,
        gas_fee_nano,
    })
}

async fn quote_telegram_gift_price(
    fragment: &FragmentManager,
    session: &FragmentSession,
    params: &PurchaseParams<'_>,
) -> Result<PriceQuote, AppError> {
    let gift_q = params.gift_name.or(params.quantity).ok_or_else(|| {
        AppError::bad_request("MISSING_GIFT_NAME", "gift_name is required for telegram_gift")
    })?;
    let mt_session = fragment.select_mtproto_session().await.unwrap_or_else(|_| session.clone());
    let info = tg_gifts::find_star_gift(&mt_session, gift_q).await?;
    let stars_str = info.stars.max(50).to_string();
    let stars_params = PurchaseParams {
        product_type: ProductType::Stars,
        recipient: "telegram",
        quantity: Some(&stars_str),
        months: None,
        amount: None,
        gift_name: None,
        hide_name: params.hide_name,
    };
    let link = init_and_get_link(fragment, &mt_session, &stars_params).await?;
    let (item_name, item_quantity) = describe_item(params);
    Ok(PriceQuote {
        item_name,
        item_quantity,
        price_nano: link.amount_nano,
        gas_fee_nano: STANDARD_GAS_FEE_NANO,
    })
}

/// Initializes a Fragment order and resolves the TON payment link (`dest`, `amount`, `payload`).
pub async fn init_and_get_link(
    fragment: &FragmentManager,
    session: &FragmentSession,
    params: &PurchaseParams<'_>,
) -> Result<FragmentPaymentLink, AppError> {
    let search_pt = if params.product_type == ProductType::TelegramGift {
        ProductType::Stars
    } else {
        params.product_type
    };
    let (found, _) = search_product(
        fragment,
        session,
        search_pt,
        params.recipient,
        params.quantity,
        params.months,
    )
    .await?;
    let recipient_id = found
        .as_ref()
        .map_or(params.recipient, |f| f.recipient.as_str());
    match params.product_type {
        ProductType::Stars | ProductType::TelegramGift => {
            init_stars(fragment, session, recipient_id, params).await
        }
        ProductType::Premium => init_premium(fragment, session, recipient_id, params).await,
        ProductType::Ads => init_ads(fragment, session, recipient_id, params).await,
        ProductType::Gift => init_gift(fragment, session, params).await,
    }
}

async fn init_stars(
    fragment: &FragmentManager,
    session: &FragmentSession,
    recipient_id: &str,
    params: &PurchaseParams<'_>,
) -> Result<FragmentPaymentLink, AppError> {
    let qty = params.quantity.ok_or_else(|| {
        AppError::bad_request("MISSING_QUANTITY", "quantity is required for stars")
    })?;
    let init = fragment
        .post_rpc(
            session,
            &[
                ("method", "initBuyStarsRequest"),
                ("recipient", recipient_id),
                ("quantity", qty),
            ],
        )
        .await?;
    let req_id = extract_req_id(&init)?;
    let show_sender = if params.hide_name { "0" } else { "1" };
    let link = fragment
        .post_rpc(
            session,
            &[
                ("method", "getBuyStarsLink"),
                ("id", &req_id),
                ("show_sender", show_sender),
            ],
        )
        .await?;
    parse_payment_link(&req_id, &link)
}

async fn init_premium(
    fragment: &FragmentManager,
    session: &FragmentSession,
    recipient_id: &str,
    params: &PurchaseParams<'_>,
) -> Result<FragmentPaymentLink, AppError> {
    let months = params
        .months
        .ok_or_else(|| AppError::bad_request("MISSING_MONTHS", "months is required for premium"))?
        .to_string();
    let init = fragment
        .post_rpc(
            session,
            &[
                ("method", "initGiftPremiumRequest"),
                ("recipient", recipient_id),
                ("months", &months),
            ],
        )
        .await?;
    let req_id = extract_req_id(&init)?;
    let show_sender = if params.hide_name { "0" } else { "1" };
    let link = fragment
        .post_rpc(
            session,
            &[
                ("method", "getGiftPremiumLink"),
                ("id", &req_id),
                ("show_sender", show_sender),
            ],
        )
        .await?;
    parse_payment_link(&req_id, &link)
}

async fn init_ads(
    fragment: &FragmentManager,
    session: &FragmentSession,
    recipient_id: &str,
    params: &PurchaseParams<'_>,
) -> Result<FragmentPaymentLink, AppError> {
    let amount = params
        .amount
        .ok_or_else(|| AppError::bad_request("MISSING_AMOUNT", "amount is required for ads"))?;
    let init = fragment
        .post_rpc(
            session,
            &[
                ("method", "initAdsTopupRequest"),
                ("account", recipient_id),
                ("amount", amount),
            ],
        )
        .await?;
    let req_id = extract_req_id(&init)?;
    let link = fragment
        .post_rpc(session, &[("method", "getAdsTopupLink"), ("id", &req_id)])
        .await?;
    parse_payment_link(&req_id, &link)
}

async fn init_gift(
    fragment: &FragmentManager,
    session: &FragmentSession,
    params: &PurchaseParams<'_>,
) -> Result<FragmentPaymentLink, AppError> {
    let slug = params.gift_name.ok_or_else(|| {
        AppError::bad_request("MISSING_GIFT_NAME", "gift_name is required for gift")
    })?;
    let init = fragment
        .post_rpc(session, &[("method", "initBuyGiftRequest"), ("slug", slug)])
        .await?;
    let req_id = extract_req_id(&init)?;
    let link = fragment
        .post_rpc(session, &[("method", "getBuyGiftLink"), ("id", &req_id)])
        .await?;
    parse_payment_link(&req_id, &link)
}

/// Calls Fragment's Step 2 gift transfer RPC to obtain the TEP-62 NFT transfer parameters.
pub async fn init_gift_transfer_link(
    fragment: &FragmentManager,
    session: &FragmentSession,
    gift_slug: &str,
    recipient_username: &str,
) -> Result<FragmentPaymentLink, AppError> {
    let init = fragment
        .post_rpc(
            session,
            &[
                ("method", "initGiftTransfer"),
                ("slug", gift_slug),
                ("recipient", recipient_username),
            ],
        )
        .await?;
    let req_id = extract_req_id(&init)?;
    let link = fragment
        .post_rpc(
            session,
            &[("method", "getGiftTransferLink"), ("id", &req_id)],
        )
        .await?;
    parse_payment_link(&req_id, &link)
}
