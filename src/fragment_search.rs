use crate::config::nano_to_ton;
use crate::db_models::ProductType;
use crate::error::AppError;
use crate::fragment::{FragmentManager, FragmentSession};
use crate::fragment_products::quote_price;
use crate::fragment_types::{
    FoundGift, FoundRecipient, PurchaseParams, parse_found_gift, parse_found_recipient,
};
use crate::tg_gifts;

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
                .post_rpc(
                    session,
                    &[("method", "searchCollectibles"), ("query", query)],
                )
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
    let mt_session = fragment
        .select_mtproto_session()
        .await
        .unwrap_or_else(|_| session.clone());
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
    let price_ton = Box::pin(quote_price(fragment, &mt_session, &stars_params))
        .await
        .map_or(0.0, |q| nano_to_ton(q.price_nano));
    Ok((
        None,
        Some(FoundGift {
            slug: info.gift_id.to_string(),
            title: format!(
                "Telegram Star Gift #{} ({} Stars)",
                info.gift_id, info.stars
            ),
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
