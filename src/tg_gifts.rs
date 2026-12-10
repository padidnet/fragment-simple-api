#[cfg(not(feature = "mtproto-reauth"))]
use crate::error::AppError;
#[cfg(not(feature = "mtproto-reauth"))]
use crate::fragment::FragmentSession;

#[derive(Debug, Clone)]
pub struct StarGiftInfo {
    pub gift_id: i64,
    pub stars: i64,
    pub sold_out: bool,
}

#[derive(Debug, Clone)]
pub struct TgAccountState {
    pub self_username: String,
    pub stars_balance: i64,
}

#[cfg(feature = "mtproto-reauth")]
pub(crate) use imp::{MtClient, connect_mtproto};
#[cfg(feature = "mtproto-reauth")]
pub use imp::{
    find_star_gift, inspect_account, send_star_gift, validate_recipient, wait_for_stars_balance,
};

#[cfg(not(feature = "mtproto-reauth"))]
#[allow(clippy::unused_async)]
pub async fn find_star_gift(_s: &FragmentSession, _q: &str) -> Result<StarGiftInfo, AppError> {
    Err(AppError::upstream(
        "MTPROTO_FEATURE_DISABLED",
        "binary built without mtproto-reauth feature",
    ))
}

#[cfg(not(feature = "mtproto-reauth"))]
#[allow(clippy::unused_async)]
pub async fn inspect_account(_s: &FragmentSession) -> Result<TgAccountState, AppError> {
    Err(AppError::upstream(
        "MTPROTO_FEATURE_DISABLED",
        "binary built without mtproto-reauth feature",
    ))
}

#[cfg(not(feature = "mtproto-reauth"))]
#[allow(clippy::unused_async)]
pub async fn validate_recipient(_s: &FragmentSession, _u: &str) -> Result<(), AppError> {
    Err(AppError::upstream(
        "MTPROTO_FEATURE_DISABLED",
        "binary built without mtproto-reauth feature",
    ))
}

#[cfg(not(feature = "mtproto-reauth"))]
#[allow(clippy::unused_async)]
pub async fn send_star_gift(
    _s: &FragmentSession,
    _r: &str,
    _gift_id: i64,
    _hide_name: bool,
) -> Result<String, AppError> {
    Err(AppError::upstream(
        "MTPROTO_FEATURE_DISABLED",
        "binary built without mtproto-reauth feature",
    ))
}

#[cfg(not(feature = "mtproto-reauth"))]
#[allow(clippy::unused_async)]
pub async fn wait_for_stars_balance(
    _s: &FragmentSession,
    _required_stars: i64,
) -> Result<(), AppError> {
    Err(AppError::upstream(
        "MTPROTO_FEATURE_DISABLED",
        "binary built without mtproto-reauth feature",
    ))
}

#[cfg(feature = "mtproto-reauth")]
mod imp {
    use std::path::Path;
    use std::sync::Arc;
    use std::time::Duration;

    use grammers_client::sender::SenderPoolFatHandle;
    use grammers_client::{Client, SenderPool, tl};
    use tracing::info;

    use super::{StarGiftInfo, TgAccountState};
    use crate::config::MtprotoAuthConfig;
    use crate::error::AppError;
    use crate::fragment::FragmentSession;
    use crate::tg_session::JsonSession;

    pub struct MtClient {
        pub client: Client,
        handle: SenderPoolFatHandle,
    }

    impl Drop for MtClient {
        fn drop(&mut self) {
            let _ = self.handle.quit();
        }
    }

    /// Connects an authorized `MTProto` client from `MtprotoAuthConfig`.
    pub async fn connect_mtproto(
        mt: &MtprotoAuthConfig,
        session_name: &str,
    ) -> Result<MtClient, AppError> {
        let sess = Arc::new(JsonSession::load(Path::new(&mt.session_file))?);
        let pool = SenderPool::new(sess, mt.api_id);
        let client = Client::new(pool.handle.clone());
        let handle = pool.handle;
        tokio::spawn(pool.runner.run());
        let conn = MtClient { client, handle };
        if !conn.client.is_authorized().await.unwrap_or(false) {
            return Err(AppError::upstream(
                "MTPROTO_UNAUTHORIZED",
                format!("session {session_name} MTProto file not authorized"),
            ));
        }
        Ok(conn)
    }

    /// Connects an authorized `MTProto` client for the session.
    pub async fn connect_client(session: &FragmentSession) -> Result<MtClient, AppError> {
        let mt = session.cfg.mtproto_config().ok_or_else(|| {
            AppError::bad_request(
                "MTPROTO_NOT_CONFIGURED",
                format!("session {} lacks MTProto credentials", session.cfg.name),
            )
        })?;
        connect_mtproto(&mt, &session.cfg.name).await
    }

    /// Queries Telegram's `payments.getStarGifts` catalog and locates `gift_id`.
    pub async fn find_star_gift(
        session: &FragmentSession,
        gift_query: &str,
    ) -> Result<StarGiftInfo, AppError> {
        let target_id = gift_query.trim().parse::<i64>().map_err(|_| {
            AppError::bad_request(
                "INVALID_GIFT_ID",
                format!("telegram_gift expects numeric gift_id, got '{gift_query}'"),
            )
        })?;
        let conn = connect_client(session).await?;
        let res = conn
            .client
            .invoke(&tl::functions::payments::GetStarGifts { hash: 0 })
            .await
            .map_err(|e| {
                AppError::upstream("TG_STAR_GIFTS", format!("getStarGifts failed: {e}"))
            })?;
        let tl::enums::payments::StarGifts::Gifts(list) = res else {
            return Err(AppError::upstream("TG_STAR_GIFTS", "empty catalog"));
        };
        for item in list.gifts {
            if let tl::enums::StarGift::Gift(g) = item
                && g.id == target_id
            {
                return Ok(StarGiftInfo {
                    gift_id: g.id,
                    stars: g.stars,
                    sold_out: g.sold_out,
                });
            }
        }
        Err(AppError::NotFound(format!(
            "Telegram Star Gift {target_id} not found"
        )))
    }

    /// Fetches the `MTProto` account's `@username` and current Stars balance.
    pub async fn inspect_account(session: &FragmentSession) -> Result<TgAccountState, AppError> {
        let conn = connect_client(session).await?;
        let me = conn
            .client
            .get_me()
            .await
            .map_err(|e| AppError::upstream("TG_GET_ME", format!("get_me failed: {e}")))?;
        let self_username = me.username().map(ToOwned::to_owned).ok_or_else(|| {
            AppError::unprocessable(
                "MTPROTO_NO_USERNAME",
                "MTProto account must have a public @username for Fragment Stars top-up",
            )
        })?;
        let stars_balance = fetch_stars_balance(&conn.client).await?;
        Ok(TgAccountState {
            self_username,
            stars_balance,
        })
    }

    /// Verifies that `username` resolves on Telegram before accepting funds.
    pub async fn validate_recipient(
        session: &FragmentSession,
        username: &str,
    ) -> Result<(), AppError> {
        let conn = connect_client(session).await?;
        let clean = username.trim().trim_start_matches('@');
        conn.client
            .resolve_username(clean)
            .await
            .map_err(|e| AppError::upstream("TG_RESOLVE", format!("resolve failed: {e}")))?
            .ok_or_else(|| {
                AppError::unprocessable("RECIPIENT_INELIGIBLE", format!("@{clean} not found"))
            })?;
        Ok(())
    }

    /// Sends a Telegram Star Gift directly from the `MTProto` account's Stars balance.
    pub async fn send_star_gift(
        session: &FragmentSession,
        recipient: &str,
        gift_id: i64,
        hide_name: bool,
    ) -> Result<String, AppError> {
        let conn = connect_client(session).await?;
        send_star_gift_with_client(&conn.client, recipient, gift_id, hide_name).await
    }

    /// Polls Stars balance after Fragment top-up confirms until `required_stars` is available.
    pub async fn wait_for_stars_balance(
        session: &FragmentSession,
        required_stars: i64,
    ) -> Result<(), AppError> {
        let conn = connect_client(session).await?;
        for _ in 0..15_u8 {
            if fetch_stars_balance(&conn.client).await? >= required_stars {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
        Err(AppError::upstream(
            "TG_STARS_TOPUP_TIMEOUT",
            format!(
                "Stars balance did not reach {required_stars} within 30s after Fragment top-up"
            ),
        ))
    }

    async fn fetch_stars_balance(client: &Client) -> Result<i64, AppError> {
        let res = client
            .invoke(&tl::functions::payments::GetStarsStatus {
                ton: false,
                peer: tl::enums::InputPeer::PeerSelf,
            })
            .await
            .map_err(|e| {
                AppError::upstream("TG_STARS_STATUS", format!("getStarsStatus failed: {e}"))
            })?;
        let tl::enums::payments::StarsStatus::Status(st) = res;
        Ok(st.balance.amount())
    }

    async fn send_star_gift_with_client(
        client: &Client,
        recipient: &str,
        gift_id: i64,
        hide_name: bool,
    ) -> Result<String, AppError> {
        let peer = resolve_input_peer(client, recipient).await?;
        let invoice = tl::enums::InputInvoice::StarGift(tl::types::InputInvoiceStarGift {
            hide_name,
            include_upgrade: false,
            peer,
            gift_id,
            message: None,
        });
        let form = client
            .invoke(&tl::functions::payments::GetPaymentForm {
                invoice: invoice.clone(),
                theme_params: None,
            })
            .await
            .map_err(|e| {
                AppError::upstream("TG_PAYMENT_FORM", format!("getPaymentForm failed: {e}"))
            })?;
        let form_id = form.form_id();
        client
            .invoke(&tl::functions::payments::SendStarsForm { form_id, invoice })
            .await
            .map_err(|e| {
                AppError::upstream("TG_SEND_STARS", format!("sendStarsForm failed: {e}"))
            })?;
        info!(
            recipient,
            gift_id, hide_name, form_id, "delivered Telegram Star Gift"
        );
        Ok(format!("tg_stars_form:{form_id}"))
    }

    async fn resolve_input_peer(
        client: &Client,
        recipient: &str,
    ) -> Result<tl::enums::InputPeer, AppError> {
        let clean = recipient.trim().trim_start_matches('@');
        let chat = client
            .resolve_username(clean)
            .await
            .map_err(|e| AppError::upstream("TG_RESOLVE", format!("resolve failed: {e}")))?
            .ok_or_else(|| {
                AppError::unprocessable("RECIPIENT_INELIGIBLE", format!("@{clean} not found"))
            })?;
        let peer_ref = chat.to_ref().await.ok().flatten();
        let Some(peer_ref) = peer_ref else {
            return Err(AppError::unprocessable(
                "RECIPIENT_INELIGIBLE",
                format!("@{clean} has no peer ref"),
            ));
        };
        Ok(tl::enums::InputPeer::from(peer_ref))
    }
}
