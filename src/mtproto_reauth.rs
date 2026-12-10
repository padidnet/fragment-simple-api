use crate::db::Db;
use crate::error::AppError;
use crate::fragment::FragmentSession;

/// Re-authenticates a Fragment session via Telegram `MTProto` when `mtproto-reauth` is enabled.
#[cfg(feature = "mtproto-reauth")]
pub async fn reauthenticate_session(
    session: &FragmentSession,
    db: &Db,
) -> Result<String, AppError> {
    inner::reauthenticate_session(session, db).await
}

/// Returns a clear configuration error when built without `--features mtproto-reauth`.
#[cfg(not(feature = "mtproto-reauth"))]
#[allow(clippy::unused_async)]
pub async fn reauthenticate_session(
    session: &FragmentSession,
    _db: &Db,
) -> Result<String, AppError> {
    let name = &session.cfg.name;
    Err(AppError::upstream(
        "MTPROTO_FEATURE_DISABLED",
        format!("session {name} expired and binary was built without mtproto-reauth feature"),
    ))
}

#[cfg(feature = "mtproto-reauth")]
mod inner {
    use std::collections::HashMap;
    use std::time::Duration;

    use chrono::Utc;
    use grammers_client::types::Chat;
    use grammers_client::{Client, Config};
    use grammers_session::Session;
    use grammers_tl_types as tl;
    use tracing::info;
    use wreq::Client as HttpClient;

    use crate::config::MtprotoAuthConfig;
    use crate::db::Db;
    use crate::error::AppError;
    use crate::fragment::{FRAGMENT_BASE_URL, FragmentSession};
    use crate::fragment_html::{
        extract_api_hash, extract_set_cookies, extract_ton_proof_payload, format_cookie_header,
    };

    const FRAGMENT_BOT_ID: &str = "5444323279";
    const OAUTH_ORIGIN: &str = "https://fragment.com";
    const TELEGRAM_SERVICE_ID: i64 = 777_000;

    pub async fn reauthenticate_session(
        session: &FragmentSession,
        db: &Db,
    ) -> Result<String, AppError> {
        let mt = session
            .cfg
            .mtproto_config()
            .filter(|m| m.enabled)
            .ok_or_else(|| {
                AppError::upstream(
                    "SESSION_EXPIRED",
                    format!(
                        "session {} expired and mtproto re-auth is disabled",
                        session.cfg.name
                    ),
                )
            })?;
        let mut oauth_cookies = request_oauth_login(&session.client, &mt.phone).await?;
        confirm_via_mtproto(&mt).await?;
        poll_oauth_login(&session.client, &mut oauth_cookies).await?;
        let hash = finalize_fragment_session(session, db, oauth_cookies).await?;
        info!(session = %session.cfg.name, "re-authenticated Fragment session via MTProto");
        Ok(hash)
    }

    async fn request_oauth_login(
        http: &HttpClient,
        phone: &str,
    ) -> Result<HashMap<String, String>, AppError> {
        let url = format!(
            "https://oauth.telegram.org/auth/request?bot_id={FRAGMENT_BOT_ID}&origin={OAUTH_ORIGIN}&embed=1"
        );
        let resp = http
            .post(&url)
            .header("Origin", "https://oauth.telegram.org")
            .header("X-Requested-With", "XMLHttpRequest")
            .form(&[("phone", phone)])
            .send()
            .await
            .map_err(|e| {
                AppError::upstream("MTPROTO_OAUTH_HTTP", format!("auth/request failed: {e}"))
            })?;

        let mut cookies = HashMap::new();
        for (k, v) in extract_set_cookies(resp.headers()) {
            cookies.insert(k, v);
        }
        if !resp.status().is_success() {
            return Err(AppError::upstream(
                "MTPROTO_OAUTH_REJECTED",
                format!("oauth auth/request returned HTTP {}", resp.status()),
            ));
        }
        Ok(cookies)
    }

    async fn confirm_via_mtproto(mt: &MtprotoAuthConfig) -> Result<(), AppError> {
        let session = Session::load_file(&mt.session_file).map_err(|e| {
            AppError::Internal(format!("load MTProto session {}: {e}", mt.session_file))
        })?;
        let client = Client::connect(Config {
            session,
            api_id: mt.api_id,
            api_hash: mt.api_hash.clone(),
            params: Default::default(),
        })
        .await
        .map_err(|e| {
            AppError::upstream("MTPROTO_CONNECT", format!("MTProto connect failed: {e}"))
        })?;

        let authorized = client.is_authorized().await.map_err(|e| {
            AppError::upstream("MTPROTO_AUTH_CHECK", format!("auth check failed: {e}"))
        })?;
        if !authorized {
            return Err(AppError::upstream(
                "MTPROTO_UNAUTHORIZED",
                "MTProto session file is not authorized",
            ));
        }
        let service_chat = find_service_chat(&client).await?;
        confirm_latest_auth_button(&client, &service_chat).await
    }

    async fn find_service_chat(client: &Client) -> Result<Chat, AppError> {
        let mut dialogs = client.iter_dialogs();
        while let Some(dialog) = dialogs.next().await.map_err(|e| {
            AppError::upstream("MTPROTO_DIALOGS", format!("iter_dialogs failed: {e}"))
        })? {
            if dialog.chat().id() == TELEGRAM_SERVICE_ID {
                return Ok(dialog.chat().clone());
            }
        }
        Err(AppError::upstream(
            "MTPROTO_NO_SERVICE_CHAT",
            "Telegram 777000 service dialog not found",
        ))
    }

    async fn confirm_latest_auth_button(client: &Client, chat: &Chat) -> Result<(), AppError> {
        for _ in 0..10_u8 {
            let mut msgs = client.iter_messages(chat).limit(5);
            while let Some(msg) = msgs.next().await.map_err(|e| {
                AppError::upstream("MTPROTO_MSGS", format!("iter_messages failed: {e}"))
            })? {
                if try_accept_message_button(client, chat, &msg).await? {
                    return Ok(());
                }
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        Err(AppError::upstream(
            "MTPROTO_CONFIRM_TIMEOUT",
            "timed out waiting for 777000 login confirmation button",
        ))
    }

    async fn try_accept_message_button(
        client: &Client,
        chat: &Chat,
        msg: &grammers_client::types::Message,
    ) -> Result<bool, AppError> {
        let Some(tl::enums::ReplyMarkup::ReplyInlineMarkup(markup)) = msg.reply_markup() else {
            return Ok(false);
        };
        let peer = chat.pack().to_input_peer();
        for row in markup.rows {
            let tl::enums::KeyboardButtonRow::KeyboardButtonRow(r) = row;
            for btn in r.buttons {
                if click_auth_button(client, &peer, msg.id(), &btn).await? {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    async fn click_auth_button(
        client: &Client,
        peer: &tl::enums::InputPeer,
        msg_id: i32,
        btn: &tl::enums::KeyboardButton,
    ) -> Result<bool, AppError> {
        match btn {
            tl::enums::KeyboardButton::UrlAuth(auth_btn) => {
                let req = tl::functions::messages::AcceptUrlAuth {
                    write_allowed: true,
                    peer: Some(peer.clone()),
                    msg_id: Some(msg_id),
                    button_id: Some(auth_btn.button_id),
                    url: Some(auth_btn.url.clone()),
                };
                client.invoke(&req).await.map_err(|e| {
                    AppError::upstream("MTPROTO_ACCEPT_AUTH", format!("AcceptUrlAuth failed: {e}"))
                })?;
                Ok(true)
            }
            tl::enums::KeyboardButton::Callback(cb) => {
                let req = tl::functions::messages::GetBotCallbackAnswer {
                    game: false,
                    peer: peer.clone(),
                    msg_id,
                    data: Some(cb.data.clone()),
                    password: None,
                };
                let _ = client.invoke(&req).await;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    async fn poll_oauth_login(
        http: &HttpClient,
        cookies: &mut HashMap<String, String>,
    ) -> Result<(), AppError> {
        let url = format!(
            "https://oauth.telegram.org/auth/login?bot_id={FRAGMENT_BOT_ID}&origin={OAUTH_ORIGIN}&embed=1"
        );
        for _ in 0..8_u8 {
            let hdr = format_cookie_header(cookies);
            let resp = http
                .post(&url)
                .header("Cookie", hdr)
                .header("Origin", "https://oauth.telegram.org")
                .header("X-Requested-With", "XMLHttpRequest")
                .send()
                .await
                .map_err(|e| {
                    AppError::upstream("MTPROTO_OAUTH_HTTP", format!("auth/login failed: {e}"))
                })?;
            for (k, v) in extract_set_cookies(resp.headers()) {
                cookies.insert(k, v);
            }
            if cookies.contains_key("stel_token") {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(750)).await;
        }
        Err(AppError::upstream(
            "MTPROTO_NO_STEL_TOKEN",
            "oauth.telegram.org did not return stel_token",
        ))
    }

    async fn finalize_fragment_session(
        session: &FragmentSession,
        db: &Db,
        oauth_cookies: HashMap<String, String>,
    ) -> Result<String, AppError> {
        let mut merged = session.state.read().await.cookies.clone();
        merged.extend(oauth_cookies);
        let resp = session
            .client
            .get(FRAGMENT_BASE_URL)
            .header("Cookie", format_cookie_header(&merged))
            .send()
            .await
            .map_err(|e| {
                AppError::upstream("FRAGMENT_HTTP", format!("GET fragment failed: {e}"))
            })?;
        for (k, v) in extract_set_cookies(resp.headers()) {
            merged.insert(k, v);
        }
        let html = resp
            .text()
            .await
            .map_err(|e| AppError::upstream("FRAGMENT_HTTP", format!("read body failed: {e}")))?;
        let hash = extract_api_hash(&html).ok_or_else(|| {
            AppError::upstream(
                "FRAGMENT_HASH_MISSING",
                "missing apiUrl hash after MTProto auth",
            )
        })?;
        let now = Utc::now().timestamp();
        let json = serde_json::to_string(&merged).unwrap_or_else(|_| "{}".to_owned());
        {
            let mut guard = session.state.write().await;
            guard.cookies = merged;
            guard.api_hash = Some(hash.clone());
            guard.hash_fetched_at = now;
            if let Some(tp) = extract_ton_proof_payload(&html) {
                guard.ton_proof_payload = Some(tp);
            }
        }
        db.upsert_session_hash(&session.cfg.name, &json, &hash, now)
            .await?;
        Ok(hash)
    }
}
