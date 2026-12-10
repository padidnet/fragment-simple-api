use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use chrono::Utc;
use serde_json::Value;
use tokio::sync::RwLock;
use tracing::{debug, warn};

use crate::alerts::AlertDispatcher;
use crate::config::{ConfigHolder, RoutingStrategy};
use crate::db::Db;
use crate::error::{AppError, map_fragment_error};
use crate::fragment_html::{
    check_fragment_json_error, extract_api_hash, extract_set_cookies, extract_ton_proof_payload,
    format_cookie_header, is_hash_error,
};
use crate::fragment_session::build_fragment_session;
pub use crate::fragment_session::{FragmentSession, SessionRuntimeState, has_mtproto_reauth};
use crate::mtproto_reauth;

pub const FRAGMENT_BASE_URL: &str = "https://fragment.com";
pub const HASH_TTL_SECS: i64 = 15 * 60;
const REAUTH_COOLDOWN_SECS: i64 = 60;

/// Manages Fragment.com HTTP/2 sessions with browser emulation, proxies, and hash caching.
#[derive(Clone)]
pub struct FragmentManager {
    config: ConfigHolder,
    db: Db,
    alerts: AlertDispatcher,
    sessions: Arc<RwLock<Vec<FragmentSession>>>,
    rr_counter: Arc<AtomicUsize>,
}

impl FragmentManager {
    /// Initializes HTTP/2 `wreq` clients and loads persisted cookies/hashes from SQLite.
    pub async fn init(
        config: ConfigHolder,
        db: Db,
        alerts: AlertDispatcher,
    ) -> Result<Self, AppError> {
        let mgr = Self {
            config,
            db,
            alerts,
            sessions: Arc::new(RwLock::new(Vec::new())),
            rr_counter: Arc::new(AtomicUsize::new(0)),
        };
        mgr.rebuild_sessions().await?;
        Ok(mgr)
    }

    /// Rebuilds session handles from the current active `RuntimeConfig`.
    pub async fn rebuild_sessions(&self) -> Result<(), AppError> {
        let cfg = self.config.get();
        let mut list = Vec::new();
        for s in &cfg.sessions {
            if !s.enabled {
                continue;
            }
            list.push(build_fragment_session(s, &self.db).await?);
        }
        *self.sessions.write().await = list;
        Ok(())
    }

    /// Returns a snapshot of all currently enabled Fragment sessions.
    pub async fn list_sessions(&self) -> Vec<FragmentSession> {
        self.sessions.read().await.clone()
    }

    /// Returns the number of active Fragment sessions.
    pub async fn active_count(&self) -> usize {
        self.sessions.read().await.len()
    }

    /// Selects an enabled session according to `server.routing` (`priority` or `round_robin`).
    pub async fn select_session(
        &self,
        preferred: Option<&str>,
    ) -> Result<FragmentSession, AppError> {
        let guard = self.sessions.read().await;
        if guard.is_empty() {
            return Err(AppError::upstream(
                "NO_ACTIVE_SESSIONS",
                "no enabled Fragment sessions configured",
            ));
        }
        if let Some(name) = preferred
            && let Some(found) = guard.iter().find(|s| s.cfg.name == name)
        {
            return Ok(found.clone());
        }
        Ok(self.pick_routed(&guard))
    }

    /// Selects an enabled session that has Telegram MTProto configured.
    pub async fn select_mtproto_session(&self) -> Result<FragmentSession, AppError> {
        let guard = self.sessions.read().await;
        let matching: Vec<_> = guard
            .iter()
            .filter(|s| has_mtproto_reauth(s))
            .cloned()
            .collect();
        if matching.is_empty() {
            return Err(AppError::bad_request(
                "NO_MTPROTO_SESSION",
                "no enabled session with MTProto credentials configured",
            ));
        }
        Ok(self.pick_routed(&matching))
    }

    fn pick_routed(&self, list: &[FragmentSession]) -> FragmentSession {
        let idx = match self.config.get().server.routing {
            RoutingStrategy::Priority => 0,
            RoutingStrategy::RoundRobin => {
                self.rr_counter.fetch_add(1, Ordering::Relaxed) % list.len()
            }
        };
        list[idx].clone()
    }

    /// Posts a Fragment `/api?hash=...` RPC form request, auto-refreshing expired hashes or sessions.
    pub async fn post_rpc(
        &self,
        session: &FragmentSession,
        params: &[(&str, &str)],
    ) -> Result<Value, AppError> {
        match self.post_rpc_with_hash_retry(session, params).await {
            Ok(val) => Ok(val),
            Err(err) if err.code() == "SESSION_EXPIRED" && has_mtproto_reauth(session) => {
                self.try_mtproto_reauth(session).await?;
                self.post_rpc_with_hash_retry(session, params).await
            }
            Err(err) => Err(err),
        }
    }

    async fn post_rpc_with_hash_retry(
        &self,
        session: &FragmentSession,
        params: &[(&str, &str)],
    ) -> Result<Value, AppError> {
        let hash = self.ensure_hash(session, false).await?;
        let val = self.send_rpc_once(session, &hash, params).await?;
        if is_hash_error(&val) {
            debug!(session = %session.cfg.name, "Fragment hash expired, refreshing");
            let fresh_hash = self.ensure_hash(session, true).await?;
            let retry = self.send_rpc_once(session, &fresh_hash, params).await?;
            check_fragment_json_error(&retry)?;
            return Ok(retry);
        }
        check_fragment_json_error(&val)?;
        Ok(val)
    }

    /// Re-authenticates a Fragment session via MTProto with per-session locking & cooldown.
    pub async fn try_mtproto_reauth(&self, session: &FragmentSession) -> Result<(), AppError> {
        let _guard = session.reauth_lock.lock().await;
        let now = Utc::now().timestamp();
        let prev = session.last_reauth_at.load(Ordering::Acquire);
        if now - prev < REAUTH_COOLDOWN_SECS {
            return Ok(());
        }
        match mtproto_reauth::reauthenticate_session(session, &self.db).await {
            Ok(_) => {
                session.last_reauth_at.store(now, Ordering::Release);
                self.alerts.info(
                    format!("mtproto_reauth_ok:{}", session.cfg.name),
                    format!(
                        "Auto-reauthenticated Fragment session '{}' via MTProto",
                        session.cfg.name
                    ),
                );
                Ok(())
            }
            Err(err) => {
                self.alerts.error(
                    format!("mtproto_reauth_err:{}", session.cfg.name),
                    format!(
                        "MTProto auto-reauth failed for '{}': {err}",
                        session.cfg.name
                    ),
                );
                Err(err)
            }
        }
    }

    /// Ensures the session has a non-expired `api_hash`, scraping `fragment.com` if needed.
    pub async fn ensure_hash(
        &self,
        session: &FragmentSession,
        force: bool,
    ) -> Result<String, AppError> {
        let now = Utc::now().timestamp();
        if !force {
            let guard = session.state.read().await;
            if let Some(hash) = &guard.api_hash
                && now - guard.hash_fetched_at < HASH_TTL_SECS
            {
                return Ok(hash.clone());
            }
        }
        self.fetch_page_and_hash(session).await
    }

    async fn fetch_page_and_hash(&self, session: &FragmentSession) -> Result<String, AppError> {
        let cookie_hdr = format_cookie_header(&session.state.read().await.cookies);
        let resp = session
            .client
            .get(FRAGMENT_BASE_URL)
            .header("Cookie", cookie_hdr)
            .header("Accept", "text/html,application/xhtml+xml")
            .send()
            .await
            .map_err(|e| {
                AppError::upstream("FRAGMENT_HTTP", format!("GET fragment failed: {e}"))
            })?;

        let set_cookies = extract_set_cookies(resp.headers());
        let html = resp
            .text()
            .await
            .map_err(|e| AppError::upstream("FRAGMENT_HTTP", format!("read body failed: {e}")))?;
        let hash = extract_api_hash(&html).ok_or_else(|| {
            AppError::upstream(
                "FRAGMENT_HASH_MISSING",
                "could not locate apiUrl hash in HTML",
            )
        })?;
        let now = Utc::now().timestamp();
        let cookies_json = update_session_hash_state(
            session,
            set_cookies,
            &hash,
            now,
            extract_ton_proof_payload(&html),
        )
        .await;
        self.db
            .upsert_session_hash(&session.cfg.name, &cookies_json, &hash, now)
            .await?;
        Ok(hash)
    }

    async fn send_rpc_once(
        &self,
        session: &FragmentSession,
        hash: &str,
        params: &[(&str, &str)],
    ) -> Result<Value, AppError> {
        let url = format!("{FRAGMENT_BASE_URL}/api?hash={hash}");
        let cookie_hdr = format_cookie_header(&session.state.read().await.cookies);
        let resp = session
            .client
            .post(&url)
            .header("Cookie", cookie_hdr)
            .header("X-Requested-With", "XMLHttpRequest")
            .header("Origin", FRAGMENT_BASE_URL)
            .header("Referer", FRAGMENT_BASE_URL)
            .form(params)
            .send()
            .await
            .map_err(|e| AppError::upstream("FRAGMENT_HTTP", format!("POST rpc failed: {e}")))?;

        let set_cookies = extract_set_cookies(resp.headers());
        if !set_cookies.is_empty() {
            persist_updated_cookies(&self.db, session, set_cookies).await?;
        }
        let status = resp.status();
        let body = resp.text().await.map_err(|e| {
            AppError::upstream("FRAGMENT_HTTP", format!("read rpc body failed: {e}"))
        })?;
        if !status.is_success() {
            return Err(AppError::upstream(
                "FRAGMENT_HTTP_STATUS",
                format!("Fragment HTTP {status}: {body}"),
            ));
        }
        serde_json::from_str::<Value>(&body).map_err(|e| {
            warn!(session = %session.cfg.name, "non-JSON Fragment response: {e}");
            map_fragment_error(&body)
        })
    }
}

async fn update_session_hash_state(
    session: &FragmentSession,
    set_cookies: Vec<(String, String)>,
    hash: &str,
    now: i64,
    proof_payload: Option<String>,
) -> String {
    let mut guard = session.state.write().await;
    for (k, v) in set_cookies {
        guard.cookies.insert(k, v);
    }
    guard.api_hash = Some(hash.to_owned());
    guard.hash_fetched_at = now;
    if proof_payload.is_some() {
        guard.ton_proof_payload = proof_payload;
    }
    serde_json::to_string(&guard.cookies).unwrap_or_else(|_| "{}".to_owned())
}

async fn persist_updated_cookies(
    db: &Db,
    session: &FragmentSession,
    updates: Vec<(String, String)>,
) -> Result<(), AppError> {
    let json = {
        let mut guard = session.state.write().await;
        for (k, v) in updates {
            guard.cookies.insert(k, v);
        }
        serde_json::to_string(&guard.cookies).unwrap_or_else(|_| "{}".to_owned())
    };
    db.upsert_session_cookies(&session.cfg.name, &json).await
}
