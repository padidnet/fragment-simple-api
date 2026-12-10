use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicI64;
use std::time::Duration;

use tokio::sync::{Mutex, RwLock};
use wreq::{Client, Proxy};
use wreq_util::Emulation;

use crate::config::SessionConfig;
use crate::db::Db;
use crate::error::AppError;

#[derive(Clone)]
pub struct FragmentSession {
    pub cfg: SessionConfig,
    pub client: Client,
    pub state: Arc<RwLock<SessionRuntimeState>>,
    pub reauth_lock: Arc<Mutex<()>>,
    pub tg_stars_lock: Arc<Mutex<()>>,
    pub last_reauth_at: Arc<AtomicI64>,
}

#[derive(Debug, Clone, Default)]
pub struct SessionRuntimeState {
    pub cookies: HashMap<String, String>,
    pub api_hash: Option<String>,
    pub hash_fetched_at: i64,
    pub ton_proof_payload: Option<String>,
}

#[must_use]
pub fn has_mtproto_reauth(session: &FragmentSession) -> bool {
    session.cfg.mtproto_config().is_some_and(|m| m.enabled)
}

pub async fn build_fragment_session(
    s: &SessionConfig,
    db: &Db,
) -> Result<FragmentSession, AppError> {
    let emulation = pick_emulation(s.browser_profile.as_deref(), &s.name);
    let mut builder = Client::builder()
        .emulation(emulation)
        .timeout(Duration::from_secs(20));
    if let Some(proxy_url) = &s.proxy {
        let proxy = Proxy::all(proxy_url.as_str()).map_err(|e| {
            AppError::bad_request("CONFIG_INVALID", format!("bad proxy for {}: {e}", s.name))
        })?;
        builder = builder.proxy(proxy);
    }
    let client = builder
        .build()
        .map_err(|e| AppError::Internal(format!("build wreq client failed: {e}")))?;
    let mut state = initial_session_state(s);
    if let Some(saved) = db.load_session_state(&s.name).await? {
        if let Ok(parsed) = serde_json::from_str::<HashMap<String, String>>(&saved.cookies_json) {
            state.cookies.extend(parsed);
        }
        state.api_hash = saved.api_hash;
        state.hash_fetched_at = saved.hash_fetched_at.unwrap_or(0);
    }
    Ok(FragmentSession {
        cfg: s.clone(),
        client,
        state: Arc::new(RwLock::new(state)),
        reauth_lock: Arc::new(Mutex::new(())),
        tg_stars_lock: Arc::new(Mutex::new(())),
        last_reauth_at: Arc::new(AtomicI64::new(0)),
    })
}

fn initial_session_state(s: &SessionConfig) -> SessionRuntimeState {
    let mut state = SessionRuntimeState::default();
    if !s.stel_ssid.is_empty() {
        state
            .cookies
            .insert("stel_ssid".to_owned(), s.stel_ssid.clone());
    }
    if !s.stel_token.is_empty() {
        state
            .cookies
            .insert("stel_token".to_owned(), s.stel_token.clone());
    }
    state
        .cookies
        .insert("stel_dt".to_owned(), s.stel_dt.clone());
    state
}

fn pick_emulation(profile: Option<&str>, session_name: &str) -> Emulation {
    match profile {
        None | Some("chrome_137") => Emulation::Chrome137,
        Some(other) => {
            tracing::warn!(
                session = session_name,
                browser_profile = other,
                "unknown browser_profile, defaulting to chrome_137"
            );
            Emulation::Chrome137
        }
    }
}
