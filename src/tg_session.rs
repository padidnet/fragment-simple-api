use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};

use grammers_session::types::{
    ChannelState, DcOption, PeerId, PeerInfo, UpdateState, UpdatesState,
};
use grammers_session::{BoxFuture, Session, SessionData};
use serde::{Deserialize, Serialize};

use crate::error::AppError;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct JsonSessionData {
    home_dc: i32,
    dc_options: HashMap<i32, DcOption>,
    peer_infos: HashMap<PeerId, PeerInfo>,
    updates_state: UpdatesState,
}

impl Default for JsonSessionData {
    fn default() -> Self {
        let base = SessionData::default();
        Self {
            home_dc: base.home_dc,
            dc_options: base.dc_options,
            peer_infos: base.peer_infos,
            updates_state: base.updates_state,
        }
    }
}

/// JSON-backed [`Session`] storage avoiding duplicate native `sqlite3` linking with `sqlx`.
pub struct JsonSession {
    path: PathBuf,
    data: Mutex<JsonSessionData>,
}

impl JsonSession {
    /// Loads a `grammers` JSON session from `path`, or initializes default DC state if absent.
    pub fn load(path: &Path) -> Result<Self, AppError> {
        let data = if path.exists() {
            let bytes = std::fs::read(path).map_err(|e| {
                AppError::Internal(format!("read MTProto session {}: {e}", path.display()))
            })?;
            serde_json::from_slice(&bytes).map_err(|e| {
                AppError::bad_request(
                    "MTPROTO_SESSION_INVALID",
                    format!("invalid JSON MTProto session {}: {e}", path.display()),
                )
            })?
        } else {
            JsonSessionData::default()
        };
        Ok(Self {
            path: path.to_path_buf(),
            data: Mutex::new(data),
        })
    }

    fn lock_data(&self) -> Result<MutexGuard<'_, JsonSessionData>, std::io::Error> {
        self.data
            .lock()
            .map_err(|_| std::io::Error::other("MTProto session lock poisoned"))
    }

    fn lock_and_save<F>(&self, mutate: F) -> Result<(), std::io::Error>
    where
        F: FnOnce(&mut JsonSessionData),
    {
        let mut guard = self.lock_data()?;
        mutate(&mut guard);
        if let Some(parent) = self.path.parent()
            && !parent.as_os_str().is_empty()
        {
            let _ = std::fs::create_dir_all(parent);
        }
        let bytes = serde_json::to_vec_pretty(&*guard).map_err(std::io::Error::other)?;
        std::fs::write(&self.path, bytes)
    }
}

impl Session for JsonSession {
    type Error = std::io::Error;

    fn home_dc_id(&self) -> Result<i32, Self::Error> {
        Ok(self.lock_data()?.home_dc)
    }

    fn set_home_dc_id(&self, dc_id: i32) -> BoxFuture<'_, Result<(), Self::Error>> {
        boxed_ready(self.lock_and_save(|d| d.home_dc = dc_id))
    }

    fn dc_option(&self, dc_id: i32) -> Result<Option<DcOption>, Self::Error> {
        Ok(self.lock_data()?.dc_options.get(&dc_id).cloned())
    }

    fn set_dc_option(&self, dc_option: &DcOption) -> BoxFuture<'_, Result<(), Self::Error>> {
        let opt = dc_option.clone();
        let res = self.lock_and_save(|d| {
            d.dc_options.insert(opt.id, opt);
        });
        boxed_ready(res)
    }

    fn peer(&self, peer: PeerId) -> BoxFuture<'_, Result<Option<PeerInfo>, Self::Error>> {
        boxed_ready(self.lock_data().map(|d| d.peer_infos.get(&peer).cloned()))
    }

    fn cache_peer(&self, peer: PeerInfo) -> BoxFuture<'_, Result<(), Self::Error>> {
        let res = self.lock_and_save(|d| {
            d.peer_infos
                .entry(peer.id())
                .or_insert_with(|| peer.clone())
                .extend_info(&peer);
        });
        boxed_ready(res)
    }

    fn updates_state(&self) -> BoxFuture<'_, Result<UpdatesState, Self::Error>> {
        boxed_ready(self.lock_data().map(|d| d.updates_state.clone()))
    }

    fn set_update_state(&self, update: UpdateState) -> BoxFuture<'_, Result<(), Self::Error>> {
        let res = self.lock_and_save(|d| apply_update(&mut d.updates_state, update));
        boxed_ready(res)
    }
}

fn boxed_ready<'a, T: Send + 'a>(
    res: Result<T, std::io::Error>,
) -> BoxFuture<'a, Result<T, std::io::Error>> {
    Box::pin(std::future::ready(res))
}

fn apply_update(state: &mut UpdatesState, update: UpdateState) {
    match update {
        UpdateState::All(all) => *state = all,
        UpdateState::Primary { pts, date, seq } => {
            state.pts = pts;
            state.date = date;
            state.seq = seq;
        }
        UpdateState::Secondary { qts } => state.qts = qts,
        UpdateState::Channel { id, pts } => {
            state.channels.retain(|c| c.id != id);
            state.channels.push(ChannelState { id, pts });
        }
    }
}
