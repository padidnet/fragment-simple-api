use std::collections::HashMap;
use std::time::{Duration, Instant};

use serde::Serialize;
use tokio::sync::mpsc;
use tracing::{debug, warn};
use wreq::Client;
use wreq_util::Emulation;

use crate::config::{AlertLevel, ConfigHolder};

#[derive(Debug, Clone)]
pub struct AlertEvent {
    pub level: AlertLevel,
    pub dedup_key: String,
    pub message: String,
}

#[derive(Debug, Serialize)]
struct TelegramMessage<'a> {
    chat_id: i64,
    text: &'a str,
    disable_web_page_preview: bool,
}

/// Non-blocking Telegram alert dispatcher with level filtering and cooldown deduplication.
#[derive(Clone)]
pub struct AlertDispatcher {
    tx: mpsc::Sender<AlertEvent>,
}

impl AlertDispatcher {
    /// Spawns the background alert worker and returns a non-blocking handle.
    #[must_use]
    pub fn spawn(config: ConfigHolder) -> Self {
        let (tx, rx) = mpsc::channel(128);
        tokio::spawn(run_alert_loop(config, rx));
        Self { tx }
    }

    /// Enqueues an alert without blocking callers; drops silently if the queue is full.
    pub fn send(
        &self,
        level: AlertLevel,
        dedup_key: impl Into<String>,
        message: impl Into<String>,
    ) {
        let event = AlertEvent {
            level,
            dedup_key: dedup_key.into(),
            message: message.into(),
        };
        if let Err(err) = self.tx.try_send(event) {
            debug!("alert queue full or closed: {err}");
        }
    }

    pub fn info(&self, key: impl Into<String>, msg: impl Into<String>) {
        self.send(AlertLevel::Info, key, msg);
    }

    pub fn warn(&self, key: impl Into<String>, msg: impl Into<String>) {
        self.send(AlertLevel::Warn, key, msg);
    }

    pub fn error(&self, key: impl Into<String>, msg: impl Into<String>) {
        self.send(AlertLevel::Error, key, msg);
    }
}

/// Checks whether `event` passes level filtering and cooldown, updating `seen` on pass.
pub fn should_dispatch(
    seen: &mut HashMap<String, Instant>,
    event: &AlertEvent,
    min_level: AlertLevel,
    cooldown: Duration,
    now: Instant,
) -> bool {
    if event.level < min_level {
        return false;
    }
    if let Some(last) = seen.get(&event.dedup_key)
        && now.saturating_duration_since(*last) < cooldown
    {
        return false;
    }
    seen.insert(event.dedup_key.clone(), now);
    if seen.len() > 2048 {
        seen.retain(|_, ts| now.saturating_duration_since(*ts) < cooldown);
    }
    true
}

async fn run_alert_loop(config: ConfigHolder, mut rx: mpsc::Receiver<AlertEvent>) {
    let client = Client::builder()
        .emulation(Emulation::Chrome137)
        .timeout(Duration::from_secs(10))
        .build();
    let Ok(client) = client else {
        warn!("failed to build Telegram alert HTTP client");
        return;
    };
    let mut seen: HashMap<String, Instant> = HashMap::new();
    while let Some(event) = rx.recv().await {
        let cfg = config.get();
        if !cfg.alerts.enabled || cfg.alerts.bot_token.is_empty() || cfg.alerts.chat_ids.is_empty()
        {
            continue;
        }
        let cooldown = Duration::from_secs(cfg.alerts.cooldown_sec);
        if !should_dispatch(
            &mut seen,
            &event,
            cfg.alerts.level,
            cooldown,
            Instant::now(),
        ) {
            continue;
        }
        send_to_chats(&client, &cfg.alerts.bot_token, &cfg.alerts.chat_ids, &event).await;
    }
}

async fn send_to_chats(client: &Client, token: &str, chat_ids: &[i64], event: &AlertEvent) {
    let url = format!("https://api.telegram.org/bot{token}/sendMessage");
    let text = format!("[{:?}] {}", event.level, event.message);
    for &chat_id in chat_ids {
        let payload = TelegramMessage {
            chat_id,
            text: &text,
            disable_web_page_preview: true,
        };
        if let Err(err) = client.post(&url).json(&payload).send().await {
            warn!(chat_id, "failed to deliver Telegram alert: {err}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filters_levels_and_deduplicates_within_cooldown() {
        let mut seen = HashMap::new();
        let t0 = Instant::now();
        let cooldown = Duration::from_secs(300);

        let info = AlertEvent {
            level: AlertLevel::Info,
            dedup_key: "k1".to_owned(),
            message: "info".to_owned(),
        };
        assert!(!should_dispatch(
            &mut seen,
            &info,
            AlertLevel::Warn,
            cooldown,
            t0
        ));

        let warn_ev = AlertEvent {
            level: AlertLevel::Warn,
            dedup_key: "k2".to_owned(),
            message: "warn".to_owned(),
        };
        assert!(should_dispatch(
            &mut seen,
            &warn_ev,
            AlertLevel::Warn,
            cooldown,
            t0
        ));
        assert!(!should_dispatch(
            &mut seen,
            &warn_ev,
            AlertLevel::Warn,
            cooldown,
            t0 + Duration::from_secs(60)
        ));
        assert!(should_dispatch(
            &mut seen,
            &warn_ev,
            AlertLevel::Warn,
            cooldown,
            t0 + Duration::from_secs(301)
        ));
    }
}
