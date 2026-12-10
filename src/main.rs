mod alerts;
mod config;
mod config_types;
mod db;
mod db_models;
mod db_sessions;
mod db_transitions;
mod error;
mod fragment;
mod fragment_auth;
mod fragment_html;
mod fragment_products;
mod fragment_search;
mod fragment_session;
mod fragment_types;
mod mtproto_reauth;
mod recovery;
mod route_types;
mod routes;
mod routes_history;
mod routes_purchase;
mod tg_gifts;
#[cfg(feature = "mtproto-reauth")]
mod tg_session;
mod ton_adnl;
mod ton_sweep;
mod ton_sweep_plan;
mod ton_wallet;
mod wallet_pool;
mod wallet_step2;
mod wallet_worker;

use std::path::PathBuf;
use std::sync::Arc;

use tokio::net::TcpListener;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::Notify;
use tracing::{error, info};
use tracing_subscriber::EnvFilter;

use crate::alerts::AlertDispatcher;
use crate::config::{ConfigHolder, RuntimeConfig};
use crate::db::Db;
use crate::error::AppError;
use crate::fragment::FragmentManager;
use crate::routes::{AppState, build_router};
use crate::ton_adnl::AdnlPool;
use crate::ton_sweep::LiquidityCoordinator;
use crate::wallet_pool::WalletPool;

#[tokio::main]
async fn main() -> Result<(), AppError> {
    init_tracing();
    let cfg_path = resolve_config_path();
    let initial_cfg = RuntimeConfig::load_from_path(&cfg_path)?;
    let bind_addr = initial_cfg.server.bind.clone();
    let config = ConfigHolder::new(cfg_path, initial_cfg);
    let alerts = AlertDispatcher::spawn(config.clone());
    let app_state = build_app_state(config.clone(), alerts.clone()).await?;

    spawn_sighup_reloader(config, app_state.fragment.clone(), alerts.clone());

    let listener = TcpListener::bind(&bind_addr)
        .await
        .map_err(|e| AppError::Internal(format!("bind {bind_addr} failed: {e}")))?;
    info!(bind = %bind_addr, "fragment-simple-api listening");
    alerts.info(
        "startup",
        format!("fragment-simple-api started on {bind_addr}"),
    );

    axum::serve(listener, build_router(app_state))
        .with_graceful_shutdown(shutdown_signal())
        .await
        .map_err(|e| AppError::Internal(format!("HTTP server error: {e}")))
}

async fn build_app_state(
    config: ConfigHolder,
    alerts: AlertDispatcher,
) -> Result<AppState, AppError> {
    let db = Db::connect(&config.get().server.db_path).await?;
    let adnl = AdnlPool::connect(&config.get().ton)?;
    let fragment = FragmentManager::init(config.clone(), db.clone(), alerts.clone()).await?;
    let pool = WalletPool::init(
        config.clone(),
        db.clone(),
        adnl.clone(),
        fragment.clone(),
        alerts.clone(),
    )
    .await?;

    let handles = pool.handles_snapshot().await;
    fragment_auth::bind_all_sessions(&fragment, &handles, &db).await?;
    recovery::reconcile_startup(&db, &adnl, &pool, &alerts).await?;

    let coordinator = LiquidityCoordinator::new(
        config.clone(),
        db.clone(),
        adnl.clone(),
        pool.clone(),
        alerts.clone(),
    );
    let wake_poller = Arc::new(Notify::new());
    recovery::spawn_background_pollers(
        config.clone(),
        db.clone(),
        pool.clone(),
        coordinator,
        alerts,
        wake_poller.clone(),
    );
    Ok(AppState {
        config,
        db,
        adnl,
        fragment,
        pool,
        wake_poller,
    })
}

fn init_tracing() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .json()
        .init();
}

fn resolve_config_path() -> PathBuf {
    std::env::var("CONFIG_PATH").map_or_else(|_| PathBuf::from("./config.toml"), PathBuf::from)
}

fn spawn_sighup_reloader(config: ConfigHolder, fragment: FragmentManager, alerts: AlertDispatcher) {
    tokio::spawn(async move {
        let Ok(mut sighup) = signal(SignalKind::hangup()) else {
            error!("failed to register SIGHUP handler");
            return;
        };
        while sighup.recv().await.is_some() {
            match config.reload() {
                Ok(_) => {
                    if let Err(err) = fragment.rebuild_sessions().await {
                        error!("SIGHUP session rebuild failed: {err}");
                        alerts.error(
                            "sighup_session",
                            format!("SIGHUP session rebuild failed: {err}"),
                        );
                    } else {
                        info!("SIGHUP reloaded configuration successfully");
                        alerts.info("sighup_ok", "Reloaded config.toml via SIGHUP");
                    }
                }
                Err(err) => {
                    error!("SIGHUP config reload rejected (keeping active config): {err}");
                    alerts.error(
                        "sighup_invalid",
                        format!("SIGHUP reload rejected, keeping active config: {err}"),
                    );
                }
            }
        }
    });
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    let terminate = async {
        if let Ok(mut sigterm) = signal(SignalKind::terminate()) {
            let _ = sigterm.recv().await;
        }
    };
    tokio::select! {
        () = ctrl_c => {},
        () = terminate => {},
    }
    info!("graceful shutdown initiated");
}
