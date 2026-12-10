use std::collections::HashMap;

use serde_json::{Value, json};
use tracing::{info, warn};

use crate::db::Db;
use crate::error::AppError;
use crate::fragment::{FragmentManager, FragmentSession, has_mtproto_reauth};
use crate::ton_wallet::WalletHandle;

const FRAGMENT_DOMAIN: &str = "fragment.com";

/// Ensures every enabled Fragment session has a valid `stel_ton_token` bound to its `bound_wallet`.
pub async fn bind_all_sessions(
    fragment: &FragmentManager,
    wallets: &HashMap<String, WalletHandle>,
    db: &Db,
) -> Result<(), AppError> {
    for session in fragment.list_sessions().await {
        let has_token = session
            .state
            .read()
            .await
            .cookies
            .contains_key("stel_token");
        if !has_token
            && has_mtproto_reauth(&session)
            && let Err(err) = fragment.try_mtproto_reauth(&session).await
        {
            warn!(session = %session.cfg.name, error = %err, "startup MTProto bootstrap failed");
        }
        let Some(ref bound_name) = session.cfg.bound_wallet else {
            continue;
        };
        let Some(wallet) = wallets.get(bound_name) else {
            return Err(AppError::bad_request(
                "BOUND_WALLET_MISSING",
                format!("bound wallet '{bound_name}' not found"),
            ));
        };
        if let Err(err) = ensure_session_ton_proof(fragment, &session, wallet, db).await {
            warn!(session = %session.cfg.name, error = %err, "ton_proof binding failed");
        }
    }
    Ok(())
}

/// Restores cached `stel_ton_token` from SQLite or executes Fragment `ton_proof` challenge-response.
pub async fn ensure_session_ton_proof(
    fragment: &FragmentManager,
    session: &FragmentSession,
    wallet: &WalletHandle,
    db: &Db,
) -> Result<String, AppError> {
    if let Some(cached) = db
        .load_ton_proof_token(&session.cfg.name, &wallet.address_str)
        .await?
    {
        inject_ton_token(session, &cached).await;
        return Ok(cached);
    }
    refresh_ton_proof(fragment, session, wallet, db).await
}

/// Performs fresh TON Connect `ton_proof` authentication against Fragment and caches the token.
pub async fn refresh_ton_proof(
    fragment: &FragmentManager,
    session: &FragmentSession,
    wallet: &WalletHandle,
    db: &Db,
) -> Result<String, AppError> {
    let _hash = fragment.ensure_hash(session, true).await?;
    let payload = resolve_challenge_payload(fragment, session).await?;
    let (account_json, proof_json) = build_ton_proof_fields(wallet, &payload)?;
    let resp = fragment
        .post_rpc(
            session,
            &[
                ("method", "checkTonProofAuth"),
                ("account", &account_json),
                ("proof", &proof_json),
            ],
        )
        .await?;
    let token = extract_ton_token(session, &resp).await?;
    db.upsert_ton_proof_token(&session.cfg.name, &wallet.address_str, &token)
        .await?;
    inject_ton_token(session, &token).await;
    info!(session = %session.cfg.name, wallet = %wallet.address_str, "bound wallet via ton_proof");
    Ok(token)
}

async fn resolve_challenge_payload(
    fragment: &FragmentManager,
    session: &FragmentSession,
) -> Result<String, AppError> {
    let existing = session.state.read().await.ton_proof_payload.clone();
    if let Some(p) = existing
        && !p.is_empty()
    {
        return Ok(p);
    }
    fetch_ton_proof_challenge(fragment, session).await
}

fn build_ton_proof_fields(
    wallet: &WalletHandle,
    payload: &str,
) -> Result<(String, String), AppError> {
    let signed = wallet.sign_ton_proof(FRAGMENT_DOMAIN, payload)?;
    let account = json!({
        "address": wallet.address.to_raw(),
        "chain": "-239",
        "walletStateInit": signed.state_init_b64,
        "publicKey": wallet.public_key_hex(),
    })
    .to_string();
    let proof = json!({
        "timestamp": signed.timestamp,
        "domain": {
            "lengthBytes": signed.domain_len,
            "value": signed.domain,
        },
        "signature": signed.signature_b64,
        "payload": signed.payload,
    })
    .to_string();
    Ok((account, proof))
}

async fn fetch_ton_proof_challenge(
    fragment: &FragmentManager,
    session: &FragmentSession,
) -> Result<String, AppError> {
    let resp = fragment
        .post_rpc(session, &[("method", "initTonAuth")])
        .await?;
    resp.get("ton_proof")
        .or_else(|| resp.get("payload"))
        .and_then(Value::as_str)
        .map(ToOwned::to_owned)
        .ok_or_else(|| {
            AppError::upstream(
                "TON_PROOF_CHALLENGE_MISSING",
                "Fragment did not return ton_proof challenge payload",
            )
        })
}

async fn extract_ton_token(session: &FragmentSession, resp: &Value) -> Result<String, AppError> {
    if let Some(tok) = resp
        .get("ton_token")
        .or_else(|| resp.get("stel_ton_token"))
        .and_then(Value::as_str)
        && !tok.is_empty()
    {
        return Ok(tok.to_owned());
    }
    let guard = session.state.read().await;
    if let Some(tok) = guard.cookies.get("stel_ton_token")
        && !tok.is_empty()
    {
        return Ok(tok.clone());
    }
    Err(AppError::upstream(
        "TON_PROOF_FAILED",
        "Fragment rejected ton_proof wallet binding",
    ))
}

async fn inject_ton_token(session: &FragmentSession, token: &str) {
    session
        .state
        .write()
        .await
        .cookies
        .insert("stel_ton_token".to_owned(), token.to_owned());
}
