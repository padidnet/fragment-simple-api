use std::str::FromStr;

use base64::Engine;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use chrono::Utc;
use ed25519_dalek::{Signer, SigningKey};
use hmac::{Hmac, Mac};
use pbkdf2::pbkdf2_hmac;
use sha2::{Digest, Sha256, Sha512};
use ton::ton_wallet::{TonWallet, WalletVersion};
use ton_core::cell::TonCell;
use ton_core::traits::tlb::TLB;
use ton_core::types::{KeyPair, TonAddress, TxLtv2};

use crate::error::AppError;

pub const MAX_V4R2_BATCH: usize = 4;
pub const VALID_UNTIL_TTL_SECS: u32 = 60;
const TEP62_TRANSFER_OP: u32 = 0x5fcc_3d14;
const DEFAULT_SEND_MODE: u8 = 3;

#[derive(Debug, Clone)]
pub struct OutTransfer {
    pub destination: TonAddress,
    pub amount_nano: u64,
    pub bounce: bool,
    pub payload: Option<TonCell>,
}

#[derive(Debug, Clone)]
pub struct SignedExternalBoc {
    pub boc_bytes: Vec<u8>,
    pub boc_hash: String,
    pub seqno: u32,
    pub valid_until: u32,
}

#[derive(Debug, Clone)]
pub struct TonProofSignature {
    pub timestamp: u64,
    pub domain_len: u32,
    pub domain: String,
    pub signature_b64: String,
    pub payload: String,
    pub state_init_b64: String,
}

/// Runtime V4R2 wallet handle holding Ed25519 keys, derived address, and `TonWallet`.
#[derive(Clone)]
pub struct WalletHandle {
    pub name: String,
    pub address: TonAddress,
    pub address_str: String,
    signing_key: SigningKey,
    wallet: TonWallet,
}

impl WalletHandle {
    /// Derives a `WalletVersion::V4R2` wallet on workchain 0 from a 24-word TON mnemonic.
    pub fn from_mnemonic(name: String, mnemonic: &str) -> Result<Self, AppError> {
        let seed = derive_ton_seed(mnemonic)?;
        let signing_key = SigningKey::from_bytes(&seed);
        let pub_bytes = signing_key.verifying_key().to_bytes();
        let key_pair = KeyPair {
            public_key: pub_bytes.to_vec(),
            secret_key: seed.to_vec(),
        };
        let wallet = TonWallet::new(WalletVersion::V4R2, key_pair)
            .map_err(|e| AppError::Internal(format!("wallet {name} derive failed: {e}")))?;
        let address = wallet.address().clone();
        let address_str = address.to_string();
        Ok(Self {
            name,
            address,
            address_str,
            signing_key,
            wallet,
        })
    }

    /// Returns base64-encoded `StateInit` BOC for TON Connect `ton_proof` and `seqno == 0`.
    pub fn state_init_b64(&self) -> Result<String, AppError> {
        let state_init = self
            .wallet
            .state_init()
            .map_err(|e| AppError::Internal(format!("state_init failed: {e}")))?;
        let boc = state_init
            .to_boc()
            .map_err(|e| AppError::Internal(format!("state_init to_boc failed: {e}")))?;
        Ok(STANDARD.encode(boc))
    }

    /// Builds and signs a `V4R2` external message containing 1..=4 internal transfers.
    /// Automatically sets `valid_until = now + 60` and attaches `state_init` when `seqno == 0`.
    pub fn build_signed_batch(
        &self,
        seqno: u32,
        transfers: &[OutTransfer],
    ) -> Result<SignedExternalBoc, AppError> {
        if transfers.is_empty() || transfers.len() > MAX_V4R2_BATCH {
            return Err(AppError::bad_request(
                "INVALID_BATCH_SIZE",
                format!("V4R2 batch must have 1..={MAX_V4R2_BATCH} transfers"),
            ));
        }
        let now = Utc::now().timestamp() as u32;
        let valid_until = now.saturating_add(VALID_UNTIL_TTL_SECS);
        let mut msgs = Vec::with_capacity(transfers.len());
        for tx in transfers {
            msgs.push(build_internal_msg(tx)?);
        }
        let ext_cell = self
            .wallet
            .create_ext_in_msg(msgs, seqno, valid_until, seqno == 0)
            .map_err(|e| AppError::Internal(format!("create_ext_in_msg failed: {e}")))?;
        let boc_bytes = ext_cell
            .to_boc()
            .map_err(|e| AppError::Internal(format!("ext_cell to_boc failed: {e}")))?;
        let boc_hash = hex::encode(Sha256::digest(&boc_bytes));
        Ok(SignedExternalBoc {
            boc_bytes,
            boc_hash,
            seqno,
            valid_until,
        })
    }

    /// Signs a TON Connect 2.0 `ton_proof` challenge for Fragment wallet binding.
    pub fn sign_ton_proof(
        &self,
        domain: &str,
        payload: &str,
    ) -> Result<TonProofSignature, AppError> {
        let timestamp = Utc::now().timestamp() as u64;
        let msg_hash = build_ton_proof_digest(&self.address, domain, timestamp, payload)?;
        let sig = self.signing_key.sign(&msg_hash);
        Ok(TonProofSignature {
            timestamp,
            domain_len: domain.len() as u32,
            domain: domain.to_owned(),
            signature_b64: STANDARD.encode(sig.to_bytes()),
            payload: payload.to_owned(),
            state_init_b64: self.state_init_b64()?,
        })
    }

    /// Returns the public key bytes as lowercase hex for Fragment TON Connect account info.
    #[must_use]
    pub fn public_key_hex(&self) -> String {
        hex::encode(self.signing_key.verifying_key().to_bytes())
    }
}

/// Builds a standard TEP-62 NFT transfer internal message body (`op = 0x5fcc3d14`).
pub fn build_tep62_transfer_body(
    query_id: u64,
    new_owner: &TonAddress,
    response_dest: &TonAddress,
) -> Result<TonCell, AppError> {
    let mut builder = TonCell::builder();
    builder
        .write_num(&TEP62_TRANSFER_OP, 32)
        .map_err(|e| AppError::Internal(format!("write op failed: {e}")))?;
    builder
        .write_num(&query_id, 64)
        .map_err(|e| AppError::Internal(format!("write query_id failed: {e}")))?;
    builder
        .write_address(new_owner)
        .map_err(|e| AppError::Internal(format!("write new_owner failed: {e}")))?;
    builder
        .write_address(response_dest)
        .map_err(|e| AppError::Internal(format!("write response_dest failed: {e}")))?;
    builder
        .write_bit(false)
        .map_err(|e| AppError::Internal(format!("write custom_payload bit failed: {e}")))?;
    builder
        .write_coins(1)
        .map_err(|e| AppError::Internal(format!("write forward_amount failed: {e}")))?;
    builder
        .write_bit(false)
        .map_err(|e| AppError::Internal(format!("write forward_payload bit failed: {e}")))?;
    builder
        .build()
        .map_err(|e| AppError::Internal(format!("build tep62 cell failed: {e}")))
}

/// Builds a text-comment internal message payload (op `0x00000000` + UTF-8 bytes).
pub fn build_comment_payload(comment: &str) -> Result<Option<TonCell>, AppError> {
    if comment.is_empty() {
        return Ok(None);
    }
    if let Ok(cell) = TonCell::from_boc_base64(comment) {
        return Ok(Some(cell));
    }
    let mut builder = TonCell::builder();
    builder
        .write_num(&0_u32, 32)
        .map_err(|e| AppError::Internal(format!("write comment op failed: {e}")))?;
    builder
        .write_bytes(comment.as_bytes())
        .map_err(|e| AppError::Internal(format!("write comment bytes failed: {e}")))?;
    let cell = builder
        .build()
        .map_err(|e| AppError::Internal(format!("build comment cell failed: {e}")))?;
    Ok(Some(cell))
}

/// Parses a TON address string in raw or base64url format.
pub fn parse_ton_address(raw: &str) -> Result<TonAddress, AppError> {
    TonAddress::from_str(raw.trim()).map_err(|e| {
        AppError::bad_request(
            "INVALID_TON_ADDRESS",
            format!("invalid address '{raw}': {e}"),
        )
    })
}

fn build_internal_msg(tx: &OutTransfer) -> Result<(u8, TonCell), AppError> {
    let mut builder = TonCell::builder();
    builder
        .write_bit(false)
        .and_then(|b| b.write_bit(true))
        .and_then(|b| b.write_bit(tx.bounce))
        .and_then(|b| b.write_bit(false))
        .and_then(|b| b.write_num(&0_u8, 2))
        .and_then(|b| b.write_address(&tx.destination))
        .and_then(|b| b.write_coins(tx.amount_nano))
        .and_then(|b| b.write_bit(false))
        .and_then(|b| b.write_coins(0))
        .and_then(|b| b.write_coins(0))
        .and_then(|b| b.write_num(&TxLtv2::default().lt, 64))
        .and_then(|b| b.write_num(&0_u32, 32))
        .and_then(|b| b.write_bit(false))
        .map_err(|e| AppError::Internal(format!("write internal msg header failed: {e}")))?;
    if let Some(body) = &tx.payload {
        builder
            .write_bit(true)
            .and_then(|b| b.write_ref(body.clone().into()))
            .map_err(|e| AppError::Internal(format!("attach payload ref failed: {e}")))?;
    } else {
        builder
            .write_bit(false)
            .map_err(|e| AppError::Internal(format!("write empty body bit failed: {e}")))?;
    }
    let cell = builder
        .build()
        .map_err(|e| AppError::Internal(format!("build internal msg cell failed: {e}")))?;
    Ok((DEFAULT_SEND_MODE, cell))
}

fn derive_ton_seed(mnemonic: &str) -> Result<[u8; 32], AppError> {
    let words: Vec<&str> = mnemonic.split_whitespace().collect();
    if words.len() != 24 {
        return Err(AppError::bad_request(
            "INVALID_MNEMONIC",
            "mnemonic must contain 24 words",
        ));
    }
    let phrase = words.join(" ");
    let mut mac = <Hmac<Sha512> as Mac>::new_from_slice(phrase.as_bytes())
        .map_err(|e| AppError::Internal(format!("hmac init failed: {e}")))?;
    mac.update(b"");
    let entropy = mac.finalize().into_bytes();
    let mut seed = [0_u8; 64];
    pbkdf2_hmac::<Sha512>(&entropy, b"TON default seed", 100_000, &mut seed);
    let mut out = [0_u8; 32];
    out.copy_from_slice(&seed[..32]);
    Ok(out)
}

fn build_ton_proof_digest(
    addr: &TonAddress,
    domain: &str,
    timestamp: u64,
    payload: &str,
) -> Result<[u8; 32], AppError> {
    let mut msg = Vec::with_capacity(128);
    msg.extend_from_slice(b"ton-proof-item-v2/");
    msg.extend_from_slice(&addr.workchain().to_be_bytes());
    msg.extend_from_slice(addr.hash_part());
    msg.extend_from_slice(&(domain.len() as u32).to_le_bytes());
    msg.extend_from_slice(domain.as_bytes());
    msg.extend_from_slice(&timestamp.to_le_bytes());
    msg.extend_from_slice(payload.as_bytes());
    let inner_hash = Sha256::digest(&msg);

    let mut full = Vec::with_capacity(2 + 11 + 32);
    full.extend_from_slice(&[0xff, 0xff]);
    full.extend_from_slice(b"ton-connect");
    full.extend_from_slice(&inner_hash);
    Ok(Sha256::digest(&full).into())
}

/// Encodes raw bytes as URL-safe unpadded base64 (useful for TON hashes/BOCs).
#[must_use]
pub fn encode_b64_url(bytes: &[u8]) -> String {
    URL_SAFE_NO_PAD.encode(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::Verifier;

    const TEST_MNEMONIC: &str = "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon art";

    #[test]
    fn derives_deterministic_v4r2_and_signs_ton_proof() -> Result<(), Box<dyn std::error::Error>> {
        let w1 = WalletHandle::from_mnemonic("w1".to_owned(), TEST_MNEMONIC)?;
        let w2 = WalletHandle::from_mnemonic("w2".to_owned(), TEST_MNEMONIC)?;
        assert_eq!(w1.address_str, w2.address_str);

        let proof = w1.sign_ton_proof("fragment.com", "nonce-123")?;
        let digest =
            build_ton_proof_digest(&w1.address, "fragment.com", proof.timestamp, "nonce-123")?;
        let sig_bytes = STANDARD.decode(&proof.signature_b64)?;
        let sig = ed25519_dalek::Signature::from_slice(&sig_bytes)?;
        w1.signing_key.verifying_key().verify(&digest, &sig)?;
        Ok(())
    }

    #[test]
    fn rejects_batch_larger_than_four() -> Result<(), Box<dyn std::error::Error>> {
        let w = WalletHandle::from_mnemonic("w1".to_owned(), TEST_MNEMONIC)?;
        let tx = OutTransfer {
            destination: w.address.clone(),
            amount_nano: 1_000_000,
            bounce: false,
            payload: None,
        };
        let batch = vec![tx; 5];
        assert!(w.build_signed_batch(0, &batch).is_err());
        Ok(())
    }
}
