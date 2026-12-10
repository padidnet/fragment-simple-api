use std::collections::HashMap;

use serde_json::Value;

use crate::error::{AppError, map_fragment_error};

/// Formats a cookie map as an HTTP `Cookie` header string.
#[must_use]
pub fn format_cookie_header(cookies: &HashMap<String, String>) -> String {
    cookies
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("; ")
}

/// Extracts `Set-Cookie` name=value pairs from response headers.
#[must_use]
pub fn extract_set_cookies(headers: &wreq::header::HeaderMap) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for val in headers.get_all(wreq::header::SET_COOKIE) {
        let Ok(raw) = val.to_str() else {
            continue;
        };
        let pair = raw.split_once(';').map_or(raw, |(p, _)| p);
        if let Some((k, v)) = pair.split_once('=') {
            out.push((k.trim().to_owned(), v.trim().to_owned()));
        }
    }
    out
}

/// Extracts `/api?hash=...` from Fragment HTML `apiUrl`.
#[must_use]
pub fn extract_api_hash(html: &str) -> Option<String> {
    let idx = html.find("/api?hash=")?;
    let tail = &html[idx + "/api?hash=".len()..];
    let hash: String = tail
        .chars()
        .take_while(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '-')
        .collect();
    if hash.is_empty() { None } else { Some(hash) }
}

/// Extracts `tonProof` challenge string from Fragment HTML if present.
#[must_use]
pub fn extract_ton_proof_payload(html: &str) -> Option<String> {
    let idx = html.find("tonProof")?;
    let tail = &html[idx..];
    let colon = tail.find(':')?;
    let after = tail[colon + 1..].trim_start();
    let quote = after.chars().next()?;
    if quote != '"' && quote != '\'' {
        return None;
    }
    let rest = &after[1..];
    let end = rest.find(quote)?;
    Some(rest[..end].to_owned())
}

#[must_use]
pub fn is_hash_error(val: &Value) -> bool {
    val.get("error")
        .and_then(Value::as_str)
        .is_some_and(|e| e.to_ascii_lowercase().contains("hash"))
}

pub fn check_fragment_json_error(val: &Value) -> Result<(), AppError> {
    if let Some(err) = val.get("error").and_then(Value::as_str)
        && !err.is_empty()
    {
        return Err(map_fragment_error(err));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_api_hash_and_ton_proof_payload() {
        let html = r#"<script>Aj.init({"apiUrl":"\/api?hash=abc123XYZ","tonProof":"tp_nonce_99"});</script>"#;
        assert_eq!(extract_api_hash(html).as_deref(), Some("abc123XYZ"));
        assert_eq!(
            extract_ton_proof_payload(html).as_deref(),
            Some("tp_nonce_99")
        );
    }
}
