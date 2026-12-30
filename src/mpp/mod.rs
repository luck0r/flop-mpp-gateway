use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use base64::Engine as _;
use chrono::{DateTime, Duration, SecondsFormat, Utc};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use thiserror::Error;
use tiny_keccak::{Hasher, Keccak};
use uuid::Uuid;

pub const METHOD_TEMPO: &str = "tempo";
pub const INTENT_CHARGE: &str = "charge";
pub const PAYMENT_SCHEME: &str = "Payment";
pub const PAYMENT_RECEIPT_HEADER: &str = "Payment-Receipt";
pub const PAYMENT_AUTHORIZATION_HEADER: &str = "Payment-Authorization";
pub const MAX_CREDENTIAL_TOKEN_LEN: usize = 16 * 1024;

const ATTRIBUTION_TAG: &[u8] = b"mpp";
const ATTRIBUTION_VERSION: u8 = 0x01;
const TAG_BYTES: usize = 4;
const FINGERPRINT_BYTES: usize = 10;
const NONCE_BYTES: usize = 7;
const SERVER_OFFSET: usize = TAG_BYTES + 1;
const CLIENT_OFFSET: usize = SERVER_OFFSET + FINGERPRINT_BYTES;
const NONCE_OFFSET: usize = CLIENT_OFFSET + FINGERPRINT_BYTES;

type HmacSha256 = Hmac<Sha256>;

#[derive(Debug, Error)]
pub enum MppError {
    #[error("missing payment credential")]
    MissingCredential,
    #[error("conflicting Authorization and Payment-Authorization headers")]
    ConflictingHeaders,
    #[error("payment credential exceeds 16 KiB limit")]
    CredentialTooLarge,
    #[error("invalid credential encoding: {0}")]
    InvalidEncoding(String),
    #[error("invalid challenge signature or fields: {0}")]
    InvalidChallenge(String),
    #[error("challenge has expired")]
    ExpiredChallenge,
    #[error("request body digest does not match challenge digest")]
    DigestMismatch,
    #[error("unsupported payment method or intent")]
    UnsupportedMethod,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChargeRequest {
    pub amount: String,
    pub currency: String,
    pub recipient: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(rename = "externalId", skip_serializing_if = "Option::is_none")]
    pub external_id: Option<String>,
    #[serde(rename = "methodDetails", skip_serializing_if = "Option::is_none")]
    pub method_details: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChallengeEcho {
    pub id: String,
    pub realm: String,
    pub method: String,
    pub intent: String,
    pub request: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub digest: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub opaque: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Credential {
    pub challenge: ChallengeEcho,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    pub payload: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Receipt {
    pub status: String,
    pub method: String,
    pub timestamp: String,
    pub reference: String,
    #[serde(rename = "externalId", skip_serializing_if = "Option::is_none")]
    pub external_id: Option<String>,
    #[serde(rename = "fundingCurrency", skip_serializing_if = "Option::is_none")]
    pub funding_currency: Option<String>,
}

#[derive(Debug, Clone)]
pub struct MintedChallenge {
    pub id: String,
    pub realm: String,
    pub method: String,
    pub intent: String,
    pub request_b64: String,
    pub expires: String,
    pub digest: String,
    pub www_authenticate_item: String,
}

#[derive(Debug, Clone)]
pub struct VerifiedChallenge {
    pub id: String,
    pub realm: String,
    pub request: ChargeRequest,
    pub amount_base_units: u128,
    pub currency: String,
    pub recipient: String,
    pub chain_id: u64,
    pub digest: String,
    pub expires_at: i64,
}

pub fn keccak256(data: &[u8]) -> [u8; 32] {
    let mut hasher = Keccak::v256();
    let mut out = [0u8; 32];
    hasher.update(data);
    hasher.finalize(&mut out);
    out
}

/// Byte-for-byte compatible with `nanocode_mpp::charge::attribution`.
pub fn attribution_memo(challenge_id: &str, realm: &str, client_id: Option<&str>) -> [u8; 32] {
    let mut memo = [0u8; 32];
    memo[..TAG_BYTES].copy_from_slice(&keccak256(ATTRIBUTION_TAG)[..TAG_BYTES]);
    memo[TAG_BYTES] = ATTRIBUTION_VERSION;
    memo[SERVER_OFFSET..CLIENT_OFFSET].copy_from_slice(&keccak256(realm.as_bytes())[..FINGERPRINT_BYTES]);
    if let Some(client) = client_id {
        memo[CLIENT_OFFSET..NONCE_OFFSET]
            .copy_from_slice(&keccak256(client.as_bytes())[..FINGERPRINT_BYTES]);
    }
    memo[NONCE_OFFSET..].copy_from_slice(&keccak256(challenge_id.as_bytes())[..NONCE_BYTES]);
    memo
}

/// Verifies TIP-20 attribution memo bytes against server realm & challenge id,
/// leaving bytes 15..25 (optional client fingerprint) unconstrained so both
/// anonymous and client-identified MPP wallets pass.
pub fn verify_attribution_memo(memo: &[u8; 32], challenge_id: &str, realm: &str) -> bool {
    let expected = attribution_memo(challenge_id, realm, None);
    let prefix_ok: bool = memo[..CLIENT_OFFSET].ct_eq(&expected[..CLIENT_OFFSET]).into();
    let nonce_ok: bool = memo[NONCE_OFFSET..].ct_eq(&expected[NONCE_OFFSET..]).into();
    prefix_ok && nonce_ok
}

pub fn request_digest(method: &str, canonical_path: &str, body: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(method.as_bytes());
    hasher.update(b"\n");
    hasher.update(canonical_path.as_bytes());
    hasher.update(b"\n");
    hasher.update(body);
    let hash = hasher.finalize();
    format!("sha-256=:{}:", STANDARD.encode(hash))
}

struct ChallengeMacFields<'a> {
    nonce: &'a str,
    realm: &'a str,
    method: &'a str,
    intent: &'a str,
    request_b64: &'a str,
    expires: &'a str,
    digest: &'a str,
}

fn compute_challenge_mac(secret: &[u8], f: &ChallengeMacFields<'_>) -> String {
    let mut mac = HmacSha256::new_from_slice(secret).expect("HMAC accepts any key length");
    for field in [
        f.nonce,
        f.realm,
        f.method,
        f.intent,
        f.request_b64,
        f.expires,
        f.digest,
    ] {
        mac.update(&(field.len() as u64).to_be_bytes());
        mac.update(field.as_bytes());
    }
    let tag = mac.finalize().into_bytes();
    hex::encode(&tag[..16])
}

#[allow(clippy::too_many_arguments)]
pub fn mint_charge_challenge(
    secret: &[u8],
    realm: &str,
    chain_id: u64,
    currency: &str,
    recipient: &str,
    amount_base_units: u128,
    machine_token_enabled: bool,
    digest: &str,
    ttl_secs: u64,
    description: Option<String>,
) -> MintedChallenge {
    let expires_dt = Utc::now() + Duration::seconds(ttl_secs as i64);
    let expires = expires_dt.to_rfc3339_opts(SecondsFormat::Secs, true);
    let nonce = Uuid::new_v4().simple().to_string();

    let charge_req = ChargeRequest {
        amount: amount_base_units.to_string(),
        currency: currency.to_owned(),
        recipient: recipient.to_owned(),
        description,
        external_id: None,
        method_details: Some(json!({
            "chainId": chain_id,
            "feePayer": false,
            "machineTokenEnabled": machine_token_enabled,
        })),
    };
    let request_json = serde_json::to_vec(&charge_req).expect("ChargeRequest serializes");
    let request_b64 = URL_SAFE_NO_PAD.encode(request_json);

    let mac_hex = compute_challenge_mac(
        secret,
        &ChallengeMacFields {
            nonce: &nonce,
            realm,
            method: METHOD_TEMPO,
            intent: INTENT_CHARGE,
            request_b64: &request_b64,
            expires: &expires,
            digest,
        },
    );
    let id = format!("{nonce}.{mac_hex}");

    // Deliberately omit `header="Payment-Authorization"` so `nanocode_mpp`'s default
    // `Exchange::check_challenge` accepts it (it rejects Payment-Authorization as unsafe).
    let www_authenticate_item = format!(
        "{PAYMENT_SCHEME} id=\"{id}\", realm=\"{realm}\", method=\"{METHOD_TEMPO}\", intent=\"{INTENT_CHARGE}\", request=\"{request_b64}\", expires=\"{expires}\", digest=\"{digest}\""
    );

    MintedChallenge {
        id,
        realm: realm.to_owned(),
        method: METHOD_TEMPO.to_owned(),
        intent: INTENT_CHARGE.to_owned(),
        request_b64,
        expires,
        digest: digest.to_owned(),
        www_authenticate_item,
    }
}

pub fn extract_payment_token(
    authorization: Option<&str>,
    payment_authorization: Option<&str>,
) -> Result<Option<String>, MppError> {
    let parse_one = |raw: &str| -> Result<Option<String>, MppError> {
        let trimmed = raw.trim();
        let Some(rest) = trimmed
            .strip_prefix("Payment ")
            .or_else(|| trimmed.strip_prefix("payment "))
        else {
            return Ok(None);
        };
        let token = rest.trim();
        if token.is_empty() {
            return Err(MppError::InvalidEncoding("empty Payment credential".into()));
        }
        if token.len() > MAX_CREDENTIAL_TOKEN_LEN {
            return Err(MppError::CredentialTooLarge);
        }
        Ok(Some(token.to_owned()))
    };

    let from_auth = authorization.map(parse_one).transpose()?.flatten();
    let from_pay = payment_authorization.map(parse_one).transpose()?.flatten();

    match (from_auth, from_pay) {
        (Some(a), Some(b)) if a != b => Err(MppError::ConflictingHeaders),
        (Some(a), _) => Ok(Some(a)),
        (None, Some(b)) => Ok(Some(b)),
        (None, None) => Ok(None),
    }
}

pub fn decode_credential(token: &str) -> Result<Credential, MppError> {
    let normalized: String = token
        .chars()
        .filter(|c| *c != '=')
        .map(|c| match c {
            '+' => '-',
            '/' => '_',
            other => other,
        })
        .collect();
    let bytes = URL_SAFE_NO_PAD
        .decode(normalized)
        .map_err(|e| MppError::InvalidEncoding(format!("base64url decode failed: {e}")))?;
    serde_json::from_slice(&bytes)
        .map_err(|e| MppError::InvalidEncoding(format!("credential JSON invalid: {e}")))
}

#[allow(clippy::too_many_arguments)]
pub fn verify_challenge_echo(
    secret: &[u8],
    expected_realm: &str,
    expected_chain_id: u64,
    expected_recipient: &str,
    accepted_tokens: &[(String, String)],
    expected_digest: &str,
    echo: &ChallengeEcho,
    now_unix: i64,
    allow_expired_for_retry_credit: bool,
) -> Result<VerifiedChallenge, MppError> {
    if echo.method != METHOD_TEMPO || echo.intent != INTENT_CHARGE {
        return Err(MppError::UnsupportedMethod);
    }
    if echo.realm != expected_realm {
        return Err(MppError::InvalidChallenge("realm mismatch".into()));
    }
    let expires = echo
        .expires
        .as_deref()
        .ok_or_else(|| MppError::InvalidChallenge("missing expires".into()))?;
    let expires_dt = DateTime::parse_from_rfc3339(expires)
        .map_err(|_| MppError::InvalidChallenge("invalid expires timestamp".into()))?;
    let expires_at = expires_dt.timestamp();

    let digest = echo
        .digest
        .as_deref()
        .ok_or_else(|| MppError::InvalidChallenge("missing digest".into()))?;

    let (nonce, provided_mac) = echo
        .id
        .split_once('.')
        .ok_or_else(|| MppError::InvalidChallenge("malformed challenge id".into()))?;
    let expected_mac = compute_challenge_mac(
        secret,
        &ChallengeMacFields {
            nonce,
            realm: &echo.realm,
            method: &echo.method,
            intent: &echo.intent,
            request_b64: &echo.request,
            expires,
            digest,
        },
    );
    let mac_ok: bool = provided_mac
        .as_bytes()
        .ct_eq(expected_mac.as_bytes())
        .into();
    if !mac_ok {
        return Err(MppError::InvalidChallenge("invalid challenge HMAC".into()));
    }

    let digest_ok: bool = digest
        .as_bytes()
        .ct_eq(expected_digest.as_bytes())
        .into();
    if !digest_ok {
        return Err(MppError::DigestMismatch);
    }

    if !allow_expired_for_retry_credit && now_unix > expires_at {
        return Err(MppError::ExpiredChallenge);
    }

    let req_bytes = URL_SAFE_NO_PAD
        .decode(echo.request.trim_end_matches('='))
        .map_err(|e| MppError::InvalidChallenge(format!("request base64url invalid: {e}")))?;
    let req: ChargeRequest = serde_json::from_slice(&req_bytes)
        .map_err(|e| MppError::InvalidChallenge(format!("request JSON invalid: {e}")))?;

    let amount_base_units: u128 = req
        .amount
        .parse()
        .map_err(|_| MppError::InvalidChallenge("invalid charge amount".into()))?;
    if amount_base_units == 0 {
        return Err(MppError::InvalidChallenge("zero charge amount".into()));
    }

    let chain_id = req
        .method_details
        .as_ref()
        .and_then(|v| v.get("chainId"))
        .and_then(Value::as_u64)
        .ok_or_else(|| MppError::InvalidChallenge("missing methodDetails.chainId".into()))?;
    if chain_id != expected_chain_id {
        return Err(MppError::InvalidChallenge("chainId mismatch".into()));
    }

    if !req.recipient.eq_ignore_ascii_case(expected_recipient) {
        return Err(MppError::InvalidChallenge("recipient mismatch".into()));
    }

    let token_lower = req.currency.to_ascii_lowercase();
    if !accepted_tokens.iter().any(|(addr, _)| *addr == token_lower) {
        return Err(MppError::InvalidChallenge("currency not accepted".into()));
    }

    Ok(VerifiedChallenge {
        id: echo.id.clone(),
        realm: echo.realm.clone(),
        request: req.clone(),
        amount_base_units,
        currency: token_lower,
        recipient: req.recipient.to_ascii_lowercase(),
        chain_id,
        digest: digest.to_owned(),
        expires_at,
    })
}

pub fn format_receipt_header(
    tx_hash: &str,
    challenge_id: &str,
    funding_currency: &str,
) -> String {
    let receipt = Receipt {
        status: "success".to_owned(),
        method: METHOD_TEMPO.to_owned(),
        timestamp: Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true),
        reference: tx_hash.to_owned(),
        external_id: Some(challenge_id.to_owned()),
        funding_currency: Some(funding_currency.to_owned()),
    };
    let json_bytes = serde_json::to_vec(&receipt).expect("Receipt serializes");
    URL_SAFE_NO_PAD.encode(json_bytes)
}
