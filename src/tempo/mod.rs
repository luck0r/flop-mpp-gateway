use std::future::Future;
use std::pin::Pin;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use thiserror::Error;

use crate::mpp::{keccak256, verify_attribution_memo, VerifiedChallenge};

#[derive(Debug, Error)]
pub enum TempoError {
    #[error("invalid payment payload: {0}")]
    InvalidPayload(String),
    #[error("tempo RPC failure: {0}")]
    Rpc(String),
    #[error("transaction reverted on-chain")]
    Reverted,
    #[error("transaction receipt not finalized within timeout")]
    ReceiptTimeout,
    #[error("transfer blocked by token receive policy guard")]
    TransferBlocked,
    #[error("no matching TIP-20 TransferWithMemo log found: {0}")]
    VerificationFailed(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TxLog {
    pub address: String,
    pub topics: Vec<String>,
    pub data: String,
    #[serde(rename = "logIndex", default)]
    pub log_index: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TxReceipt {
    #[serde(rename = "transactionHash")]
    pub transaction_hash: String,
    pub status: String,
    #[serde(rename = "blockNumber", default)]
    pub block_number: Option<String>,
    #[serde(default)]
    pub logs: Vec<TxLog>,
}

#[derive(Debug, Clone)]
pub struct VerifiedPayment {
    pub tx_hash: String,
    pub log_index: u64,
    pub payer: String,
    pub amount_base_units: u128,
    pub currency: String,
}

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub trait TempoRpc: Send + Sync {
    fn chain_id(&self) -> BoxFuture<'_, Result<u64, TempoError>>;
    fn send_raw_transaction_sync(&self, raw_tx_hex: &str) -> BoxFuture<'_, Result<TxReceipt, TempoError>>;
    fn get_transaction_receipt(&self, tx_hash: &str) -> BoxFuture<'_, Result<Option<TxReceipt>, TempoError>>;
}

pub struct HttpTempoRpc {
    client: reqwest::Client,
    rpc_url: String,
    poll_timeout: Duration,
}

impl HttpTempoRpc {
    pub fn new(rpc_url: String, rpc_timeout: Duration, poll_timeout: Duration) -> Result<Self, TempoError> {
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(rpc_timeout)
            .build()
            .map_err(|e| TempoError::Rpc(e.to_string()))?;
        Ok(Self {
            client,
            rpc_url,
            poll_timeout,
        })
    }

    async fn call_json_rpc(&self, method: &str, params: Value) -> Result<Value, TempoError> {
        let body = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": method,
            "params": params,
        });
        let resp = self
            .client
            .post(&self.rpc_url)
            .json(&body)
            .send()
            .await
            .map_err(|e| TempoError::Rpc(format!("{method} transport error: {e}")))?;
        let status = resp.status();
        let val: Value = resp
            .json()
            .await
            .map_err(|e| TempoError::Rpc(format!("{method} invalid JSON (HTTP {status}): {e}")))?;
        if let Some(err) = val.get("error") {
            return Err(TempoError::Rpc(format!("{method} RPC error: {err}")));
        }
        val.get("result")
            .cloned()
            .ok_or_else(|| TempoError::Rpc(format!("{method} missing result")))
    }
}

impl TempoRpc for HttpTempoRpc {
    fn chain_id(&self) -> BoxFuture<'_, Result<u64, TempoError>> {
        Box::pin(async move {
            let res = self.call_json_rpc("eth_chainId", json!([])).await?;
            let hex_str = res
                .as_str()
                .ok_or_else(|| TempoError::Rpc("eth_chainId not a hex string".into()))?;
            parse_hex_u64(hex_str).ok_or_else(|| TempoError::Rpc("invalid eth_chainId hex".into()))
        })
    }

    fn send_raw_transaction_sync(&self, raw_tx_hex: &str) -> BoxFuture<'_, Result<TxReceipt, TempoError>> {
        let raw_tx_hex = raw_tx_hex.to_owned();
        Box::pin(async move {
            // Try Tempo's fast synchronous broadcast first; fall back to send + receipt poll.
            if let Ok(result) = self
                .call_json_rpc("eth_sendRawTransactionSync", json!([raw_tx_hex]))
                .await
            {
                if let Ok(receipt) = serde_json::from_value::<TxReceipt>(result) {
                    return Ok(receipt);
                }
            }
            let hash_val = self
                .call_json_rpc("eth_sendRawTransaction", json!([raw_tx_hex]))
                .await?;
            let tx_hash = hash_val
                .as_str()
                .ok_or_else(|| TempoError::Rpc("eth_sendRawTransaction did not return hash".into()))?
                .to_owned();

            let deadline = Instant::now() + self.poll_timeout;
            while Instant::now() < deadline {
                if let Some(receipt) = self.get_transaction_receipt(&tx_hash).await? {
                    return Ok(receipt);
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            Err(TempoError::ReceiptTimeout)
        })
    }

    fn get_transaction_receipt(&self, tx_hash: &str) -> BoxFuture<'_, Result<Option<TxReceipt>, TempoError>> {
        let tx_hash = tx_hash.to_owned();
        Box::pin(async move {
            let res = self
                .call_json_rpc("eth_getTransactionReceipt", json!([tx_hash]))
                .await?;
            if res.is_null() {
                return Ok(None);
            }
            let receipt: TxReceipt = serde_json::from_value(res)
                .map_err(|e| TempoError::Rpc(format!("invalid TxReceipt JSON: {e}")))?;
            Ok(Some(receipt))
        })
    }
}

pub fn transfer_with_memo_topic0() -> [u8; 32] {
    keccak256(b"TransferWithMemo(address,address,uint256,bytes32)")
}

pub fn transfer_blocked_topic0() -> [u8; 32] {
    keccak256(b"TransferBlocked(address,address,uint256,bytes32)")
}

pub fn parse_hex_32(raw: &str) -> Option<[u8; 32]> {
    let s = raw.trim().strip_prefix("0x").or_else(|| raw.trim().strip_prefix("0X"))?;
    if s.len() != 64 {
        return None;
    }
    let bytes = hex::decode(s).ok()?;
    let mut out = [0u8; 32];
    out.copy_from_slice(&bytes);
    Some(out)
}

pub fn parse_hex_address(raw: &str) -> Option<[u8; 20]> {
    let s = raw.trim().strip_prefix("0x").or_else(|| raw.trim().strip_prefix("0X"))?;
    if s.len() != 40 {
        return None;
    }
    let bytes = hex::decode(s).ok()?;
    let mut out = [0u8; 20];
    out.copy_from_slice(&bytes);
    Some(out)
}

pub fn parse_hex_u64(raw: &str) -> Option<u64> {
    let s = raw.trim().strip_prefix("0x").or_else(|| raw.trim().strip_prefix("0X"))?;
    u64::from_str_radix(s, 16).ok()
}

pub fn parse_u256_data_as_u128(data: &str) -> Option<u128> {
    let s = data.trim().strip_prefix("0x").or_else(|| data.trim().strip_prefix("0X"))?;
    if s.len() != 64 {
        return None;
    }
    let bytes = hex::decode(s).ok()?;
    // First 16 bytes must be zero for values fitting in u128.
    if bytes[..16].iter().any(|&b| b != 0) {
        return None;
    }
    let mut lo = [0u8; 16];
    lo.copy_from_slice(&bytes[16..]);
    Some(u128::from_be_bytes(lo))
}

pub fn extract_payload_mode<'a>(payload: &'a Value) -> Result<PaymentSubmission<'a>, TempoError> {
    let kind = payload
        .get("type")
        .and_then(Value::as_str)
        .ok_or_else(|| TempoError::InvalidPayload("missing payload.type".into()))?;
    match kind {
        "transaction" => {
            let raw = payload
                .get("signature")
                .or_else(|| payload.get("transaction"))
                .and_then(Value::as_str)
                .ok_or_else(|| TempoError::InvalidPayload("missing payload.signature for transaction mode".into()))?;
            if !raw.starts_with("0x") || raw.len() < 10 || raw.len() > 64 * 1024 {
                return Err(TempoError::InvalidPayload("malformed raw transaction hex".into()));
            }
            let bytes = hex::decode(&raw[2..])
                .map_err(|_| TempoError::InvalidPayload("invalid hex in raw transaction".into()))?;
            let precomputed_hash = format!("0x{}", hex::encode(keccak256(&bytes)));
            Ok(PaymentSubmission::PullRawTx {
                raw_tx_hex: raw,
                precomputed_hash,
            })
        }
        "hash" => {
            let hash = payload
                .get("hash")
                .and_then(Value::as_str)
                .ok_or_else(|| TempoError::InvalidPayload("missing payload.hash for hash mode".into()))?;
            if parse_hex_32(hash).is_none() {
                return Err(TempoError::InvalidPayload("invalid 32-byte tx hash".into()));
            }
            Ok(PaymentSubmission::PushHash { tx_hash: hash })
        }
        other => Err(TempoError::InvalidPayload(format!(
            "unsupported charge payload.type '{other}'"
        ))),
    }
}

#[derive(Debug, Clone)]
pub enum PaymentSubmission<'a> {
    PullRawTx {
        raw_tx_hex: &'a str,
        precomputed_hash: String,
    },
    PushHash {
        tx_hash: &'a str,
    },
}

/// Verifies a finalized Tempo transaction receipt against the signed MPP charge challenge.
/// Scans `receipt.logs` emitted specifically by `challenge.currency` (safe for batched `0x76`
/// DEX autoswap & MACH_SWAPPER transactions where `tx.to` is not the TIP-20 contract).
pub fn verify_receipt_logs(
    receipt: &TxReceipt,
    challenge: &VerifiedChallenge,
) -> Result<VerifiedPayment, TempoError> {
    if !receipt.status.eq_ignore_ascii_case("0x1") {
        return Err(TempoError::Reverted);
    }
    let expected_token = parse_hex_address(&challenge.currency)
        .ok_or_else(|| TempoError::VerificationFailed("invalid configured token address".into()))?;
    let expected_recipient = parse_hex_address(&challenge.recipient)
        .ok_or_else(|| TempoError::VerificationFailed("invalid configured recipient address".into()))?;

    let t_memo = transfer_with_memo_topic0();
    let t_blocked = transfer_blocked_topic0();

    for (idx, log) in receipt.logs.iter().enumerate() {
        let Some(log_addr) = parse_hex_address(&log.address) else {
            continue;
        };
        if log_addr != expected_token {
            continue;
        }
        let Some(topic0) = log.topics.first().and_then(|t| parse_hex_32(t)) else {
            continue;
        };
        if topic0 == t_blocked {
            return Err(TempoError::TransferBlocked);
        }
        if topic0 != t_memo || log.topics.len() < 4 {
            continue;
        }
        let Some(from_topic) = parse_hex_32(&log.topics[1]) else {
            continue;
        };
        let Some(to_topic) = parse_hex_32(&log.topics[2]) else {
            continue;
        };
        let Some(memo_topic) = parse_hex_32(&log.topics[3]) else {
            continue;
        };
        // Address topics have 12 leading zero bytes + 20-byte address.
        if to_topic[..12].iter().any(|&b| b != 0) || &to_topic[12..] != expected_recipient.as_slice() {
            continue;
        }
        if !verify_attribution_memo(&memo_topic, &challenge.id, &challenge.realm) {
            continue;
        }
        let Some(amount) = parse_u256_data_as_u128(&log.data) else {
            continue;
        };
        if amount < challenge.amount_base_units {
            return Err(TempoError::VerificationFailed(format!(
                "underpayment: got {amount}, required {}",
                challenge.amount_base_units
            )));
        }
        let log_index = log
            .log_index
            .as_deref()
            .and_then(parse_hex_u64)
            .unwrap_or(idx as u64);
        let payer = format!("0x{}", hex::encode(&from_topic[12..]));
        return Ok(VerifiedPayment {
            tx_hash: receipt.transaction_hash.to_ascii_lowercase(),
            log_index,
            payer,
            amount_base_units: amount,
            currency: challenge.currency.clone(),
        });
    }

    Err(TempoError::VerificationFailed(
        "no matching TransferWithMemo log for recipient, token, amount, and challenge memo".into(),
    ))
}

pub async fn settle_charge_via_rpc(
    rpc: &dyn TempoRpc,
    submission: PaymentSubmission<'_>,
    challenge: &VerifiedChallenge,
) -> Result<VerifiedPayment, TempoError> {
    let receipt = match submission {
        PaymentSubmission::PullRawTx { raw_tx_hex, .. } => {
            rpc.send_raw_transaction_sync(raw_tx_hex).await?
        }
        PaymentSubmission::PushHash { tx_hash } => rpc
            .get_transaction_receipt(tx_hash)
            .await?
            .ok_or(TempoError::ReceiptTimeout)?,
    };
    verify_receipt_logs(&receipt, challenge)
}
