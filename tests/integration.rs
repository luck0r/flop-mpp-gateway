use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use bytes::Bytes;
use serde_json::{json, Value};
use tower::ServiceExt;

use flop_mpp_gateway::config::{
    GatewayConfig, PricingConfig, ServerConfig, TempoConfig, UpstreamConfig, TEMPO_MACH_TOKEN,
    TEMPO_MODERATO_CHAIN_ID, TEMPO_MODERATO_PATH_USD,
};
use flop_mpp_gateway::http::{build_router, AppState};
use flop_mpp_gateway::ledger::PaymentLedger;
use flop_mpp_gateway::mpp::{
    attribution_memo, keccak256, verify_attribution_memo, ChallengeEcho, Credential, Receipt,
    PAYMENT_AUTHORIZATION_HEADER, PAYMENT_RECEIPT_HEADER,
};
use flop_mpp_gateway::tempo::{
    transfer_blocked_topic0, transfer_with_memo_topic0, BoxFuture, TempoError, TempoRpc, TxLog,
    TxReceipt,
};
use flop_mpp_gateway::upstream::{FlopUpstream, ModelInfo, UpstreamError, UpstreamReply};

const RECIPIENT: &str = "0x1111111111111111111111111111111111111111";
const PAYER: &str = "0x2222222222222222222222222222222222222222";
const REALM: &str = "flop-mpp.test";
const SECRET: &str = "0123456789abcdef0123456789abcdef";

fn test_config() -> GatewayConfig {
    GatewayConfig {
        server: ServerConfig {
            bind: "127.0.0.1:0".parse().unwrap(),
            realm: REALM.to_owned(),
            hmac_secret: SECRET.to_owned(),
            sqlite_path: PathBuf::from(":memory:"),
            max_body_bytes: 2 * 1024 * 1024,
            challenge_ttl_secs: 120,
            retry_credit_ttl_secs: 300,
            max_retry_credits: 2,
        },
        tempo: TempoConfig {
            chain_id: TEMPO_MODERATO_CHAIN_ID,
            rpc_url: "https://rpc.moderato.tempo.xyz".to_owned(),
            recipient: RECIPIENT.to_owned(),
            primary_token: TEMPO_MODERATO_PATH_USD.to_owned(),
            primary_token_symbol: "PATH_USD".to_owned(),
            advertise_mach: true,
            mach_token: TEMPO_MACH_TOKEN.to_owned(),
            rpc_timeout_secs: 5,
            receipt_poll_timeout_secs: 5,
        },
        pricing: PricingConfig {
            default_input_micro_usd_per_1m: 500_000,
            default_output_micro_usd_per_1m: 1_500_000,
            spread_bps: 500,
            min_charge_base_units: 1_000,
            default_max_output_tokens: 1024,
            hard_max_output_tokens: 4096,
            models: HashMap::new(),
        },
        upstream: UpstreamConfig {
            base_url: "http://127.0.0.1:3201".to_owned(),
            api_key: None,
            connect_timeout_secs: 2,
            request_timeout_secs: 10,
            health_cache_secs: 1,
            internal_retries: 0,
        },
    }
}

struct MockTempoRpc {
    chain_id: u64,
    receipts: Mutex<HashMap<String, TxReceipt>>,
}

impl MockTempoRpc {
    fn new(chain_id: u64) -> Self {
        Self {
            chain_id,
            receipts: Mutex::new(HashMap::new()),
        }
    }

    fn insert(&self, hash: &str, receipt: TxReceipt) {
        self.receipts
            .lock()
            .unwrap()
            .insert(hash.to_ascii_lowercase(), receipt);
    }
}

impl TempoRpc for MockTempoRpc {
    fn chain_id(&self) -> BoxFuture<'_, Result<u64, TempoError>> {
        let cid = self.chain_id;
        Box::pin(async move { Ok(cid) })
    }

    fn send_raw_transaction_sync(&self, raw_tx_hex: &str) -> BoxFuture<'_, Result<TxReceipt, TempoError>> {
        let bytes = hex::decode(raw_tx_hex.trim_start_matches("0x")).unwrap();
        let hash = format!("0x{}", hex::encode(keccak256(&bytes)));
        let receipt = self.receipts.lock().unwrap().get(&hash).cloned();
        Box::pin(async move { receipt.ok_or(TempoError::ReceiptTimeout) })
    }

    fn get_transaction_receipt(&self, tx_hash: &str) -> BoxFuture<'_, Result<Option<TxReceipt>, TempoError>> {
        let receipt = self
            .receipts
            .lock()
            .unwrap()
            .get(&tx_hash.to_ascii_lowercase())
            .cloned();
        Box::pin(async move { Ok(receipt) })
    }
}

struct MockFlopUpstream {
    healthy: AtomicBool,
    fail_next: AtomicBool,
    calls: AtomicUsize,
    last_body: Mutex<Option<Value>>,
}

impl MockFlopUpstream {
    fn new() -> Self {
        Self {
            healthy: AtomicBool::new(true),
            fail_next: AtomicBool::new(false),
            calls: AtomicUsize::new(0),
            last_body: Mutex::new(None),
        }
    }
}

impl FlopUpstream for MockFlopUpstream {
    fn health_check(&self) -> BoxFuture<'_, Result<(), UpstreamError>> {
        let ok = self.healthy.load(Ordering::SeqCst);
        Box::pin(async move {
            if ok {
                Ok(())
            } else {
                Err(UpstreamError::Unavailable("mock down".into()))
            }
        })
    }

    fn list_models(&self) -> BoxFuture<'_, Result<Vec<ModelInfo>, UpstreamError>> {
        Box::pin(async move {
            Ok(vec![ModelInfo {
                id: "qwen/qwen3-14b".to_owned(),
                object: "model".to_owned(),
                owned_by: Some("flop".to_owned()),
            }])
        })
    }

    fn chat_completions(
        &self,
        body: Value,
        stream: bool,
        _idempotency_key: &str,
    ) -> BoxFuture<'_, Result<UpstreamReply, UpstreamError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        *self.last_body.lock().unwrap() = Some(body.clone());
        let should_fail = self.fail_next.swap(false, Ordering::SeqCst);
        Box::pin(async move {
            if should_fail {
                return Err(UpstreamError::HttpStatus {
                    status: 503,
                    retryable: true,
                });
            }
            if stream {
                let chunks = vec![
                    Ok(Bytes::from(
                        "data: {\"id\":\"chatcmpl_1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Hello \"}}]}\n\n",
                    )),
                    Ok(Bytes::from(
                        "data: {\"id\":\"chatcmpl_1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"FLOP\",\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"type\":\"function\",\"function\":{\"name\":\"read_file\",\"arguments\":\"{\\\"path\\\":\\\"a.rs\\\"}\"}}]},\"finish_reason\":\"tool_calls\"}],\"usage\":{\"prompt_tokens\":12,\"completion_tokens\":8,\"total_tokens\":20}}\n\n",
                    )),
                    Ok(Bytes::from("data: [DONE]\n\n")),
                ];
                let s = futures::stream::iter(chunks);
                Ok(UpstreamReply::Sse(Box::pin(s)))
            } else {
                Ok(UpstreamReply::Json(json!({
                    "id": "chatcmpl_1",
                    "object": "chat.completion",
                    "model": body["model"].as_str().unwrap_or("qwen/qwen3-14b"),
                    "choices": [{
                        "index": 0,
                        "message": {
                            "role": "assistant",
                            "content": "pong from flop"
                        },
                        "finish_reason": "stop"
                    }],
                    "usage": {
                        "prompt_tokens": 10,
                        "completion_tokens": 4,
                        "total_tokens": 14
                    }
                })))
            }
        })
    }
}

fn pad_address_topic(addr: &str) -> String {
    format!("0x000000000000000000000000{}", addr.trim_start_matches("0x"))
}

fn encode_u256(amount: u128) -> String {
    format!("0x{:064x}", amount)
}

fn make_transfer_log(
    token: &str,
    from: &str,
    to: &str,
    amount: u128,
    memo: [u8; 32],
    log_index: u64,
) -> TxLog {
    TxLog {
        address: token.to_owned(),
        topics: vec![
            format!("0x{}", hex::encode(transfer_with_memo_topic0())),
            pad_address_topic(from),
            pad_address_topic(to),
            format!("0x{}", hex::encode(memo)),
        ],
        data: encode_u256(amount),
        log_index: Some(format!("0x{:x}", log_index)),
    }
}

fn parse_first_challenge(www_auth: &str) -> ChallengeEcho {
    let first = www_auth
        .split(", Payment ")
        .next()
        .unwrap()
        .trim_start_matches("Payment ");
    let mut map = HashMap::new();
    for part in first.split(", ") {
        if let Some((k, v)) = part.split_once('=') {
            map.insert(k.trim(), v.trim().trim_matches('"'));
        }
    }
    ChallengeEcho {
        id: map["id"].to_owned(),
        realm: map["realm"].to_owned(),
        method: map["method"].to_owned(),
        intent: map["intent"].to_owned(),
        request: map["request"].to_owned(),
        expires: map.get("expires").map(|s| (*s).to_owned()),
        description: None,
        digest: map.get("digest").map(|s| (*s).to_owned()),
        opaque: None,
    }
}

fn encode_credential(challenge: ChallengeEcho, payload: Value) -> String {
    let cred = Credential {
        challenge,
        source: Some(PAYER.to_owned()),
        payload,
    };
    format!(
        "Payment {}",
        URL_SAFE_NO_PAD.encode(serde_json::to_vec(&cred).unwrap())
    )
}

fn challenge_amount(echo: &ChallengeEcho) -> u128 {
    let raw = URL_SAFE_NO_PAD.decode(&echo.request).unwrap();
    let v: Value = serde_json::from_slice(&raw).unwrap();
    v["amount"].as_str().unwrap().parse().unwrap()
}

#[test]
fn attribution_memo_matches_nanocode_mpp_with_and_without_client_id() {
    let m_anon = attribution_memo("chal_123", REALM, None);
    let m_nc = attribution_memo("chal_123", REALM, Some("nc"));
    assert_eq!(&m_anon[..4], &keccak256(b"mpp")[..4]);
    assert_eq!(m_anon[4], 0x01);
    assert_eq!(&m_anon[15..25], &[0u8; 10]);
    assert_ne!(&m_nc[15..25], &[0u8; 10]);
    assert!(verify_attribution_memo(&m_anon, "chal_123", REALM));
    assert!(verify_attribution_memo(&m_nc, "chal_123", REALM));
    assert!(!verify_attribution_memo(&m_nc, "chal_999", REALM));
    assert!(!verify_attribution_memo(&m_nc, "chal_123", "other.realm"));
}

#[tokio::test]
async fn e2e_responses_streaming_pull_and_nanocode_wire_compat() {
    let rpc = Arc::new(MockTempoRpc::new(TEMPO_MODERATO_CHAIN_ID));
    let upstream = Arc::new(MockFlopUpstream::new());
    let state = Arc::new(AppState {
        config: test_config(),
        ledger: PaymentLedger::open_in_memory().unwrap(),
        tempo_rpc: rpc.clone(),
        upstream: upstream.clone(),
    });
    let app = build_router(state);

    // 1. Preconnect probe (`{"model":"qwen/qwen3-14b"}`) must return 402 (not 400).
    let probe = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mpp/v1/responses")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"model":"qwen/qwen3-14b"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(probe.status(), StatusCode::PAYMENT_REQUIRED);
    let www = probe.headers()[header::WWW_AUTHENTICATE].to_str().unwrap();
    assert!(!www.contains("Payment-Authorization"), "must not advertise unsafe header");
    assert!(www.contains(TEMPO_MODERATO_PATH_USD) || www.contains("Payment id="));

    // 2. Unsupported `store: true` rejected 400 BEFORE 402.
    let bad = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mpp/v1/responses")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"model":"qwen/qwen3-14b","input":"hi","store":true}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad.status(), StatusCode::BAD_REQUEST);

    // 3. Real streaming Responses request with `developer` role and oversized `max_output_tokens`.
    let req_body = json!({
        "model": "tempo/flop/qwen/qwen3-14b",
        "instructions": "Be concise.",
        "input": [
            { "role": "developer", "content": "Follow rules." },
            { "role": "user", "content": "Say hello and call read_file" }
        ],
        "max_output_tokens": 999999,
        "stream": true
    })
    .to_string();

    let resp_402 = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mpp/v1/responses")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(req_body.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_402.status(), StatusCode::PAYMENT_REQUIRED);
    let www_auth = resp_402.headers()[header::WWW_AUTHENTICATE]
        .to_str()
        .unwrap()
        .to_owned();
    let echo = parse_first_challenge(&www_auth);
    let quoted = challenge_amount(&echo);

    // Simulate Tempo batched 0x76 DEX autoswap tx where TransferWithMemo is log #2!
    let raw_tx_bytes = b"mock-tempo-0x76-raw-tx-payload-01";
    let raw_tx_hex = format!("0x{}", hex::encode(raw_tx_bytes));
    let tx_hash = format!("0x{}", hex::encode(keccak256(raw_tx_bytes)));
    let memo = attribution_memo(&echo.id, REALM, Some("nc"));
    rpc.insert(
        &tx_hash,
        TxReceipt {
            transaction_hash: tx_hash.clone(),
            status: "0x1".to_owned(),
            block_number: Some("0x64".to_owned()),
            logs: vec![
                TxLog {
                    address: "0xdec0000000000000000000000000000000000000".to_owned(),
                    topics: vec!["0xdeadbeef".to_owned()],
                    data: "0x".to_owned(),
                    log_index: Some("0x0".to_owned()),
                },
                make_transfer_log(TEMPO_MODERATO_PATH_USD, PAYER, RECIPIENT, quoted, memo, 2),
            ],
        },
    );

    let auth_val = encode_credential(
        echo,
        json!({ "type": "transaction", "signature": raw_tx_hex }),
    );
    let resp_ok = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mpp/v1/responses")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::AUTHORIZATION, auth_val)
                .body(Body::from(req_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_ok.status(), StatusCode::OK);
    let receipt_hdr = resp_ok.headers()[PAYMENT_RECEIPT_HEADER].to_str().unwrap();
    let receipt: Receipt =
        serde_json::from_slice(&URL_SAFE_NO_PAD.decode(receipt_hdr).unwrap()).unwrap();
    assert_eq!(receipt.status, "success");
    assert_eq!(receipt.reference, tx_hash);

    let body_bytes = axum::body::to_bytes(resp_ok.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let sse = String::from_utf8_lossy(&body_bytes);
    assert!(sse.contains("event: response.created"));
    assert!(sse.contains("event: response.output_text.delta"));
    assert!(sse.contains("event: response.function_call_arguments.delta"));
    assert!(sse.contains("event: response.completed"));
    assert!(sse.contains("data: [DONE]"));

    // Verify upstream received clamped max_tokens (4096, not 999999) and `developer` normalized to `system`.
    let sent = upstream.last_body.lock().unwrap().clone().unwrap();
    assert_eq!(sent["max_tokens"], 4096);
    assert_eq!(sent["model"], "qwen/qwen3-14b");
    let msgs = sent["messages"].as_array().unwrap();
    assert!(msgs.iter().all(|m| m["role"] != "developer"));
}

#[tokio::test]
async fn adversarial_verification_and_concurrent_replay_protection() {
    let rpc = Arc::new(MockTempoRpc::new(TEMPO_MODERATO_CHAIN_ID));
    let upstream = Arc::new(MockFlopUpstream::new());
    let state = Arc::new(AppState {
        config: test_config(),
        ledger: PaymentLedger::open_in_memory().unwrap(),
        tempo_rpc: rpc.clone(),
        upstream: upstream.clone(),
    });
    let app = build_router(state);

    let req_body = r#"{"model":"qwen/qwen3-14b","messages":[{"role":"user","content":"hi"}]}"#;
    let resp_402 = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(req_body))
                .unwrap(),
        )
        .await
        .unwrap();
    let echo = parse_first_challenge(resp_402.headers()[header::WWW_AUTHENTICATE].to_str().unwrap());
    let quoted = challenge_amount(&echo);
    let memo = attribution_memo(&echo.id, REALM, None);

    // A. Underpayment by 1 base unit rejected
    let h_under = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    rpc.insert(
        h_under,
        TxReceipt {
            transaction_hash: h_under.to_owned(),
            status: "0x1".to_owned(),
            block_number: Some("0x10".to_owned()),
            logs: vec![make_transfer_log(
                TEMPO_MODERATO_PATH_USD,
                PAYER,
                RECIPIENT,
                quoted - 1,
                memo,
                0,
            )],
        },
    );
    let r = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .header(
                    header::AUTHORIZATION,
                    encode_credential(echo.clone(), json!({ "type": "hash", "hash": h_under })),
                )
                .body(Body::from(req_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::PAYMENT_REQUIRED);

    // B. TransferBlocked rejected
    let h_blocked = "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    rpc.insert(
        h_blocked,
        TxReceipt {
            transaction_hash: h_blocked.to_owned(),
            status: "0x1".to_owned(),
            block_number: Some("0x10".to_owned()),
            logs: vec![TxLog {
                address: TEMPO_MODERATO_PATH_USD.to_owned(),
                topics: vec![
                    format!("0x{}", hex::encode(transfer_blocked_topic0())),
                    pad_address_topic(PAYER),
                    pad_address_topic(RECIPIENT),
                    format!("0x{}", hex::encode(memo)),
                ],
                data: encode_u256(quoted),
                log_index: Some("0x0".to_owned()),
            }],
        },
    );
    let r = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .header(
                    header::AUTHORIZATION,
                    encode_credential(echo.clone(), json!({ "type": "hash", "hash": h_blocked })),
                )
                .body(Body::from(req_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::PAYMENT_REQUIRED);

    // C. Mutated request body (bait-and-switch digest mismatch) rejected
    let h_good = "0xcccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
    rpc.insert(
        h_good,
        TxReceipt {
            transaction_hash: h_good.to_owned(),
            status: "0x1".to_owned(),
            block_number: Some("0x10".to_owned()),
            logs: vec![make_transfer_log(
                TEMPO_MODERATO_PATH_USD,
                PAYER,
                RECIPIENT,
                quoted,
                memo,
                0,
            )],
        },
    );
    let r = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .header(
                    PAYMENT_AUTHORIZATION_HEADER,
                    encode_credential(echo.clone(), json!({ "type": "hash", "hash": h_good })),
                )
                .body(Body::from(
                    r#"{"model":"qwen/qwen3-14b","messages":[{"role":"user","content":"MUTATED HUGE PROMPT"}]}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    assert_eq!(upstream.calls.load(Ordering::SeqCst), 0);

    // D. 16-way concurrent replay race -> strictly 1 succeeds, 15 fail!
    let cred = encode_credential(echo, json!({ "type": "hash", "hash": h_good }));
    let mut handles = Vec::new();
    for _ in 0..16 {
        let app_c = app.clone();
        let cred_c = cred.clone();
        handles.push(tokio::spawn(async move {
            let resp = app_c
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/v1/chat/completions")
                        .header(header::CONTENT_TYPE, "application/json")
                        .header(header::AUTHORIZATION, cred_c)
                        .body(Body::from(req_body))
                        .unwrap(),
                )
                .await
                .unwrap();
            resp.status()
        }));
    }
    let mut ok_count = 0;
    for h in handles {
        if h.await.unwrap() == StatusCode::OK {
            ok_count += 1;
        }
    }
    assert_eq!(ok_count, 1, "strictly one concurrent replay must win");
    assert_eq!(upstream.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn upstream_503_issues_retry_credit_without_double_charge() {
    let rpc = Arc::new(MockTempoRpc::new(TEMPO_MODERATO_CHAIN_ID));
    let upstream = Arc::new(MockFlopUpstream::new());
    let state = Arc::new(AppState {
        config: test_config(),
        ledger: PaymentLedger::open_in_memory().unwrap(),
        tempo_rpc: rpc.clone(),
        upstream: upstream.clone(),
    });
    let app = build_router(state);

    let req_body = r#"{"model":"qwen/qwen3-14b","messages":[{"role":"user","content":"ping"}]}"#;
    let r402 = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/messages")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(req_body))
                .unwrap(),
        )
        .await
        .unwrap();
    let echo = parse_first_challenge(r402.headers()[header::WWW_AUTHENTICATE].to_str().unwrap());
    let quoted = challenge_amount(&echo);
    let tx_hash = "0xdddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";
    rpc.insert(
        tx_hash,
        TxReceipt {
            transaction_hash: tx_hash.to_owned(),
            status: "0x1".to_owned(),
            block_number: Some("0x20".to_owned()),
            logs: vec![make_transfer_log(
                TEMPO_MODERATO_PATH_USD,
                PAYER,
                RECIPIENT,
                quoted,
                attribution_memo(&echo.id, REALM, None),
                0,
            )],
        },
    );
    let cred = encode_credential(echo, json!({ "type": "hash", "hash": tx_hash }));

    // Force first upstream call to fail 503 after payment is verified.
    upstream.fail_next.store(true, Ordering::SeqCst);
    let first = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/messages")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::AUTHORIZATION, cred.clone())
                .body(Body::from(req_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(first.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(first.headers().contains_key(PAYMENT_RECEIPT_HEADER));
    assert!(first.headers().contains_key("x-payment-retry-credit"));

    // Identical retry succeeds for free (0 extra Tempo payment).
    let retry = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/messages")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::AUTHORIZATION, cred.clone())
                .body(Body::from(req_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(retry.status(), StatusCode::OK);
    let msg_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(retry.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(msg_json["type"], "message");
    assert_eq!(msg_json["content"][0]["text"], "pong from flop");

    // Subsequent reuse after 200 is permanently rejected.
    let replay = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/messages")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::AUTHORIZATION, cred)
                .body(Body::from(req_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(replay.status(), StatusCode::PAYMENT_REQUIRED);
}

#[tokio::test]
async fn pre_402_health_gate_blocks_charging_when_flop_is_down() {
    let rpc = Arc::new(MockTempoRpc::new(TEMPO_MODERATO_CHAIN_ID));
    let upstream = Arc::new(MockFlopUpstream::new());
    upstream.healthy.store(false, Ordering::SeqCst);
    let state = Arc::new(AppState {
        config: test_config(),
        ledger: PaymentLedger::open_in_memory().unwrap(),
        tempo_rpc: rpc,
        upstream,
    });
    let app = build_router(state);

    let r = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"model":"qwen/qwen3-14b","messages":[{"role":"user","content":"hi"}]}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn roborev_regressions_pricing_pre402_validation_and_recovery() {
    let mut cfg = test_config();
    cfg.pricing.models.insert(
        "premium/model".to_owned(),
        flop_mpp_gateway::config::ModelTariff {
            input_micro_usd_per_1m: 10_000_000,
            output_micro_usd_per_1m: 20_000_000,
            max_output_tokens: Some(256),
        },
    );
    let rpc = Arc::new(MockTempoRpc::new(TEMPO_MODERATO_CHAIN_ID));
    let upstream = Arc::new(MockFlopUpstream::new());
    let ledger = PaymentLedger::open_in_memory().unwrap();
    let state = Arc::new(AppState {
        config: cfg,
        ledger,
        tempo_rpc: rpc.clone(),
        upstream: upstream.clone(),
    });
    let app = build_router(state.clone());

    // 1. Prefixed alias `tempo/flop/premium/model` must quote at the canonical premium tariff, not default!
    let r_alias = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/responses")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"model":"tempo/flop/premium/model","input":"hello","max_output_tokens":1000}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r_alias.status(), StatusCode::PAYMENT_REQUIRED);
    let r_canon = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/responses")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"model":"premium/model","input":"hello","max_output_tokens":1000}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let amt_alias = challenge_amount(&parse_first_challenge(
        r_alias.headers()[header::WWW_AUTHENTICATE].to_str().unwrap(),
    ));
    let amt_canon = challenge_amount(&parse_first_challenge(
        r_canon.headers()[header::WWW_AUTHENTICATE].to_str().unwrap(),
    ));
    // Both must use the canonical premium tariff (~6300 micro-USD, vs 1000 default min_charge).
    // The prefixed body is 11 bytes longer so its conservative byte-based input estimate is >= canonical.
    assert!(amt_alias >= 6000, "must use premium tariff, got {amt_alias}");
    assert!(amt_canon >= 6000, "canonical must use premium tariff, got {amt_canon}");
    assert!(amt_alias >= amt_canon && amt_alias - amt_canon <= 100);

    // 2. `input: null` and non-text image blocks must fail 400 BEFORE 402!
    for bad_body in [
        r#"{"model":"qwen/qwen3-14b","input":null}"#,
        r#"{"model":"qwen/qwen3-14b","input":[{"type":"message","role":"user","content":[{"type":"input_image","image_url":"https://x/y.png"}]}]}"#,
        r#"{"model":"qwen/qwen3-14b","input":"hi","tool_choice":{"type":"unknown"}}"#,
    ] {
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/responses")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(bad_body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "expected 400 for {bad_body}");
    }

    // 3. Messages request translates tool_choice + stop_sequences + temperature and rejects image blocks pre-402!
    let bad_msg = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/messages")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"model":"qwen/qwen3-14b","messages":[{"role":"user","content":[{"type":"image","source":{}}]}]}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_msg.status(), StatusCode::BAD_REQUEST);

    let translated_msg = flop_mpp_gateway::translate::messages_to_chat_request(
        &json!({
            "model": "qwen/qwen3-14b",
            "temperature": 0.2,
            "top_p": 0.9,
            "stop_sequences": ["END"],
            "tool_choice": { "type": "tool", "name": "read_file" },
            "messages": [{ "role": "user", "content": "hi" }]
        }),
        "qwen/qwen3-14b",
        512,
    )
    .unwrap();
    assert_eq!(translated_msg["temperature"], 0.2);
    assert_eq!(translated_msg["top_p"], 0.9);
    assert_eq!(translated_msg["stop"], json!(["END"]));
    assert_eq!(
        translated_msg["tool_choice"],
        json!({ "type": "function", "function": { "name": "read_file" } })
    );

    let translated_resp = flop_mpp_gateway::translate::responses_to_chat_request(
        &json!({
            "model": "qwen/qwen3-14b",
            "input": "hi",
            "tool_choice": { "type": "function", "name": "bash" }
        }),
        "qwen/qwen3-14b",
        512,
    )
    .unwrap();
    assert_eq!(
        translated_resp["tool_choice"],
        json!({ "type": "function", "function": { "name": "bash" } })
    );

    // 4. Startup crash recovery rescues pre-dispatch claims to CREDIT_AVAILABLE and marks
    // post-dispatch claims as DELIVERY_UNKNOWN (never blindly re-dispatched!).
    let claim_pre = flop_mpp_gateway::ledger::PaymentClaim {
        chain_id: TEMPO_MODERATO_CHAIN_ID,
        tx_hash: "0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee".to_owned(),
        log_index: 0,
        challenge_id: "abandoned.pre".to_owned(),
        request_digest: "sha-256=:abc:".to_owned(),
        currency: TEMPO_MODERATO_PATH_USD.to_owned(),
        amount_base_units: 1000,
        payer: Some(PAYER.to_owned()),
        now_unix: 1000,
    };
    let tok_pre = state.ledger.claim_fresh_payment(&claim_pre).unwrap();
    assert_eq!(tok_pre, 1);

    let claim_post = flop_mpp_gateway::ledger::PaymentClaim {
        chain_id: TEMPO_MODERATO_CHAIN_ID,
        tx_hash: "0xffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff".to_owned(),
        log_index: 0,
        challenge_id: "abandoned.post".to_owned(),
        request_digest: "sha-256=:def:".to_owned(),
        currency: TEMPO_MODERATO_PATH_USD.to_owned(),
        amount_base_units: 1000,
        payer: Some(PAYER.to_owned()),
        now_unix: 1000,
    };
    let tok_post = state.ledger.claim_fresh_payment(&claim_post).unwrap();
    assert!(state.ledger.mark_dispatched("abandoned.post", tok_post, 1005).unwrap());

    let report = state.ledger.recover_abandoned_executing(1, 300, 1010).unwrap();
    assert_eq!(report.pre_dispatch_credited, 1);
    assert_eq!(report.ambiguous_marked_unknown, 1);

    // Pre-dispatch claim is redeemable with incremented fenced token (2); stale token (1) cannot update it!
    let (_, _, tok2) = state
        .ledger
        .try_redeem_retry_credit("abandoned.pre", "sha-256=:abc:", 1020)
        .unwrap()
        .unwrap();
    assert_eq!(tok2, 2);
    assert!(!state.ledger.mark_succeeded("abandoned.pre", 1, 1021).unwrap());
    // When final retry fails, CreditOutcome::Exhausted is returned (no fake retry credit advertised!).
    let outcome = state
        .ledger
        .mark_credit_available("abandoned.pre", tok2, 1, 1320, 1025)
        .unwrap();
    assert_eq!(outcome, flop_mpp_gateway::ledger::CreditOutcome::Exhausted);

    // Post-dispatch abandoned claim returns DeliveryUnknown (never blindly re-executed).
    let post_err = state
        .ledger
        .try_redeem_retry_credit("abandoned.post", "sha-256=:def:", 1020)
        .unwrap_err();
    assert!(matches!(
        post_err,
        flop_mpp_gateway::ledger::LedgerError::DeliveryUnknown
    ));

    // 5. Malformed Chat Completions messages (`[null]`, `[]`, non-string `text`) rejected 400 BEFORE 402!
    for bad_chat in [
        r#"{"model":"qwen/qwen3-14b","messages":[null]}"#,
        r#"{"model":"qwen/qwen3-14b","messages":[]}"#,
        r#"{"model":"qwen/qwen3-14b","messages":[{"role":"user"}]}"#,
        r#"{"model":"qwen/qwen3-14b","messages":[{"role":"user","content":[{"type":"text","text":123}]}]}"#,
        r#"{"model":"qwen/qwen3-14b","messages":[{"role":"user","content":[{"type":"text"}]}]}"#,
    ] {
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/chat/completions")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(bad_chat))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "expected 400 for {bad_chat}");
    }
}

#[tokio::test]
async fn legacy_sqlite_migration_and_split_done_sse_delimiter() {
    // 1. Legacy SQLite schema without `execution_token` and with a legacy `EXECUTING` row.
    let db_path = std::env::temp_dir().join(format!(
        "flop_mpp_legacy_migration_{}.db",
        uuid::Uuid::new_v4().simple()
    ));
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "CREATE TABLE payments (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                chain_id INTEGER NOT NULL,
                tx_hash TEXT NOT NULL,
                log_index INTEGER NOT NULL,
                challenge_id TEXT NOT NULL UNIQUE,
                request_digest TEXT NOT NULL,
                currency TEXT NOT NULL,
                amount_base_units TEXT NOT NULL,
                payer TEXT,
                status TEXT NOT NULL,
                retries_remaining INTEGER NOT NULL DEFAULT 0,
                retry_expires_at INTEGER,
                channel_id TEXT,
                cumulative_amount TEXT,
                created_at INTEGER NOT NULL,
                updated_at INTEGER NOT NULL,
                UNIQUE(chain_id, tx_hash, log_index)
            );
            INSERT INTO payments (
                chain_id, tx_hash, log_index, challenge_id, request_digest,
                currency, amount_base_units, payer, status, retries_remaining,
                retry_expires_at, created_at, updated_at
            ) VALUES (42431, '0x1111', 0, 'legacy.1', 'sha-256=:xyz:', '0x20c0', '1000', NULL, 'EXECUTING', 0, NULL, 100, 100);",
        )
        .unwrap();
    }
    let migrated = PaymentLedger::open(&db_path).unwrap();
    let err = migrated
        .try_redeem_retry_credit("legacy.1", "sha-256=:xyz:", 200)
        .unwrap_err();
    assert!(matches!(
        err,
        flop_mpp_gateway::ledger::LedgerError::DeliveryUnknown
    ));
    let _ = std::fs::remove_file(&db_path);
    let _ = std::fs::remove_file(format!("{}-wal", db_path.display()));
    let _ = std::fs::remove_file(format!("{}-shm", db_path.display()));

    // 2. Chat streaming forwards the complete `data: [DONE]\n\n` event even when split across chunks!
    struct SplitDoneUpstream;
    impl FlopUpstream for SplitDoneUpstream {
        fn health_check(&self) -> BoxFuture<'_, Result<(), UpstreamError>> {
            Box::pin(async { Ok(()) })
        }
        fn list_models(&self) -> BoxFuture<'_, Result<Vec<ModelInfo>, UpstreamError>> {
            Box::pin(async { Ok(vec![]) })
        }
        fn chat_completions(
            &self,
            _body: Value,
            _stream: bool,
            _idempotency_key: &str,
        ) -> BoxFuture<'_, Result<UpstreamReply, UpstreamError>> {
            Box::pin(async {
                let chunks = vec![
                    Ok(Bytes::from(
                        "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\n",
                    )),
                    Ok(Bytes::from("data: [DONE]\n")),
                    Ok(Bytes::from("\n")),
                ];
                Ok(UpstreamReply::Sse(Box::pin(futures::stream::iter(chunks))))
            })
        }
    }

    let rpc = Arc::new(MockTempoRpc::new(TEMPO_MODERATO_CHAIN_ID));
    let state = Arc::new(AppState {
        config: test_config(),
        ledger: PaymentLedger::open_in_memory().unwrap(),
        tempo_rpc: rpc.clone(),
        upstream: Arc::new(SplitDoneUpstream),
    });
    let app = build_router(state);
    let req_body = r#"{"model":"qwen/qwen3-14b","messages":[{"role":"user","content":"hi"}],"stream":true}"#;
    let r402 = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(req_body))
                .unwrap(),
        )
        .await
        .unwrap();
    let echo = parse_first_challenge(r402.headers()[header::WWW_AUTHENTICATE].to_str().unwrap());
    let quoted = challenge_amount(&echo);
    let tx_hash = "0x9999999999999999999999999999999999999999999999999999999999999999";
    rpc.insert(
        tx_hash,
        TxReceipt {
            transaction_hash: tx_hash.to_owned(),
            status: "0x1".to_owned(),
            block_number: Some("0x30".to_owned()),
            logs: vec![make_transfer_log(
                TEMPO_MODERATO_PATH_USD,
                PAYER,
                RECIPIENT,
                quoted,
                attribution_memo(&echo.id, REALM, None),
                0,
            )],
        },
    );
    let ok = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .header(
                    header::AUTHORIZATION,
                    encode_credential(echo, json!({ "type": "hash", "hash": tx_hash })),
                )
                .body(Body::from(req_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok.status(), StatusCode::OK);
    let raw = axum::body::to_bytes(ok.into_body(), 1024 * 1024).await.unwrap();
    let text = String::from_utf8_lossy(&raw);
    assert!(
        text.ends_with("data: [DONE]\n\n"),
        "expected full [DONE] SSE delimiter, got: {text:?}"
    );

    // 3. Unterminated `data: [DONE]\n` (without blank-line delimiter and without finish_reason)
    // must surface an error on the downstream body stream rather than closing cleanly.
    struct UnterminatedDoneUpstream;
    impl FlopUpstream for UnterminatedDoneUpstream {
        fn health_check(&self) -> BoxFuture<'_, Result<(), UpstreamError>> {
            Box::pin(async { Ok(()) })
        }
        fn list_models(&self) -> BoxFuture<'_, Result<Vec<ModelInfo>, UpstreamError>> {
            Box::pin(async { Ok(vec![]) })
        }
        fn chat_completions(
            &self,
            _body: Value,
            _stream: bool,
            _idempotency_key: &str,
        ) -> BoxFuture<'_, Result<UpstreamReply, UpstreamError>> {
            Box::pin(async {
                let chunks = vec![
                    Ok(Bytes::from(
                        "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"half\"}}]}\n\n",
                    )),
                    Ok(Bytes::from("data: [DONE]\n")),
                ];
                Ok(UpstreamReply::Sse(Box::pin(futures::stream::iter(chunks))))
            })
        }
    }

    let rpc2 = Arc::new(MockTempoRpc::new(TEMPO_MODERATO_CHAIN_ID));
    let state2 = Arc::new(AppState {
        config: test_config(),
        ledger: PaymentLedger::open_in_memory().unwrap(),
        tempo_rpc: rpc2.clone(),
        upstream: Arc::new(UnterminatedDoneUpstream),
    });
    let app2 = build_router(state2);
    let r402_2 = app2
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(req_body))
                .unwrap(),
        )
        .await
        .unwrap();
    let echo2 = parse_first_challenge(r402_2.headers()[header::WWW_AUTHENTICATE].to_str().unwrap());
    let quoted2 = challenge_amount(&echo2);
    let tx_hash2 = "0x8888888888888888888888888888888888888888888888888888888888888888";
    rpc2.insert(
        tx_hash2,
        TxReceipt {
            transaction_hash: tx_hash2.to_owned(),
            status: "0x1".to_owned(),
            block_number: Some("0x31".to_owned()),
            logs: vec![make_transfer_log(
                TEMPO_MODERATO_PATH_USD,
                PAYER,
                RECIPIENT,
                quoted2,
                attribution_memo(&echo2.id, REALM, None),
                0,
            )],
        },
    );
    let resp2 = app2
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .header(
                    header::AUTHORIZATION,
                    encode_credential(echo2, json!({ "type": "hash", "hash": tx_hash2 })),
                )
                .body(Body::from(req_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp2.status(), StatusCode::OK);
    let body_res = axum::body::to_bytes(resp2.into_body(), 1024 * 1024).await;
    assert!(
        body_res.is_err(),
        "unterminated [DONE] without blank-line delimiter must yield stream error"
    );

    // 4. Unterminated finish_reason event (missing trailing blank-line delimiter) must also
    // surface a downstream stream error.
    struct UnterminatedFinishUpstream;
    impl FlopUpstream for UnterminatedFinishUpstream {
        fn health_check(&self) -> BoxFuture<'_, Result<(), UpstreamError>> {
            Box::pin(async { Ok(()) })
        }
        fn list_models(&self) -> BoxFuture<'_, Result<Vec<ModelInfo>, UpstreamError>> {
            Box::pin(async { Ok(vec![]) })
        }
        fn chat_completions(
            &self,
            _body: Value,
            _stream: bool,
            _idempotency_key: &str,
        ) -> BoxFuture<'_, Result<UpstreamReply, UpstreamError>> {
            Box::pin(async {
                let chunks = vec![Ok(Bytes::from(
                    "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"last\"},\"finish_reason\":\"stop\"}]}\n",
                ))];
                Ok(UpstreamReply::Sse(Box::pin(futures::stream::iter(chunks))))
            })
        }
    }

    let rpc3 = Arc::new(MockTempoRpc::new(TEMPO_MODERATO_CHAIN_ID));
    let state3 = Arc::new(AppState {
        config: test_config(),
        ledger: PaymentLedger::open_in_memory().unwrap(),
        tempo_rpc: rpc3.clone(),
        upstream: Arc::new(UnterminatedFinishUpstream),
    });
    let app3 = build_router(state3);
    let r402_3 = app3
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(req_body))
                .unwrap(),
        )
        .await
        .unwrap();
    let echo3 = parse_first_challenge(r402_3.headers()[header::WWW_AUTHENTICATE].to_str().unwrap());
    let quoted3 = challenge_amount(&echo3);
    let tx_hash3 = "0x7777777777777777777777777777777777777777777777777777777777777777";
    rpc3.insert(
        tx_hash3,
        TxReceipt {
            transaction_hash: tx_hash3.to_owned(),
            status: "0x1".to_owned(),
            block_number: Some("0x32".to_owned()),
            logs: vec![make_transfer_log(
                TEMPO_MODERATO_PATH_USD,
                PAYER,
                RECIPIENT,
                quoted3,
                attribution_memo(&echo3.id, REALM, None),
                0,
            )],
        },
    );
    let resp3 = app3
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .header(
                    header::AUTHORIZATION,
                    encode_credential(echo3, json!({ "type": "hash", "hash": tx_hash3 })),
                )
                .body(Body::from(req_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp3.status(), StatusCode::OK);
    let body_res3 = axum::body::to_bytes(resp3.into_body(), 1024 * 1024).await;
    assert!(
        body_res3.is_err(),
        "unterminated finish_reason event without blank-line delimiter must yield stream error"
    );
}

#[test]
fn roborev_regressions_sse_tool_order_incomplete_and_messages_tools() {
    use flop_mpp_gateway::translate::{MessagesSseTranslator, ResponsesSseTranslator};

    // Tool call BEFORE text must allocate distinct output indices (0 for tool, 1 for text)
    // and length finish_reason must emit `response.incomplete` with incomplete_details.
    let mut rt = ResponsesSseTranslator::new("qwen/qwen3-14b".to_owned());
    let mut evts = Vec::new();
    evts.extend(rt.push_chat_data_line(
        r#"{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_a","type":"function","function":{"name":"ls","arguments":"{}"}}]}}]}"#,
    ));
    evts.extend(rt.push_chat_data_line(
        r#"{"choices":[{"index":0,"delta":{"content":"hello 🚀"},"finish_reason":"length"}],"usage":{"prompt_tokens":5,"completion_tokens":3}}"#,
    ));
    assert!(rt.is_protocol_complete());
    evts.extend(rt.push_chat_data_line("[DONE]"));
    let joined = evts.join("");
    assert!(joined.contains("event: response.incomplete"));
    assert!(joined.contains("max_output_tokens"));
    assert!(joined.contains("\"output_index\":0"));
    assert!(joined.contains("\"output_index\":1"));
    assert!(joined.contains("hello 🚀"));

    // Premature EOF without finish_reason or [DONE] must NOT be protocol-complete.
    let mut rt2 = ResponsesSseTranslator::new("qwen/qwen3-14b".to_owned());
    let _ = rt2.push_chat_data_line(r#"{"choices":[{"index":0,"delta":{"content":"partial"}}]}"#);
    assert!(!rt2.is_protocol_complete());

    // MessagesSseTranslator must stream tool_use blocks + input_json_delta + stop_reason + usage.
    let mut mt = MessagesSseTranslator::new("qwen/qwen3-14b".to_owned());
    let mut mevts = Vec::new();
    mevts.extend(mt.push_chat_data_line(
        r#"{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"toolu_1","type":"function","function":{"name":"read_file","arguments":"{\"p\":"}}]}}]}"#,
    ));
    mevts.extend(mt.push_chat_data_line(
        r#"{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"a.rs\"}"}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":11,"completion_tokens":7}}"#,
    ));
    mevts.extend(mt.push_chat_data_line("[DONE]"));
    let mjoined = mevts.join("");
    assert!(mjoined.contains("\"type\":\"tool_use\""));
    assert!(mjoined.contains("\"type\":\"input_json_delta\""));
    assert!(mjoined.contains("\"stop_reason\":\"tool_use\""));
    assert!(mjoined.contains("\"output_tokens\":7"));
}
