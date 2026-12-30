use std::sync::Arc;

use axum::body::Body;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{header, HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use bytes::Bytes;
use chrono::Utc;
use futures::StreamExt;
use serde_json::{json, Value};

use crate::config::GatewayConfig;
use crate::ledger::{CreditOutcome, LedgerError, PaymentClaim, PaymentLedger};
use crate::mpp::{
    decode_credential, extract_payment_token, format_receipt_header, mint_charge_challenge,
    request_digest, verify_challenge_echo, MppError, INTENT_CHARGE, METHOD_TEMPO,
    PAYMENT_AUTHORIZATION_HEADER, PAYMENT_RECEIPT_HEADER,
};
use crate::pricing::quote_request;
use crate::tempo::{
    extract_payload_mode, settle_charge_via_rpc, PaymentSubmission, TempoError, TempoRpc,
};
use crate::translate::{
    admit_request, build_upstream_chat_request, chat_to_messages_json, chat_to_responses_json,
    ApiDialect, MessagesSseTranslator, ResponsesSseTranslator,
};
use crate::upstream::{ByteStream, FlopUpstream, UpstreamReply};

pub const RETRY_CREDIT_HEADER: &str = "X-Payment-Retry-Credit";

pub struct AppState {
    pub config: GatewayConfig,
    pub ledger: PaymentLedger,
    pub tempo_rpc: Arc<dyn TempoRpc>,
    pub upstream: Arc<dyn FlopUpstream>,
}

pub fn build_router(state: Arc<AppState>) -> Router {
    let max_body = state.config.server.max_body_bytes;
    Router::new()
        .route("/healthz", get(healthz))
        .route("/capabilities", get(capabilities))
        .route("/v1/models", get(list_models))
        .route("/mpp/v1/models", get(list_models))
        .route("/api/auction/models", get(auction_models))
        .route("/v1/chat/completions", post(handle_chat))
        .route("/mpp/v1/chat/completions", post(handle_chat))
        .route("/v1/responses", post(handle_responses))
        .route("/mpp/v1/responses", post(handle_responses))
        .route("/v1/messages", post(handle_messages))
        .route("/mpp/v1/messages", post(handle_messages))
        .layer(DefaultBodyLimit::max(max_body))
        .with_state(state)
}

async fn healthz(State(state): State<Arc<AppState>>) -> Response {
    let upstream_ok = state.upstream.health_check().await.is_ok();
    let rpc_ok = state
        .tempo_rpc
        .chain_id()
        .await
        .is_ok_and(|cid| cid == state.config.tempo.chain_id);
    let status = if upstream_ok && rpc_ok {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (
        status,
        Json(json!({
            "status": if status == StatusCode::OK { "ok" } else { "degraded" },
            "upstream_ok": upstream_ok,
            "tempo_rpc_ok": rpc_ok,
            "chain_id": state.config.tempo.chain_id,
        })),
    )
        .into_response()
}

async fn capabilities(State(state): State<Arc<AppState>>) -> Response {
    let tokens: Vec<Value> = state
        .config
        .accepted_tokens()
        .into_iter()
        .map(|(addr, sym)| json!({ "symbol": sym, "address": addr, "decimals": 6 }))
        .collect();
    Json(json!({
        "protocol": "mpp",
        "method": METHOD_TEMPO,
        "intents": [INTENT_CHARGE],
        "chain_id": state.config.tempo.chain_id,
        "realm": state.config.server.realm,
        "tokens": tokens,
        "endpoints": [
            "/v1/models",
            "/v1/chat/completions",
            "/v1/responses",
            "/v1/messages",
            "/mpp/v1/models",
            "/mpp/v1/chat/completions",
            "/mpp/v1/responses",
            "/mpp/v1/messages",
            "/api/auction/models"
        ]
    }))
    .into_response()
}

async fn list_models(State(state): State<Arc<AppState>>) -> Response {
    match state.upstream.list_models().await {
        Ok(models) => {
            let enriched: Vec<Value> = models
                .into_iter()
                .map(|m| {
                    let t = state.config.pricing.models.get(&m.id);
                    let in_usd = t
                        .map(|x| x.input_micro_usd_per_1m)
                        .unwrap_or(state.config.pricing.default_input_micro_usd_per_1m);
                    let out_usd = t
                        .map(|x| x.output_micro_usd_per_1m)
                        .unwrap_or(state.config.pricing.default_output_micro_usd_per_1m);
                    json!({
                        "id": m.id,
                        "object": "model",
                        "owned_by": m.owned_by.unwrap_or_else(|| "flop".to_owned()),
                        "pricing": {
                            "input": (in_usd as f64) / 1_000_000.0,
                            "output": (out_usd as f64) / 1_000_000.0,
                        },
                        "x_flop": {
                            "chain_id": state.config.tempo.chain_id,
                            "max_output_tokens": state.config.pricing.hard_max_output_tokens,
                        }
                    })
                })
                .collect();
            Json(json!({ "object": "list", "data": enriched })).into_response()
        }
        Err(_) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": { "message": "upstream FLOP model catalog unavailable", "type": "upstream_error" } })),
        )
            .into_response(),
    }
}

async fn auction_models(State(state): State<Arc<AppState>>) -> Response {
    match state.upstream.list_models().await {
        Ok(models) => {
            let entries: Vec<Value> = models
                .into_iter()
                .map(|m| {
                    let t = state.config.pricing.models.get(&m.id);
                    let in_usd = t
                        .map(|x| x.input_micro_usd_per_1m)
                        .unwrap_or(state.config.pricing.default_input_micro_usd_per_1m);
                    let out_usd = t
                        .map(|x| x.output_micro_usd_per_1m)
                        .unwrap_or(state.config.pricing.default_output_micro_usd_per_1m);
                    json!({
                        "id": m.id,
                        "provider": "flop",
                        "house": {
                            "input": (in_usd as f64) / 1_000_000.0,
                            "output": (out_usd as f64) / 1_000_000.0,
                        }
                    })
                })
                .collect();
            Json(json!({ "models": entries })).into_response()
        }
        Err(_) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": { "message": "upstream FLOP model catalog unavailable" } })),
        )
            .into_response(),
    }
}

async fn handle_chat(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    uri: axum::http::Uri,
    body: Bytes,
) -> Response {
    handle_paid_inference(state, ApiDialect::ChatCompletions, uri.path(), headers, body).await
}

async fn handle_responses(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    uri: axum::http::Uri,
    body: Bytes,
) -> Response {
    handle_paid_inference(state, ApiDialect::Responses, uri.path(), headers, body).await
}

async fn handle_messages(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    uri: axum::http::Uri,
    body: Bytes,
) -> Response {
    handle_paid_inference(state, ApiDialect::AnthropicMessages, uri.path(), headers, body).await
}

fn error_json(status: StatusCode, code: &str, message: &str) -> Response {
    (
        status,
        Json(json!({
            "error": {
                "code": code,
                "message": message,
            }
        })),
    )
        .into_response()
}

fn build_402_response(
    state: &AppState,
    model: &str,
    digest: &str,
    amount_base_units: u128,
) -> Response {
    let secret = state.config.server.hmac_secret.as_bytes();
    let mut challenges = Vec::new();
    let primary = mint_charge_challenge(
        secret,
        &state.config.server.realm,
        state.config.tempo.chain_id,
        &state.config.tempo.primary_token,
        &state.config.tempo.recipient,
        amount_base_units,
        state.config.tempo.advertise_mach,
        digest,
        state.config.server.challenge_ttl_secs,
        Some(format!("FLOP inference: {model}")),
    );
    challenges.push(primary.www_authenticate_item);

    if state.config.tempo.advertise_mach
        && !state
            .config
            .tempo
            .mach_token
            .eq_ignore_ascii_case(&state.config.tempo.primary_token)
    {
        let mach = mint_charge_challenge(
            secret,
            &state.config.server.realm,
            state.config.tempo.chain_id,
            &state.config.tempo.mach_token,
            &state.config.tempo.recipient,
            amount_base_units,
            true,
            digest,
            state.config.server.challenge_ttl_secs,
            Some(format!("FLOP inference: {model}")),
        );
        challenges.push(mach.www_authenticate_item);
    }

    let mut resp_headers = HeaderMap::new();
    resp_headers.insert(
        header::WWW_AUTHENTICATE,
        HeaderValue::from_str(&challenges.join(", ")).expect("valid WWW-Authenticate header"),
    );
    resp_headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    (
        StatusCode::PAYMENT_REQUIRED,
        resp_headers,
        Json(json!({
            "error": {
                "code": "payment_required",
                "message": "Tempo MPP payment required",
                "amount_base_units": amount_base_units.to_string(),
                "chain_id": state.config.tempo.chain_id,
            }
        })),
    )
        .into_response()
}

fn issue_retry_credit_response(
    state: &AppState,
    challenge_id: &str,
    execution_token: i64,
    receipt_header: &str,
) -> Response {
    let now2 = Utc::now().timestamp();
    let outcome = state.ledger.mark_credit_available(
        challenge_id,
        execution_token,
        state.config.server.max_retry_credits,
        now2 + state.config.server.retry_credit_ttl_secs as i64,
        now2,
    );

    let mut resp_headers = HeaderMap::new();
    resp_headers.insert(
        HeaderName::from_static("payment-receipt"),
        HeaderValue::from_str(receipt_header).expect("valid receipt header"),
    );
    match outcome {
        Ok(CreditOutcome::Available { retries_remaining }) => {
            resp_headers.insert(header::RETRY_AFTER, HeaderValue::from_static("2"));
            resp_headers.insert(
                HeaderName::from_static("x-payment-retry-credit"),
                HeaderValue::from_str(challenge_id).expect("valid credit header"),
            );
            (
                StatusCode::SERVICE_UNAVAILABLE,
                resp_headers,
                Json(json!({
                    "error": {
                        "code": "upstream_unavailable_retry_credit_issued",
                        "message": "FLOP upstream failed before output; retry identical request with the same payment credential at no extra cost",
                        "retry_credit_id": challenge_id,
                        "retries_remaining": retries_remaining,
                    }
                })),
            )
                .into_response()
        }
        Ok(CreditOutcome::Exhausted) => (
            StatusCode::SERVICE_UNAVAILABLE,
            resp_headers,
            Json(json!({
                "error": {
                    "code": "upstream_unavailable_retries_exhausted",
                    "message": "FLOP upstream failed and retry allowance for this payment is exhausted; contact operator with payment receipt reference",
                }
            })),
        )
            .into_response(),
        Err(_) => (
            StatusCode::SERVICE_UNAVAILABLE,
            resp_headers,
            Json(json!({
                "error": {
                    "code": "upstream_unavailable_credit_persistence_failed",
                    "message": "FLOP upstream failed and retry credit could not be persisted; contact operator with payment receipt reference",
                }
            })),
        )
            .into_response(),
    }
}

async fn handle_paid_inference(
    state: Arc<AppState>,
    dialect: ApiDialect,
    path: &str,
    headers: HeaderMap,
    raw_body: Bytes,
) -> Response {
    // 1. Pre-402 request admission & canonical model resolution.
    let admitted = match admit_request(dialect, &raw_body) {
        Ok(a) => a,
        Err(e) => return error_json(StatusCode::BAD_REQUEST, "invalid_request", &e.to_string()),
    };

    let quote = quote_request(
        &state.config.pricing,
        &admitted.model,
        &raw_body,
        admitted.requested_max_output,
    );

    // 2. Complete all fallible request validation & translation BEFORE issuing 402 or settling
    // payment, so customers never pay for a request that fails translation.
    let prepared_upstream_body = if admitted.is_preconnect_probe {
        None
    } else {
        match build_upstream_chat_request(dialect, &admitted, quote.clamped_max_output_tokens) {
            Ok(b) => Some(b),
            Err(e) => return error_json(StatusCode::BAD_REQUEST, "invalid_request", &e.to_string()),
        }
    };

    let digest = request_digest("POST", path, &raw_body);

    // 3. Check inbound MPP credential header (`Authorization: Payment` or `Payment-Authorization`).
    let auth_header = headers.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok());
    let pay_auth_header = headers
        .get(PAYMENT_AUTHORIZATION_HEADER)
        .and_then(|v| v.to_str().ok());
    let token = match extract_payment_token(auth_header, pay_auth_header) {
        Ok(Some(t)) => t,
        Ok(None) => {
            if !admitted.is_preconnect_probe && state.upstream.health_check().await.is_err() {
                return error_json(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "upstream_unavailable",
                    "FLOP upstream is currently unavailable",
                );
            }
            return build_402_response(&state, &admitted.model, &digest, quote.amount_base_units);
        }
        Err(e) => return error_json(StatusCode::BAD_REQUEST, "invalid_credential", &e.to_string()),
    };

    let Some(upstream_body) = prepared_upstream_body else {
        return error_json(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "missing inference input",
        );
    };

    let credential = match decode_credential(&token) {
        Ok(c) => c,
        Err(e) => return error_json(StatusCode::BAD_REQUEST, "invalid_credential", &e.to_string()),
    };

    let now_unix = Utc::now().timestamp();
    let accepted_tokens = state.config.accepted_tokens();

    // 4. Verify HMAC-signed challenge & request digest binding.
    let verified_challenge = match verify_challenge_echo(
        state.config.server.hmac_secret.as_bytes(),
        &state.config.server.realm,
        state.config.tempo.chain_id,
        &state.config.tempo.recipient,
        &accepted_tokens,
        &digest,
        &credential.challenge,
        now_unix,
        true,
    ) {
        Ok(vc) => vc,
        Err(MppError::DigestMismatch) => {
            return error_json(
                StatusCode::BAD_REQUEST,
                "digest_mismatch",
                "request body does not match signed payment challenge digest",
            );
        }
        Err(e) => {
            return error_json(
                StatusCode::PAYMENT_REQUIRED,
                "invalid_challenge",
                &e.to_string(),
            )
        }
    };

    // 5. Retry-credit fast path OR fresh Tempo verification + atomic SQLite WAL replay claim.
    let (tx_hash, currency, execution_token) = match state.ledger.try_redeem_retry_credit(
        &verified_challenge.id,
        &digest,
        now_unix,
    ) {
        Ok(Some((tx_hash, currency, exec_token))) => (tx_hash, currency, exec_token),
        Ok(None) => {
            if now_unix > verified_challenge.expires_at {
                return error_json(
                    StatusCode::PAYMENT_REQUIRED,
                    "challenge_expired",
                    "payment challenge has expired",
                );
            }
            let submission = match extract_payload_mode(&credential.payload) {
                Ok(s) => s,
                Err(e) => {
                    return error_json(
                        StatusCode::BAD_REQUEST,
                        "invalid_payment_payload",
                        &e.to_string(),
                    )
                }
            };
            let pre_hash = match &submission {
                PaymentSubmission::PullRawTx {
                    precomputed_hash, ..
                } => precomputed_hash.as_str(),
                PaymentSubmission::PushHash { tx_hash } => tx_hash,
            };
            if state
                .ledger
                .is_tx_already_consumed(verified_challenge.chain_id, pre_hash)
                .unwrap_or(false)
            {
                return error_json(
                    StatusCode::PAYMENT_REQUIRED,
                    "payment_already_used",
                    "this Tempo transaction has already been consumed",
                );
            }

            let verified_payment =
                match settle_charge_via_rpc(state.tempo_rpc.as_ref(), submission, &verified_challenge)
                    .await
                {
                    Ok(vp) => vp,
                    Err(TempoError::TransferBlocked) => {
                        return error_json(
                            StatusCode::PAYMENT_REQUIRED,
                            "transfer_blocked",
                            "payment transfer was blocked by token policy",
                        );
                    }
                    Err(TempoError::Reverted) => {
                        return error_json(
                            StatusCode::PAYMENT_REQUIRED,
                            "payment_reverted",
                            "payment transaction reverted on-chain",
                        );
                    }
                    Err(e) => {
                        return error_json(
                            StatusCode::PAYMENT_REQUIRED,
                            "payment_verification_failed",
                            &e.to_string(),
                        );
                    }
                };

            let claim = PaymentClaim {
                chain_id: verified_challenge.chain_id,
                tx_hash: verified_payment.tx_hash.clone(),
                log_index: verified_payment.log_index,
                challenge_id: verified_challenge.id.clone(),
                request_digest: digest.clone(),
                currency: verified_payment.currency.clone(),
                amount_base_units: verified_payment.amount_base_units,
                payer: Some(verified_payment.payer),
                now_unix,
            };
            let exec_token = match state.ledger.claim_fresh_payment(&claim) {
                Ok(t) => t,
                Err(err) => {
                    let code = match err {
                        LedgerError::AlreadyUsed => "payment_already_used",
                        LedgerError::InFlight => "payment_in_flight",
                        _ => "ledger_error",
                    };
                    return error_json(StatusCode::PAYMENT_REQUIRED, code, &err.to_string());
                }
            };
            (verified_payment.tx_hash, verified_payment.currency, exec_token)
        }
        Err(LedgerError::AlreadyUsed) => {
            return error_json(
                StatusCode::PAYMENT_REQUIRED,
                "payment_already_used",
                "this payment challenge has already been consumed",
            );
        }
        Err(LedgerError::InFlight) => {
            return error_json(
                StatusCode::CONFLICT,
                "payment_in_flight",
                "a request for this payment challenge is already in flight",
            );
        }
        Err(LedgerError::DeliveryUnknown) => {
            return error_json(
                StatusCode::SERVICE_UNAVAILABLE,
                "delivery_unknown",
                "previous upstream execution ended ambiguously after a crash and requires operator reconciliation",
            );
        }
        Err(e) => {
            return error_json(
                StatusCode::PAYMENT_REQUIRED,
                "retry_credit_unavailable",
                &e.to_string(),
            );
        }
    };

    let receipt_header = format_receipt_header(&tx_hash, &verified_challenge.id, &currency);

    // 6. Durably transition to DISPATCHED BEFORE contacting FLOP so a crash cannot misclassify
    // an already-dispatched request as pre-dispatch.
    match state.ledger.mark_dispatched(
        &verified_challenge.id,
        execution_token,
        Utc::now().timestamp(),
    ) {
        Ok(true) => {}
        Ok(false) => {
            return error_json(
                StatusCode::CONFLICT,
                "payment_in_flight",
                "payment execution ownership changed before dispatch",
            );
        }
        Err(_) => {
            return issue_retry_credit_response(
                &state,
                &verified_challenge.id,
                execution_token,
                &receipt_header,
            );
        }
    }
    let upstream_reply = match state
        .upstream
        .chat_completions(upstream_body, admitted.stream, &verified_challenge.id)
        .await
    {
        Ok(r) => r,
        Err(_) => {
            return issue_retry_credit_response(
                &state,
                &verified_challenge.id,
                execution_token,
                &receipt_header,
            );
        }
    };

    let mut out_headers = HeaderMap::new();
    out_headers.insert(
        HeaderName::from_static("payment-receipt"),
        HeaderValue::from_str(&receipt_header).expect("valid receipt header"),
    );
    out_headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));

    match upstream_reply {
        UpstreamReply::Json(chat_json) => {
            let _ = state.ledger.mark_succeeded(
                &verified_challenge.id,
                execution_token,
                Utc::now().timestamp(),
            );
            let translated = match dialect {
                ApiDialect::ChatCompletions => chat_json,
                ApiDialect::Responses => chat_to_responses_json(&chat_json, &admitted.model),
                ApiDialect::AnthropicMessages => chat_to_messages_json(&chat_json, &admitted.model),
            };
            (StatusCode::OK, out_headers, Json(translated)).into_response()
        }
        UpstreamReply::Sse(mut stream) => {
            let first_chunk = loop {
                match stream.next().await {
                    Some(Ok(b)) if b.is_empty() => continue,
                    Some(Ok(b)) => break Some(b),
                    Some(Err(_)) | None => break None,
                }
            };
            let Some(first) = first_chunk else {
                return issue_retry_credit_response(
                    &state,
                    &verified_challenge.id,
                    execution_token,
                    &receipt_header,
                );
            };
            let _ = state.ledger.mark_streaming(
                &verified_challenge.id,
                execution_token,
                Utc::now().timestamp(),
            );
            let primed_stream: ByteStream =
                Box::pin(futures::stream::once(async move { Ok(first) }).chain(stream));

            out_headers.insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("text/event-stream"),
            );
            let challenge_id = verified_challenge.id.clone();
            let state_clone = Arc::clone(&state);
            let model = admitted.model.clone();

            let body_stream = stream_sse_incremental(
                dialect,
                model,
                challenge_id,
                execution_token,
                state_clone,
                primed_stream,
            );

            let mut resp = Response::new(Body::from_stream(body_stream));
            *resp.status_mut() = StatusCode::OK;
            *resp.headers_mut() = out_headers;
            let _ = PAYMENT_RECEIPT_HEADER;
            let _ = RETRY_CREDIT_HEADER;
            resp
        }
    }
}

/// Extracts complete newline-delimited lines from a raw byte buffer so multi-byte UTF-8
/// codepoints split across network chunks are never corrupted by premature decoding.
fn drain_complete_lines(raw_buf: &mut Vec<u8>) -> Vec<String> {
    let mut lines = Vec::new();
    while let Some(pos) = raw_buf.iter().position(|&b| b == b'\n') {
        let mut line_bytes: Vec<u8> = raw_buf.drain(..=pos).collect();
        if line_bytes.last() == Some(&b'\n') {
            line_bytes.pop();
        }
        if line_bytes.last() == Some(&b'\r') {
            line_bytes.pop();
        }
        lines.push(String::from_utf8_lossy(&line_bytes).into_owned());
    }
    lines
}

fn stream_sse_incremental(
    dialect: ApiDialect,
    model: String,
    challenge_id: String,
    execution_token: i64,
    state: Arc<AppState>,
    mut upstream_stream: ByteStream,
) -> impl futures::Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static {
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(32);
    tokio::spawn(async move {
        let mut failed = false;
        let mut client_disconnected = false;

        match dialect {
            ApiDialect::ChatCompletions => {
                let mut raw_buf = Vec::<u8>::new();
                let mut saw_done_data = false;
                let mut done_event_complete = false;
                let mut saw_finish_reason = false;
                while let Some(item) = upstream_stream.next().await {
                    match item {
                        Ok(bytes) => {
                            raw_buf.extend_from_slice(&bytes);
                            for line in drain_complete_lines(&mut raw_buf) {
                                if saw_done_data && line.is_empty() {
                                    done_event_complete = true;
                                } else if let Some(data) = line.strip_prefix("data:") {
                                    let trimmed = data.trim();
                                    if trimmed == "[DONE]" {
                                        saw_done_data = true;
                                    } else if let Ok(v) = serde_json::from_str::<Value>(trimmed) {
                                        if v.get("choices")
                                            .and_then(Value::as_array)
                                            .and_then(|c| c.first())
                                            .and_then(|c| c.get("finish_reason"))
                                            .and_then(Value::as_str)
                                            .is_some()
                                        {
                                            saw_finish_reason = true;
                                        }
                                    }
                                }
                            }
                            if tx.send(Ok(bytes)).await.is_err() {
                                client_disconnected = true;
                                break;
                            }
                            if done_event_complete {
                                break;
                            }
                        }
                        Err(_) => {
                            failed = true;
                            let _ = tx
                                .send(Err(std::io::Error::new(
                                    std::io::ErrorKind::BrokenPipe,
                                    "upstream stream interrupted",
                                )))
                                .await;
                            break;
                        }
                    }
                }
                if !failed && !client_disconnected && !raw_buf.is_empty() {
                    let tail = String::from_utf8_lossy(&raw_buf)
                        .trim_end_matches('\r')
                        .to_owned();
                    if let Some(data) = tail.strip_prefix("data:") {
                        if data.trim() == "[DONE]" {
                            saw_done_data = true;
                        }
                    }
                }
                if !(failed || client_disconnected || saw_done_data || saw_finish_reason) {
                    failed = true;
                    let _ = tx
                        .send(Err(std::io::Error::new(
                            std::io::ErrorKind::UnexpectedEof,
                            "upstream stream ended before protocol completion",
                        )))
                        .await;
                }
            }
            ApiDialect::Responses => {
                let mut translator = ResponsesSseTranslator::new(model);
                let mut raw_buf = Vec::<u8>::new();
                'outer: while let Some(item) = upstream_stream.next().await {
                    match item {
                        Ok(chunk) => {
                            raw_buf.extend_from_slice(&chunk);
                            for line in drain_complete_lines(&mut raw_buf) {
                                if let Some(data) = line.strip_prefix("data:") {
                                    for evt in translator.push_chat_data_line(data) {
                                        if tx.send(Ok(Bytes::from(evt))).await.is_err() {
                                            client_disconnected = true;
                                            break 'outer;
                                        }
                                    }
                                    if translator.is_finished() {
                                        break 'outer;
                                    }
                                }
                            }
                        }
                        Err(_) => {
                            if !translator.is_finished() {
                                failed = true;
                                let evt = translator.emit_failed("upstream stream interrupted");
                                let _ = tx.send(Ok(Bytes::from(evt))).await;
                            }
                            break 'outer;
                        }
                    }
                }
                if !failed && !client_disconnected && !translator.is_finished() {
                    if !raw_buf.is_empty() {
                        let tail = String::from_utf8_lossy(&raw_buf)
                            .trim_end_matches('\r')
                            .to_owned();
                        if let Some(data) = tail.strip_prefix("data:") {
                            for evt in translator.push_chat_data_line(data) {
                                if tx.send(Ok(Bytes::from(evt))).await.is_err() {
                                    client_disconnected = true;
                                    break;
                                }
                            }
                        }
                    }
                    if !client_disconnected && !translator.is_finished() {
                        if translator.is_protocol_complete() {
                            for evt in translator.finish() {
                                if tx.send(Ok(Bytes::from(evt))).await.is_err() {
                                    break;
                                }
                            }
                        } else {
                            failed = true;
                            let evt =
                                translator.emit_failed("upstream stream ended before completion");
                            let _ = tx.send(Ok(Bytes::from(evt))).await;
                        }
                    }
                }
            }
            ApiDialect::AnthropicMessages => {
                let mut translator = MessagesSseTranslator::new(model);
                let mut raw_buf = Vec::<u8>::new();
                'outer: while let Some(item) = upstream_stream.next().await {
                    match item {
                        Ok(chunk) => {
                            raw_buf.extend_from_slice(&chunk);
                            for line in drain_complete_lines(&mut raw_buf) {
                                if let Some(data) = line.strip_prefix("data:") {
                                    for evt in translator.push_chat_data_line(data) {
                                        if tx.send(Ok(Bytes::from(evt))).await.is_err() {
                                            client_disconnected = true;
                                            break 'outer;
                                        }
                                    }
                                    if translator.is_finished() {
                                        break 'outer;
                                    }
                                }
                            }
                        }
                        Err(_) => {
                            if !translator.is_finished() {
                                failed = true;
                                let evt = translator.emit_error("upstream stream interrupted");
                                let _ = tx.send(Ok(Bytes::from(evt))).await;
                            }
                            break 'outer;
                        }
                    }
                }
                if !failed && !client_disconnected && !translator.is_finished() {
                    if !raw_buf.is_empty() {
                        let tail = String::from_utf8_lossy(&raw_buf)
                            .trim_end_matches('\r')
                            .to_owned();
                        if let Some(data) = tail.strip_prefix("data:") {
                            for evt in translator.push_chat_data_line(data) {
                                if tx.send(Ok(Bytes::from(evt))).await.is_err() {
                                    client_disconnected = true;
                                    break;
                                }
                            }
                        }
                    }
                    if !client_disconnected && !translator.is_finished() {
                        if translator.is_protocol_complete() {
                            for evt in translator.finish() {
                                if tx.send(Ok(Bytes::from(evt))).await.is_err() {
                                    break;
                                }
                            }
                        } else {
                            failed = true;
                            let evt =
                                translator.emit_error("upstream stream ended before completion");
                            let _ = tx.send(Ok(Bytes::from(evt))).await;
                        }
                    }
                }
            }
        }

        drop(upstream_stream);
        let now = Utc::now().timestamp();
        if failed {
            let _ = state
                .ledger
                .mark_partial_failure(&challenge_id, execution_token, now);
        } else {
            let _ = state
                .ledger
                .mark_succeeded(&challenge_id, execution_token, now);
        }
    });
    tokio_stream::wrappers::ReceiverStream::new(rx)
}
