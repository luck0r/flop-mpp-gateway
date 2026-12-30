use std::future::Future;
use std::pin::Pin;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::Stream;
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

use crate::config::UpstreamConfig;

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
pub type ByteStream = Pin<Box<dyn Stream<Item = Result<Bytes, UpstreamError>> + Send>>;

#[derive(Debug, Error)]
pub enum UpstreamError {
    #[error("upstream unreachable: {0}")]
    Unavailable(String),
    #[error("upstream HTTP {status}")]
    HttpStatus { status: u16, retryable: bool },
    #[error("upstream stream failed: {0}")]
    Stream(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ModelInfo {
    pub id: String,
    #[serde(default = "default_object")]
    pub object: String,
    #[serde(default)]
    pub owned_by: Option<String>,
}

fn default_object() -> String {
    "model".to_owned()
}

pub enum UpstreamReply {
    Json(Value),
    Sse(ByteStream),
}

pub trait FlopUpstream: Send + Sync {
    fn health_check(&self) -> BoxFuture<'_, Result<(), UpstreamError>>;
    fn list_models(&self) -> BoxFuture<'_, Result<Vec<ModelInfo>, UpstreamError>>;
    fn chat_completions(
        &self,
        body: Value,
        stream: bool,
        idempotency_key: &str,
    ) -> BoxFuture<'_, Result<UpstreamReply, UpstreamError>>;
}

pub struct FlopHttpUpstream {
    client: reqwest::Client,
    base_url: String,
    api_key: Option<String>,
    health_cache: Mutex<Option<(Instant, bool)>>,
    health_ttl: Duration,
    internal_retries: u32,
}

impl FlopHttpUpstream {
    pub fn new(cfg: &UpstreamConfig) -> Result<Self, UpstreamError> {
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(cfg.connect_timeout_secs))
            .timeout(Duration::from_secs(cfg.request_timeout_secs))
            .build()
            .map_err(|e| UpstreamError::Unavailable(e.to_string()))?;
        Ok(Self {
            client,
            base_url: cfg.base_url.trim_end_matches('/').to_owned(),
            api_key: cfg.api_key.clone(),
            health_cache: Mutex::new(None),
            health_ttl: Duration::from_secs(cfg.health_cache_secs),
            internal_retries: cfg.internal_retries,
        })
    }

    fn endpoint(&self, suffix: &str) -> String {
        if self.base_url.ends_with("/v1") {
            format!("{}{suffix}", self.base_url)
        } else {
            format!("{}/v1{suffix}", self.base_url)
        }
    }

    fn apply_auth(&self, req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        match &self.api_key {
            Some(key) if !key.trim().is_empty() => req.bearer_auth(key),
            _ => req,
        }
    }
}

impl FlopUpstream for FlopHttpUpstream {
    fn health_check(&self) -> BoxFuture<'_, Result<(), UpstreamError>> {
        Box::pin(async move {
            if let Some((ts, ok)) = *self.health_cache.lock().expect("health_cache poisoned") {
                if ts.elapsed() < self.health_ttl {
                    return if ok {
                        Ok(())
                    } else {
                        Err(UpstreamError::Unavailable("cached unhealthy".into()))
                    };
                }
            }
            let url = self.endpoint("/models");
            let res = self.apply_auth(self.client.get(&url)).send().await;
            let ok = res.as_ref().is_ok_and(|r| r.status().is_success());
            *self.health_cache.lock().expect("health_cache poisoned") = Some((Instant::now(), ok));
            if ok {
                Ok(())
            } else {
                Err(UpstreamError::Unavailable(
                    "FLOP upstream /v1/models check failed".into(),
                ))
            }
        })
    }

    fn list_models(&self) -> BoxFuture<'_, Result<Vec<ModelInfo>, UpstreamError>> {
        Box::pin(async move {
            let url = self.endpoint("/models");
            let resp = self
                .apply_auth(self.client.get(&url))
                .send()
                .await
                .map_err(|e| UpstreamError::Unavailable(e.to_string()))?;
            if !resp.status().is_success() {
                return Err(UpstreamError::HttpStatus {
                    status: resp.status().as_u16(),
                    retryable: resp.status().is_server_error(),
                });
            }
            let body: Value = resp
                .json()
                .await
                .map_err(|e| UpstreamError::Unavailable(e.to_string()))?;
            let models = body
                .get("data")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| serde_json::from_value::<ModelInfo>(v.clone()).ok())
                        .collect()
                })
                .unwrap_or_default();
            Ok(models)
        })
    }

    fn chat_completions(
        &self,
        body: Value,
        stream: bool,
        idempotency_key: &str,
    ) -> BoxFuture<'_, Result<UpstreamReply, UpstreamError>> {
        let idempotency_key = idempotency_key.to_owned();
        Box::pin(async move {
            let url = self.endpoint("/chat/completions");
            let mut last_err = None;
            for attempt in 0..=self.internal_retries {
                if attempt > 0 {
                    tokio::time::sleep(Duration::from_millis(200 * u64::from(attempt))).await;
                }
                let req = self
                    .apply_auth(self.client.post(&url))
                    .header("Idempotency-Key", &idempotency_key)
                    .json(&body);
                match req.send().await {
                    Ok(resp) => {
                        let status = resp.status();
                        if status.is_success() {
                            if stream {
                                use futures::{StreamExt, TryStreamExt};
                                let mut byte_stream = Box::pin(
                                    resp.bytes_stream()
                                        .map_err(|e| UpstreamError::Stream(e.to_string())),
                                );
                                // Buffer the first non-empty chunk BEFORE committing HTTP 200
                                // downstream so an immediate stream error or empty body routes
                                // cleanly through retry-credit recovery.
                                let first_chunk = loop {
                                    match byte_stream.next().await {
                                        Some(Ok(b)) if b.is_empty() => continue,
                                        Some(Ok(b)) => break Ok(b),
                                        Some(Err(e)) => break Err(e),
                                        None => {
                                            break Err(UpstreamError::Stream(
                                                "upstream returned empty SSE stream".into(),
                                            ))
                                        }
                                    }
                                };
                                match first_chunk {
                                    Ok(first) => {
                                        let combined = futures::stream::once(async move { Ok(first) })
                                            .chain(byte_stream);
                                        return Ok(UpstreamReply::Sse(Box::pin(combined)));
                                    }
                                    Err(err) => {
                                        last_err = Some(err);
                                        continue;
                                    }
                                }
                            } else {
                                let json_val: Value = resp
                                    .json()
                                    .await
                                    .map_err(|e| UpstreamError::Stream(e.to_string()))?;
                                return Ok(UpstreamReply::Json(json_val));
                            }
                        }
                        let retryable = matches!(
                            status,
                            StatusCode::BAD_GATEWAY
                                | StatusCode::SERVICE_UNAVAILABLE
                                | StatusCode::GATEWAY_TIMEOUT
                                | StatusCode::TOO_MANY_REQUESTS
                        );
                        last_err = Some(UpstreamError::HttpStatus {
                            status: status.as_u16(),
                            retryable,
                        });
                        if !retryable {
                            break;
                        }
                    }
                    Err(e) => {
                        last_err = Some(UpstreamError::Unavailable(e.to_string()));
                    }
                }
            }
            Err(last_err.unwrap_or_else(|| UpstreamError::Unavailable("upstream failed".into())))
        })
    }
}
