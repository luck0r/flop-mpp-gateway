use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use thiserror::Error;
use url::Url;

pub const TEMPO_MAINNET_CHAIN_ID: u64 = 4217;
pub const TEMPO_MODERATO_CHAIN_ID: u64 = 42431;
pub const TEMPO_MAINNET_USDC: &str = "0x20C000000000000000000000b9537d11c60E8b50";
pub const TEMPO_MODERATO_PATH_USD: &str = "0x20c0000000000000000000000000000000000000";
pub const TEMPO_MACH_TOKEN: &str = "0x20c000000000000000000000f37de3740ADec032";

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("failed to read config file: {0}")]
    Io(#[from] std::io::Error),
    #[error("failed to parse TOML config: {0}")]
    Toml(#[from] toml::de::Error),
    #[error("invalid configuration: {0}")]
    Invalid(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GatewayConfig {
    pub server: ServerConfig,
    pub tempo: TempoConfig,
    pub pricing: PricingConfig,
    pub upstream: UpstreamConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerConfig {
    pub bind: SocketAddr,
    pub realm: String,
    pub hmac_secret: String,
    pub sqlite_path: PathBuf,
    #[serde(default = "default_max_body_bytes")]
    pub max_body_bytes: usize,
    #[serde(default = "default_challenge_ttl_secs")]
    pub challenge_ttl_secs: u64,
    #[serde(default = "default_retry_credit_ttl_secs")]
    pub retry_credit_ttl_secs: u64,
    #[serde(default = "default_max_retry_credits")]
    pub max_retry_credits: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TempoConfig {
    pub chain_id: u64,
    pub rpc_url: String,
    pub recipient: String,
    pub primary_token: String,
    #[serde(default = "default_token_symbol")]
    pub primary_token_symbol: String,
    #[serde(default)]
    pub advertise_mach: bool,
    #[serde(default = "default_mach_token")]
    pub mach_token: String,
    #[serde(default = "default_rpc_timeout_secs")]
    pub rpc_timeout_secs: u64,
    #[serde(default = "default_receipt_poll_timeout_secs")]
    pub receipt_poll_timeout_secs: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ModelTariff {
    pub input_micro_usd_per_1m: u128,
    pub output_micro_usd_per_1m: u128,
    pub max_output_tokens: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PricingConfig {
    pub default_input_micro_usd_per_1m: u128,
    pub default_output_micro_usd_per_1m: u128,
    #[serde(default = "default_spread_bps")]
    pub spread_bps: u128,
    #[serde(default = "default_min_charge_base_units")]
    pub min_charge_base_units: u128,
    #[serde(default = "default_max_output_tokens")]
    pub default_max_output_tokens: u32,
    #[serde(default = "default_hard_max_output_tokens")]
    pub hard_max_output_tokens: u32,
    #[serde(default)]
    pub models: HashMap<String, ModelTariff>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpstreamConfig {
    pub base_url: String,
    #[serde(default)]
    pub api_key: Option<String>,
    #[serde(default)]
    pub anthropic_base_url: Option<String>,
    #[serde(default = "default_connect_timeout_secs")]
    pub connect_timeout_secs: u64,
    #[serde(default = "default_request_timeout_secs")]
    pub request_timeout_secs: u64,
    #[serde(default = "default_health_cache_secs")]
    pub health_cache_secs: u64,
    #[serde(default = "default_internal_retries")]
    pub internal_retries: u32,
}

fn default_max_body_bytes() -> usize {
    2 * 1024 * 1024
}
fn default_challenge_ttl_secs() -> u64 {
    120
}
fn default_retry_credit_ttl_secs() -> u64 {
    300
}
fn default_max_retry_credits() -> u32 {
    3
}
fn default_token_symbol() -> String {
    "PATH_USD".to_owned()
}
fn default_mach_token() -> String {
    TEMPO_MACH_TOKEN.to_owned()
}
fn default_rpc_timeout_secs() -> u64 {
    10
}
fn default_receipt_poll_timeout_secs() -> u64 {
    10
}
fn default_spread_bps() -> u128 {
    500
}
fn default_min_charge_base_units() -> u128 {
    1_000
}
fn default_max_output_tokens() -> u32 {
    2048
}
fn default_hard_max_output_tokens() -> u32 {
    8192
}
fn default_connect_timeout_secs() -> u64 {
    5
}
fn default_request_timeout_secs() -> u64 {
    120
}
fn default_health_cache_secs() -> u64 {
    5
}
fn default_internal_retries() -> u32 {
    1
}

impl GatewayConfig {
    pub fn from_file(path: &std::path::Path) -> Result<Self, ConfigError> {
        let raw = std::fs::read_to_string(path)?;
        let cfg: Self = toml::from_str(&raw)?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.server.realm.trim().is_empty() {
            return Err(ConfigError::Invalid("server.realm must not be empty".into()));
        }
        if self.server.hmac_secret.len() < 16 {
            return Err(ConfigError::Invalid(
                "server.hmac_secret must be at least 16 bytes".into(),
            ));
        }
        if self.server.max_body_bytes == 0 || self.server.max_body_bytes > 16 * 1024 * 1024 {
            return Err(ConfigError::Invalid(
                "server.max_body_bytes must be in 1..=16MiB".into(),
            ));
        }
        if self.server.challenge_ttl_secs == 0 {
            return Err(ConfigError::Invalid(
                "server.challenge_ttl_secs must be > 0".into(),
            ));
        }
        if self.tempo.chain_id != TEMPO_MAINNET_CHAIN_ID
            && self.tempo.chain_id != TEMPO_MODERATO_CHAIN_ID
        {
            return Err(ConfigError::Invalid(format!(
                "unsupported tempo.chain_id {} (expected 4217 mainnet or 42431 moderato)",
                self.tempo.chain_id
            )));
        }
        validate_endpoint_url("tempo.rpc_url", &self.tempo.rpc_url)?;
        validate_hex_address("tempo.recipient", &self.tempo.recipient)?;
        validate_hex_address("tempo.primary_token", &self.tempo.primary_token)?;
        if self.tempo.advertise_mach {
            validate_hex_address("tempo.mach_token", &self.tempo.mach_token)?;
        }
        validate_endpoint_url("upstream.base_url", &self.upstream.base_url)?;
        if let Some(ref anth) = self.upstream.anthropic_base_url {
            validate_endpoint_url("upstream.anthropic_base_url", anth)?;
        }
        if self.pricing.default_max_output_tokens == 0
            || self.pricing.hard_max_output_tokens == 0
            || self.pricing.default_max_output_tokens > self.pricing.hard_max_output_tokens
        {
            return Err(ConfigError::Invalid(
                "invalid pricing max_output_tokens bounds".into(),
            ));
        }
        if self.pricing.min_charge_base_units == 0 {
            return Err(ConfigError::Invalid(
                "pricing.min_charge_base_units must be > 0".into(),
            ));
        }
        Ok(())
    }

    pub fn accepted_tokens(&self) -> Vec<(String, String)> {
        let mut out = vec![(
            self.tempo.primary_token.to_ascii_lowercase(),
            self.tempo.primary_token_symbol.clone(),
        )];
        if self.tempo.advertise_mach {
            let mach = self.tempo.mach_token.to_ascii_lowercase();
            if mach != out[0].0 {
                out.push((mach, "MACH".to_owned()));
            }
        }
        out
    }
}

pub fn validate_hex_address(field: &str, value: &str) -> Result<[u8; 20], ConfigError> {
    let trimmed = value.trim();
    let stripped = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
        .ok_or_else(|| ConfigError::Invalid(format!("{field} must start with 0x")))?;
    if stripped.len() != 40 {
        return Err(ConfigError::Invalid(format!(
            "{field} must be a 20-byte hex address"
        )));
    }
    let bytes = hex::decode(stripped)
        .map_err(|_| ConfigError::Invalid(format!("{field} contains invalid hex")))?;
    let mut out = [0u8; 20];
    out.copy_from_slice(&bytes);
    if out == [0u8; 20] {
        return Err(ConfigError::Invalid(format!(
            "{field} must not be the zero address"
        )));
    }
    Ok(out)
}

pub fn validate_endpoint_url(field: &str, raw: &str) -> Result<Url, ConfigError> {
    let parsed = Url::parse(raw.trim())
        .map_err(|e| ConfigError::Invalid(format!("{field} is not a valid URL: {e}")))?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(ConfigError::Invalid(format!(
            "{field} must not contain userinfo"
        )));
    }
    if parsed.query().is_some() || parsed.fragment().is_some() {
        return Err(ConfigError::Invalid(format!(
            "{field} must not contain query or fragment"
        )));
    }
    let host = parsed
        .host_str()
        .ok_or_else(|| ConfigError::Invalid(format!("{field} is missing a host")))?;
    match parsed.scheme() {
        "https" => Ok(parsed),
        "http" => {
            if is_loopback_host(host) {
                Ok(parsed)
            } else {
                Err(ConfigError::Invalid(format!(
                    "{field} uses plain http:// for non-loopback host '{host}'"
                )))
            }
        }
        other => Err(ConfigError::Invalid(format!(
            "{field} has unsupported scheme '{other}'"
        ))),
    }
}

pub fn is_loopback_host(host: &str) -> bool {
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    let unbracketed = host.trim_start_matches('[').trim_end_matches(']');
    unbracketed
        .parse::<IpAddr>()
        .is_ok_and(|ip| ip.is_loopback())
}
