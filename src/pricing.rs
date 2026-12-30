use crate::config::PricingConfig;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Quote {
    pub estimated_input_tokens: u64,
    pub clamped_max_output_tokens: u32,
    pub input_micro_usd_per_1m: u128,
    pub output_micro_usd_per_1m: u128,
    pub amount_base_units: u128,
}

/// Conservative integer-only server-side token estimate (ceil(utf8_bytes / 3) + overhead).
pub fn estimate_input_tokens(raw_body: &[u8]) -> u64 {
    let bytes = raw_body.len() as u64;
    bytes.div_ceil(3).saturating_add(64)
}

pub fn quote_request(
    pricing: &PricingConfig,
    model: &str,
    raw_body: &[u8],
    requested_max_output: Option<u32>,
) -> Quote {
    let (in_rate, out_rate, model_cap) = match pricing.models.get(model) {
        Some(t) => (
            t.input_micro_usd_per_1m,
            t.output_micro_usd_per_1m,
            t.max_output_tokens.unwrap_or(pricing.hard_max_output_tokens),
        ),
        None => (
            pricing.default_input_micro_usd_per_1m,
            pricing.default_output_micro_usd_per_1m,
            pricing.hard_max_output_tokens,
        ),
    };

    let effective_cap = model_cap.min(pricing.hard_max_output_tokens).max(1);
    let clamped_max_output_tokens = requested_max_output
        .unwrap_or(pricing.default_max_output_tokens)
        .clamp(1, effective_cap);

    let estimated_input_tokens = estimate_input_tokens(raw_body);

    // Exact u128 ceiling division in micro-USD (1e-6 USD == 1 TIP-20 6-decimal base unit).
    let raw_numerator = (estimated_input_tokens as u128)
        .saturating_mul(in_rate)
        .saturating_add((clamped_max_output_tokens as u128).saturating_mul(out_rate));
    let base_micro_usd = raw_numerator.div_ceil(1_000_000);
    let with_spread = base_micro_usd
        .saturating_mul(10_000u128.saturating_add(pricing.spread_bps))
        .div_ceil(10_000);
    let amount_base_units = with_spread.max(pricing.min_charge_base_units);

    Quote {
        estimated_input_tokens,
        clamped_max_output_tokens,
        input_micro_usd_per_1m: in_rate,
        output_micro_usd_per_1m: out_rate,
        amount_base_units,
    }
}
