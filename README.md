# `flop-mpp-gateway`

Standalone, single-binary **Tempo Machine Payments Protocol (MPP)** gateway for **FLOP Network** inference (`flop proxy` / FLOP broker).

Exposes MPP-gated (`HTTP 402` `method="tempo"`, `intent="charge"`) OpenAI Chat Completions, OpenAI Responses API, and Anthropic Messages API endpoints compatible with `nanocode` (`nanocode_mpp`) and generic MPP clients, while routing inference to a local `flop proxy` (`http://127.0.0.1:3201`) or FLOP broker.

## Endpoints

| Route (both `/v1/*` and `/mpp/v1/*`) | Auth | Behavior |
|---|---|---|
| `GET /healthz` | Free | Checks FLOP upstream `/v1/models` + Tempo RPC `eth_chainId` |
| `GET /capabilities` | Free | Advertises Tempo chain, accepted TIP-20 tokens, intents, endpoints |
| `GET /v1/models`, `/mpp/v1/models` | Free | Proxies FLOP `/v1/models` enriched with USD pricing & limits |
| `GET /api/auction/models` | Free | Tempo Gateway auction-compatible model offer listing |
| `POST /v1/chat/completions`, `/mpp/v1/chat/completions` | MPP 402 | Passthrough (JSON & SSE) with gateway-clamped `max_tokens` |
| `POST /v1/responses`, `/mpp/v1/responses` | MPP 402 | Bidirectional Responses <-> Chat Completions translator (JSON & SSE, tool calls, `developer -> system`) |
| `POST /v1/messages`, `/mpp/v1/messages` | MPP 402 | Anthropic Messages <-> Chat Completions translator (JSON & SSE) |

## Security & Accounting Invariants (v1)

- **Pre-402 admission & health gate:** Malformed requests, unsupported stateful flags (`store: true`, `previous_response_id`), oversized payloads (`> 2 MiB`), or dead FLOP upstreams fail `400`/`503` *before* minting a `402` challenge.
- **Stateless HMAC-SHA256 challenges + RFC 9530 digest binding:** Zero DB writes on unpaid `402` spam; `challenge.digest = sha-256=:<base64>:` binds exact request bytes so prompt-inflation bait-and-switch fails pre-dispatch.
- **Log-based TIP-20 verification:** Scans finalized (`status == 0x1`) `receipt.logs` emitted strictly by the allowlisted TIP-20 token contract for `TransferWithMemo` (safe for Tempo `0x76` batched DEX autoswap & `MACH_SWAPPER`), verifies exact 32-byte `nanocode_mpp` Attribution v1 memo (`realm` + `challenge.id`, client fingerprint wildcarded), and rejects `TransferBlocked`.
- **Atomic SQLite WAL replay protection:** `BEGIN IMMEDIATE` `INSERT` enforcing `UNIQUE(chain_id, tx_hash, log_index)` and `UNIQUE(challenge_id)` *before* touching FLOP.
- **Post-payment 5xx retry-credit recovery:** If FLOP fails before first byte, transitions the payment to `CREDIT_AVAILABLE` and returns `503` with `Payment-Receipt` + `X-Payment-Retry-Credit`; retrying the identical request + credential completes at zero extra cost.
- **Zero Tempo hot keys:** Receive-only treasury address in v1; FLOP Substrate signer keys remain isolated inside `flop proxy`.

## Quickstart

```bash
# 1. Start local FLOP proxy (separate process holding your FLOP signer)
flop --network testnet proxy --port 3201

# 2. Configure & run flop-mpp-gateway
cp config.example.toml config.toml
cargo run --release -- --config config.toml
```

## Verification

```bash
cargo test --locked
```

## Native FLOP Gateway RFC

See [docs/rfc-native-flop-mpp.md](docs/rfc-native-flop-mpp.md) for the native `flop-labs/network` RFC proposing unified `x402` + Tempo MPP middleware, `flop launch nanocode`, and cross-chain settlement phases.
