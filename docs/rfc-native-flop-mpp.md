# RFC: Native Tempo Machine Payments Protocol (MPP) Support in FLOP Gateway & `flop launch`

**Target repository:** `flop-labs/network` (Feature Proposal / RFC)  
**Reference implementation:** `flop-mpp-gateway` (standalone Rust adapter, MIT/Apache-2.0)

---

## 1. Motivation

FLOP Network provides decentralized, TEE-verified GPU inference settled via Substrate `ComputeChannel` escrows and already invests in HTTP 402 micropayments (`flop x402`). Meanwhile, autonomous coding agents such as `nanocode` (`nanocodexyz/nanocode`) and Tempo-wallet agents natively pay external inference providers via **Tempo MPP (Machine Payments Protocol)** — for example, Boundless (`https://api.inference.boundless.network/mpp/v1`) is already a built-in keyless provider (`tempo/boundless/<model>`) funded directly from Tempo wallets (`USDC`, `OUSD`, `USDT0`, `MACH`), and Tempo Gateway (`gateway.tempo-dev.workers.dev`) aggregates providers via `/api/auction/models`.

Tempo is a **payment rail and aggregator**, not a GPU network; FLOP is **decentralized inference supply**. They are complementary. Adding native Tempo MPP support alongside `x402` lets any Tempo-wallet agent purchase FLOP inference with zero API-key onboarding or faucet friction.

---

## 2. Proposed Architecture

### 2.1 Shared HTTP-402 Metering & Multi-Rail `PaymentGate`
Rather than duplicating admission, token estimation, or miner routing, factor FLOP's existing HTTP-402 boundary (`@flop-labs/gateway-core`) into a payment-rail-agnostic `PaymentGate` placed **after** request validation and FLOP v2 turn admission (so invalid turns, oversized `> 2 MiB` payloads, or unsupported features still fail `400`/`413` unpaid):

```
Inbound Request (/v1/* or /mpp/v1/*)
  -> 1. FLOP Turn Admission & Output Cap Clamping (400/413 unpaid)
  -> 2. Unified Metering & Pricing Engine (G_n / token upper-bound -> USD micro-units)
  -> 3. PaymentGate (Rail Dispatch):
        ├─ X402Rail       (existing `flop x402`, unchanged)
        └─ TempoMppRail   (`WWW-Authenticate: Payment method="tempo"`, `intent="charge"|"session"`)
  -> 4. Atomic Job & Replay Ledger (one payment -> one bounded inference job; retry-credit on 5xx)
  -> 5. FLOP ComputeChannel / Miner Execution & SSE Delivery
```

- **Protocol coexistence:** On unauthenticated requests, inspect `Accept-Payment` (or path prefix `/mpp/v1/*`) and emit `WWW-Authenticate: Payment` alongside or instead of `x402` headers. If a request presents both credential schemes, reject with `400` before settlement so no request can double-settle.
- **Wire parity with `nanocode_mpp`:**
  - Omit `header="Payment-Authorization"` in `WWW-Authenticate` challenges (defaulting to `Authorization: Payment`), while accepting both `Authorization` and `Payment-Authorization` inbound.
  - Verify finalized TIP-20 `TransferWithMemo` logs emitted strictly by the configured TIP-20 token contract (safe for Tempo batched `0x76` DEX autoswap & `MACH_SWAPPER` transactions), checking the 32-byte MPP Attribution v1 memo (`keccak256("mpp")[..4] || 0x01 || keccak256(realm)[..10] || <client_fp> || keccak256(challenge_id)[..7]`) and rejecting `TransferBlocked`.
  - Handle minimal preconnect probes (`{"model":"<id>"}`) by returning `402` so challenge pre-warming succeeds.

### 2.2 Phased Intent Rollout
- **Phase 1 (`intent="charge"`):** Per-request TIP-20 settlement on Tempo Moderato (`42431`, `PATH_USD`/`MACH`) and Mainnet (`4217`, `USDC`/`OUSD`/`USDT0`/`MACH`) with worst-case bounded pre-quoting over server-clamped `max_output_tokens`, RFC 9530 `sha-256` request-digest binding, and atomic replay protection (`UNIQUE(chain_id, tx_hash, log_index)`).
- **Phase 2 (`intent="session"`):** Integrate Tempo TIP-1034 `TIP20ChannelReserve` escrow channels (`open`/`voucher`/`topUp`/`close`), off-chain EIP-712 cumulative voucher verification, mid-stream `event: payment-need-voucher` SSE metering (reusing FLOP's `agent-sse` token accounting), and `flop mpp settle` alongside `flop x402 settle`.

### 2.3 Cross-Chain Settlement (Tempo Stablecoins <-> FLOP Miners)
Tempo and FLOP are distinct settlement chains — no trustless cross-chain atomicity is claimed:
- **Phase 1 (Gateway Treasury Pool — zero consensus changes):** FLOP broker/gateway operators accept Tempo TIP-20 stablecoins into their Tempo treasury and fund existing Substrate `ComputeChannel` escrows (`LongSession`) in `$FLOP` to pay miners (`85%`) and validators (`15%`), pricing a transparent FX/rebalancing spread.
- **Phase 2 (Optional Atomic Miner Splits):** Miners may optionally publish an EVM payout address in on-chain metadata. The gateway populates Tempo MPP `methodDetails.splits` so each `0x76` charge atomically splits `85%` stablecoin directly to the serving miner and `15%` to the protocol/validator vault, binding the FLOP settlement/TOPLOC reference into `Payment-Receipt` extensions.

### 2.4 Native API Dialects, CLI & Discovery
1. **Native `/v1/responses` & `/v1/messages`:** Expose `/mpp/v1/{models,responses,chat/completions,messages}` so `nanocode` (Responses & Messages harnesses), Claude Code, and OpenAI SDKs work without external translation proxies.
2. **`flop launch nanocode`:**
   - `flop launch nanocode --pay wallet|agent-key|api-key`: reuses `@flop-labs/cli`'s local loopback proxy and launches `nc --base-url <proxy>/v1 --api-format openai-responses`.
   - `flop launch nanocode --pay tempo [--gateway https://broker.flop.network/mpp/v1]`: runs `nc` directly against FLOP's MPP endpoint using the user's Tempo wallet.
3. **Ecosystem Distribution:**
   - Publish `https://broker.flop.network/mpp/v1/models` with USD per-1M token `pricing` and TEE attestation metadata, enabling a lightweight upstream `Route::Flop` (`tempo/flop/<model>`) in `nanocode` alongside Boundless.
   - Expose `GET /api/auction/models` matching Tempo Gateway's offer schema so FLOP capacity can compete in Tempo's agent inference auction.

---

## 3. Reference Implementation & Verification

To validate the wire contract before any `flop-core` changes, we built **`flop-mpp-gateway`** — a standalone, zero-runtime-dependency Rust gateway that sits directly in front of `flop proxy` (`http://127.0.0.1:3201`) or the FLOP broker:
- Full `method="tempo", intent="charge"` pull & push verification with byte-exact `nanocode_mpp` Attribution v1 memo checking and SQLite WAL atomic replay protection.
- Full bidirectional `/v1/responses` <-> `/v1/chat/completions` and `/v1/messages` <-> `/v1/chat/completions` JSON + incremental SSE translation (`developer -> system`, `max_output_tokens` clamping, tool calling).
- Pre-402 admission & health gate + post-payment upstream 5xx idempotent retry-credit recovery.
- Deterministic test suite covering wire compatibility, batched autoswap receipts, `TransferBlocked` rejection, digest-mismatch bait-and-switch, and 16-way concurrent replay races.

---

## 4. Open Questions for FLOP Maintainers
1. Should Tempo-paid broker/gateway traffic earn Testnet Agent Vouchers (unlike free broker API keys)?
2. Which FLOP broker endpoints expose stable `Idempotency-Key` and execution-status lookup semantics for crash-safe reconciliation?
3. Are there plans to publish a standalone Rust/TS `ComputeChannel` client crate so third-party MPP gateways can settle directly with miners without a `flop proxy` sidecar?
