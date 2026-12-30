use std::path::Path;
use std::sync::Mutex;

use rusqlite::{params, Connection, OptionalExtension};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum LedgerError {
    #[error("sqlite error: {0}")]
    Sql(#[from] rusqlite::Error),
    #[error("payment already consumed")]
    AlreadyUsed,
    #[error("payment is currently in flight")]
    InFlight,
    #[error("retry credit exhausted or expired")]
    RetryCreditUnavailable,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClaimOutcome {
    ClaimedFresh,
    RedeemedRetryCredit { tx_hash: String, currency: String },
}

#[derive(Debug, Clone)]
pub struct PaymentClaim {
    pub chain_id: u64,
    pub tx_hash: String,
    pub log_index: u64,
    pub challenge_id: String,
    pub request_digest: String,
    pub currency: String,
    pub amount_base_units: u128,
    pub payer: Option<String>,
    pub now_unix: i64,
}

pub struct PaymentLedger {
    conn: Mutex<Connection>,
}

impl PaymentLedger {
    pub fn open(path: &Path) -> Result<Self, LedgerError> {
        let conn = Connection::open(path)?;
        Self::init(conn)
    }

    pub fn open_in_memory() -> Result<Self, LedgerError> {
        let conn = Connection::open_in_memory()?;
        Self::init(conn)
    }

    fn init(conn: Connection) -> Result<Self, LedgerError> {
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = FULL;
             PRAGMA busy_timeout = 5000;
             CREATE TABLE IF NOT EXISTS payments (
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
             );",
        )?;
        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    /// Startup crash recovery: transitions any abandoned `EXECUTING` claims left behind by an
    /// unclean shutdown into `CREDIT_AVAILABLE` so customers are never trapped in
    /// `payment_in_flight` forever.
    pub fn recover_abandoned_executing(
        &self,
        max_retries: u32,
        retry_credit_ttl_secs: u64,
        now_unix: i64,
    ) -> Result<usize, LedgerError> {
        let mut conn = self.conn.lock().expect("ledger mutex poisoned");
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let expires_at = now_unix + retry_credit_ttl_secs as i64;
        let updated = tx.execute(
            "UPDATE payments
             SET status = 'CREDIT_AVAILABLE',
                 retries_remaining = CASE WHEN retries_remaining <= 0 THEN ?1 ELSE retries_remaining END,
                 retry_expires_at = COALESCE(retry_expires_at, ?2),
                 updated_at = ?3
             WHERE status = 'EXECUTING'",
            params![max_retries as i64, expires_at, now_unix],
        )?;
        tx.commit()?;
        Ok(updated)
    }

    /// Checks whether a previously verified payment has an active retry credit for the exact
    /// `(challenge_id, request_digest)` and atomically re-claims it for upstream execution.
    pub fn try_redeem_retry_credit(
        &self,
        challenge_id: &str,
        request_digest: &str,
        now_unix: i64,
    ) -> Result<Option<(String, String)>, LedgerError> {
        let mut conn = self.conn.lock().expect("ledger mutex poisoned");
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        struct PaymentRow {
            status: String,
            stored_digest: String,
            tx_hash: String,
            currency: String,
            retries_remaining: i64,
            retry_expires_at: Option<i64>,
            updated_at: i64,
        }
        let row: Option<PaymentRow> = tx
            .query_row(
                "SELECT status, request_digest, tx_hash, currency, retries_remaining, retry_expires_at, updated_at
                 FROM payments WHERE challenge_id = ?1",
                params![challenge_id],
                |r| {
                    Ok(PaymentRow {
                        status: r.get(0)?,
                        stored_digest: r.get(1)?,
                        tx_hash: r.get(2)?,
                        currency: r.get(3)?,
                        retries_remaining: r.get(4)?,
                        retry_expires_at: r.get(5)?,
                        updated_at: r.get(6)?,
                    })
                },
            )
            .optional()?;

        let Some(PaymentRow {
            status,
            stored_digest,
            tx_hash,
            currency,
            retries_remaining,
            retry_expires_at,
            updated_at,
        }) = row
        else {
            tx.commit()?;
            return Ok(None);
        };

        if stored_digest != request_digest {
            return Err(LedgerError::AlreadyUsed);
        }
        match status.as_str() {
            "CREDIT_AVAILABLE" => {
                let expired = retry_expires_at.is_some_and(|exp| now_unix > exp);
                if retries_remaining <= 0 || expired {
                    return Err(LedgerError::RetryCreditUnavailable);
                }
                tx.execute(
                    "UPDATE payments
                     SET status = 'EXECUTING',
                         retries_remaining = retries_remaining - 1,
                         updated_at = ?2
                     WHERE challenge_id = ?1 AND status = 'CREDIT_AVAILABLE'",
                    params![challenge_id, now_unix],
                )?;
                tx.commit()?;
                Ok(Some((tx_hash, currency)))
            }
            // Lease timeout safety net: if an in-flight execution stalls past 600s without a
            // terminal update, allow safe single-flight re-claim rather than wedging forever.
            "EXECUTING" if now_unix.saturating_sub(updated_at) >= 600 => {
                tx.execute(
                    "UPDATE payments
                     SET updated_at = ?2
                     WHERE challenge_id = ?1 AND status = 'EXECUTING'",
                    params![challenge_id, now_unix],
                )?;
                tx.commit()?;
                Ok(Some((tx_hash, currency)))
            }
            "EXECUTING" => Err(LedgerError::InFlight),
            _ => Err(LedgerError::AlreadyUsed),
        }
    }

    /// Atomically claims `(chain_id, tx_hash, log_index)` and `challenge_id` BEFORE any upstream
    /// FLOP call. Concurrent requests racing with the same tx hash serialize on `BEGIN IMMEDIATE`
    /// and strictly one succeeds.
    pub fn claim_fresh_payment(&self, claim: &PaymentClaim) -> Result<(), LedgerError> {
        let mut conn = self.conn.lock().expect("ledger mutex poisoned");
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;

        let inserted = tx.execute(
            "INSERT OR IGNORE INTO payments (
                chain_id, tx_hash, log_index, challenge_id, request_digest,
                currency, amount_base_units, payer, status, retries_remaining,
                retry_expires_at, created_at, updated_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 'EXECUTING', 0, NULL, ?9, ?9)",
            params![
                claim.chain_id as i64,
                claim.tx_hash.to_ascii_lowercase(),
                claim.log_index as i64,
                claim.challenge_id,
                claim.request_digest,
                claim.currency.to_ascii_lowercase(),
                claim.amount_base_units.to_string(),
                claim.payer.as_deref(),
                claim.now_unix,
            ],
        )?;
        tx.commit()?;
        if inserted == 0 {
            return Err(LedgerError::AlreadyUsed);
        }
        Ok(())
    }

    pub fn is_tx_already_consumed(&self, chain_id: u64, tx_hash: &str) -> Result<bool, LedgerError> {
        let conn = self.conn.lock().expect("ledger mutex poisoned");
        let exists: Option<i64> = conn
            .query_row(
                "SELECT 1 FROM payments WHERE chain_id = ?1 AND tx_hash = ?2 LIMIT 1",
                params![chain_id as i64, tx_hash.to_ascii_lowercase()],
                |r| r.get(0),
            )
            .optional()?;
        Ok(exists.is_some())
    }

    pub fn mark_succeeded(&self, challenge_id: &str, now_unix: i64) -> Result<(), LedgerError> {
        let conn = self.conn.lock().expect("ledger mutex poisoned");
        conn.execute(
            "UPDATE payments SET status = 'SUCCEEDED', retries_remaining = 0, updated_at = ?2 WHERE challenge_id = ?1",
            params![challenge_id, now_unix],
        )?;
        Ok(())
    }

    pub fn mark_partial_failure(&self, challenge_id: &str, now_unix: i64) -> Result<(), LedgerError> {
        let conn = self.conn.lock().expect("ledger mutex poisoned");
        conn.execute(
            "UPDATE payments SET status = 'PARTIAL_FAILURE', retries_remaining = 0, updated_at = ?2 WHERE challenge_id = ?1",
            params![challenge_id, now_unix],
        )?;
        Ok(())
    }

    pub fn mark_credit_available(
        &self,
        challenge_id: &str,
        max_retries: u32,
        retry_expires_at: i64,
        now_unix: i64,
    ) -> Result<(), LedgerError> {
        let conn = self.conn.lock().expect("ledger mutex poisoned");
        conn.execute(
            "UPDATE payments
             SET status = 'CREDIT_AVAILABLE',
                 retries_remaining = CASE WHEN retries_remaining = 0 AND retry_expires_at IS NULL THEN ?2 ELSE retries_remaining END,
                 retry_expires_at = COALESCE(retry_expires_at, ?3),
                 updated_at = ?4
             WHERE challenge_id = ?1",
            params![challenge_id, max_retries as i64, retry_expires_at, now_unix],
        )?;
        Ok(())
    }
}
