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
    #[error("previous execution ended in an ambiguous state requiring reconciliation")]
    DeliveryUnknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CreditOutcome {
    Available { retries_remaining: u32 },
    Exhausted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecoveryReport {
    pub pre_dispatch_credited: usize,
    pub ambiguous_marked_unknown: usize,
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

    fn init(mut conn: Connection) -> Result<Self, LedgerError> {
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
                 execution_token INTEGER NOT NULL DEFAULT 1,
                 retries_remaining INTEGER NOT NULL DEFAULT 0,
                 retry_expires_at INTEGER,
                 channel_id TEXT,
                 cumulative_amount TEXT,
                 created_at INTEGER NOT NULL,
                 updated_at INTEGER NOT NULL,
                 UNIQUE(chain_id, tx_hash, log_index)
             );",
        )?;
        Self::migrate(&mut conn)?;
        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    fn migrate(conn: &mut Connection) -> Result<(), LedgerError> {
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let mut has_exec_token = false;
        {
            let mut stmt = tx.prepare("PRAGMA table_info(payments)")?;
            let cols = stmt.query_map([], |r| r.get::<_, String>(1))?;
            for col in cols {
                if col? == "execution_token" {
                    has_exec_token = true;
                }
            }
        }
        if !has_exec_token {
            tx.execute(
                "ALTER TABLE payments ADD COLUMN execution_token INTEGER NOT NULL DEFAULT 1",
                [],
            )?;
        }
        tx.execute(
            "UPDATE payments
             SET status = 'DELIVERY_UNKNOWN', retries_remaining = 0
             WHERE status = 'EXECUTING'",
            [],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Startup crash recovery:
    /// - Payments crashed BEFORE upstream dispatch (`EXECUTING_PRE_DISPATCH`) are safely restored
    ///   to `CREDIT_AVAILABLE`.
    /// - Payments crashed AFTER upstream dispatch (`DISPATCHED` / `STREAMING`) are moved to
    ///   `DELIVERY_UNKNOWN` for explicit reconciliation rather than blindly re-executing
    ///   potentially billed compute.
    pub fn recover_abandoned_executing(
        &self,
        max_retries: u32,
        retry_credit_ttl_secs: u64,
        now_unix: i64,
    ) -> Result<RecoveryReport, LedgerError> {
        let mut conn = self.conn.lock().expect("ledger mutex poisoned");
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let expires_at = now_unix + retry_credit_ttl_secs as i64;
        let pre_dispatch_credited = tx.execute(
            "UPDATE payments
             SET status = 'CREDIT_AVAILABLE',
                 retries_remaining = CASE WHEN retries_remaining <= 0 THEN ?1 ELSE retries_remaining END,
                 retry_expires_at = COALESCE(retry_expires_at, ?2),
                 updated_at = ?3
             WHERE status = 'EXECUTING_PRE_DISPATCH'",
            params![max_retries as i64, expires_at, now_unix],
        )?;
        let ambiguous_marked_unknown = tx.execute(
            "UPDATE payments
             SET status = 'DELIVERY_UNKNOWN',
                 retries_remaining = 0,
                 updated_at = ?1
             WHERE status IN ('DISPATCHED', 'STREAMING')",
            params![now_unix],
        )?;
        tx.commit()?;
        Ok(RecoveryReport {
            pre_dispatch_credited,
            ambiguous_marked_unknown,
        })
    }

    /// Checks whether a previously verified payment has an active retry credit for the exact
    /// `(challenge_id, request_digest)` and atomically re-claims it with a fresh fenced
    /// `execution_token`. Never steals an active in-flight execution.
    pub fn try_redeem_retry_credit(
        &self,
        challenge_id: &str,
        request_digest: &str,
        now_unix: i64,
    ) -> Result<Option<(String, String, i64)>, LedgerError> {
        let mut conn = self.conn.lock().expect("ledger mutex poisoned");
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        struct PaymentRow {
            status: String,
            stored_digest: String,
            tx_hash: String,
            currency: String,
            execution_token: i64,
            retries_remaining: i64,
            retry_expires_at: Option<i64>,
        }
        let row: Option<PaymentRow> = tx
            .query_row(
                "SELECT status, request_digest, tx_hash, currency, execution_token, retries_remaining, retry_expires_at
                 FROM payments WHERE challenge_id = ?1",
                params![challenge_id],
                |r| {
                    Ok(PaymentRow {
                        status: r.get(0)?,
                        stored_digest: r.get(1)?,
                        tx_hash: r.get(2)?,
                        currency: r.get(3)?,
                        execution_token: r.get(4)?,
                        retries_remaining: r.get(5)?,
                        retry_expires_at: r.get(6)?,
                    })
                },
            )
            .optional()?;

        let Some(PaymentRow {
            status,
            stored_digest,
            tx_hash,
            currency,
            execution_token,
            retries_remaining,
            retry_expires_at,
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
                let next_token = execution_token.saturating_add(1);
                let changed = tx.execute(
                    "UPDATE payments
                     SET status = 'EXECUTING_PRE_DISPATCH',
                         execution_token = ?2,
                         retries_remaining = retries_remaining - 1,
                         updated_at = ?3
                     WHERE challenge_id = ?1 AND status = 'CREDIT_AVAILABLE' AND execution_token = ?4",
                    params![challenge_id, next_token, now_unix, execution_token],
                )?;
                tx.commit()?;
                if changed == 0 {
                    return Err(LedgerError::InFlight);
                }
                Ok(Some((tx_hash, currency, next_token)))
            }
            "EXECUTING_PRE_DISPATCH" | "DISPATCHED" | "STREAMING" => Err(LedgerError::InFlight),
            "DELIVERY_UNKNOWN" => Err(LedgerError::DeliveryUnknown),
            "FAILED_EXHAUSTED" => Err(LedgerError::RetryCreditUnavailable),
            _ => Err(LedgerError::AlreadyUsed),
        }
    }

    /// Atomically claims `(chain_id, tx_hash, log_index)` and `challenge_id` BEFORE any upstream
    /// FLOP call, returning the fenced `execution_token` (`1`).
    pub fn claim_fresh_payment(&self, claim: &PaymentClaim) -> Result<i64, LedgerError> {
        let mut conn = self.conn.lock().expect("ledger mutex poisoned");
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;

        let inserted = tx.execute(
            "INSERT OR IGNORE INTO payments (
                chain_id, tx_hash, log_index, challenge_id, request_digest,
                currency, amount_base_units, payer, status, execution_token,
                retries_remaining, retry_expires_at, created_at, updated_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 'EXECUTING_PRE_DISPATCH', 1, 0, NULL, ?9, ?9)",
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
        Ok(1)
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

    pub fn mark_dispatched(
        &self,
        challenge_id: &str,
        execution_token: i64,
        now_unix: i64,
    ) -> Result<bool, LedgerError> {
        let conn = self.conn.lock().expect("ledger mutex poisoned");
        let n = conn.execute(
            "UPDATE payments SET status = 'DISPATCHED', updated_at = ?3
             WHERE challenge_id = ?1 AND execution_token = ?2 AND status = 'EXECUTING_PRE_DISPATCH'",
            params![challenge_id, execution_token, now_unix],
        )?;
        Ok(n == 1)
    }

    pub fn mark_streaming(
        &self,
        challenge_id: &str,
        execution_token: i64,
        now_unix: i64,
    ) -> Result<bool, LedgerError> {
        let conn = self.conn.lock().expect("ledger mutex poisoned");
        let n = conn.execute(
            "UPDATE payments SET status = 'STREAMING', updated_at = ?3
             WHERE challenge_id = ?1 AND execution_token = ?2 AND status = 'DISPATCHED'",
            params![challenge_id, execution_token, now_unix],
        )?;
        Ok(n == 1)
    }

    pub fn mark_succeeded(
        &self,
        challenge_id: &str,
        execution_token: i64,
        now_unix: i64,
    ) -> Result<bool, LedgerError> {
        let conn = self.conn.lock().expect("ledger mutex poisoned");
        let n = conn.execute(
            "UPDATE payments SET status = 'SUCCEEDED', retries_remaining = 0, updated_at = ?3
             WHERE challenge_id = ?1 AND execution_token = ?2",
            params![challenge_id, execution_token, now_unix],
        )?;
        Ok(n == 1)
    }

    pub fn mark_partial_failure(
        &self,
        challenge_id: &str,
        execution_token: i64,
        now_unix: i64,
    ) -> Result<bool, LedgerError> {
        let conn = self.conn.lock().expect("ledger mutex poisoned");
        let n = conn.execute(
            "UPDATE payments SET status = 'PARTIAL_FAILURE', retries_remaining = 0, updated_at = ?3
             WHERE challenge_id = ?1 AND execution_token = ?2",
            params![challenge_id, execution_token, now_unix],
        )?;
        Ok(n == 1)
    }

    /// Transitions a failed pre-output execution to `CREDIT_AVAILABLE` if retry allowance remains
    /// and has not expired, or `FAILED_EXHAUSTED` otherwise. Fenced by `execution_token`.
    pub fn mark_credit_available(
        &self,
        challenge_id: &str,
        execution_token: i64,
        max_retries: u32,
        retry_expires_at: i64,
        now_unix: i64,
    ) -> Result<CreditOutcome, LedgerError> {
        let mut conn = self.conn.lock().expect("ledger mutex poisoned");
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let row: Option<(i64, Option<i64>)> = tx
            .query_row(
                "SELECT retries_remaining, retry_expires_at
                 FROM payments
                 WHERE challenge_id = ?1 AND execution_token = ?2",
                params![challenge_id, execution_token],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;

        let Some((current_retries, current_exp)) = row else {
            tx.commit()?;
            return Ok(CreditOutcome::Exhausted);
        };

        let (next_retries, next_exp) = match current_exp {
            None => (max_retries as i64, retry_expires_at),
            Some(exp) => (current_retries, exp),
        };

        if next_retries > 0 && now_unix <= next_exp {
            tx.execute(
                "UPDATE payments
                 SET status = 'CREDIT_AVAILABLE',
                     retries_remaining = ?3,
                     retry_expires_at = ?4,
                     updated_at = ?5
                 WHERE challenge_id = ?1 AND execution_token = ?2",
                params![challenge_id, execution_token, next_retries, next_exp, now_unix],
            )?;
            tx.commit()?;
            Ok(CreditOutcome::Available {
                retries_remaining: next_retries as u32,
            })
        } else {
            tx.execute(
                "UPDATE payments
                 SET status = 'FAILED_EXHAUSTED',
                     retries_remaining = 0,
                     updated_at = ?3
                 WHERE challenge_id = ?1 AND execution_token = ?2",
                params![challenge_id, execution_token, now_unix],
            )?;
            tx.commit()?;
            Ok(CreditOutcome::Exhausted)
        }
    }
}
