//! Hrana session manager for baton-based stream state.
//!
//! Each session maps a baton token to a cached SQLite connection + optional
//! query timer, enabling transaction state to persist across HTTP requests.

use crate::backend::{HranaConfig, QueryTimer};
use rand::Rng;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tracing::debug;

/// State associated with a Hrana stream.
struct HranaSession {
    database_id: String,
    conn: Arc<Mutex<rusqlite::Connection>>,
    query_timer: Option<QueryTimer>,
    last_used: Instant,
}

/// Manages Hrana sessions keyed by baton tokens.
///
/// Thread-safe via interior Mutex. Each pipeline/cursor request either
/// creates a new session or rotates an existing baton.
pub struct SessionManager {
    sessions: Mutex<HashMap<String, HranaSession>>,
    session_ttl: Duration,
}

impl SessionManager {
    pub fn new(config: &HranaConfig) -> Self {
        Self {
            sessions: Mutex::new(HashMap::new()),
            session_ttl: config.session_ttl,
        }
    }

    /// Create a new session, returning its baton.
    pub fn create(
        &self,
        database_id: String,
        conn: Arc<Mutex<rusqlite::Connection>>,
        query_timer: Option<QueryTimer>,
    ) -> String {
        let baton = generate_baton();
        let session = HranaSession {
            database_id,
            conn,
            query_timer,
            last_used: Instant::now(),
        };
        self.sessions.lock().unwrap().insert(baton.clone(), session);
        baton
    }

    /// Consume a baton, verify ownership and TTL, issue a new baton.
    ///
    /// Returns `Some((new_baton, conn, query_timer))` on success.
    /// Returns `None` if the baton is invalid, expired, or belongs to a different database.
    pub fn rotate(
        &self,
        baton: &str,
        database_id: &str,
    ) -> Option<(String, Arc<Mutex<rusqlite::Connection>>, Option<QueryTimer>)> {
        let mut sessions = self.sessions.lock().unwrap();
        let session = sessions.remove(baton)?;

        // Verify ownership and TTL
        if session.database_id != database_id || session.last_used.elapsed() > self.session_ttl {
            // Clean up any open transaction before dropping the connection
            if let Ok(conn) = session.conn.lock() {
                if !conn.is_autocommit() {
                    debug!(
                        "Rolling back transaction on rejected baton for database {}",
                        session.database_id
                    );
                    conn.execute_batch("ROLLBACK").ok();
                }
            }
            return None;
        }

        let conn = session.conn.clone();
        let timer = session.query_timer.clone();

        // Issue new baton (old one is consumed)
        let new_baton = generate_baton();
        sessions.insert(
            new_baton.clone(),
            HranaSession {
                last_used: Instant::now(),
                ..session
            },
        );

        Some((new_baton, conn, timer))
    }

    /// Remove a session by baton (stream close).
    /// Issues ROLLBACK if the connection has an open transaction.
    pub fn close(&self, baton: &str) {
        if let Some(session) = self.sessions.lock().unwrap().remove(baton) {
            if let Ok(conn) = session.conn.lock() {
                if !conn.is_autocommit() {
                    debug!(
                        "Rolling back transaction on stream close for database {}",
                        session.database_id
                    );
                    conn.execute_batch("ROLLBACK").ok();
                }
            }
        }
    }

    /// Remove expired sessions. Issues ROLLBACK on connections with open transactions.
    /// Returns number of sessions cleaned up.
    pub fn cleanup_expired(&self) -> usize {
        let mut sessions = self.sessions.lock().unwrap();
        let before = sessions.len();
        let ttl = self.session_ttl;

        sessions.retain(|_baton, session| {
            if session.last_used.elapsed() <= ttl {
                return true; // keep
            }
            // Expired: clean up any open transaction
            if let Ok(conn) = session.conn.lock() {
                if !conn.is_autocommit() {
                    debug!(
                        "Rolling back abandoned transaction for database {}",
                        session.database_id
                    );
                    conn.execute_batch("ROLLBACK").ok();
                }
            }
            false // remove
        });

        before - sessions.len()
    }

    /// Returns the number of active sessions.
    pub fn session_count(&self) -> usize {
        self.sessions.lock().unwrap().len()
    }
}

/// Generate a cryptographically random baton (32 bytes, hex-encoded = 64 chars).
fn generate_baton() -> String {
    let bytes: [u8; 32] = rand::thread_rng().gen();
    hex::encode(bytes)
}
