//! HranaBackend trait and supporting types.
//!
//! Consumers implement `HranaBackend` to plug their authentication, connection
//! management, and write policy into the hrana protocol handler.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::types::HranaError;

// ============================================================================
// Query Timer (rusqlite progress handler timeout)
// ============================================================================

/// State for per-query timeout enforcement via rusqlite progress handler.
#[derive(Debug)]
pub struct QueryTimerState {
    pub start: Instant,
    pub timeout: Duration,
}

/// Timer for SQL query timeout enforcement.
/// Reset before each query; progress handler checks elapsed time.
pub type QueryTimer = Arc<Mutex<QueryTimerState>>;

/// Reset the query timer before executing a new query.
/// Preserves the existing timeout duration.
pub fn reset_query_timer(timer: &QueryTimer) {
    timer.lock().unwrap().start = Instant::now();
}

/// Reset the query timer with a specific timeout for this query.
pub fn reset_query_timer_with_timeout(timer: &QueryTimer, timeout: Duration) {
    let mut state = timer.lock().unwrap();
    state.start = Instant::now();
    state.timeout = timeout;
}

/// Set up a rusqlite progress handler that interrupts queries exceeding the timeout.
///
/// Returns a `QueryTimer` that must be reset (via `reset_query_timer`) before
/// each query to ensure the timeout applies per-query, not per-connection.
///
/// The progress handler fires every 10,000 SQLite VM instructions.
pub fn apply_query_timeout(conn: &rusqlite::Connection, timeout: Duration) -> QueryTimer {
    let timer: QueryTimer = Arc::new(Mutex::new(QueryTimerState {
        start: Instant::now(),
        timeout,
    }));
    let timer_clone = timer.clone();
    conn.progress_handler(
        10_000,
        Some(move || {
            let state = timer_clone.lock().unwrap();
            state.start.elapsed() > state.timeout
        }),
    );
    timer
}

// ============================================================================
// Connection Info
// ============================================================================

/// A database connection with optional query timeout.
pub struct ConnectionInfo {
    /// The rusqlite connection, behind Arc<Mutex> for shared ownership.
    pub conn: Arc<Mutex<rusqlite::Connection>>,
    /// Optional query timer for timeout enforcement.
    /// If None, no per-query timeout is applied.
    pub query_timer: Option<QueryTimer>,
}

// ============================================================================
// Request Stats
// ============================================================================

/// Usage statistics for a completed request.
pub struct RequestStats {
    /// Approximate bytes in the request body.
    pub request_bytes: u64,
    /// Approximate bytes in the response body.
    pub response_bytes: u64,
}

// ============================================================================
// HranaBackend Trait
// ============================================================================

/// Backend trait that consumers implement to integrate hrana protocol handling.
///
/// All methods are synchronous. For async connection pooling, consumers can
/// block_on or pre-resolve connections before calling the pipeline handler.
pub trait HranaBackend: Send + Sync {
    /// Authenticate a bearer token, returning the database identifier.
    ///
    /// Called once per pipeline/cursor request. The returned string identifies
    /// which database to operate on and is passed to `connection()` and
    /// `is_writable()`.
    fn authenticate(&self, token: &str) -> Result<String, HranaError>;

    /// Get a connection for the given database.
    ///
    /// For new sessions (no baton), this is called to create a fresh connection.
    /// The connection is then cached in the SessionManager for baton-based
    /// session continuity.
    fn connection(&self, database_id: &str) -> Result<ConnectionInfo, HranaError>;

    /// Whether write operations are allowed on this database.
    ///
    /// If false, pipelines containing mutations (INSERT, UPDATE, DELETE, etc.)
    /// are rejected before execution.
    fn is_writable(&self, database_id: &str) -> bool;

    /// Called after each pipeline/cursor request completes.
    ///
    /// Use for usage tracking, billing, metrics, etc.
    fn on_request_complete(&self, _database_id: &str, _stats: &RequestStats) {}
}

// ============================================================================
// Pipeline Error (pre-execution failures)
// ============================================================================

/// Errors that abort the entire pipeline/cursor request.
///
/// These map to HTTP error responses. Per-statement errors within a pipeline
/// are returned inside `StreamResult::Error` instead.
#[derive(Debug)]
pub enum PipelineError {
    /// Authentication failed (HTTP 401).
    Unauthorized(String),
    /// Request is malformed or exceeds limits (HTTP 400).
    BadRequest(String),
    /// Internal error — connection failed, mutex poisoned, etc. (HTTP 500).
    Internal(String),
    /// Write operations rejected on a read-only replica (HTTP 403).
    ReadOnly(String),
}

impl std::fmt::Display for PipelineError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PipelineError::Unauthorized(msg) => write!(f, "Unauthorized: {msg}"),
            PipelineError::BadRequest(msg) => write!(f, "Bad request: {msg}"),
            PipelineError::Internal(msg) => write!(f, "Internal error: {msg}"),
            PipelineError::ReadOnly(msg) => write!(f, "Read-only: {msg}"),
        }
    }
}

impl std::error::Error for PipelineError {}

// ============================================================================
// Hrana Config
// ============================================================================

/// Configuration for the hrana protocol handler.
pub struct HranaConfig {
    /// Per-query timeout. Default: 5 seconds.
    pub query_timeout: Duration,
    /// Maximum number of requests in a single pipeline. Default: 256.
    pub max_pipeline_requests: usize,
    /// Maximum number of steps in a single batch. Default: 256.
    pub max_batch_steps: usize,
    /// Maximum SQL string length in bytes. Default: 1 MB.
    pub max_sql_length: usize,
    /// Session idle timeout before baton expires. Default: 10 seconds.
    pub session_ttl: Duration,
}

impl Default for HranaConfig {
    fn default() -> Self {
        Self {
            query_timeout: Duration::from_secs(5),
            max_pipeline_requests: 256,
            max_batch_steps: 256,
            max_sql_length: 1_000_000,
            session_ttl: Duration::from_secs(10),
        }
    }
}
