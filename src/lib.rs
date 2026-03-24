//! Rust-native embeddable hrana (libSQL HTTP pipeline) server.
//!
//! Implements the [hrana v2/v3 protocol](https://github.com/tursodatabase/libsql/blob/main/docs/HRANA_3_SPEC.md)
//! as a library. Consumers implement the [`HranaBackend`] trait to provide
//! authentication, connection management, and write policy, then call
//! [`handle_pipeline`] and [`handle_cursor`] from their HTTP handlers.
//!
//! # Example
//!
//! ```rust,no_run
//! use hrana_server::*;
//! use std::sync::{Arc, Mutex};
//!
//! struct MyBackend;
//!
//! impl HranaBackend for MyBackend {
//!     fn authenticate(&self, token: &str) -> Result<String, HranaError> {
//!         Ok("my-db".to_string())
//!     }
//!     fn connection(&self, _db_id: &str) -> Result<ConnectionInfo, HranaError> {
//!         let conn = rusqlite::Connection::open_in_memory()
//!             .map_err(|e| HranaError { message: e.to_string(), code: "INTERNAL".into() })?;
//!         Ok(ConnectionInfo {
//!             conn: Arc::new(Mutex::new(conn)),
//!             query_timer: None,
//!         })
//!     }
//!     fn is_writable(&self, _db_id: &str) -> bool { true }
//! }
//! ```

pub mod backend;
pub mod cursor;
pub mod execute;
pub mod pipeline;
pub mod session;
pub mod types;
pub mod validate;

// Re-export primary API surface
pub use backend::{
    apply_query_timeout, ConnectionInfo, HranaBackend, HranaConfig, PipelineError, QueryTimer,
    QueryTimerState, RequestStats,
};
pub use cursor::{handle_cursor, CursorResponse};
pub use pipeline::handle_pipeline;
pub use session::SessionManager;
pub use types::{
    BatchCondition, BatchResult, ColumnInfo, CursorEntry, CursorRequest, CursorRespBody,
    DescribeParam, DescribeResult, HranaBatch, HranaBatchStep, HranaError, HranaNamedArg,
    HranaStmt, HranaValue, PipelineRequest, PipelineResponse, StmtResult, StreamRequest,
    StreamResponse, StreamResult,
};
pub use validate::{is_sql_mutation, stream_request_has_mutation};
