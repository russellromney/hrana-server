//! Hrana v2/v3 wire protocol types.
//!
//! Implements the JSON schema for libSQL's HTTP pipeline API.
//! Reference: https://github.com/tursodatabase/libsql/blob/main/docs/HRANA_3_SPEC.md

use base64::Engine;
use rusqlite::types::{ToSqlOutput, Value as SqlValue, ValueRef};
use serde::{Deserialize, Serialize};

// ============================================================================
// Request Types
// ============================================================================

/// Top-level pipeline request body.
#[derive(Debug, Deserialize)]
pub struct PipelineRequest {
    /// Baton from a previous response, or null to open a new stream.
    pub baton: Option<String>,
    /// Ordered list of stream requests to execute.
    pub requests: Vec<StreamRequest>,
}

/// A single request within a pipeline.
#[derive(Debug, Deserialize)]
#[serde(tag = "type")]
pub enum StreamRequest {
    #[serde(rename = "execute")]
    Execute { stmt: HranaStmt },
    #[serde(rename = "batch")]
    Batch { batch: HranaBatch },
    #[serde(rename = "close")]
    Close,
    #[serde(rename = "sequence")]
    Sequence { sql: String },
    #[serde(rename = "describe")]
    Describe { sql: String },
    #[serde(rename = "get_autocommit")]
    GetAutocommit,
}

/// A SQL statement with optional positional and named arguments.
#[derive(Debug, Deserialize)]
pub struct HranaStmt {
    pub sql: String,
    #[serde(default)]
    pub args: Vec<HranaValue>,
    #[serde(default)]
    pub named_args: Vec<HranaNamedArg>,
    /// If false, the server may omit rows from the result. Defaults to true.
    #[serde(default = "default_true")]
    pub want_rows: bool,
}

fn default_true() -> bool {
    true
}

/// A named argument: { "name": "id", "value": { "type": "integer", "value": "42" } }
#[derive(Debug, Deserialize)]
pub struct HranaNamedArg {
    pub name: String,
    pub value: HranaValue,
}

/// A batch of steps with conditional execution.
#[derive(Debug, Deserialize)]
pub struct HranaBatch {
    pub steps: Vec<HranaBatchStep>,
}

/// A single step in a batch: statement + optional condition.
#[derive(Debug, Deserialize)]
pub struct HranaBatchStep {
    pub stmt: HranaStmt,
    #[serde(default)]
    pub condition: Option<BatchCondition>,
}

/// Maximum nesting depth for batch conditions to prevent stack overflow.
pub const MAX_CONDITION_DEPTH: usize = 32;

/// Condition for conditional batch execution.
#[derive(Debug, Deserialize)]
#[serde(tag = "type")]
pub enum BatchCondition {
    /// Execute if step N succeeded.
    #[serde(rename = "ok")]
    Ok { step: usize },
    /// Execute if step N failed.
    #[serde(rename = "error")]
    Error { step: usize },
    /// Negate a condition.
    #[serde(rename = "not")]
    Not { cond: Box<BatchCondition> },
    /// All conditions must be true.
    #[serde(rename = "and")]
    And { conds: Vec<BatchCondition> },
    /// Any condition must be true.
    #[serde(rename = "or")]
    Or { conds: Vec<BatchCondition> },
    /// True if the connection is in autocommit mode (no open transaction).
    #[serde(rename = "is_autocommit")]
    IsAutocommit,
}

impl BatchCondition {
    /// Compute the nesting depth of this condition tree.
    pub fn depth(&self) -> usize {
        match self {
            BatchCondition::Ok { .. }
            | BatchCondition::Error { .. }
            | BatchCondition::IsAutocommit => 1,
            BatchCondition::Not { cond } => 1 + cond.depth(),
            BatchCondition::And { conds } | BatchCondition::Or { conds } => {
                1 + conds.iter().map(|c| c.depth()).max().unwrap_or(0)
            }
        }
    }
}

// ============================================================================
// Hrana Value (typed wire format)
// ============================================================================

/// Hrana value encoding. Integers use string representation to preserve
/// 64-bit precision in JavaScript clients.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type")]
pub enum HranaValue {
    #[serde(rename = "null")]
    Null,
    #[serde(rename = "integer")]
    Integer { value: String },
    #[serde(rename = "float")]
    Float { value: f64 },
    #[serde(rename = "text")]
    Text { value: String },
    #[serde(rename = "blob")]
    Blob { base64: String },
}

// ============================================================================
// Response Types
// ============================================================================

/// Top-level pipeline response body.
#[derive(Debug, Serialize)]
pub struct PipelineResponse {
    /// New baton for the next request, or null if the stream was closed.
    pub baton: Option<String>,
    /// Base URL for sticky routing (always null for single-server).
    pub base_url: Option<String>,
    /// Results corresponding 1:1 with the requests.
    pub results: Vec<StreamResult>,
}

/// Result of a single stream request.
#[derive(Debug, Serialize)]
#[serde(tag = "type")]
pub enum StreamResult {
    #[serde(rename = "ok")]
    Ok { response: StreamResponse },
    #[serde(rename = "error")]
    Error { error: HranaError },
}

/// The response payload inside an "ok" result.
#[derive(Debug, Serialize)]
#[serde(tag = "type")]
pub enum StreamResponse {
    #[serde(rename = "execute")]
    Execute { result: StmtResult },
    #[serde(rename = "batch")]
    Batch { result: BatchResult },
    #[serde(rename = "close")]
    Close,
    #[serde(rename = "sequence")]
    Sequence,
    #[serde(rename = "describe")]
    Describe { result: DescribeResult },
    #[serde(rename = "get_autocommit")]
    GetAutocommit { is_autocommit: bool },
}

/// Result of executing a single statement.
#[derive(Debug, Clone, Serialize)]
pub struct StmtResult {
    pub cols: Vec<ColumnInfo>,
    pub rows: Vec<Vec<HranaValue>>,
    pub affected_row_count: u64,
    pub last_insert_rowid: Option<String>,
    /// Replication index (always null for single-server).
    pub replication_index: Option<String>,
}

/// Column metadata.
#[derive(Debug, Clone, Serialize)]
pub struct ColumnInfo {
    pub name: String,
    /// Declared type of the column, or null for expression columns.
    pub decltype: Option<String>,
}

/// Result of a batch execution.
#[derive(Debug, Serialize)]
pub struct BatchResult {
    /// Result for each step (null if step was skipped or failed).
    pub step_results: Vec<Option<StmtResult>>,
    /// Error for each step (null if step succeeded or was skipped).
    pub step_errors: Vec<Option<HranaError>>,
}

/// Result of a describe request.
#[derive(Debug, Serialize)]
pub struct DescribeResult {
    pub params: Vec<DescribeParam>,
    pub cols: Vec<ColumnInfo>,
    pub is_explain: bool,
    pub is_readonly: bool,
}

/// Parameter metadata from describe.
#[derive(Debug, Serialize)]
pub struct DescribeParam {
    pub name: Option<String>,
}

/// Hrana error with message and code.
#[derive(Debug, Clone, Serialize)]
pub struct HranaError {
    pub message: String,
    pub code: String,
}

// ============================================================================
// Cursor Types (Hrana v3 /v3/cursor endpoint)
// ============================================================================

/// Cursor request body: executes a batch and streams results as NDJSON.
#[derive(Debug, Deserialize)]
pub struct CursorRequest {
    /// Baton from a previous response, or null to open a new stream.
    pub baton: Option<String>,
    /// The batch of steps to execute.
    pub batch: HranaBatch,
}

/// First line of the cursor NDJSON response (stream metadata).
#[derive(Debug, Serialize)]
pub struct CursorRespBody {
    pub baton: Option<String>,
    pub base_url: Option<String>,
}

/// An entry in the cursor NDJSON response stream.
#[derive(Debug, Serialize)]
#[serde(tag = "type")]
pub enum CursorEntry {
    /// Emitted when a batch step starts executing (with column metadata).
    #[serde(rename = "step_begin")]
    StepBegin { step: usize, cols: Vec<ColumnInfo> },
    /// Emitted for each result row.
    #[serde(rename = "row")]
    Row { row: Vec<HranaValue> },
    /// Emitted when a batch step finishes successfully.
    #[serde(rename = "step_end")]
    StepEnd {
        affected_row_count: u64,
        last_insert_rowid: Option<String>,
    },
    /// Emitted when a batch step fails.
    #[serde(rename = "step_error")]
    StepError { step: usize, error: HranaError },
}

// ============================================================================
// Value Conversion: HranaValue <-> rusqlite
// ============================================================================

/// Convert a Hrana value to a rusqlite parameter for binding.
///
/// Returns `Err` if a blob value contains invalid base64.
pub fn hrana_value_to_sql(v: &HranaValue) -> Result<ToSqlOutput<'_>, HranaError> {
    match v {
        HranaValue::Null => Ok(ToSqlOutput::Owned(SqlValue::Null)),
        HranaValue::Integer { value } => {
            if let Ok(i) = value.parse::<i64>() {
                Ok(ToSqlOutput::Owned(SqlValue::Integer(i)))
            } else {
                // Fallback: store as text if it doesn't fit i64
                Ok(ToSqlOutput::Owned(SqlValue::Text(value.clone())))
            }
        }
        HranaValue::Float { value } => Ok(ToSqlOutput::Owned(SqlValue::Real(*value))),
        HranaValue::Text { value } => Ok(ToSqlOutput::Borrowed(ValueRef::Text(value.as_bytes()))),
        HranaValue::Blob { base64: b64 } => {
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(b64)
                .map_err(|_| HranaError {
                    message: "Invalid base64 encoding in blob value".to_string(),
                    code: "INVALID_ARGUMENT".to_string(),
                })?;
            Ok(ToSqlOutput::Owned(SqlValue::Blob(bytes)))
        }
    }
}

/// Convert a rusqlite ValueRef to a Hrana value for the response.
pub fn sql_value_to_hrana(v: ValueRef<'_>) -> HranaValue {
    match v {
        ValueRef::Null => HranaValue::Null,
        ValueRef::Integer(i) => HranaValue::Integer {
            value: i.to_string(),
        },
        ValueRef::Real(f) => HranaValue::Float { value: f },
        ValueRef::Text(bytes) => HranaValue::Text {
            value: String::from_utf8_lossy(bytes).into_owned(),
        },
        ValueRef::Blob(bytes) => HranaValue::Blob {
            base64: base64::engine::general_purpose::STANDARD.encode(bytes),
        },
    }
}

/// Map a rusqlite error to a Hrana error with appropriate code.
///
/// Error messages are sanitized to avoid leaking internal details like file paths.
/// The specific SQL error (constraint, auth, timeout, parse) is preserved.
pub fn map_sql_error(e: &rusqlite::Error) -> HranaError {
    let (message, code) = match e {
        rusqlite::Error::SqliteFailure(ffi_err, detail) => {
            let code = match ffi_err.code {
                rusqlite::ffi::ErrorCode::ConstraintViolation => "CONSTRAINT_VIOLATION",
                rusqlite::ffi::ErrorCode::AuthorizationForStatementDenied => "PERMISSION_DENIED",
                rusqlite::ffi::ErrorCode::OperationInterrupted => "QUERY_TIMEOUT",
                _ => "UNKNOWN",
            };
            let msg = detail
                .as_deref()
                .unwrap_or("SQL execution error")
                .to_string();
            (msg, code)
        }
        rusqlite::Error::SqlInputError { msg, .. } => (msg.clone(), "SQL_PARSE_ERROR"),
        _ => ("SQL execution error".to_string(), "UNKNOWN"),
    };
    HranaError {
        message,
        code: code.to_string(),
    }
}
