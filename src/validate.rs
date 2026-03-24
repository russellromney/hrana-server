//! Request validation and SQL mutation detection.

use crate::backend::{HranaConfig, PipelineError};
use crate::types::{HranaBatch, StreamRequest, MAX_CONDITION_DEPTH};

/// Returns true if the SQL statement is a write operation.
///
/// Handles leading `--` line comments and `/* block comments */` before the
/// first keyword. Does not handle nested block comments.
pub fn is_sql_mutation(sql: &str) -> bool {
    let cmd = first_keyword(sql);
    matches!(
        cmd.as_str(),
        "INSERT"
            | "UPDATE"
            | "DELETE"
            | "CREATE"
            | "DROP"
            | "ALTER"
            | "REPLACE"
            | "VACUUM"
            | "REINDEX"
            | "ATTACH"
            | "DETACH"
    )
}

/// Extract the first SQL keyword, skipping leading whitespace, `--` line
/// comments, and `/* block comments */`.
fn first_keyword(sql: &str) -> String {
    let mut s = sql;
    loop {
        s = s.trim_start();
        if s.starts_with("--") {
            // Skip to end of line
            s = match s.find('\n') {
                Some(pos) => &s[pos + 1..],
                None => return String::new(),
            };
        } else if s.starts_with("/*") {
            // Skip to end of block comment
            s = match s.find("*/") {
                Some(pos) => &s[pos + 2..],
                None => return String::new(),
            };
        } else {
            break;
        }
    }
    s.split_whitespace()
        .next()
        .unwrap_or("")
        .to_uppercase()
}

/// Check if a stream request contains a write operation.
pub fn stream_request_has_mutation(req: &StreamRequest) -> bool {
    match req {
        StreamRequest::Execute { stmt } => is_sql_mutation(&stmt.sql),
        StreamRequest::Batch { batch } => batch.steps.iter().any(|s| is_sql_mutation(&s.stmt.sql)),
        StreamRequest::Sequence { sql } => is_sql_mutation(sql),
        StreamRequest::Close
        | StreamRequest::Describe { .. }
        | StreamRequest::GetAutocommit => false,
    }
}

/// Validate a pipeline request against configured limits.
pub fn validate_pipeline(
    requests: &[StreamRequest],
    config: &HranaConfig,
) -> Result<(), PipelineError> {
    if requests.len() > config.max_pipeline_requests {
        return Err(PipelineError::BadRequest(format!(
            "Pipeline exceeds maximum of {} requests",
            config.max_pipeline_requests
        )));
    }
    for request in requests {
        validate_request_limits(request, config)?;
    }
    Ok(())
}

/// Validate a single stream request against size limits.
fn validate_request_limits(
    request: &StreamRequest,
    config: &HranaConfig,
) -> Result<(), PipelineError> {
    match request {
        StreamRequest::Execute { stmt } => {
            validate_sql_length(&stmt.sql, config)?;
        }
        StreamRequest::Batch { batch } => {
            validate_batch(batch, config)?;
        }
        StreamRequest::Sequence { sql } | StreamRequest::Describe { sql } => {
            validate_sql_length(sql, config)?;
        }
        StreamRequest::Close | StreamRequest::GetAutocommit => {}
    }
    Ok(())
}

/// Validate a batch against step count, SQL length, and condition depth limits.
pub fn validate_batch(batch: &HranaBatch, config: &HranaConfig) -> Result<(), PipelineError> {
    if batch.steps.len() > config.max_batch_steps {
        return Err(PipelineError::BadRequest(format!(
            "Batch exceeds maximum of {} steps",
            config.max_batch_steps
        )));
    }
    for step in &batch.steps {
        validate_sql_length(&step.stmt.sql, config)?;
        if let Some(cond) = &step.condition {
            if cond.depth() > MAX_CONDITION_DEPTH {
                return Err(PipelineError::BadRequest(format!(
                    "Batch condition nesting depth exceeds maximum of {}",
                    MAX_CONDITION_DEPTH
                )));
            }
        }
    }
    Ok(())
}

fn validate_sql_length(sql: &str, config: &HranaConfig) -> Result<(), PipelineError> {
    if sql.len() > config.max_sql_length {
        return Err(PipelineError::BadRequest(format!(
            "SQL statement exceeds maximum length of {} bytes",
            config.max_sql_length
        )));
    }
    Ok(())
}
