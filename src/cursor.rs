//! Cursor handler: execute a batch and return results as NDJSON.
//!
//! Entry point for the hrana v3 cursor endpoint.

use crate::backend::{HranaBackend, HranaConfig, PipelineError, RequestStats};
use crate::execute::{evaluate_condition, execute_hrana_stmt};
use crate::session::SessionManager;
use crate::types::*;
use crate::validate::{is_sql_mutation, validate_batch};

/// Result of a cursor request: NDJSON string + baton.
pub struct CursorResponse {
    /// The NDJSON response body (newline-delimited JSON).
    pub ndjson: String,
}

/// Process a cursor request.
///
/// Executes the batch and returns results as NDJSON. Each line is a separate
/// JSON object: first line is `CursorRespBody`, subsequent lines are
/// `CursorEntry` objects (step_begin, row, step_end, step_error).
///
/// The caller is responsible for:
/// 1. Extracting the bearer token from the HTTP request
/// 2. Deserializing the `CursorRequest` from the request body
/// 3. Mapping `PipelineError` to an HTTP response
/// 4. Setting content-type to `application/json` on the response
pub fn handle_cursor(
    backend: &dyn HranaBackend,
    sessions: &SessionManager,
    config: &HranaConfig,
    auth_token: &str,
    request: CursorRequest,
) -> Result<CursorResponse, PipelineError> {
    // Lazy cleanup of expired sessions
    sessions.cleanup_expired();

    // 1. Validate batch limits
    validate_batch(&request.batch, config)?;

    // 2. Authenticate
    let database_id = backend
        .authenticate(auth_token)
        .map_err(|e| PipelineError::Unauthorized(e.message))?;

    // 3. Reject writes on read-only replicas
    if !backend.is_writable(&database_id) {
        let has_writes = request
            .batch
            .steps
            .iter()
            .any(|s| is_sql_mutation(&s.stmt.sql));
        if has_writes {
            return Err(PipelineError::ReadOnly(
                "Write operations are not allowed on a follower replica".to_string(),
            ));
        }
    }

    // 4. Resolve connection from baton or backend
    let (baton, conn, query_timer) = if let Some(ref baton) = request.baton {
        sessions.rotate(baton, &database_id).ok_or_else(|| {
            PipelineError::BadRequest(
                "The stream has expired due to inactivity".to_string(),
            )
        })?
    } else {
        let info = backend
            .connection(&database_id)
            .map_err(|e| PipelineError::Internal(e.message))?;
        let baton = sessions.create(
            database_id.clone(),
            info.conn.clone(),
            info.query_timer.clone(),
        );
        (baton, info.conn, info.query_timer)
    };

    // 5. Execute batch steps and build NDJSON entries
    let conn_guard = conn
        .lock()
        .map_err(|_| PipelineError::Internal("Connection lock poisoned".to_string()))?;

    let step_count = request.batch.steps.len();
    let mut step_results: Vec<Option<StmtResult>> = vec![None; step_count];
    let mut step_errors: Vec<Option<HranaError>> = vec![None; step_count];
    let mut entries: Vec<CursorEntry> = Vec::new();
    let mut request_bytes: u64 = 0;

    for (i, step) in request.batch.steps.iter().enumerate() {
        request_bytes += step.stmt.sql.len() as u64;

        let should_execute = match &step.condition {
            None => true,
            Some(cond) => evaluate_condition(cond, &step_results, &step_errors, &conn_guard),
        };

        if !should_execute {
            continue;
        }

        match execute_hrana_stmt(
            &conn_guard,
            query_timer.as_ref(),
            config.query_timeout,
            &step.stmt,
        ) {
            Ok(result) => {
                entries.push(CursorEntry::StepBegin {
                    step: i,
                    cols: result.cols.clone(),
                });
                for row in &result.rows {
                    entries.push(CursorEntry::Row { row: row.clone() });
                }
                entries.push(CursorEntry::StepEnd {
                    affected_row_count: result.affected_row_count,
                    last_insert_rowid: result.last_insert_rowid.clone(),
                });
                step_results[i] = Some(result);
            }
            Err(error) => {
                entries.push(CursorEntry::StepError {
                    step: i,
                    error: error.clone(),
                });
                step_errors[i] = Some(error);
            }
        }
    }

    drop(conn_guard);

    // 6. Build NDJSON response body
    let resp_header = CursorRespBody {
        baton: Some(baton),
        base_url: None,
    };
    let mut ndjson = serde_json::to_string(&resp_header)
        .map_err(|e| PipelineError::Internal(format!("Failed to serialize cursor header: {e}")))?;
    ndjson.push('\n');
    for entry in &entries {
        let line = serde_json::to_string(entry)
            .map_err(|e| PipelineError::Internal(format!("Failed to serialize cursor entry: {e}")))?;
        ndjson.push_str(&line);
        ndjson.push('\n');
    }

    // Track usage
    let response_bytes = ndjson.len() as u64;
    backend.on_request_complete(
        &database_id,
        &RequestStats {
            request_bytes,
            response_bytes,
        },
    );

    Ok(CursorResponse { ndjson })
}
