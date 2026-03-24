//! Pipeline handler: process a batch of stream requests.
//!
//! Entry point for the hrana v2/v3 HTTP pipeline endpoint.

use crate::backend::{HranaBackend, HranaConfig, PipelineError, RequestStats};
use crate::execute::{execute_batch, execute_describe, execute_hrana_stmt, execute_sequence};
use crate::session::SessionManager;
use crate::types::*;
use crate::validate::{stream_request_has_mutation, validate_pipeline};

/// Process a pipeline request.
///
/// This is the framework-agnostic entry point. The caller is responsible for:
/// 1. Extracting the bearer token from the HTTP request
/// 2. Deserializing the `PipelineRequest` from the request body
/// 3. Mapping the `PipelineError` to an HTTP response
///
/// Returns `Ok(PipelineResponse)` on success, or `Err(PipelineError)` for
/// request-level failures (auth, validation, connection errors).
pub fn handle_pipeline(
    backend: &dyn HranaBackend,
    sessions: &SessionManager,
    config: &HranaConfig,
    auth_token: &str,
    request: PipelineRequest,
) -> Result<PipelineResponse, PipelineError> {
    // Lazy cleanup of expired sessions
    sessions.cleanup_expired();

    // 1. Validate request limits
    validate_pipeline(&request.requests, config)?;

    // 2. Authenticate
    let database_id = backend
        .authenticate(auth_token)
        .map_err(|e| PipelineError::Unauthorized(e.message))?;

    // 3. Reject writes on read-only replicas
    if !backend.is_writable(&database_id) {
        let has_writes = request.requests.iter().any(stream_request_has_mutation);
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
        let baton = sessions.create(database_id.clone(), info.conn.clone(), info.query_timer.clone());
        (baton, info.conn, info.query_timer)
    };

    // 5. Process all requests in order
    let mut results = Vec::with_capacity(request.requests.len());
    let mut stream_closed = false;
    let mut request_bytes: u64 = 0;

    for stream_req in &request.requests {
        // Track request size
        request_bytes += stream_request_sql_bytes(stream_req);

        let result = match stream_req {
            StreamRequest::Execute { stmt } => {
                execute_stmt_request(&conn, query_timer.as_ref(), config, stmt)
            }
            StreamRequest::Batch { batch } => {
                execute_batch_request(&conn, query_timer.as_ref(), config, batch)
            }
            StreamRequest::Close => {
                stream_closed = true;
                sessions.close(&baton);
                StreamResult::Ok {
                    response: StreamResponse::Close,
                }
            }
            StreamRequest::Sequence { sql } => {
                execute_sequence_request(&conn, query_timer.as_ref(), config, sql)
            }
            StreamRequest::Describe { sql } => {
                execute_describe_request(&conn, query_timer.as_ref(), config, sql)
            }
            StreamRequest::GetAutocommit => {
                let is_autocommit = conn
                    .lock()
                    .map(|c| c.is_autocommit())
                    .unwrap_or(true);
                StreamResult::Ok {
                    response: StreamResponse::GetAutocommit { is_autocommit },
                }
            }
        };
        results.push(result);
    }

    let response = PipelineResponse {
        baton: if stream_closed { None } else { Some(baton) },
        base_url: None,
        results,
    };

    // Track usage
    let response_bytes = serde_json::to_string(&response)
        .map(|s| s.len() as u64)
        .unwrap_or(0);
    backend.on_request_complete(
        &database_id,
        &RequestStats {
            request_bytes,
            response_bytes,
        },
    );

    Ok(response)
}

// ============================================================================
// Internal helpers
// ============================================================================

fn execute_stmt_request(
    conn: &std::sync::Arc<std::sync::Mutex<rusqlite::Connection>>,
    query_timer: Option<&crate::backend::QueryTimer>,
    config: &HranaConfig,
    stmt: &HranaStmt,
) -> StreamResult {
    let conn_guard = match conn.lock() {
        Ok(c) => c,
        Err(_) => {
            return StreamResult::Error {
                error: HranaError {
                    message: "Internal server error".to_string(),
                    code: "INTERNAL".to_string(),
                },
            }
        }
    };

    match execute_hrana_stmt(&conn_guard, query_timer, config.query_timeout, stmt) {
        Ok(result) => StreamResult::Ok {
            response: StreamResponse::Execute { result },
        },
        Err(error) => StreamResult::Error { error },
    }
}

fn execute_batch_request(
    conn: &std::sync::Arc<std::sync::Mutex<rusqlite::Connection>>,
    query_timer: Option<&crate::backend::QueryTimer>,
    config: &HranaConfig,
    batch: &HranaBatch,
) -> StreamResult {
    let conn_guard = match conn.lock() {
        Ok(c) => c,
        Err(_) => {
            return StreamResult::Error {
                error: HranaError {
                    message: "Internal server error".to_string(),
                    code: "INTERNAL".to_string(),
                },
            }
        }
    };

    let result = execute_batch(&conn_guard, query_timer, config.query_timeout, batch);
    StreamResult::Ok {
        response: StreamResponse::Batch { result },
    }
}

fn execute_sequence_request(
    conn: &std::sync::Arc<std::sync::Mutex<rusqlite::Connection>>,
    query_timer: Option<&crate::backend::QueryTimer>,
    config: &HranaConfig,
    sql: &str,
) -> StreamResult {
    let conn_guard = match conn.lock() {
        Ok(c) => c,
        Err(_) => {
            return StreamResult::Error {
                error: HranaError {
                    message: "Internal server error".to_string(),
                    code: "INTERNAL".to_string(),
                },
            }
        }
    };

    match execute_sequence(&conn_guard, query_timer, config.query_timeout, sql) {
        Ok(()) => StreamResult::Ok {
            response: StreamResponse::Sequence,
        },
        Err(error) => StreamResult::Error { error },
    }
}

fn execute_describe_request(
    conn: &std::sync::Arc<std::sync::Mutex<rusqlite::Connection>>,
    query_timer: Option<&crate::backend::QueryTimer>,
    config: &HranaConfig,
    sql: &str,
) -> StreamResult {
    let conn_guard = match conn.lock() {
        Ok(c) => c,
        Err(_) => {
            return StreamResult::Error {
                error: HranaError {
                    message: "Internal server error".to_string(),
                    code: "INTERNAL".to_string(),
                },
            }
        }
    };

    match execute_describe(&conn_guard, query_timer, config.query_timeout, sql) {
        Ok(result) => StreamResult::Ok {
            response: StreamResponse::Describe { result },
        },
        Err(error) => StreamResult::Error { error },
    }
}

fn stream_request_sql_bytes(req: &StreamRequest) -> u64 {
    match req {
        StreamRequest::Execute { stmt } => stmt.sql.len() as u64,
        StreamRequest::Batch { batch } => {
            batch.steps.iter().map(|s| s.stmt.sql.len() as u64).sum()
        }
        StreamRequest::Sequence { sql } | StreamRequest::Describe { sql } => sql.len() as u64,
        StreamRequest::Close | StreamRequest::GetAutocommit => 0,
    }
}
