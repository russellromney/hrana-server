//! Integration tests for pipeline and cursor handlers.

use hrana_server::*;
use std::sync::{Arc, Mutex};
use std::time::Duration;

// ============================================================================
// Test backend implementation
// ============================================================================

struct TestBackend {
    writable: bool,
}

impl TestBackend {
    fn new() -> Self {
        Self { writable: true }
    }

    fn read_only() -> Self {
        Self { writable: false }
    }
}

impl HranaBackend for TestBackend {
    fn authenticate(&self, token: &str) -> Result<String, HranaError> {
        if token == "valid-token" {
            Ok("test-db".to_string())
        } else {
            Err(HranaError {
                message: "Invalid token".to_string(),
                code: "AUTH_FAILED".to_string(),
            })
        }
    }

    fn connection(&self, _database_id: &str) -> Result<ConnectionInfo, HranaError> {
        let conn = rusqlite::Connection::open_in_memory().map_err(|e| HranaError {
            message: e.to_string(),
            code: "INTERNAL".to_string(),
        })?;
        conn.execute_batch("CREATE TABLE IF NOT EXISTS t (id INTEGER PRIMARY KEY, name TEXT)")
            .map_err(|e| HranaError {
                message: e.to_string(),
                code: "INTERNAL".to_string(),
            })?;
        let timer = apply_query_timeout(&conn, Duration::from_secs(5));
        Ok(ConnectionInfo {
            conn: Arc::new(Mutex::new(conn)),
            query_timer: Some(timer),
        })
    }

    fn is_writable(&self, _database_id: &str) -> bool {
        self.writable
    }
}

fn default_config() -> HranaConfig {
    HranaConfig::default()
}

// ============================================================================
// Pipeline: authentication
// ============================================================================

#[test]
fn test_pipeline_auth_failure() {
    let backend = TestBackend::new();
    let config = default_config();
    let sessions = SessionManager::new(&config);

    let request = PipelineRequest {
        baton: None,
        requests: vec![StreamRequest::Execute {
            stmt: HranaStmt {
                sql: "SELECT 1".to_string(),
                args: vec![],
                named_args: vec![],
                want_rows: true,
            },
        }],
    };

    let result = handle_pipeline(&backend, &sessions, &config, "bad-token", request);
    assert!(matches!(result, Err(PipelineError::Unauthorized(_))));
}

// ============================================================================
// Pipeline: basic execution
// ============================================================================

#[test]
fn test_pipeline_select() {
    let backend = TestBackend::new();
    let config = default_config();
    let sessions = SessionManager::new(&config);

    let request = PipelineRequest {
        baton: None,
        requests: vec![StreamRequest::Execute {
            stmt: HranaStmt {
                sql: "SELECT 1 as num".to_string(),
                args: vec![],
                named_args: vec![],
                want_rows: true,
            },
        }],
    };

    let response = handle_pipeline(&backend, &sessions, &config, "valid-token", request).unwrap();
    assert!(response.baton.is_some());
    assert_eq!(response.results.len(), 1);

    match &response.results[0] {
        StreamResult::Ok {
            response: StreamResponse::Execute { result },
        } => {
            assert_eq!(result.rows.len(), 1);
            assert_eq!(
                result.rows[0][0],
                HranaValue::Integer {
                    value: "1".to_string()
                }
            );
        }
        other => panic!("Expected execute result, got {:?}", other),
    }
}

#[test]
fn test_pipeline_insert_and_query() {
    let backend = TestBackend::new();
    let config = default_config();
    let sessions = SessionManager::new(&config);

    // First pipeline: insert
    let req1 = PipelineRequest {
        baton: None,
        requests: vec![StreamRequest::Execute {
            stmt: HranaStmt {
                sql: "INSERT INTO t VALUES (1, 'Alice')".to_string(),
                args: vec![],
                named_args: vec![],
                want_rows: true,
            },
        }],
    };
    let resp1 = handle_pipeline(&backend, &sessions, &config, "valid-token", req1).unwrap();
    let baton = resp1.baton.unwrap();

    // Second pipeline: query using baton (same connection)
    let req2 = PipelineRequest {
        baton: Some(baton),
        requests: vec![StreamRequest::Execute {
            stmt: HranaStmt {
                sql: "SELECT name FROM t WHERE id = 1".to_string(),
                args: vec![],
                named_args: vec![],
                want_rows: true,
            },
        }],
    };
    let resp2 = handle_pipeline(&backend, &sessions, &config, "valid-token", req2).unwrap();

    match &resp2.results[0] {
        StreamResult::Ok {
            response: StreamResponse::Execute { result },
        } => {
            assert_eq!(
                result.rows[0][0],
                HranaValue::Text {
                    value: "Alice".to_string()
                }
            );
        }
        other => panic!("Expected execute result, got {:?}", other),
    }
}

// ============================================================================
// Pipeline: baton lifecycle
// ============================================================================

#[test]
fn test_pipeline_baton_rotates() {
    let backend = TestBackend::new();
    let config = default_config();
    let sessions = SessionManager::new(&config);

    let req = PipelineRequest {
        baton: None,
        requests: vec![StreamRequest::Execute {
            stmt: HranaStmt {
                sql: "SELECT 1".to_string(),
                args: vec![],
                named_args: vec![],
                want_rows: true,
            },
        }],
    };
    let resp1 = handle_pipeline(&backend, &sessions, &config, "valid-token", req).unwrap();
    let baton1 = resp1.baton.unwrap();

    let req2 = PipelineRequest {
        baton: Some(baton1.clone()),
        requests: vec![StreamRequest::Execute {
            stmt: HranaStmt {
                sql: "SELECT 2".to_string(),
                args: vec![],
                named_args: vec![],
                want_rows: true,
            },
        }],
    };
    let resp2 = handle_pipeline(&backend, &sessions, &config, "valid-token", req2).unwrap();
    let baton2 = resp2.baton.unwrap();

    assert_ne!(baton1, baton2, "Baton should rotate on each request");

    // Old baton should be invalid
    let req3 = PipelineRequest {
        baton: Some(baton1),
        requests: vec![StreamRequest::Execute {
            stmt: HranaStmt {
                sql: "SELECT 3".to_string(),
                args: vec![],
                named_args: vec![],
                want_rows: true,
            },
        }],
    };
    let result = handle_pipeline(&backend, &sessions, &config, "valid-token", req3);
    assert!(matches!(result, Err(PipelineError::BadRequest(_))));
}

#[test]
fn test_pipeline_close_nullifies_baton() {
    let backend = TestBackend::new();
    let config = default_config();
    let sessions = SessionManager::new(&config);

    let req = PipelineRequest {
        baton: None,
        requests: vec![
            StreamRequest::Execute {
                stmt: HranaStmt {
                    sql: "SELECT 1".to_string(),
                    args: vec![],
                    named_args: vec![],
                    want_rows: true,
                },
            },
            StreamRequest::Close,
        ],
    };
    let resp = handle_pipeline(&backend, &sessions, &config, "valid-token", req).unwrap();
    assert!(resp.baton.is_none(), "Baton should be null after close");
}

// ============================================================================
// Pipeline: read-only enforcement
// ============================================================================

#[test]
fn test_pipeline_readonly_rejects_writes() {
    let backend = TestBackend::read_only();
    let config = default_config();
    let sessions = SessionManager::new(&config);

    let req = PipelineRequest {
        baton: None,
        requests: vec![StreamRequest::Execute {
            stmt: HranaStmt {
                sql: "INSERT INTO t VALUES (1, 'Alice')".to_string(),
                args: vec![],
                named_args: vec![],
                want_rows: true,
            },
        }],
    };
    let result = handle_pipeline(&backend, &sessions, &config, "valid-token", req);
    assert!(matches!(result, Err(PipelineError::ReadOnly(_))));
}

#[test]
fn test_pipeline_readonly_allows_reads() {
    let backend = TestBackend::read_only();
    let config = default_config();
    let sessions = SessionManager::new(&config);

    let req = PipelineRequest {
        baton: None,
        requests: vec![StreamRequest::Execute {
            stmt: HranaStmt {
                sql: "SELECT 1".to_string(),
                args: vec![],
                named_args: vec![],
                want_rows: true,
            },
        }],
    };
    let result = handle_pipeline(&backend, &sessions, &config, "valid-token", req);
    assert!(result.is_ok());
}

// ============================================================================
// Pipeline: batch
// ============================================================================

#[test]
fn test_pipeline_batch() {
    let backend = TestBackend::new();
    let config = default_config();
    let sessions = SessionManager::new(&config);

    let req = PipelineRequest {
        baton: None,
        requests: vec![StreamRequest::Batch {
            batch: HranaBatch {
                steps: vec![
                    HranaBatchStep {
                        stmt: HranaStmt {
                            sql: "INSERT INTO t VALUES (1, 'Alice')".to_string(),
                            args: vec![],
                            named_args: vec![],
                            want_rows: true,
                        },
                        condition: None,
                    },
                    HranaBatchStep {
                        stmt: HranaStmt {
                            sql: "SELECT COUNT(*) FROM t".to_string(),
                            args: vec![],
                            named_args: vec![],
                            want_rows: true,
                        },
                        condition: Some(BatchCondition::Ok { step: 0 }),
                    },
                ],
            },
        }],
    };
    let resp = handle_pipeline(&backend, &sessions, &config, "valid-token", req).unwrap();

    match &resp.results[0] {
        StreamResult::Ok {
            response: StreamResponse::Batch { result },
        } => {
            assert!(result.step_results[0].is_some());
            assert!(result.step_results[1].is_some());
            let query_result = result.step_results[1].as_ref().unwrap();
            assert_eq!(
                query_result.rows[0][0],
                HranaValue::Integer {
                    value: "1".to_string()
                }
            );
        }
        other => panic!("Expected batch result, got {:?}", other),
    }
}

// ============================================================================
// Pipeline: sequence
// ============================================================================

#[test]
fn test_pipeline_sequence() {
    let backend = TestBackend::new();
    let config = default_config();
    let sessions = SessionManager::new(&config);

    let req = PipelineRequest {
        baton: None,
        requests: vec![StreamRequest::Sequence {
            sql: "INSERT INTO t VALUES (1, 'Alice'); INSERT INTO t VALUES (2, 'Bob');".to_string(),
        }],
    };
    let resp = handle_pipeline(&backend, &sessions, &config, "valid-token", req).unwrap();
    match &resp.results[0] {
        StreamResult::Ok {
            response: StreamResponse::Sequence,
        } => {}
        other => panic!("Expected sequence result, got {:?}", other),
    }
}

// ============================================================================
// Pipeline: describe
// ============================================================================

#[test]
fn test_pipeline_describe() {
    let backend = TestBackend::new();
    let config = default_config();
    let sessions = SessionManager::new(&config);

    let req = PipelineRequest {
        baton: None,
        requests: vec![StreamRequest::Describe {
            sql: "SELECT id, name FROM t WHERE id = ?1".to_string(),
        }],
    };
    let resp = handle_pipeline(&backend, &sessions, &config, "valid-token", req).unwrap();

    match &resp.results[0] {
        StreamResult::Ok {
            response: StreamResponse::Describe { result },
        } => {
            assert_eq!(result.cols.len(), 2);
            assert_eq!(result.params.len(), 1);
            assert!(result.is_readonly);
        }
        other => panic!("Expected describe result, got {:?}", other),
    }
}

// ============================================================================
// Pipeline: get_autocommit
// ============================================================================

#[test]
fn test_pipeline_get_autocommit() {
    let backend = TestBackend::new();
    let config = default_config();
    let sessions = SessionManager::new(&config);

    let req = PipelineRequest {
        baton: None,
        requests: vec![StreamRequest::GetAutocommit],
    };
    let resp = handle_pipeline(&backend, &sessions, &config, "valid-token", req).unwrap();

    match &resp.results[0] {
        StreamResult::Ok {
            response: StreamResponse::GetAutocommit { is_autocommit },
        } => {
            assert!(*is_autocommit, "New connection should be in autocommit");
        }
        other => panic!("Expected get_autocommit result, got {:?}", other),
    }
}

// ============================================================================
// Pipeline: multiple requests
// ============================================================================

#[test]
fn test_pipeline_multiple_requests() {
    let backend = TestBackend::new();
    let config = default_config();
    let sessions = SessionManager::new(&config);

    let req = PipelineRequest {
        baton: None,
        requests: vec![
            StreamRequest::Execute {
                stmt: HranaStmt {
                    sql: "INSERT INTO t VALUES (1, 'Alice')".to_string(),
                    args: vec![],
                    named_args: vec![],
                    want_rows: true,
                },
            },
            StreamRequest::Execute {
                stmt: HranaStmt {
                    sql: "INSERT INTO t VALUES (2, 'Bob')".to_string(),
                    args: vec![],
                    named_args: vec![],
                    want_rows: true,
                },
            },
            StreamRequest::Execute {
                stmt: HranaStmt {
                    sql: "SELECT COUNT(*) as cnt FROM t".to_string(),
                    args: vec![],
                    named_args: vec![],
                    want_rows: true,
                },
            },
        ],
    };
    let resp = handle_pipeline(&backend, &sessions, &config, "valid-token", req).unwrap();
    assert_eq!(resp.results.len(), 3);

    // All should succeed
    for result in &resp.results {
        assert!(matches!(result, StreamResult::Ok { .. }));
    }

    // Last query should show count = 2
    match &resp.results[2] {
        StreamResult::Ok {
            response: StreamResponse::Execute { result },
        } => {
            assert_eq!(
                result.rows[0][0],
                HranaValue::Integer {
                    value: "2".to_string()
                }
            );
        }
        _ => panic!("Expected execute result"),
    }
}

// ============================================================================
// Pipeline: error in one request doesn't abort others
// ============================================================================

#[test]
fn test_pipeline_partial_failure() {
    let backend = TestBackend::new();
    let config = default_config();
    let sessions = SessionManager::new(&config);

    let req = PipelineRequest {
        baton: None,
        requests: vec![
            StreamRequest::Execute {
                stmt: HranaStmt {
                    sql: "SELECT 1".to_string(),
                    args: vec![],
                    named_args: vec![],
                    want_rows: true,
                },
            },
            StreamRequest::Execute {
                stmt: HranaStmt {
                    sql: "INVALID SQL".to_string(),
                    args: vec![],
                    named_args: vec![],
                    want_rows: true,
                },
            },
            StreamRequest::Execute {
                stmt: HranaStmt {
                    sql: "SELECT 3".to_string(),
                    args: vec![],
                    named_args: vec![],
                    want_rows: true,
                },
            },
        ],
    };
    let resp = handle_pipeline(&backend, &sessions, &config, "valid-token", req).unwrap();
    assert_eq!(resp.results.len(), 3);
    assert!(matches!(&resp.results[0], StreamResult::Ok { .. }));
    assert!(matches!(&resp.results[1], StreamResult::Error { .. }));
    assert!(matches!(&resp.results[2], StreamResult::Ok { .. }));
}

// ============================================================================
// Pipeline: validation
// ============================================================================

#[test]
fn test_pipeline_too_many_requests() {
    let backend = TestBackend::new();
    let config = HranaConfig {
        max_pipeline_requests: 1,
        ..HranaConfig::default()
    };
    let sessions = SessionManager::new(&config);

    let req = PipelineRequest {
        baton: None,
        requests: vec![
            StreamRequest::Execute {
                stmt: HranaStmt {
                    sql: "SELECT 1".to_string(),
                    args: vec![],
                    named_args: vec![],
                    want_rows: true,
                },
            },
            StreamRequest::Execute {
                stmt: HranaStmt {
                    sql: "SELECT 2".to_string(),
                    args: vec![],
                    named_args: vec![],
                    want_rows: true,
                },
            },
        ],
    };
    let result = handle_pipeline(&backend, &sessions, &config, "valid-token", req);
    assert!(matches!(result, Err(PipelineError::BadRequest(_))));
}

// ============================================================================
// Pipeline: transaction across batons
// ============================================================================

#[test]
fn test_pipeline_transaction_across_batons() {
    let backend = TestBackend::new();
    let config = default_config();
    let sessions = SessionManager::new(&config);

    // Begin transaction
    let req1 = PipelineRequest {
        baton: None,
        requests: vec![
            StreamRequest::Sequence {
                sql: "BEGIN".to_string(),
            },
            StreamRequest::Execute {
                stmt: HranaStmt {
                    sql: "INSERT INTO t VALUES (1, 'Alice')".to_string(),
                    args: vec![],
                    named_args: vec![],
                    want_rows: true,
                },
            },
        ],
    };
    let resp1 = handle_pipeline(&backend, &sessions, &config, "valid-token", req1).unwrap();
    let baton = resp1.baton.unwrap();

    // Commit in second pipeline
    let req2 = PipelineRequest {
        baton: Some(baton),
        requests: vec![
            StreamRequest::Sequence {
                sql: "COMMIT".to_string(),
            },
            StreamRequest::Execute {
                stmt: HranaStmt {
                    sql: "SELECT COUNT(*) FROM t".to_string(),
                    args: vec![],
                    named_args: vec![],
                    want_rows: true,
                },
            },
        ],
    };
    let resp2 = handle_pipeline(&backend, &sessions, &config, "valid-token", req2).unwrap();

    match &resp2.results[1] {
        StreamResult::Ok {
            response: StreamResponse::Execute { result },
        } => {
            assert_eq!(
                result.rows[0][0],
                HranaValue::Integer {
                    value: "1".to_string()
                }
            );
        }
        other => panic!("Expected count=1, got {:?}", other),
    }
}

// ============================================================================
// Cursor handler
// ============================================================================

#[test]
fn test_cursor_basic() {
    let backend = TestBackend::new();
    let config = default_config();
    let sessions = SessionManager::new(&config);

    let request = CursorRequest {
        baton: None,
        batch: HranaBatch {
            steps: vec![HranaBatchStep {
                stmt: HranaStmt {
                    sql: "SELECT 1 as num".to_string(),
                    args: vec![],
                    named_args: vec![],
                    want_rows: true,
                },
                condition: None,
            }],
        },
    };

    let response = handle_cursor(&backend, &sessions, &config, "valid-token", request).unwrap();
    let lines: Vec<&str> = response.ndjson.trim().split('\n').collect();

    // First line: baton + base_url
    let header: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
    assert!(header["baton"].is_string());

    // Should have step_begin, row, step_end
    assert!(lines.len() >= 4); // header + step_begin + row + step_end
    assert!(lines[1].contains("step_begin"));
    assert!(lines[2].contains("row"));
    assert!(lines[3].contains("step_end"));
}

#[test]
fn test_cursor_auth_failure() {
    let backend = TestBackend::new();
    let config = default_config();
    let sessions = SessionManager::new(&config);

    let request = CursorRequest {
        baton: None,
        batch: HranaBatch {
            steps: vec![HranaBatchStep {
                stmt: HranaStmt {
                    sql: "SELECT 1".to_string(),
                    args: vec![],
                    named_args: vec![],
                    want_rows: true,
                },
                condition: None,
            }],
        },
    };

    let result = handle_cursor(&backend, &sessions, &config, "bad-token", request);
    assert!(matches!(result, Err(PipelineError::Unauthorized(_))));
}

#[test]
fn test_cursor_readonly_rejects_writes() {
    let backend = TestBackend::read_only();
    let config = default_config();
    let sessions = SessionManager::new(&config);

    let request = CursorRequest {
        baton: None,
        batch: HranaBatch {
            steps: vec![HranaBatchStep {
                stmt: HranaStmt {
                    sql: "INSERT INTO t VALUES (1, 'Alice')".to_string(),
                    args: vec![],
                    named_args: vec![],
                    want_rows: true,
                },
                condition: None,
            }],
        },
    };

    let result = handle_cursor(&backend, &sessions, &config, "valid-token", request);
    assert!(matches!(result, Err(PipelineError::ReadOnly(_))));
}

#[test]
fn test_cursor_error_step() {
    let backend = TestBackend::new();
    let config = default_config();
    let sessions = SessionManager::new(&config);

    let request = CursorRequest {
        baton: None,
        batch: HranaBatch {
            steps: vec![HranaBatchStep {
                stmt: HranaStmt {
                    sql: "INVALID SQL".to_string(),
                    args: vec![],
                    named_args: vec![],
                    want_rows: true,
                },
                condition: None,
            }],
        },
    };

    let response = handle_cursor(&backend, &sessions, &config, "valid-token", request).unwrap();
    assert!(response.ndjson.contains("step_error"));
}

#[test]
fn test_cursor_multiple_steps() {
    let backend = TestBackend::new();
    let config = default_config();
    let sessions = SessionManager::new(&config);

    let request = CursorRequest {
        baton: None,
        batch: HranaBatch {
            steps: vec![
                HranaBatchStep {
                    stmt: HranaStmt {
                        sql: "INSERT INTO t VALUES (1, 'Alice')".to_string(),
                        args: vec![],
                        named_args: vec![],
                        want_rows: true,
                    },
                    condition: None,
                },
                HranaBatchStep {
                    stmt: HranaStmt {
                        sql: "SELECT * FROM t".to_string(),
                        args: vec![],
                        named_args: vec![],
                        want_rows: true,
                    },
                    condition: Some(BatchCondition::Ok { step: 0 }),
                },
            ],
        },
    };

    let response = handle_cursor(&backend, &sessions, &config, "valid-token", request).unwrap();
    let lines: Vec<&str> = response.ndjson.trim().split('\n').collect();

    // Should have entries for both steps
    let step_begins: Vec<&&str> = lines.iter().filter(|l| l.contains("step_begin")).collect();
    assert_eq!(step_begins.len(), 2, "Should have 2 step_begin entries");
}

// ============================================================================
// Pipeline: empty requests
// ============================================================================

#[test]
fn test_pipeline_empty_requests() {
    let backend = TestBackend::new();
    let config = default_config();
    let sessions = SessionManager::new(&config);

    let req = PipelineRequest {
        baton: None,
        requests: vec![],
    };
    let resp = handle_pipeline(&backend, &sessions, &config, "valid-token", req).unwrap();
    assert!(resp.results.is_empty());
    assert!(resp.baton.is_some()); // still gets a session
}

// ============================================================================
// Pipeline: invalid baton
// ============================================================================

#[test]
fn test_pipeline_invalid_baton() {
    let backend = TestBackend::new();
    let config = default_config();
    let sessions = SessionManager::new(&config);

    let req = PipelineRequest {
        baton: Some("totally-fake-baton".to_string()),
        requests: vec![StreamRequest::Execute {
            stmt: HranaStmt {
                sql: "SELECT 1".to_string(),
                args: vec![],
                named_args: vec![],
                want_rows: true,
            },
        }],
    };
    let result = handle_pipeline(&backend, &sessions, &config, "valid-token", req);
    assert!(matches!(result, Err(PipelineError::BadRequest(_))));
}
