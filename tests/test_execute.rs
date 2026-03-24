//! Tests for SQL statement execution.

use hrana_server::execute::*;
use hrana_server::types::*;
use std::time::Duration;

fn test_conn() -> rusqlite::Connection {
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    conn.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT, score REAL)")
        .unwrap();
    conn
}

const TIMEOUT: Duration = Duration::from_secs(5);

// ============================================================================
// execute_hrana_stmt: basic queries
// ============================================================================

#[test]
fn test_execute_select_literal() {
    let conn = test_conn();
    let stmt = HranaStmt {
        sql: "SELECT 1 as num".to_string(),
        args: vec![],
        named_args: vec![],
        want_rows: true,
    };
    let result = execute_hrana_stmt(&conn, None, TIMEOUT, &stmt).unwrap();
    assert_eq!(result.cols.len(), 1);
    assert_eq!(result.cols[0].name, "num");
    assert_eq!(result.rows.len(), 1);
    assert_eq!(
        result.rows[0][0],
        HranaValue::Integer {
            value: "1".to_string()
        }
    );
}

#[test]
fn test_execute_insert() {
    let conn = test_conn();
    let stmt = HranaStmt {
        sql: "INSERT INTO t (id, name) VALUES (1, 'Alice')".to_string(),
        args: vec![],
        named_args: vec![],
        want_rows: true,
    };
    let result = execute_hrana_stmt(&conn, None, TIMEOUT, &stmt).unwrap();
    assert_eq!(result.affected_row_count, 1);
    assert_eq!(result.last_insert_rowid, Some("1".to_string()));
    assert!(result.rows.is_empty());
}

#[test]
fn test_execute_with_positional_args() {
    let conn = test_conn();
    conn.execute("INSERT INTO t VALUES (1, 'Alice', 95.5)", [])
        .unwrap();

    let stmt = HranaStmt {
        sql: "SELECT name FROM t WHERE id = ?1".to_string(),
        args: vec![HranaValue::Integer {
            value: "1".to_string(),
        }],
        named_args: vec![],
        want_rows: true,
    };
    let result = execute_hrana_stmt(&conn, None, TIMEOUT, &stmt).unwrap();
    assert_eq!(result.rows.len(), 1);
    assert_eq!(
        result.rows[0][0],
        HranaValue::Text {
            value: "Alice".to_string()
        }
    );
}

#[test]
fn test_execute_with_named_args() {
    let conn = test_conn();
    conn.execute("INSERT INTO t VALUES (1, 'Alice', 95.5)", [])
        .unwrap();

    let stmt = HranaStmt {
        sql: "SELECT name FROM t WHERE id = :id".to_string(),
        args: vec![],
        named_args: vec![HranaNamedArg {
            name: "id".to_string(),
            value: HranaValue::Integer {
                value: "1".to_string(),
            },
        }],
        want_rows: true,
    };
    let result = execute_hrana_stmt(&conn, None, TIMEOUT, &stmt).unwrap();
    assert_eq!(result.rows.len(), 1);
    assert_eq!(
        result.rows[0][0],
        HranaValue::Text {
            value: "Alice".to_string()
        }
    );
}

#[test]
fn test_execute_named_arg_dollar_prefix() {
    let conn = test_conn();
    conn.execute("INSERT INTO t VALUES (1, 'Alice', 95.5)", [])
        .unwrap();

    let stmt = HranaStmt {
        sql: "SELECT name FROM t WHERE id = $id".to_string(),
        args: vec![],
        named_args: vec![HranaNamedArg {
            name: "id".to_string(),
            value: HranaValue::Integer {
                value: "1".to_string(),
            },
        }],
        want_rows: true,
    };
    let result = execute_hrana_stmt(&conn, None, TIMEOUT, &stmt).unwrap();
    assert_eq!(result.rows.len(), 1);
}

#[test]
fn test_execute_unknown_named_arg() {
    let conn = test_conn();
    let stmt = HranaStmt {
        sql: "SELECT 1".to_string(),
        args: vec![],
        named_args: vec![HranaNamedArg {
            name: "nonexistent".to_string(),
            value: HranaValue::Null,
        }],
        want_rows: true,
    };
    let err = execute_hrana_stmt(&conn, None, TIMEOUT, &stmt).unwrap_err();
    assert_eq!(err.code, "INVALID_ARGUMENT");
    assert!(err.message.contains("nonexistent"));
}

#[test]
fn test_execute_invalid_sql() {
    let conn = test_conn();
    let stmt = HranaStmt {
        sql: "SELECTT 1".to_string(),
        args: vec![],
        named_args: vec![],
        want_rows: true,
    };
    let err = execute_hrana_stmt(&conn, None, TIMEOUT, &stmt).unwrap_err();
    assert_eq!(err.code, "SQL_PARSE_ERROR");
}

#[test]
fn test_execute_want_rows_false() {
    let conn = test_conn();
    let stmt = HranaStmt {
        sql: "SELECT 1 as num".to_string(),
        args: vec![],
        named_args: vec![],
        want_rows: false,
    };
    let result = execute_hrana_stmt(&conn, None, TIMEOUT, &stmt).unwrap();
    assert!(result.rows.is_empty(), "want_rows=false should discard rows");
    assert_eq!(result.cols.len(), 1, "Columns should still be present");
}

#[test]
fn test_execute_multiple_rows() {
    let conn = test_conn();
    conn.execute("INSERT INTO t VALUES (1, 'Alice', 90.0)", [])
        .unwrap();
    conn.execute("INSERT INTO t VALUES (2, 'Bob', 85.0)", [])
        .unwrap();
    conn.execute("INSERT INTO t VALUES (3, 'Carol', 95.0)", [])
        .unwrap();

    let stmt = HranaStmt {
        sql: "SELECT name FROM t ORDER BY id".to_string(),
        args: vec![],
        named_args: vec![],
        want_rows: true,
    };
    let result = execute_hrana_stmt(&conn, None, TIMEOUT, &stmt).unwrap();
    assert_eq!(result.rows.len(), 3);
    assert_eq!(
        result.rows[0][0],
        HranaValue::Text {
            value: "Alice".to_string()
        }
    );
    assert_eq!(
        result.rows[2][0],
        HranaValue::Text {
            value: "Carol".to_string()
        }
    );
}

#[test]
fn test_execute_null_value() {
    let conn = test_conn();
    conn.execute("INSERT INTO t VALUES (1, NULL, NULL)", [])
        .unwrap();

    let stmt = HranaStmt {
        sql: "SELECT name, score FROM t WHERE id = 1".to_string(),
        args: vec![],
        named_args: vec![],
        want_rows: true,
    };
    let result = execute_hrana_stmt(&conn, None, TIMEOUT, &stmt).unwrap();
    assert_eq!(result.rows[0][0], HranaValue::Null);
    assert_eq!(result.rows[0][1], HranaValue::Null);
}

#[test]
fn test_execute_column_metadata() {
    let conn = test_conn();
    let stmt = HranaStmt {
        sql: "SELECT id, name, score FROM t".to_string(),
        args: vec![],
        named_args: vec![],
        want_rows: true,
    };
    let result = execute_hrana_stmt(&conn, None, TIMEOUT, &stmt).unwrap();
    assert_eq!(result.cols.len(), 3);
    assert_eq!(result.cols[0].name, "id");
    assert_eq!(result.cols[0].decltype, Some("INTEGER".to_string()));
    assert_eq!(result.cols[1].name, "name");
    assert_eq!(result.cols[1].decltype, Some("TEXT".to_string()));
    assert_eq!(result.cols[2].name, "score");
    assert_eq!(result.cols[2].decltype, Some("REAL".to_string()));
}

#[test]
fn test_execute_expression_column_no_decltype() {
    let conn = test_conn();
    let stmt = HranaStmt {
        sql: "SELECT 1 + 2 as result".to_string(),
        args: vec![],
        named_args: vec![],
        want_rows: true,
    };
    let result = execute_hrana_stmt(&conn, None, TIMEOUT, &stmt).unwrap();
    assert_eq!(result.cols[0].name, "result");
    assert!(result.cols[0].decltype.is_none());
}

#[test]
fn test_execute_blob_roundtrip() {
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    conn.execute_batch("CREATE TABLE blobs (data BLOB)").unwrap();

    // Insert blob via hrana value
    let insert = HranaStmt {
        sql: "INSERT INTO blobs VALUES (?1)".to_string(),
        args: vec![HranaValue::Blob {
            base64: "AQID".to_string(), // [1, 2, 3]
        }],
        named_args: vec![],
        want_rows: true,
    };
    execute_hrana_stmt(&conn, None, TIMEOUT, &insert).unwrap();

    // Read it back
    let select = HranaStmt {
        sql: "SELECT data FROM blobs".to_string(),
        args: vec![],
        named_args: vec![],
        want_rows: true,
    };
    let result = execute_hrana_stmt(&conn, None, TIMEOUT, &select).unwrap();
    assert_eq!(
        result.rows[0][0],
        HranaValue::Blob {
            base64: "AQID".to_string()
        }
    );
}

#[test]
fn test_execute_constraint_violation() {
    let conn = test_conn();
    conn.execute("INSERT INTO t VALUES (1, 'Alice', 90.0)", [])
        .unwrap();

    let stmt = HranaStmt {
        sql: "INSERT INTO t VALUES (1, 'Bob', 85.0)".to_string(), // duplicate PK
        args: vec![],
        named_args: vec![],
        want_rows: true,
    };
    let err = execute_hrana_stmt(&conn, None, TIMEOUT, &stmt).unwrap_err();
    assert_eq!(err.code, "CONSTRAINT_VIOLATION");
}

#[test]
fn test_execute_empty_result() {
    let conn = test_conn();
    let stmt = HranaStmt {
        sql: "SELECT * FROM t WHERE id = 999".to_string(),
        args: vec![],
        named_args: vec![],
        want_rows: true,
    };
    let result = execute_hrana_stmt(&conn, None, TIMEOUT, &stmt).unwrap();
    assert!(result.rows.is_empty());
    assert!(!result.cols.is_empty()); // columns should still be present
}

// ============================================================================
// execute_batch
// ============================================================================

#[test]
fn test_batch_all_succeed() {
    let conn = test_conn();
    let batch = HranaBatch {
        steps: vec![
            HranaBatchStep {
                stmt: HranaStmt {
                    sql: "INSERT INTO t VALUES (1, 'Alice', 90.0)".to_string(),
                    args: vec![],
                    named_args: vec![],
                    want_rows: true,
                },
                condition: None,
            },
            HranaBatchStep {
                stmt: HranaStmt {
                    sql: "INSERT INTO t VALUES (2, 'Bob', 85.0)".to_string(),
                    args: vec![],
                    named_args: vec![],
                    want_rows: true,
                },
                condition: None,
            },
        ],
    };
    let result = execute_batch(&conn, None, TIMEOUT, &batch);
    assert!(result.step_results[0].is_some());
    assert!(result.step_results[1].is_some());
    assert!(result.step_errors[0].is_none());
    assert!(result.step_errors[1].is_none());
}

#[test]
fn test_batch_with_condition_ok() {
    let conn = test_conn();
    let batch = HranaBatch {
        steps: vec![
            HranaBatchStep {
                stmt: HranaStmt {
                    sql: "INSERT INTO t VALUES (1, 'Alice', 90.0)".to_string(),
                    args: vec![],
                    named_args: vec![],
                    want_rows: true,
                },
                condition: None,
            },
            HranaBatchStep {
                stmt: HranaStmt {
                    sql: "INSERT INTO t VALUES (2, 'Bob', 85.0)".to_string(),
                    args: vec![],
                    named_args: vec![],
                    want_rows: true,
                },
                condition: Some(BatchCondition::Ok { step: 0 }),
            },
        ],
    };
    let result = execute_batch(&conn, None, TIMEOUT, &batch);
    assert!(result.step_results[0].is_some());
    assert!(result.step_results[1].is_some());
}

#[test]
fn test_batch_condition_skips_on_failure() {
    let conn = test_conn();
    let batch = HranaBatch {
        steps: vec![
            HranaBatchStep {
                stmt: HranaStmt {
                    sql: "INVALID SQL".to_string(),
                    args: vec![],
                    named_args: vec![],
                    want_rows: true,
                },
                condition: None,
            },
            HranaBatchStep {
                stmt: HranaStmt {
                    sql: "INSERT INTO t VALUES (1, 'Alice', 90.0)".to_string(),
                    args: vec![],
                    named_args: vec![],
                    want_rows: true,
                },
                condition: Some(BatchCondition::Ok { step: 0 }),
            },
        ],
    };
    let result = execute_batch(&conn, None, TIMEOUT, &batch);
    assert!(result.step_errors[0].is_some()); // first step failed
    assert!(result.step_results[1].is_none()); // second skipped
    assert!(result.step_errors[1].is_none()); // not an error, just skipped
}

#[test]
fn test_batch_condition_error() {
    let conn = test_conn();
    let batch = HranaBatch {
        steps: vec![
            HranaBatchStep {
                stmt: HranaStmt {
                    sql: "INVALID SQL".to_string(),
                    args: vec![],
                    named_args: vec![],
                    want_rows: true,
                },
                condition: None,
            },
            HranaBatchStep {
                stmt: HranaStmt {
                    sql: "SELECT 'error handler ran'".to_string(),
                    args: vec![],
                    named_args: vec![],
                    want_rows: true,
                },
                condition: Some(BatchCondition::Error { step: 0 }),
            },
        ],
    };
    let result = execute_batch(&conn, None, TIMEOUT, &batch);
    assert!(result.step_results[1].is_some(), "Error handler should run");
}

#[test]
fn test_batch_condition_not() {
    let conn = test_conn();
    let batch = HranaBatch {
        steps: vec![
            HranaBatchStep {
                stmt: HranaStmt {
                    sql: "SELECT 1".to_string(),
                    args: vec![],
                    named_args: vec![],
                    want_rows: true,
                },
                condition: None,
            },
            HranaBatchStep {
                stmt: HranaStmt {
                    sql: "SELECT 'should be skipped'".to_string(),
                    args: vec![],
                    named_args: vec![],
                    want_rows: true,
                },
                condition: Some(BatchCondition::Not {
                    cond: Box::new(BatchCondition::Ok { step: 0 }),
                }),
            },
        ],
    };
    let result = execute_batch(&conn, None, TIMEOUT, &batch);
    assert!(result.step_results[1].is_none(), "NOT(ok) should skip");
}

#[test]
fn test_batch_condition_is_autocommit() {
    let conn = test_conn();
    let batch = HranaBatch {
        steps: vec![HranaBatchStep {
            stmt: HranaStmt {
                sql: "SELECT 1".to_string(),
                args: vec![],
                named_args: vec![],
                want_rows: true,
            },
            condition: Some(BatchCondition::IsAutocommit),
        }],
    };
    let result = execute_batch(&conn, None, TIMEOUT, &batch);
    assert!(
        result.step_results[0].is_some(),
        "Should execute in autocommit mode"
    );
}

#[test]
fn test_batch_empty() {
    let conn = test_conn();
    let batch = HranaBatch { steps: vec![] };
    let result = execute_batch(&conn, None, TIMEOUT, &batch);
    assert!(result.step_results.is_empty());
    assert!(result.step_errors.is_empty());
}

#[test]
fn test_batch_condition_out_of_bounds() {
    let conn = test_conn();
    let batch = HranaBatch {
        steps: vec![HranaBatchStep {
            stmt: HranaStmt {
                sql: "SELECT 1".to_string(),
                args: vec![],
                named_args: vec![],
                want_rows: true,
            },
            condition: Some(BatchCondition::Ok { step: 99 }),
        }],
    };
    let result = execute_batch(&conn, None, TIMEOUT, &batch);
    // Out of bounds step reference → false → skipped
    assert!(result.step_results[0].is_none());
    assert!(result.step_errors[0].is_none());
}

// ============================================================================
// execute_sequence
// ============================================================================

#[test]
fn test_sequence_ok() {
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    let result = execute_sequence(
        &conn,
        None,
        TIMEOUT,
        "CREATE TABLE t (id INTEGER); INSERT INTO t VALUES (1);",
    );
    assert!(result.is_ok());
    let count: i64 = conn
        .query_row("SELECT COUNT(*) FROM t", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 1);
}

#[test]
fn test_sequence_invalid_sql() {
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    let result = execute_sequence(&conn, None, TIMEOUT, "INVALID SQL STATEMENT");
    assert!(result.is_err());
}

#[test]
fn test_sequence_empty() {
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    let result = execute_sequence(&conn, None, TIMEOUT, "");
    assert!(result.is_ok());
}

// ============================================================================
// execute_describe
// ============================================================================

#[test]
fn test_describe_select() {
    let conn = test_conn();
    let result = execute_describe(&conn, None, TIMEOUT, "SELECT id, name FROM t WHERE id = ?1").unwrap();
    assert_eq!(result.cols.len(), 2);
    assert_eq!(result.cols[0].name, "id");
    assert_eq!(result.cols[1].name, "name");
    assert_eq!(result.params.len(), 1);
    assert!(result.is_readonly);
}

#[test]
fn test_describe_insert() {
    let conn = test_conn();
    let result = execute_describe(&conn, None, TIMEOUT, "INSERT INTO t VALUES (?1, ?2, ?3)").unwrap();
    assert!(!result.is_readonly);
    assert_eq!(result.params.len(), 3);
}

#[test]
fn test_describe_named_params() {
    let conn = test_conn();
    let result =
        execute_describe(&conn, None, TIMEOUT, "SELECT * FROM t WHERE id = :id AND name = :name")
            .unwrap();
    assert_eq!(result.params.len(), 2);
    assert_eq!(result.params[0].name, Some(":id".to_string()));
    assert_eq!(result.params[1].name, Some(":name".to_string()));
}

#[test]
fn test_describe_invalid_sql() {
    let conn = test_conn();
    let result = execute_describe(&conn, None, TIMEOUT, "SELECTT invalid");
    assert!(result.is_err());
}

// ============================================================================
// evaluate_condition
// ============================================================================

#[test]
fn test_evaluate_condition_and() {
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    let results: Vec<Option<StmtResult>> = vec![
        Some(StmtResult {
            cols: vec![],
            rows: vec![],
            affected_row_count: 0,
            last_insert_rowid: None,
            replication_index: None,
        }),
        Some(StmtResult {
            cols: vec![],
            rows: vec![],
            affected_row_count: 0,
            last_insert_rowid: None,
            replication_index: None,
        }),
    ];
    let errors: Vec<Option<HranaError>> = vec![None, None];

    let cond = BatchCondition::And {
        conds: vec![
            BatchCondition::Ok { step: 0 },
            BatchCondition::Ok { step: 1 },
        ],
    };
    assert!(evaluate_condition(&cond, &results, &errors, &conn));

    let cond_fail = BatchCondition::And {
        conds: vec![
            BatchCondition::Ok { step: 0 },
            BatchCondition::Ok { step: 2 }, // out of bounds
        ],
    };
    assert!(!evaluate_condition(&cond_fail, &results, &errors, &conn));
}

#[test]
fn test_evaluate_condition_or() {
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    let results: Vec<Option<StmtResult>> = vec![None];
    let errors: Vec<Option<HranaError>> = vec![Some(HranaError {
        message: "err".into(),
        code: "UNKNOWN".into(),
    })];

    let cond = BatchCondition::Or {
        conds: vec![
            BatchCondition::Ok { step: 0 },    // false
            BatchCondition::Error { step: 0 },  // true
        ],
    };
    assert!(evaluate_condition(&cond, &results, &errors, &conn));
}

// ============================================================================
// Query timer integration
// ============================================================================

#[test]
fn test_execute_with_query_timer() {
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    let timer = hrana_server::apply_query_timeout(&conn, Duration::from_secs(5));

    let stmt = HranaStmt {
        sql: "SELECT 1".to_string(),
        args: vec![],
        named_args: vec![],
        want_rows: true,
    };
    let result = execute_hrana_stmt(&conn, Some(&timer), TIMEOUT, &stmt).unwrap();
    assert_eq!(result.rows.len(), 1);
}

// Regression: query timeout actually interrupts long-running queries
#[test]
fn test_query_timeout_interrupts() {
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    // Very short timeout — 1ms
    let timer = hrana_server::apply_query_timeout(&conn, Duration::from_millis(1));

    // Create a table with enough rows to trigger the progress handler
    conn.execute_batch("CREATE TABLE big (id INTEGER)").unwrap();
    for i in 0..1000 {
        conn.execute("INSERT INTO big VALUES (?1)", [i]).unwrap();
    }

    // Cross-join to produce a massive result set that will take time
    let stmt = HranaStmt {
        sql: "SELECT COUNT(*) FROM big a, big b, big c".to_string(),
        args: vec![],
        named_args: vec![],
        want_rows: true,
    };

    // Reset timer just before execution to apply the 1ms timeout
    hrana_server::backend::reset_query_timer_with_timeout(&timer, Duration::from_millis(1));
    let result = execute_hrana_stmt(&conn, Some(&timer), Duration::from_millis(1), &stmt);
    assert!(result.is_err(), "Query should be interrupted by timeout");
    let err = result.unwrap_err();
    assert_eq!(err.code, "QUERY_TIMEOUT");
}

// Regression: named arg with @prefix works
#[test]
fn test_execute_named_arg_at_prefix() {
    let conn = test_conn();
    conn.execute("INSERT INTO t VALUES (1, 'Alice', 95.5)", [])
        .unwrap();

    let stmt = HranaStmt {
        sql: "SELECT name FROM t WHERE id = @id".to_string(),
        args: vec![],
        named_args: vec![HranaNamedArg {
            name: "id".to_string(),
            value: HranaValue::Integer {
                value: "1".to_string(),
            },
        }],
        want_rows: true,
    };
    let result = execute_hrana_stmt(&conn, None, TIMEOUT, &stmt).unwrap();
    assert_eq!(result.rows.len(), 1);
}
