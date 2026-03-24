//! Tests for request validation and mutation detection.

use hrana_server::validate::*;
use hrana_server::types::*;
use hrana_server::backend::HranaConfig;

// ============================================================================
// is_sql_mutation
// ============================================================================

#[test]
fn test_mutation_insert() {
    assert!(is_sql_mutation("INSERT INTO t VALUES (1)"));
}

#[test]
fn test_mutation_update() {
    assert!(is_sql_mutation("UPDATE t SET x = 1"));
}

#[test]
fn test_mutation_delete() {
    assert!(is_sql_mutation("DELETE FROM t WHERE id = 1"));
}

#[test]
fn test_mutation_create() {
    assert!(is_sql_mutation("CREATE TABLE t (id INTEGER)"));
}

#[test]
fn test_mutation_drop() {
    assert!(is_sql_mutation("DROP TABLE t"));
}

#[test]
fn test_mutation_alter() {
    assert!(is_sql_mutation("ALTER TABLE t ADD COLUMN x INTEGER"));
}

#[test]
fn test_mutation_replace() {
    assert!(is_sql_mutation("REPLACE INTO t VALUES (1)"));
}

#[test]
fn test_mutation_vacuum() {
    assert!(is_sql_mutation("VACUUM"));
}

#[test]
fn test_mutation_reindex() {
    assert!(is_sql_mutation("REINDEX"));
}

#[test]
fn test_mutation_attach() {
    assert!(is_sql_mutation("ATTACH DATABASE ':memory:' AS db2"));
}

#[test]
fn test_mutation_detach() {
    assert!(is_sql_mutation("DETACH DATABASE db2"));
}

#[test]
fn test_not_mutation_select() {
    assert!(!is_sql_mutation("SELECT * FROM t"));
}

#[test]
fn test_not_mutation_pragma() {
    assert!(!is_sql_mutation("PRAGMA table_info(t)"));
}

#[test]
fn test_not_mutation_explain() {
    assert!(!is_sql_mutation("EXPLAIN SELECT 1"));
}

#[test]
fn test_not_mutation_begin() {
    assert!(!is_sql_mutation("BEGIN"));
}

#[test]
fn test_not_mutation_commit() {
    assert!(!is_sql_mutation("COMMIT"));
}

#[test]
fn test_not_mutation_rollback() {
    assert!(!is_sql_mutation("ROLLBACK"));
}

#[test]
fn test_mutation_case_insensitive() {
    assert!(is_sql_mutation("insert into t values (1)"));
    assert!(is_sql_mutation("  INSERT INTO t VALUES (1)"));
}

#[test]
fn test_mutation_with_leading_whitespace() {
    assert!(is_sql_mutation("  \t\n  DELETE FROM t"));
}

#[test]
fn test_mutation_empty_string() {
    assert!(!is_sql_mutation(""));
}

#[test]
fn test_mutation_whitespace_only() {
    assert!(!is_sql_mutation("   \t\n  "));
}

// Regression: SQL comments before mutation keyword
#[test]
fn test_mutation_with_line_comment() {
    assert!(is_sql_mutation("-- this is a comment\nINSERT INTO t VALUES (1)"));
}

#[test]
fn test_mutation_with_block_comment() {
    assert!(is_sql_mutation("/* comment */ DELETE FROM t"));
}

#[test]
fn test_mutation_with_multiple_comments() {
    assert!(is_sql_mutation("-- first\n/* second */ INSERT INTO t VALUES (1)"));
}

#[test]
fn test_not_mutation_comment_before_select() {
    assert!(!is_sql_mutation("-- comment\nSELECT 1"));
}

#[test]
fn test_not_mutation_block_comment_before_select() {
    assert!(!is_sql_mutation("/* comment */ SELECT 1"));
}

#[test]
fn test_mutation_comment_only_no_sql() {
    assert!(!is_sql_mutation("-- just a comment"));
}

#[test]
fn test_mutation_unterminated_block_comment() {
    assert!(!is_sql_mutation("/* unterminated INSERT"));
}

// ============================================================================
// stream_request_has_mutation
// ============================================================================

#[test]
fn test_stream_mutation_execute_write() {
    let req = StreamRequest::Execute {
        stmt: HranaStmt {
            sql: "INSERT INTO t VALUES (1)".to_string(),
            args: vec![],
            named_args: vec![],
            want_rows: false,
        },
    };
    assert!(stream_request_has_mutation(&req));
}

#[test]
fn test_stream_mutation_execute_read() {
    let req = StreamRequest::Execute {
        stmt: HranaStmt {
            sql: "SELECT 1".to_string(),
            args: vec![],
            named_args: vec![],
            want_rows: true,
        },
    };
    assert!(!stream_request_has_mutation(&req));
}

#[test]
fn test_stream_mutation_batch_with_write() {
    let req = StreamRequest::Batch {
        batch: HranaBatch {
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
                        sql: "INSERT INTO t VALUES (1)".to_string(),
                        args: vec![],
                        named_args: vec![],
                        want_rows: false,
                    },
                    condition: None,
                },
            ],
        },
    };
    assert!(stream_request_has_mutation(&req));
}

#[test]
fn test_stream_mutation_batch_readonly() {
    let req = StreamRequest::Batch {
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
    assert!(!stream_request_has_mutation(&req));
}

#[test]
fn test_stream_mutation_sequence_write() {
    assert!(stream_request_has_mutation(&StreamRequest::Sequence {
        sql: "CREATE TABLE t (id INTEGER)".to_string(),
    }));
}

#[test]
fn test_stream_mutation_sequence_read() {
    assert!(!stream_request_has_mutation(&StreamRequest::Sequence {
        sql: "SELECT 1".to_string(),
    }));
}

#[test]
fn test_stream_mutation_close() {
    assert!(!stream_request_has_mutation(&StreamRequest::Close));
}

#[test]
fn test_stream_mutation_get_autocommit() {
    assert!(!stream_request_has_mutation(&StreamRequest::GetAutocommit));
}

#[test]
fn test_stream_mutation_describe() {
    assert!(!stream_request_has_mutation(&StreamRequest::Describe {
        sql: "SELECT 1".to_string(),
    }));
}

// ============================================================================
// validate_pipeline
// ============================================================================

fn make_select_request() -> StreamRequest {
    StreamRequest::Execute {
        stmt: HranaStmt {
            sql: "SELECT 1".to_string(),
            args: vec![],
            named_args: vec![],
            want_rows: true,
        },
    }
}

#[test]
fn test_validate_pipeline_ok() {
    let config = HranaConfig::default();
    let requests = vec![make_select_request()];
    assert!(validate_pipeline(&requests, &config).is_ok());
}

#[test]
fn test_validate_pipeline_too_many_requests() {
    let config = HranaConfig {
        max_pipeline_requests: 2,
        ..HranaConfig::default()
    };
    let requests = vec![make_select_request(), make_select_request(), make_select_request()];
    let err = validate_pipeline(&requests, &config).unwrap_err();
    assert!(format!("{err}").contains("maximum of 2 requests"));
}

#[test]
fn test_validate_pipeline_sql_too_long() {
    let config = HranaConfig {
        max_sql_length: 10,
        ..HranaConfig::default()
    };
    let requests = vec![StreamRequest::Execute {
        stmt: HranaStmt {
            sql: "SELECT * FROM very_long_table_name".to_string(),
            args: vec![],
            named_args: vec![],
            want_rows: true,
        },
    }];
    let err = validate_pipeline(&requests, &config).unwrap_err();
    assert!(format!("{err}").contains("maximum length"));
}

#[test]
fn test_validate_pipeline_batch_too_many_steps() {
    let config = HranaConfig {
        max_batch_steps: 1,
        ..HranaConfig::default()
    };
    let requests = vec![StreamRequest::Batch {
        batch: HranaBatch {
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
                        sql: "SELECT 2".to_string(),
                        args: vec![],
                        named_args: vec![],
                        want_rows: true,
                    },
                    condition: None,
                },
            ],
        },
    }];
    let err = validate_pipeline(&requests, &config).unwrap_err();
    assert!(format!("{err}").contains("maximum of 1 steps"));
}

#[test]
fn test_validate_pipeline_condition_too_deep() {
    let config = HranaConfig::default();

    // Build a condition with depth > MAX_CONDITION_DEPTH
    let mut cond = BatchCondition::Ok { step: 0 };
    for _ in 0..33 {
        cond = BatchCondition::Not {
            cond: Box::new(cond),
        };
    }

    let requests = vec![StreamRequest::Batch {
        batch: HranaBatch {
            steps: vec![HranaBatchStep {
                stmt: HranaStmt {
                    sql: "SELECT 1".to_string(),
                    args: vec![],
                    named_args: vec![],
                    want_rows: true,
                },
                condition: Some(cond),
            }],
        },
    }];
    let err = validate_pipeline(&requests, &config).unwrap_err();
    assert!(format!("{err}").contains("nesting depth"));
}

#[test]
fn test_validate_pipeline_empty_requests_ok() {
    let config = HranaConfig::default();
    assert!(validate_pipeline(&[], &config).is_ok());
}

#[test]
fn test_validate_sequence_sql_too_long() {
    let config = HranaConfig {
        max_sql_length: 5,
        ..HranaConfig::default()
    };
    let requests = vec![StreamRequest::Sequence {
        sql: "CREATE TABLE t (id INTEGER PRIMARY KEY)".to_string(),
    }];
    assert!(validate_pipeline(&requests, &config).is_err());
}

#[test]
fn test_validate_describe_sql_too_long() {
    let config = HranaConfig {
        max_sql_length: 5,
        ..HranaConfig::default()
    };
    let requests = vec![StreamRequest::Describe {
        sql: "SELECT * FROM very_long_table_name".to_string(),
    }];
    assert!(validate_pipeline(&requests, &config).is_err());
}

#[test]
fn test_validate_close_always_ok() {
    let config = HranaConfig {
        max_sql_length: 0,
        ..HranaConfig::default()
    };
    let requests = vec![StreamRequest::Close];
    assert!(validate_pipeline(&requests, &config).is_ok());
}

#[test]
fn test_validate_get_autocommit_always_ok() {
    let config = HranaConfig {
        max_sql_length: 0,
        ..HranaConfig::default()
    };
    let requests = vec![StreamRequest::GetAutocommit];
    assert!(validate_pipeline(&requests, &config).is_ok());
}
