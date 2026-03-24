//! Tests for hrana protocol type serialization/deserialization and value conversion.

use hrana_server::types::*;

// ============================================================================
// HranaValue serialization
// ============================================================================

#[test]
fn test_hrana_value_null_serialize() {
    let v = HranaValue::Null;
    let json = serde_json::to_string(&v).unwrap();
    assert_eq!(json, r#"{"type":"null"}"#);
}

#[test]
fn test_hrana_value_integer_serialize() {
    let v = HranaValue::Integer {
        value: "42".to_string(),
    };
    let json = serde_json::to_string(&v).unwrap();
    assert_eq!(json, r#"{"type":"integer","value":"42"}"#);
}

#[test]
fn test_hrana_value_float_serialize() {
    let v = HranaValue::Float { value: 3.14 };
    let json = serde_json::to_string(&v).unwrap();
    assert!(json.contains("\"type\":\"float\""));
    assert!(json.contains("3.14"));
}

#[test]
fn test_hrana_value_text_serialize() {
    let v = HranaValue::Text {
        value: "hello".to_string(),
    };
    let json = serde_json::to_string(&v).unwrap();
    assert_eq!(json, r#"{"type":"text","value":"hello"}"#);
}

#[test]
fn test_hrana_value_blob_serialize() {
    let v = HranaValue::Blob {
        base64: "AQID".to_string(),
    };
    let json = serde_json::to_string(&v).unwrap();
    assert_eq!(json, r#"{"type":"blob","base64":"AQID"}"#);
}

// ============================================================================
// HranaValue deserialization
// ============================================================================

#[test]
fn test_hrana_value_null_deserialize() {
    let v: HranaValue = serde_json::from_str(r#"{"type":"null"}"#).unwrap();
    assert_eq!(v, HranaValue::Null);
}

#[test]
fn test_hrana_value_integer_deserialize() {
    let v: HranaValue = serde_json::from_str(r#"{"type":"integer","value":"9223372036854775807"}"#).unwrap();
    assert_eq!(
        v,
        HranaValue::Integer {
            value: "9223372036854775807".to_string()
        }
    );
}

#[test]
fn test_hrana_value_text_deserialize() {
    let v: HranaValue = serde_json::from_str(r#"{"type":"text","value":"hello"}"#).unwrap();
    assert_eq!(
        v,
        HranaValue::Text {
            value: "hello".to_string()
        }
    );
}

#[test]
fn test_hrana_value_blob_deserialize() {
    let v: HranaValue = serde_json::from_str(r#"{"type":"blob","base64":"AQID"}"#).unwrap();
    assert_eq!(
        v,
        HranaValue::Blob {
            base64: "AQID".to_string()
        }
    );
}

// ============================================================================
// Value conversion: HranaValue -> rusqlite
// ============================================================================

#[test]
fn test_hrana_null_to_sql() {
    let result = hrana_value_to_sql(&HranaValue::Null).unwrap();
    match result {
        rusqlite::types::ToSqlOutput::Owned(rusqlite::types::Value::Null) => {}
        other => panic!("Expected Null, got {:?}", other),
    }
}

#[test]
fn test_hrana_integer_to_sql() {
    let val = HranaValue::Integer {
        value: "42".to_string(),
    };
    let result = hrana_value_to_sql(&val).unwrap();
    match result {
        rusqlite::types::ToSqlOutput::Owned(rusqlite::types::Value::Integer(42)) => {}
        other => panic!("Expected Integer(42), got {:?}", other),
    }
}

#[test]
fn test_hrana_integer_overflow_to_sql() {
    // Value too large for i64 falls back to text
    let val = HranaValue::Integer {
        value: "99999999999999999999".to_string(),
    };
    let result = hrana_value_to_sql(&val).unwrap();
    match result {
        rusqlite::types::ToSqlOutput::Owned(rusqlite::types::Value::Text(ref s)) => {
            assert_eq!(s, "99999999999999999999");
        }
        other => panic!("Expected Text fallback, got {:?}", other),
    }
}

#[test]
fn test_hrana_float_to_sql() {
    let val = HranaValue::Float { value: 2.718 };
    let result = hrana_value_to_sql(&val).unwrap();
    match result {
        rusqlite::types::ToSqlOutput::Owned(rusqlite::types::Value::Real(f)) => {
            assert!((f - 2.718).abs() < 1e-10);
        }
        other => panic!("Expected Real, got {:?}", other),
    }
}

#[test]
fn test_hrana_text_to_sql() {
    let val = HranaValue::Text {
        value: "hello".to_string(),
    };
    let result = hrana_value_to_sql(&val).unwrap();
    match result {
        rusqlite::types::ToSqlOutput::Borrowed(rusqlite::types::ValueRef::Text(bytes)) => {
            assert_eq!(std::str::from_utf8(bytes).unwrap(), "hello");
        }
        other => panic!("Expected Borrowed Text, got {:?}", other),
    }
}

#[test]
fn test_hrana_blob_to_sql() {
    let val = HranaValue::Blob {
        base64: "AQID".to_string(), // [1, 2, 3]
    };
    let result = hrana_value_to_sql(&val).unwrap();
    match result {
        rusqlite::types::ToSqlOutput::Owned(rusqlite::types::Value::Blob(ref bytes)) => {
            assert_eq!(bytes, &vec![1, 2, 3]);
        }
        other => panic!("Expected Blob, got {:?}", other),
    }
}

#[test]
fn test_hrana_blob_invalid_base64() {
    let val = HranaValue::Blob {
        base64: "!!!invalid!!!".to_string(),
    };
    let result = hrana_value_to_sql(&val);
    assert!(result.is_err());
    let err = result.unwrap_err();
    assert_eq!(err.code, "INVALID_ARGUMENT");
}

// ============================================================================
// Value conversion: rusqlite -> HranaValue
// ============================================================================

#[test]
fn test_sql_null_to_hrana() {
    let v = sql_value_to_hrana(rusqlite::types::ValueRef::Null);
    assert_eq!(v, HranaValue::Null);
}

#[test]
fn test_sql_integer_to_hrana() {
    let v = sql_value_to_hrana(rusqlite::types::ValueRef::Integer(42));
    assert_eq!(
        v,
        HranaValue::Integer {
            value: "42".to_string()
        }
    );
}

#[test]
fn test_sql_real_to_hrana() {
    let v = sql_value_to_hrana(rusqlite::types::ValueRef::Real(3.14));
    match v {
        HranaValue::Float { value } => assert!((value - 3.14).abs() < 1e-10),
        other => panic!("Expected Float, got {:?}", other),
    }
}

#[test]
fn test_sql_text_to_hrana() {
    let v = sql_value_to_hrana(rusqlite::types::ValueRef::Text(b"hello"));
    assert_eq!(
        v,
        HranaValue::Text {
            value: "hello".to_string()
        }
    );
}

#[test]
fn test_sql_blob_to_hrana() {
    let v = sql_value_to_hrana(rusqlite::types::ValueRef::Blob(&[1, 2, 3]));
    assert_eq!(
        v,
        HranaValue::Blob {
            base64: "AQID".to_string()
        }
    );
}

// ============================================================================
// Value roundtrip
// ============================================================================

#[test]
fn test_integer_roundtrip() {
    let original = HranaValue::Integer {
        value: "-9223372036854775808".to_string(), // i64::MIN
    };
    let json = serde_json::to_string(&original).unwrap();
    let deserialized: HranaValue = serde_json::from_str(&json).unwrap();
    assert_eq!(original, deserialized);
}

#[test]
fn test_max_i64_roundtrip() {
    let v = HranaValue::Integer {
        value: i64::MAX.to_string(),
    };
    let sql = hrana_value_to_sql(&v).unwrap();
    match sql {
        rusqlite::types::ToSqlOutput::Owned(rusqlite::types::Value::Integer(i)) => {
            assert_eq!(i, i64::MAX);
        }
        other => panic!("Expected Integer, got {:?}", other),
    }
}

// ============================================================================
// map_sql_error
// ============================================================================

#[test]
fn test_map_sql_error_parse_error() {
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    let err = conn.prepare("SELECT * FROMM invalid").unwrap_err();
    let hrana_err = map_sql_error(&err);
    assert_eq!(hrana_err.code, "SQL_PARSE_ERROR");
}

#[test]
fn test_map_sql_error_generic() {
    // rusqlite::Error::InvalidQuery doesn't match specific patterns
    let err = rusqlite::Error::InvalidQuery;
    let hrana_err = map_sql_error(&err);
    assert_eq!(hrana_err.code, "UNKNOWN");
    assert_eq!(hrana_err.message, "SQL execution error");
}

// ============================================================================
// PipelineRequest deserialization
// ============================================================================

#[test]
fn test_pipeline_request_deserialize() {
    let json = r#"{
        "baton": null,
        "requests": [
            {"type": "execute", "stmt": {"sql": "SELECT 1"}},
            {"type": "close"}
        ]
    }"#;
    let req: PipelineRequest = serde_json::from_str(json).unwrap();
    assert!(req.baton.is_none());
    assert_eq!(req.requests.len(), 2);
}

#[test]
fn test_pipeline_request_with_baton() {
    let json = r#"{
        "baton": "abc123",
        "requests": [{"type": "execute", "stmt": {"sql": "SELECT 1"}}]
    }"#;
    let req: PipelineRequest = serde_json::from_str(json).unwrap();
    assert_eq!(req.baton.as_deref(), Some("abc123"));
}

#[test]
fn test_execute_request_with_args() {
    let json = r#"{
        "baton": null,
        "requests": [{
            "type": "execute",
            "stmt": {
                "sql": "SELECT ?1, ?2",
                "args": [
                    {"type": "integer", "value": "42"},
                    {"type": "text", "value": "hello"}
                ]
            }
        }]
    }"#;
    let req: PipelineRequest = serde_json::from_str(json).unwrap();
    match &req.requests[0] {
        StreamRequest::Execute { stmt } => {
            assert_eq!(stmt.args.len(), 2);
            assert!(stmt.want_rows); // default true
        }
        other => panic!("Expected Execute, got {:?}", other),
    }
}

#[test]
fn test_execute_request_want_rows_false() {
    let json = r#"{
        "baton": null,
        "requests": [{
            "type": "execute",
            "stmt": {"sql": "INSERT INTO t VALUES (1)", "want_rows": false}
        }]
    }"#;
    let req: PipelineRequest = serde_json::from_str(json).unwrap();
    match &req.requests[0] {
        StreamRequest::Execute { stmt } => {
            assert!(!stmt.want_rows);
        }
        other => panic!("Expected Execute, got {:?}", other),
    }
}

#[test]
fn test_batch_request_with_conditions() {
    let json = r#"{
        "baton": null,
        "requests": [{
            "type": "batch",
            "batch": {
                "steps": [
                    {"stmt": {"sql": "BEGIN"}},
                    {"stmt": {"sql": "INSERT INTO t VALUES (1)"}, "condition": {"type": "ok", "step": 0}},
                    {"stmt": {"sql": "COMMIT"}, "condition": {"type": "ok", "step": 1}}
                ]
            }
        }]
    }"#;
    let req: PipelineRequest = serde_json::from_str(json).unwrap();
    match &req.requests[0] {
        StreamRequest::Batch { batch } => {
            assert_eq!(batch.steps.len(), 3);
            assert!(batch.steps[0].condition.is_none());
            assert!(batch.steps[1].condition.is_some());
        }
        other => panic!("Expected Batch, got {:?}", other),
    }
}

#[test]
fn test_named_args_deserialize() {
    let json = r#"{
        "baton": null,
        "requests": [{
            "type": "execute",
            "stmt": {
                "sql": "SELECT :name",
                "named_args": [{"name": "name", "value": {"type": "text", "value": "Alice"}}]
            }
        }]
    }"#;
    let req: PipelineRequest = serde_json::from_str(json).unwrap();
    match &req.requests[0] {
        StreamRequest::Execute { stmt } => {
            assert_eq!(stmt.named_args.len(), 1);
            assert_eq!(stmt.named_args[0].name, "name");
        }
        other => panic!("Expected Execute, got {:?}", other),
    }
}

#[test]
fn test_get_autocommit_request() {
    let json = r#"{"baton": null, "requests": [{"type": "get_autocommit"}]}"#;
    let req: PipelineRequest = serde_json::from_str(json).unwrap();
    matches!(&req.requests[0], StreamRequest::GetAutocommit);
}

#[test]
fn test_describe_request() {
    let json = r#"{"baton": null, "requests": [{"type": "describe", "sql": "SELECT ?1"}]}"#;
    let req: PipelineRequest = serde_json::from_str(json).unwrap();
    match &req.requests[0] {
        StreamRequest::Describe { sql } => assert_eq!(sql, "SELECT ?1"),
        other => panic!("Expected Describe, got {:?}", other),
    }
}

#[test]
fn test_sequence_request() {
    let json = r#"{"baton": null, "requests": [{"type": "sequence", "sql": "CREATE TABLE t (id INTEGER); INSERT INTO t VALUES (1)"}]}"#;
    let req: PipelineRequest = serde_json::from_str(json).unwrap();
    matches!(&req.requests[0], StreamRequest::Sequence { .. });
}

// ============================================================================
// CursorRequest deserialization
// ============================================================================

#[test]
fn test_cursor_request_deserialize() {
    let json = r#"{
        "baton": null,
        "batch": {
            "steps": [
                {"stmt": {"sql": "SELECT 1 as num"}}
            ]
        }
    }"#;
    let req: CursorRequest = serde_json::from_str(json).unwrap();
    assert!(req.baton.is_none());
    assert_eq!(req.batch.steps.len(), 1);
}

// ============================================================================
// BatchCondition depth
// ============================================================================

#[test]
fn test_condition_depth_leaf() {
    let cond = BatchCondition::Ok { step: 0 };
    assert_eq!(cond.depth(), 1);
}

#[test]
fn test_condition_depth_not() {
    let cond = BatchCondition::Not {
        cond: Box::new(BatchCondition::Ok { step: 0 }),
    };
    assert_eq!(cond.depth(), 2);
}

#[test]
fn test_condition_depth_nested() {
    let cond = BatchCondition::And {
        conds: vec![
            BatchCondition::Ok { step: 0 },
            BatchCondition::Not {
                cond: Box::new(BatchCondition::Or {
                    conds: vec![
                        BatchCondition::Error { step: 1 },
                        BatchCondition::IsAutocommit,
                    ],
                }),
            },
        ],
    };
    // And(1) -> Not(1) -> Or(1) -> leaf(1) = 4
    assert_eq!(cond.depth(), 4);
}

#[test]
fn test_condition_depth_empty_and() {
    let cond = BatchCondition::And { conds: vec![] };
    assert_eq!(cond.depth(), 1); // 1 + max of empty = 1
}

// ============================================================================
// PipelineResponse serialization
// ============================================================================

#[test]
fn test_pipeline_response_serialize() {
    let resp = PipelineResponse {
        baton: Some("abc".to_string()),
        base_url: None,
        results: vec![StreamResult::Ok {
            response: StreamResponse::Execute {
                result: StmtResult {
                    cols: vec![ColumnInfo {
                        name: "x".to_string(),
                        decltype: None,
                    }],
                    rows: vec![vec![HranaValue::Integer {
                        value: "1".to_string(),
                    }]],
                    affected_row_count: 0,
                    last_insert_rowid: None,
                    replication_index: None,
                },
            },
        }],
    };
    let json = serde_json::to_string(&resp).unwrap();
    assert!(json.contains("\"baton\":\"abc\""));
    assert!(json.contains("\"type\":\"ok\""));
    assert!(json.contains("\"type\":\"execute\""));
}

#[test]
fn test_stream_result_error_serialize() {
    let result = StreamResult::Error {
        error: HranaError {
            message: "boom".to_string(),
            code: "UNKNOWN".to_string(),
        },
    };
    let json = serde_json::to_string(&result).unwrap();
    assert!(json.contains("\"type\":\"error\""));
    assert!(json.contains("\"message\":\"boom\""));
}

// ============================================================================
// CursorEntry serialization
// ============================================================================

#[test]
fn test_cursor_entry_step_begin_serialize() {
    let entry = CursorEntry::StepBegin {
        step: 0,
        cols: vec![ColumnInfo {
            name: "id".to_string(),
            decltype: Some("INTEGER".to_string()),
        }],
    };
    let json = serde_json::to_string(&entry).unwrap();
    assert!(json.contains("\"type\":\"step_begin\""));
    assert!(json.contains("\"step\":0"));
}

#[test]
fn test_cursor_entry_row_serialize() {
    let entry = CursorEntry::Row {
        row: vec![HranaValue::Text {
            value: "hi".to_string(),
        }],
    };
    let json = serde_json::to_string(&entry).unwrap();
    assert!(json.contains("\"type\":\"row\""));
}

#[test]
fn test_cursor_entry_step_end_serialize() {
    let entry = CursorEntry::StepEnd {
        affected_row_count: 5,
        last_insert_rowid: Some("10".to_string()),
    };
    let json = serde_json::to_string(&entry).unwrap();
    assert!(json.contains("\"type\":\"step_end\""));
    assert!(json.contains("\"affected_row_count\":5"));
}

#[test]
fn test_cursor_entry_step_error_serialize() {
    let entry = CursorEntry::StepError {
        step: 2,
        error: HranaError {
            message: "oops".to_string(),
            code: "CONSTRAINT_VIOLATION".to_string(),
        },
    };
    let json = serde_json::to_string(&entry).unwrap();
    assert!(json.contains("\"type\":\"step_error\""));
    assert!(json.contains("\"step\":2"));
}
