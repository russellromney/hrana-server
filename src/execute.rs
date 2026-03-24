//! SQL statement execution against rusqlite connections.
//!
//! Implements execute, batch, sequence, and describe operations
//! per the hrana v2/v3 specification.

use crate::backend::{reset_query_timer_with_timeout, QueryTimer};
use crate::types::*;
use std::time::Duration;

/// Execute a single Hrana statement against a rusqlite connection.
///
/// If a `query_timer` is provided, resets it with the given `query_timeout`
/// before execution. This enforces per-statement timeouts via the rusqlite
/// progress handler set up by `apply_query_timeout`.
pub fn execute_hrana_stmt(
    conn: &rusqlite::Connection,
    query_timer: Option<&QueryTimer>,
    query_timeout: Duration,
    stmt: &HranaStmt,
) -> Result<StmtResult, HranaError> {
    if let Some(timer) = query_timer {
        reset_query_timer_with_timeout(timer, query_timeout);
    }

    let mut prepared = conn.prepare(&stmt.sql).map_err(|e| map_sql_error(&e))?;
    let column_count = prepared.column_count();

    // Bind positional args (1-based indices)
    let positional_params: Vec<_> = stmt
        .args
        .iter()
        .map(hrana_value_to_sql)
        .collect::<Result<Vec<_>, _>>()?;
    for (i, param) in positional_params.iter().enumerate() {
        prepared
            .raw_bind_parameter(i + 1, param)
            .map_err(|e| map_sql_error(&e))?;
    }

    // Bind named args (if any)
    let named_params: Vec<_> = stmt
        .named_args
        .iter()
        .map(|na| hrana_value_to_sql(&na.value))
        .collect::<Result<Vec<_>, _>>()?;
    for (i, na) in stmt.named_args.iter().enumerate() {
        let name = &na.name;
        let idx = prepared
            .parameter_index(&format!(":{name}"))
            .ok()
            .flatten()
            .or_else(|| {
                prepared
                    .parameter_index(&format!("${name}"))
                    .ok()
                    .flatten()
            })
            .or_else(|| {
                prepared
                    .parameter_index(&format!("@{name}"))
                    .ok()
                    .flatten()
            })
            .or_else(|| prepared.parameter_index(name).ok().flatten());

        match idx {
            Some(idx) => {
                prepared
                    .raw_bind_parameter(idx, &named_params[i])
                    .map_err(|e| map_sql_error(&e))?;
            }
            None => {
                return Err(HranaError {
                    message: format!("Unknown parameter name: {name}"),
                    code: "INVALID_ARGUMENT".to_string(),
                });
            }
        }
    }

    // Column metadata
    let cols: Vec<ColumnInfo> = prepared
        .columns()
        .iter()
        .map(|c| ColumnInfo {
            name: c.name().to_string(),
            decltype: c.decl_type().map(|s| s.to_string()),
        })
        .collect();

    if column_count > 0 && stmt.want_rows {
        // Query that returns rows
        let rows: Vec<Vec<HranaValue>> = prepared
            .raw_query()
            .mapped(|row| {
                let mut values = Vec::with_capacity(column_count);
                for i in 0..column_count {
                    values.push(sql_value_to_hrana(row.get_ref(i)?));
                }
                Ok(values)
            })
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| map_sql_error(&e))?;

        Ok(StmtResult {
            cols,
            rows,
            affected_row_count: 0,
            last_insert_rowid: None,
            replication_index: None,
        })
    } else if column_count > 0 {
        // Has columns but want_rows=false — run query but discard rows
        let _ = prepared
            .raw_query()
            .mapped(|_row| Ok(()))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| map_sql_error(&e))?;
        let affected = conn.changes();
        let last_rowid = conn.last_insert_rowid();

        Ok(StmtResult {
            cols,
            rows: vec![],
            affected_row_count: affected,
            last_insert_rowid: Some(last_rowid.to_string()),
            replication_index: None,
        })
    } else {
        // Statement that doesn't return rows (INSERT, UPDATE, DELETE, CREATE, etc.)
        let affected = prepared.raw_execute().map_err(|e| map_sql_error(&e))? as u64;
        let last_rowid = conn.last_insert_rowid();

        Ok(StmtResult {
            cols: vec![],
            rows: vec![],
            affected_row_count: affected,
            last_insert_rowid: Some(last_rowid.to_string()),
            replication_index: None,
        })
    }
}

/// Execute a batch of steps with conditional execution.
///
/// Each step may have an optional condition referencing outcomes of prior steps.
/// Steps whose condition evaluates to false are skipped (both result and error
/// remain None for that step).
pub fn execute_batch(
    conn: &rusqlite::Connection,
    query_timer: Option<&QueryTimer>,
    query_timeout: Duration,
    batch: &HranaBatch,
) -> BatchResult {
    let step_count = batch.steps.len();
    let mut step_results: Vec<Option<StmtResult>> = vec![None; step_count];
    let mut step_errors: Vec<Option<HranaError>> = vec![None; step_count];

    for (i, step) in batch.steps.iter().enumerate() {
        let should_execute = match &step.condition {
            None => true,
            Some(cond) => evaluate_condition(cond, &step_results, &step_errors, conn),
        };

        if !should_execute {
            continue;
        }

        match execute_hrana_stmt(conn, query_timer, query_timeout, &step.stmt) {
            Ok(result) => step_results[i] = Some(result),
            Err(error) => step_errors[i] = Some(error),
        }
    }

    BatchResult {
        step_results,
        step_errors,
    }
}

/// Evaluate a batch condition against previous step outcomes.
pub fn evaluate_condition(
    cond: &BatchCondition,
    step_results: &[Option<StmtResult>],
    step_errors: &[Option<HranaError>],
    conn: &rusqlite::Connection,
) -> bool {
    match cond {
        BatchCondition::Ok { step } => step_results.get(*step).is_some_and(|r| r.is_some()),
        BatchCondition::Error { step } => step_errors.get(*step).is_some_and(|e| e.is_some()),
        BatchCondition::Not { cond } => {
            !evaluate_condition(cond, step_results, step_errors, conn)
        }
        BatchCondition::And { conds } => conds
            .iter()
            .all(|c| evaluate_condition(c, step_results, step_errors, conn)),
        BatchCondition::Or { conds } => conds
            .iter()
            .any(|c| evaluate_condition(c, step_results, step_errors, conn)),
        BatchCondition::IsAutocommit => conn.is_autocommit(),
    }
}

/// Execute a sequence (multi-statement SQL text) via execute_batch.
pub fn execute_sequence(
    conn: &rusqlite::Connection,
    query_timer: Option<&QueryTimer>,
    query_timeout: Duration,
    sql: &str,
) -> Result<(), HranaError> {
    if let Some(timer) = query_timer {
        reset_query_timer_with_timeout(timer, query_timeout);
    }
    conn.execute_batch(sql).map_err(|e| map_sql_error(&e))
}

/// Describe a SQL statement: return parameter and column metadata.
pub fn execute_describe(
    conn: &rusqlite::Connection,
    query_timer: Option<&QueryTimer>,
    query_timeout: Duration,
    sql: &str,
) -> Result<DescribeResult, HranaError> {
    if let Some(timer) = query_timer {
        reset_query_timer_with_timeout(timer, query_timeout);
    }

    let stmt = conn.prepare(sql).map_err(|e| map_sql_error(&e))?;

    let params: Vec<DescribeParam> = (1..=stmt.parameter_count())
        .map(|i| DescribeParam {
            name: stmt.parameter_name(i).map(|s| s.to_string()),
        })
        .collect();

    let cols: Vec<ColumnInfo> = stmt
        .columns()
        .iter()
        .map(|c| ColumnInfo {
            name: c.name().to_string(),
            decltype: c.decl_type().map(|s| s.to_string()),
        })
        .collect();

    let is_readonly = stmt.readonly();

    Ok(DescribeResult {
        params,
        cols,
        is_explain: false,
        is_readonly,
    })
}
