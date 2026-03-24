//! Tests for session manager.

use hrana_server::backend::HranaConfig;
use hrana_server::session::SessionManager;
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn test_conn() -> Arc<Mutex<rusqlite::Connection>> {
    Arc::new(Mutex::new(
        rusqlite::Connection::open_in_memory().unwrap(),
    ))
}

#[test]
fn test_create_returns_64_char_baton() {
    let config = HranaConfig::default();
    let mgr = SessionManager::new(&config);
    let baton = mgr.create("db-1".into(), test_conn(), None);
    assert_eq!(baton.len(), 64, "Baton should be 64 hex chars");
}

#[test]
fn test_rotate_returns_new_baton() {
    let config = HranaConfig::default();
    let mgr = SessionManager::new(&config);
    let baton1 = mgr.create("db-1".into(), test_conn(), None);
    let (baton2, _, _) = mgr.rotate(&baton1, "db-1").unwrap();
    assert_ne!(baton1, baton2);
    assert_eq!(baton2.len(), 64);
}

#[test]
fn test_old_baton_invalid_after_rotate() {
    let config = HranaConfig::default();
    let mgr = SessionManager::new(&config);
    let baton1 = mgr.create("db-1".into(), test_conn(), None);
    let (_baton2, _, _) = mgr.rotate(&baton1, "db-1").unwrap();
    assert!(
        mgr.rotate(&baton1, "db-1").is_none(),
        "Old baton should be consumed"
    );
}

#[test]
fn test_wrong_database_id_rejected() {
    let config = HranaConfig::default();
    let mgr = SessionManager::new(&config);
    let baton = mgr.create("db-1".into(), test_conn(), None);
    assert!(
        mgr.rotate(&baton, "db-2").is_none(),
        "Wrong database_id should fail"
    );
}

#[test]
fn test_invalid_baton_rejected() {
    let config = HranaConfig::default();
    let mgr = SessionManager::new(&config);
    assert!(mgr.rotate("nonexistent", "db-1").is_none());
}

#[test]
fn test_close_removes_session() {
    let config = HranaConfig::default();
    let mgr = SessionManager::new(&config);
    let baton = mgr.create("db-1".into(), test_conn(), None);
    mgr.close(&baton);
    assert!(
        mgr.rotate(&baton, "db-1").is_none(),
        "Closed session should be gone"
    );
}

#[test]
fn test_close_nonexistent_baton_ok() {
    let config = HranaConfig::default();
    let mgr = SessionManager::new(&config);
    mgr.close("nonexistent"); // should not panic
}

#[test]
fn test_batons_are_unique() {
    let config = HranaConfig::default();
    let mgr = SessionManager::new(&config);
    let baton1 = mgr.create("db-1".into(), test_conn(), None);
    let baton2 = mgr.create("db-2".into(), test_conn(), None);
    assert_ne!(baton1, baton2);
}

#[test]
fn test_session_count() {
    let config = HranaConfig::default();
    let mgr = SessionManager::new(&config);
    assert_eq!(mgr.session_count(), 0);
    let _b1 = mgr.create("db-1".into(), test_conn(), None);
    assert_eq!(mgr.session_count(), 1);
    let _b2 = mgr.create("db-2".into(), test_conn(), None);
    assert_eq!(mgr.session_count(), 2);
}

#[test]
fn test_close_rolls_back_open_transaction() {
    let config = HranaConfig::default();
    let mgr = SessionManager::new(&config);
    let conn = test_conn();

    // Start a transaction
    {
        let c = conn.lock().unwrap();
        c.execute_batch("CREATE TABLE t (id INTEGER)").unwrap();
        c.execute_batch("BEGIN").unwrap();
        c.execute_batch("INSERT INTO t VALUES (1)").unwrap();
        assert!(!c.is_autocommit());
    }

    let baton = mgr.create("db-1".into(), conn.clone(), None);
    mgr.close(&baton);

    // After close, the transaction should be rolled back
    let c = conn.lock().unwrap();
    assert!(c.is_autocommit(), "Transaction should be rolled back");
    // The INSERT should have been rolled back
    let count: i64 = c.query_row("SELECT COUNT(*) FROM t", [], |r| r.get(0)).unwrap();
    assert_eq!(count, 0, "Rolled-back INSERT should not persist");
}

#[test]
fn test_expired_session_rejected() {
    let config = HranaConfig {
        session_ttl: Duration::from_millis(1),
        ..HranaConfig::default()
    };
    let mgr = SessionManager::new(&config);
    let baton = mgr.create("db-1".into(), test_conn(), None);
    std::thread::sleep(Duration::from_millis(10));
    assert!(
        mgr.rotate(&baton, "db-1").is_none(),
        "Expired baton should be rejected"
    );
}

#[test]
fn test_cleanup_expired_removes_sessions() {
    let config = HranaConfig {
        session_ttl: Duration::from_millis(1),
        ..HranaConfig::default()
    };
    let mgr = SessionManager::new(&config);
    let _b1 = mgr.create("db-1".into(), test_conn(), None);
    let _b2 = mgr.create("db-2".into(), test_conn(), None);
    assert_eq!(mgr.session_count(), 2);

    std::thread::sleep(Duration::from_millis(10));
    let cleaned = mgr.cleanup_expired();
    assert_eq!(cleaned, 2);
    assert_eq!(mgr.session_count(), 0);
}

#[test]
fn test_cleanup_keeps_fresh_sessions() {
    let config = HranaConfig {
        session_ttl: Duration::from_secs(60),
        ..HranaConfig::default()
    };
    let mgr = SessionManager::new(&config);
    let _b1 = mgr.create("db-1".into(), test_conn(), None);
    let cleaned = mgr.cleanup_expired();
    assert_eq!(cleaned, 0);
    assert_eq!(mgr.session_count(), 1);
}

#[test]
fn test_cleanup_expired_rolls_back_transactions() {
    let config = HranaConfig {
        session_ttl: Duration::from_millis(1),
        ..HranaConfig::default()
    };
    let mgr = SessionManager::new(&config);
    let conn = test_conn();

    {
        let c = conn.lock().unwrap();
        c.execute_batch("CREATE TABLE t (id INTEGER)").unwrap();
        c.execute_batch("BEGIN").unwrap();
        c.execute_batch("INSERT INTO t VALUES (1)").unwrap();
    }

    let _baton = mgr.create("db-1".into(), conn.clone(), None);
    std::thread::sleep(Duration::from_millis(10));
    mgr.cleanup_expired();

    let c = conn.lock().unwrap();
    assert!(c.is_autocommit());
    let count: i64 = c.query_row("SELECT COUNT(*) FROM t", [], |r| r.get(0)).unwrap();
    assert_eq!(count, 0);
}

#[test]
fn test_rotate_preserves_connection() {
    let config = HranaConfig::default();
    let mgr = SessionManager::new(&config);
    let conn = test_conn();

    // Set up state on the connection
    {
        let c = conn.lock().unwrap();
        c.execute_batch("CREATE TABLE t (id INTEGER)").unwrap();
        c.execute_batch("INSERT INTO t VALUES (42)").unwrap();
    }

    let baton = mgr.create("db-1".into(), conn, None);
    let (_, rotated_conn, _) = mgr.rotate(&baton, "db-1").unwrap();

    // Verify we get the same connection with the same state
    let c = rotated_conn.lock().unwrap();
    let val: i64 = c.query_row("SELECT id FROM t", [], |r| r.get(0)).unwrap();
    assert_eq!(val, 42);
}

#[test]
fn test_rotate_with_query_timer() {
    let config = HranaConfig::default();
    let mgr = SessionManager::new(&config);
    let conn = test_conn();
    let timer = hrana_server::apply_query_timeout(&conn.lock().unwrap(), Duration::from_secs(5));

    let baton = mgr.create("db-1".into(), conn, Some(timer));
    let (_, _, timer) = mgr.rotate(&baton, "db-1").unwrap();
    assert!(timer.is_some(), "Timer should be preserved across rotation");
}

#[test]
fn test_rotate_without_query_timer() {
    let config = HranaConfig::default();
    let mgr = SessionManager::new(&config);
    let baton = mgr.create("db-1".into(), test_conn(), None);
    let (_, _, timer) = mgr.rotate(&baton, "db-1").unwrap();
    assert!(timer.is_none(), "No timer should be returned when none was set");
}

// Regression: concurrent session operations
#[test]
fn test_concurrent_create_and_rotate() {
    use std::sync::Arc;
    use std::thread;

    let config = HranaConfig {
        session_ttl: Duration::from_secs(60),
        ..HranaConfig::default()
    };
    let mgr = Arc::new(SessionManager::new(&config));

    // Spawn multiple threads that create and rotate sessions
    let mut handles = Vec::new();
    for i in 0..10 {
        let mgr = mgr.clone();
        handles.push(thread::spawn(move || {
            let db_id = format!("db-{i}");
            let baton = mgr.create(db_id.clone(), test_conn(), None);
            // Rotate should succeed
            let (baton2, _, _) = mgr.rotate(&baton, &db_id).unwrap();
            // Old baton should be invalid
            assert!(mgr.rotate(&baton, &db_id).is_none());
            // Close
            mgr.close(&baton2);
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    assert_eq!(mgr.session_count(), 0);
}
