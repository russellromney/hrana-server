# hrana-server

Rust-native embeddable [hrana](https://github.com/tursodatabase/libsql/blob/main/docs/HRANA_3_SPEC.md) (libSQL HTTP pipeline) server.

Drop-in hrana v2/v3 protocol implementation for any rusqlite-backed application. Implement the `HranaBackend` trait, wire up the handlers, and your app speaks libSQL.

## Features

- Full hrana v2/v3 pipeline protocol (execute, batch, sequence, describe, get_autocommit)
- Cursor endpoint with NDJSON streaming
- Baton-based sessions for transaction continuity across HTTP requests
- Conditional batch execution (ok/error/not/and/or/is_autocommit)
- Optional per-query timeout via rusqlite progress handler
- Framework-agnostic: returns typed results, you pick the HTTP framework
- Write detection for read-only replica enforcement

## Usage

```rust
use hrana_server::{HranaBackend, HranaConfig, SessionManager, handle_pipeline};
use std::sync::{Arc, Mutex};

struct MyBackend { /* your state */ }

impl HranaBackend for MyBackend {
    fn authenticate(&self, token: &str) -> Result<String, hrana_server::HranaError> {
        // Validate token, return database_id
        Ok("my-database".to_string())
    }

    fn connection(&self, database_id: &str) -> Result<hrana_server::ConnectionInfo, hrana_server::HranaError> {
        // Return a rusqlite connection for this database
        todo!()
    }

    fn is_writable(&self, _database_id: &str) -> bool {
        true
    }
}

// In your HTTP handler:
// let backend = MyBackend { ... };
// let sessions = SessionManager::new(HranaConfig::default());
// let response = handle_pipeline(&backend, &sessions, auth_token, request)?;
```

## Development

```bash
make test      # Run all tests
make clippy    # Lint
make all       # fmt + clippy + test
```
