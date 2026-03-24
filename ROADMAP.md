# hrana-server Roadmap

## Phase 1: Core extraction (v0.1)
- Extract protocol types from cinch engine
- HranaBackend trait with sync execution
- SessionManager with baton rotation
- Pipeline handler (execute, batch, sequence, describe, get_autocommit)
- Cursor handler (NDJSON streaming)
- Request validation + mutation detection
- Optional query timeout via rusqlite progress handler
- Comprehensive tests

## Phase 2: Write forwarding (v0.2)
- Async `forward_execute()` on HranaBackend trait
- Transparent write forwarding for read-only replicas
- Pipeline handler detects mutations, calls forward_execute instead of local exec

## Phase 3: WebSocket support (v0.3)
- WebSocket transport alongside HTTP pipeline
- Same protocol, persistent connection
- Stream multiplexing
