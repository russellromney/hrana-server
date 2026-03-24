.PHONY: check test clippy fmt clean

check:
	~/.cargo/bin/cargo check

test:
	~/.cargo/bin/cargo test

clippy:
	~/.cargo/bin/cargo clippy -- -D warnings

fmt:
	~/.cargo/bin/cargo fmt

clean:
	~/.cargo/bin/cargo clean

all: fmt clippy test
