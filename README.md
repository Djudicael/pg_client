# wasi-pg-client

A PostgreSQL client library written in Rust with native WASI 0.3 async transport support on Rust's stable `wasm32-wasip2` and `wasm32-wasip3` targets, plus post-quantum TLS via `rustls`.

## Features

- ✅ Full PostgreSQL wire protocol v3 support
- ✅ Parameterized queries (SQL injection prevention)
- ✅ Prepared statements with per-connection LRU caching (`prepare_cached`)
- ✅ Streaming results (O(1) memory for large queries)
- ✅ Parameterized streaming (`query_params_stream`)
- ✅ Transactions with RAII guards and savepoints
- ✅ COPY protocol for bulk import/export (CSV + binary)
- ✅ LISTEN/NOTIFY for pub/sub with timeout support
- ✅ Post-quantum TLS via `rustls` (`aws-lc-rs` by default with `X25519MLKEM768` + TLS 1.2/1.3, or opt-in pure-Rust `tls-pure` with zero C toolchain), including custom CA and mTLS (`ca_cert`, `client_cert`, `client_key`, inline `PGSSLROOTCERT_PEM`/`PGSSLCERT_PEM`/`PGSSLKEY_PEM` env vars, and native `sslrootcert`/`sslcert`/`sslkey` URI parameters)
- ✅ SCRAM-SHA-256 and SCRAM-SHA-256-PLUS with configurable `channel_binding` (`disable`/`prefer`/`require`) and `require_auth` hardening
- ✅ MD5 authentication (legacy, opt-in)
- ✅ Connection pooling behind `pool` feature flag
- ✅ Automatic reconnection with session state rebuild
- ✅ Retry policies for transient errors (serialization failures, deadlocks)
- ✅ Query cancellation via `CancelToken` (with TLS, custom CA, and mTLS support)
- ✅ Runtime parameter setting (`set_param`) with reconnect re-application
- ✅ Structured logging via `tracing`
- ✅ Compiles to `wasm32-wasip3`, `wasm32-wasip2`, and native targets
- ✅ Native WASI 0.3 asynchronous sockets, DNS, streams, and clocks via `wasip3`

## Quick Start

Add to your `Cargo.toml`:

```toml
[lib]
crate-type = ["cdylib"]

[dependencies]
wasi-pg-client = "0.4"
wasip3 = "0.11"
```

Write the component in `src/lib.rs`:

```rust
use wasi_pg_client::{Config, Connection};

wasip3::cli::command::export!(App);

struct App;

impl wasip3::exports::cli::run::Guest for App {
    async fn run() -> Result<(), ()> {
        run().await.map_err(|error| eprintln!("application failed: {error}"))
    }
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::from_uri("postgresql://user:pass@localhost/mydb")?;
    let mut conn = Connection::connect(&config).await?;

    let result = conn.query("SELECT id, name FROM users").await?;
    for row in result.iter() {
        let id: i32 = row.get(0)?;
        let name: String = row.get(1)?;
        println!("{}: {}", id, name);
    }

    conn.close().await?;
    Ok(())
}
```

Build and run with Wasmtime (on `wasm32-wasip3` with Rust 1.100+, or `wasm32-wasip2`):

```bash
# Pure-Rust WASI build (no C toolchain required; TLS 1.3 + X25519MLKEM768, ECDSA/Ed25519 certs)
cargo build --target wasm32-wasip3 \
  --no-default-features --features tls-pure,scram,tracing
wasmtime run \
  -S inherit-network=y -S allow-ip-name-lookup=y -S tcp=y \
  -S inherit-env=y \
  target/wasm32-wasip3/debug/your_app.wasm

# Or with the default aws-lc-rs TLS provider (requires WASI SDK 34):
CC_wasm32_wasip3=/path/to/wasi-sdk-34/bin/clang \
CFLAGS_wasm32_wasip3=--sysroot=/path/to/wasi-sdk-34/share/wasi-sysroot \
AWS_LC_SYS_EXTERNAL_BINDGEN=0 \
cargo build --target wasm32-wasip3
```

For `wasm32-wasip2` components (which import P2 from `std` and P3 from `wasi-pg-client`), enable component-model async and P3 in Wasmtime:

```bash
wasmtime run -W component-model-async=y -S p3=y \
  -S inherit-network=y -S allow-ip-name-lookup=y -S tcp=y \
  -S inherit-env=y \
  target/wasm32-wasip2/debug/your_app.wasm
```

## WASI target requirements

- **Rust**: MSRV `1.91.1` for native and `wasm32-wasip2`; **Rust `1.100.0` or newer** is required for the stable `wasm32-wasip3` target
- **Targets**:
  - `wasm32-wasip3` (stable Tier 2 since Rust 1.100.0; native WASI 0.3 `std` and async transport)
  - `wasm32-wasip2` (stable since Rust 1.78; P2 `std` with WASI 0.3 transport imports via `wasip3`)
- **Runtime**: Wasmtime 48.0.1 or a compatible WASI 0.3 runtime with DNS lookup and TCP permissions enabled (`-W component-model-async=y -S p3=y` is additionally needed for `wasm32-wasip2` components)
- **WASI SDK (for default `tls-aws-lc-rs` on WASI)**: WASI SDK 34 (`CC_<target>`, `CFLAGS_<target>=--sysroot=...`, `AWS_LC_SYS_EXTERNAL_BINDGEN=0`). Not needed when using `tls-pure` or disabling TLS.
- **getrandom**: Version 0.4 or newer, which supports both WASI Preview 2 and WASI Preview 3 automatically

### `Send` on WASI

`Connection` is `Send` on both `wasm32-wasip2` and `wasm32-wasip3`.

### WASI 0.3 interfaces

Both `wasm32-wasip2` and `wasm32-wasip3` use native asynchronous DNS, TCP stream, and monotonic-clock interfaces from `wasip3` (`0.11`, targeting WASI `0.3.2`). Reconnect, retry, and pool sleeps call `wasip3::clocks::monotonic_clock::wait_for` directly, and the client library does not depend on `wasip2` or `wstd`. No client feature flag is required to select WASI 0.3 I/O.

- On `wasm32-wasip3` (Rust 1.100+), Rust `std` and `wasi-pg-client` both target WASI 0.3 cleanly.
- On `wasm32-wasip2`, the component has P2 imports from Rust `std` and P3 imports from `wasi-pg-client`, so its runtime must support both interface sets or provide adapters.
- A P3 command is a `cdylib` component exporting the asynchronous `wasi:cli/run` interface; it must not call `block_on` from a synchronous binary entry point.

The runtime's P3 ABI must match the `wasip3` crate version. Wasmtime 48.0.1 is runtime-validated with the workspace's `wasip3` `0.11` (`wasi-0.3.2`) smoke component. This smoke validation is not a PostgreSQL integration test.

## TLS & Post-Quantum Cryptography

Following the [Rust Foundation Post-Quantum Cryptography guidance](https://rustfoundation.org/media/rust-post-quantum-cryptography-and-you/) and `rustls` 0.23.48+:

- **`tls-aws-lc-rs` (default)**: Uses `rustls`'s `aws-lc-rs` crypto provider with `prefer-post-quantum`, prioritizing hybrid post-quantum key exchange (`X25519MLKEM768`) on TLS 1.3 while retaining TLS 1.2 fallback and full RSA/ECDSA/Ed25519 certificate support. Cross-compiling `aws-lc-rs` to `wasm32-wasip2` or `wasm32-wasip3` requires WASI SDK 34.
- **`tls-pure` (opt-in)**: Uses `rustls-pure` (`0.15`) for a 100% pure-Rust, zero-C-toolchain build on WASI and native targets with `X25519MLKEM768` preferred first. **Tradeoffs**: TLS 1.3 only, ECDSA (P-256/P-384) and Ed25519 certificates only (no RSA), and currently unaudited.
- **Custom provider (`tls` only)**: Enable `tls` without `tls-aws-lc-rs` or `tls-pure`, and supply any `rustls::crypto::CryptoProvider` via `Config::crypto_provider(...)`, `TlsConfig::crypto_provider(...)`, or `rustls::crypto::CryptoProvider::install_default()`.
- `ring` is no longer used anywhere in the workspace.

## Usage Examples

### Parameterized Queries

```rust
let result = conn.query_params(
    "SELECT * FROM users WHERE age > $1 AND city = $2",
    &[&18i32, &"Paris"],
).await?;
```

### Streaming Large Results

```rust
// Stream rows one at a time (O(1) memory)
let mut stream = conn.query_stream("SELECT * FROM large_table").await?;
while let Some(row) = stream.next().await? {
    let id: i32 = row.get(0)?;
    // Process each row as it arrives
}

// Parameterized streaming — bind parameters and stream results
let mut stream = conn.query_params_stream(
    "SELECT * FROM users WHERE age > $1",
    &[&18i32],
).await?;
while let Some(row) = stream.next().await? {
    let name: String = row.get(1)?;
}

// Cursor-based streaming with fetch size
let mut cursor = conn.query_cursor_stream(
    "SELECT * FROM huge_table WHERE category = $1",
    &[&"electronics"],
    1000, // fetch 1000 rows per round-trip
).await?;
```

### Transactions

```rust
// Automatic rollback on error, commit on success
conn.with_transaction(|txn| async {
    txn.execute_params(
        "UPDATE accounts SET balance = balance - $1 WHERE id = $2",
        &[&amount, &from],
    ).await?;
    txn.execute_params(
        "UPDATE accounts SET balance = balance + $1 WHERE id = $2",
        &[&amount, &to],
    ).await?;
    Ok(())
}).await?;
```

### Runtime Parameters

```rust
// Set a session-level parameter (tracked for reconnection)
conn.set_param("timezone", "UTC").await?;
conn.set_param("application_name", "my_app").await?;
```

### LISTEN/NOTIFY with Timeout

```rust
// Listen for events
conn.listen("events").await?;

// Wait with timeout
if let Some(n) = conn.wait_for_notification_with_timeout(
    std::time::Duration::from_secs(5)
).await? {
    println!("Got notification on {}: {}", n.channel, n.payload);
}
```

### Connection Pool

```rust
use wasi_pg_client::{Config, Connection};
use wasi_pg_client::pool::{Pool, PoolConfig};

let pool_config = PoolConfig::default()
    .connection(config)
    .max_size(5);

let pool = Pool::new(pool_config).await?;
let mut guard = pool.acquire().await?;
guard.query("SELECT 1").await?;
guard.release().await;  // preferred over Drop for proper cleanup
```

### Error Handling

```rust
use wasi_pg_client::{PgError, ErrorClass};

match conn.execute_params("INSERT INTO users (email) VALUES ($1)", &[&"user@example.com"]).await {
    Ok(rows) => println!("Inserted {rows} rows"),
    Err(PgError::Server(e)) if e.is_unique_violation() => {
        println!("Email already exists");
    }
    Err(e) => {
        match wasi_pg_client::classify_error(&e) {
            ErrorClass::Broken => println!("Connection broken — need to reconnect"),
            ErrorClass::Transient => println!("Transient error — can retry"),
            ErrorClass::Permanent => println!("Permanent error — cannot retry"),
        }
        return Err(e);
    }
}
```

## Feature Flags

| Feature | Default | Description |
|---------|---------|-------------|
| `tls` | ✅ | Core TLS support via `rustls` (requires `tls-aws-lc-rs`, `tls-pure`, or a custom `CryptoProvider`) |
| `tls-aws-lc-rs` | ✅ | Default `aws-lc-rs` crypto provider with hybrid post-quantum key exchange (`X25519MLKEM768`) and TLS 1.2/1.3 |
| `tls-pure` | ❌ | Pure-Rust `rustls-pure` crypto provider (`X25519MLKEM768`, zero C toolchain, TLS 1.3 + ECDSA/Ed25519 only, unaudited) |
| `scram` | ✅ | SCRAM-SHA-256 authentication, including SCRAM-SHA-256-PLUS when channel binding is available |
| `md5-auth` | ❌ | MD5 authentication (legacy) |
| `pool` | ❌ | Connection pooling |
| `tracing` | ✅ | Structured logging via tracing |
| `uuid` | ❌ | UUID type support via uuid crate |
| `serde-json` | ❌ | JSON type support via serde_json |
| `jiff` | ❌ | `jiff` integration for date/time (`Timestamp`, `civil::DateTime`, `Date`, `Time`) |
| `test-native` | ❌ | Native transport for testing |
| `tokio-transport` | ❌ | Tokio async TCP transport for native builds |

## Project Structure

The library is a single crate with two internal protocol layers:

| Module | Purpose | I/O | Async |
|--------|---------|-----|-------|
| `protocol` | Wire protocol encoding/decoding (thin wrapper around `postgres-protocol`) | ❌ | ❌ |
| `types`    | Type system, OID mapping, `ToSql`/`FromSql` (thin wrapper around `postgres-types`) | ❌ | ❌ |
| `pool`     | Connection pooling (behind `pool` feature flag) | ✅ | ✅ |

All modules live inside the `wasi-pg-client` package. Default features enable
TLS (`tls` + `tls-aws-lc-rs`), SCRAM, and tracing; enable `tls-pure`, `pool`,
and type-integration features explicitly when needed.

## Security and deployment posture

Current defaults are intentionally conservative:

- TLS defaults to `sslmode=verify-full` when the `tls` feature is enabled.
- TLS defaults to hybrid post-quantum key exchange (`X25519MLKEM768`) via `rustls` + `aws-lc-rs` (or `rustls-pure` with `tls-pure`).
- Plaintext fallback requires an explicit insecure mode such as `sslmode=prefer` or `sslmode=disable`.
- Cleartext-password and MD5 authentication over plaintext transports are rejected unless you explicitly opt in with insecure configuration.
- `sslmode=require` is supported for PostgreSQL compatibility, but it intentionally skips certificate verification and should not be treated as a production-grade verification mode.
- `sslmode=verify-ca` verifies the CA chain but intentionally skips hostname verification.
- `accept_invalid_certs(true)` disables certificate verification entirely and is for development/testing only.
- Custom private CAs and mutual TLS are supported via `Config::ca_cert` / `client_cert` / `client_key` (or `sslrootcert` / `sslcert` / `sslkey` URI parameters), so private PKI deployments can use `SslMode::VerifyFull` without weakening certificate checks.
- Authentication hardening options `require_auth` and `channel_binding=require` prevent unauthenticated MITM bypasses and SCRAM-PLUS downgrade attacks; `md5-auth` is disabled by default at compile time.
- Credentials (`password`, `client_key`, `CancelToken::secret_key`) are redacted in `Debug` output and zeroized on drop.
- Incoming wire frames are bounded before allocation (default 8 MiB, configurable via `Config::max_message_size`).

For production use, prefer:

- `SslMode::VerifyFull` (with `ca_cert` / `sslrootcert` for private CAs)
- normal hostname verification and default certificate validation
- `require_auth(RequireAuth::ScramSha256)` and `channel_binding(ChannelBinding::Require)`
- `tls-aws-lc-rs` (audited cryptography with full RSA/ECDSA/Ed25519 and TLS 1.2/1.3 compatibility)
- SCRAM-based authentication instead of MD5

## API Stability

This is v0.4 — the public API may change between minor versions (SemVer pre-1.0).

- `#[non_exhaustive]` on all public enums and structs ensures adding new variants/fields isn't breaking
- Internal `pub(crate)` items can change freely
- The `AsyncTransport` trait is public for custom transports/testing but may still evolve as the transport surface is refined

## Testing

```bash
# Workspace validation
cargo check --workspace --all-targets
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all --check

# Library, doc, and in-process TLS tests
cargo test -p wasi-pg-client --lib --all-features
cargo test -p wasi-pg-client --lib --no-default-features --features tls-pure,scram,tracing
cargo test -p wasi-pg-client --doc --all-features
cargo test -p wasi-pg-client --test tls_in_process --features tokio-transport,tls,tls-aws-lc-rs,scram

# Pure-Rust WASI builds (zero C toolchain)
cargo build -p wasi-pg-client --no-default-features --features tls-pure,scram,tracing --target wasm32-wasip2
cargo build -p wasi-pg-client --no-default-features --features tls-pure,scram,tracing --target wasm32-wasip3

# Full workspace WASI builds with default aws-lc-rs TLS (requires WASI SDK 34)
CC_wasm32_wasip2=/path/to/wasi-sdk-34/bin/clang \
CFLAGS_wasm32_wasip2=--sysroot=/path/to/wasi-sdk-34/share/wasi-sysroot \
AWS_LC_SYS_EXTERNAL_BINDGEN=0 \
cargo build --workspace --target wasm32-wasip2

CC_wasm32_wasip3=/path/to/wasi-sdk-34/bin/clang \
CFLAGS_wasm32_wasip3=--sysroot=/path/to/wasi-sdk-34/share/wasi-sysroot \
AWS_LC_SYS_EXTERNAL_BINDGEN=0 \
cargo build --workspace --target wasm32-wasip3

# E2E tests (requires podman or docker, with tokio-transport)
cargo test -p wasi-pg-client \
  --features "pool,tokio-transport,tls" \
  --test e2e_tls --test e2e_pool \
  -- --ignored --test-threads=1
```

## Fuzzing

The repository includes a dedicated `fuzz/` crate with targets for:

- whole-buffer backend message decoding
- incremental/chunked backend framing
- bounded-buffer stress cases
- type-system decode paths across text and binary formats

Typical local commands:

```bash
cargo install cargo-fuzz
cargo check --manifest-path fuzz/Cargo.toml
cargo fuzz run decode_message
cargo fuzz run decode_message_persistent
cargo fuzz run decode_message_bounded
cargo fuzz run decode_pg_types
```

`cargo fuzz run` uses nightly Rust through `cargo-fuzz`. Fuzzing is currently a
manual/pre-release hardening tool rather than a default CI step.

## Thread Safety

- **Supported WASI command path**: single-threaded execution — `Connection` is `Send` but not `Sync`
- **Native (`tokio-transport`)**: multi-thread-friendly — `Pool` is `Send + Sync` via `std::sync::Mutex`

## Limitations (WASI)

- **Single-threaded execution model** – the currently supported component execution model is single-threaded even though key types such as `Connection` are `Send`
- **No background tasks** – pool maintenance is lazy (on acquire)
- **Connection pooling** – the library ships with a built-in pool (`pool` feature), but without a supported background-task spawning API, an external pool manager such as [PgBouncer](https://www.pgbouncer.org/) is preferred for production WASI deployments. The in-process pool remains useful for native builds, testing, and forward compatibility.
- **Certificate loading** – embedded `webpki-roots` are used by default; custom CAs and client certificates can be passed as in-memory PEM/DER bytes via `Config::ca_cert` / `client_cert` / `client_key` or via `PGSSLROOTCERT_PEM` / `PGSSLCERT_PEM` / `PGSSLKEY_PEM` environment variables without importing `wasi:filesystem` (file-path parameters `sslrootcert` / `sslcert` / `sslkey` are supported on native targets only)
- **No process spawning** – cannot run `pg_dump` or external tools
- **Async timeouts** – both WASI (`wasip3::clocks::monotonic_clock::wait_for` + `futures-concurrency` race) and native `tokio-transport` support real async timeouts for TCP connect, notification waits, and pool acquire; only the blocking `test-native` fallback lacks async timers
- **Runtime DNS / sockets behavior depends on the host runtime** – the WASI transport uses `wasi:sockets/ip-name-lookup`, so behavior follows the runtime's implementation rather than the host standard library

## License

Dual-licensed under either:

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or https://www.apache.org/licenses/LICENSE-2.0)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or https://opensource.org/licenses/MIT)

at your option.
