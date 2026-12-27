# Protium for DataFusion

Register a `.protium` file as a table in Apache DataFusion. Queries can skip stripes using
column statistics and filters. The provider reads columns on demand and skips pages that
cannot contribute rows.

## Build and test

Check out the core library as `protium` next to this repository. Cargo uses that checkout
with the `arrow` feature. This crate uses Rust 1.95 or later, DataFusion 56 and Arrow 60.

```bash
cargo test --locked
cargo run --locked --example datafusion_smoke -- table.protium
```

## Run a query

```rust
use std::sync::Arc;
use datafusion::prelude::SessionConfig;
use protium_datafusion::{ProtiumTableProvider, session_context};

async fn query() -> datafusion::error::Result<()> {
    let table = ProtiumTableProvider::try_new("events.protium")
        .map_err(|error| datafusion::error::DataFusionError::External(Box::new(error)))?;
    let ctx = session_context(SessionConfig::new());
    ctx.register_table("events", Arc::new(table))?;
    ctx.sql("SELECT count(*) FROM events").await?.show().await
}
```

The session applies corrections for known DataFusion behavior. The tests in
`tests/sql/` compare query results with in-memory tables and check the affected queries
with and without these corrections.

The crate is under the [MIT license](LICENSE).
