# <img src="https://raw.githubusercontent.com/protium-data/protium/main/website/github-avatar.svg" width="36" height="36" align="top" alt="">&nbsp;Protium for DataFusion

Register a `.protium` file as a table in Apache DataFusion. Queries can skip stripes using
column statistics and filters. The provider reads columns on demand and skips pages that
cannot contribute rows.

See the [changelog](CHANGELOG.md) for breaking changes and version requirements.

## Build and test

This crate uses Rust 1.95 or later, DataFusion 56 and Arrow 60. Cargo fetches a fixed
revision of [Protium](https://github.com/protium-data/protium) 0.2.0 with the `arrow` feature.

```bash
cargo test --locked
cargo run --locked --example datafusion_smoke -- table.protium
```

## Run a query

To use this checkout in another project, add these dependencies. The example uses
`tempfile` for the table and Tokio for the query.

```toml
[dependencies]
protium = { git = "https://github.com/protium-data/protium.git", rev = "ff1ac88dbc06c3cadc870bad1d1c0a8cd796ae48", default-features = false, features = ["arrow"] }
protium-datafusion = { path = "../protium-datafusion" }
datafusion = { version = "56", default-features = false }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
tempfile = "3"
```

A file becomes a table of a DataFusion session. Queries read only the columns that they need, and
skip stripes and pages where no row can match.

This crate pins `arrow-cast` to 60.2.0. Version 60.3 rounds times before 1970 down.
DataFusion 56 expects truncation toward zero when it rewrites a filter, so a query
with that version can miss rows.

```rust
use datafusion::prelude::SessionConfig;
use protium::schema::encodings::default_encodings;
use protium_datafusion::{ProtiumTableProvider, create_logical_plan, session_context};
use protium::{CoderRegistry, ColumnSpec, LogicalColumn, LogicalType, ProtiumWriter, Schema};
use std::fs::File;
use std::sync::Arc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let encodings = default_encodings(&LogicalType::Utf8);
    let schema = Schema::new(vec![ColumnSpec::new("State", LogicalType::Utf8, encodings)]);
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("sql.protium");
    let mut writer =
        ProtiumWriter::new(File::create(&path)?, schema, &CoderRegistry::default())?;
    writer.write_column("State", LogicalColumn::utf8(["ok", "failed", "ok"])?)?;
    writer.finish()?;

    // Without this option, `State` in a query means `state`.
    let config = SessionConfig::new()
        .set_bool("datafusion.sql_parser.enable_ident_normalization", false);
    let context = session_context(config);
    context.register_table("events", Arc::new(ProtiumTableProvider::try_new(&path)?))?;
    let query = "SELECT State, count(*) AS n FROM events GROUP BY State ORDER BY n";
    let plan = create_logical_plan(&context.state(), query).await?;
    context.execute_logical_plan(plan).await?.show().await?;
    Ok(())
}
```

Use `session_context` instead of `SessionContext::new_with_config`, and `create_logical_plan` instead
of `SessionContext::sql`. DataFusion 56 has some errors that give wrong answers, and these functions
avoid them: the first does not use the parts that have them, and the second corrects joins with
`USING` and some forms of `ORDER BY`. The [command line guide](https://github.com/protium-data/protium-cli/blob/main/docs/CLI.md#queries-with-wrong-results)
lists others that cannot be avoided in this way. It also says
[which conditions can skip data](https://github.com/protium-data/protium-cli/blob/main/docs/CLI.md#why-queries-are-fast).

In other sessions, `ORDER BY` with `LIMIT`, `min` and `max` read rows that they do not need. For them
the option `optimizer.enable_join_dynamic_filter_pushdown` must be off: with it, queries with several
joins can wait for ever.

The session applies corrections for known DataFusion behavior. The tests in
`tests/sql/` compare query results with in-memory tables and check the affected queries
with and without these corrections.

The crate is under the [MIT license](LICENSE).
