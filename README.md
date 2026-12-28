# <img src="https://raw.githubusercontent.com/protium-data/protium/main/website/github-avatar.svg" width="36" height="36" align="top" alt="">&nbsp;Protium for DataFusion

Register a [`.protium` file](https://github.com/protium-data/protium) as a table in
Apache DataFusion. Queries can skip stripes using column statistics and filters.
The provider reads columns on demand and skips pages that cannot contribute rows.

This crate needs Rust 1.95 or later, DataFusion 56 and Arrow 60. See the
[changelog](CHANGELOG.md) for breaking changes and the [contributor guide](CONTRIBUTING.md)
to build and test the provider locally.

## Run a query

The standalone provider is not on crates.io yet. Add these dependencies to your project's
`Cargo.toml`. Cargo fetches both Protium crates from Git. Keep the two revisions together
so the application and the provider use the same copy of `protium`.

```toml
[dependencies]
protium = { git = "https://github.com/protium-data/protium.git", rev = "ff1ac88dbc06c3cadc870bad1d1c0a8cd796ae48", default-features = false, features = ["arrow"] }
protium-datafusion = { git = "https://github.com/protium-data/protium-datafusion.git", rev = "1f1f81dc5835ab854e95c8f5250ea5a0110240b5" }
datafusion = { version = "56", default-features = false }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
tempfile = "3"
```

The example writes a temporary file, registers it as a table and counts rows by state.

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
