# Contributing

Follow the [Protium coding style](https://github.com/protium-data/protium/blob/main/STYLE.md).
Run these checks before a change is ready for review.

```bash
cargo fmt --check
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo build --locked --no-default-features
cargo test --locked --all-features
```

For a bug fix, first add a test that shows the wrong result. Keep the inputs small and check
the returned values. Use plain English for documents and comments.

For SQL changes, compare a file with the same table in memory. Keep the tests that demonstrate
the upstream errors behind the corrections in `src/session/`. Remove a correction once
DataFusion itself gives the right answer.

## Test local changes

Cargo fetches Protium automatically. To run the provider against a file, replace
`table.protium` with the path to your file and run this command from the provider repository.

```bash
cargo run --locked --example datafusion_smoke -- table.protium
```

The [query example](README.md#run-a-query) uses crates.io. To try the Git versions,
replace both Protium dependencies in the example with this pair. Mixing sources can
give the application and the provider different `Schema` types.

```toml
protium = { git = "https://github.com/protium-data/protium.git", rev = "ff1ac88dbc06c3cadc870bad1d1c0a8cd796ae48", default-features = false, features = ["arrow"] }
protium-datafusion = { git = "https://github.com/protium-data/protium-datafusion.git", rev = "1f1f81dc5835ab854e95c8f5250ea5a0110240b5" }
```

To try a local provider, use `protium-datafusion = { path = "<checkout>" }` and
copy the `protium` dependency from that checkout's `Cargo.toml`. Replace `<checkout>`
with the directory containing the provider's `Cargo.toml`.

To test changes to the core library too, add this section to the root `Cargo.toml` of
the example. Replace `<checkout>` with the core library directory. The patch applies to
both the example and the provider. Run `cargo tree -i protium` to check that both use
the local copy.

```toml
[patch."https://github.com/protium-data/protium.git"]
protium = { path = "<checkout>" }
```

## Compatibility

Follow the [release policy](https://github.com/protium-data/protium/blob/main/RELEASES.md).
Record changes to Rust, Arrow, DataFusion and the public API in the [changelog](CHANGELOG.md).
A change to the minimum Rust version or a breaking API change needs a minor release before 1.0.

When updating Protium, update the lock file. Once the provider change lands on `main`,
pin that commit in the Git example above and copy its Protium source and revision
from `Cargo.toml`. Run the query from a fresh project. Consumers resolve
dependencies without this repository's lock file.

When updating Arrow or DataFusion, check the timestamp filter test
`times_before_1970_can_be_converted_to_seconds` with the proposed versions.
Keep the `arrow-cast` constraint until the cast and the predicate agree on both
sides of the epoch. Run the SQL suite again after updating the lock file.

Pull requests and pushes to main run on Linux.
Start CI manually to test on both Linux and Apple Silicon.

## SQL benchmarks

Run `cargo test --locked --test sql -- pruning_equivalence pushdown::pruning benchmark::`
to compare with full scans, check which stripes and pages are skipped and test the
result comparison. Then run `cargo bench --locked --bench sqlite_comparison_report`.
The benchmark compares every result with SQLite for both one stripe and ten stripes.
The SQL benchmarks workflow keeps the report from `target/sqlite-comparison.md`.
