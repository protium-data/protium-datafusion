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

## Compatibility

Follow the [release policy](https://github.com/protium-data/protium/blob/main/RELEASES.md).
Record changes to Rust, Arrow, DataFusion and the public API in the [changelog](CHANGELOG.md).
A change to the minimum Rust version or a breaking API change needs a minor release before 1.0.

Keep the Protium source and revision in the [example](README.md#run-a-query) and
`Cargo.toml` in sync. Update the lock file and run the example from a fresh project
as well. Consumers resolve dependencies without this repository's lock file.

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
