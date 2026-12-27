# Contributing

Follow the [Protium coding style](https://github.com/protium-data/protium/blob/main/STYLE.md).
Use the local checkouts described in the [README](README.md). Run these checks before a change
is ready for review.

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
