# Changelog

## Unreleased

- The provider needs DataFusion 56.1 or later in the 56 series. It now uses the upstream join
  rules for null comparisons and constant keys. If you pinned 56.0, use `datafusion = "56.1"`.
  Rust 1.95 and Arrow 60 are still supported.

- Keep decimal precision in tuple `IN` and `NOT IN` comparisons and decimal `RANGE` bounds.
  Preserve unmatched rows in anti joins and grouping keys in piped aggregates.
- Report an error for piped `RIGHT` and `FULL` joins with `USING` or `NATURAL` and for
  `round` of a decimal multiplied by a floating point literal. Check both inputs of a
  recursive `UNION` for nulls when several keys after the first can be null.

## 0.2.0 - 2026-12-28

- The provider supports Protium 0.2.
  See the [migration guide](https://github.com/protium-data/protium/blob/main/RELEASES.md#moving-from-01-to-02)
  for the changes to the library and Arrow conversions.

- The SQL provider now lives in `protium-datafusion`. Replace `protium::sql` with
  `protium_datafusion` and remove the `datafusion` feature from `protium`.
  See [Run a query](README.md#run-a-query) for a complete example.
- Use Rust 1.95 or later with DataFusion 56 and Arrow 60. The provider pins
  `arrow-cast` to 60.2.0 so that casts and timestamp filters agree for times
  before 1970.
