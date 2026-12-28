# Changelog

## Unreleased

- The SQL provider now lives in `protium-datafusion`. Replace `protium::sql` with
  `protium_datafusion` and remove the `datafusion` feature from `protium`.
  See [Run a query](README.md#run-a-query) for a complete example.
- Use Rust 1.95 or later with DataFusion 56 and Arrow 60. The provider pins
  `arrow-cast` to 60.2.0 so that casts and timestamp filters agree for times
  before 1970.
