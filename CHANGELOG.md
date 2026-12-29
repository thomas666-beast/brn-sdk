# Changelog

## 0.2.0
- New: `brn_sdk::quic` behind the `quic` feature (needs `brn` 0.3).
- TCP server: `with_limits` for total and per-identity connections; a failed
  `accept` is logged and retried instead of stopping the server.
- The README is now an overview; the full TCP guide is `docs/tcp.md`.
