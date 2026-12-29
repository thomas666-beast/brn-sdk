# brn-sdk

A small SDK over [`brn`](../brn): typed methods between authenticated clients
and servers, over TCP or QUIC.

| | TCP (default) | QUIC (`quic` feature) |
|---|---|---|
| Typed calls | `server.method`, `client.invoke` | `quic::Server::method`, `invoke` |
| Setup | `client.json` / `server.json` | code (`bind`, `connect`) |
| Parallel calls on one connection | no | yes |
| Large data | file server, resumable upload | streamed upload and download |
| Live two-way messages | yes | not yet |

## Install

```toml
[dependencies]
brn-sdk = { path = "../brn-sdk", features = ["quic"] }   # omit `features` for TCP only
```

Keep `brn` (0.3 or later) next to `brn-sdk`.

## Quick start: QUIC

```rust
use brn_sdk::ClientIdentity;
use brn_sdk::quic::{Limits, Server};

// inside a tokio runtime
let mut server = Server::bind(address, certificates, private_key, authenticator, Limits::default())?;
server.method("add", |_who: &ClientIdentity, (a, b): (u32, u32)| a + b)?;
server.run().await;
```

```rust
use brn_sdk::quic::{BlockingClient, Invoke, Limits};

let client = BlockingClient::connect(address, "host", ca_certificates, token, Limits::default())?;
let sum: u32 = client.invoke("add", &(2, 3))?;
```

With async code, use `quic::Client` and `quic::invoke`. `register_upload` and
`register_download` pair with `upload` and `download` for large bodies.

`authenticator` is any [`Authenticator`], the same trait the TCP server uses.

## Quick start: TCP

```rust
let mut server = Server::from_config("server.json")?;
server.method("add", |a: u32, b: u32| a + b)?;
server.run()?;
```

```rust
let mut client = Client::from_config("client.json")?;
let sum: u32 = client.invoke("add", (2_u32, 3_u32))?;
```

Configuration files, file transfer and live sessions are described in
[docs/tcp.md](docs/tcp.md); runnable programs are in [examples/](examples/).

## Security

Authentication says who connected, not what they may do: check the identity
before acting. Neither `brn` nor this SDK has had an independent audit.

## Development

```bash
(cd ../brn && bash scripts/generate-test-certs.sh)   # once, for the examples
cargo test
cargo test --features quic
```
