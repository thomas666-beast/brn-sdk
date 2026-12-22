# brn-sdk

A small, config-driven SDK on top of [`brn`](../brn): authenticated,
encrypted connections with two ways to talk.

| | Request/response | Live |
|---|---|---|
| Who speaks | Client asks, server answers | Either side, any time |
| Server side | `server.method("name", function)` | `server.live(handler)` |
| Client side | `client.invoke("name", args)` | `Live::from_config(path)` |
| Typical use | RPC, file transfer | Notifications, streaming updates, chat |

Both use the same `client.json` / `server.json`, and one server address can
serve both kinds of client.

## Quick start

1. **Create development certificates** (once), from the `brn` crate:

   ```sh
   cd ../brn && bash scripts/generate-test-certs.sh
   ```

2. **Set a shared token** in both terminals (any secret string):

   ```sh
   export BRN_TOKEN='a long random secret'
   ```

3. **Run an example pair**:

   ```sh
   cargo run --example live_server     # terminal 1
   cargo run --example live_client     # terminal 2
   ```

See [`examples/README.md`](examples/README.md) for every example.

## Request/response

```rust
// Server
let mut server = Server::from_config("server.json")?;
server.method("hello", |name: String| format!("Hello, {name}!"))?;
server.run()?;

// Client
let mut client = Client::from_config("client.json")?;
let greeting: String = client.invoke("hello", ("Thomas",))?;
```

Arguments are tuples (`()` for none, `(x,)` for one). A first parameter of
type `Request` receives the caller's identity and address.

## Live sessions

```rust
// Server: runs once per client, each on its own thread.
let server = Server::from_config("server.json")?
    .live(|live: Live| {
        live.send(&"welcome")?;
        for message in live.messages::<String>() {
            live.send(&format!("echo: {}", message?))?;
        }
        Ok(())
    })?;
server.run()?;

// Client
let live = Live::from_config("client.json")?;
live.send(&"hello")?;
for message in live.messages::<String>() {
    println!("{}", message?);
}
```

Messages are anything `serde` can serialize (JSON on the wire). Raw bytes
work too (`send_bytes`, `recv_bytes`).

### Receiving

- `live.messages::<T>()` is an iterator that skips idle periods and ends
  when the session closes. `messages.close_reason()` tells you why.
- `live.recv::<T>(timeout)` returns `LiveEvent::{Message, Timeout, Closed}`
  when you want to do other work while waiting.
- A message that does not decode as `T` is an `InvalidData` error but the
  session continues.

### Sending and backpressure

Send queues are bounded, so a slow peer cannot make memory grow.

- `send` waits up to 10 s for room. `TimedOut` means the peer is too slow;
  the session is still open.
- `try_send` never waits (`WouldBlock` when full). Use it to broadcast
  without letting one slow client hold everyone up (see `live_chat_server`).
- `Ok` means *queued*, not *delivered*.

### Talking and listening at once

`live.split()` returns a `LiveSender` and a `LiveReceiver`. Give each to its
own thread (wrap the sender in an `Arc` to share it).

### Ending a session

- `close()` flushes queued messages, then waits for the peer's
  acknowledgement.
- Dropping the last handle also flushes and closes, in the background,
  without blocking you.
- A connection that disappears *without* a close is reported as an error,
  so a cut connection is never mistaken for a clean goodbye.
- Any protocol or crypto failure ends the session for both directions at
  once.

### Settings

`LiveConfig` bounds message size, queue sizes, heartbeat, and timeouts.
Every value is validated before any network traffic:

```rust
let config = LiveConfig::new()
    .with_heartbeat_interval(Duration::from_secs(5))
    .with_pong_timeout(Duration::from_secs(5));

let live = Live::from_config_with("client.json", config)?;
let server = server.live(handler)?.live_config(config)?;
```

Defaults: 16 KiB messages, 64 queued messages (256 KiB) each way, ping after
15 s of silence, give up 10 s later.

### Key lifetime: reconnect

Encryption keys last 15 minutes (or until a message/byte limit). There is no
in-place rekey: the session closes cleanly with `CloseReason::KeyExpired` or
`KeyLimit` and you connect again. `examples/live_reconnect.rs` shows the
pattern with backoff.

### Server settings

- `server.live(handler)`: enable live sessions. The same address then also
  serves existing request/response clients.
- `.max_live_sessions(n)`: refuse clients beyond `n` at once (default 64).
- `.live_config(config)`: queue/heartbeat settings.
- `.on_error(handler)`: sees failed sessions. Without a handler, errors go to
  the `log` crate at `warn` level. A client that merely disconnects is not
  reported as an error.

> **Note:** live sessions run on their own threads, but request/response
> connections are still served one at a time. While one is connected it
> delays accepting new connections. If you serve both kinds of client, run
> live traffic on its own server.

## Other languages

- **Perl**: [`../brn-perl`](../brn-perl) wraps this SDK through a small C
  interface ([`../brn-ffi`](../brn-ffi)). It provides `Brn::Client`
  (request/response and file transfer) and `Brn::Live`, and works with the
  servers in these examples.

## Security notes

- Authentication proves *who connected*, not *what they may do*. Check
  `live.identity()` / `Request::identity()` before acting on a message.
- The example configuration gives every client the same identity (one shared
  token). Use a real `Authenticator` for per-user identities.
- Message bodies are hidden from `Debug` output of `LiveRecv`, but your own
  logging of received values is up to you: do not log secrets.
- Development certificates are for local testing only.

## Configuration files

`client.json`:

```json
{
  "address": "127.0.0.1:9000",
  "server_name": "localhost",
  "trusted_ca_certificates": ["../../brn/certs/ca.cert.der"],
  "credentials_env": "BRN_TOKEN"
}
```

`server.json`:

```json
{
  "address": "127.0.0.1:9000",
  "certificates": ["../../brn/certs/server.cert.der"],
  "private_key": "../../brn/certs/server.key.der",
  "authentication": { "token_env": "BRN_TOKEN", "identity": "example-client" }
}
```

Paths are relative to the JSON file. Secrets are read from environment
variables, never from the file.
