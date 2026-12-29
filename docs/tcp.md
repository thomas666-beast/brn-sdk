# brn-sdk over TCP

A small, config-driven SDK on top of [`brn`](../../brn): authenticated,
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

See [`examples/README.md`](../examples/README.md) for every example.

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

- **Perl**: [`../brn-perl`](../../brn-perl) wraps this SDK through a small C
  interface ([`../brn-ffi`](../../brn-ffi)). It provides `Brn::Client`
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

## File server

The SDK includes a file server for uploading and publishing files over the
same encrypted connections. Uploads are private to their owner until they
are published under a name; published files can then be downloaded.

### How publishing works

1. The client uploads to a private area, sending chunks at the upload's
   confirmed offset.
2. On completion the server verifies the upload, then asks to publish it
   under a name.
3. The server copies the file into `<upload directory>.published`, hashes it
   once, and registers it for download.
4. The private upload is discarded.

Publishing never replaces an existing name. If registration fails, the
published copy is removed and the private upload is kept, so the client can
retry.

### File names

Names are 1 to 128 characters: ASCII letters, digits, `.`, `_` and `-`.
A name cannot start with `.`, so it can never collide with the server's
own hidden files (`.<name>.meta` records and `.publish-*.part` staging
files).

### Restart persistence

Download registrations live in memory. For every published file the server
writes a record, `.<name>.meta`, next to it with the owner, upload ID, size
and SHA-256. At startup the server reads these records and registers the
files again without re-reading them, so restart time does not depend on how
much data is stored. Older records without a size and hash are restored by
hashing the file. Entries that cannot be restored are skipped with a
warning. Deleting a published file also removes its record.

Uploads still in progress are not recovered after a restart.

### Durability

Chunks are written without a flush per chunk. A confirmed offset means the
data reached the operating system, not the disk. The file is flushed once,
before whole-file verification, so a completed upload is the durability
point.

### Progress

Uploads and downloads report progress as bytes done and total bytes.
Clients verify the SHA-256 of every download.

### Limits

These are application policy set in `src/file_server.rs`, not protocol
limits:

| Limit | Default |
|---|---|
| Largest file | 50 GB |
| Reserved bytes for uploads in progress | 100 GB |
| Concurrent uploads | 64 |
| Concurrent uploads per client | 4 |
| Registered downloadable files | 4096 |
| Total bytes of registered downloads | 100 GB |

Registering a file fails with `download catalog file limit exceeded` or
`download catalog byte limit exceeded` when a download limit is reached.

### Client functions

Every function takes a connector, a closure that returns a newly connected,
authenticated `ReadyClient`. Upload and publish are separate steps.

| Function | Purpose |
|---|---|
| `upload_file(connect, path, options)` | Upload and verify a local file. Returns a `FileUpload`. Does not publish. |
| `upload_file_with_progress(connect, path, options, progress)` | Same, with `progress(confirmed, total)`. |
| `publish_file(connect, &upload, name, budget)` | Publish a completed upload under a name. Returns the 16-byte file ID. |
| `download_file(connect, file_id, &mut file, max_file_size, budget)` | Download by file ID and verify size and SHA-256. |
| `download_file_with_progress(..., progress)` | Same, with `progress(done, total)` per chunk. |
| `download_file_parallel(connect, file_id, &file, max_file_size, budget, streams, progress)` | Download over 1 to 16 connections. The connector must be `Fn` and `Sync`. |

Downloads use the 16-byte file ID returned by `publish_file`, not the name.

Upload progress is called with `0` before the first chunk and then after
each chunk the server has acknowledged, so `confirmed` only counts bytes
the server has confirmed. The callback runs on the calling thread between
exchanges, so keep it quick.

```rust
let upload = upload_file_with_progress(
    &mut connect,
    "big.bin",
    FileTransferOptions::default(),
    |confirmed, total| eprintln!("upload {confirmed}/{total}"),
)?;

let file_id = publish_file(&mut connect, &upload, "big.bin", Duration::from_secs(30))?;

let mut output = File::create("copy.bin")?;
let info = download_file_with_progress(
    &mut connect,
    file_id,
    &mut output,
    10_000_000_000,
    Duration::from_secs(10),
    |done, total| eprintln!("download {done}/{total}"),
)?;
```

### Transfer options

`FileTransferOptions` has these fields:

| Field | Default |
|---|---|
| `max_file_size` | 10 GB (client side; the server policy is separate) |
| `operation_budget` | 10 s per exchange, not a deadline for the whole transfer |
| `verification_timeout` | 5 minutes, waiting for server verification |
| `verification_poll_interval` | 200 ms |
| `rotation` | `FileUploadRotation::default()` |

Failed exchanges are not retried. For resumable uploads, use
`FileUploadSource` and `FileUploadConnection` directly.
