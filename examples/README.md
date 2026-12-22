# Examples

## One-time setup

```sh
# 1. Development certificates (from the brn crate next to this one)
cd ../brn && bash scripts/generate-test-certs.sh && cd ../brn-sdk

# 2. A shared secret, in every terminal you use
export BRN_TOKEN='a long random secret'
```

The examples read `client.json` and `server.json` from this directory, so they
work from any working directory. Add `RUST_LOG=brn_sdk=debug` to see more.

## Request/response

| Example | What it shows |
|---|---|
| `server` + `client` | Typed method calls (`hello`, `add`, `client_info`, ...), error handling for unknown methods, and a verified file upload and download. |

```sh
cargo run --example server
cargo run --example client                 # or: -- ./your-file.ext
```

## Live (full-duplex)

| Example | What it shows |
|---|---|
| `live_server` + `live_client` | The server pushes a tick every second *without being asked* while the client sends messages. One thread listens, another talks (`split`). Server can end a session. |
| `live_chat_server` + `live_chat_client` | A chat room. Many simultaneous sessions, a shared room, and `try_send` so one slow client cannot hold up the others (bounded queues / backpressure). |
| `live_reconnect` | Survives server restarts and the 15-minute key lifetime: reconnect with backoff, and treat `KeyExpired` / `KeyLimit` as expected. Also shows tuning `LiveConfig`. |

```sh
cargo run --example live_server        # terminal 1
cargo run --example live_client        # terminal 2

cargo run --example live_chat_server   # terminal 1
cargo run --example live_chat_client -- alice   # terminal 2
cargo run --example live_chat_client -- bob     # terminal 3

cargo run --example live_reconnect     # then stop/restart live_server
```

Only run one server at a time: they all use the address in `server.json`.

## Troubleshooting

| Message | Cause |
|---|---|
| `credential environment variable BRN_TOKEN is missing` | `BRN_TOKEN` is not exported in this terminal. |
| `cannot read ... ca.cert.der` | Run the certificate script from step 1. |
| certificate expired | Re-run the certificate script (development certificates are short-lived). |
| `no common session mode` / connection closed during setup | The client and server disagree about live mode: start the server with `.live(...)` (the live examples do). |
