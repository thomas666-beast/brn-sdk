//! A live client that survives restarts and key expiry.
//!
//! A live session uses one set of encryption keys, which expire after
//! 15 minutes (or earlier if a message or byte limit is reached). There
//! is no in-place rekey: the session closes in an orderly way with
//! `KeyExpired` or `KeyLimit`, and the application connects again. This
//! example shows that pattern, plus backoff when the server is down.
//!
//!     cargo run --example live_reconnect
//!
//! Try stopping and restarting `live_server` while this runs.

use std::io;
use std::thread;
use std::time::Duration;

use brn_sdk::{CloseReason, Live, LiveConfig};

mod common;

use common::{ClientMessage, ServerEvent};

/// Waits 1s, 2s, 4s, ... up to 30s between failed attempts.
fn backoff(failures: u32) -> Duration {
    Duration::from_secs(1 << failures.min(5)).min(Duration::from_secs(30))
}

/// Runs one session. Returns why it ended in an orderly way, or `None`
/// if it failed.
fn run_session(live: &Live) -> io::Result<Option<CloseReason>> {
    live.send(&ClientMessage::Say {
        text: "hello from the reconnecting client".to_owned(),
    })?;

    let mut messages = live.messages::<ServerEvent>();

    for event in messages.by_ref() {
        match event? {
            ServerEvent::Tick { n } => println!("tick {n}"),
            other => println!("<- {other:?}"),
        }
    }

    Ok(messages.close_reason())
}

fn main() -> io::Result<()> {
    env_logger::init();

    // Detect a dead server in about 10 seconds instead of the default
    // 25: ping after 5 s of silence, give up 5 s later. Every value has
    // a hard bound, and an invalid configuration is rejected before any
    // network traffic.
    let config = LiveConfig::new()
        .with_heartbeat_interval(Duration::from_secs(5))
        .with_pong_timeout(Duration::from_secs(5));

    let path = common::example_file("client.json");
    let mut failures = 0_u32;

    loop {
        match Live::from_config_with(&path, config) {
            Ok(live) => {
                failures = 0;
                println!("connected");

                match run_session(&live) {
                    // Keys reached their lifetime or usage limit: this is
                    // expected, so reconnect right away.
                    Ok(Some(CloseReason::KeyExpired | CloseReason::KeyLimit)) => {
                        println!("keys expired; reconnecting");
                        continue;
                    }
                    // The server asked to end the session. Do not fight it.
                    Ok(Some(reason)) => {
                        println!("server closed the session: {reason:?}");
                        return Ok(());
                    }
                    Ok(None) => {}
                    Err(error) => eprintln!("session failed: {error}"),
                }
            }
            Err(error) => eprintln!("could not connect: {error}"),
        }

        failures += 1;

        let wait = backoff(failures);

        eprintln!("retrying in {wait:?}");
        thread::sleep(wait);
    }
}
