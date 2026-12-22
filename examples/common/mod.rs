//! Helpers and message types shared by the examples.
#![allow(dead_code)]

use std::path::PathBuf;

use serde::{Deserialize, Serialize};

/// Path of a file in this crate's `examples/` directory.
///
/// Built from `CARGO_MANIFEST_DIR`, so the examples work no matter which
/// directory you run them from.
pub fn example_file(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("examples")
        .join(name)
}

// ---- Messages for live_server / live_client / live_reconnect ----------
//
// Live messages are any type that implements serde's `Serialize` and
// `Deserialize`. Enums make a convenient "protocol": each variant is one
// kind of message.

/// What the client sends to the server.
#[derive(Debug, Serialize, Deserialize)]
pub enum ClientMessage {
    Say { text: String },
    Goodbye,
}

/// What the server pushes to the client.
#[derive(Debug, Serialize, Deserialize)]
pub enum ServerEvent {
    Welcome {
        identity: String,
    },
    /// Sent every second without being asked: the point of live mode.
    Tick {
        n: u64,
    },
    Echo {
        text: String,
    },
    Bye,
}

// ---- Messages for live_chat_server / live_chat_client -----------------

#[derive(Debug, Serialize, Deserialize)]
pub enum ChatIn {
    Join { name: String },
    Say { text: String },
}

#[derive(Debug, Serialize, Deserialize)]
pub enum ChatOut {
    Welcome { users: Vec<String> },
    Joined { name: String },
    Left { name: String },
    Chat { from: String, text: String },
    Notice { text: String },
}
