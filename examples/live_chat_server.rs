//! A small chat room built on live sessions.
//!
//!     cargo run --example live_chat_server
//!
//! Every client is a live session on its own thread. Messages are
//! broadcast with `try_send`, which never waits: a client that cannot keep
//! up loses a message instead of slowing everyone else down. This is how
//! the bounded send queues are meant to be used.

use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use brn_sdk::{Live, LiveSender, Server};

mod common;

use common::{ChatIn, ChatOut};

struct Member {
    id: u64,
    name: String,
    sender: Arc<LiveSender>,
}

type Room = Arc<Mutex<Vec<Member>>>;

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

fn valid_name(name: &str) -> bool {
    !name.trim().is_empty() && name.len() <= 24 && name.chars().all(|c| !c.is_control())
}

/// Sends `event` to everyone except `except`, without ever waiting.
fn broadcast(room: &Room, except: u64, event: &ChatOut) {
    let mut members = room.lock().unwrap_or_else(PoisonError::into_inner);

    members.retain(|member| {
        if member.id == except {
            return true;
        }

        match member.sender.try_send(event) {
            Ok(()) => true,
            // Queue full: this client is slow. Skip it this time.
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                eprintln!("{} is not keeping up; dropped a message", member.name);
                true
            }
            // The session has ended: forget the member.
            Err(_) => false,
        }
    });
}

fn leave(room: &Room, id: u64) {
    room.lock()
        .unwrap_or_else(PoisonError::into_inner)
        .retain(|member| member.id != id);
}

/// Runs one member's session until they leave. The member is added to
/// the room only after a valid Join, and removed by the caller.
fn serve_member(
    room: &Room,
    id: u64,
    sender: &Arc<LiveSender>,
    live_in: &mut dyn Iterator<Item = io::Result<ChatIn>>,
) -> io::Result<Option<String>> {
    // The first message must be Join.
    let name = match live_in.next() {
        Some(Ok(ChatIn::Join { name })) if valid_name(&name) => name,
        _ => {
            let _ = sender.send(&ChatOut::Notice {
                text: "send Join with a name (1-24 characters) first".to_owned(),
            });

            return Ok(None);
        }
    };

    let users = {
        let mut members = room.lock().unwrap_or_else(PoisonError::into_inner);
        let users: Vec<String> = members.iter().map(|member| member.name.clone()).collect();

        members.push(Member {
            id,
            name: name.clone(),
            sender: Arc::clone(sender),
        });

        users
    };

    sender.send(&ChatOut::Welcome { users })?;
    broadcast(room, id, &ChatOut::Joined { name: name.clone() });

    println!("{name} joined");

    for message in live_in {
        match message {
            Ok(ChatIn::Say { text }) => {
                broadcast(
                    room,
                    id,
                    &ChatOut::Chat {
                        from: name.clone(),
                        text,
                    },
                );
            }
            Ok(ChatIn::Join { .. }) => {}
            Err(error) if error.kind() == io::ErrorKind::InvalidData => {}
            Err(error) => return Err(error),
        }
    }

    Ok(Some(name))
}

fn chat(room: &Room, live: Live) -> io::Result<()> {
    let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);

    let (sender, receiver) = live.split();
    let sender = Arc::new(sender);

    let mut messages = receiver.messages::<ChatIn>();

    let result = serve_member(room, id, &sender, &mut messages);

    // However the session ended, the member leaves the room.
    leave(room, id);

    if let Some(name) = result? {
        println!("{name} left");
        broadcast(room, id, &ChatOut::Left { name });
    }

    sender.close()
}

fn main() -> io::Result<()> {
    env_logger::init();

    let room: Room = Arc::default();

    let server = Server::from_config(common::example_file("server.json"))?
        .on_error(|error| eprintln!("session error: {error}"))?
        .live(move |live| chat(&room, live))?;

    println!("Chat server ready (Ctrl-C to stop).");

    server.run()
}
