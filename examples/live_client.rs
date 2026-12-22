//! Live client: sends and receives at the same time.
//!
//! Start `live_server` first, then:
//!
//!     cargo run --example live_client
//!
//! Watch the ticks arrive between your messages: the server is pushing
//! them on its own schedule.

use std::io;
use std::thread;
use std::time::Duration;

use brn_sdk::Live;

mod common;

use common::{ClientMessage, ServerEvent};

fn main() -> io::Result<()> {
    env_logger::init();

    // Connects, authenticates, and negotiates live mode. Uses the same
    // client.json as the request/response client.
    let live = Live::from_config(common::example_file("client.json"))?;

    // One thread to listen, this one to talk.
    let (sender, receiver) = live.split();

    let listener = thread::spawn(move || {
        let mut messages = receiver.messages::<ServerEvent>();

        for event in messages.by_ref() {
            match event {
                Ok(event) => println!("<- {event:?}"),
                Err(error) => {
                    eprintln!("receive error: {error}");
                    return None;
                }
            }
        }

        // The iterator ended because the session closed in an orderly way.
        messages.close_reason()
    });

    for text in ["hello", "this is live", "no turn-taking needed"] {
        println!("-> {text}");

        sender.send(&ClientMessage::Say {
            text: text.to_owned(),
        })?;

        thread::sleep(Duration::from_millis(1500));
    }

    // Ask to leave; the server answers with Bye and closes.
    sender.send(&ClientMessage::Goodbye)?;

    let reason = listener
        .join()
        .map_err(|_| io::Error::other("listener thread panicked"))?;

    println!("Session ended: {reason:?}");

    Ok(())
}
