//! Chat client for `live_chat_server`.
//!
//!     cargo run --example live_chat_client -- alice
//!
//! Type a line and press Enter to send it. Type /quit to leave. Open
//! several terminals with different names to chat between them.

use std::io::{self, BufRead};
use std::thread;
use std::time::Duration;

use brn_sdk::Live;

mod common;

use common::{ChatIn, ChatOut};

fn main() -> io::Result<()> {
    let name = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "guest".to_owned());

    let live = Live::from_config(common::example_file("client.json"))?;
    let (sender, receiver) = live.split();

    sender.send(&ChatIn::Join { name })?;

    // Print what others say as it arrives, even while you are typing.
    let printer = thread::spawn(move || {
        for event in receiver.messages::<ChatOut>() {
            match event {
                Ok(ChatOut::Welcome { users }) => println!("* online: {}", users.join(", ")),
                Ok(ChatOut::Joined { name }) => println!("* {name} joined"),
                Ok(ChatOut::Left { name }) => println!("* {name} left"),
                Ok(ChatOut::Chat { from, text }) => println!("{from}: {text}"),
                Ok(ChatOut::Notice { text }) => println!("* {text}"),
                Err(error) => {
                    eprintln!("* connection problem: {error}");
                    break;
                }
            }
        }

        println!("* disconnected");
    });

    for line in io::stdin().lock().lines() {
        let line = line?;
        let text = line.trim();

        if text == "/quit" {
            break;
        }

        if text.is_empty() {
            continue;
        }

        // A short timeout: if the server cannot take the message, say so
        // instead of freezing the prompt.
        match sender.send_with_timeout(
            &ChatIn::Say {
                text: text.to_owned(),
            },
            Duration::from_secs(2),
        ) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::TimedOut => {
                eprintln!("* the server is slow; message not sent");
            }
            Err(error) => return Err(error),
        }
    }

    // Orderly close: queued messages are delivered, then the server is
    // told we are leaving.
    sender.close()?;
    let _ = printer.join();

    Ok(())
}
