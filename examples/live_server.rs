//! Live server: pushes data to clients without being asked, while
//! also answering what they send. Both happen at the same time over
//! one connection, which is what request/response cannot do.
//!
//!     cargo run --example live_server
//!
//! Then run `live_client` in another terminal. Each client gets its own
//! thread, so many can be connected at once.

use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;

use brn_sdk::{Live, Server};

mod common;

use common::{ClientMessage, ServerEvent};

/// Runs once per connected client, on its own thread.
fn session(live: Live) -> io::Result<()> {
    // Who connected? This is authentication, not authorization: decide
    // here what this identity is allowed to do.
    let who = live
        .identity()
        .map(|identity| identity.as_str().to_owned())
        .unwrap_or_default();

    println!("[{who}] connected from {:?}", live.peer_addr());

    // Speak first. No request needed.
    live.send(&ServerEvent::Welcome {
        identity: who.clone(),
    })?;

    // Split the session so one thread can push while this one listens.
    let (sender, receiver) = live.split();
    let sender = Arc::new(sender);
    let stop = Arc::new(AtomicBool::new(false));

    // Push a tick every second, whether or not the client says anything.
    let ticker = {
        let sender = Arc::clone(&sender);
        let stop = Arc::clone(&stop);

        thread::spawn(move || {
            let mut n = 0;

            while !stop.load(Ordering::Relaxed) {
                thread::sleep(Duration::from_secs(1));
                n += 1;

                // An error means the session ended: stop quietly.
                if sender.send(&ServerEvent::Tick { n }).is_err() {
                    break;
                }
            }
        })
    };

    // Handle incoming messages until the client leaves. Idle periods are
    // skipped for us, and the loop ends when the session closes.
    let mut messages = receiver.messages::<ClientMessage>();

    let mut outcome = Ok(());

    for message in messages.by_ref() {
        match message {
            Ok(ClientMessage::Say { text }) => {
                println!("[{who}] says: {text}");

                if let Err(error) = sender.send(&ServerEvent::Echo { text }) {
                    outcome = Err(error);
                    break;
                }
            }
            Ok(ClientMessage::Goodbye) => {
                // The server can end the session too.
                let _ = sender.send(&ServerEvent::Bye);
                break;
            }
            // A message that is not valid ClientMessage JSON: skip it.
            // The session itself is fine.
            Err(error) if error.kind() == io::ErrorKind::InvalidData => {
                eprintln!("[{who}] ignored a malformed message");
            }
            // Anything else means the session failed.
            Err(error) => {
                outcome = Err(error);
                break;
            }
        }
    }

    stop.store(true, Ordering::Relaxed);
    let _ = ticker.join();

    println!("[{who}] ended: {:?}", messages.close_reason());

    outcome?;

    // Flush what is queued, tell the client we are done, wait for its ack.
    sender.close()
}

fn main() -> io::Result<()> {
    env_logger::init();

    let server = Server::from_config(common::example_file("server.json"))?
        // Failed sessions are reported here (and to the `log` crate if
        // you do not install a handler).
        .on_error(|error| eprintln!("session error: {error}"))?
        // One function runs for every live client.
        .live(session)?
        // Optional: refuse clients beyond this many at once.
        .max_live_sessions(32)?;

    println!("Live server ready (Ctrl-C to stop).");

    server.run()
}
