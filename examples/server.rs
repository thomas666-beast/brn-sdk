//! Request/response server: typed methods plus file transfer.
//!
//! Start it, then run the `client` example in another terminal.
//! See `examples/README.md` for the one-time setup (certificates and
//! the BRN_TOKEN environment variable).
//!
//!     cargo run --example server
//!
//! Set RUST_LOG=brn_sdk=debug to see every request.

use std::fs;
use std::io;
use std::path::PathBuf;

use brn_sdk::{Request, Server};

mod common;

/// Must match `authentication.identity` in server.json. Only this
/// identity may use file transfers; method calls are open to every
/// authenticated client.
const FILE_IDENTITY: &str = "example-client";

fn hello(name: String) -> String {
    format!("Hello, {name}!")
}

fn age() -> u16 {
    25
}

fn add(a: u32, b: u32) -> u32 {
    a + b
}

// A function that takes `Request` first receives details about the
// caller. The client never sends this value; the server fills it in.
fn client_info(request: Request) -> String {
    format!(
        "identity={}, ip={:?}, peer={:?}, local={:?}, method={}",
        request.identity().as_str(),
        request.peer_ip(),
        request.peer_addr(),
        request.local_addr(),
        request.method(),
    )
}

fn greet(request: Request, name: String) -> String {
    match request.peer_ip() {
        Some(ip) => format!("Hello, {name}! Your IP is {ip}."),
        None => format!("Hello, {name}! Your IP is unavailable."),
    }
}

fn main() -> io::Result<()> {
    env_logger::init();

    let mut server = Server::from_config(common::example_file("server.json"))?
        .on_error(|error| eprintln!("connection error: {error}"))?;

    server.method("hello", hello)?;
    server.method("age", age)?;
    server.method("add", add)?;
    server.method("client_info", client_info)?;
    server.method("greet", greet)?;

    // File storage lives in the system temporary directory. The SDK
    // requires the upload directory to be new, so this example clears
    // its own scratch directories first. Real servers should choose a
    // permanent, application-controlled location instead.
    let storage: PathBuf = std::env::temp_dir().join("brn-sdk-example-files");
    let published = PathBuf::from(format!("{}.published", storage.display()));

    for directory in [&storage, &published] {
        if directory.exists() {
            fs::remove_dir_all(directory)?;
        }
    }

    server.files(&storage, |identity| identity.as_str() == FILE_IDENTITY)?;

    println!("Request/response server ready.");
    println!("Private uploads:  {}", storage.display());
    println!("Published copies: {}", published.display());
    println!("Download registrations are kept in memory only.");

    // Handles one connection at a time and never returns unless the
    // listener fails.
    server.run()
}
