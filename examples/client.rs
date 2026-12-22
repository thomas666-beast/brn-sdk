//! Request/response client: typed method calls plus file transfer.
//!
//! Start the `server` example first, then:
//!
//!     cargo run --example client                 # uploads a generated file
//!     cargo run --example client -- ./photo.jpg  # uploads your own file
//!
//! Uploaded file names may contain only letters, digits, '.', '_' and
//! '-', and must not start with a dot.

use std::fs;
use std::io;
use std::path::PathBuf;

use brn_sdk::Client;

mod common;

/// A recognizable 1 MiB file so the example works out of the box.
fn generate_sample_file() -> io::Result<PathBuf> {
    let path = std::env::temp_dir().join("brn-sdk-example-upload.bin");
    let bytes: Vec<u8> = (0..1024 * 1024).map(|i: usize| (i % 251) as u8).collect();

    fs::write(&path, bytes)?;

    Ok(path)
}

fn main() -> io::Result<()> {
    env_logger::init();

    // Connects, authenticates, and sets up encryption. Credentials come
    // from the environment variable named in client.json.
    let mut client = Client::from_config(common::example_file("client.json"))?;

    // ---- Typed method calls -------------------------------------------
    //
    // Arguments are passed as a tuple: `()` for none, `(x,)` for one.
    let greeting: String = client.invoke("hello", ("Thomas",))?;
    let age: u16 = client.invoke("age", ())?;
    let sum: u32 = client.invoke("add", (20_u32, 22_u32))?;
    let info: String = client.invoke("client_info", ())?;
    let greeted: String = client.invoke("greet", ("Thomas",))?;

    println!("{greeting}");
    println!("Age: {age}");
    println!("20 + 22 = {sum}");
    println!("Info: {info}");
    println!("{greeted}");

    // Errors are ordinary io::Errors. Asking for a method the server has
    // not registered does not break the connection.
    match client.invoke::<(), String>("no_such_method", ()) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            println!("Unknown method is reported cleanly: {error}");
        }
        other => println!("Unexpected result: {other:?}"),
    }

    // ---- File transfer --------------------------------------------------
    let source = match std::env::args().nth(1) {
        Some(path) => PathBuf::from(path),
        None => generate_sample_file()?,
    };

    let destination = std::env::temp_dir().join("brn-sdk-example-download.bin");

    // Downloads never overwrite: remove a leftover from a previous run.
    if destination.exists() {
        fs::remove_file(&destination)?;
    }

    println!("Uploading: {}", source.display());

    // Uploads, waits for the server to verify, and publishes the file.
    let uploaded = client.upload_file(&source)?;

    println!("File ID: {}", uploaded.id());
    println!("Size:    {} bytes", uploaded.size());

    println!("Downloading to: {}", destination.display());

    // The SDK checks size and SHA-256 itself before returning Ok.
    let downloaded = client.download_file(uploaded.id(), &destination)?;

    assert_eq!(downloaded.size, uploaded.size());
    assert_eq!(&downloaded.sha256, uploaded.sha256());
    assert_eq!(fs::metadata(&destination)?.len(), uploaded.size());

    println!(
        "Verified download: {} ({} bytes, SHA-256 matches)",
        downloaded.original_name, downloaded.size,
    );

    // Method calls keep working after the dedicated file connections.
    let after: String = client.invoke("hello", ("again",))?;

    println!("After file transfer: {after}");

    client.close();

    Ok(())
}
