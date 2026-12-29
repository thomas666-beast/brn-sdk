#![cfg(feature = "quic")]

use std::io::{self, Read};

use brn_sdk::quic::{BlockingClient, Download, Invoke, Limits, Server};
use brn_sdk::{AuthenticationError, Authenticator, ClientIdentity};

struct Token;

impl Authenticator for Token {
    fn authenticate(&self, credentials: &[u8]) -> Result<ClientIdentity, AuthenticationError> {
        if credentials != b"secret" {
            return Err(AuthenticationError::Rejected);
        }
        ClientIdentity::new("alice").map_err(|_| AuthenticationError::Rejected)
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn typed_calls_and_streams() {
    let made = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    let cert = made.cert.der().to_vec();
    let mut server = Server::bind(
        "127.0.0.1:0".parse().unwrap(),
        vec![cert.clone()],
        made.key_pair.serialize_der(),
        Token,
        Limits::default(),
    )
    .unwrap();
    server
        .method("add", |who: &ClientIdentity, (a, b): (u32, u32)| (who.as_str().to_owned(), a + b))
        .unwrap();
    server
        .register_upload("count", |_, _, body| {
            let mut data = Vec::new();
            body.read_to_end(&mut data)?;
            Ok((data.len() as u64).to_be_bytes().to_vec())
        })
        .unwrap();
    server
        .register_download("zeros", |_, _| {
            Ok(Download { length: 100_000, reader: Box::new(io::repeat(0).take(100_000)) })
        })
        .unwrap();
    let address = server.local_addr().unwrap();
    tokio::spawn(server.run());

    tokio::task::spawn_blocking(move || {
        let client = BlockingClient::connect(
            address,
            "localhost",
            vec![cert],
            b"secret",
            Limits::default(),
        )
        .unwrap();
        let (name, sum): (String, u32) = client.invoke("add", &(2, 3)).unwrap();
        assert_eq!((name.as_str(), sum), ("alice", 5));
        let data = vec![1_u8; 3 << 20];
        let reply = client.upload("count", data.len() as u64, data.as_slice()).unwrap();
        assert_eq!(reply, (3_u64 << 20).to_be_bytes());
        let mut out = Vec::new();
        assert_eq!(client.download("zeros", b"", &mut out).unwrap(), 100_000);
    })
    .await
    .unwrap();
}
