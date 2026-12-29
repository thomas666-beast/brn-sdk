//! BRN over QUIC (`brn/4`), with the SDK's typed methods. Enable the `quic`
//! feature.
//!
//! One connection carries many calls at once. Large bodies stream with
//! `upload` and `download`. Credentials and identities are the same as for the
//! TCP server, so an existing [`Authenticator`] works unchanged.

use std::io::{self, Read};
use std::net::SocketAddr;

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::{Authenticator, ClientIdentity};

pub use brn::quic::{BlockingClient, Client, Download, Limits, ShutdownHandle};

fn encode<T: Serialize + ?Sized>(value: &T) -> io::Result<Vec<u8>> {
    serde_json::to_vec(value).map_err(io::Error::other)
}

fn decode<T: DeserializeOwned>(bytes: &[u8]) -> io::Result<T> {
    serde_json::from_slice(bytes)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "unexpected message"))
}

/// A QUIC server. It must be created and run inside a tokio runtime.
pub struct Server {
    inner: brn::quic::Server,
}

impl Server {
    /// `certificates` are DER, leaf first; `private_key` is PKCS#8 DER.
    pub fn bind<A: Authenticator + 'static>(
        address: SocketAddr,
        certificates: Vec<Vec<u8>>,
        private_key: Vec<u8>,
        authenticator: A,
        limits: Limits,
    ) -> io::Result<Self> {
        brn::quic::Server::bind(address, certificates, private_key, authenticator, limits)
            .map(|inner| Self { inner })
    }

    /// A method with typed JSON arguments and result.
    pub fn method<A, R, F>(&mut self, name: &str, handler: F) -> io::Result<()>
    where
        A: DeserializeOwned,
        R: Serialize,
        F: Fn(&ClientIdentity, A) -> R + Send + Sync + 'static,
    {
        self.inner.register(name, move |identity, body| {
            encode(&handler(identity, decode(&body)?))
        })
    }

    /// A method on raw bytes.
    pub fn register<F>(&mut self, name: &str, handler: F) -> io::Result<()>
    where
        F: Fn(&ClientIdentity, Vec<u8>) -> io::Result<Vec<u8>> + Send + Sync + 'static,
    {
        self.inner.register(name, handler)
    }

    /// A large request, read as it arrives.
    pub fn register_upload<F>(&mut self, name: &str, handler: F) -> io::Result<()>
    where
        F: Fn(&ClientIdentity, u64, &mut dyn Read) -> io::Result<Vec<u8>> + Send + Sync + 'static,
    {
        self.inner.register_upload(name, handler)
    }

    /// A large reply.
    pub fn register_download<F>(&mut self, name: &str, handler: F) -> io::Result<()>
    where
        F: Fn(&ClientIdentity, Vec<u8>) -> io::Result<Download> + Send + Sync + 'static,
    {
        self.inner.register_download(name, handler)
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.inner.local_addr()
    }

    pub fn shutdown_handle(&self) -> ShutdownHandle {
        self.inner.shutdown_handle()
    }

    pub async fn run(self) {
        self.inner.run().await;
    }
}

/// Typed calls on a [`BlockingClient`].
pub trait Invoke {
    fn invoke<A: Serialize + ?Sized, R: DeserializeOwned>(
        &self,
        method: &str,
        arguments: &A,
    ) -> io::Result<R>;
}

impl Invoke for BlockingClient {
    fn invoke<A: Serialize + ?Sized, R: DeserializeOwned>(
        &self,
        method: &str,
        arguments: &A,
    ) -> io::Result<R> {
        decode(&self.call(method, &encode(arguments)?)?)
    }
}

/// A typed call on an async [`Client`].
pub async fn invoke<A: Serialize + ?Sized, R: DeserializeOwned>(
    client: &Client,
    method: &str,
    arguments: &A,
) -> io::Result<R> {
    let body = encode(arguments)?;
    decode(&client.call(method, &body).await?)
}
