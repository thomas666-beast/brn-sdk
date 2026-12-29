//! Reusable method calls over BRN ready connections.
//!
//! Calls are sequential and are never retried automatically.
//! Handlers are responsible for application authorization.
//!
//! The SDK envelope is application data carried by BRN. It does not
//! change the BRN transport protocol.
//!
//! # Two ways to talk
//!
//! - **Request/response**: [`Client::invoke`] calls a method registered
//!   with `Server::method` and waits for the answer.
//! - **Live**: [`Live`] lets both sides send typed messages at any time,
//!   without waiting. Enable it on the server with `Server::live`.
//!   Both modes use the same JSON configuration files.

mod file_server;
pub mod files;
mod live;
#[cfg(feature = "quic")]
pub mod quic;
mod runtime;
mod typed;

use brn::net::{AcceptedConnection, IpAddr, SocketAddr};
use std::collections::HashMap;
use std::io;
use std::time::Duration;

use brn::{MAX_APPLICATION_PAYLOAD_LEN, ReadyClient, ReadyServer};

pub use brn::{
    AuthenticationError, Authenticator, ClientIdentity, ConnectionTimeouts, InvalidIdentity,
};

pub use brn::{CloseReason, LiveConfig, LiveRecv};
pub use live::{Live, LiveEvent, LiveReceiver, LiveSender, Messages};
pub use typed::Method;

const MAGIC: &[u8; 5] = b"BSDK1";
const REQUEST_HEADER_LEN: usize = MAGIC.len() + 2;
const RESPONSE_HEADER_LEN: usize = MAGIC.len() + 1;

const STATUS_OK: u8 = 0;
const STATUS_UNKNOWN_METHOD: u8 = 1;
const STATUS_HANDLER_FAILED: u8 = 2;
const STATUS_INVALID_REQUEST: u8 = 3;
const STATUS_RESPONSE_TOO_LARGE: u8 = 4;

/// A server handler's application result.
///
/// Internal handler error details are not transmitted to clients.
pub type HandlerResult = io::Result<Vec<u8>>;

type Handler = dyn Fn(&Request, &[u8]) -> HandlerResult + Send + Sync + 'static;

/// Server-created context for one SDK method call.
///
/// This is never deserialized from client arguments.
/// Connection addresses are supplied by BRN core.
#[derive(Clone)]
pub struct Request {
    identity: ClientIdentity,
    method: String,
    peer_addr: Option<SocketAddr>,
    local_addr: Option<SocketAddr>,
}

impl Request {
    pub fn identity(&self) -> &ClientIdentity {
        &self.identity
    }

    pub fn method(&self) -> &str {
        &self.method
    }

    pub fn peer_addr(&self) -> Option<SocketAddr> {
        self.peer_addr
    }

    pub fn peer_ip(&self) -> Option<IpAddr> {
        self.peer_addr.map(|address| address.ip())
    }

    pub fn local_addr(&self) -> Option<SocketAddr> {
        self.local_addr
    }
}

type ReadyConnector = dyn FnMut() -> io::Result<ReadyClient> + 'static;

/// Sequential SDK client with optional caller-provided reconnection.
///
/// The connector must establish fresh authenticated application keys.
/// It is used for dedicated file connections and for opening a new
/// method connection after a file transfer.
///
/// Failed application exchanges are never automatically replayed.
pub struct Client {
    connection: Option<ReadyClient>,
    connector: Option<Box<ReadyConnector>>,
    explicitly_closed: bool,
}

impl Client {
    pub fn from_ready(connection: ReadyClient) -> Self {
        Self {
            connection: Some(connection),
            connector: None,
            explicitly_closed: false,
        }
    }

    /// Creates a lazy client with application-controlled connection setup.
    ///
    /// No network I/O occurs until an operation needs a connection.
    ///
    /// The connector must return a fresh authenticated ReadyClient
    /// without sending an application routing handshake.
    ///
    /// Credentials captured by the closure remain owned by that
    /// application-supplied closure for the client's lifetime.
    pub fn with_connector<C>(connector: C) -> Self
    where
        C: FnMut() -> io::Result<ReadyClient> + 'static,
    {
        Self {
            connection: None,
            connector: Some(Box::new(connector)),
            explicitly_closed: false,
        }
    }

    /// Calls a registered method.
    ///
    /// The budget applies to the BRN request/response exchange.
    /// An I/O failure does not establish whether the handler ran.
    /// This method never automatically retries.
    pub fn call(
        &mut self,
        method: &str,
        arguments: &[u8],
        budget: Duration,
    ) -> io::Result<Vec<u8>> {
        if self.explicitly_closed {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "SDK client is closed",
            ));
        }

        // Validate locally before opening a new connection.
        let request = encode_request(method, arguments)?;

        self.ensure_method_connection()?;

        let exchange_result = self
            .connection
            .as_mut()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotConnected, "SDK client is closed"))?
            .request(&request, budget);

        let response = match exchange_result {
            Ok(response) => response,
            Err(error) => {
                self.close_connection();
                return Err(error);
            }
        };

        match decode_response(&response) {
            Ok((STATUS_OK, body)) => Ok(body.to_vec()),

            Ok((STATUS_UNKNOWN_METHOD, _)) => Err(io::Error::new(
                io::ErrorKind::NotFound,
                "remote method is not registered",
            )),

            Ok((STATUS_HANDLER_FAILED, _)) => Err(io::Error::other("remote handler failed")),

            Ok((STATUS_INVALID_REQUEST, _)) => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "server rejected the SDK request",
            )),

            Ok((STATUS_RESPONSE_TOO_LARGE, _)) => Err(io::Error::other(
                "remote result exceeds the SDK payload limit",
            )),

            _ => {
                self.close_connection();

                Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid SDK response; connection closed",
                ))
            }
        }
    }

    /// Reports whether the client is locally closed and cannot open
    /// another connection.
    ///
    /// A lazy client with a connector is not considered closed merely
    /// because it currently has no retained method connection.
    ///
    /// This does not probe the peer or check key expiration.
    pub fn is_closed(&self) -> bool {
        if self.explicitly_closed {
            return true;
        }

        match self.connection.as_ref() {
            Some(connection) => connection.is_closed(),
            None => self.connector.is_none(),
        }
    }

    pub fn close(mut self) {
        self.explicitly_closed = true;
        self.close_connection();
        self.connector = None;
    }

    fn close_connection(&mut self) {
        if let Some(connection) = self.connection.take() {
            connection.close();
        }
    }
}

impl Client {
    /// Uploads a local file and waits for server verification.
    ///
    /// Requires Client::from_config or Client::with_connector.
    ///
    /// Success means verified private upload storage. Call publish_file
    /// separately to register it for downloading.
    ///
    /// Failed exchanges are not automatically retried.
    pub fn upload_file_with_options(
        &mut self,
        path: impl AsRef<std::path::Path>,
        options: files::FileTransferOptions,
    ) -> io::Result<brn::FileUpload> {
        self.prepare_file_transfer()?;

        let connector = self
            .connector
            .as_mut()
            .ok_or_else(file_connector_required)?;

        files::upload_file(|| connector(), path, options)
    }

    /// Uploads a local file and waits for server verification, reporting
    /// progress as `progress(confirmed_bytes, total_bytes)`.
    ///
    /// Same requirements and guarantees as `upload_file_with_options`.
    pub fn upload_file_with_progress<P>(
        &mut self,
        path: impl AsRef<std::path::Path>,
        options: files::FileTransferOptions,
        progress: P,
    ) -> io::Result<brn::FileUpload>
    where
        P: FnMut(u64, u64),
    {
        self.prepare_file_transfer()?;

        let connector = self
            .connector
            .as_mut()
            .ok_or_else(file_connector_required)?;

        files::upload_file_with_progress(connector, path, options, progress)
    }

    /// Publishes an already verified upload.
    ///
    /// Uses the publication route supported by the SDK file service
    /// and the supplied BRN file-server example.
    ///
    /// A lost response leaves the outcome uncertain.
    pub fn publish_file(
        &mut self,
        upload: &brn::FileUpload,
        original_name: &str,
        budget: Duration,
    ) -> io::Result<[u8; 16]> {
        self.prepare_file_transfer()?;

        let connector = self
            .connector
            .as_mut()
            .ok_or_else(file_connector_required)?;

        files::publish_file(|| connector(), upload, original_name, budget)
    }

    /// Downloads and verifies a file into a newly created local path.
    ///
    /// An existing destination is never overwritten.
    ///
    /// On failure, the destination may contain unverified partial data.
    /// The caller decides whether to retain or remove it.
    ///
    /// The remote filename is never used as a local filesystem path.
    pub fn download_file_with_limits(
        &mut self,
        file_id: [u8; 16],
        destination: impl AsRef<std::path::Path>,
        max_file_size: u64,
        budget: Duration,
    ) -> io::Result<files::DownloadInfo> {
        if budget.is_zero() || budget.checked_add(Duration::from_secs(5)).is_none() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid download budget",
            ));
        }

        self.prepare_file_transfer()?;

        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);

        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;

            options.mode(0o600);
        }

        let mut output = options.open(destination)?;

        let connector = self
            .connector
            .as_mut()
            .ok_or_else(file_connector_required)?;

        files::download_file(|| connector(), file_id, &mut output, max_file_size, budget)
    }

    fn prepare_file_transfer(&mut self) -> io::Result<()> {
        if self.explicitly_closed {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "SDK client is closed",
            ));
        }

        if self.connector.is_none() {
            return Err(file_connector_required());
        }

        // Release the method connection before opening a dedicated
        // file connection. The runtime serves one connection at a time.
        self.close_connection();

        Ok(())
    }

    fn ensure_method_connection(&mut self) -> io::Result<()> {
        if self.explicitly_closed {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "SDK client is closed",
            ));
        }

        if self.connection.is_some() {
            return Ok(());
        }

        let connector = self.connector.as_mut().ok_or_else(|| {
            io::Error::new(io::ErrorKind::NotConnected, "SDK client has no connection")
        })?;

        self.connection = Some(connector()?);

        Ok(())
    }
}

impl Client {
    /// Uploads, verifies, and publishes a local file.
    ///
    /// Returns only after the server confirms download registration.
    ///
    /// Uses default transfer limits and budgets. The local source
    /// must remain unchanged throughout the upload.
    ///
    /// Failed exchanges are not automatically replayed. An error can
    /// leave a private upload or published file on the server.
    pub fn upload_file(&mut self, path: impl AsRef<std::path::Path>) -> io::Result<UploadedFile> {
        let path = path.as_ref();

        // Validate metadata before creating an upload.
        let name = path
            .file_name()
            .and_then(|value| value.to_str())
            .filter(|name| {
                !name.is_empty()
                    && name.len() <= 128
                    && !name.starts_with('.')
                    && name.bytes().all(|byte| {
                        byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-')
                    })
            })
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "unsupported upload filename")
            })?
            .to_owned();

        let upload = self.upload_file_with_options(path, files::FileTransferOptions::default())?;

        let id = self.publish_file(&upload, &name, Duration::from_secs(60))?;

        Ok(UploadedFile {
            id: encode_file_id(id),
            size: upload.size(),
            sha256: *upload.sha256(),
        })
    }

    /// Downloads a file into a new local destination and verifies it.
    ///
    /// Existing destinations are never overwritten.
    ///
    /// On error, the destination may contain unverified partial data.
    /// Do not use that output as a successfully downloaded file.
    ///
    /// Uses default size and operation limits.
    pub fn download_file(
        &mut self,
        file_id: &str,
        destination: impl AsRef<std::path::Path>,
    ) -> io::Result<files::DownloadInfo> {
        let id = decode_file_id(file_id)?;
        let options = files::FileTransferOptions::default();

        self.download_file_with_limits(
            id,
            destination,
            options.max_file_size,
            options.operation_budget,
        )
    }
}

/// A verified upload registered for downloading.
///
/// The ID is an identifier, not authorization.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadedFile {
    id: String,
    size: u64,
    sha256: [u8; 32],
}

impl UploadedFile {
    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn size(&self) -> u64 {
        self.size
    }

    pub fn sha256(&self) -> &[u8; 32] {
        &self.sha256
    }
}

pub fn encode_file_id(id: [u8; 16]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";

    let mut encoded = String::with_capacity(32);

    for byte in id {
        encoded.push(HEX[(byte >> 4) as usize] as char);
        encoded.push(HEX[(byte & 0x0f) as usize] as char);
    }

    encoded
}

pub fn decode_file_id(encoded: &str) -> io::Result<[u8; 16]> {
    fn nibble(byte: u8) -> Option<u8> {
        match byte {
            b'0'..=b'9' => Some(byte - b'0'),
            b'a'..=b'f' => Some(byte - b'a' + 10),
            b'A'..=b'F' => Some(byte - b'A' + 10),
            _ => None,
        }
    }

    let invalid = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "file ID must contain exactly 32 hexadecimal characters",
        )
    };

    if encoded.len() != 32 {
        return Err(invalid());
    }

    let mut id = [0_u8; 16];

    for (index, pair) in encoded.as_bytes().chunks_exact(2).enumerate() {
        let high = nibble(pair[0]).ok_or_else(invalid)?;
        let low = nibble(pair[1]).ok_or_else(invalid)?;

        id[index] = (high << 4) | low;
    }

    Ok(id)
}

fn file_connector_required() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        "file transfers require Client::from_config \
         or Client::with_connector",
    )
}

/// A registry of explicitly exposed application methods.
#[derive(Default)]
pub struct Router {
    handlers: HashMap<String, Box<Handler>>,
}

impl Router {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers an identity-aware byte-level handler.
    ///
    /// Identity is authentication context, not automatic authorization.
    pub fn register<F>(&mut self, method: &str, handler: F) -> io::Result<()>
    where
        F: Fn(&ClientIdentity, &[u8]) -> HandlerResult + Send + Sync + 'static,
    {
        self.register_request(method, move |request, arguments| {
            handler(request.identity(), arguments)
        })
    }

    fn register_request<F>(&mut self, method: &str, handler: F) -> io::Result<()>
    where
        F: Fn(&Request, &[u8]) -> HandlerResult + Send + Sync + 'static,
    {
        validate_method(method)?;

        if self.handlers.contains_key(method) {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "method is already registered",
            ));
        }

        self.handlers.insert(method.to_owned(), Box::new(handler));

        Ok(())
    }

    /// Receives and answers exactly one BRN method request.
    ///
    /// Receive and response budgets are separate. Neither budget
    /// preempts handler execution.
    ///
    /// Socket metadata is supplied by the ready connection.
    /// Payload logging requires the `debug-payloads` feature.
    ///
    /// This method does not route file-transfer connections.
    pub fn serve_one(
        &self,
        connection: &mut ReadyServer,
        receive_budget: Duration,
        response_budget: Duration,
    ) -> io::Result<()> {
        let request = connection.receive_request(receive_budget)?;

        self.respond_to_received_request(connection, &request, response_budget)
    }

    /// Dispatches and answers an already-received method request.
    ///
    /// The request must be the pending request on this connection.
    /// This function does not receive another request.
    fn respond_to_received_request(
        &self,
        connection: &mut ReadyServer,
        request: &[u8],
        response_budget: Duration,
    ) -> io::Result<()> {
        let started = std::time::Instant::now();

        let method = decode_request(request)
            .map(|(method, _)| method)
            .unwrap_or("<invalid-request>");

        log::debug!(
            target: "brn_sdk::server",
            "request received method={:?} bytes={}",
            method,
            request.len(),
        );

        if let Ok((_, arguments)) = decode_request(request) {
            debug_payload("request arguments", arguments);
        }

        let info = *connection.connection_info();

        let response = self.dispatch(
            connection.identity(),
            request,
            Some(info.peer_addr()),
            Some(info.local_addr()),
        );

        let (status, body) = decode_response(&response)?;

        log::debug!(
            target: "brn_sdk::server",
            "response prepared method={:?} status={} bytes={} \
             dispatch_elapsed_us={}",
            method,
            status_name(status),
            response.len(),
            started.elapsed().as_micros(),
        );

        debug_payload("response body", body);

        match connection.respond(&response, response_budget) {
            Ok(()) => {
                log::debug!(
                    target: "brn_sdk::server",
                    "response sent method={:?} elapsed_us={}",
                    method,
                    started.elapsed().as_micros(),
                );

                Ok(())
            }
            Err(error) => {
                log::debug!(
                    target: "brn_sdk::server",
                    "response send failed method={:?} error={:?}",
                    method,
                    error,
                );

                Err(error)
            }
        }
    }

    fn dispatch(
        &self,
        identity: &ClientIdentity,
        encoded_request: &[u8],
        peer_addr: Option<SocketAddr>,
        local_addr: Option<SocketAddr>,
    ) -> Vec<u8> {
        let (method, arguments) = match decode_request(encoded_request) {
            Ok(decoded) => decoded,
            Err(_) => {
                return encode_response(STATUS_INVALID_REQUEST, &[]);
            }
        };

        let Some(handler) = self.handlers.get(method) else {
            return encode_response(STATUS_UNKNOWN_METHOD, &[]);
        };

        let request = Request {
            identity: identity.clone(),
            method: method.to_owned(),
            peer_addr,
            local_addr,
        };

        match handler(&request, arguments) {
            Ok(body)
                if body.len()
                    <= MAX_APPLICATION_PAYLOAD_LEN.saturating_sub(RESPONSE_HEADER_LEN) =>
            {
                encode_response(STATUS_OK, &body)
            }
            Ok(_) => encode_response(STATUS_RESPONSE_TOO_LARGE, &[]),
            Err(_) => encode_response(STATUS_HANDLER_FAILED, &[]),
        }
    }
}

fn validate_method(method: &str) -> io::Result<()> {
    if method.is_empty() || method.len() > u16::MAX as usize {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "method name must contain 1..=65535 UTF-8 bytes",
        ));
    }

    Ok(())
}

fn encode_request(method: &str, arguments: &[u8]) -> io::Result<Vec<u8>> {
    validate_method(method)?;

    let length = REQUEST_HEADER_LEN
        .checked_add(method.len())
        .and_then(|length| length.checked_add(arguments.len()))
        .filter(|&length| length <= MAX_APPLICATION_PAYLOAD_LEN)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "SDK request exceeds the BRN payload limit",
            )
        })?;

    let mut request = Vec::with_capacity(length);

    request.extend_from_slice(MAGIC);
    request.extend_from_slice(&(method.len() as u16).to_be_bytes());
    request.extend_from_slice(method.as_bytes());
    request.extend_from_slice(arguments);

    Ok(request)
}

fn decode_request(request: &[u8]) -> io::Result<(&str, &[u8])> {
    if request.len() < REQUEST_HEADER_LEN || !request.starts_with(MAGIC) {
        return Err(invalid_envelope());
    }

    let name_length = u16::from_be_bytes([request[MAGIC.len()], request[MAGIC.len() + 1]]) as usize;

    let name_end = REQUEST_HEADER_LEN + name_length;

    let name_bytes = request
        .get(REQUEST_HEADER_LEN..name_end)
        .ok_or_else(invalid_envelope)?;

    let method = std::str::from_utf8(name_bytes).map_err(|_| invalid_envelope())?;

    if method.is_empty() {
        return Err(invalid_envelope());
    }

    Ok((method, &request[name_end..]))
}

fn encode_response(status: u8, body: &[u8]) -> Vec<u8> {
    let mut response = Vec::with_capacity(RESPONSE_HEADER_LEN + body.len());

    response.extend_from_slice(MAGIC);
    response.push(status);
    response.extend_from_slice(body);

    response
}

fn decode_response(response: &[u8]) -> io::Result<(u8, &[u8])> {
    if response.len() < RESPONSE_HEADER_LEN || !response.starts_with(MAGIC) {
        return Err(invalid_envelope());
    }

    let status = response[MAGIC.len()];
    let body = &response[RESPONSE_HEADER_LEN..];

    if status > STATUS_RESPONSE_TOO_LARGE || (status != STATUS_OK && !body.is_empty()) {
        return Err(invalid_envelope());
    }

    Ok((status, body))
}

fn invalid_envelope() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid SDK envelope")
}

/// Connection phase budgets.
///
/// Each phase has its own budget; these do not form a single
/// end-to-end connection deadline.
#[derive(Debug, Clone, Copy)]
pub struct PhaseBudgets {
    authentication: Duration,
    key_establishment: Duration,
}

impl PhaseBudgets {
    pub fn new(authentication: Duration, key_establishment: Duration) -> io::Result<Self> {
        if authentication.is_zero() || key_establishment.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "phase budgets must be greater than zero",
            ));
        }

        Ok(Self {
            authentication,
            key_establishment,
        })
    }
}

/// Client connection settings.
///
/// Trusted certificates are DER-encoded CA certificates.
/// Credentials are passed separately to `Client::connect`.
pub struct ClientConfig {
    pub address: SocketAddr,
    pub server_name: String,
    pub trusted_ca_certificates: Vec<Vec<u8>>,
    pub connect_timeout: Duration,
    pub connection_timeouts: ConnectionTimeouts,
    pub phase_budgets: PhaseBudgets,
}

impl Client {
    /// Connects, authenticates, and establishes application keys.
    ///
    /// Credentials are borrowed during setup and are not retained.
    /// This method never automatically retries.
    ///
    /// The returned client has no connector for file transfers.
    /// Use from_config or with_connector for those operations.
    pub fn connect(config: &ClientConfig, credentials: &[u8]) -> io::Result<Self> {
        Ok(Self::from_ready(Self::connect_ready(config, credentials)?))
    }

    /// Creates a fresh authenticated BRN connection.
    ///
    /// Intended for dedicated transfers and caller-controlled
    /// connection rotation.
    ///
    /// No application routing handshake is sent here.
    /// Credentials are borrowed during setup and are not retained.
    pub fn connect_ready(config: &ClientConfig, credentials: &[u8]) -> io::Result<ReadyClient> {
        if credentials.is_empty() || credentials.len() > 4096 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "credentials must contain 1..=4096 bytes",
            ));
        }

        let trusted_ca_certificates: Vec<&[u8]> = config
            .trusted_ca_certificates
            .iter()
            .map(Vec::as_slice)
            .collect();

        let pending = brn::PendingClient::connect(
            config.address,
            &config.server_name,
            &trusted_ca_certificates,
            config.connect_timeout,
            config.connection_timeouts,
        )?;

        let authenticated =
            pending.authenticate(credentials, config.phase_budgets.authentication)?;

        authenticated.establish_keys(config.phase_budgets.key_establishment)
    }
}

/// Server configuration and optional application runtime.
///
/// Supports both manual socket handling and the configuration-driven
/// application interface.
pub struct Server {
    inner: brn::Server,
    phase_budgets: PhaseBudgets,
    router: Router,
    runtime: Option<runtime::Runtime>,
    file_server: Option<file_server::SharedFileServer>,
    live: Option<live::LiveService>,
}

impl Server {
    /// Creates a server from a DER certificate chain and a PKCS#8
    /// DER private key.
    ///
    /// The certificate chain must be ordered leaf first, followed
    /// by intermediates, without the root CA.
    pub fn new(
        certificate_chain: &[&[u8]],
        private_key_pkcs8: &[u8],
        connection_timeouts: ConnectionTimeouts,
        phase_budgets: PhaseBudgets,
    ) -> io::Result<Self> {
        let inner = brn::Server::new(certificate_chain, private_key_pkcs8, connection_timeouts)?;

        Ok(Self {
            inner,
            phase_budgets,
            router: Router::new(),
            runtime: None,
            file_server: None,
            live: None,
        })
    }

    /// Enables file transfers for the configuration-driven runner.
    ///
    /// Requires a server created with Server::from_config.
    ///
    /// The upload directory must not already exist. Its parent and
    /// the publication directory must remain application-controlled.
    /// On non-Unix systems, the application must configure appropriate
    /// filesystem permissions.
    ///
    /// The callback gates file operations; core ownership checks
    /// still apply. Ordinary method authorization is separate.
    ///
    /// Published copies are stored in a sibling path formed by
    /// appending ".published" to the upload directory path.
    ///
    /// Download registrations are held in memory only. Existing
    /// published files are not automatically registered after restart.
    /// Published copies are not included in upload reservations.
    ///
    /// Initialization can leave created directories behind on failure.
    /// This does not configure manual ServerSession::serve_one calls.
    pub fn files<F>(
        &mut self,
        directory: impl AsRef<std::path::Path>,
        authorize: F,
    ) -> io::Result<()>
    where
        F: Fn(&ClientIdentity) -> bool + Send + Sync + 'static,
    {
        if self.runtime.is_none() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "files requires Server::from_config",
            ));
        }

        if self.file_server.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "file service is already configured",
            ));
        }

        let file_server = file_server::FileServer::create(directory.as_ref(), authorize)?;

        self.file_server = Some(std::sync::Arc::new(std::sync::Mutex::new(file_server)));

        Ok(())
    }

    /// Completes TLS, protocol negotiation, and authentication.
    ///
    /// Key establishment is separate because it depends on the
    /// negotiated mode: request/response or live.
    pub(crate) fn accept_authenticated(
        &self,
        connection: AcceptedConnection,
        authenticator: &dyn Authenticator,
    ) -> io::Result<brn::AuthenticatedServer> {
        let pending = self.inner.accept_connection(connection)?;

        pending.authenticate(authenticator, self.phase_budgets.authentication)
    }

    /// Completes BRN setup for a core-owned accepted connection.
    ///
    /// This serves request/response clients. A connection that
    /// negotiated live mode is refused here; `run` routes those to the
    /// handler registered with `Server::live`.
    pub fn accept(
        &self,
        connection: AcceptedConnection,
        authenticator: &dyn Authenticator,
    ) -> io::Result<ServerSession> {
        let authenticated = self.accept_authenticated(connection, authenticator)?;

        let ready = authenticated.establish_keys(self.phase_budgets.key_establishment)?;

        Ok(ServerSession::from_ready(ready))
    }
}

/// An authenticated server-side SDK connection.
pub struct ServerSession {
    connection: ReadyServer,
}

impl ServerSession {
    pub fn from_ready(connection: ReadyServer) -> Self {
        Self { connection }
    }

    /// Authentication identity only; handlers still authorize operations.
    pub fn identity(&self) -> &ClientIdentity {
        self.connection.identity()
    }

    /// Receives and answers exactly one SDK method request.
    ///
    /// Receive and response budgets are separate. Neither budget
    /// preempts handler execution.
    ///
    /// Payload logging requires the `debug-payloads` feature.
    /// This method does not route file-transfer connections.
    pub fn serve_one(
        &mut self,
        router: &Router,
        receive_budget: Duration,
        response_budget: Duration,
    ) -> io::Result<()> {
        router.serve_one(&mut self.connection, receive_budget, response_budget)
    }

    /// Reports local closure without probing the peer or checking
    /// application-key expiration.
    pub fn is_closed(&self) -> bool {
        self.connection.is_closed()
    }

    pub fn close(self) {
        self.connection.close();
    }
}

fn status_name(status: u8) -> &'static str {
    match status {
        STATUS_OK => "ok",
        STATUS_UNKNOWN_METHOD => "unknown_method",
        STATUS_HANDLER_FAILED => "handler_failed",
        STATUS_INVALID_REQUEST => "invalid_request",
        STATUS_RESPONSE_TOO_LARGE => "response_too_large",
        _ => "unknown_status",
    }
}

#[cfg(feature = "debug-payloads")]
fn debug_payload(label: &str, body: &[u8]) {
    if !log::log_enabled!(
        target: "brn_sdk::server",
        log::Level::Debug
    ) {
        return;
    }

    const PREVIEW_LIMIT: usize = 1024;

    let preview_length = body.len().min(PREVIEW_LIMIT);
    let preview = String::from_utf8_lossy(&body[..preview_length]);

    // Debug formatting escapes newlines and control characters.
    // The preview is text-oriented, not a lossless binary dump.
    log::debug!(
        target: "brn_sdk::server",
        "{} bytes={} preview={:?} truncated={}",
        label,
        body.len(),
        preview,
        body.len() > PREVIEW_LIMIT,
    );
}

#[cfg(not(feature = "debug-payloads"))]
fn debug_payload(_label: &str, _body: &[u8]) {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_round_trip() {
        let encoded = encode_request("echo", b"hello").unwrap();
        let (method, arguments) = decode_request(&encoded).unwrap();

        assert_eq!(method, "echo");
        assert_eq!(arguments, b"hello");
    }

    #[test]
    fn rejects_empty_method() {
        assert!(encode_request("", b"hello").is_err());
    }

    #[test]
    fn rejects_truncated_request() {
        let mut encoded = encode_request("echo", b"hello").unwrap();

        encoded.truncate(REQUEST_HEADER_LEN + 2);

        assert!(decode_request(&encoded).is_err());
    }

    #[test]
    fn rejects_oversized_request() {
        let arguments = vec![0; MAX_APPLICATION_PAYLOAD_LEN];

        assert!(encode_request("echo", &arguments).is_err());
    }

    #[test]
    fn duplicate_registration_does_not_replace_handler() {
        let mut router = Router::new();

        router
            .register("echo", |_, body| Ok(body.to_vec()))
            .unwrap();

        let error = router.register("echo", |_, _| Ok(Vec::new())).unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists,);
    }

    #[test]
    fn response_round_trip() {
        let encoded = encode_response(STATUS_OK, b"hello");
        let (status, body) = decode_response(&encoded).unwrap();

        assert_eq!(status, STATUS_OK);
        assert_eq!(body, b"hello");
    }

    #[test]
    fn rejects_unknown_response_status() {
        let encoded = encode_response(255, &[]);

        assert!(decode_response(&encoded).is_err());
    }

    #[test]
    fn dispatch_preserves_request_context_and_arguments() {
        let mut router = Router::new();

        let identity = ClientIdentity::new("test-client").unwrap();
        let peer: SocketAddr = "127.0.0.1:41000".parse().unwrap();
        let local: SocketAddr = "127.0.0.1:9000".parse().unwrap();

        router
            .register_request("echo", move |request, arguments| {
                assert_eq!(request.identity().as_str(), "test-client",);
                assert_eq!(request.method(), "echo");
                assert_eq!(request.peer_addr(), Some(peer),);
                assert_eq!(request.peer_ip(), Some(peer.ip()),);
                assert_eq!(request.local_addr(), Some(local),);
                assert_eq!(arguments, b"hello");

                Ok(arguments.to_vec())
            })
            .unwrap();

        let request = encode_request("echo", b"hello").unwrap();

        let response = router.dispatch(&identity, &request, Some(peer), Some(local));

        let (status, body) = decode_response(&response).unwrap();

        assert_eq!(status, STATUS_OK);
        assert_eq!(body, b"hello");
    }

    #[test]
    fn dispatch_rejects_file_routes_as_method_envelopes() {
        let router = Router::new();
        let identity = ClientIdentity::new("test-client").unwrap();

        for request in [
            b"EXAMPLE-UPLOAD-1".as_slice(),
            b"EXAMPLE-PUBLISH-1".as_slice(),
        ] {
            let response = router.dispatch(&identity, request, None, None);

            let (status, body) = decode_response(&response).unwrap();

            assert_eq!(status, STATUS_INVALID_REQUEST);
            assert!(body.is_empty());
        }
    }
}

#[cfg(test)]
mod configuration_tests {
    use super::*;

    #[test]
    fn rejects_zero_authentication_budget() {
        assert!(PhaseBudgets::new(Duration::ZERO, Duration::from_secs(10),).is_err());
    }

    #[test]
    fn rejects_zero_key_establishment_budget() {
        assert!(PhaseBudgets::new(Duration::from_secs(10), Duration::ZERO,).is_err());
    }

    #[test]
    fn accepts_positive_phase_budgets() {
        assert!(PhaseBudgets::new(Duration::from_secs(10), Duration::from_secs(10),).is_ok());
    }
}
