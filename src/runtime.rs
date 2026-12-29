use brn::net::{Listener, SocketAddr};
use std::collections::HashMap;
use std::env;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use serde::Deserialize;
use serde::de::DeserializeOwned;
use subtle::ConstantTimeEq;

use crate::file_server::SharedFileServer;
use crate::{
    AuthenticationError, Authenticator, Client, ClientConfig, ClientIdentity, ConnectionTimeouts,
    Live, LiveConfig, Method, PhaseBudgets, Server,
};

const SETUP_TIMEOUT: Duration = Duration::from_secs(10);
const RECEIVE_BUDGET: Duration = Duration::from_secs(30);
const RESPONSE_BUDGET: Duration = Duration::from_secs(10);

/// Simultaneous request/response connections served by `run`.
const MAX_CONNECTIONS: usize = 1024;

pub(crate) type ErrorHandler = dyn Fn(&io::Error) + Send + Sync + 'static;

pub(crate) struct Runtime {
    address: SocketAddr,
    authenticator: Box<dyn Authenticator>,
    on_error: Option<Arc<ErrorHandler>>,
    max_connections: usize,
    per_identity: usize,
    /// Open request/response connections per authenticated identity.
    active: Mutex<HashMap<String, usize>>,
}

/// One connection's share of its identity's allowance.
struct IdentitySlot<'a> {
    active: &'a Mutex<HashMap<String, usize>>,
    identity: String,
}

impl<'a> IdentitySlot<'a> {
    fn claim(
        active: &'a Mutex<HashMap<String, usize>>,
        identity: &str,
        limit: usize,
    ) -> Option<Self> {
        let mut counts = active.lock().ok()?;
        let count = counts.entry(identity.to_owned()).or_insert(0);
        if *count >= limit {
            return None;
        }
        *count += 1;
        Some(Self { active, identity: identity.to_owned() })
    }
}

impl Drop for IdentitySlot<'_> {
    fn drop(&mut self) {
        if let Ok(mut counts) = self.active.lock() {
            if let Some(count) = counts.get_mut(&self.identity) {
                *count -= 1;
                if *count == 0 {
                    counts.remove(&self.identity);
                }
            }
        }
    }
}

/// Reports a connection error to the application, or to the `log`
/// facade when no handler was installed, so failures are never silent.
pub(crate) fn report_error(handler: Option<&Arc<ErrorHandler>>, error: &io::Error) {
    match handler {
        Some(handler) => handler(error),
        None => log::warn!(target: "brn_sdk::server", "connection error: {error}"),
    }
}

/// A peer that simply disconnected is not an error worth reporting.
pub(crate) fn is_normal_disconnect(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::UnexpectedEof
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::BrokenPipe
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ServerFile {
    address: SocketAddr,
    certificates: Vec<PathBuf>,
    private_key: PathBuf,
    authentication: TokenSettings,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ClientFile {
    address: SocketAddr,
    server_name: String,
    trusted_ca_certificates: Vec<PathBuf>,
    credentials_env: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TokenSettings {
    token_env: String,
    identity: String,
}

struct TokenAuthenticator {
    token: Vec<u8>,
    identity: ClientIdentity,
}

impl Authenticator for TokenAuthenticator {
    fn authenticate(&self, credentials: &[u8]) -> Result<ClientIdentity, AuthenticationError> {
        if bool::from(credentials.ct_eq(self.token.as_slice())) {
            Ok(self.identity.clone())
        } else {
            Err(AuthenticationError::Rejected)
        }
    }
}

impl Server {
    /// Loads JSON configuration and prepares an application server.
    ///
    /// Certificate and key paths are relative to the configuration
    /// file's directory, unless absolute paths are supplied.
    ///
    /// This shared-token profile assigns the configured identity to
    /// every successfully authenticated connection.
    pub fn from_config(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref();
        let settings: ServerFile = read_config(path)?;

        if settings.certificates.is_empty() {
            return Err(invalid_input(
                "server configuration requires a certificate chain",
            ));
        }

        let certificates = read_files(path, &settings.certificates, "server certificate")?;

        let private_key = read_file(path, &settings.private_key, "server private key")?;

        let token = read_credentials(&settings.authentication.token_env)?;

        let identity = ClientIdentity::new(settings.authentication.identity)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;

        let certificate_refs: Vec<&[u8]> = certificates.iter().map(Vec::as_slice).collect();

        let mut server = Self::new(
            &certificate_refs,
            &private_key,
            default_connection_timeouts()?,
            default_phase_budgets()?,
        )?;

        server.runtime = Some(Runtime {
            address: settings.address,
            authenticator: Box::new(TokenAuthenticator { token, identity }),
            on_error: None,
            max_connections: MAX_CONNECTIONS,
            per_identity: MAX_CONNECTIONS,
            active: Mutex::new(HashMap::new()),
        });

        Ok(server)
    }

    /// Registers an ordinary function or compatible closure.
    ///
    /// Methods registered this way are callable by every authenticated
    /// client. Use `register` for identity-aware authorization.
    pub fn method<Arguments, F>(&mut self, name: &str, function: F) -> io::Result<()>
    where
        F: Method<Arguments>,
    {
        self.router.method(name, function)
    }

    /// Registers an identity-aware byte-level handler.
    pub fn register<F>(&mut self, name: &str, handler: F) -> io::Result<()>
    where
        F: Fn(&ClientIdentity, &[u8]) -> crate::HandlerResult + Send + Sync + 'static,
    {
        self.router.register(name, handler)
    }

    /// Replaces the configured authentication implementation.
    ///
    /// Custom authenticators must bound their own backend operations.
    pub fn with_authenticator<A>(mut self, authenticator: A) -> io::Result<Self>
    where
        A: Authenticator + 'static,
    {
        self.runtime_mut()?.authenticator = Box::new(authenticator);

        Ok(self)
    }

    /// Sets how many request/response connections may be open in total and
    /// for any one identity, so that a single client cannot take them all.
    pub fn with_limits(mut self, total: usize, per_identity: usize) -> io::Result<Self> {
        if total == 0 || per_identity == 0 {
            return Err(invalid_input("connection limits must be greater than zero"));
        }
        let runtime = self.runtime_mut()?;
        runtime.max_connections = total;
        runtime.per_identity = per_identity;

        Ok(self)
    }

    /// Installs application-chosen reporting for connection errors.
    ///
    /// Fatal listener errors are returned by `run`.
    /// Publication cleanup warnings use the `log` facade.
    pub fn on_error<F>(mut self, handler: F) -> io::Result<Self>
    where
        F: Fn(&io::Error) + Send + Sync + 'static,
    {
        self.runtime_mut()?.on_error = Some(Arc::new(handler));

        Ok(self)
    }

    /// Runs the configured server.
    ///
    /// Every accepted connection is set up and served on its own
    /// thread, so a slow or idle client never blocks others. The
    /// number of simultaneous request/response connections is bounded
    /// (`MAX_CONNECTIONS`); extra connections are refused before TLS.
    ///
    /// File connections are selected by their first request when
    /// a file service has been configured. Transfers run concurrently;
    /// the shared file state is locked only for short local steps.
    ///
    /// Handler execution, publication copying, and catalog hashing
    /// are not preempted by network budgets.
    ///
    /// File maintenance runs after connections finish, not on a
    /// background timer. No graceful-shutdown API is provided yet.
    pub fn run(mut self) -> io::Result<()> {
        let files: Option<SharedFileServer> = self.file_server.take();

        let (address, max_connections) = self
            .runtime
            .as_ref()
            .map(|runtime| (runtime.address, runtime.max_connections))
            .ok_or_else(|| invalid_input("run requires a server created with Server::from_config"))?;

        let listener = Listener::bind(address)?;
        let limiter = brn::ConnectionLimiter::new(max_connections)?;
        let server = Arc::new(self);

        loop {
            let connection = match listener.accept() {
                Ok(connection) => connection,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {
                    continue;
                }
                Err(error) => {
                    // Running out of file descriptors must not stop the
                    // server. Report, wait for connections to close, go on.
                    server.report(&error);
                    thread::sleep(Duration::from_millis(100));
                    continue;
                }
            };

            let Some(permit) = limiter.try_acquire() else {
                // Over capacity: shed load before TLS.
                drop(connection);
                continue;
            };

            let worker_server = Arc::clone(&server);
            let files = files.clone();

            let spawned = thread::Builder::new()
                .name("brn-sdk-conn".to_owned())
                .spawn(move || {
                    let server = worker_server;
                    let _permit = permit;

                    server.handle_connection(connection, files.as_deref());

                    if let Some(files) = files.as_deref() {
                        // Never wait: another thread may be mid-step.
                        if let Ok(mut files) = files.try_lock() {
                            if let Err(error) = files.maintenance() {
                                server.report(&error);
                            }
                        }
                    }
                });

            if let Err(error) = spawned {
                server.report(&error);
            }
        }
    }

    fn report(&self, error: &io::Error) {
        if let Some(runtime) = self.runtime.as_ref() {
            runtime.report(error);
        }
    }

    /// Sets up and serves one connection on the calling worker thread.
    fn handle_connection(
        &self,
        connection: brn::net::AcceptedConnection,
        files: Option<&Mutex<crate::file_server::FileServer>>,
    ) {
        let Some(runtime) = self.runtime.as_ref() else {
            return;
        };

        match self.accept_authenticated(connection, runtime.authenticator.as_ref()) {
            Ok(authenticated) => {
                let Some(_slot) = IdentitySlot::claim(
                    &runtime.active,
                    authenticated.identity().as_str(),
                    runtime.per_identity,
                ) else {
                    return;
                };

                if let Err(error) = self.dispatch_authenticated(authenticated, files) {
                    if is_normal_disconnect(&error) {
                        log::debug!(
                            target: "brn_sdk::server",
                            "peer disconnected: {error}",
                        );
                    } else {
                        runtime.report(&error);
                    }
                }
            }
            Err(error) => {
                runtime.report(&error);
            }
        }
    }

    /// Routes an authenticated connection by its negotiated mode.
    ///
    /// Live sessions get their own thread and return immediately.
    /// Request/response connections are served on this worker thread.
    fn dispatch_authenticated(
        &self,
        authenticated: brn::AuthenticatedServer,
        files: Option<&Mutex<crate::file_server::FileServer>>,
    ) -> io::Result<()> {
        match authenticated.session_mode() {
            brn::SessionMode::Live => self.spawn_live(authenticated),
            brn::SessionMode::RequestResponse => {
                let ready = authenticated.establish_keys(self.phase_budgets.key_establishment)?;

                self.serve_runtime_connection(ready, files)
            }
        }
    }

    fn serve_runtime_connection(
        &self,
        mut connection: brn::ReadyServer,
        files: Option<&Mutex<crate::file_server::FileServer>>,
    ) -> io::Result<()> {
        let first_request = match connection.receive_request(RECEIVE_BUDGET) {
            Ok(request) => request,
            Err(error) => {
                connection.close();
                return Err(error);
            }
        };

        // Method connections retain their existing SDK envelope.
        // Other initial requests are offered to the configured
        // file service, which validates its supported routes.
        if !first_request.starts_with(crate::MAGIC) {
            if let Some(files) = files {
                return crate::file_server::FileServer::serve_shared(
                    files,
                    connection,
                    first_request,
                );
            }
        }

        let result = (|| -> io::Result<()> {
            self.router.respond_to_received_request(
                &mut connection,
                &first_request,
                RESPONSE_BUDGET,
            )?;

            loop {
                self.router
                    .serve_one(&mut connection, RECEIVE_BUDGET, RESPONSE_BUDGET)?;
            }
        })();

        connection.close();

        result
    }

    fn runtime_mut(&mut self) -> io::Result<&mut Runtime> {
        self.runtime
            .as_mut()
            .ok_or_else(|| invalid_input("this operation requires Server::from_config"))
    }
}

impl Client {
    /// Loads JSON configuration and connects without automatic retries.
    ///
    /// CA paths are relative to the configuration file's directory.
    /// Credentials are read from the named environment variable.
    pub fn from_config(path: impl AsRef<Path>) -> io::Result<Self> {
        let (config, credentials, credentials_env) = load_client_settings(path.as_ref())?;

        // Preserve eager setup: configuration and authentication
        // failures are returned by from_config().
        let ready = Self::connect_ready(&config, &credentials)?;

        // Retain the variable name, not the credential bytes.
        drop(credentials);

        let mut client = Self::with_connector(move || {
            let credentials = read_credentials(&credentials_env)?;

            Self::connect_ready(&config, &credentials)
        });

        client.connection = Some(ready);

        Ok(client)
    }
}

impl Live {
    /// Loads the same JSON file as `Client::from_config` and starts a
    /// live session with default settings.
    ///
    /// CA paths are relative to the configuration file's directory and
    /// credentials come from the named environment variable. The server
    /// must have been started with `Server::live`.
    pub fn from_config(path: impl AsRef<Path>) -> io::Result<Self> {
        Self::from_config_with(path, LiveConfig::new())
    }

    /// Like [`Live::from_config`] with your own queue and timer settings.
    pub fn from_config_with(path: impl AsRef<Path>, live: LiveConfig) -> io::Result<Self> {
        let (config, credentials, _) = load_client_settings(path.as_ref())?;

        Self::connect(&config, &credentials, live)
    }
}

/// Reads and validates a client configuration file.
///
/// Returns the connection settings, the credentials read from the
/// environment, and the environment variable's name.
fn load_client_settings(path: &Path) -> io::Result<(ClientConfig, Vec<u8>, String)> {
    let settings: ClientFile = read_config(path)?;

    if settings.trusted_ca_certificates.is_empty() {
        return Err(invalid_input(
            "client configuration requires a trusted CA certificate",
        ));
    }

    if settings.server_name.is_empty() {
        return Err(invalid_input("client configuration requires a server name"));
    }

    let certificates = read_files(
        path,
        &settings.trusted_ca_certificates,
        "trusted CA certificate",
    )?;

    let credentials = read_credentials(&settings.credentials_env)?;

    let config = ClientConfig {
        address: settings.address,
        server_name: settings.server_name,
        trusted_ca_certificates: certificates,
        connect_timeout: SETUP_TIMEOUT,
        connection_timeouts: default_connection_timeouts()?,
        phase_budgets: default_phase_budgets()?,
    };

    Ok((config, credentials, settings.credentials_env))
}

impl Runtime {
    fn report(&self, error: &io::Error) {
        report_error(self.on_error.as_ref(), error);
    }

    pub(crate) fn error_handler(&self) -> Option<Arc<ErrorHandler>> {
        self.on_error.clone()
    }
}

fn default_connection_timeouts() -> io::Result<ConnectionTimeouts> {
    ConnectionTimeouts::new(SETUP_TIMEOUT, SETUP_TIMEOUT, SETUP_TIMEOUT)
}

fn default_phase_budgets() -> io::Result<PhaseBudgets> {
    PhaseBudgets::new(SETUP_TIMEOUT, SETUP_TIMEOUT)
}

fn read_config<T: DeserializeOwned>(path: &Path) -> io::Result<T> {
    let bytes = fs::read(path).map_err(|error| {
        io::Error::new(
            error.kind(),
            format!("could not read configuration {}: {error}", path.display(),),
        )
    })?;

    // Do not include parser excerpts that might expose file contents.
    serde_json::from_slice(&bytes).map_err(|_| {
        invalid_input(format!(
            "invalid configuration or unsupported fields in {}",
            path.display(),
        ))
    })
}

fn resolve_path(config_path: &Path, file: &Path) -> PathBuf {
    if file.is_absolute() {
        file.to_path_buf()
    } else {
        config_path
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .join(file)
    }
}

fn read_file(config_path: &Path, file: &Path, description: &str) -> io::Result<Vec<u8>> {
    let resolved = resolve_path(config_path, file);

    fs::read(&resolved).map_err(|error| {
        io::Error::new(
            error.kind(),
            format!(
                "could not read {description} {}: {error}",
                resolved.display(),
            ),
        )
    })
}

fn read_files(
    config_path: &Path,
    files: &[PathBuf],
    description: &str,
) -> io::Result<Vec<Vec<u8>>> {
    files
        .iter()
        .map(|file| read_file(config_path, file, description))
        .collect()
}

fn read_credentials(variable: &str) -> io::Result<Vec<u8>> {
    if variable.is_empty() || variable.contains('=') || variable.contains('\0') {
        return Err(invalid_input(
            "invalid credential environment variable name",
        ));
    }

    let value = env::var(variable).map_err(|_| {
        invalid_input(format!(
            "credential environment variable {variable} is missing \
             or is not valid UTF-8",
        ))
    })?;

    if value.is_empty() || value.len() > 4096 {
        return Err(invalid_input(
            "credentials must contain 1..=4096 UTF-8 bytes",
        ));
    }

    Ok(value.into_bytes())
}

fn invalid_input(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paths_are_relative_to_config_directory() {
        let actual = resolve_path(
            Path::new("settings/server.json"),
            Path::new("certs/server.der"),
        );

        assert_eq!(actual, PathBuf::from("settings/certs/server.der"),);
    }

    #[test]
    fn token_authenticator_accepts_expected_credentials() {
        let authenticator = TokenAuthenticator {
            token: b"test-secret".to_vec(),
            identity: ClientIdentity::new("test-client").unwrap(),
        };

        let identity = authenticator.authenticate(b"test-secret").unwrap();

        assert_eq!(identity.as_str(), "test-client");
    }

    #[test]
    fn token_authenticator_rejects_other_credentials() {
        let authenticator = TokenAuthenticator {
            token: b"test-secret".to_vec(),
            identity: ClientIdentity::new("test-client").unwrap(),
        };

        assert_eq!(
            authenticator.authenticate(b"wrong-token"),
            Err(AuthenticationError::Rejected),
        );

        assert_eq!(
            authenticator.authenticate(b""),
            Err(AuthenticationError::Rejected),
        );
    }

    #[test]
    fn rejects_unknown_client_configuration_fields() {
        let result = serde_json::from_slice::<ClientFile>(
            br#"{
                "address": "127.0.0.1:9000",
                "server_name": "localhost",
                "trusted_ca_certificates": ["ca.der"],
                "credentials_env": "BRN_TOKEN",
                "unexpected_setting": true
            }"#,
        );

        assert!(result.is_err());
    }
}

#[cfg(test)]
mod file_id_tests {
    use crate::{decode_file_id, encode_file_id};

    #[test]
    fn file_id_round_trips() {
        let id = [
            0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd,
            0xee, 0xff,
        ];

        let encoded = encode_file_id(id);

        assert_eq!(encoded, "00112233445566778899aabbccddeeff",);

        assert_eq!(decode_file_id(&encoded).unwrap(), id);
    }

    #[test]
    fn accepts_uppercase_hexadecimal() {
        assert_eq!(
            decode_file_id("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",).unwrap(),
            [0xaa; 16],
        );
    }

    #[test]
    fn rejects_invalid_file_ids() {
        for encoded in [
            "",
            "1234",
            "gggggggggggggggggggggggggggggggg",
            "000000000000000000000000000000000",
        ] {
            assert!(decode_file_id(encoded).is_err());
        }
    }
}
