//! Easy full-duplex live sessions.
//!
//! A live session lets the client and the server send messages to each
//! other at any time over one authenticated, encrypted connection,
//! without waiting for a request or a response.
//!
//! Messages are typed: anything that implements `serde::Serialize` can be
//! sent and anything that implements `serde::Deserialize` can be received.
//! Raw bytes are available too.
//!
//! ```no_run
//! # use brn_sdk::Live;
//! # fn main() -> std::io::Result<()> {
//! let live = Live::from_config("./examples/client.json")?;
//!
//! live.send(&"hello")?;
//!
//! for message in live.messages::<String>() {
//!     println!("server says: {}", message?);
//! }
//! # Ok(())
//! # }
//! ```

use std::io;
use std::marker::PhantomData;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use brn::net::SocketAddr;
use brn::{
    CloseReason, ConnectionLimiter, LiveConfig, LiveRecv, ModePolicy, PaddingPolicy, SessionMode,
};
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::runtime::{is_normal_disconnect, report_error};
use crate::{ClientConfig, ClientIdentity, Server};

/// How long `send` waits for queue space before reporting backpressure.
const SEND_TIMEOUT: Duration = Duration::from_secs(10);

/// How often a blocked `messages()` iterator wakes up to check the session.
const POLL: Duration = Duration::from_secs(1);

/// Default cap on simultaneous live sessions for one server.
const DEFAULT_MAX_LIVE_SESSIONS: usize = 64;

/// One thing that can happen while waiting for a typed message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LiveEvent<T> {
    /// A message arrived and was decoded.
    Message(T),

    /// The wait ended without a message. The session is still open.
    Timeout,

    /// The session ended in an orderly way. Messages received before the
    /// close have already been delivered.
    Closed(CloseReason),
}

/// An open live session. See the [module documentation](self).
///
/// All methods take `&self`, so a `Live` can be shared between threads
/// (for example in an `Arc`). Use [`Live::split`] to hand the sending and
/// receiving sides to different threads.
///
/// Dropping the last handle closes the session in an orderly way in the
/// background: messages already queued are still written. Call
/// [`Live::close`] to wait until the peer has acknowledged.
pub struct Live {
    session: brn::LiveSession,
}

impl Live {
    pub(crate) fn from_session(session: brn::LiveSession) -> Self {
        Self { session }
    }

    /// Connects, authenticates, and starts a live session.
    ///
    /// Credentials are borrowed during setup and are not retained. The
    /// configuration is validated before any network I/O. This method
    /// never retries automatically.
    pub fn connect(
        config: &ClientConfig,
        credentials: &[u8],
        live: LiveConfig,
    ) -> io::Result<Self> {
        if credentials.is_empty() || credentials.len() > 4096 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "credentials must contain 1..=4096 bytes",
            ));
        }

        live.validate()?;

        let trusted: Vec<&[u8]> = config
            .trusted_ca_certificates
            .iter()
            .map(Vec::as_slice)
            .collect();

        // Padding is optional: it is used whenever the server supports it,
        // which hides exact message sizes from a network observer.
        let session = brn::PendingClient::connect_with_mode(
            config.address,
            &config.server_name,
            &trusted,
            config.connect_timeout,
            config.connection_timeouts,
            PaddingPolicy::Optional,
            SessionMode::Live,
        )?
        .authenticate(credentials, config.phase_budgets.authentication)?
        .establish_live(config.phase_budgets.key_establishment, live)?;

        Ok(Self::from_session(session))
    }

    /// On a server, the identity the authenticator accepted.
    ///
    /// This is who connected, not what they are allowed to do. `None` on
    /// the client side.
    pub fn identity(&self) -> Option<&ClientIdentity> {
        self.session.identity()
    }

    /// On a server, the client's address as seen by the listener.
    pub fn peer_addr(&self) -> Option<SocketAddr> {
        self.session.connection_info().map(|info| info.peer_addr())
    }

    /// On a server, the local address the client connected to.
    pub fn local_addr(&self) -> Option<SocketAddr> {
        self.session.connection_info().map(|info| info.local_addr())
    }

    /// Sends a value, waiting up to ten seconds if the send queue is full.
    ///
    /// `Ok` means the message was queued, not delivered. A `TimedOut` error
    /// means the peer is too slow: the session is still open.
    pub fn send<T: Serialize>(&self, value: &T) -> io::Result<()> {
        self.send_with_timeout(value, SEND_TIMEOUT)
    }

    /// Like [`Live::send`] with your own backpressure timeout.
    pub fn send_with_timeout<T: Serialize>(&self, value: &T, timeout: Duration) -> io::Result<()> {
        self.session.send(&encode(value)?, timeout)
    }

    /// Sends a value without waiting; a full queue is `WouldBlock`.
    pub fn try_send<T: Serialize>(&self, value: &T) -> io::Result<()> {
        self.session.try_send(&encode(value)?)
    }

    /// Sends raw bytes.
    pub fn send_bytes(&self, bytes: &[u8]) -> io::Result<()> {
        self.send_bytes_with_timeout(bytes, SEND_TIMEOUT)
    }

    /// Sends raw bytes, waiting up to `timeout` if the queue is full.
    ///
    /// A zero timeout never waits and reports `WouldBlock` when full.
    pub fn send_bytes_with_timeout(&self, bytes: &[u8], timeout: Duration) -> io::Result<()> {
        self.session.send(bytes, timeout)
    }

    /// Waits up to `timeout` for the next message and decodes it.
    ///
    /// A message that does not decode as `T` is an `InvalidData` error but
    /// does not end the session: the caller may keep receiving.
    pub fn recv<T: DeserializeOwned>(&self, timeout: Duration) -> io::Result<LiveEvent<T>> {
        into_event(self.session.recv(timeout)?)
    }

    /// Waits up to `timeout` for the next message without decoding it.
    pub fn recv_bytes(&self, timeout: Duration) -> io::Result<LiveRecv> {
        self.session.recv(timeout)
    }

    /// Iterates over incoming messages until the session closes.
    ///
    /// Idle periods are skipped for you. The iterator ends when the
    /// session closes in an orderly way (see
    /// [`Messages::close_reason`]), and yields one final `Err` if the
    /// session fails.
    pub fn messages<T: DeserializeOwned>(&self) -> Messages<'_, T> {
        Messages::new(&self.session)
    }

    /// Flushes queued messages and closes, waiting for the peer.
    pub fn close(&self) -> io::Result<()> {
        self.session.close()
    }

    /// Whether the session has ended. Performs no I/O.
    pub fn is_closed(&self) -> bool {
        self.session.is_closed()
    }

    /// Separates sending and receiving so two threads can use them.
    pub fn split(self) -> (LiveSender, LiveReceiver) {
        let (sender, receiver) = self.session.split();

        (
            LiveSender { inner: sender },
            LiveReceiver { inner: receiver },
        )
    }
}

/// The sending side of a split [`Live`] session.
///
/// Wrap it in an `Arc` to send from several threads.
pub struct LiveSender {
    inner: brn::LiveSender,
}

impl LiveSender {
    /// See [`Live::send`].
    pub fn send<T: Serialize>(&self, value: &T) -> io::Result<()> {
        self.send_with_timeout(value, SEND_TIMEOUT)
    }

    /// See [`Live::send_with_timeout`].
    pub fn send_with_timeout<T: Serialize>(&self, value: &T, timeout: Duration) -> io::Result<()> {
        self.inner.send(&encode(value)?, timeout)
    }

    /// See [`Live::try_send`].
    pub fn try_send<T: Serialize>(&self, value: &T) -> io::Result<()> {
        self.inner.try_send(&encode(value)?)
    }

    /// See [`Live::send_bytes`].
    pub fn send_bytes(&self, bytes: &[u8]) -> io::Result<()> {
        self.send_bytes_with_timeout(bytes, SEND_TIMEOUT)
    }

    /// See [`Live::send_bytes_with_timeout`].
    pub fn send_bytes_with_timeout(&self, bytes: &[u8], timeout: Duration) -> io::Result<()> {
        self.inner.send(bytes, timeout)
    }

    /// See [`Live::close`].
    pub fn close(&self) -> io::Result<()> {
        self.inner.close()
    }

    /// See [`Live::is_closed`].
    pub fn is_closed(&self) -> bool {
        self.inner.is_closed()
    }
}

/// The receiving side of a split [`Live`] session.
pub struct LiveReceiver {
    inner: brn::LiveReceiver,
}

impl LiveReceiver {
    /// See [`Live::recv`].
    pub fn recv<T: DeserializeOwned>(&self, timeout: Duration) -> io::Result<LiveEvent<T>> {
        into_event(self.inner.recv(timeout)?)
    }

    /// See [`Live::recv_bytes`].
    pub fn recv_bytes(&self, timeout: Duration) -> io::Result<LiveRecv> {
        self.inner.recv(timeout)
    }

    /// See [`Live::messages`].
    pub fn messages<T: DeserializeOwned>(&self) -> Messages<'_, T> {
        Messages::new(&self.inner)
    }

    /// See [`Live::is_closed`].
    pub fn is_closed(&self) -> bool {
        self.inner.is_closed()
    }
}

/// Anything messages can be received from.
trait ByteSource {
    fn next_bytes(&self, timeout: Duration) -> io::Result<LiveRecv>;
}

impl ByteSource for brn::LiveSession {
    fn next_bytes(&self, timeout: Duration) -> io::Result<LiveRecv> {
        self.recv(timeout)
    }
}

impl ByteSource for brn::LiveReceiver {
    fn next_bytes(&self, timeout: Duration) -> io::Result<LiveRecv> {
        self.recv(timeout)
    }
}

/// Iterator over incoming typed messages. See [`Live::messages`].
///
/// Each item is a decoded message or an error. A message that does not
/// decode is an `InvalidData` item and iteration may continue. Any other
/// error means the session failed, and is the last item.
pub struct Messages<'a, T> {
    source: &'a dyn ByteSource,
    finished: bool,
    close_reason: Option<CloseReason>,
    _message: PhantomData<fn() -> T>,
}

impl<'a, T> Messages<'a, T> {
    fn new(source: &'a dyn ByteSource) -> Self {
        Self {
            source,
            finished: false,
            close_reason: None,
            _message: PhantomData,
        }
    }

    /// Why the session closed, once the iterator has ended in an orderly
    /// way. `None` while it is still running or if the session failed.
    pub fn close_reason(&self) -> Option<CloseReason> {
        self.close_reason
    }
}

impl<T: DeserializeOwned> Iterator for Messages<'_, T> {
    type Item = io::Result<T>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.finished {
            return None;
        }

        loop {
            match self.source.next_bytes(POLL) {
                Ok(LiveRecv::Message(bytes)) => return Some(decode(&bytes)),
                Ok(LiveRecv::Timeout) => {}
                Ok(LiveRecv::Closed(reason)) => {
                    self.finished = true;
                    self.close_reason = Some(reason);

                    return None;
                }
                Err(error) => {
                    self.finished = true;

                    return Some(Err(error));
                }
            }
        }
    }
}

fn into_event<T: DeserializeOwned>(received: LiveRecv) -> io::Result<LiveEvent<T>> {
    match received {
        LiveRecv::Message(bytes) => decode(&bytes).map(LiveEvent::Message),
        LiveRecv::Timeout => Ok(LiveEvent::Timeout),
        LiveRecv::Closed(reason) => Ok(LiveEvent::Closed(reason)),
    }
}

fn encode<T: Serialize>(value: &T) -> io::Result<Vec<u8>> {
    serde_json::to_vec(value).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "live message could not be serialized",
        )
    })
}

fn decode<T: DeserializeOwned>(bytes: &[u8]) -> io::Result<T> {
    serde_json::from_slice(bytes).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "live message does not match the expected type",
        )
    })
}

type LiveHandler = dyn Fn(Live) -> io::Result<()> + Send + Sync + 'static;

/// Server-side live settings.
pub(crate) struct LiveService {
    handler: Arc<LiveHandler>,
    config: LiveConfig,
    limiter: ConnectionLimiter,
}

impl Server {
    /// Accepts live sessions and runs `handler` once for each.
    ///
    /// The handler runs on its own thread, so one slow or long-lived
    /// session never blocks another. When it returns, the session is
    /// closed in an orderly way (queued messages are still delivered). An
    /// `Err` from the handler is reported through
    /// [`Server::on_error`].
    ///
    /// Enabling this makes the server accept both live clients
    /// (`Live::from_config`) and existing request/response clients
    /// (`Client::from_config`) on the same address.
    ///
    /// Live sessions run on their own threads, but request/response
    /// connections are still served one at a time by `run`. While one is
    /// connected it delays accepting new connections, so use a dedicated
    /// server for live traffic if you also serve request/response clients.
    ///
    /// The authenticated identity is available as `live.identity()`;
    /// authorization remains the handler's responsibility.
    pub fn live<F>(mut self, handler: F) -> io::Result<Self>
    where
        F: Fn(Live) -> io::Result<()> + Send + Sync + 'static,
    {
        if self.live.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "live sessions are already configured",
            ));
        }

        self.inner = self
            .inner
            .with_session_modes(PaddingPolicy::Optional, ModePolicy::Either)
            .with_v1_compatibility();

        self.live = Some(LiveService {
            handler: Arc::new(handler),
            config: LiveConfig::new(),
            limiter: ConnectionLimiter::new(DEFAULT_MAX_LIVE_SESSIONS)?,
        });

        Ok(self)
    }

    /// Sets queue sizes, heartbeat, and timeouts for live sessions.
    ///
    /// Call after [`Server::live`]. The configuration is validated now.
    pub fn live_config(mut self, config: LiveConfig) -> io::Result<Self> {
        config.validate()?;

        self.live_service_mut()?.config = config;

        Ok(self)
    }

    /// Caps simultaneous live sessions (default 64).
    ///
    /// A client that connects over the cap is refused, and the refusal is
    /// reported through [`Server::on_error`]. Call after [`Server::live`].
    pub fn max_live_sessions(mut self, maximum: usize) -> io::Result<Self> {
        self.live_service_mut()?.limiter = ConnectionLimiter::new(maximum)?;

        Ok(self)
    }

    fn live_service_mut(&mut self) -> io::Result<&mut LiveService> {
        self.live.as_mut().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "call Server::live before configuring live sessions",
            )
        })
    }

    /// Hands an authenticated live connection to its own thread.
    pub(crate) fn spawn_live(&self, authenticated: brn::AuthenticatedServer) -> io::Result<()> {
        let service = self.live.as_ref().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "this server does not accept live sessions",
            )
        })?;

        let permit = service.limiter.try_acquire().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::WouldBlock,
                "live session limit reached; connection refused",
            )
        })?;

        let handler = Arc::clone(&service.handler);
        let config = service.config;
        let budget = self.phase_budgets.key_establishment;

        let reporter = self
            .runtime
            .as_ref()
            .and_then(|runtime| runtime.error_handler());

        thread::Builder::new()
            .name("brn-sdk-live".to_owned())
            .spawn(move || {
                // The slot is released when this thread ends.
                let _permit = permit;

                let result = authenticated
                    .establish_live(budget, config)
                    .map(Live::from_session)
                    .and_then(|live| (*handler)(live));

                if let Err(error) = result {
                    if !is_normal_disconnect(&error) {
                        report_error(reporter.as_ref(), &error);
                    }
                }
            })?;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::collections::VecDeque;

    use super::*;

    /// Plays back a fixed script of receive results.
    struct Script(RefCell<VecDeque<io::Result<LiveRecv>>>);

    impl Script {
        fn new(items: Vec<io::Result<LiveRecv>>) -> Self {
            Self(RefCell::new(items.into()))
        }
    }

    impl ByteSource for Script {
        fn next_bytes(&self, _timeout: Duration) -> io::Result<LiveRecv> {
            self.0
                .borrow_mut()
                .pop_front()
                .unwrap_or_else(|| Ok(LiveRecv::Closed(CloseReason::Normal)))
        }
    }

    fn message(json: &str) -> io::Result<LiveRecv> {
        Ok(LiveRecv::Message(json.as_bytes().to_vec()))
    }

    #[test]
    fn iterator_skips_idle_periods_and_ends_on_close() {
        let script = Script::new(vec![
            message("\"a\""),
            Ok(LiveRecv::Timeout),
            Ok(LiveRecv::Timeout),
            message("\"b\""),
            Ok(LiveRecv::Closed(CloseReason::KeyExpired)),
        ]);

        let mut messages = Messages::<String>::new(&script);

        assert_eq!(messages.next().unwrap().unwrap(), "a");
        assert_eq!(messages.next().unwrap().unwrap(), "b");
        assert!(messages.next().is_none());
        assert_eq!(messages.close_reason(), Some(CloseReason::KeyExpired));

        // Once finished it stays finished.
        assert!(messages.next().is_none());
    }

    #[test]
    fn a_message_of_the_wrong_type_does_not_end_the_iteration() {
        let script = Script::new(vec![message("123"), message("\"ok\"")]);
        let mut messages = Messages::<String>::new(&script);

        let error = messages.next().unwrap().unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert_eq!(messages.next().unwrap().unwrap(), "ok");
        assert!(messages.close_reason().is_none());
    }

    #[test]
    fn a_failed_session_yields_one_error_then_ends() {
        let script = Script::new(vec![
            message("\"before\""),
            Err(io::Error::from(io::ErrorKind::TimedOut)),
        ]);

        let mut messages = Messages::<String>::new(&script);

        assert_eq!(messages.next().unwrap().unwrap(), "before");
        assert_eq!(
            messages.next().unwrap().unwrap_err().kind(),
            io::ErrorKind::TimedOut
        );
        assert!(messages.next().is_none());
        assert!(messages.close_reason().is_none());
    }

    #[test]
    fn events_decode_messages_and_pass_through_timeouts_and_closes() {
        let event = into_event::<u32>(LiveRecv::Message(b"7".to_vec())).unwrap();

        assert_eq!(event, LiveEvent::Message(7));
        assert_eq!(
            into_event::<u32>(LiveRecv::Timeout).unwrap(),
            LiveEvent::Timeout
        );
        assert_eq!(
            into_event::<u32>(LiveRecv::Closed(CloseReason::Normal)).unwrap(),
            LiveEvent::Closed(CloseReason::Normal)
        );
        assert!(into_event::<u32>(LiveRecv::Message(b"\"x\"".to_vec())).is_err());
    }

    #[test]
    fn values_round_trip_through_the_codec() {
        #[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
        enum Event {
            Tick { n: u32 },
            Say(String),
        }

        for value in [Event::Tick { n: 3 }, Event::Say("hi".to_owned())] {
            let bytes = encode(&value).unwrap();

            assert_eq!(decode::<Event>(&bytes).unwrap(), value);
        }
    }
}
