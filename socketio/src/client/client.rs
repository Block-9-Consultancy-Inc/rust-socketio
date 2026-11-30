use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, RwLock,
    },
    time::Duration,
};

use super::{ClientBuilder, RawClient};
use crate::{
    error::Result,
    packet::{Packet, PacketId},
    Error,
};
pub(crate) use crate::{event::Event, payload::Payload};
use backoff::ExponentialBackoff;
use backoff::{backoff::Backoff, ExponentialBackoffBuilder};

#[derive(Clone)]
pub struct Client {
    builder: Arc<Mutex<ClientBuilder>>,
    client: Arc<RwLock<RawClient>>,
    backoff: ExponentialBackoff,
    // Set once `disconnect` is called by the user, on this `Client` or on any
    // of its `RawClient`s (e.g. the one passed to a callback), so the poll
    // thread stops instead of reconnecting. Shared with every transport the
    // client (re)connects with. Internal reconnect teardown never sets it.
    manually_disconnected: Arc<AtomicBool>,
}

/// What the poll thread does after receiving a poll result.
#[derive(Debug, PartialEq, Eq)]
enum PollAction {
    /// Keep polling.
    Continue,
    /// Close the transport and reconnect.
    Reconnect,
    /// Stop polling, the transport is already closed.
    Stop,
    /// Close the transport and stop polling.
    CloseAndStop,
}

/// Decides how the poll thread reacts to `packet`.
fn poll_action(
    packet: &Result<Packet>,
    reconnect: bool,
    reconnect_on_disconnect: bool,
    manually_disconnected: bool,
) -> PollAction {
    match packet {
        // the user disconnected, never reconnect
        Err(Error::IncompleteResponseFromEngineIo(_))
        | Err(Error::StoppedEngineIoSocket)
        | Ok(Packet {
            packet_type: PacketId::Disconnect,
            ..
        }) if manually_disconnected => PollAction::Stop,
        //TODO: 0.3.X handle errors
        //TODO: logging error
        Err(Error::IncompleteResponseFromEngineIo(_)) => PollAction::Reconnect,
        // the engine.io connection closed without a socket.io disconnect
        // packet (server gone, ping timeout, ...); if nothing will reopen the
        // socket, stop polling instead of spinning on the closed socket
        Err(Error::StoppedEngineIoSocket) if reconnect => PollAction::Reconnect,
        Err(Error::StoppedEngineIoSocket) => PollAction::Stop,
        Ok(Packet {
            packet_type: PacketId::Disconnect,
            ..
        }) if reconnect_on_disconnect => PollAction::Reconnect,
        // the server disconnected us and we must not reconnect
        Ok(Packet {
            packet_type: PacketId::Disconnect,
            ..
        }) => PollAction::CloseAndStop,
        _ => PollAction::Continue,
    }
}

/// Builds the reconnect backoff. `max_elapsed_time` is disabled, otherwise
/// `next_backoff` returns `None` once 15 minutes have passed since the backoff
/// was created (or last reset), and reconnect attempts would no longer wait.
fn reconnect_backoff(delay_min: u64, delay_max: u64) -> ExponentialBackoff {
    ExponentialBackoffBuilder::new()
        .with_initial_interval(Duration::from_millis(delay_min))
        .with_max_interval(Duration::from_millis(delay_max))
        .with_max_elapsed_time(None)
        .build()
}

impl Client {
    pub(crate) fn new(builder: ClientBuilder) -> Result<Self> {
        let builder_clone = builder.clone();
        let client = builder_clone.connect_raw()?;
        let manually_disconnected = client.manual_disconnect_flag();
        let backoff = reconnect_backoff(builder.reconnect_delay_min, builder.reconnect_delay_max);

        let s = Self {
            builder: Arc::new(Mutex::new(builder)),
            client: Arc::new(RwLock::new(client)),
            backoff,
            manually_disconnected,
        };
        s.poll_callback();

        Ok(s)
    }

    /// Updates the URL the client will connect to when reconnecting.
    /// This is especially useful for updating query parameters.
    pub fn set_reconnect_url<T: Into<String>>(&self, address: T) -> Result<()> {
        self.builder.lock()?.address = address.into();
        Ok(())
    }

    /// Sends a message to the server using the underlying `engine.io` protocol.
    /// This message takes an event, which could either be one of the common
    /// events like "message" or "error" or a custom event like "foo". But be
    /// careful, the data string needs to be valid JSON. It's recommended to use
    /// a library like `serde_json` to serialize the data properly.
    ///
    /// # Example
    /// ```
    /// use rust_socketio::{ClientBuilder, RawClient, Payload};
    /// use serde_json::json;
    ///
    /// let mut socket = ClientBuilder::new("http://localhost:4200/")
    ///     .on("test", |payload: Payload, socket: RawClient| {
    ///         println!("Received: {:#?}", payload);
    ///         socket.emit("test", json!({"hello": true})).expect("Server unreachable");
    ///      })
    ///     .connect()
    ///     .expect("connection failed");
    ///
    /// let json_payload = json!({"token": 123});
    ///
    /// let result = socket.emit("foo", json_payload);
    ///
    /// assert!(result.is_ok());
    /// ```
    pub fn emit<E, D>(&self, event: E, data: D) -> Result<()>
    where
        E: Into<Event>,
        D: Into<Payload>,
    {
        let client = self.client.read()?;
        // TODO(#230): like js client, buffer emit, resend after reconnect
        client.emit(event, data)
    }

    /// Sends a message to the server but `alloc`s an `ack` to check whether the
    /// server responded in a given time span. This message takes an event, which
    /// could either be one of the common events like "message" or "error" or a
    /// custom event like "foo", as well as a data parameter. But be careful,
    /// in case you send a [`Payload::String`], the string needs to be valid JSON.
    /// It's even recommended to use a library like serde_json to serialize the data properly.
    /// It also requires a timeout `Duration` in which the client needs to answer.
    /// If the ack is acked in the correct time span, the specified callback is
    /// called. The callback consumes a [`Payload`] which represents the data send
    /// by the server.
    ///
    /// # Example
    /// ```
    /// use rust_socketio::{ClientBuilder, Payload, RawClient};
    /// use serde_json::json;
    /// use std::time::Duration;
    /// use std::thread::sleep;
    ///
    /// let mut socket = ClientBuilder::new("http://localhost:4200/")
    ///     .on("foo", |payload: Payload, _| println!("Received: {:#?}", payload))
    ///     .connect()
    ///     .expect("connection failed");
    ///
    /// let ack_callback = |message: Payload, socket: RawClient| {
    ///     match message {
    ///         Payload::Text(values) => println!("{:#?}", values),
    ///         Payload::Binary(bytes) => println!("Received bytes: {:#?}", bytes),
    ///         // This is deprecated, use Payload::Text instead.
    ///         Payload::String(str) => println!("{}", str),
    ///    }
    /// };
    ///
    /// let payload = json!({"token": 123});
    /// socket.emit_with_ack("foo", payload, Duration::from_secs(2), ack_callback).unwrap();
    ///
    /// sleep(Duration::from_secs(2));
    /// ```
    pub fn emit_with_ack<F, E, D>(
        &self,
        event: E,
        data: D,
        timeout: Duration,
        callback: F,
    ) -> Result<()>
    where
        F: FnMut(Payload, RawClient) + 'static + Send,
        E: Into<Event>,
        D: Into<Payload>,
    {
        let client = self.client.read()?;
        // TODO(#230): like js client, buffer emit, resend after reconnect
        client.emit_with_ack(event, data, timeout, callback)
    }

    /// Disconnects this client from the server by sending a `socket.io` closing
    /// packet.
    /// # Example
    /// ```rust
    /// use rust_socketio::{ClientBuilder, Payload, RawClient};
    /// use serde_json::json;
    ///
    /// fn handle_test(payload: Payload, socket: RawClient) {
    ///     println!("Received: {:#?}", payload);
    ///     socket.emit("test", json!({"hello": true})).expect("Server unreachable");
    /// }
    ///
    /// let mut socket = ClientBuilder::new("http://localhost:4200/")
    ///     .on("test", handle_test)
    ///     .connect()
    ///     .expect("connection failed");
    ///
    /// let json_payload = json!({"token": 123});
    ///
    /// socket.emit("foo", json_payload);
    ///
    /// // disconnect from the server
    /// socket.disconnect();
    ///
    /// ```
    pub fn disconnect(&self) -> Result<()> {
        // Set before taking the `client` lock: `do_reconnect` checks the flag
        // while holding the write lock, so either it sees the flag and drops
        // the new transport, or the read lock below is acquired after the new
        // transport is installed and closes it.
        self.manually_disconnected.store(true, Ordering::SeqCst);
        let client = self.client.read()?;
        client.disconnect()
    }

    /// Closes the current transport without marking the client as manually
    /// disconnected (used before reconnecting).
    fn disconnect_transport(&self) -> Result<()> {
        let client = self.client.read()?;
        client.close_transport()
    }

    /// Tries to reconnect, waiting with an exponential backoff between attempts.
    /// Returns an error when `max_reconnect_attempts` is exhausted. Returns
    /// `Ok(())` without a new transport when the client was manually
    /// disconnected before or during reconnecting (or `reconnect` is off);
    /// callers check `manually_disconnected` to tell the cases apart.
    fn reconnect(&mut self) -> Result<()> {
        let mut reconnect_attempts = 0;
        let (reconnect, max_reconnect_attempts, reconnect_delay_max) = {
            let builder = self.builder.lock()?;
            (
                builder.reconnect,
                builder.max_reconnect_attempts,
                builder.reconnect_delay_max,
            )
        };

        if !reconnect {
            return Ok(());
        }

        // every outage starts again from the minimum delay
        self.backoff.reset();
        let mut last_error = Error::StoppedEngineIoSocket;

        loop {
            if self.manually_disconnected.load(Ordering::SeqCst) {
                return Ok(());
            }

            if let Some(max_reconnect_attempts) = max_reconnect_attempts {
                reconnect_attempts += 1;
                if reconnect_attempts > max_reconnect_attempts {
                    return Err(last_error);
                }
            }

            // never retry without waiting, even if the backoff gives up
            let delay = self
                .backoff
                .next_backoff()
                .unwrap_or(Duration::from_millis(reconnect_delay_max));
            std::thread::sleep(delay);

            if self.manually_disconnected.load(Ordering::SeqCst) {
                return Ok(());
            }

            match self.do_reconnect() {
                Ok(()) => {
                    self.backoff.reset();
                    return Ok(());
                }
                Err(err) => last_error = err,
            }
        }
    }

    /// Connects a new transport and installs it, unless the client was
    /// manually disconnected meanwhile, in which case the new transport is
    /// closed and not installed (still `Ok(())`).
    fn do_reconnect(&self) -> Result<()> {
        let builder = self.builder.lock()?;
        let mut new_client = builder.clone().connect_raw()?;
        new_client.set_manual_disconnect_flag(self.manually_disconnected.clone());
        let mut client = self.client.write()?;
        // checked under the write lock, see `disconnect`
        if self.manually_disconnected.load(Ordering::SeqCst) {
            drop(client);
            let _ = new_client.close_transport();
            return Ok(());
        }
        *client = new_client;

        Ok(())
    }

    pub(crate) fn iter(&self) -> Iter {
        Iter {
            socket: self.client.clone(),
        }
    }

    fn poll_callback(&self) {
        let mut self_clone = self.clone();
        // Use thread to consume items in iterator in order to call callbacks
        std::thread::spawn(move || {
            // tries to restart a poll cycle whenever a 'normal' error occurs,
            // in case the poll cycle returned `Result::Ok`, the server receives
            // a close frame so it's safe to terminate
            for packet in self_clone.iter() {
                let (reconnect, reconnect_on_disconnect) = match self_clone.builder.lock() {
                    Ok(builder) => (builder.reconnect, builder.reconnect_on_disconnect),
                    Err(_) => (false, false),
                };
                let action = poll_action(
                    &packet,
                    reconnect,
                    reconnect_on_disconnect,
                    self_clone.manually_disconnected.load(Ordering::SeqCst),
                );
                match action {
                    PollAction::Continue => {}
                    PollAction::Stop => break,
                    PollAction::CloseAndStop => {
                        let _ = self_clone.disconnect_transport();
                        break;
                    }
                    PollAction::Reconnect => {
                        let _ = self_clone.disconnect_transport();
                        if self_clone.reconnect().is_err()
                            || self_clone.manually_disconnected.load(Ordering::SeqCst)
                        {
                            // max reconnect attempts reached or the user
                            // disconnected meanwhile, give up
                            break;
                        }
                    }
                }
            }
        });
    }
}

pub(crate) struct Iter {
    socket: Arc<RwLock<RawClient>>,
}

impl Iterator for Iter {
    type Item = Result<Packet>;

    fn next(&mut self) -> Option<Self::Item> {
        let socket = self.socket.read();
        match socket {
            Ok(socket) => match socket.poll() {
                Err(err) => Some(Err(err)),
                Ok(Some(packet)) => Some(Ok(packet)),
                // If the underlying engineIO connection is closed,
                // throw an error so we know to reconnect
                Ok(None) => Some(Err(Error::StoppedEngineIoSocket)),
            },
            Err(_) => {
                // Lock is poisoned, our iterator is useless.
                None
            }
        }
    }
}

#[cfg(test)]
mod test {
    use std::{
        sync::atomic::{AtomicUsize, Ordering},
        time::UNIX_EPOCH,
    };

    use super::*;
    use crate::error::Result;
    use crate::ClientBuilder;
    use serde_json::json;
    use serial_test::serial;
    use std::time::{Duration, SystemTime};
    use url::Url;

    #[test]
    #[serial(reconnect)]
    fn socket_io_reconnect_integration() -> Result<()> {
        static CONNECT_NUM: AtomicUsize = AtomicUsize::new(0);
        static CLOSE_NUM: AtomicUsize = AtomicUsize::new(0);
        static MESSAGE_NUM: AtomicUsize = AtomicUsize::new(0);

        let url = crate::test::socket_io_restart_server();

        let socket = ClientBuilder::new(url)
            .reconnect(true)
            .max_reconnect_attempts(100)
            .reconnect_delay(100, 100)
            .on(Event::Connect, move |_, socket| {
                CONNECT_NUM.fetch_add(1, Ordering::Release);
                let r = socket.emit_with_ack(
                    "message",
                    json!(""),
                    Duration::from_millis(100),
                    |_, _| {},
                );
                assert!(r.is_ok(), "should emit message success");
            })
            .on(Event::Close, move |_, _| {
                CLOSE_NUM.fetch_add(1, Ordering::Release);
            })
            .on("message", move |_, _socket| {
                // test the iterator implementation and make sure there is a constant
                // stream of packets, even when reconnecting
                MESSAGE_NUM.fetch_add(1, Ordering::Release);
            })
            .connect();

        assert!(socket.is_ok(), "should connect success");
        let socket = socket.unwrap();

        // waiting for server to emit message
        std::thread::sleep(std::time::Duration::from_millis(500));

        assert_eq!(load(&CONNECT_NUM), 1, "should connect once");
        assert_eq!(load(&MESSAGE_NUM), 1, "should receive one");
        assert_eq!(load(&CLOSE_NUM), 0, "should not close");

        let r = socket.emit("restart_server", json!(""));
        assert!(r.is_ok(), "should emit restart success");

        // waiting for server to restart
        for _ in 0..10 {
            std::thread::sleep(std::time::Duration::from_millis(400));
            if load(&CONNECT_NUM) == 2 && load(&MESSAGE_NUM) == 2 {
                break;
            }
        }

        assert_eq!(load(&CONNECT_NUM), 2, "should connect twice");
        assert_eq!(load(&MESSAGE_NUM), 2, "should receive two messages");
        assert_eq!(load(&CLOSE_NUM), 1, "should close once");

        socket.disconnect()?;
        Ok(())
    }

    #[test]
    fn socket_io_reconnect_url_auth_integration() -> Result<()> {
        static CONNECT_NUM: AtomicUsize = AtomicUsize::new(0);
        static CLOSE_NUM: AtomicUsize = AtomicUsize::new(0);
        static MESSAGE_NUM: AtomicUsize = AtomicUsize::new(0);

        fn get_url() -> Url {
            let timestamp = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_millis();
            let mut url = crate::test::socket_io_restart_url_auth_server();
            url.set_query(Some(&format!("timestamp={timestamp}")));
            url
        }

        let socket = ClientBuilder::new(get_url())
            .reconnect(true)
            .max_reconnect_attempts(100)
            .reconnect_delay(100, 100)
            .on(Event::Connect, move |_, socket| {
                CONNECT_NUM.fetch_add(1, Ordering::Release);
                let result = socket.emit_with_ack(
                    "message",
                    json!(""),
                    Duration::from_millis(100),
                    |_, _| {},
                );
                assert!(result.is_ok(), "should emit message success");
            })
            .on(Event::Close, move |_, _| {
                CLOSE_NUM.fetch_add(1, Ordering::Release);
            })
            .on("message", move |_, _| {
                // test the iterator implementation and make sure there is a constant
                // stream of packets, even when reconnecting
                MESSAGE_NUM.fetch_add(1, Ordering::Release);
            })
            .connect();

        assert!(socket.is_ok(), "should connect success");
        let socket = socket.unwrap();

        // waiting for server to emit message
        std::thread::sleep(std::time::Duration::from_millis(500));

        assert_eq!(load(&CONNECT_NUM), 1, "should connect once");
        assert_eq!(load(&MESSAGE_NUM), 1, "should receive one");
        assert_eq!(load(&CLOSE_NUM), 0, "should not close");

        // waiting for timestamp in url to expire
        std::thread::sleep(std::time::Duration::from_secs(1));

        socket.set_reconnect_url(get_url())?;

        let result = socket.emit("restart_server", json!(""));
        assert!(result.is_ok(), "should emit restart success");

        // waiting for server to restart
        for _ in 0..10 {
            std::thread::sleep(std::time::Duration::from_millis(400));
            if load(&CONNECT_NUM) == 2 && load(&MESSAGE_NUM) == 2 {
                break;
            }
        }

        assert_eq!(load(&CONNECT_NUM), 2, "should connect twice");
        assert_eq!(load(&MESSAGE_NUM), 2, "should receive two messages");
        assert_eq!(load(&CLOSE_NUM), 1, "should close once");

        socket.disconnect()?;
        Ok(())
    }

    #[test]
    fn socket_io_iterator_integration() -> Result<()> {
        let url = crate::test::socket_io_server();
        let builder = ClientBuilder::new(url);
        let builder_clone = builder.clone();

        let raw_client = builder_clone.connect_raw()?;
        let manually_disconnected = raw_client.manual_disconnect_flag();
        let client = Arc::new(RwLock::new(raw_client));
        let mut socket = Client {
            builder: Arc::new(Mutex::new(builder)),
            client,
            backoff: Default::default(),
            manually_disconnected,
        };
        let socket_clone = socket.clone();

        let packets: Arc<RwLock<Vec<Packet>>> = Default::default();
        let packets_clone = packets.clone();

        std::thread::spawn(move || {
            for packet in socket_clone.iter() {
                {
                    let mut packets = packets_clone.write().unwrap();
                    if let Ok(packet) = packet {
                        (*packets).push(packet);
                    }
                }
            }
        });

        // waiting for client to emit messages
        std::thread::sleep(Duration::from_millis(100));
        let lock = packets.read().unwrap();
        let pre_num = lock.len();
        drop(lock);

        let _ = socket.disconnect_transport();
        socket.reconnect()?;

        // waiting for client to emit messages
        std::thread::sleep(Duration::from_millis(100));

        let lock = packets.read().unwrap();
        let post_num = lock.len();
        drop(lock);

        assert!(
            pre_num < post_num,
            "pre_num {} should less than post_num {}",
            pre_num,
            post_num
        );

        Ok(())
    }

    #[test]
    fn reconnect_backoff_never_gives_up() {
        let mut backoff = reconnect_backoff(100, 1000);
        assert_eq!(backoff.max_elapsed_time, None);

        // pretend the client has been running for longer than the backoff
        // crate's default 15 minute max_elapsed_time
        backoff.start_time = std::time::Instant::now()
            .checked_sub(Duration::from_secs(16 * 60))
            .unwrap();
        for _ in 0..100 {
            let delay = backoff
                .next_backoff()
                .expect("backoff should never give up");
            // randomization_factor of 0.5 may exceed the max interval by 50%
            assert!(delay <= Duration::from_millis(1500));
        }
    }

    #[test]
    fn reconnect_backoff_reset_starts_at_min_delay() {
        let mut backoff = reconnect_backoff(100, 1000);
        for _ in 0..20 {
            backoff.next_backoff();
        }
        assert_eq!(backoff.current_interval, Duration::from_millis(1000));

        backoff.reset();
        assert_eq!(backoff.current_interval, Duration::from_millis(100));
        let delay = backoff.next_backoff().unwrap();
        assert!(delay <= Duration::from_millis(150));
    }

    fn disconnect_packet() -> Packet {
        Packet::new(PacketId::Disconnect, "/".to_owned(), None, None, 0, None)
    }

    #[test]
    fn poll_action_reconnects_on_socket_stop() {
        let stopped = Err(Error::StoppedEngineIoSocket);
        assert_eq!(
            poll_action(&stopped, true, true, false),
            PollAction::Reconnect
        );
        assert_eq!(
            poll_action(&stopped, true, false, false),
            PollAction::Reconnect
        );
        assert_eq!(poll_action(&stopped, false, true, false), PollAction::Stop);
    }

    #[test]
    fn poll_action_stops_after_manual_disconnect() {
        let stopped = Err(Error::StoppedEngineIoSocket);
        assert_eq!(poll_action(&stopped, true, true, true), PollAction::Stop);
        let disconnect = Ok(disconnect_packet());
        assert_eq!(poll_action(&disconnect, true, true, true), PollAction::Stop);
    }

    #[test]
    fn poll_action_server_disconnect() {
        let disconnect = Ok(disconnect_packet());
        assert_eq!(
            poll_action(&disconnect, true, true, false),
            PollAction::Reconnect
        );
        assert_eq!(
            poll_action(&disconnect, true, false, false),
            PollAction::CloseAndStop
        );
    }

    #[test]
    fn poll_action_continues_on_other_packets() {
        let event = Ok(Packet::new(
            PacketId::Event,
            "/".to_owned(),
            Some("[\"foo\"]".to_owned()),
            None,
            0,
            None,
        ));
        assert_eq!(poll_action(&event, true, true, false), PollAction::Continue);
        assert_eq!(poll_action(&event, true, true, true), PollAction::Continue);
    }

    fn load(num: &AtomicUsize) -> usize {
        num.load(Ordering::Acquire)
    }
}
