//! Stream multiplexer using lock-free data structures
//!
//! Manages multiple virtual streams over a single connection.
//!
//! ## Performance Optimizations (P1)
//! - Larger per-stream channel capacity (128) for better throughput
//! - Reduced backpressure with larger buffers

use super::pool::ObjectPool;
use bytes::Bytes;
use dashmap::mapref::entry::Entry;
use dashmap::DashMap;
use ferrotunnel_common::{Result, TunnelError};
use ferrotunnel_protocol::frame::{Frame, OpenStreamFrame, Protocol, StreamPriority};
use kanal::{bounded_async, AsyncReceiver, AsyncSender, ReceiveError};
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tracing::warn;

use crate::transport::batched_sender::WireWake;

/// Longest a control frame (heartbeat, ack, open) may wait for the wire.
///
/// Control frames have their own lane that the batched sender drains first, so
/// a wait this long means the socket itself is stuck, not that data is queued.
/// Data writes have no deadline: they wait in FIFO order until the wire takes
/// them or the session closes the channel (see [`Multiplexer::close_wire`],
/// #136). A full data queue is backpressure, never an error.
const CONTROL_SEND_TIMEOUT: Duration = Duration::from_secs(30);

/// Control-lane capacity per session (heartbeats, acks, opens, errors).
pub const CONTROL_LANE_CAPACITY: usize = 256;

/// Data-lane capacity per session, in frames. Small, so a new stream's first
/// bytes wait behind little queued data (measured: 64 cut a new request's first
/// byte on a saturated 4 MiB/s link from 3.4 s to 1.4 s at equal throughput).
pub const DATA_LANE_CAPACITY: usize = 64;

/// Longest the session read loop waits to deliver into one stream's buffer.
/// Past it the stream is reset: one stuck reader must not stop the session
/// (its heartbeats ride the same loop). Well under the 90 s silence timeout.
const STUCK_DELIVERY: Duration = Duration::from_secs(60);

/// A data write that waited longer than this for the wire is logged.
const SLOW_WRITE_LOG: Duration = Duration::from_secs(1);

/// Per-stream minimum gap between slow-write log lines (and per session for
/// slow deliveries).
const SLOW_WRITE_LOG_EVERY: Duration = Duration::from_secs(30);

/// After [`Multiplexer::close_wire`], how long the batched sender may finish a
/// write before it is aborted: a write blocked on a dead link would otherwise
/// hold the socket until TCP gives up (~15 min).
const SENDER_CLOSE_GRACE: Duration = Duration::from_secs(5);

/// Pool for reusing read buffers in `VirtualStream`
pub type ReadBufferPool = ObjectPool<Vec<u8>>;

/// P1.2: Per-stream channel capacity (was 10, now 128 for better throughput)
/// This reduces backpressure and HOL blocking in multiplex scenarios.
const STREAM_CHANNEL_CAPACITY: usize = 128;

/// New stream queue capacity
const NEW_STREAM_QUEUE_CAPACITY: usize = 32;

type CachedSender = (u32, AsyncSender<Result<Frame>>);

/// Channel item for the batched sender: priority (send order) and frame.
pub type PrioritizedFrame = (StreamPriority, Frame);

/// Manages multiple virtual streams over a single connection
///
/// Uses lock-free data structures for high-concurrency performance:
/// - `DashMap` for concurrent stream access without global locks
/// - `AtomicU32` for lock-free stream ID allocation
/// - `kanal` for fast async channel throughput
/// - `ObjectPool` for read buffer reuse
#[derive(Clone, Debug)]
pub struct Multiplexer {
    streams: Arc<DashMap<u32, AsyncSender<Result<Frame>>>>,
    /// Stream priority for send scheduling (cleaned on CloseStream).
    stream_priorities: Arc<DashMap<u32, StreamPriority>>,
    last_sender: Arc<Mutex<Option<CachedSender>>>,
    /// Set by `close_all_streams`; a stream opened after it fails instead of hanging.
    closed: Arc<AtomicBool>,
    /// Wakes [`Multiplexer::closed`] waiters when `closed` is set.
    close_notify: Arc<tokio::sync::Notify>,
    next_stream_id: Arc<AtomicU32>,
    /// Data lane: `Data` and `CloseStream`, in write order.
    frame_tx: AsyncSender<PrioritizedFrame>,
    /// Control lane, drained before data. `None` sends control on `frame_tx`.
    ctrl_tx: Option<AsyncSender<PrioritizedFrame>>,
    /// Wakes the batched sender (set with the control lane).
    wake: Option<Arc<WireWake>>,
    /// The batched sender task, aborted [`SENDER_CLOSE_GRACE`] after `close_wire`.
    sender: Option<tokio::task::AbortHandle>,
    /// Last slow-delivery log line (throttled per session).
    delivery_logged: Arc<Mutex<Option<std::time::Instant>>>,
    new_stream_tx: AsyncSender<VirtualStream>,
    buffer_pool: ReadBufferPool,
    rate_limiter: Option<crate::rate_limit::SessionRateLimiter>,
    /// Client side of the session: answers probe heartbeats and probe bursts.
    is_client: bool,
    /// Outstanding [`Multiplexer::ping`] calls, keyed by the nonce they sent.
    pending_pings: Arc<DashMap<u64, tokio::sync::oneshot::Sender<()>>>,
    next_ping: Arc<AtomicU64>,
}

/// Queue a data-lane frame, then wake the batched sender. Waits in FIFO order
/// (kanal's waiter list) while the lane is full; fails only once the channel
/// is closed or its receiver gone.
async fn send_data(
    tx: &AsyncSender<PrioritizedFrame>,
    frame: PrioritizedFrame,
    wake: Option<&WireWake>,
) -> io::Result<()> {
    tx.send(frame)
        .await
        .map_err(|e| io::Error::new(io::ErrorKind::BrokenPipe, e.to_string()))?;
    if let Some(wake) = wake {
        wake.wake();
    }
    Ok(())
}

/// Queue a control-lane frame, failing after [`CONTROL_SEND_TIMEOUT`].
async fn send_control(
    tx: &AsyncSender<PrioritizedFrame>,
    frame: PrioritizedFrame,
    wake: Option<&WireWake>,
) -> Result<()> {
    match tokio::time::timeout(CONTROL_SEND_TIMEOUT, send_data(tx, frame, wake)).await {
        Ok(result) => result.map_err(Into::into),
        Err(_) => Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "timed out sending control frame to wire channel",
        )
        .into()),
    }
}

impl Multiplexer {
    pub fn new(
        frame_tx: AsyncSender<PrioritizedFrame>,
        is_client: bool,
    ) -> (Self, AsyncReceiver<VirtualStream>) {
        let (new_stream_tx, new_stream_rx) = bounded_async(NEW_STREAM_QUEUE_CAPACITY);
        let initial_stream_id = if is_client { 1 } else { 2 };
        (
            Self {
                streams: Arc::new(DashMap::new()),
                stream_priorities: Arc::new(DashMap::new()),
                last_sender: Arc::new(Mutex::new(None)),
                closed: Arc::new(AtomicBool::new(false)),
                close_notify: Arc::new(tokio::sync::Notify::new()),
                next_stream_id: Arc::new(AtomicU32::new(initial_stream_id)),
                frame_tx,
                ctrl_tx: None,
                wake: None,
                sender: None,
                delivery_logged: Arc::new(Mutex::new(None)),
                new_stream_tx,
                buffer_pool: ReadBufferPool::with_default_capacity(),
                rate_limiter: None,
                is_client,
                pending_pings: Arc::new(DashMap::new()),
                next_ping: Arc::new(AtomicU64::new(1)),
            },
            new_stream_rx,
        )
    }

    /// Send control frames on `ctrl_tx`, which the batched sender drains before
    /// data, so heartbeats and stream opens never queue behind bulk data.
    #[must_use]
    pub fn with_control_lane(
        mut self,
        ctrl_tx: AsyncSender<PrioritizedFrame>,
        wake: Arc<tokio::sync::Notify>,
        sender: tokio::task::AbortHandle,
    ) -> Self {
        self.ctrl_tx = Some(ctrl_tx);
        self.wake = Some(Arc::new(WireWake::new(wake)));
        self.sender = Some(sender);
        self
    }

    /// Close both wire lanes: queued frames are dropped and every blocked or
    /// later send fails, so writers waiting on a dead session wake up (#136)
    /// and the batched sender exits, releasing the socket.
    pub fn close_wire(&self) {
        let _ = self.frame_tx.close();
        if let Some(ctrl) = &self.ctrl_tx {
            let _ = ctrl.close();
        }
        if let Some(wake) = &self.wake {
            wake.wake();
        }
        if let (Some(sender), Ok(rt)) = (&self.sender, tokio::runtime::Handle::try_current()) {
            let sender = sender.clone();
            rt.spawn(async move {
                tokio::time::sleep(SENDER_CLOSE_GRACE).await;
                sender.abort();
            });
        }
    }

    /// Whether [`Self::close_all_streams`] has run (session ended or replaced).
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    /// Resolves once [`Self::close_all_streams`] has run.
    pub async fn closed(&self) {
        // Registered before the check, so a close in between still wakes it.
        let notified = self.close_notify.notified();
        if self.is_closed() {
            return;
        }
        notified.await;
    }

    /// Queue a control frame on the control lane (the data lane without one).
    async fn send_ctrl(&self, frame: PrioritizedFrame) -> Result<()> {
        let tx = self.ctrl_tx.as_ref().unwrap_or(&self.frame_tx);
        send_control(tx, frame, self.wake.as_deref()).await
    }

    /// Apply `limiter` to the stream-open rate for streams opened through
    /// [`AnyMultiplexer`](crate::stream::AnyMultiplexer).
    ///
    /// Only stream opens are metered here. Byte rates on this transport are
    /// already applied by `TunnelServer::process_messages` as frames arrive.
    #[must_use]
    pub fn with_rate_limiter(mut self, limiter: crate::rate_limit::SessionRateLimiter) -> Self {
        self.rate_limiter = Some(limiter);
        self
    }

    /// The session rate limiter applied to streams from this multiplexer, if any.
    pub fn rate_limiter(&self) -> Option<&crate::rate_limit::SessionRateLimiter> {
        self.rate_limiter.as_ref()
    }

    /// Priority for a frame when sending (used by batched sender order).
    fn priority_for_frame(
        frame: &Frame,
        priorities: &DashMap<u32, StreamPriority>,
    ) -> StreamPriority {
        match frame {
            Frame::Data { stream_id, .. } => priorities
                .get(stream_id)
                .map_or(StreamPriority::Normal, |r| *r),
            Frame::Heartbeat { .. } | Frame::HeartbeatAck { .. } | Frame::HandshakeAck { .. } => {
                StreamPriority::Critical
            }
            Frame::CloseStream { stream_id, .. } => priorities
                .get(stream_id)
                .map_or(StreamPriority::Normal, |r| *r),
            _ => StreamPriority::Normal,
        }
    }

    /// Get the buffer pool for reusing read buffers
    pub fn buffer_pool(&self) -> &ReadBufferPool {
        &self.buffer_pool
    }

    /// Allocate a new stream ID atomically (lock-free).
    ///
    /// IDs advance by two to preserve client/server parity. Returns an error
    /// rather than wrapping past `u32::MAX`, so an exhausted ID space can never
    /// silently alias a live stream.
    #[inline]
    fn allocate_stream_id(&self) -> Result<u32> {
        self.next_stream_id
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(2))
            .map_err(|_| TunnelError::Protocol("stream ID space exhausted".into()))
    }

    /// Send a frame directly to the wire (priority derived from frame type and stream).
    ///
    /// `Data` and `CloseStream` go on the data lane so a close never overtakes
    /// the stream's data; they wait until the wire takes them or the session
    /// closes. Everything else goes on the control lane, bounded by
    /// [`CONTROL_SEND_TIMEOUT`].
    pub async fn send_frame(&self, frame: Frame) -> Result<()> {
        let priority = Self::priority_for_frame(&frame, &self.stream_priorities);
        match frame {
            Frame::Data { .. } | Frame::CloseStream { .. } => {
                send_data(&self.frame_tx, (priority, frame), self.wake.as_deref())
                    .await
                    .map_err(Into::into)
            }
            frame => self.send_ctrl((priority, frame)).await,
        }
    }

    /// Process an incoming frame from the wire
    ///
    /// P1.2: Uses larger channel capacity (128) to reduce backpressure.
    /// Still uses async send to ensure reliable delivery (dropping data breaks protocols).
    pub async fn process_frame(&self, frame: Frame) -> Result<()> {
        match &frame {
            // A heartbeat that reaches the client's multiplexer came from the server: echo its nonce.
            Frame::Heartbeat { timestamp } if self.is_client => {
                self.send_frame(Frame::HeartbeatAck {
                    timestamp: *timestamp,
                })
                .await?;
            }
            Frame::HeartbeatAck { timestamp } => {
                if let Some((_, waiter)) = self.pending_pings.remove(timestamp) {
                    let _ = waiter.send(());
                }
            }
            Frame::OpenStream(open_stream) => {
                let stream_id = open_stream.stream_id;
                let priority = open_stream.priority;
                // P1.2: Use larger channel capacity
                let (tx, rx) = bounded_async(STREAM_CHANNEL_CAPACITY);

                match self.streams.entry(stream_id) {
                    Entry::Occupied(_) => {
                        warn!("Stream {} already exists", stream_id);
                        return Ok(());
                    }
                    Entry::Vacant(entry) => {
                        entry.insert(tx);
                    }
                }
                self.stream_priorities.insert(stream_id, priority);

                let read_buffer = self.buffer_pool.try_acquire().unwrap_or_default();
                let stream = VirtualStream::new(
                    stream_id,
                    rx,
                    self.frame_tx.clone(),
                    priority,
                    read_buffer,
                    self.buffer_pool.clone(),
                    open_stream.protocol,
                )
                .with_wake(self.wake.clone());

                // A probe burst is answered by the tunnel itself, never by the local service.
                if self.is_client {
                    if let Some(bytes) = super::probe::burst_request(&open_stream.headers) {
                        tokio::spawn(super::probe::serve_burst(stream, bytes));
                        return Ok(());
                    }
                }

                // OpenStream is a control path - use async send for reliability
                if self.new_stream_tx.send(stream).await.is_err() {
                    warn!("Failed to queue new stream {}", stream_id);
                    self.streams.remove(&stream_id);
                }
            }
            Frame::Data { stream_id, .. } => {
                let stream_id = *stream_id;
                let tx = self
                    .cached_sender(stream_id)
                    .or_else(|| self.lookup_and_cache_sender(stream_id));

                if let Some(tx) = tx {
                    if !self.deliver(stream_id, &tx, frame).await {
                        self.streams.remove(&stream_id);
                    }
                }
            }
            Frame::CloseStream { stream_id, .. } => {
                let stream_id = *stream_id;
                let tx = self
                    .cached_sender(stream_id)
                    .or_else(|| self.lookup_and_cache_sender(stream_id));

                if let Some(tx) = tx {
                    self.deliver(stream_id, &tx, frame).await;
                }
                self.streams.remove(&stream_id);
                self.stream_priorities.remove(&stream_id);
            }
            _ => {}
        }
        Ok(())
    }

    /// Ends every stream on this multiplexer: the session carrying them is gone.
    /// Each stream's reader gets an error instead of waiting on senders that
    /// ingress handlers keep alive through their own multiplexer clones. An error,
    /// not EOF, so a cut close-delimited response can't pass as complete.
    pub fn close_all_streams(&self) {
        self.closed.store(true, Ordering::SeqCst);
        self.close_notify.notify_waiters();
        if let Ok(mut guard) = self.last_sender.lock() {
            *guard = None;
        }
        for entry in self.streams.iter() {
            // A full channel just drops: its reader sees EOF once the queue drains.
            let _ = entry
                .value()
                .try_send(Err(TunnelError::Protocol("tunnel session closed".into())));
        }
        self.streams.clear();
        self.stream_priorities.clear();
    }

    /// Deliver into a stream's buffer, waiting while it is full. Dropping data
    /// breaks protocols (HTTP, etc.), so a slow but draining reader costs a wait
    /// per frame; one that stops for [`STUCK_DELIVERY`] loses its stream.
    /// Returns false once the reader is gone.
    async fn deliver(&self, stream_id: u32, tx: &AsyncSender<Result<Frame>>, frame: Frame) -> bool {
        let started = std::time::Instant::now();
        let sent = tokio::time::timeout(STUCK_DELIVERY, tx.send(Ok(frame))).await;
        let waited = started.elapsed();
        if waited >= SLOW_WRITE_LOG && self.delivery_log_due() {
            warn!(
                stream_id,
                waited_ms = waited.as_millis() as u64,
                "Delivery into a full stream buffer blocked the session read loop"
            );
        }
        match sent {
            Ok(r) => r.is_ok(),
            Err(_) => {
                warn!(
                    stream_id,
                    "Stream reader stuck for {STUCK_DELIVERY:?}; resetting the stream so the session keeps reading"
                );
                self.reset_stream(stream_id);
                true
            }
        }
    }

    fn delivery_log_due(&self) -> bool {
        let Ok(mut last) = self.delivery_logged.lock() else {
            return true;
        };
        let due = last.is_none_or(|t| t.elapsed() >= SLOW_WRITE_LOG_EVERY);
        if due {
            *last = Some(std::time::Instant::now());
        }
        due
    }

    /// Drop a stream whose reader is stuck: its reader gets an error once it
    /// drains what is queued, and the peer is told to close its side.
    fn reset_stream(&self, stream_id: u32) {
        self.streams.remove(&stream_id);
        let priority = self
            .stream_priorities
            .remove(&stream_id)
            .map_or(StreamPriority::Normal, |(_, p)| p);
        if let Ok(mut guard) = self.last_sender.lock() {
            if guard.as_ref().is_some_and(|(id, _)| *id == stream_id) {
                *guard = None;
            }
        }
        let close = Frame::CloseStream {
            stream_id,
            reason: ferrotunnel_protocol::frame::CloseReason::Error("stream reader stuck".into()),
        };
        let (tx, wake) = (self.frame_tx.clone(), self.wake.clone());
        tokio::spawn(async move {
            let _ = send_data(&tx, (priority, close), wake.as_deref()).await;
            // Sender before wake: the wake's drop must see the lane's last sender gone.
            drop(tx);
        });
    }

    fn cached_sender(&self, stream_id: u32) -> Option<AsyncSender<Result<Frame>>> {
        let guard = self.last_sender.try_lock().ok()?;
        let (cached_id, tx) = guard.as_ref()?;
        if *cached_id == stream_id {
            return Some(tx.clone());
        }
        None
    }

    fn lookup_and_cache_sender(&self, stream_id: u32) -> Option<AsyncSender<Result<Frame>>> {
        let tx = self.streams.get(&stream_id).map(|r| r.clone())?;
        if let Ok(mut guard) = self.last_sender.try_lock() {
            *guard = Some((stream_id, tx.clone()));
        }
        Some(tx)
    }

    /// Open a new outbound stream with default priority.
    pub async fn open_stream(&self, protocol: Protocol) -> Result<VirtualStream> {
        self.open_stream_with_priority(protocol, StreamPriority::default())
            .await
    }

    /// Open a new outbound stream with the given priority (for QoS scheduling).
    pub async fn open_stream_with_priority(
        &self,
        protocol: Protocol,
        priority: StreamPriority,
    ) -> Result<VirtualStream> {
        self.open_stream_with_headers(protocol, priority, vec![])
            .await
    }

    /// Open a new outbound stream that carries `headers` in its `OpenStream` frame.
    pub async fn open_stream_with_headers(
        &self,
        protocol: Protocol,
        priority: StreamPriority,
        headers: Vec<(String, String)>,
    ) -> Result<VirtualStream> {
        let stream_id = self.allocate_stream_id()?;

        let (tx, rx) = bounded_async(STREAM_CHANNEL_CAPACITY);
        self.streams.insert(stream_id, tx);
        // Checked after the insert: a close racing this either sees the entry or
        // has already set the flag.
        if self.closed.load(Ordering::SeqCst) {
            self.streams.remove(&stream_id);
            return Err(TunnelError::Protocol("tunnel session closed".into()));
        }

        self.stream_priorities.insert(stream_id, priority);
        // Control lane: drained before data, so the open always precedes this
        // stream's data on the wire and isn't stuck behind other streams' data.
        let opened = self
            .send_ctrl((
                priority,
                Frame::OpenStream(Box::new(OpenStreamFrame {
                    stream_id,
                    protocol,
                    headers,
                    body_hint: None,
                    priority,
                })),
            ))
            .await;
        if let Err(e) = opened {
            // The open may still have reached the wire: tell the peer to close it.
            self.reset_stream(stream_id);
            return Err(e);
        }

        let read_buffer = self.buffer_pool.try_acquire().unwrap_or_default();
        Ok(VirtualStream::new(
            stream_id,
            rx,
            self.frame_tx.clone(),
            priority,
            read_buffer,
            self.buffer_pool.clone(),
            protocol,
        )
        .with_wake(self.wake.clone()))
    }

    /// One round trip to the peer via a nonce heartbeat; a peer without the `probe` capability never echoes, so this times out.
    pub async fn ping(&self, wait: Duration) -> Result<Duration> {
        let nonce = self.next_ping.fetch_add(1, Ordering::Relaxed);
        let (waiter, echoed) = tokio::sync::oneshot::channel();
        self.pending_pings.insert(nonce, waiter);
        let started = tokio::time::Instant::now();
        if let Err(e) = self.send_frame(Frame::Heartbeat { timestamp: nonce }).await {
            self.pending_pings.remove(&nonce);
            return Err(e);
        }
        let outcome = tokio::time::timeout(wait, echoed).await;
        self.pending_pings.remove(&nonce);
        match outcome {
            Ok(Ok(())) => Ok(started.elapsed()),
            Ok(Err(_)) => Err(TunnelError::Protocol("tunnel session closed".into())),
            Err(_) => Err(TunnelError::Timeout("no heartbeat echo from peer".into())),
        }
    }
}

/// P3.2: Maximum payload size per Frame::Data.
/// Increased to 64KB to reduce framing overhead in throughput tests.
/// Chunking large writes ensures reliable decoding on the wire.
const MAX_DATA_FRAME_PAYLOAD: usize = 64 * 1024; // 64KB

/// Boxed future type for receiving frames
type RecvFuture = Pin<
    Box<dyn std::future::Future<Output = std::result::Result<Result<Frame>, ReceiveError>> + Send>,
>;

/// Boxed future for a data-lane send: its result and how long it waited.
///
/// No deadline: a full lane is backpressure. The future fails only when the
/// session closes the channel ([`Multiplexer::close_wire`], #136).
type SendFuture = Pin<Box<dyn std::future::Future<Output = (io::Result<()>, Duration)> + Send>>;

/// Build the send future stored in `pending_send` (`poll_write` can't `.await`).
fn data_send_future(
    tx: AsyncSender<PrioritizedFrame>,
    frame: PrioritizedFrame,
    wake: Option<Arc<WireWake>>,
) -> SendFuture {
    Box::pin(async move {
        let started = std::time::Instant::now();
        let result = send_data(&tx, frame, wake.as_deref()).await;
        (result, started.elapsed())
    })
}

/// A virtual stream that implements `AsyncRead` + `AsyncWrite`
///
/// Uses kanal channels for async communication.
/// The polling implementation uses boxed futures to bridge kanal's
/// async API with tokio's poll-based traits.
///
/// Read buffers are pooled and returned when the stream is dropped.
///
/// ## Performance Optimizations (P3)
/// - P3.1: Store `pending_send_len` instead of cloning the frame
/// - P3.3: Use `read_buffer_pos` cursor instead of drain() for O(1) reads
pub struct VirtualStream {
    stream_id: u32,
    rx: AsyncReceiver<Result<Frame>>,
    tx: AsyncSender<PrioritizedFrame>,
    priority: StreamPriority,
    read_buffer: Vec<u8>,
    read_buffer_bytes: Option<Bytes>,
    /// P3.3: Cursor position in read_buffer (avoids O(n) drain)
    read_buffer_pos: usize,
    /// Pool to return `read_buffer` to when dropped
    buffer_pool: Option<ReadBufferPool>,
    /// Pending receive future for `poll_read`
    pending_recv: Option<RecvFuture>,
    /// Pending send future for `poll_write`
    pending_send: Option<SendFuture>,
    /// P3.1: Store bytes written instead of cloning frame
    pending_send_len: usize,
    /// Protocol for this stream
    protocol: Protocol,
    /// The peer ended the stream normally; later reads stay EOF.
    peer_closed: bool,
    /// We sent our normal close; dropping needs no further signal.
    close_sent: bool,
    /// `pending_send` holds our close, not a data write.
    closing: bool,
    /// Last slow-write log line, to keep a saturated link from flooding logs.
    slow_write_logged: Option<std::time::Instant>,
    /// Wakes the batched sender after each queued frame.
    wake: Option<Arc<WireWake>>,
}

impl std::fmt::Debug for VirtualStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VirtualStream")
            .field("stream_id", &self.stream_id)
            .field("read_buffer_len", &self.read_buffer.len())
            .finish_non_exhaustive()
    }
}

impl VirtualStream {
    /// Create a new `VirtualStream` with a pooled read buffer.
    pub fn new(
        stream_id: u32,
        rx: AsyncReceiver<Result<Frame>>,
        tx: AsyncSender<PrioritizedFrame>,
        priority: StreamPriority,
        read_buffer: Vec<u8>,
        buffer_pool: ReadBufferPool,
        protocol: Protocol,
    ) -> Self {
        Self {
            stream_id,
            rx,
            tx,
            priority,
            read_buffer,
            read_buffer_bytes: None,
            read_buffer_pos: 0,
            buffer_pool: Some(buffer_pool),
            pending_recv: None,
            pending_send: None,
            pending_send_len: 0,
            protocol,
            peer_closed: false,
            close_sent: false,
            closing: false,
            slow_write_logged: None,
            wake: None,
        }
    }

    /// Wake the session's batched sender after each frame this stream queues.
    #[must_use]
    pub fn with_wake(mut self, wake: Option<Arc<WireWake>>) -> Self {
        self.wake = wake;
        self
    }

    fn note_write_wait(&mut self, waited: Duration) {
        if waited < SLOW_WRITE_LOG {
            return;
        }
        let now = std::time::Instant::now();
        if self
            .slow_write_logged
            .is_some_and(|at| now.duration_since(at) < SLOW_WRITE_LOG_EVERY)
        {
            return;
        }
        self.slow_write_logged = Some(now);
        warn!(
            stream_id = self.stream_id,
            waited_ms = waited.as_millis() as u64,
            "Tunnel write waited for the wire (link saturated?)"
        );
    }

    pub fn id(&self) -> u32 {
        self.stream_id
    }

    pub fn protocol(&self) -> Protocol {
        self.protocol
    }
}

impl Drop for VirtualStream {
    fn drop(&mut self) {
        // Return the read buffer to the pool if available
        if let Some(pool) = self.buffer_pool.take() {
            let buffer = std::mem::take(&mut self.read_buffer);
            pool.release(buffer);
        }
        // Dropped without our close: tell the peer, or it waits on this stream forever.
        // Always an error, even after the peer's close: that only ended *its* direction,
        // and ours may have been cut short.
        if !self.close_sent {
            let reason = ferrotunnel_protocol::frame::CloseReason::Error("stream dropped".into());
            let frame = (
                self.priority,
                Frame::CloseStream {
                    stream_id: self.stream_id,
                    reason,
                },
            );
            // Full channel: queue it behind the data instead of losing it. An error
            // means the session is gone, and its teardown already fails the peer.
            let mut item = Some(frame);
            match self.tx.try_send_option(&mut item) {
                Ok(true) => {
                    if let Some(wake) = &self.wake {
                        wake.wake();
                    }
                }
                Ok(false) => {
                    if let (Some(frame), Ok(handle)) = (item, tokio::runtime::Handle::try_current())
                    {
                        let (tx, wake) = (self.tx.clone(), self.wake.clone());
                        handle.spawn(async move {
                            let _ = send_data(&tx, frame, wake.as_deref()).await;
                            // Sender before wake (see reset_stream).
                            drop(tx);
                        });
                    }
                }
                Err(_) => {}
            }
        }
    }
}

impl AsyncRead for VirtualStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if let Some(buffered_bytes) = self.read_buffer_bytes.as_mut() {
            if !buffered_bytes.is_empty() {
                let len = std::cmp::min(buf.remaining(), buffered_bytes.len());
                let chunk = buffered_bytes.split_to(len);
                buf.put_slice(&chunk);
                if buffered_bytes.is_empty() {
                    self.read_buffer_bytes = None;
                }
                return Poll::Ready(Ok(()));
            }
            self.read_buffer_bytes = None;
        }

        // P3.3: First, return any buffered data using cursor (O(1) instead of O(n) drain)
        let buffered_remaining = self.read_buffer.len() - self.read_buffer_pos;
        if buffered_remaining > 0 {
            let len = std::cmp::min(buf.remaining(), buffered_remaining);
            let start = self.read_buffer_pos;
            buf.put_slice(&self.read_buffer[start..start + len]);
            self.read_buffer_pos += len;

            // If we've consumed all buffered data, reset the buffer
            if self.read_buffer_pos >= self.read_buffer.len() {
                self.read_buffer.clear();
                self.read_buffer_pos = 0;
            }
            return Poll::Ready(Ok(()));
        }

        // A normal close already ended the stream; never wait on the channel again.
        if self.peer_closed {
            return Poll::Ready(Ok(()));
        }

        // Check if we have a pending receive future
        if self.pending_recv.is_none() {
            let rx = self.rx.clone();
            self.pending_recv = Some(Box::pin(async move { rx.recv().await }));
        }

        // Poll the pending future (we set it in the block above)
        let fut = match self.pending_recv.as_mut() {
            Some(f) => f,
            None => return Poll::Pending,
        };
        match fut.as_mut().poll(cx) {
            Poll::Ready(result) => {
                self.pending_recv = None;
                match result {
                    Ok(Ok(Frame::Data { data: bytes, .. })) => {
                        let len = std::cmp::min(buf.remaining(), bytes.len());
                        buf.put_slice(&bytes[..len]);
                        if len < bytes.len() {
                            self.read_buffer_bytes = Some(bytes.slice(len..));
                        }
                        Poll::Ready(Ok(()))
                    }
                    Ok(Ok(Frame::CloseStream {
                        reason: ferrotunnel_protocol::frame::CloseReason::Normal,
                        ..
                    })) => {
                        self.peer_closed = true;
                        Poll::Ready(Ok(())) // EOF
                    }
                    // Any other close is abnormal: an error, never a clean end of data.
                    Ok(Ok(Frame::CloseStream { reason, .. })) => Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::ConnectionReset,
                        format!("stream closed: {reason:?}"),
                    ))),
                    Ok(Ok(_)) => Poll::Pending, // Ignore other frame types
                    Ok(Err(e)) => Poll::Ready(Err(io::Error::other(e.to_string()))),
                    // The channel went away without a normal close (session teardown,
                    // failed delivery): abnormal unless the peer already ended it.
                    Err(ReceiveError::SendClosed | ReceiveError::Closed) if self.peer_closed => {
                        Poll::Ready(Ok(()))
                    }
                    Err(ReceiveError::SendClosed | ReceiveError::Closed) => {
                        Poll::Ready(Err(io::Error::new(
                            io::ErrorKind::ConnectionReset,
                            "stream ended without close",
                        )))
                    }
                }
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl AsyncWrite for VirtualStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        // If we have a pending send, poll it first
        if let Some(fut) = self.pending_send.as_mut() {
            match fut.as_mut().poll(cx) {
                Poll::Ready((result, waited)) => {
                    // P3.1: Use stored length instead of cloning frame
                    let bytes_written = self.pending_send_len;
                    self.pending_send = None;
                    self.pending_send_len = 0;
                    self.note_write_wait(waited);
                    return Poll::Ready(result.map(|()| bytes_written));
                }
                Poll::Pending => return Poll::Pending,
            }
        }

        // Chunk large writes to stay within protocol limits
        let chunk_size = buf.len().min(MAX_DATA_FRAME_PAYLOAD);

        // Zero-copy: use Bytes::copy_from_slice for optimal performance
        // This is still a copy, but avoids BytesMut allocation overhead
        let data = Bytes::copy_from_slice(&buf[..chunk_size]);

        // P3.1: Build frame directly for sending (no clone needed)
        let frame = Frame::Data {
            stream_id: self.stream_id,
            data,
            end_of_stream: false,
        };
        let priority = self.priority;

        let tx = self.tx.clone();
        // P3.1: Store length instead of frame, move frame into future
        self.pending_send_len = chunk_size;
        self.pending_send = Some(data_send_future(tx, (priority, frame), self.wake.clone()));

        // Poll the new future (we set it in the block above)
        let fut = match self.pending_send.as_mut() {
            Some(f) => f,
            None => return Poll::Pending,
        };
        match fut.as_mut().poll(cx) {
            Poll::Ready((result, waited)) => {
                self.pending_send = None;
                self.pending_send_len = 0;
                self.note_write_wait(waited);
                Poll::Ready(result.map(|()| chunk_size))
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        // Kanal channels don't require explicit flushing
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.close_sent {
            return Poll::Ready(Ok(()));
        }
        // If we have a pending send, poll it first
        if let Some(fut) = self.pending_send.as_mut() {
            match fut.as_mut().poll(cx) {
                Poll::Ready((result, _waited)) => {
                    self.pending_send = None;
                    self.pending_send_len = 0;
                    // A close that had to wait is now sent: don't send another.
                    if self.closing {
                        self.close_sent = result.is_ok();
                        return Poll::Ready(result);
                    }
                }
                Poll::Pending => return Poll::Pending,
            }
        }

        // Send close frame
        let frame = Frame::CloseStream {
            stream_id: self.stream_id,
            reason: ferrotunnel_protocol::frame::CloseReason::Normal,
        };
        let priority = self.priority;

        let tx = self.tx.clone();
        self.pending_send = Some(data_send_future(tx, (priority, frame), self.wake.clone()));
        self.closing = true;

        let fut = match self.pending_send.as_mut() {
            Some(f) => f,
            None => return Poll::Pending,
        };
        match fut.as_mut().poll(cx) {
            Poll::Ready((result, _waited)) => {
                self.pending_send = None;
                self.close_sent = result.is_ok();
                Poll::Ready(result)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrotunnel_protocol::frame::CloseReason;
    use tokio::time::timeout;

    #[tokio::test]
    async fn test_stream_id_allocation() {
        let (tx, _rx) = bounded_async(100);

        // Client (Odd IDs)
        let (client_mux, _client_streams) = Multiplexer::new(tx.clone(), true);

        let s1 = client_mux.open_stream(Protocol::HTTP).await.unwrap();
        assert_eq!(s1.id(), 1);

        let s2 = client_mux.open_stream(Protocol::HTTP).await.unwrap();
        assert_eq!(s2.id(), 3);

        // Server (Even IDs)
        let (server_mux, _server_streams) = Multiplexer::new(tx, false);

        let s3 = server_mux.open_stream(Protocol::HTTP).await.unwrap();
        assert_eq!(s3.id(), 2);

        let s4 = server_mux.open_stream(Protocol::HTTP).await.unwrap();
        assert_eq!(s4.id(), 4);
    }

    /// Issue #136: a send must fail fast when the receiver is gone, instead of
    /// blocking the session loop forever during teardown.
    #[tokio::test]
    async fn send_frame_fails_fast_when_receiver_dropped() {
        let (tx, rx) = bounded_async::<PrioritizedFrame>(1);
        drop(rx);
        let (mux, _streams) = Multiplexer::new(tx, true);

        let result = mux.send_frame(Frame::Heartbeat { timestamp: 0 }).await;

        assert!(
            result.is_err(),
            "send to a closed frame_tx must return an error"
        );
    }

    /// A control send must time out (not hang) when the channel stays full
    /// because the batched sender stopped draining (e.g. network partition).
    ///
    /// `start_paused` lets tokio auto-advance virtual time to the send timeout,
    /// so the test asserts fail-fast behavior without waiting wall-clock.
    #[tokio::test(start_paused = true)]
    async fn send_frame_times_out_when_channel_full() {
        let (tx, _rx) = bounded_async::<PrioritizedFrame>(1);
        let (mux, _streams) = Multiplexer::new(tx, true);

        // Fill the single slot; `_rx` is kept alive but never drained.
        mux.send_frame(Frame::Heartbeat { timestamp: 0 })
            .await
            .expect("first send fills the only slot");

        let result = mux.send_frame(Frame::Heartbeat { timestamp: 1 }).await;

        assert!(
            result.is_err(),
            "send to a full frame_tx must time out rather than hang"
        );
    }

    /// A full data lane is backpressure: the write waits (well past the old 5 s
    /// deadline) and completes once the wire drains.
    #[tokio::test(start_paused = true)]
    async fn virtual_stream_write_waits_for_a_full_lane() {
        use tokio::io::AsyncWriteExt;

        let (tx, rx) = bounded_async::<PrioritizedFrame>(1);
        let (mux, _streams) = Multiplexer::new(tx, true);
        // `open_stream` consumes the only channel slot with its OpenStream frame.
        let mut stream = mux.open_stream(Protocol::HTTP).await.unwrap();

        let write = tokio::spawn(async move { stream.write(b"hello").await });
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert!(!write.is_finished(), "a full lane must not fail the write");

        assert!(matches!(rx.recv().await, Ok((_, Frame::OpenStream(_)))));
        assert_eq!(write.await.unwrap().unwrap(), 5);
        assert!(matches!(rx.recv().await, Ok((_, Frame::Data { .. }))));
    }

    /// Issue #136: closing the wire wakes a writer blocked on a full lane.
    #[tokio::test]
    async fn close_wire_fails_a_blocked_write() {
        use tokio::io::AsyncWriteExt;

        let (tx, _rx) = bounded_async::<PrioritizedFrame>(1);
        let (mux, _streams) = Multiplexer::new(tx, true);
        let mut stream = mux.open_stream(Protocol::HTTP).await.unwrap();

        let write = tokio::spawn(async move { stream.write(b"hello").await });
        tokio::task::yield_now().await;
        mux.close_wire();
        let result = timeout(Duration::from_secs(5), write)
            .await
            .unwrap()
            .unwrap();
        assert!(result.is_err(), "a closed wire must fail the blocked write");
    }

    /// A reader that stops for good loses only its own stream after
    /// STUCK_DELIVERY; the read loop goes on delivering to other streams.
    #[tokio::test(start_paused = true)]
    async fn stuck_reader_resets_only_its_stream() {
        use tokio::io::AsyncReadExt;

        let (frame_tx, wire) = bounded_async::<PrioritizedFrame>(64);
        let (mux, new_streams) = Multiplexer::new(frame_tx, false);
        let open = |stream_id| {
            Frame::OpenStream(Box::new(OpenStreamFrame {
                stream_id,
                protocol: Protocol::GRPC,
                headers: vec![],
                body_hint: None,
                priority: StreamPriority::default(),
            }))
        };
        let data = |stream_id| Frame::Data {
            stream_id,
            data: Bytes::from_static(b"x"),
            end_of_stream: false,
        };
        mux.process_frame(open(2)).await.unwrap();
        let _stuck = new_streams.recv().await.unwrap();
        mux.process_frame(open(4)).await.unwrap();
        let mut live = new_streams.recv().await.unwrap();

        for _ in 0..STREAM_CHANNEL_CAPACITY {
            mux.process_frame(data(2)).await.unwrap();
        }
        // Stream 2's buffer is full and nobody reads it: this waits, then resets it.
        let started = tokio::time::Instant::now();
        mux.process_frame(data(2)).await.unwrap();
        assert!(started.elapsed() >= STUCK_DELIVERY);
        tokio::task::yield_now().await;
        assert!(matches!(
            wire.try_recv(),
            Ok(Some((
                _,
                Frame::CloseStream {
                    stream_id: 2,
                    reason: CloseReason::Error(_)
                }
            )))
        ));
        // Later frames for the reset stream are dropped at once; stream 4 still works.
        let started = tokio::time::Instant::now();
        mux.process_frame(data(2)).await.unwrap();
        mux.process_frame(data(4)).await.unwrap();
        assert!(started.elapsed() < Duration::from_secs(1));
        let mut buf = [0u8; 1];
        live.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"x");

        // A close into a full buffer is bounded the same way.
        mux.process_frame(open(6)).await.unwrap();
        let _stuck_too = new_streams.recv().await.unwrap();
        for _ in 0..STREAM_CHANNEL_CAPACITY {
            mux.process_frame(data(6)).await.unwrap();
        }
        let close = Frame::CloseStream {
            stream_id: 6,
            reason: CloseReason::Normal,
        };
        timeout(STUCK_DELIVERY * 2, mux.process_frame(close))
            .await
            .expect("close delivery must not block the read loop for good")
            .unwrap();
    }

    /// Blocked writers get the lane in arrival order, so no stream starves.
    #[tokio::test]
    async fn blocked_writers_are_served_in_arrival_order() {
        use tokio::io::AsyncWriteExt;

        let (tx, rx) = bounded_async::<PrioritizedFrame>(1);
        let (mux, _streams) = Multiplexer::new(tx, true);
        let mut streams = Vec::new();
        for _ in 0..4 {
            streams.push(mux.open_stream(Protocol::HTTP).await.unwrap());
            rx.recv().await.unwrap(); // the OpenStream
        }
        // Fill the lane, then queue one write per stream, in order.
        mux.send_frame(Frame::Data {
            stream_id: 0,
            data: Bytes::new(),
            end_of_stream: false,
        })
        .await
        .unwrap();
        let mut writes = Vec::new();
        for mut s in streams {
            writes.push(tokio::spawn(async move {
                s.write_all(b"x").await.unwrap();
                s
            }));
            for _ in 0..5 {
                tokio::task::yield_now().await;
            }
        }
        rx.recv().await.unwrap(); // the filler
        let mut order = Vec::new();
        for _ in 0..4 {
            if let Ok((_, Frame::Data { stream_id, .. })) = rx.recv().await {
                order.push(stream_id);
            }
        }
        assert_eq!(order, vec![1, 3, 5, 7]);
        for w in writes {
            let _ = w.await;
        }
    }

    /// Issue #129: a slow virtual-stream handler must not block a fast one.
    ///
    /// Two streams are opened through the real control path (stream A first,
    /// then B). The TCP dispatch loop spawns each handler, so the fast stream
    /// B completes before the slow stream A even though A was opened first.
    /// Under the old serial `stream_handler(s).await` loop, B would be stuck
    /// behind A's sleep and this assertion would fail (or time out).
    ///
    /// `start_paused` lets tokio auto-advance virtual time past A's sleep
    /// without waiting wall-clock.
    #[tokio::test(start_paused = true)]
    async fn slow_stream_does_not_block_concurrent_stream() {
        use crate::tunnel::client::spawn_stream_dispatch_loop;

        const STREAM_A: u32 = 2;
        const STREAM_B: u32 = 4;
        const SLOW_DELAY: Duration = Duration::from_secs(10);

        let (frame_tx, _frame_rx) = bounded_async::<PrioritizedFrame>(64);
        let (mux, new_stream_rx) = Multiplexer::new(frame_tx, false);

        let (order_tx, mut order_rx) = tokio::sync::mpsc::unbounded_channel::<u32>();

        // Fire-and-forget dispatch: A sleeps before recording, B records now.
        spawn_stream_dispatch_loop(new_stream_rx, move |stream: VirtualStream| {
            let order_tx = order_tx.clone();
            let id = stream.id();
            async move {
                if id == STREAM_A {
                    tokio::time::sleep(SLOW_DELAY).await;
                }
                let _ = order_tx.send(id);
            }
        });

        // Push the slow stream first, then the fast stream, via process_frame.
        for stream_id in [STREAM_A, STREAM_B] {
            mux.process_frame(Frame::OpenStream(Box::new(OpenStreamFrame {
                stream_id,
                protocol: Protocol::TCP,
                headers: vec![],
                body_hint: None,
                priority: StreamPriority::default(),
            })))
            .await
            .expect("process_frame queues the new stream");
        }

        // B must complete before A despite being opened second. The bounded
        // timeout fails fast if the dispatch loop serializes handlers.
        let first = timeout(Duration::from_secs(30), order_rx.recv())
            .await
            .expect("first completion within timeout")
            .expect("order channel stays open");
        let second = timeout(Duration::from_secs(30), order_rx.recv())
            .await
            .expect("second completion within timeout")
            .expect("order channel stays open");

        assert_eq!(first, STREAM_B, "fast stream B must complete first");
        assert_eq!(second, STREAM_A, "slow stream A must complete last");
    }

    /// A server-side stream plus the receiver of every frame it sends.
    async fn stream_with_wire() -> (Multiplexer, VirtualStream, AsyncReceiver<PrioritizedFrame>) {
        let (frame_tx, frame_rx) = bounded_async::<PrioritizedFrame>(64);
        let (mux, new_stream_rx) = Multiplexer::new(frame_tx, false);
        mux.process_frame(Frame::OpenStream(Box::new(OpenStreamFrame {
            stream_id: 2,
            protocol: Protocol::GRPC,
            headers: vec![],
            body_hint: None,
            priority: StreamPriority::default(),
        })))
        .await
        .unwrap();
        let stream = new_stream_rx.recv().await.unwrap();
        (mux, stream, frame_rx)
    }

    fn sent_closes(wire: &AsyncReceiver<PrioritizedFrame>) -> Vec<CloseReason> {
        let mut out = vec![];
        while let Ok(Some((_, frame))) = wire.try_recv() {
            if let Frame::CloseStream { reason, .. } = frame {
                out.push(reason);
            }
        }
        out
    }

    #[tokio::test]
    async fn shutdown_that_waits_sends_exactly_one_close() {
        use tokio::io::AsyncWriteExt;
        let (mux, mut stream, wire) = stream_with_wire().await;
        // Fill the wire so the close has to wait.
        let mut fillers = 0;
        while let Ok(true) = mux
            .frame_tx
            .try_send((StreamPriority::default(), Frame::Heartbeat { timestamp: 0 }))
        {
            fillers += 1;
        }
        let mut shutdown = Box::pin(stream.shutdown());
        assert!(futures::poll!(&mut shutdown).is_pending());
        // Drain only the fillers: the waiting close is handed into the queue in order.
        for _ in 0..fillers {
            assert!(matches!(
                wire.try_recv(),
                Ok(Some((_, Frame::Heartbeat { .. })))
            ));
        }
        shutdown.await.unwrap();
        drop(stream);
        assert!(matches!(sent_closes(&wire)[..], [CloseReason::Normal]));
    }

    #[tokio::test]
    async fn dropped_stream_tells_the_peer_with_an_error() {
        let (_mux, stream, wire) = stream_with_wire().await;
        drop(stream);
        assert!(matches!(sent_closes(&wire)[..], [CloseReason::Error(_)]));
    }

    #[tokio::test]
    async fn normal_shutdown_sends_one_normal_close_and_no_error() {
        use tokio::io::AsyncWriteExt;
        let (_mux, mut stream, wire) = stream_with_wire().await;
        stream.shutdown().await.unwrap();
        drop(stream);
        assert!(matches!(sent_closes(&wire)[..], [CloseReason::Normal]));
    }

    #[tokio::test]
    async fn drop_after_peer_closed_without_our_close_is_an_error() {
        use tokio::io::AsyncReadExt;
        let (mux, mut stream, wire) = stream_with_wire().await;
        mux.process_frame(Frame::CloseStream {
            stream_id: 2,
            reason: CloseReason::Normal,
        })
        .await
        .unwrap();
        let mut buf = [0u8; 8];
        assert_eq!(
            stream.read(&mut buf).await.unwrap(),
            0,
            "normal close is EOF"
        );
        assert_eq!(stream.read(&mut buf).await.unwrap(), 0, "and stays EOF");
        // The peer only finished its direction; ours never closed, so it may be cut short.
        drop(stream);
        assert!(matches!(sent_closes(&wire)[..], [CloseReason::Error(_)]));
    }

    #[tokio::test]
    async fn error_close_from_peer_is_a_read_error() {
        use tokio::io::AsyncReadExt;
        let (mux, mut stream, _wire) = stream_with_wire().await;
        mux.process_frame(Frame::Data {
            stream_id: 2,
            data: Bytes::from_static(b"partial"),
            end_of_stream: false,
        })
        .await
        .unwrap();
        mux.process_frame(Frame::CloseStream {
            stream_id: 2,
            reason: CloseReason::Error("stream dropped".into()),
        })
        .await
        .unwrap();
        let mut got = vec![];
        let err = stream.read_to_end(&mut got).await.unwrap_err();
        assert_eq!(got, b"partial", "data before the close is delivered intact");
        assert_eq!(err.kind(), io::ErrorKind::ConnectionReset);
    }

    #[tokio::test]
    async fn channel_lost_without_close_is_a_read_error() {
        use tokio::io::AsyncReadExt;
        let (mux, mut stream, _wire) = stream_with_wire().await;
        mux.streams.clear(); // the sender goes away with no CloseStream
        let mut buf = [0u8; 8];
        assert!(stream.read(&mut buf).await.is_err());
    }

    #[tokio::test]
    async fn close_all_streams_fails_pending_and_new_streams() {
        use tokio::io::AsyncReadExt;

        let (frame_tx, _frame_rx) = bounded_async::<PrioritizedFrame>(64);
        let (mux, new_stream_rx) = Multiplexer::new(frame_tx, false);
        // An ingress handler's clone: keeps the streams map alive after the session ends.
        let held = mux.clone();
        mux.process_frame(Frame::OpenStream(Box::new(OpenStreamFrame {
            stream_id: 2,
            protocol: Protocol::GRPC,
            headers: vec![],
            body_hint: None,
            priority: StreamPriority::default(),
        })))
        .await
        .expect("process_frame queues the new stream");
        let mut stream = new_stream_rx.recv().await.expect("stream queued");

        mux.close_all_streams();

        let mut buf = [0u8; 16];
        let read = timeout(Duration::from_secs(5), stream.read(&mut buf))
            .await
            .expect("read must not wait on a dead session");
        assert!(read.is_err(), "a cut stream must error, not look complete");

        assert!(held.open_stream(Protocol::GRPC).await.is_err());
    }

    #[tokio::test]
    async fn client_echoes_server_heartbeat_nonce() {
        let (tx, rx) = bounded_async::<PrioritizedFrame>(8);
        let (client, _streams) = Multiplexer::new(tx, true);

        client
            .process_frame(Frame::Heartbeat { timestamp: 42 })
            .await
            .unwrap();

        let (_, frame) = rx.recv().await.unwrap();
        assert_eq!(frame, Frame::HeartbeatAck { timestamp: 42 });
    }

    #[tokio::test]
    async fn server_does_not_echo_heartbeats() {
        let (tx, rx) = bounded_async::<PrioritizedFrame>(8);
        let (server, _streams) = Multiplexer::new(tx, false);

        server
            .process_frame(Frame::Heartbeat { timestamp: 42 })
            .await
            .unwrap();

        assert!(rx.try_recv().unwrap().is_none());
    }

    #[tokio::test]
    async fn ping_completes_on_matching_ack_and_times_out_without_one() {
        let (tx, rx) = bounded_async::<PrioritizedFrame>(8);
        let (server, _streams) = Multiplexer::new(tx, false);

        let echo = server.clone();
        let responder = tokio::spawn(async move {
            let (_, frame) = rx.recv().await.unwrap();
            let Frame::Heartbeat { timestamp } = frame else {
                panic!("expected a heartbeat, got {frame:?}")
            };
            echo.process_frame(Frame::HeartbeatAck { timestamp })
                .await
                .unwrap();
            rx
        });
        assert!(server.ping(Duration::from_secs(5)).await.is_ok());

        let _rx = responder.await.unwrap();
        assert!(server.ping(Duration::from_millis(50)).await.is_err());
    }
}
