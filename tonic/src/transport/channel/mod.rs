/*
 *
 * Copyright 2025 gRPC authors.
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to
 * deal in the Software without restriction, including without limitation the
 * rights to use, copy, modify, merge, publish, distribute, sublicense, and/or
 * sell copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
 * FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS
 * IN THE SOFTWARE.
 *
 */

//! Client implementation and builder.

mod endpoint;
pub(crate) mod service;
#[cfg(feature = "_tls-any")]
mod tls;
mod uds_connector;

pub use self::service::Change;
pub use endpoint::Endpoint;
#[cfg(feature = "_tls-any")]
pub use tls::ClientTlsConfig;

use self::service::{Connection, DynamicServiceStream, Executor, SharedExec};
use crate::body::Body;
use bytes::Bytes;
use http::{
    Request, Response,
    uri::{InvalidUri, Uri},
};
use pin_project::pin_project;
use std::{
    fmt,
    future::Future,
    hash::Hash,
    pin::Pin,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, Waker},
};
use tokio::sync::mpsc::{Sender, channel};

use hyper::rt;
use tower::balance::p2c::Balance;
use tower::{
    Service,
    buffer::{Buffer, future::ResponseFuture as BufferResponseFuture},
    discover::Discover,
    util::BoxService,
};

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
type BufferService = Buffer<
    (Request<Body>, HandoffFlag),
    BoxFuture<'static, Result<Response<Body>, crate::BoxError>>,
>;

const DEFAULT_BUFFER_SIZE: usize = 1024;

/// Private flag passed alongside each buffered request to mark when
/// `tower::buffer::Worker` hands the request off to the inner service's
/// `Service::call`.
#[derive(Clone)]
struct HandoffFlag(Arc<AtomicBool>);

impl HandoffFlag {
    fn new() -> Self {
        Self(Arc::new(AtomicBool::new(false)))
    }

    fn mark(&self) {
        self.0.store(true, Ordering::Release);
    }

    fn is_handed_off(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

/// Thin service wrapper inside `tower::buffer::Buffer` that marks handoff
/// immediately before forwarding `req` to `inner.call(req)`.
struct HandoffTracker<S> {
    inner: S,
}

impl<S> HandoffTracker<S> {
    fn new(inner: S) -> Self {
        Self { inner }
    }
}

impl<S> Service<(Request<Body>, HandoffFlag)> for HandoffTracker<S>
where
    S: Service<Request<Body>>,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = S::Future;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, (req, handoff): (Request<Body>, HandoffFlag)) -> Self::Future {
        handoff.mark();
        self.inner.call(req)
    }
}

struct WaiterSlab {
    slots: Vec<Option<Waker>>,
    free: Vec<usize>,
}

/// Shared worker-stopped signal with a lock-free atomic fast path and a
/// zero-allocation reusable waker slab for waking parked pre-handoff futures.
struct WorkerSignal {
    stopped: AtomicBool,
    // `None` once the worker has stopped and all registered waiters were drained.
    waiters: Mutex<Option<WaiterSlab>>,
}

impl WorkerSignal {
    fn new() -> Self {
        Self {
            stopped: AtomicBool::new(false),
            waiters: Mutex::new(Some(WaiterSlab {
                slots: Vec::new(),
                free: Vec::new(),
            })),
        }
    }

    fn mark_stopped(&self) {
        self.stopped.store(true, Ordering::Release);
        let drained = self
            .waiters
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(slab) = drained {
            for waker in slab.slots.into_iter().flatten() {
                waker.wake();
            }
        }
    }

    fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }

    /// Registers or updates `waker` in the waiter slab.
    ///
    /// Returns `true` if the worker has already stopped (no waiter registered),
    /// or `false` if registered (`*slot` holds the active slab index).
    fn register(&self, slot: &mut Option<usize>, waker: &Waker) -> bool {
        let mut old_waker = None;
        let new_waker = if slot.is_none() {
            Some(waker.clone())
        } else {
            None
        };
        let stopped = {
            let mut guard = self.waiters.lock().unwrap_or_else(|e| e.into_inner());
            let Some(slab) = guard.as_mut() else {
                *slot = None;
                drop(guard);
                drop(new_waker);
                return true;
            };
            match *slot {
                Some(idx) => match &mut slab.slots[idx] {
                    Some(existing) if existing.will_wake(waker) => {}
                    existing => {
                        old_waker = existing.replace(waker.clone());
                    }
                },
                None => {
                    let w = new_waker.expect("cloned for unregistered slot");
                    let idx = if let Some(idx) = slab.free.pop() {
                        slab.slots[idx] = Some(w);
                        idx
                    } else {
                        let idx = slab.slots.len();
                        slab.slots.push(Some(w));
                        idx
                    };
                    *slot = Some(idx);
                }
            }
            false
        };
        drop(old_waker);
        stopped
    }

    fn unregister(&self, slot: usize) {
        if self.is_stopped() {
            return;
        }
        let old_waker = {
            let mut guard = self.waiters.lock().unwrap_or_else(|e| e.into_inner());
            guard.as_mut().and_then(|slab| {
                let waker = slab.slots[slot].take()?;
                slab.free.push(slot);
                Some(waker)
            })
        };
        drop(old_waker);
    }
}

struct WorkerStopGuard {
    signal: Arc<WorkerSignal>,
}

impl Drop for WorkerStopGuard {
    fn drop(&mut self) {
        self.signal.mark_stopped();
    }
}

/// Shared per-channel monitor holding the worker signal and an idle `Buffer`
/// probe handle used only on the closed/error path.
///
/// Kept separate from `WorkerSignal` so `MonitoredWorker` never holds an
/// `mpsc::Sender` reference cycle, and held only as a `Weak` inside in-flight
/// `ResponseFuture`s so dropping all `Channel` handles still closes `Buffer`.
struct ChannelMonitor {
    signal: Arc<WorkerSignal>,
    probe: BufferService,
}

impl ChannelMonitor {
    fn new(signal: Arc<WorkerSignal>, probe: BufferService) -> Arc<Self> {
        Arc::new(Self { signal, probe })
    }

    fn is_stopped(&self) -> bool {
        self.signal.is_stopped()
    }

    fn poll_closed_error(&self, cx: &mut Context<'_>) -> Poll<super::Error> {
        let mut probe = self.probe.clone();
        match Service::poll_ready(&mut probe, cx) {
            Poll::Ready(Err(err)) => Poll::Ready(super::Error::from_channel_error(err)),
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok(())) => {
                // Unreachable once `MonitoredWorker` has dropped/closed `mpsc::Receiver`
                // before marking `WorkerSignal` stopped; fail closed defensively.
                debug_assert!(
                    false,
                    "buffer probe returned Ready(Ok) after worker stopped"
                );
                Poll::Ready(super::Error::new_channel_closed())
            }
        }
    }
}

/// Wraps a `tower::buffer::Worker` future so callers can observe when the
/// background worker stops (either by completing or being dropped by a shutting
/// down runtime/executor).
#[pin_project]
struct MonitoredWorker<F> {
    #[pin]
    worker: F,
    // Declared after `worker` so `worker` (and its `mpsc::Receiver` / queued
    // messages) are dropped before `stop_guard` marks the signal stopped.
    stop_guard: Option<WorkerStopGuard>,
}

impl<F> MonitoredWorker<F> {
    fn new(worker: F) -> (Self, Arc<WorkerSignal>) {
        let signal = Arc::new(WorkerSignal::new());
        let stop_guard = Some(WorkerStopGuard {
            signal: Arc::clone(&signal),
        });
        (Self { worker, stop_guard }, signal)
    }
}

impl<F: Future<Output = ()>> Future for MonitoredWorker<F> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        match this.worker.poll(cx) {
            Poll::Ready(()) => {
                this.stop_guard.take();
                Poll::Ready(())
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

/// A default batteries included `transport` channel.
///
/// This provides a fully featured http2 gRPC client based on `hyper`
/// and `tower` services.
///
/// # Multiplexing requests
///
/// Sending a request on a channel requires a `&mut self` and thus can only send
/// one request in flight. This is intentional and is required to follow the `Service`
/// contract from the `tower` library which this channel implementation is built on
/// top of.
///
/// `tower` itself has a concept of `poll_ready` which is the main mechanism to apply
/// back pressure. `poll_ready` takes a `&mut self` and when it returns `Poll::Ready`
/// we know the `Service` is able to accept only one request before we must `poll_ready`
/// again. Due to this fact any `async fn` that wants to poll for readiness and submit
/// the request must have a `&mut self` reference.
///
/// To work around this and to ease the use of the channel, `Channel` provides a
/// `Clone` implementation that is _cheap_. This is because at the very top level
/// the channel is backed by a `tower_buffer::Buffer` which runs the connection
/// in a background task and provides a `mpsc` channel interface. Due to this
/// cloning the `Channel` type is cheap and encouraged.
#[derive(Clone)]
pub struct Channel {
    // Declared before `monitor` so every `Channel`'s `svc` drops before
    // `Arc<ChannelMonitor>`'s strong count can reach 0 (dropping `probe`).
    svc: BufferService,
    monitor: Arc<ChannelMonitor>,
}

/// A future that resolves to an HTTP response.
///
/// This is returned by the `Service::call` on [`Channel`].
pub struct ResponseFuture {
    state: ResponseFutureState,
}

enum ResponseFutureState {
    Failed,
    Stopped(Arc<ChannelMonitor>),
    Pending {
        inner: BufferResponseFuture<BoxFuture<'static, Result<Response<Body>, crate::BoxError>>>,
        handoff: HandoffFlag,
        signal: Option<Arc<WorkerSignal>>,
        monitor: Option<Weak<ChannelMonitor>>,
        waiter_slot: Option<usize>,
    },
}

impl Drop for ResponseFuture {
    fn drop(&mut self) {
        if let ResponseFutureState::Pending {
            signal: Some(signal),
            waiter_slot: Some(slot),
            ..
        } = &mut self.state
        {
            signal.unregister(*slot);
        }
    }
}

impl Channel {
    /// Create an [`Endpoint`] builder that can create [`Channel`]s.
    pub fn builder(uri: Uri) -> Endpoint {
        Endpoint::from(uri)
    }

    /// Create an [`Endpoint`] from a static string.
    ///
    /// ```
    /// # use tonic::transport::Channel;
    /// Channel::from_static("https://example.com");
    /// ```
    pub fn from_static(s: &'static str) -> Endpoint {
        let uri = Uri::from_static(s);
        Self::builder(uri)
    }

    /// Create an [`Endpoint`] from shared bytes.
    ///
    /// ```
    /// # use tonic::transport::Channel;
    /// Channel::from_shared("https://example.com");
    /// ```
    pub fn from_shared(s: impl Into<Bytes>) -> Result<Endpoint, InvalidUri> {
        let uri = Uri::from_maybe_shared(s.into())?;
        Ok(Self::builder(uri))
    }

    /// Balance a list of [`Endpoint`]'s.
    ///
    /// This creates a [`Channel`] that will load balance across all the
    /// provided endpoints.
    pub fn balance_list(list: impl Iterator<Item = Endpoint>) -> Self {
        let (channel, tx) = Self::balance_channel(DEFAULT_BUFFER_SIZE);
        list.for_each(|endpoint| {
            tx.try_send(Change::Insert(endpoint.uri.clone(), endpoint))
                .unwrap();
        });

        channel
    }

    /// Balance a list of [`Endpoint`]'s.
    ///
    /// This creates a [`Channel`] that will listen to a stream of change events and will add or remove provided endpoints.
    pub fn balance_channel<K>(capacity: usize) -> (Self, Sender<Change<K, Endpoint>>)
    where
        K: Hash + Eq + Send + Clone + 'static,
    {
        Self::balance_channel_with_executor(capacity, SharedExec::tokio())
    }

    /// Balance a list of [`Endpoint`]'s.
    ///
    /// This creates a [`Channel`] that will listen to a stream of change events and will add or remove provided endpoints.
    ///
    /// The [`Channel`] will use the given executor to spawn async tasks.
    pub fn balance_channel_with_executor<K, E>(
        capacity: usize,
        executor: E,
    ) -> (Self, Sender<Change<K, Endpoint>>)
    where
        K: Hash + Eq + Send + Clone + 'static,
        E: Executor<Pin<Box<dyn Future<Output = ()> + Send>>> + Send + Sync + 'static,
    {
        let (tx, rx) = channel(capacity);
        let list = DynamicServiceStream::new(rx);
        (Self::balance(list, DEFAULT_BUFFER_SIZE, executor), tx)
    }

    /// Create a new [`Channel`] using a custom connector to the provided [Endpoint].
    ///
    /// This is a lower level API, prefer to use [`Endpoint::connect_lazy`] if you are not using a custom connector.
    pub fn new<C>(connector: C, endpoint: Endpoint) -> Self
    where
        C: Service<Uri> + Send + 'static,
        C::Error: Into<crate::BoxError> + Send,
        C::Future: Send,
        C::Response: rt::Read + rt::Write + Unpin + Send + 'static,
    {
        let buffer_size = endpoint.buffer_size.unwrap_or(DEFAULT_BUFFER_SIZE);
        let executor = endpoint.executor.clone();

        let svc = HandoffTracker::new(Connection::lazy(connector, endpoint));
        let (svc, worker) = Buffer::pair(svc, buffer_size);
        let (worker, signal) = MonitoredWorker::new(worker);
        let monitor = ChannelMonitor::new(signal, svc.clone());

        executor.execute(worker);

        Channel { svc, monitor }
    }

    /// Connect to the provided [`Endpoint`] using the provided connector, and return a new [`Channel`].
    ///
    /// This is a lower level API, prefer to use [`Endpoint::connect`] if you are not using a custom connector.
    pub async fn connect<C>(connector: C, endpoint: Endpoint) -> Result<Self, super::Error>
    where
        C: Service<Uri> + Send + 'static,
        C::Error: Into<crate::BoxError> + Send,
        C::Future: Unpin + Send,
        C::Response: rt::Read + rt::Write + Unpin + Send + 'static,
    {
        let buffer_size = endpoint.buffer_size.unwrap_or(DEFAULT_BUFFER_SIZE);
        let executor = endpoint.executor.clone();

        let svc = Connection::connect(connector, endpoint)
            .await
            .map_err(super::Error::from_source)?;
        let svc = HandoffTracker::new(svc);
        let (svc, worker) = Buffer::pair(svc, buffer_size);
        let (worker, signal) = MonitoredWorker::new(worker);
        let monitor = ChannelMonitor::new(signal, svc.clone());
        executor.execute(worker);

        Ok(Channel { svc, monitor })
    }

    pub(crate) fn balance<D, E>(discover: D, buffer_size: usize, executor: E) -> Self
    where
        D: Discover<Service = Connection> + Unpin + Send + 'static,
        D::Error: Into<crate::BoxError>,
        D::Key: Hash + Send + Clone,
        E: Executor<BoxFuture<'static, ()>> + Send + Sync + 'static,
    {
        let svc = Balance::new(discover);

        let svc = HandoffTracker::new(BoxService::new(svc));
        let (svc, worker) = Buffer::pair(svc, buffer_size);
        let (worker, signal) = MonitoredWorker::new(worker);
        let monitor = ChannelMonitor::new(signal, svc.clone());
        executor.execute(Box::pin(worker));

        Channel { svc, monitor }
    }
}

impl Service<http::Request<Body>> for Channel {
    type Response = http::Response<Body>;
    type Error = super::Error;
    type Future = ResponseFuture;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        match Service::poll_ready(&mut self.svc, cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(err)) => Poll::Ready(Err(super::Error::from_channel_error(err))),
            Poll::Ready(Ok(())) => {
                if self.monitor.is_stopped() {
                    self.monitor.poll_closed_error(cx).map(Err)
                } else {
                    Poll::Ready(Ok(()))
                }
            }
        }
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        if self.monitor.is_stopped() {
            return ResponseFuture {
                state: ResponseFutureState::Stopped(Arc::clone(&self.monitor)),
            };
        }

        let handoff = HandoffFlag::new();
        let inner = Service::call(&mut self.svc, (request, handoff.clone()));

        ResponseFuture {
            state: ResponseFutureState::Pending {
                inner,
                handoff,
                signal: Some(Arc::clone(&self.monitor.signal)),
                monitor: Some(Arc::downgrade(&self.monitor)),
                waiter_slot: None,
            },
        }
    }
}

impl Future for ResponseFuture {
    type Output = Result<Response<Body>, super::Error>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let terminal_err = match &mut self.state {
            ResponseFutureState::Failed => {
                panic!("polled after error");
            }
            ResponseFutureState::Stopped(monitor) => match monitor.poll_closed_error(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(err) => err,
            },
            ResponseFutureState::Pending {
                inner,
                handoff,
                signal,
                monitor,
                waiter_slot,
            } => {
                let mut poll_inner = |cx: &mut Context<'_>| {
                    Pin::new(&mut *inner).poll(cx).map_err(|err| {
                        if handoff.is_handed_off() {
                            super::Error::from_source(err)
                        } else {
                            super::Error::from_channel_error(err)
                        }
                    })
                };
                let clear_tracking =
                    |signal: &mut Option<Arc<WorkerSignal>>,
                     monitor: &mut Option<Weak<ChannelMonitor>>,
                     waiter_slot: &mut Option<usize>| {
                        if let (Some(sig), Some(slot)) = (signal.as_ref(), waiter_slot.take()) {
                            sig.unregister(slot);
                        }
                        *signal = None;
                        *monitor = None;
                    };

                if let Poll::Ready(res) = poll_inner(cx) {
                    clear_tracking(signal, monitor, waiter_slot);
                    return Poll::Ready(res);
                }

                if handoff.is_handed_off() {
                    clear_tracking(signal, monitor, waiter_slot);
                    return Poll::Pending;
                }

                let Some(active_signal) = signal.as_ref() else {
                    return Poll::Pending;
                };

                let stopped = if active_signal.is_stopped() {
                    *waiter_slot = None;
                    true
                } else {
                    active_signal.register(waiter_slot, cx.waker())
                };

                if !stopped {
                    return Poll::Pending;
                }

                // Re-poll `inner` and re-check `handoff` once the worker is observed
                // stopped to avoid racing with a handoff or worker error that
                // completed immediately before shutdown.
                if let Poll::Ready(res) = poll_inner(cx) {
                    clear_tracking(signal, monitor, waiter_slot);
                    return Poll::Ready(res);
                }

                if handoff.is_handed_off() {
                    clear_tracking(signal, monitor, waiter_slot);
                    return Poll::Pending;
                }

                if let Some(active_monitor) = monitor.as_ref().and_then(Weak::upgrade) {
                    match active_monitor.poll_closed_error(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(err) => err,
                    }
                } else {
                    // All `Channel` clones have dropped (possibly concurrently on
                    // another thread before `ChannelMonitor::drop` -> `probe` drop ->
                    // `mpsc::Chan::drop` releases queued `msg.tx`). Clear tracking and
                    // re-poll `inner` once so `cx.waker()` remains registered on
                    // `oneshot::Receiver` if `Chan::drop` is still in flight.
                    clear_tracking(signal, monitor, waiter_slot);
                    if let Poll::Ready(res) = poll_inner(cx) {
                        return Poll::Ready(res);
                    }
                    return Poll::Pending;
                }
            }
        };

        self.state = ResponseFutureState::Failed;
        Poll::Ready(Err(terminal_err))
    }
}

impl fmt::Debug for Channel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Channel").finish()
    }
}

impl fmt::Debug for ResponseFuture {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResponseFuture").finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::error::Error as StdError;
    use std::future;
    use std::io;
    use std::sync::Mutex;
    use std::time::Duration;
    use tokio::sync::oneshot;
    use tower::ServiceExt as _;

    static_assertions::assert_impl_all!(Channel: Clone, Send, Sync, Unpin);
    static_assertions::assert_impl_all!(ResponseFuture: Send, Unpin);
    static_assertions::assert_impl_all!(super::super::Error: Send, Sync, StdError);

    fn assert_status_preserves_channel_closed(err: super::super::Error, expected: bool) {
        assert_eq!(
            err.is_channel_closed(),
            expected,
            "unexpected is_channel_closed() for {err:?}"
        );
        if expected {
            assert!(
                err.source()
                    .is_some_and(|s| s.is::<tower::buffer::error::Closed>()),
                "expected tower::buffer::error::Closed source, got {:?}",
                err.source()
            );
        }

        let status = crate::Status::from_error(Box::new(err));
        let transport_err = status
            .source()
            .expect("Status::from_error must preserve transport::Error source")
            .downcast_ref::<super::super::Error>()
            .expect("Status source must downcast to tonic::transport::Error");
        assert_eq!(
            transport_err.is_channel_closed(),
            expected,
            "Status-wrapped transport::Error mismatch for {status:?}"
        );
    }

    async fn poll_once<F: Future + Unpin>(fut: &mut F) -> Poll<F::Output> {
        future::poll_fn(|cx| Poll::Ready(Pin::new(&mut *fut).poll(cx))).await
    }

    fn new_owner_runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap()
    }

    fn new_caller_runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    #[test]
    fn local_close_before_ready() {
        let owner_rt = new_owner_runtime();
        let caller_rt = new_caller_runtime();

        let mut channel =
            owner_rt.block_on(async { Endpoint::from_static("http://127.0.0.1:1").connect_lazy() });

        drop(owner_rt);

        caller_rt.block_on(async {
            let err = channel
                .ready()
                .await
                .expect_err("ready() must fail after owner runtime drop");
            assert_status_preserves_channel_closed(err, true);
        });
    }

    #[test]
    fn local_close_between_ready_and_call_does_not_stall_while_channel_retained() {
        let owner_rt = new_owner_runtime();
        let caller_rt = new_caller_runtime();

        let mut channel =
            owner_rt.block_on(async { Endpoint::from_static("http://127.0.0.1:1").connect_lazy() });

        // Phase 2 setup: acquire Buffer permit before owner runtime drops.
        caller_rt.block_on(async {
            channel.ready().await.unwrap();
        });

        // Drop the owning runtime while retaining `channel`.
        drop(owner_rt);

        caller_rt.block_on(async {
            let fut = channel.call(Request::new(Body::empty()));
            let err = tokio::time::timeout(Duration::from_millis(500), fut)
                .await
                .expect("ResponseFuture stalled while Channel remained retained after runtime drop")
                .expect_err("call() must fail after owner runtime drop");
            assert_status_preserves_channel_closed(err, true);

            // Subsequent ready() on the same retained channel must also fail cleanly.
            let ready_err = channel
                .ready()
                .await
                .expect_err("ready() on dead retained channel must fail");
            assert_status_preserves_channel_closed(ready_err, true);
        });

        // Keep `channel` alive past the call completion check.
        drop(channel);
    }

    #[test]
    fn local_close_between_ready_and_call_on_balanced_channel_retained() {
        let owner_rt = new_owner_runtime();
        let caller_rt = new_caller_runtime();

        let (mut channel, _tx) = owner_rt.block_on(async { Channel::balance_channel::<usize>(16) });

        caller_rt.block_on(async {
            channel.ready().await.unwrap();
        });

        drop(owner_rt);

        caller_rt.block_on(async {
            let fut = channel.call(Request::new(Body::empty()));
            let err = tokio::time::timeout(Duration::from_millis(500), fut)
                .await
                .expect("balanced ResponseFuture stalled after runtime drop")
                .expect_err("balanced call() must fail after runtime drop");
            assert_status_preserves_channel_closed(err, true);
        });

        drop(channel);
    }

    #[test]
    fn local_close_after_call_before_handoff() {
        #[derive(Clone)]
        struct HangingConnector {
            started: Arc<Mutex<Option<oneshot::Sender<()>>>>,
        }

        impl Service<Uri> for HangingConnector {
            type Response = hyper_util::rt::TokioIo<tokio::io::DuplexStream>;
            type Error = io::Error;
            type Future = BoxFuture<'static, Result<Self::Response, Self::Error>>;

            fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
                Poll::Ready(Ok(()))
            }

            fn call(&mut self, _uri: Uri) -> Self::Future {
                if let Some(tx) = self.started.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                Box::pin(future::pending())
            }
        }

        let owner_rt = new_owner_runtime();
        let caller_rt = new_caller_runtime();

        let (started_tx, started_rx) = oneshot::channel();
        let connector = HangingConnector {
            started: Arc::new(Mutex::new(Some(started_tx))),
        };

        let mut channel = owner_rt.block_on(async {
            Endpoint::from_static("http://127.0.0.1:1").connect_with_connector_lazy(connector)
        });

        caller_rt.block_on(async {
            channel.ready().await.unwrap();
        });
        let mut fut = channel.call(Request::new(Body::empty()));

        caller_rt.block_on(async {
            // Wait until the Buffer worker has dequeued the request and entered
            // `Reconnect::poll_ready` (pre-handoff).
            tokio::time::timeout(Duration::from_secs(2), started_rx)
                .await
                .expect("connector was never polled")
                .unwrap();
            assert!(
                poll_once(&mut fut).await.is_pending(),
                "request must still be pending before handoff"
            );
        });

        drop(owner_rt);

        caller_rt.block_on(async {
            let err = tokio::time::timeout(Duration::from_secs(1), &mut fut)
                .await
                .expect("pre-handoff ResponseFuture stalled after runtime drop")
                .expect_err("pre-handoff call() must fail after runtime drop");
            assert_status_preserves_channel_closed(err, true);
        });

        drop(channel);
    }

    #[test]
    fn local_close_wakes_parked_response_future_from_another_thread() {
        struct NotifyOnPending<F> {
            fut: F,
            on_pending: Option<std::sync::mpsc::Sender<()>>,
        }

        impl<F: Future + Unpin> Future for NotifyOnPending<F> {
            type Output = F::Output;

            fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
                match Pin::new(&mut self.fut).poll(cx) {
                    Poll::Ready(out) => Poll::Ready(out),
                    Poll::Pending => {
                        if let Some(tx) = self.on_pending.take() {
                            let _ = tx.send(());
                        }
                        Poll::Pending
                    }
                }
            }
        }

        struct PendingService;

        impl Service<Request<Body>> for PendingService {
            type Response = Response<Body>;
            type Error = crate::BoxError;
            type Future = BoxFuture<'static, Result<Self::Response, Self::Error>>;

            fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
                Poll::Pending
            }

            fn call(&mut self, _req: Request<Body>) -> Self::Future {
                Box::pin(future::pending())
            }
        }

        let caller_rt = new_caller_runtime();

        // Case 1: owner_rt dropped from another OS thread while ResponseFuture is
        // actively parked in `.await`.
        {
            let owner_rt = new_owner_runtime();
            let (mut channel, _tx) =
                owner_rt.block_on(async { Channel::balance_channel::<usize>(16) });

            caller_rt.block_on(async {
                channel.ready().await.unwrap();
            });
            let fut = channel.call(Request::new(Body::empty()));

            let (parked_tx, parked_rx) = std::sync::mpsc::channel();
            let drop_thread = std::thread::spawn(move || {
                parked_rx.recv().unwrap();
                drop(owner_rt);
            });

            caller_rt.block_on(async {
                let err = tokio::time::timeout(
                    Duration::from_secs(2),
                    NotifyOnPending {
                        fut,
                        on_pending: Some(parked_tx),
                    },
                )
                .await
                .expect("parked ResponseFuture did not wake on cross-thread runtime drop")
                .expect_err("parked call must fail after cross-thread runtime drop");
                assert_status_preserves_channel_closed(err, true);
            });

            drop_thread.join().unwrap();
            drop(channel);
        }

        // Case 2: `closed_wait` is the ONLY waker (worker dropped `mpsc::Receiver`
        // before `WorkerStopGuard` dropped, so `inner` stays permanently pending
        // while `channel` is retained until `stop_guard` fires `WorkerSignal`).
        {
            let (svc, worker) = Buffer::pair(HandoffTracker::new(PendingService), 8);
            let signal = Arc::new(WorkerSignal::new());
            let stop_guard = WorkerStopGuard {
                signal: Arc::clone(&signal),
            };
            let monitor = ChannelMonitor::new(signal, svc.clone());
            let mut channel = Channel { svc, monitor };

            caller_rt.block_on(async {
                channel.ready().await.unwrap();
            });

            // Simulate the window after `worker` drops `mpsc::Receiver` and before
            // `stop_guard` drops: `call()` enqueues into the dead queue via the
            // stale `OwnedPermit`, so `inner` will never wake while `channel` lives.
            drop(worker);
            let fut = channel.call(Request::new(Body::empty()));

            let (parked_tx, parked_rx) = std::sync::mpsc::channel();
            let drop_thread = std::thread::spawn(move || {
                parked_rx.recv().unwrap();
                drop(stop_guard);
            });

            caller_rt.block_on(async {
                let err = tokio::time::timeout(
                    Duration::from_secs(2),
                    NotifyOnPending {
                        fut,
                        on_pending: Some(parked_tx),
                    },
                )
                .await
                .expect("closed_wait did not wake parked ResponseFuture")
                .expect_err("closed_wait wakeup must return ChannelClosed");
                assert_status_preserves_channel_closed(err, true);
            });

            drop_thread.join().unwrap();
            drop(channel);
        }
    }

    #[test]
    fn service_error_after_ready_does_not_stall_or_report_channel_closed() {
        struct FailPollReadyConnector {
            fail_rx: oneshot::Receiver<()>,
            failed: bool,
        }

        impl Service<Uri> for FailPollReadyConnector {
            type Response = hyper_util::rt::TokioIo<tokio::io::DuplexStream>;
            type Error = io::Error;
            type Future = BoxFuture<'static, Result<Self::Response, Self::Error>>;

            fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
                if self.failed {
                    return Poll::Ready(Err(io::Error::other("connector poll_ready failed")));
                }
                match Pin::new(&mut self.fail_rx).poll(cx) {
                    Poll::Ready(_) => {
                        self.failed = true;
                        Poll::Ready(Err(io::Error::other("connector poll_ready failed")))
                    }
                    Poll::Pending => Poll::Pending,
                }
            }

            fn call(&mut self, _uri: Uri) -> Self::Future {
                Box::pin(future::pending())
            }
        }

        let owner_rt = new_owner_runtime();
        let caller_rt = new_caller_runtime();

        let (fail_tx, fail_rx) = oneshot::channel();
        let connector = FailPollReadyConnector {
            fail_rx,
            failed: false,
        };

        let mut ch1 = owner_rt.block_on(async {
            Endpoint::from_static("http://127.0.0.1:1").connect_with_connector_lazy(connector)
        });
        let mut ch2 = ch1.clone();
        let mut ch3 = ch1.clone();
        let mut ch4 = ch1.clone();

        caller_rt.block_on(async {
            // All clones acquire permits before the inner service fails poll_ready.
            ch1.ready().await.unwrap();
            ch2.ready().await.unwrap();
            ch3.ready().await.unwrap();
            ch4.ready().await.unwrap();

            // Enqueue one call so the worker polls `connector.poll_ready`, then fail it.
            let fut1 = ch1.call(Request::new(Body::empty()));
            fail_tx.send(()).unwrap();

            let err1 = tokio::time::timeout(Duration::from_secs(1), fut1)
                .await
                .expect("first call stalled on ServiceError")
                .expect_err("first call must fail with ServiceError");
            assert_status_preserves_channel_closed(err1, false);

            // ch2 already held an OwnedPermit before `connector.poll_ready` failed.
            // Because `OwnedPermit` keeps `mpsc::Rx` open until consumed, calling `ch2`
            // while `owner_rt` is still alive delivers `ServiceError` from the worker.
            let fut2 = ch2.call(Request::new(Body::empty()));
            let err2 = tokio::time::timeout(Duration::from_secs(1), fut2)
                .await
                .expect("second call stalled after ServiceError")
                .expect_err("second call must fail with ServiceError");
            assert!(
                err2.source()
                    .is_some_and(|s| s.is::<tower::buffer::error::ServiceError>()),
                "expected ServiceError source, got {:?}",
                err2.source()
            );
            assert_status_preserves_channel_closed(err2, false);
        });

        // Now drop `owner_rt` while `ch3` and `ch4` still hold `OwnedPermit`s from
        // before the `ServiceError` failure, exercising `Channel::poll_ready` and
        // `Channel::call` after `MonitoredWorker` has stopped.
        drop(owner_rt);

        caller_rt.block_on(async {
            let err3 = tokio::time::timeout(Duration::from_secs(1), ch3.ready())
                .await
                .expect("ready() stalled after ServiceError + owner runtime drop")
                .expect_err("ready() must fail with ServiceError");
            assert!(
                err3.source()
                    .is_some_and(|s| s.is::<tower::buffer::error::ServiceError>()),
                "expected ServiceError source on ready(), got {:?}",
                err3.source()
            );
            assert_status_preserves_channel_closed(err3, false);

            let fut4 = ch4.call(Request::new(Body::empty()));
            let err4 = tokio::time::timeout(Duration::from_secs(1), fut4)
                .await
                .expect("call() stalled after ServiceError + owner runtime drop")
                .expect_err("call() must fail with ServiceError");
            assert!(
                err4.source()
                    .is_some_and(|s| s.is::<tower::buffer::error::ServiceError>()),
                "expected ServiceError source on call(), got {:?}",
                err4.source()
            );
            assert_status_preserves_channel_closed(err4, false);
        });

        drop(ch1);
        drop(ch2);
        drop(ch3);
        drop(ch4);
    }

    #[test]
    fn post_handoff_success_and_error_preserved_after_worker_drop() {
        struct ControlledService {
            handoff_tx: Option<oneshot::Sender<()>>,
            resp_rx: Option<oneshot::Receiver<Result<Response<Body>, crate::BoxError>>>,
        }

        impl Service<Request<Body>> for ControlledService {
            type Response = Response<Body>;
            type Error = crate::BoxError;
            type Future = BoxFuture<'static, Result<Self::Response, Self::Error>>;

            fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
                Poll::Ready(Ok(()))
            }

            fn call(&mut self, req: Request<Body>) -> Self::Future {
                // HandoffFlag is passed alongside the request, never inserted into `extensions`.
                assert!(req.extensions().is_empty());
                if let Some(tx) = self.handoff_tx.take() {
                    let _ = tx.send(());
                }
                let rx = self.resp_rx.take().unwrap();
                Box::pin(async move { rx.await.unwrap() })
            }
        }

        let caller_rt = new_caller_runtime();

        // Case 1: real success arrives AFTER owner runtime drops.
        {
            let owner_rt = new_owner_runtime();
            let (handoff_tx, handoff_rx) = oneshot::channel();
            let (resp_tx, resp_rx) = oneshot::channel();

            let mut channel = owner_rt.block_on(async {
                let svc = HandoffTracker::new(ControlledService {
                    handoff_tx: Some(handoff_tx),
                    resp_rx: Some(resp_rx),
                });
                let (svc, worker) = Buffer::pair(svc, 8);
                let (worker, signal) = MonitoredWorker::new(worker);
                let monitor = ChannelMonitor::new(signal, svc.clone());
                tokio::spawn(worker);
                Channel { svc, monitor }
            });

            caller_rt.block_on(async {
                channel.ready().await.unwrap();
            });
            let mut fut = channel.call(Request::new(Body::empty()));

            caller_rt.block_on(async {
                tokio::time::timeout(Duration::from_secs(1), handoff_rx)
                    .await
                    .expect("inner service never received request")
                    .unwrap();
            });

            // Drop the worker's runtime AFTER handoff, BEFORE the response resolves.
            drop(owner_rt);

            caller_rt.block_on(async {
                assert!(
                    poll_once(&mut fut).await.is_pending(),
                    "post-handoff future must not short-circuit to ChannelClosed"
                );
                resp_tx.send(Ok(Response::new(Body::empty()))).unwrap();
                let resp = tokio::time::timeout(Duration::from_secs(1), &mut fut)
                    .await
                    .expect("post-handoff response timed out")
                    .expect("post-handoff success must not be overwritten by ChannelClosed");
                assert_eq!(resp.status(), http::StatusCode::OK);
            });

            drop(channel);
        }

        // Case 2: real inner error arrives AFTER owner runtime drops.
        {
            let owner_rt = new_owner_runtime();
            let (handoff_tx, handoff_rx) = oneshot::channel();
            let (resp_tx, resp_rx) = oneshot::channel();

            let mut channel = owner_rt.block_on(async {
                let svc = HandoffTracker::new(ControlledService {
                    handoff_tx: Some(handoff_tx),
                    resp_rx: Some(resp_rx),
                });
                let (svc, worker) = Buffer::pair(svc, 8);
                let (worker, signal) = MonitoredWorker::new(worker);
                let monitor = ChannelMonitor::new(signal, svc.clone());
                tokio::spawn(worker);
                Channel { svc, monitor }
            });

            caller_rt.block_on(async {
                channel.ready().await.unwrap();
            });
            let mut fut = channel.call(Request::new(Body::empty()));

            caller_rt.block_on(async {
                tokio::time::timeout(Duration::from_secs(1), handoff_rx)
                    .await
                    .expect("inner service never received request")
                    .unwrap();
            });

            drop(owner_rt);

            caller_rt.block_on(async {
                assert!(poll_once(&mut fut).await.is_pending());
                resp_tx
                    .send(Err(
                        io::Error::other("post-handoff transport failure").into()
                    ))
                    .unwrap();
                let err = tokio::time::timeout(Duration::from_secs(1), &mut fut)
                    .await
                    .expect("post-handoff error timed out")
                    .expect_err("expected post-handoff error");
                assert_status_preserves_channel_closed(err, false);
            });

            drop(channel);
        }
    }

    #[test]
    fn dropping_channel_allows_worker_exit_while_response_future_is_unpolled() {
        struct HoldService {
            handoff_tx: Option<oneshot::Sender<()>>,
        }

        impl Service<Request<Body>> for HoldService {
            type Response = Response<Body>;
            type Error = crate::BoxError;
            type Future = BoxFuture<'static, Result<Self::Response, Self::Error>>;

            fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
                Poll::Ready(Ok(()))
            }

            fn call(&mut self, _req: Request<Body>) -> Self::Future {
                if let Some(tx) = self.handoff_tx.take() {
                    let _ = tx.send(());
                }
                Box::pin(future::pending())
            }
        }

        let owner_rt = new_owner_runtime();
        let caller_rt = new_caller_runtime();
        let (handoff_tx, handoff_rx) = oneshot::channel();
        let (worker_done_tx, worker_done_rx) = oneshot::channel();

        let mut channel = owner_rt.block_on(async {
            let svc = HandoffTracker::new(HoldService {
                handoff_tx: Some(handoff_tx),
            });
            let (svc, worker) = Buffer::pair(svc, 8);
            let (worker, signal) = MonitoredWorker::new(worker);
            let monitor = ChannelMonitor::new(signal, svc.clone());
            tokio::spawn(async move {
                worker.await;
                let _ = worker_done_tx.send(());
            });
            Channel { svc, monitor }
        });

        caller_rt.block_on(async {
            channel.ready().await.unwrap();
        });
        let fut = channel.call(Request::new(Body::empty()));

        caller_rt.block_on(async {
            tokio::time::timeout(Duration::from_secs(1), handoff_rx)
                .await
                .expect("worker never handed off request")
                .unwrap();
        });

        // Drop the last Channel while `fut` is still alive and unpolled.
        drop(channel);

        caller_rt.block_on(async {
            tokio::time::timeout(Duration::from_millis(300), worker_done_rx)
                .await
                .expect("Buffer worker stayed pinned after Channel drop while ResponseFuture was unpolled")
                .unwrap();
        });

        drop(fut);
        drop(owner_rt);
    }

    #[test]
    #[should_panic(expected = "polled after error")]
    fn repolling_closed_response_future_after_error_panics() {
        struct PendingSvc;

        impl Service<Request<Body>> for PendingSvc {
            type Response = Response<Body>;
            type Error = crate::BoxError;
            type Future = BoxFuture<'static, Result<Self::Response, Self::Error>>;

            fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
                Poll::Pending
            }

            fn call(&mut self, _req: Request<Body>) -> Self::Future {
                Box::pin(future::pending())
            }
        }

        let caller_rt = new_caller_runtime();
        let (svc, worker) = Buffer::pair(HandoffTracker::new(PendingSvc), 8);
        let signal = Arc::new(WorkerSignal::new());
        let stop_guard = WorkerStopGuard {
            signal: Arc::clone(&signal),
        };
        let monitor = ChannelMonitor::new(signal, svc.clone());
        let mut channel = Channel { svc, monitor };

        caller_rt.block_on(async {
            channel.ready().await.unwrap();
        });

        drop(worker);
        let mut fut = channel.call(Request::new(Body::empty()));
        drop(stop_guard);

        caller_rt.block_on(async {
            let err = tokio::time::timeout(Duration::from_secs(1), &mut fut)
                .await
                .expect("stopped-worker future timed out")
                .expect_err("expected ChannelClosed");
            assert_status_preserves_channel_closed(err, true);

            // Re-polling after completion must panic rather than returning Poll::Pending forever.
            let _ = poll_once(&mut fut).await;
        });

        drop(channel);
    }

    #[test]
    fn waiter_slab_reuses_slots_migrates_wakers_and_handles_dropped_channel() {
        use std::sync::atomic::AtomicUsize;
        use std::task::Wake;

        struct CountingWaker(AtomicUsize);
        impl Wake for CountingWaker {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
            fn wake_by_ref(self: &Arc<Self>) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }

        struct PendingSvc;
        impl Service<Request<Body>> for PendingSvc {
            type Response = Response<Body>;
            type Error = crate::BoxError;
            type Future = BoxFuture<'static, Result<Self::Response, Self::Error>>;

            fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
                Poll::Pending
            }

            fn call(&mut self, _req: Request<Body>) -> Self::Future {
                Box::pin(future::pending())
            }
        }

        let caller_rt = new_caller_runtime();
        let (svc, worker) = Buffer::pair(HandoffTracker::new(PendingSvc), 64);
        let signal = Arc::new(WorkerSignal::new());
        let stop_guard = WorkerStopGuard {
            signal: Arc::clone(&signal),
        };
        let monitor = ChannelMonitor::new(Arc::clone(&signal), svc.clone());
        let mut channel = Channel { svc, monitor };

        // 1. Repeated pre-handoff register + drop must reuse the same single slab slot.
        for _ in 0..32 {
            caller_rt.block_on(async {
                channel.ready().await.unwrap();
            });
            let mut fut = channel.call(Request::new(Body::empty()));
            caller_rt.block_on(async {
                assert!(poll_once(&mut fut).await.is_pending());
            });
            drop(fut);
        }
        assert_eq!(
            signal
                .waiters
                .lock()
                .unwrap()
                .as_ref()
                .expect("waiters still open")
                .slots
                .len(),
            1,
            "WaiterSlab must reuse slots when pre-handoff futures are cancelled"
        );

        // 2. Waker migration: polling with Waker A then Waker B wakes only Waker B.
        caller_rt.block_on(async {
            channel.ready().await.unwrap();
        });
        let mut fut_migrate = channel.call(Request::new(Body::empty()));
        let w1_hits = Arc::new(CountingWaker(AtomicUsize::new(0)));
        let w2_hits = Arc::new(CountingWaker(AtomicUsize::new(0)));
        let w1 = Waker::from(Arc::clone(&w1_hits));
        let w2 = Waker::from(Arc::clone(&w2_hits));
        assert!(
            Pin::new(&mut fut_migrate)
                .poll(&mut Context::from_waker(&w1))
                .is_pending()
        );
        assert!(
            Pin::new(&mut fut_migrate)
                .poll(&mut Context::from_waker(&w2))
                .is_pending()
        );

        // 3. Dropped-Channel path (`Weak::upgrade() == None` while `mpsc::Chan::drop`
        //    is still in flight) keeps `cx.waker()` registered on `oneshot::Receiver`
        //    and still resolves with `Closed` source once the last sender drops.
        caller_rt.block_on(async {
            channel.ready().await.unwrap();
        });
        let hold_sender = channel.svc.clone();

        drop(worker);
        assert_eq!(w1_hits.0.load(Ordering::SeqCst), 0);
        assert_eq!(w2_hits.0.load(Ordering::SeqCst), 1);

        let mut fut_dropped_ch = channel.call(Request::new(Body::empty()));

        drop(stop_guard);
        assert_eq!(w1_hits.0.load(Ordering::SeqCst), 0);
        assert_eq!(w2_hits.0.load(Ordering::SeqCst), 2);

        // Drop the last Channel before polling `fut_dropped_ch` so `Weak::upgrade()`
        // returns `None`, while `hold_sender` keeps `mpsc::Chan` alive across the
        // first poll (deterministically entering the `Weak::upgrade() == None` branch).
        drop(channel);

        caller_rt.block_on(async {
            let err1 = fut_migrate.await.expect_err("expected ChannelClosed");
            assert_status_preserves_channel_closed(err1, true);

            assert!(
                poll_once(&mut fut_dropped_ch).await.is_pending(),
                "must stay pending while in-flight sender drop has not released msg.tx"
            );
            drop(hold_sender);

            let err2 = fut_dropped_ch.await.expect_err("expected ChannelClosed");
            assert_status_preserves_channel_closed(err2, true);
        });
    }

    #[test]
    fn worker_task_panic_classifies_pre_handoff_and_subsequent_calls() {
        struct PanicPollReadyConnector {
            trigger_rx: Option<oneshot::Receiver<()>>,
        }

        impl Service<Uri> for PanicPollReadyConnector {
            type Response = hyper_util::rt::TokioIo<tokio::io::DuplexStream>;
            type Error = io::Error;
            type Future = BoxFuture<'static, Result<Self::Response, Self::Error>>;

            fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
                if let Some(rx) = self.trigger_rx.as_mut() {
                    match Pin::new(rx).poll(cx) {
                        Poll::Ready(_) => panic!("simulated connector poll_ready panic"),
                        Poll::Pending => Poll::Pending,
                    }
                } else {
                    panic!("simulated connector poll_ready panic");
                }
            }

            fn call(&mut self, _uri: Uri) -> Self::Future {
                Box::pin(future::pending())
            }
        }

        let owner_rt = new_owner_runtime();
        let caller_rt = new_caller_runtime();
        let (trigger_tx, trigger_rx) = oneshot::channel();
        let connector = PanicPollReadyConnector {
            trigger_rx: Some(trigger_rx),
        };

        let mut ch1 = owner_rt.block_on(async {
            Endpoint::from_static("http://127.0.0.1:1").connect_with_connector_lazy(connector)
        });
        let mut ch2 = ch1.clone();
        let mut ch3 = ch1.clone();
        let mut ch4 = ch1.clone();
        let mut ch5 = ch1.clone();

        caller_rt.block_on(async {
            ch1.ready().await.unwrap();
            ch2.ready().await.unwrap();
            ch3.ready().await.unwrap();
            ch4.ready().await.unwrap();

            let fut1 = ch1.call(Request::new(Body::empty()));
            let mut fut2 = ch2.call(Request::new(Body::empty()));
            assert!(poll_once(&mut fut2).await.is_pending());

            trigger_tx.send(()).unwrap();

            for err in [
                tokio::time::timeout(Duration::from_secs(1), fut1)
                    .await
                    .expect("fut1 stalled after worker panic")
                    .expect_err("fut1 must fail"),
                tokio::time::timeout(Duration::from_secs(1), fut2)
                    .await
                    .expect("parked fut2 stalled after worker panic")
                    .expect_err("fut2 must fail"),
            ] {
                assert_status_preserves_channel_closed(err, true);
            }

            // Wait for `MonitoredWorker`'s `stop_guard` to finish dropping on
            // `owner_rt` after `Worker` unwinds before checking post-exit calls.
            let mut waiter_slot = None;
            tokio::time::timeout(
                Duration::from_secs(1),
                future::poll_fn(|cx| {
                    if ch3.monitor.signal.register(&mut waiter_slot, cx.waker()) {
                        Poll::Ready(())
                    } else {
                        Poll::Pending
                    }
                }),
            )
            .await
            .expect("worker stop_guard did not run after panic");

            for err in [
                tokio::time::timeout(Duration::from_secs(1), ch3.ready())
                    .await
                    .expect("permit-held ready() stalled after worker panic")
                    .expect_err("ch3.ready() must fail"),
                tokio::time::timeout(
                    Duration::from_secs(1),
                    ch4.call(Request::new(Body::empty())),
                )
                .await
                .expect("permit-held call() stalled after worker panic")
                .expect_err("ch4.call() must fail"),
                tokio::time::timeout(Duration::from_secs(1), ch5.ready())
                    .await
                    .expect("fresh ready() stalled after worker panic")
                    .expect_err("ch5.ready() must fail"),
            ] {
                assert_status_preserves_channel_closed(err, true);
            }
        });

        // Owner runtime remains alive after worker task panic.
        assert_eq!(owner_rt.block_on(async { 42 }), 42);
        drop((ch1, ch2, ch3, ch4, ch5, owner_rt));
    }

    #[cfg(feature = "server")]
    mod server_tests {
        use super::*;
        use hyper::service::service_fn;
        use hyper_util::rt::{TokioExecutor, TokioIo};
        use std::convert::Infallible;
        use tokio::net::TcpListener;

        fn spawn_hold_h2_server(
            rt: &tokio::runtime::Runtime,
        ) -> (
            std::net::SocketAddr,
            oneshot::Receiver<()>,
            oneshot::Sender<()>,
        ) {
            let (started_tx, started_rx) = oneshot::channel();
            let (hold_tx, hold_rx) = oneshot::channel();
            let started = Arc::new(Mutex::new(Some(started_tx)));
            let hold = Arc::new(Mutex::new(Some(hold_rx)));

            let addr = rt.block_on(async {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap();

                tokio::spawn(async move {
                    if let Ok((stream, _)) = listener.accept().await {
                        let io = TokioIo::new(stream);
                        let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                            .serve_connection(
                                io,
                                service_fn(move |_req: http::Request<hyper::body::Incoming>| {
                                    let started = started.clone();
                                    let hold = hold.clone();
                                    async move {
                                        if let Some(tx) = started.lock().unwrap().take() {
                                            let _ = tx.send(());
                                        }
                                        let rx = hold.lock().unwrap().take();
                                        if let Some(rx) = rx {
                                            let _ = rx.await;
                                        }
                                        Ok::<_, Infallible>(http::Response::new(Body::empty()))
                                    }
                                }),
                            )
                            .await;
                    }
                });

                addr
            });

            (addr, started_rx, hold_tx)
        }

        #[test]
        fn local_close_before_and_after_dispatch() {
            let caller_rt = new_caller_runtime();

            // Subcase A: Connected channel dropped between ready() and call() (Phase 2).
            {
                let (addr, _started_rx, _hold_tx) = spawn_hold_h2_server(&caller_rt);
                let owner_rt = new_owner_runtime();

                let mut channel = owner_rt.block_on(async {
                    Endpoint::from_shared(format!("http://{addr}"))
                        .unwrap()
                        .connect()
                        .await
                        .unwrap()
                });

                caller_rt.block_on(async {
                    channel.ready().await.unwrap();
                });

                drop(owner_rt);

                caller_rt.block_on(async {
                    let fut = channel.call(Request::new(Body::empty()));
                    let err = tokio::time::timeout(Duration::from_millis(500), fut)
                        .await
                        .expect("connected Channel stalled between ready() and call()")
                        .expect_err("must fail with ChannelClosed");
                    assert_status_preserves_channel_closed(err, true);
                });

                drop(channel);
            }

            // Subcase B: Runtime dropped AFTER handoff, with ResponseFuture polled once first (Phase 4).
            {
                let (addr, started_rx, _hold_tx) = spawn_hold_h2_server(&caller_rt);
                let owner_rt = new_owner_runtime();

                let mut channel = owner_rt.block_on(async {
                    Endpoint::from_shared(format!("http://{addr}"))
                        .unwrap()
                        .connect()
                        .await
                        .unwrap()
                });

                caller_rt.block_on(async {
                    channel.ready().await.unwrap();
                });
                let mut fut = channel.call(Request::new(Body::empty()));

                caller_rt.block_on(async {
                    // Wait until the server actually accepted the dispatched HTTP/2 request.
                    tokio::time::timeout(Duration::from_secs(2), started_rx)
                        .await
                        .expect("server never received request")
                        .unwrap();

                    // Poll once so ResponseFuture has already observed the inner response future.
                    assert!(
                        poll_once(&mut fut).await.is_pending(),
                        "held request must remain pending before runtime drop"
                    );
                });

                // Dropping the owner runtime kills both the Buffer worker and the hyper H2 conn task.
                drop(owner_rt);

                caller_rt.block_on(async {
                    let err = tokio::time::timeout(Duration::from_secs(2), &mut fut)
                        .await
                        .expect("post-handoff ResponseFuture stalled after runtime drop")
                        .expect_err("post-handoff call must fail with transport error");
                    assert_status_preserves_channel_closed(err, false);
                });

                drop(channel);
            }

            // Subcase C: Runtime dropped AFTER handoff, BEFORE ResponseFuture was ever polled (Phase 4).
            {
                let (addr, started_rx, _hold_tx) = spawn_hold_h2_server(&caller_rt);
                let owner_rt = new_owner_runtime();

                let mut channel = owner_rt.block_on(async {
                    Endpoint::from_shared(format!("http://{addr}"))
                        .unwrap()
                        .connect()
                        .await
                        .unwrap()
                });

                caller_rt.block_on(async {
                    channel.ready().await.unwrap();
                });
                let fut = channel.call(Request::new(Body::empty()));

                caller_rt.block_on(async {
                    tokio::time::timeout(Duration::from_secs(2), started_rx)
                        .await
                        .expect("server never received request")
                        .unwrap();
                });

                drop(owner_rt);

                caller_rt.block_on(async {
                    let err = tokio::time::timeout(Duration::from_secs(2), fut)
                        .await
                        .expect("unpolled post-handoff ResponseFuture stalled after runtime drop")
                        .expect_err("unpolled post-handoff call must fail with transport error");
                    assert_status_preserves_channel_closed(err, false);
                });

                drop(channel);
            }

            // Subcase D: Grpc<Channel> unary call preserves typed transport::Error on Status
            // both pre-dispatch (is_channel_closed == true) and post-dispatch (false).
            {
                use crate::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};

                #[derive(Default, Clone)]
                struct EmptyCodec;

                #[derive(Default)]
                struct EmptyEncoder;

                #[derive(Default)]
                struct EmptyDecoder;

                impl Encoder for EmptyEncoder {
                    type Item = ();
                    type Error = crate::Status;

                    fn encode(
                        &mut self,
                        _item: Self::Item,
                        _dst: &mut EncodeBuf<'_>,
                    ) -> Result<(), Self::Error> {
                        Ok(())
                    }
                }

                impl Decoder for EmptyDecoder {
                    type Item = ();
                    type Error = crate::Status;

                    fn decode(
                        &mut self,
                        _src: &mut DecodeBuf<'_>,
                    ) -> Result<Option<Self::Item>, Self::Error> {
                        Ok(Some(()))
                    }
                }

                impl Codec for EmptyCodec {
                    type Encode = ();
                    type Decode = ();
                    type Encoder = EmptyEncoder;
                    type Decoder = EmptyDecoder;

                    fn encoder(&mut self) -> Self::Encoder {
                        EmptyEncoder
                    }

                    fn decoder(&mut self) -> Self::Decoder {
                        EmptyDecoder
                    }
                }

                let path = http::uri::PathAndQuery::from_static("/test.Test/Unary");

                // Phase 2 via Grpc::unary: retained channel after ready() + owner runtime drop.
                let owner_rt = new_owner_runtime();
                let channel = owner_rt
                    .block_on(async { Endpoint::from_static("http://127.0.0.1:1").connect_lazy() });
                let mut grpc = crate::client::Grpc::new(channel);
                caller_rt.block_on(async {
                    grpc.ready().await.unwrap();
                });
                drop(owner_rt);

                caller_rt.block_on(async {
                    let status = tokio::time::timeout(
                        Duration::from_millis(500),
                        grpc.unary(crate::Request::new(()), path.clone(), EmptyCodec),
                    )
                    .await
                    .expect("Grpc::unary stalled while Channel remained retained")
                    .expect_err("Grpc::unary must fail after owner runtime drop");
                    let transport_err = status
                        .source()
                        .and_then(|s| s.downcast_ref::<crate::transport::Error>())
                        .expect("Status must preserve tonic::transport::Error source");
                    assert!(transport_err.is_channel_closed());
                });
                drop(grpc);

                // Phase 4 via Grpc::unary: owner runtime dropped after server accepted request.
                let (addr, started_rx, _hold_tx) = spawn_hold_h2_server(&caller_rt);
                let owner_rt = new_owner_runtime();
                let channel = owner_rt.block_on(async {
                    Endpoint::from_shared(format!("http://{addr}"))
                        .unwrap()
                        .connect()
                        .await
                        .unwrap()
                });
                let mut grpc = crate::client::Grpc::new(channel);
                caller_rt.block_on(async {
                    grpc.ready().await.unwrap();
                });

                let mut unary_fut = Box::pin(grpc.unary(crate::Request::new(()), path, EmptyCodec));
                caller_rt.block_on(async {
                    let mut started_rx = started_rx;
                    let early = tokio::time::timeout(
                        Duration::from_secs(2),
                        future::poll_fn(|cx| {
                            if let Poll::Ready(res) = unary_fut.as_mut().poll(cx) {
                                return Poll::Ready(Some(res));
                            }
                            match Pin::new(&mut started_rx).poll(cx) {
                                Poll::Ready(Ok(())) => Poll::Ready(None),
                                Poll::Ready(Err(e)) => panic!("started_rx closed: {e}"),
                                Poll::Pending => Poll::Pending,
                            }
                        }),
                    )
                    .await
                    .expect("server never received Grpc::unary request");
                    assert!(early.is_none());
                });

                drop(owner_rt);

                caller_rt.block_on(async {
                    let status = tokio::time::timeout(Duration::from_secs(2), unary_fut)
                        .await
                        .expect("post-handoff Grpc::unary stalled after owner runtime drop")
                        .expect_err("post-handoff Grpc::unary must fail");
                    let transport_err = status
                        .source()
                        .and_then(|s| s.downcast_ref::<crate::transport::Error>())
                        .expect("Status must preserve tonic::transport::Error source");
                    assert!(!transport_err.is_channel_closed());
                });
            }
        }

        #[tokio::test]
        async fn remote_disconnect_after_dispatch_not_channel_closed_and_recovers() {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();

            let (drop_conn_tx, drop_conn_rx) = oneshot::channel::<()>();
            let drop_conn_tx = Arc::new(Mutex::new(Some(drop_conn_tx)));

            let server = tokio::spawn(async move {
                // Connection 1: accept HTTP/2 request, then abruptly abort the connection task.
                let (stream1, _) = listener.accept().await.unwrap();
                let drop_tx = drop_conn_tx.clone();
                let conn_task = tokio::spawn(async move {
                    let io = TokioIo::new(stream1);
                    let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                        .serve_connection(
                            io,
                            service_fn(move |_req: http::Request<hyper::body::Incoming>| {
                                let drop_tx = drop_tx.clone();
                                async move {
                                    if let Some(tx) = drop_tx.lock().unwrap().take() {
                                        let _ = tx.send(());
                                    }
                                    future::pending::<Result<http::Response<Body>, Infallible>>()
                                        .await
                                }
                            }),
                        )
                        .await;
                });

                drop_conn_rx.await.unwrap();
                conn_task.abort();
                let _ = conn_task.await;

                // Connection 2: accept reconnect and answer 200 OK.
                let (stream2, _) = listener.accept().await.unwrap();
                let io = TokioIo::new(stream2);
                let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                    .serve_connection(
                        io,
                        service_fn(|_req: http::Request<hyper::body::Incoming>| async {
                            Ok::<_, Infallible>(http::Response::new(Body::empty()))
                        }),
                    )
                    .await;
            });

            let mut channel = Endpoint::from_shared(format!("http://{addr}"))
                .unwrap()
                .connect()
                .await
                .unwrap();

            // First call: remote drops the H2 connection mid-RPC.
            channel.ready().await.unwrap();
            let err = tokio::time::timeout(
                Duration::from_secs(2),
                channel.call(Request::new(Body::empty())),
            )
            .await
            .expect("RPC 1 timed out")
            .expect_err("RPC 1 must fail after remote disconnect");
            assert_status_preserves_channel_closed(err, false);

            // Second call: channel must reconnect and succeed.
            channel.ready().await.unwrap();
            let resp = tokio::time::timeout(
                Duration::from_secs(2),
                channel.call(Request::new(Body::empty())),
            )
            .await
            .expect("RPC 2 timed out")
            .expect("channel must recover after remote disconnect");
            assert_eq!(resp.status(), http::StatusCode::OK);

            drop(channel);
            let _ = tokio::time::timeout(Duration::from_secs(2), server).await;
        }

        #[tokio::test]
        async fn connection_refused_is_not_channel_closed() {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            drop(listener);

            let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();

            let err = endpoint
                .connect()
                .await
                .expect_err("connect to closed port must fail");
            assert_status_preserves_channel_closed(err, false);

            let mut lazy = endpoint.connect_lazy();
            lazy.ready().await.unwrap();
            let err = lazy
                .call(Request::new(Body::empty()))
                .await
                .expect_err("lazy call to closed port must fail");
            assert_status_preserves_channel_closed(err, false);
        }

        #[cfg(feature = "tls-ring")]
        #[tokio::test]
        async fn tls_handshake_error_is_not_channel_closed() {
            use tokio::io::AsyncWriteExt as _;

            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();

            let server = tokio::spawn(async move {
                for _ in 0..2 {
                    if let Ok((mut stream, _)) = listener.accept().await {
                        let _ = stream.write_all(b"HTTP/1.1 400 Bad Request\r\n\r\n").await;
                        let _ = stream.shutdown().await;
                    }
                }
            });

            let endpoint = Endpoint::from_shared(format!("https://{addr}"))
                .unwrap()
                .tls_config(ClientTlsConfig::new().domain_name("localhost"))
                .unwrap();

            let err = endpoint
                .connect()
                .await
                .expect_err("TLS handshake against plaintext server must fail");
            assert_status_preserves_channel_closed(err, false);

            let mut lazy = endpoint.connect_lazy();
            lazy.ready().await.unwrap();
            let err = lazy
                .call(Request::new(Body::empty()))
                .await
                .expect_err("lazy TLS handshake against plaintext server must fail");
            assert_status_preserves_channel_closed(err, false);

            let _ = server.await;
        }

        #[test]
        fn dropping_balance_channel_closes_discovery_while_response_future_unpolled() {
            let caller_rt = new_caller_runtime();

            // Subcase A: unpolled ResponseFuture after server receipt.
            {
                let (addr, started_rx, _hold_tx) = spawn_hold_h2_server(&caller_rt);
                let owner_rt = new_owner_runtime();
                let (mut ch, tx) =
                    owner_rt.block_on(async { Channel::balance_channel::<usize>(16) });
                tx.try_send(Change::Insert(
                    1,
                    Endpoint::from_shared(format!("http://{addr}")).unwrap(),
                ))
                .unwrap();

                caller_rt.block_on(async {
                    ch.ready().await.unwrap();
                });
                let fut = ch.call(Request::new(Body::empty()));

                caller_rt.block_on(async {
                    tokio::time::timeout(Duration::from_secs(2), started_rx)
                        .await
                        .expect("server never received balanced request")
                        .unwrap();
                });

                drop(ch);

                caller_rt.block_on(async {
                    tokio::time::timeout(Duration::from_millis(300), tx.closed())
                        .await
                        .expect(
                            "balance_channel tx.closed() stalled while ResponseFuture was unpolled",
                        );
                });

                drop(fut);
                drop(owner_rt);
            }

            // Subcase B: ResponseFuture polled once pre-handoff before endpoint insert.
            {
                let (addr, started_rx, _hold_tx) = spawn_hold_h2_server(&caller_rt);
                let owner_rt = new_owner_runtime();
                let (mut ch, tx) =
                    owner_rt.block_on(async { Channel::balance_channel::<usize>(16) });

                caller_rt.block_on(async {
                    ch.ready().await.unwrap();
                });
                let mut fut = ch.call(Request::new(Body::empty()));

                caller_rt.block_on(async {
                    assert!(poll_once(&mut fut).await.is_pending());
                });

                tx.try_send(Change::Insert(
                    1,
                    Endpoint::from_shared(format!("http://{addr}")).unwrap(),
                ))
                .unwrap();

                caller_rt.block_on(async {
                    tokio::time::timeout(Duration::from_secs(2), started_rx)
                        .await
                        .expect("server never received balanced request after insert")
                        .unwrap();
                });

                drop(ch);

                caller_rt.block_on(async {
                    tokio::time::timeout(Duration::from_millis(300), tx.closed())
                        .await
                        .expect("balance_channel tx.closed() stalled after pre-handoff poll");
                });

                drop(fut);
                drop(owner_rt);
            }
        }
    }
}
