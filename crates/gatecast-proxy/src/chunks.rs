//! Streaming a body across a runtime boundary, with backpressure.
//!
//! # Why this exists
//!
//! When the listener and the forwarder are in different runtimes, a request
//! body cannot be piped socket-to-socket. The alternative that preserves
//! streaming is to hand chunks across the boundary as they arrive — which works
//! and costs about 1.2µs per crossing (measured), so ~20µs for a 1 MiB body at
//! Node's 64 KiB default chunk size. Against a backend round trip of ~1ms that
//! is irrelevant.
//!
//! ⚠ **Throughput is not the hard part. Backpressure is.**
//!
//! `req.pipe(upstream)` in Node propagates backpressure for free: when the
//! write buffer fills, the read pauses. Across a boundary that is gone — the
//! producing runtime will happily read as fast as the client sends and hand
//! over chunks the consumer has not written yet. They pile up, and a slow
//! backend turns into the proxy holding the whole transfer in memory.
//!
//! That is the exact out-of-memory the streaming path exists to prevent, so the
//! primitive here is a BOUNDED channel rather than a queue with a limit checked
//! afterwards. `send` on a full channel does not fail and does not grow — it
//! WAITS, and that wait is the backpressure signal the producer must honour.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use bytes::Bytes;
use tokio::sync::mpsc;

/// How many chunks may be in flight across the boundary at once.
///
/// ⚠ Chunks, not bytes, because that is what the channel counts. At Node's
/// default 64 KiB chunk this is ~512 KiB in flight per request — enough to keep
/// a fast backend busy, small enough that a thousand concurrent slow requests
/// cannot exhaust a pod.
///
/// A depth of 1 would be correct but would serialise the crossing with the
/// upstream write, losing the overlap that makes streaming worth it.
pub const CHUNK_DEPTH: usize = 8;

#[derive(Debug, PartialEq, Eq)]
pub enum PipeError {
    /// The consumer is gone — the upstream connection closed or failed.
    ///
    /// ⚠ Distinct from "full". Full is a wait; closed is terminal, and a
    /// producer that treated them alike would spin forever on a dead peer.
    Closed,
}

/// The producing half: hand chunks across the boundary.
#[derive(Clone)]
pub struct ChunkSink {
    sender: mpsc::Sender<Bytes>,
    /// Set by [`ChunkSink::abort`], read by the consumer once the channel
    /// drains — see [`ChunkSource::aborted`].
    aborted: Arc<AtomicBool>,
}

/// The consuming half: read chunks and write them upstream.
pub struct ChunkSource {
    receiver: mpsc::Receiver<Bytes>,
    aborted: Arc<AtomicBool>,
}

/// Create a bounded pair.
pub fn chunk_pipe(depth: usize) -> (ChunkSink, ChunkSource) {
    let (sender, receiver) = mpsc::channel(depth.max(1));
    let aborted = Arc::new(AtomicBool::new(false));
    (
        ChunkSink { sender, aborted: Arc::clone(&aborted) },
        ChunkSource { receiver, aborted },
    )
}

impl ChunkSink {
    /// Hand one chunk over, waiting if the consumer is behind.
    ///
    /// ⚠ The await IS the backpressure. A caller that fires these without
    /// awaiting has reintroduced the unbounded queue this type exists to
    /// prevent — the channel stays bounded, but the caller's own pending
    /// futures do not.
    pub async fn write(&self, chunk: Bytes) -> Result<(), PipeError> {
        self.sender.send(chunk).await.map_err(|_| PipeError::Closed)
    }

    /// Whether the consumer is still there, without waiting.
    pub fn is_open(&self) -> bool {
        !self.sender.is_closed()
    }

    /// Signal end-of-body. Dropping does the same; this names the intent.
    pub fn finish(self) {
        drop(self);
    }

    /// End the body as FAILED, not complete.
    ///
    /// ⚠ The difference is the whole point. A producer that simply drops the
    /// sink — because the client hung up mid-upload — ends the channel exactly
    /// as `finish` does, and the consumer sees a body that stopped, which for
    /// a chunked upstream request means a body that COMPLETED. The backend
    /// would commit a truncated payload. Aborting marks the end as an error so
    /// [`PipeBody`] fails the upstream request instead.
    pub fn abort(self) {
        self.aborted.store(true, Ordering::SeqCst);
        drop(self);
    }
}

impl ChunkSource {
    /// The next chunk, or `None` once the producer has finished.
    pub async fn next(&mut self) -> Option<Bytes> {
        self.receiver.recv().await
    }

    /// Stop accepting. The producer's next `write` reports `Closed`.
    ///
    /// ⚠ Needed for the failing-upstream case: without it a producer keeps
    /// reading from the client and waiting on a consumer that will never drain,
    /// so the request hangs instead of failing.
    pub fn close(&mut self) {
        self.receiver.close();
    }

    /// Whether the producer ended the body with [`ChunkSink::abort`].
    /// Meaningful once [`ChunkSource::next`] has returned `None`.
    pub fn aborted(&self) -> bool {
        self.aborted.load(Ordering::SeqCst)
    }

    /// The poll form of [`ChunkSource::next`], for a `Body` implementation.
    pub fn poll_next(&mut self, cx: &mut std::task::Context<'_>) -> std::task::Poll<Option<Bytes>> {
        self.receiver.poll_recv(cx)
    }
}

/// A request body fed through a chunk pipe — what the forwarder sends upstream
/// when the bytes are produced in another runtime.
///
/// ⚠ An abort becomes an ERROR frame, so hyper fails the upstream request
/// rather than finishing it. Buffered chunks that arrived before the abort
/// are still delivered first; the error follows them.
pub struct PipeBody {
    source: ChunkSource,
    /// The producer's declared length, when it knows one. Reported through
    /// `size_hint` so hyper sends `Content-Length` instead of chunked
    /// transfer-encoding — what the client sent, forwarded as sent.
    declared: Option<u64>,
}

impl PipeBody {
    pub fn new(source: ChunkSource, declared_len: Option<u64>) -> Self {
        PipeBody { source, declared: declared_len }
    }
}

impl http_body::Body for PipeBody {
    type Data = Bytes;
    type Error = crate::UpstreamError;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<http_body::Frame<Bytes>, Self::Error>>> {
        match self.source.poll_next(cx) {
            std::task::Poll::Ready(Some(chunk)) => {
                std::task::Poll::Ready(Some(Ok(http_body::Frame::data(chunk))))
            }
            std::task::Poll::Ready(None) => {
                if self.source.aborted() {
                    std::task::Poll::Ready(Some(Err(crate::UpstreamError(
                        "request body aborted by the producer".into(),
                    ))))
                } else {
                    std::task::Poll::Ready(None)
                }
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }

    /// ⚠ A declared length of ZERO is "no body", and hyper must know it up
    /// front: a body it believes is present but unsized is sent chunked, so a
    /// plain GET forwarded through the pipe would arrive at the backend with
    /// `Transfer-Encoding: chunked` — which the Node forwarder never adds.
    fn is_end_stream(&self) -> bool {
        self.declared == Some(0)
    }

    fn size_hint(&self) -> http_body::SizeHint {
        match self.declared {
            Some(len) => http_body::SizeHint::with_exact(len),
            None => http_body::SizeHint::default(),
        }
    }
}
