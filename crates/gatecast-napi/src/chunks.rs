//! Streaming a body from JavaScript into Rust, with backpressure.
//!
//! # ⚠ The whole contract is in the return value
//!
//! `write()` returns a Promise that resolves only once the chunk has been
//! ACCEPTED by the consumer. A JavaScript caller that awaits it is throttled by
//! the upstream exactly as `req.pipe(upstream)` would throttle it; a caller that
//! fires writes without awaiting has reintroduced the unbounded queue, because
//! the channel stays bounded but the caller's own pending promises do not.
//!
//! So the usage is not optional:
//!
//! ```js
//! for await (const chunk of req) {
//!   await sink.write(chunk);   // ⚠ the await IS the backpressure
//! }
//! sink.finish();
//! ```
//!
//! An `for (const c of chunks) sink.write(c)` — no await — compiles, runs, and
//! reproduces the out-of-memory this exists to prevent.

use std::sync::Mutex;

use napi::bindgen_prelude::*;
use napi_derive::napi;

/// The JavaScript end of a chunk pipe.
#[napi]
pub struct ChunkSink {
    // ⚠ `Option`, because napi hands out `&self` and finishing must CONSUME the
    // sender — dropping it is what signals end-of-body. A sink that could not
    // be finished would leave the consumer waiting for a body that is complete.
    inner: Mutex<Option<gatecast_proxy::chunks::ChunkSink>>,
}

#[napi]
impl ChunkSink {
    /// Hand one chunk to the consumer, resolving when it has been accepted.
    #[napi]
    pub async fn write(&self, chunk: Buffer) -> Result<()> {
        let sender = {
            let guard = self.inner.lock().map_err(|_| Error::from_reason("sink poisoned"))?;
            match guard.as_ref() {
                Some(sink) => sink.clone(),
                None => return Err(Error::from_reason("write after finish")),
            }
        };
        // ⚠ The lock is RELEASED before awaiting. Holding a std Mutex across an
        // await would block the runtime thread for as long as the upstream is
        // slow — turning backpressure on one request into a stall for every
        // request sharing that thread.
        sender
            .write(bytes::Bytes::from(chunk.to_vec()))
            .await
            .map_err(|_| Error::from_reason("upstream closed"))
    }

    /// Signal end-of-body.
    ///
    /// Idempotent: a second call is a no-op rather than an error, because
    /// cleanup code that throws on a double call is how a tidy `finally` turns
    /// into a crash.
    #[napi]
    pub fn finish(&self) -> Result<()> {
        let mut guard = self.inner.lock().map_err(|_| Error::from_reason("sink poisoned"))?;
        guard.take();
        Ok(())
    }

    /// End the body as FAILED — the client hung up mid-upload.
    ///
    /// ⚠ Not `finish`. A body that merely stops is a body that COMPLETED as
    /// far as a chunked upstream request is concerned, and the backend would
    /// commit the truncated payload. Aborting makes the forwarder fail the
    /// request instead. Idempotent, like `finish`.
    #[napi]
    pub fn abort(&self) -> Result<()> {
        let mut guard = self.inner.lock().map_err(|_| Error::from_reason("sink poisoned"))?;
        if let Some(sink) = guard.take() {
            sink.abort();
        }
        Ok(())
    }

    /// Whether the consumer is still there, without waiting.
    #[napi(getter)]
    pub fn open(&self) -> bool {
        self.inner
            .lock()
            .ok()
            .and_then(|g| g.as_ref().map(|s| s.is_open()))
            .unwrap_or(false)
    }
}

impl ChunkSink {
    pub(crate) fn wrap(inner: gatecast_proxy::chunks::ChunkSink) -> Self {
        ChunkSink { inner: Mutex::new(Some(inner)) }
    }
}

/// A pipe whose consumer just collects — for proving the bridge from Node
/// without needing a live backend.
///
/// ⚠ Test scaffolding, and named so. It exists because the backpressure
/// contract is only observable from the JavaScript side: the Rust tests prove
/// the channel blocks, and this proves the PROMISE does.
#[napi]
pub struct ChunkProbe {
    received: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    release: tokio::sync::mpsc::UnboundedSender<()>,
}

#[napi]
impl ChunkProbe {
    /// Build a pipe whose consumer reads one chunk per `release()`.
    #[napi(factory)]
    pub fn create(depth: u32) -> ChunkProbe {
        let (sink, mut source) = gatecast_proxy::chunks::chunk_pipe(depth as usize);
        let received = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = std::sync::Arc::clone(&received);
        let (release, mut releases) = tokio::sync::mpsc::unbounded_channel::<()>();

        tokio::spawn(async move {
            // Deliberately consumes only when told to, so a JavaScript test can
            // hold the consumer still and watch the producer stop.
            while releases.recv().await.is_some() {
                if source.next().await.is_some() {
                    counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                } else {
                    break;
                }
            }
        });

        SINKS.lock().expect("sink registry").push(sink);
        ChunkProbe { received, release }
    }

    /// The sink for this probe.
    #[napi]
    pub fn sink(&self) -> Result<ChunkSink> {
        let sink = SINKS
            .lock()
            .map_err(|_| Error::from_reason("registry poisoned"))?
            .last()
            .cloned()
            .ok_or_else(|| Error::from_reason("no sink"))?;
        Ok(ChunkSink::wrap(sink))
    }

    /// Let the consumer take one more chunk.
    #[napi]
    pub fn release(&self) {
        let _ = self.release.send(());
    }

    /// How many chunks the consumer has taken.
    #[napi(getter)]
    pub fn received(&self) -> u32 {
        self.received.load(std::sync::atomic::Ordering::SeqCst) as u32
    }
}

static SINKS: Mutex<Vec<gatecast_proxy::chunks::ChunkSink>> = Mutex::new(Vec::new());
