//! Calling JavaScript hooks from Rust — and the measurement that says not to.
//!
//! A Rust listener serving JavaScript route hooks has to re-enter the Node event
//! loop for every hook a matched route declares. `ThreadsafeFunction` is the
//! mechanism, and this exposes it so its cost can be measured rather than
//! assumed. Two earlier assumptions in this port turned out backwards — per-call
//! napi marshalling lost to a JavaScript regex cache, and a "slow" fan-out was an
//! O(N) scan no language change would have fixed — so the number came first.
//!
//! ## ⚠ The number, measured 2026-09-23 (Node 24.4.1, darwin/arm64, 20k iters)
//!
//! ```text
//!   plain async JS hook call                       81 ns   ← the floor
//!   globMatch (sync napi, no event-loop crossing)  1.18 µs
//!   HookBridge.invoke, awaited from JS            26.21 µs
//!   HookBridge loop driven inside Rust            11.53 µs
//!
//!   the ENTIRE JavaScript per-request pipeline    ~0.9 µs
//!   (route match + resolve + path filter + auth paths + origin)
//! ```
//!
//! **One crossing costs 13–29x the whole per-request pipeline**, and ~300x what
//! calling the same hook from JavaScript costs. Payload size barely moves it
//! (200 B → 8 KB adds ~5 µs), so the cost is the event-loop round trip, not
//! marshalling — which means it cannot be optimised away by sending less.
//!
//! ## What that decides
//!
//! **Per-hook delegation is not viable.** A Rust listener calling JavaScript
//! hooks per request would be slower than letting Node serve the request. So
//! `Decision::Delegate` stays WHOLE-REQUEST delegation: a route with hooks is
//! served entirely by the JavaScript pipeline, in one handoff, rather than
//! bounced across the boundary once per hook. That is what `Route::js_only`
//! already does, and this measurement is why it stays that way.
//!
//! This type is therefore an **instrument, not a request-path mechanism** —
//! kept so the number can be taken again after a Node or napi-rs upgrade, since
//! the conclusion is only as durable as the measurement behind it.
//!
//! ## ⚠ A live bridge holds the Node event loop open
//!
//! A `ThreadsafeFunction` is a libuv handle, and a referenced handle keeps the
//! loop alive: a process that builds a bridge never exits on its own, however
//! finished it is. Found the same way as the abort — by using it. Call
//! [`HookBridge::release`] when done. Had this been built into a request path
//! it would have meant no graceful drain and a SIGTERM deploy hanging until
//! something killed it.

use napi::bindgen_prelude::*;
use napi::threadsafe_function::{ErrorStrategy, ThreadsafeFunction};
use napi_derive::napi;

/// What a hook may return: a string, or a promise of one.
///
/// ⚠ `Promise` is not a convenience. Every hook in this proxy is declared
/// `void | Promise<void>`, so an async hook is the NORMAL case — and a
/// `ThreadsafeFunction<String>` handed a promise cannot convert it and
/// **aborts the process**, not the request:
///
/// ```text
/// FATAL ERROR: Failed to convert return value in ThreadsafeFunction callback
/// into Rust value: StringExpected, Failed to convert `Object {}` into `String`
/// ```
///
/// That is the worst available failure mode — the whole proxy dies, taking every
/// other connection with it — and it fired on the first real call this type ever
/// received. `Either` is what makes both shapes representable.
type HookReply = Either<String, Promise<String>>;

/// A JavaScript hook callable from any Rust thread.
#[napi]
pub struct HookBridge {
    tsfn: ThreadsafeFunction<String, ErrorStrategy::Fatal>,
}

#[napi]
impl HookBridge {
    /// Wrap a JavaScript function so Rust threads can call it.
    ///
    /// The queue is unbounded (`0`). A bounded queue would apply backpressure to
    /// the listener, which is the right thing for a request path — but since the
    /// measurement above rules this out as a request path, an honest unbounded
    /// queue beats a cap chosen for a design that is not being built.
    #[napi(constructor)]
    pub fn new(callback: JsFunction) -> Result<Self> {
        let tsfn = callback.create_threadsafe_function(
            0,
            |ctx: napi::threadsafe_function::ThreadSafeCallContext<String>| Ok(vec![ctx.value]),
        )?;
        Ok(HookBridge { tsfn })
    }

    /// Call the hook and await what it returns.
    ///
    /// This is the whole crossing: marshal the payload, queue onto the event
    /// loop, run the JavaScript, await a promise if it returned one, and marshal
    /// the result back.
    #[napi]
    pub async fn invoke(&self, payload: String) -> Result<String> {
        let reply: HookReply = self.tsfn.call_async(payload).await?;
        resolve(reply).await
    }

    /// Stop keeping the Node event loop alive.
    ///
    /// ⚠ Not optional if the process is expected to exit. A bridge is a libuv
    /// handle; while it is referenced, Node has outstanding work by definition
    /// and will not shut down no matter what the program has finished doing.
    /// Un-referencing is safe here because an in-flight `invoke` is held by its
    /// own async work handle, not by this one.
    #[napi]
    pub fn release(&mut self, env: Env) -> Result<()> {
        self.tsfn.unref(&env)
    }

    /// Call the hook `iterations` times and return the nanoseconds per call.
    ///
    /// Sequential on purpose: it measures the LATENCY of one crossing, which is
    /// what a request-path hook would pay, not the throughput a batch would get.
    #[napi]
    pub async fn benchmark(&self, payload: String, iterations: u32) -> Result<f64> {
        let started = std::time::Instant::now();
        for _ in 0..iterations {
            let reply: HookReply = self.tsfn.call_async(payload.clone()).await?;
            let _ = resolve(reply).await?;
        }
        let elapsed = started.elapsed().as_nanos() as f64;
        Ok(elapsed / f64::from(iterations.max(1)))
    }
}

/// Await the promise if there was one.
///
/// ⚠ The await is NOT optional for correctness of the measurement either: a
/// version that returned as soon as the promise existed would time how long it
/// takes to *start* the hook, and report a number several times too good.
async fn resolve(reply: HookReply) -> Result<String> {
    match reply {
        Either::A(value) => Ok(value),
        Either::B(promise) => promise.await,
    }
}
