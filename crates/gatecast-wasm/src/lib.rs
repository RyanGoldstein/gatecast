//! `gatecast-core` compiled to WebAssembly.
//!
//! # ⚠ MEASURED, AND IT DOES NOT PAY. NOT WIRED INTO THE PIPELINE.
//!
//! This crate exists as evidence, not as a component. Three measurements, each
//! testing a different hypothesis about how WASM could win, and all three lost
//! to plain JavaScript:
//!
//! ```text
//!   per-call glob match          JS 21 ns    WASM 243 ns          12x slower
//!   fan-out, string results      JS 14 µs    WASM 121 µs  (n=1000) 8x slower
//!   fan-out, packed u32 results  JS 14 µs    WASM 266 µs  (n=1000) 20x slower
//! ```
//!
//! The reasoning that led here, and why it was wrong:
//!
//! 1. **"A crossing costs 243ns, so amortise it over bulk work."** That is why
//!    this module owns the subscription index and answers `recipients(topic)`
//!    in one call rather than exporting `topic_match` for the host to call N
//!    times. It did not help: the cost grew WITH the batch, not against it.
//! 2. **"The answer must be marshalled too."** True, and the reason the third
//!    row exists — packed `u32` indices instead of joined strings. It made
//!    things worse, because the index lookup this crate did was O(n²). Fixing
//!    that would close some of the gap, not all of it.
//! 3. **The real reason, which neither optimisation touches:** per match, WASM
//!    is simply slower than V8's JIT. The first row has no marshalling to blame
//!    and no batching to help — 21ns against 243ns for the same algorithm —
//!    and V8 compiles hot string matching to native code with no sandbox
//!    bounds checks. WASM is not native speed; it is portable sandboxed
//!    bytecode.
//!
//! ⚠ So `'wasm'` is deliberately absent from `STAGE_IMPLEMENTED`. Wiring it
//! would let somebody select an engine that is measurably slower, which is a
//! worse failure than not offering it.
//!
//! **What this crate is still good for:** it proves `gatecast-core`'s pure modules
//! compile to wasm32 and stay behaviour-identical — the benchmark verified
//! identical recipient sets at every subscription count — so if a future
//! workload appears whose per-item work is large enough to beat V8, the path is
//! open and the `oidc` feature gate that made it possible is already in place.
//!
//! ## The ABI
//!
//! Hand-rolled, no `wasm-bindgen`: the host writes UTF-8 into a fixed buffer
//! and passes lengths. That keeps the boundary as cheap as it can be and adds
//! no build-time dependency on a JavaScript toolchain — but it is why every
//! entry point below is `unsafe` and why the buffer size is checked on the host
//! side too.

use gatecast_core::fanout::{recipients, SubscriptionIndex};

/// Scratch space for strings crossing the boundary.
///
/// ⚠ 64 KiB, and the host must not exceed it. A topic or pattern longer than
/// this is refused rather than truncated: a truncated pattern would match the
/// wrong things silently, which is worse than an error.
const BUFFER: usize = 64 * 1024;

static mut SCRATCH: [u8; BUFFER] = [0; BUFFER];
static mut INDEX: Option<SubscriptionIndex> = None;
/// Where `recipients` leaves its answer for the host to read.
static mut RESULT: Vec<u8> = Vec::new();

fn index() -> &'static mut SubscriptionIndex {
    // Safe in this runtime: WASM is single-threaded and the host calls these
    // sequentially. Stated rather than assumed, because it is the reason a
    // `static mut` is tolerable here and would not be in `gatecast-core`.
    unsafe {
        let slot = &mut *core::ptr::addr_of_mut!(INDEX);
        slot.get_or_insert_with(SubscriptionIndex::new)
    }
}

unsafe fn scratch(offset: usize, len: usize) -> &'static str {
    let base = core::ptr::addr_of!(SCRATCH) as *const u8;
    core::str::from_utf8_unchecked(core::slice::from_raw_parts(base.add(offset), len))
}

/// Where the host writes its arguments.
#[no_mangle]
pub extern "C" fn buffer_ptr() -> *mut u8 {
    core::ptr::addr_of_mut!(SCRATCH) as *mut u8
}

/// How much it may write.
#[no_mangle]
pub extern "C" fn buffer_len() -> usize {
    BUFFER
}

/// `SCRATCH[0..id_len]` is the connection id, then the pattern.
#[no_mangle]
pub extern "C" fn subscribe(id_len: usize, pattern_len: usize) {
    if id_len + pattern_len > BUFFER {
        return;
    }
    let (id, pattern) = unsafe { (scratch(0, id_len), scratch(id_len, pattern_len)) };
    index().add(id, pattern);
}

#[no_mangle]
pub extern "C" fn unsubscribe(id_len: usize, pattern_len: usize) {
    if id_len + pattern_len > BUFFER {
        return;
    }
    let (id, pattern) = unsafe { (scratch(0, id_len), scratch(id_len, pattern_len)) };
    index().remove(id, pattern);
}

/// Drop a connection and everything it was subscribed to.
///
/// ⚠ One call, not one per subscription — a disconnect must not cost a crossing
/// per pattern the client happened to hold.
#[no_mangle]
pub extern "C" fn remove_connection(id_len: usize) {
    if id_len > BUFFER {
        return;
    }
    let id = unsafe { scratch(0, id_len) };
    index().remove_connection(id);
}

/// Match one topic against EVERY subscription, in one crossing.
///
/// ⚠ This is the whole point of the module. Returns the byte length of a
/// newline-separated list of connection ids, left in `result_ptr()`.
///
/// `sender_len` excludes the publisher from its own message; `0` excludes
/// nobody. The sender follows the topic in the buffer.
#[no_mangle]
pub extern "C" fn find_recipients(topic_len: usize, sender_len: usize) -> usize {
    if topic_len + sender_len > BUFFER {
        return 0;
    }
    let topic = unsafe { scratch(0, topic_len) };
    let sender = if sender_len == 0 {
        None
    } else {
        Some(unsafe { scratch(topic_len, sender_len) })
    };

    let found = recipients(index(), topic, sender);
    let joined = found.join("\n");
    unsafe {
        let out = &mut *core::ptr::addr_of_mut!(RESULT);
        out.clear();
        out.extend_from_slice(joined.as_bytes());
        out.len()
    }
}

/// Where the last `find_recipients` answer lives.
#[no_mangle]
pub extern "C" fn result_ptr() -> *const u8 {
    unsafe { (*core::ptr::addr_of!(RESULT)).as_ptr() }
}

/// How many subscriptions are held. For assertions and diagnostics.
#[no_mangle]
pub extern "C" fn subscription_count() -> usize {
    index().len()
}

/// Forget everything. Used between test runs.
#[no_mangle]
pub extern "C" fn reset() {
    unsafe {
        *core::ptr::addr_of_mut!(INDEX) = Some(SubscriptionIndex::new());
    }
}
