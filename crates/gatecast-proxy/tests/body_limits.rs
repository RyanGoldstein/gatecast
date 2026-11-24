//! Control endpoints must not buffer an unbounded body.
//!
//! ⚠ These paths COLLECT, unlike proxied traffic which streams. On the callback
//! surface the caller is a BACKEND, so a bug upstream — a retry loop, a runaway
//! payload — becomes an out-of-memory in the proxy rather than an error in the
//! thing that caused it.
#![allow(non_snake_case)]

mod common;

use gatecast_proxy::MAX_CONTROL_BODY_BYTES;

#[test]
fn the_limit_is_stated_in_BYTES_and_is_sane() {
    // Far above any real control message, far below a file upload.
    assert_eq!(MAX_CONTROL_BODY_BYTES, 1024 * 1024);
}

#[tokio::test]
async fn a_body_over_the_limit_is_REFUSED_with_413() {
    let (addr, _seen) = common::start_publish_proxy().await;

    // ⚠ `callback`, because that is what the native proxy actually implements —
    // `publish` answers 501 here and the first version of this test read that
    // as the limit failing. The body is collected BEFORE the signature is
    // checked, so an oversized payload is refused without the caller needing a
    // valid signature: that ordering is the point, since an attacker does not
    // have one either.
    let oversized = vec![b'x'; (MAX_CONTROL_BODY_BYTES + 1024) as usize];
    // The proxy answers 413 WITHOUT reading the rest and closes; under load the
    // test client can still be writing and see the reset first (status 0).
    // That is the client losing a race, not the proxy accepting the body, so a
    // reset is retried — the assertion still requires a real 413.
    let mut status = 0;
    for _ in 0..3 {
        status = common::post(addr, "/_proxy/callback/conn-1/sig-1", oversized.clone()).await;
        if status != 0 {
            break;
        }
    }

    // 413, not 500 and not a silent truncation: the caller must learn its
    // payload was rejected, and which limit it hit.
    assert_eq!(status, 413);
}

#[tokio::test]
async fn a_body_UNDER_the_limit_is_served_normally() {
    let (addr, _seen) = common::start_publish_proxy().await;
    let ordinary = vec![b'x'; 1024];
    let status = common::post(addr, "/_proxy/callback/conn-1/sig-1", ordinary).await;
    assert_ne!(status, 413, "an ordinary control message must not be refused");
}

#[tokio::test]
async fn a_LYING_content_length_does_not_get_past_the_limit() {
    // The hint comes from `Content-Length`, which the caller controls and may
    // omit entirely. Trusting it alone would make the limit optional for anyone
    // who wanted it to be — so the read is bounded as well as the hint checked.
    let (addr, _seen) = common::start_publish_proxy().await;
    let oversized = vec![b'x'; (MAX_CONTROL_BODY_BYTES + 1024) as usize];
    let status = common::post_chunked(addr, "/_proxy/callback/conn-1/sig-1", oversized).await;
    assert_eq!(status, 413, "a chunked body must still be bounded");
}

