//! Streaming across a runtime boundary — and the backpressure that makes it safe.
//!
//! ⚠ Almost every test here is about the PRODUCER BEING MADE TO WAIT. Throughput
//! is not the risk: ~1.2µs per crossing is irrelevant next to a backend round
//! trip. The risk is a producer that reads from the client faster than the
//! consumer writes upstream, which turns a slow backend into the proxy holding
//! the whole transfer in memory — the exact out-of-memory the streaming path
//! exists to prevent.
#![allow(non_snake_case)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use gatecast_proxy::chunks::{chunk_pipe, PipeError, CHUNK_DEPTH};

fn chunk(n: usize) -> Bytes {
    Bytes::from(vec![b'x'; n])
}

#[tokio::test]
async fn chunks_arrive_IN_ORDER() {
    let (sink, mut source) = chunk_pipe(CHUNK_DEPTH);

    tokio::spawn(async move {
        for i in 0..5u8 {
            sink.write(Bytes::from(vec![i])).await.expect("write");
        }
    });

    let mut seen = Vec::new();
    while let Some(bytes) = source.next().await {
        seen.push(bytes[0]);
    }
    // A body reassembled out of order is corruption, not slowness.
    assert_eq!(seen, vec![0, 1, 2, 3, 4]);
}

#[tokio::test]
async fn a_SLOW_consumer_BLOCKS_the_producer() {
    // THE test. Without this the channel is just a queue and a slow backend
    // means unbounded memory.
    let (sink, mut source) = chunk_pipe(2);
    let written = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&written);

    let producer = tokio::spawn(async move {
        for _ in 0..10 {
            sink.write(chunk(16)).await.expect("write");
            counter.fetch_add(1, Ordering::SeqCst);
        }
    });

    // Let the producer run with NOBODY reading.
    tokio::time::sleep(Duration::from_millis(50)).await;

    // ⚠ It must have stopped. With a depth-2 channel it can hand over 2 chunks
    // and buffer at most one more in the send slot — never all 10. An
    // unbounded queue would show 10 here, and that number is the memory a
    // slow backend costs.
    let stalled = written.load(Ordering::SeqCst);
    assert!(stalled < 10, "producer wrote {stalled}/10 with no consumer — it is not being held back");

    // Draining lets it finish, which proves it was WAITING rather than failing.
    let mut count = 0;
    while source.next().await.is_some() {
        count += 1;
    }
    producer.await.expect("producer");
    assert_eq!(count, 10, "every chunk must arrive once the consumer catches up");
}

#[tokio::test]
async fn a_FAST_consumer_never_stalls_the_producer() {
    // The other half: backpressure must not cost anything when nobody is slow.
    let (sink, mut source) = chunk_pipe(CHUNK_DEPTH);
    let drained = tokio::spawn(async move {
        let mut n = 0;
        while source.next().await.is_some() {
            n += 1;
        }
        n
    });

    let started = std::time::Instant::now();
    for _ in 0..200 {
        sink.write(chunk(1024)).await.expect("write");
    }
    sink.finish();

    assert_eq!(drained.await.expect("drain"), 200);
    assert!(started.elapsed() < Duration::from_secs(2), "took {:?}", started.elapsed());
}

#[tokio::test]
async fn a_CLOSED_consumer_fails_the_producer_rather_than_hanging() {
    // The failing-upstream case. Without this the producer keeps reading from
    // the client and waiting on a consumer that will never drain, so the
    // request hangs instead of failing — and a hung request holds a connection
    // and a socket until something times out.
    let (sink, mut source) = chunk_pipe(1);
    source.close();
    drop(source);

    // Some writes may land in the buffer; the point is that it ENDS.
    let mut outcome = Ok(());
    for _ in 0..4 {
        outcome = sink.write(chunk(8)).await;
        if outcome.is_err() {
            break;
        }
    }
    assert_eq!(outcome, Err(PipeError::Closed));
}

#[tokio::test]
async fn Closed_is_DISTINCT_from_full() {
    // A producer that treated them alike would spin forever on a dead peer.
    // Full is a wait; closed is terminal.
    let (sink, source) = chunk_pipe(1);
    assert!(sink.is_open());
    drop(source);
    assert!(!sink.is_open());
    assert_eq!(sink.write(chunk(1)).await, Err(PipeError::Closed));
}

#[tokio::test]
async fn finishing_ENDS_the_consumer_loop() {
    // Without an end signal the consumer waits forever for a body that is
    // already complete — the response never starts.
    let (sink, mut source) = chunk_pipe(CHUNK_DEPTH);
    sink.write(chunk(4)).await.expect("write");
    sink.finish();

    assert!(source.next().await.is_some());
    assert!(source.next().await.is_none(), "finish must end the stream");
}

#[tokio::test]
async fn a_zero_depth_is_treated_as_ONE_not_as_unbounded() {
    // ⚠ `mpsc::channel(0)` panics, and a caller passing 0 means "no buffering",
    // not "no limit". Reading it as unbounded would silently remove the
    // protection at exactly the call site that asked for the most of it.
    let (sink, mut source) = chunk_pipe(0);
    let handle = tokio::spawn(async move { sink.write(chunk(2)).await });
    assert!(source.next().await.is_some());
    handle.await.expect("task").expect("write");
}

// ── abort: ending a body as FAILED, not complete ────────────────────────────

use gatecast_proxy::chunks::PipeBody;
use http_body_util::BodyExt;

#[tokio::test]
async fn a_FINISHED_pipe_is_a_complete_body() {
    let (sink, source) = chunk_pipe(CHUNK_DEPTH);
    tokio::spawn(async move {
        sink.write(chunk(3)).await.expect("write");
        sink.finish();
    });
    let collected = PipeBody::new(source, None).collect().await.expect("complete body");
    assert_eq!(collected.to_bytes().len(), 3);
}

#[tokio::test]
async fn an_ABORTED_pipe_FAILS_the_body_after_delivering_what_arrived() {
    // ⚠ The hazard this pins: a producer that vanishes mid-upload must not
    // look like one that finished. Dropping the sink ends the channel exactly
    // as `finish` does; only `abort` marks the difference — and a chunked
    // upstream request whose body merely stopped would be COMMITTED by the
    // backend as a complete payload.
    let (sink, source) = chunk_pipe(CHUNK_DEPTH);
    tokio::spawn(async move {
        sink.write(chunk(3)).await.expect("write");
        sink.abort();
    });
    let mut body = PipeBody::new(source, None);
    let first = body.frame().await.expect("a frame").expect("the delivered chunk");
    assert_eq!(first.into_data().expect("data").len(), 3);
    let second = body.frame().await.expect("a frame");
    assert!(second.is_err(), "the abort must surface as an ERROR, not as end-of-body");
}

#[tokio::test]
async fn a_DROPPED_sink_without_abort_still_ends_cleanly() {
    // The counterpart: an ordinary drop is `finish`. Only an explicit abort
    // fails the body, so a producer that forgets `finish` does not fail every
    // upload.
    let (sink, source) = chunk_pipe(CHUNK_DEPTH);
    drop(sink);
    let collected = PipeBody::new(source, None).collect().await;
    assert!(collected.is_ok());
}

#[tokio::test]
async fn a_declared_length_is_reported_EXACTLY_so_hyper_sends_content_length() {
    use http_body::Body as _;
    let (_sink, source) = chunk_pipe(CHUNK_DEPTH);
    let body = PipeBody::new(source, Some(42));
    assert_eq!(body.size_hint().exact(), Some(42));
    let (_sink, source) = chunk_pipe(CHUNK_DEPTH);
    assert_eq!(PipeBody::new(source, None).size_hint().exact(), None);
}

#[tokio::test]
async fn a_declared_ZERO_is_end_of_stream_up_front_so_a_bodiless_request_is_not_sent_chunked() {
    use http_body::Body as _;
    // ⚠ hyper decides the request's framing from `is_end_stream()` BEFORE
    // polling: a body it believes is present but unsized goes out chunked.
    // hyper special-cases GET, and nothing else — a bodiless DELETE through
    // the pipe arrived at the backend with `Transfer-Encoding: chunked`
    // until the declared zero said "no body" here.
    let (_sink, source) = chunk_pipe(CHUNK_DEPTH);
    assert!(PipeBody::new(source, Some(0)).is_end_stream());
    let (_sink, source) = chunk_pipe(CHUNK_DEPTH);
    assert!(!PipeBody::new(source, None).is_end_stream());
    let (_sink, source) = chunk_pipe(CHUNK_DEPTH);
    assert!(!PipeBody::new(source, Some(1)).is_end_stream());
}
