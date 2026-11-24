//! Which requests may cross to the buffering HTTP/3 client.
//!
//! ⚠ Every case is duplicated in `gatecast/test/http3-eligible.test.ts`.
//! A false negative costs a request the HTTP/3 path — invisible. A false
//! positive BREAKS an endpoint. The doubt goes one way, on both engines.
#![allow(non_snake_case)]

use gatecast_core::h3eligible::{ineligible, MAX_BODY_BYTES};
use http::{HeaderMap, HeaderValue, Method};

fn headers(pairs: &[(&str, &str)]) -> HeaderMap {
    let mut map = HeaderMap::new();
    for (name, value) in pairs {
        map.append(
            http::header::HeaderName::from_bytes(name.as_bytes()).expect("name"),
            HeaderValue::from_str(value).expect("value"),
        );
    }
    map
}

#[test]
fn allows_an_ordinary_request() {
    assert_eq!(ineligible(&Method::GET, &headers(&[("accept", "application/json")]), false), None);
    assert_eq!(ineligible(&Method::POST, &headers(&[("content-length", "512")]), false), None);
}

#[test]
fn refuses_a_request_asking_for_an_EVENT_STREAM() {
    // The bug this exists for: the client waits for a whole response body, and
    // an SSE response never finishes — so the request dies on the timeout and
    // the endpoint stops working rather than degrading.
    assert!(ineligible(&Method::GET, &headers(&[("accept", "text/event-stream")]), false).is_some());
    // Real browsers send a list.
    assert!(ineligible(&Method::GET, &headers(&[("accept", "text/event-stream, */*;q=0.1")]), false).is_some());
    // Case is not the client's problem.
    assert!(ineligible(&Method::GET, &headers(&[("accept", "TEXT/EVENT-STREAM")]), false).is_some());
}

#[test]
fn refuses_a_realtime_route_outright() {
    assert_eq!(ineligible(&Method::GET, &HeaderMap::new(), true), Some("realtime route"));
}

#[test]
fn refuses_a_connection_upgrade() {
    assert!(ineligible(&Method::GET, &headers(&[("upgrade", "websocket")]), false).is_some());
}

#[test]
fn refuses_a_CHUNKED_body_whose_size_cannot_be_known() {
    assert!(ineligible(&Method::POST, &headers(&[("transfer-encoding", "chunked")]), false).is_some());
    assert!(ineligible(&Method::POST, &headers(&[("transfer-encoding", "gzip, chunked")]), false).is_some());
}

#[test]
fn refuses_a_body_too_large_to_hold_in_memory_twice() {
    let over = (MAX_BODY_BYTES + 1).to_string();
    assert!(ineligible(&Method::POST, &headers(&[("content-length", &over)]), false).is_some());
    // Exactly at the limit is allowed — a maximum, not a fence.
    let at = MAX_BODY_BYTES.to_string();
    assert_eq!(ineligible(&Method::POST, &headers(&[("content-length", &at)]), false), None);
}

#[test]
fn refuses_an_UNREADABLE_content_length_rather_than_ignoring_it() {
    // Treating a malformed length as "no length" would send exactly the request
    // whose size could not be established down the path that must buffer it.
    for bad in ["abc", "-1", "", "  "] {
        assert!(
            ineligible(&Method::POST, &headers(&[("content-length", bad)]), false).is_some(),
            "content-length: {bad:?} should be refused",
        );
    }
}

#[test]
fn takes_the_UNION_of_a_repeated_header_not_the_first_value() {
    // A repeated header is a SET. This ORDERING is the one that distinguishes
    // the two readings; the reverse passes either way.
    assert!(ineligible(
        &Method::GET,
        &headers(&[("accept", "application/json"), ("accept", "text/event-stream")]),
        false,
    )
    .is_some());
    assert!(ineligible(
        &Method::POST,
        &headers(&[("transfer-encoding", "gzip"), ("transfer-encoding", "chunked")]),
        false,
    )
    .is_some());
}

#[test]
fn REFUSES_a_repeated_content_length_instead_of_picking_one() {
    // Two lengths for one body is a request-smuggling signature.
    assert_eq!(
        ineligible(
            &Method::POST,
            &headers(&[("content-length", "10"), ("content-length", "20")]),
            false,
        ),
        Some("repeated content-length"),
    );
}

#[test]
fn returns_a_REASON_not_a_bool() {
    let reason = ineligible(&Method::GET, &headers(&[("accept", "text/event-stream")]), false);
    assert!(reason.is_some_and(|r| !r.is_empty()));
}
