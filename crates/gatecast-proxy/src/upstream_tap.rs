//! `logUpstream`'s tap: the backend's body passes to the client unchanged,
//! its first bytes are kept, and the line (`gatecast_core::upstream_log::line`)
//! is written once the body ends — or once it is dropped, when the client goes
//! away first. ⇄ TypeScript `tapUpstreamBody`.

use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::Bytes;
use http_body::{Body, Frame, SizeHint};
use http_body_util::BodyExt;

use crate::ProxyBody;

/// What the line says besides the body, known when the answer's head arrives.
pub struct Pending {
    pub at: u64,
    pub route: String,
    pub method: String,
    pub path: String,
    pub status: u16,
    pub upstream: String,
    pub request_headers: Vec<(String, String)>,
    pub response_headers: Vec<(String, String)>,
}

/// Milliseconds since the epoch.
pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

struct Tapped {
    inner: ProxyBody,
    keep: usize,
    kept: Vec<u8>,
    length: u64,
    pending: Option<Pending>,
}

impl Tapped {
    fn report(&mut self) {
        let Some(p) = self.pending.take() else { return };
        gatecast_core::dp_warn!(
            "{}",
            gatecast_core::upstream_log::line(&gatecast_core::upstream_log::Capture {
                prefix: "gatecast-proxy",
                at: p.at,
                route: &p.route,
                method: &p.method,
                path: &p.path,
                status: p.status,
                upstream: Some(&p.upstream),
                request_headers: &p.request_headers,
                response_headers: &p.response_headers,
                body: &self.kept,
                body_length: self.length,
            })
        );
    }
}

impl Body for Tapped {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, hyper::Error>>> {
        let this = &mut *self;
        match Pin::new(&mut this.inner).poll_frame(cx) {
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(data) = frame.data_ref() {
                    this.length += data.len() as u64;
                    let room = this.keep.saturating_sub(this.kept.len());
                    this.kept.extend_from_slice(&data[..room.min(data.len())]);
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(None) => {
                this.report();
                Poll::Ready(None)
            }
            other => other,
        }
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

impl Drop for Tapped {
    fn drop(&mut self) {
        self.report();
    }
}

/// `body`, tapped: the line is written once, with the first `keep` bytes.
pub fn tap(body: ProxyBody, keep: usize, pending: Pending) -> ProxyBody {
    Tapped { inner: body, keep, kept: Vec::new(), length: 0, pending: Some(pending) }.boxed()
}
