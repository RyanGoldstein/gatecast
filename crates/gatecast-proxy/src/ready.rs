//! `<prefix>/ready` — TypeScript's `src/ready.ts`: can this process proxy right
//! now, and is it staying?
//!
//! A real request, not a port check: an echo backend bound to 127.0.0.1 on an
//! ephemeral port (reachable from this process only) gets a random nonce
//! through the upstream client every proxied request uses, and the probe is 200
//! only when the nonce comes back in time. Nothing outside the process is
//! involved — a backend that is down must not take every pod out of rotation.
//!
//! ⚠ Drain-aware: once a drain begins it answers 503 while the listener keeps
//! serving through its pre-stop window, so a load balancer stops sending new
//! connections before accepting stops.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::OnceLock;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Empty, Full};
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::{TokioExecutor, TokioIo};

/// The longest a probe waits for its echo. ⇄ TypeScript `READY_TIMEOUT_MS`.
pub const READY_TIMEOUT: Duration = Duration::from_secs(1);
/// The header the nonce travels in. ⇄ TypeScript `READY_NONCE_HEADER`.
pub const READY_NONCE_HEADER: &str = "x-gatecast-ready";

/// Why a probe is not ready — the `reason` in the answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotReady {
    Draining,
    NotStarted,
    EchoFailed,
    EchoMismatch,
}

impl NotReady {
    pub fn as_str(self) -> &'static str {
        match self {
            NotReady::Draining => "draining",
            NotReady::NotStarted => "not-started",
            NotReady::EchoFailed => "echo-failed",
            NotReady::EchoMismatch => "echo-mismatch",
        }
    }
}

/// The readiness state: the echo backend's address and the drain flag.
#[derive(Debug, Default)]
pub struct Ready {
    draining: AtomicBool,
    echo: OnceLock<SocketAddr>,
}

impl Ready {
    /// From now on every probe answers draining. Not reversible.
    pub fn drain(&self) {
        self.draining.store(true, Ordering::SeqCst);
    }

    pub fn draining(&self) -> bool {
        self.draining.load(Ordering::SeqCst)
    }

    /// Start the echo backend once (127.0.0.1, ephemeral port). Later calls do nothing.
    pub async fn start_echo(&self) -> std::io::Result<()> {
        if self.echo.get().is_some() {
            return Ok(());
        }
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await?;
        let address = listener.local_addr()?;
        if self.echo.set(address).is_err() {
            return Ok(());
        }
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else { continue };
                tokio::spawn(async move {
                    let service = hyper::service::service_fn(|req: Request<hyper::body::Incoming>| async move {
                        let nonce = req.headers().get(READY_NONCE_HEADER).map(|v| Bytes::copy_from_slice(v.as_bytes())).unwrap_or_default();
                        Ok::<_, std::convert::Infallible>(
                            Response::builder()
                                .status(StatusCode::OK)
                                .header("content-type", "text/plain")
                                .header("cache-control", "no-store")
                                .body(Full::new(nonce))
                                .expect("echo response builds"),
                        )
                    });
                    let _ = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new())
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        Ok(())
    }

    /// One probe, through `client` — the proxy's upstream client.
    pub async fn probe(&self, client: &crate::HttpClient) -> Result<(), NotReady> {
        if self.draining() {
            return Err(NotReady::Draining);
        }
        let Some(address) = self.echo.get() else { return Err(NotReady::NotStarted) };
        let nonce: String = gatecast_core::messaging::random_bytes::<16>().iter().map(|b| format!("{b:02x}")).collect();
        let request = Request::builder()
            .method("GET")
            .uri(format!("http://{address}/"))
            .header(READY_NONCE_HEADER, &nonce)
            .body(Empty::<Bytes>::new().map_err(|never| match never {}).boxed())
            .expect("probe request builds");
        let answered = tokio::time::timeout(READY_TIMEOUT, async {
            let response = client.request(request).await.map_err(|_| NotReady::EchoFailed)?;
            let status = response.status();
            let body = response.into_body().collect().await.map_err(|_| NotReady::EchoFailed)?.to_bytes();
            Ok::<_, NotReady>((status, body))
        })
        .await
        .map_err(|_| NotReady::EchoFailed)??;
        if answered.0 == StatusCode::OK && answered.1 == nonce.as_bytes() {
            Ok(())
        } else {
            Err(NotReady::EchoMismatch)
        }
    }
}
