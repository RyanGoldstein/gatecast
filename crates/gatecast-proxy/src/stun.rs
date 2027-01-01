//! A STUN listener (RFC 5389 Binding) on UDP — TypeScript's `startStunServer`
//! (`stun.ts`), so `peerMesh.iceServers` can name this deployment rather than
//! a third party. The answer is `gatecast_core::stun::binding_response`, the
//! same decision TypeScript makes (`test/conformance/stun.conformance.test.ts`).

/// TypeScript's `StunOptions`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StunOptions {
    /// UDP port to bind; 0 picks one. 3478 is the registered STUN port.
    pub port: u16,
    /// Bind address. Default `0.0.0.0`; `::` for a dual-stack socket.
    pub host: Option<String>,
}

/// A bound STUN listener; stops when [`stop`](Self::stop)ped or dropped.
pub struct StunServer {
    port: u16,
    task: tokio::task::JoinHandle<()>,
}

impl StunServer {
    /// The UDP port actually bound.
    pub fn port(&self) -> u16 {
        self.port
    }

    /// Close the socket.
    pub fn stop(self) {}
}

impl Drop for StunServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Bind a STUN listener. Returns once the socket is bound (a bind failure is
/// the caller's error: clients given a dead `stun:` URL fail quietly).
pub async fn start(options: &StunOptions) -> std::io::Result<StunServer> {
    let host = options.host.as_deref().unwrap_or("0.0.0.0");
    let addr: std::net::SocketAddr = match host.parse::<std::net::IpAddr>() {
        Ok(ip) => (ip, options.port).into(),
        Err(_) => return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, format!("stun.host {host:?} is not an IP address"))),
    };
    let socket = tokio::net::UdpSocket::bind(addr).await?;
    let port = socket.local_addr()?.port();
    let task = tokio::spawn(async move {
        let mut buf = [0u8; 1500];
        loop {
            let (len, from) = match socket.recv_from(&mut buf).await {
                Ok(received) => received,
                // One datagram's trouble (an ICMP-driven error), not the socket's end.
                Err(err) => {
                    gatecast_core::dp_debug!("[stun] socket error: {err}");
                    continue;
                }
            };
            let outcome = match gatecast_core::stun::binding_response(&buf[..len], from.ip(), from.port()) {
                Some(response) => {
                    if let Err(err) = socket.send_to(&response, from).await {
                        gatecast_core::dp_debug!("[stun] send to {}:{} failed: {err}", from.ip(), from.port());
                    }
                    "answered"
                }
                None => "ignored",
            };
            crate::telemetry::instruments().stun_requests.add(1, &[crate::telemetry::Attribute::new("outcome", outcome)]);
        }
    });
    Ok(StunServer { port, task })
}
