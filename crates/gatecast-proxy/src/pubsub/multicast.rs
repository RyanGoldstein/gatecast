//! UDP multicast — TypeScript's `src/pubsub/plugins/multicast.ts`.
//!
//! Brokerless: every instance joins a group and each publish is ONE datagram
//! the network fans out. Best-effort (UDP), one datagram per message (an
//! oversized one is dropped, never fragmented or truncated), LAN only — AWS
//! VPC and the common CNIs do not carry multicast. With a `secret`, datagrams
//! are HMAC-signed (`gatecast_core::broadcast::multicast_sign`) and unsigned ones
//! discarded; without one, anything on the segment may publish.

use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;

use gatecast_core::broadcast::{
    encode_broadcast, multicast_sign, multicast_verify, MULTICAST_DEFAULT_ADDRESS, MULTICAST_DEFAULT_MAX_BYTES,
    MULTICAST_DEFAULT_PORT,
};
use gatecast_core::json::Value;
use tokio::net::UdpSocket;
use tokio::sync::Mutex;

use super::{MulticastConfig, PubSubTransport, TransportContext};

pub struct MulticastTransport {
    config: MulticastConfig,
    group: IpAddr,
    socket: Mutex<Option<(Arc<UdpSocket>, tokio::task::JoinHandle<()>)>>,
}

impl MulticastTransport {
    pub fn new(config: MulticastConfig) -> Result<Self, String> {
        let address = config.address.as_deref().unwrap_or(MULTICAST_DEFAULT_ADDRESS);
        let group: IpAddr = address.parse().map_err(|_| format!("multicast address {address:?} is not an IP address"))?;
        if !group.is_multicast() {
            return Err(format!("{address} is not a multicast group address"));
        }
        Ok(MulticastTransport { config, group, socket: Mutex::new(None) })
    }

    fn port(&self) -> u16 {
        self.config.port.filter(|p| *p > 0).unwrap_or(MULTICAST_DEFAULT_PORT)
    }

    fn open(&self) -> std::io::Result<UdpSocket> {
        use socket2::{Domain, Protocol, Socket, Type};
        let port = self.port();
        let iface: Option<IpAddr> = self.config.interface_address.as_deref().and_then(|a| a.parse().ok());
        let loopback = self.config.loopback != Some(false);
        let ttl = self.config.ttl.unwrap_or(1);
        let socket = match self.group {
            IpAddr::V4(group) => {
                let s = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
                // As Node's `reuseAddr: true`: several instances on one host share the port.
                reuse(&s)?;
                s.bind(&SocketAddr::from((Ipv4Addr::UNSPECIFIED, port)).into())?;
                let local = match iface {
                    Some(IpAddr::V4(i)) => i,
                    _ => Ipv4Addr::UNSPECIFIED,
                };
                s.join_multicast_v4(&group, &local)?;
                s.set_multicast_ttl_v4(ttl)?;
                s.set_multicast_loop_v4(loopback)?;
                if !local.is_unspecified() {
                    s.set_multicast_if_v4(&local)?;
                }
                s
            }
            IpAddr::V6(group) => {
                let s = Socket::new(Domain::IPV6, Type::DGRAM, Some(Protocol::UDP))?;
                reuse(&s)?;
                s.bind(&SocketAddr::from((std::net::Ipv6Addr::UNSPECIFIED, port)).into())?;
                s.join_multicast_v6(&group, 0)?;
                s.set_multicast_hops_v6(ttl)?;
                s.set_multicast_loop_v6(loopback)?;
                s
            }
        };
        socket.set_nonblocking(true)?;
        UdpSocket::from_std(socket.into())
    }
}

/// Node's `reuseAddr: true` — exactly what libuv sets: `SO_REUSEADDR`, plus
/// `SO_REUSEPORT` on the BSDs (macOS included), where a second socket on a
/// multicast port needs it. Matching it is what lets a TypeScript and a Rust
/// instance share one host.
fn reuse(s: &socket2::Socket) -> std::io::Result<()> {
    s.set_reuse_address(true)?;
    #[cfg(all(unix, not(any(target_os = "linux", target_os = "android", target_os = "solaris", target_os = "illumos"))))]
    s.set_reuse_port(true)?;
    Ok(())
}

#[async_trait::async_trait]
impl PubSubTransport for MulticastTransport {
    fn name(&self) -> &str {
        "multicast"
    }

    async fn start(&self, ctx: &TransportContext) -> Result<(), String> {
        if self.config.secret.is_none() {
            gatecast_core::dp_warn!(
                "gatecast-proxy [multicast]: no secret set — anything that can reach the group may publish to any topic"
            );
        }
        let socket = Arc::new(self.open().map_err(|e| format!("multicast socket: {e}"))?);
        let (reader, ctx, secret) = (Arc::clone(&socket), ctx.clone(), self.config.secret.clone());
        let task = tokio::spawn(async move {
            let mut buf = vec![0u8; 65536];
            loop {
                let Ok((n, _)) = reader.recv_from(&mut buf).await else { continue };
                let payload = match &secret {
                    Some(secret) => match multicast_verify(&buf[..n], secret) {
                        Some(p) => p.into_bytes(),
                        None => {
                            gatecast_core::dp_warn!("gatecast-proxy [multicast]: discarded a datagram that failed signature verification");
                            continue;
                        }
                    },
                    None => buf[..n].to_vec(),
                };
                super::deliver_broadcast(&ctx, "multicast", &payload, None);
            }
        });
        gatecast_core::dp_info!("gatecast-proxy [multicast]: joined {}:{}", self.group, self.port());
        *self.socket.lock().await = Some((socket, task));
        Ok(())
    }

    async fn stop(&self, _ctx: &TransportContext) {
        if let Some((_, task)) = self.socket.lock().await.take() {
            // Dropping the socket leaves the group.
            task.abort();
        }
    }

    async fn publish(&self, topic: &str, message: &BTreeMap<String, Value>, ctx: &TransportContext) {
        let Some(socket) = self.socket.lock().await.as_ref().map(|(s, _)| Arc::clone(s)) else { return };
        let payload = encode_broadcast(topic, message, &ctx.instance_id);
        let datagram = match &self.config.secret {
            Some(secret) => multicast_sign(&payload, secret),
            None => payload.into_bytes(),
        };
        let limit = self.config.max_bytes.filter(|m| *m > 0).unwrap_or(MULTICAST_DEFAULT_MAX_BYTES);
        if datagram.len() > limit {
            gatecast_core::dp_error!(
                "gatecast-proxy [multicast]: message for \"{topic}\" is {} bytes, over the {limit}-byte datagram limit, \
                 and was dropped. Use a broker transport for payloads this size.",
                datagram.len()
            );
            return;
        }
        if let Err(e) = socket.send_to(&datagram, (self.group, self.port())).await {
            gatecast_core::dp_error!("gatecast-proxy [multicast]: send failed: {e}");
        }
    }
}
