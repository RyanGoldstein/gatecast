//! QUIC-LB connection IDs for an AWS Network Load Balancer, and replacing the
//! certificate of a running listener (docs/HTTP3.md "Behind an AWS NLB").
//!
//! The connection IDs are checked ON THE WIRE: a UDP relay between a real
//! HTTP/3 client and the server reads the destination connection ID of every
//! packet the client sends — what the NLB routes by — and each must be 17
//! bytes carrying the server ID at bytes 1–8. Initial packets are the
//! exception the NLB makes too: their destination is the client's own choice.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use gatecast_http3::{Http3Options, Http3Server, QuicLb, Reply};
use http::{Request, StatusCode};

mod common;

const SERVER_ID: [u8; 8] = [0x31, 0x2e, 0x7d, 0xa3, 0x09, 0x88, 0xf2, 0x99];

#[test]
fn a_server_id_is_read_as_the_controller_injects_it_or_as_the_registration_api_writes_it() {
    // AWS_LBC_QUIC_SERVER_ID is base64 of the 8 bytes; the API's form is 0x + 16 hex.
    assert_eq!(QuicLb::parse_server_id("MS59owmI8pk=").unwrap(), SERVER_ID);
    assert_eq!(QuicLb::parse_server_id("0x312e7da30988f299").unwrap(), SERVER_ID);
    assert!(QuicLb::parse_server_id("0x312e7da3").is_err());
    assert!(QuicLb::parse_server_id("AAAA").unwrap_err().contains("3 bytes, not 8"));
    assert!(QuicLb::parse_server_id("not base64!").is_err());
    assert!(QuicLb::new(SERVER_ID, 7).is_err(), "7 is QUIC-LB's unroutable rotation");
}

#[test]
fn a_connection_id_is_the_first_octet_the_server_id_and_the_nonce() {
    let lb = QuicLb::new(SERVER_ID, 0).unwrap();
    let cid = lb.connection_id([9; 8]);
    assert_eq!(cid.len(), 17);
    assert_eq!(cid[0], 0x10, "config rotation 0 in the top 3 bits, the length of the rest (16) in the low 5");
    assert_eq!(&cid[1..9], &SERVER_ID);
    assert_eq!(&cid[9..], &[9; 8]);
    assert_eq!(QuicLb::new(SERVER_ID, 2).unwrap().first_octet(), 0x50);
}

/// What the relay saw: each client datagram's packet kind and destination connection ID.
type Seen = Arc<Mutex<Vec<(&'static str, Vec<u8>)>>>;

/// A QUIC variable-length integer at `at`: its value and the next offset.
fn varint(buf: &[u8], at: usize) -> (u64, usize) {
    let len = 1usize << (buf[at] >> 6);
    let mut v = u64::from(buf[at] & 0x3f);
    for b in &buf[at + 1..at + len] {
        v = (v << 8) | u64::from(*b);
    }
    (v, at + len)
}

/// Every packet coalesced in a datagram (RFC 9000 §12.2): its kind and
/// destination connection ID. A short-header packet runs to the end, its ID
/// the server's length (17 here).
fn packets(datagram: &[u8]) -> Vec<(&'static str, Vec<u8>)> {
    let mut out = Vec::new();
    let mut at = 0;
    while at < datagram.len() {
        let first = datagram[at];
        if first & 0x80 == 0 {
            out.push(("short", datagram[at + 1..datagram.len().min(at + 18)].to_vec()));
            break;
        }
        let kind = match (first >> 4) & 0x3 { 0 => "initial", 1 => "0-rtt", 2 => "handshake", _ => "retry" };
        let dcid_len = datagram[at + 5] as usize;
        let dcid = datagram[at + 6..at + 6 + dcid_len].to_vec();
        let mut next = at + 6 + dcid_len;
        next += 1 + datagram[next] as usize; // the source ID
        if kind == "initial" {
            let (token, after) = varint(datagram, next);
            next = after + token as usize;
        }
        let (length, after) = varint(datagram, next);
        out.push((kind, dcid));
        at = after + length as usize;
    }
    out
}

/// A UDP relay in front of `server`: everything both ways, and a note of the
/// first packet of each datagram the client sent.
async fn relay(server: SocketAddr, seen: Seen) -> SocketAddr {
    let front = Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let back = Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
    back.connect(server).await.unwrap();
    let addr = front.local_addr().unwrap();
    let client: Arc<Mutex<Option<SocketAddr>>> = Arc::default();
    {
        let (front, back, client) = (Arc::clone(&front), Arc::clone(&back), Arc::clone(&client));
        tokio::spawn(async move {
            let mut buf = vec![0u8; 65_536];
            loop {
                let Ok((n, from)) = front.recv_from(&mut buf).await else { return };
                *client.lock().unwrap() = Some(from);
                let datagram = &buf[..n];
                seen.lock().unwrap().extend(packets(datagram));
                let _ = back.send(datagram).await;
            }
        });
    }
    tokio::spawn(async move {
        let mut buf = vec![0u8; 65_536];
        loop {
            let Ok(n) = back.recv(&mut buf).await else { return };
            let to = *client.lock().unwrap();
            if let Some(to) = to {
                let _ = front.send_to(&buf[..n], to).await;
            }
        }
    });
    addr
}

fn serve(server: Http3Server) {
    tokio::spawn(async move {
        server
            .serve(Arc::new(|_req: Request<()>, _body: Bytes| async move { Reply::json(Bytes::from_static(br#"{"ok":true}"#)) }))
            .await;
    });
}

#[tokio::test]
async fn every_connection_id_the_client_addresses_carries_the_server_id_in_17_bytes() {
    common::install_crypto();
    let (certs, key) = common::test_cert();
    let cert = certs[0].clone();
    let lb = QuicLb::new(SERVER_ID, 0).unwrap();
    let server = Http3Server::bind_with("127.0.0.1:0".parse().unwrap(), certs, key, Http3Options { quic_lb: Some(lb) }).unwrap();
    let server_addr = server.local_addr();
    serve(server);
    let seen: Seen = Arc::default();
    let front = relay(server_addr, Arc::clone(&seen)).await;

    let (status, body) = common::client_get(front, cert, "/").await;
    assert_eq!((status, body.as_str()), (StatusCode::OK, r#"{"ok":true}"#));

    let seen = seen.lock().unwrap().clone();
    let routed: Vec<_> = seen.iter().filter(|(kind, _)| *kind != "initial").collect();
    assert!(routed.iter().any(|(kind, _)| *kind == "short"), "the request travelled in short-header packets: {seen:?}");
    assert!(routed.iter().any(|(kind, _)| *kind == "handshake"), "the handshake had its own packets: {seen:?}");
    for (kind, cid) in routed {
        assert_eq!(cid.len(), 17, "{kind}: {cid:02x?}");
        assert_eq!(cid[0], 0x10, "{kind}: {cid:02x?}");
        assert_eq!(&cid[1..9], &SERVER_ID, "{kind}: {cid:02x?}");
    }
}

#[tokio::test]
async fn without_the_option_connection_ids_are_quinns_own() {
    common::install_crypto();
    let (certs, key) = common::test_cert();
    let cert = certs[0].clone();
    let server = Http3Server::bind("127.0.0.1:0".parse().unwrap(), certs, key).unwrap();
    let server_addr = server.local_addr();
    serve(server);
    let seen: Seen = Arc::default();
    let front = relay(server_addr, Arc::clone(&seen)).await;
    assert_eq!(common::client_get(front, cert, "/").await.0, StatusCode::OK);
    let handshake = seen.lock().unwrap().iter().find(|(kind, _)| *kind == "handshake").cloned().unwrap();
    assert_ne!(handshake.1.len(), 17, "quinn's default length, not the NLB's");
}

/// A handshake trusting only `trusted`: whether it completes.
async fn handshake_trusting(addr: SocketAddr, trusted: rustls::pki_types::CertificateDer<'static>) -> bool {
    let mut roots = rustls::RootCertStore::empty();
    roots.add(trusted).unwrap();
    let mut tls = rustls::ClientConfig::builder().with_root_certificates(roots).with_no_client_auth();
    tls.alpn_protocols = vec![b"h3".to_vec()];
    let mut endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
    endpoint.set_default_client_config(quinn::ClientConfig::new(Arc::new(quinn::crypto::rustls::QuicClientConfig::try_from(tls).unwrap())));
    let ok = match endpoint.connect(addr, "localhost").unwrap().await {
        Ok(conn) => {
            conn.close(0u32.into(), b"");
            true
        }
        Err(_) => false,
    };
    endpoint.wait_idle().await;
    ok
}

#[tokio::test]
async fn a_replaced_certificate_is_the_one_new_handshakes_get() {
    common::install_crypto();
    let (old_certs, old_key) = common::test_cert();
    let (new_certs, new_key) = common::test_cert();
    let (old, new) = (old_certs[0].clone(), new_certs[0].clone());
    let server = Http3Server::bind("127.0.0.1:0".parse().unwrap(), old_certs, old_key).unwrap();
    let addr = server.local_addr();
    let handle = server.certificate_handle();
    serve(server);

    assert!(handshake_trusting(addr, old.clone()).await);
    assert!(!handshake_trusting(addr, new.clone()).await);
    handle.set(new_certs, new_key).unwrap();
    assert!(handshake_trusting(addr, new).await, "the renewed certificate");
    assert!(!handshake_trusting(addr, old).await, "not the old one");
}
