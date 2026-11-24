//! STUN Binding responses (RFC 5389 / 8489) — the twin of
//! `gatecast/src/stun.ts`, pinned to it byte-for-byte by
//! `test/conformance/stun.conformance.test.ts`.
//!
//! A browser sends a 20-byte Binding request to a `stun:` URL to learn the
//! address the internet sees it at; the answer is that address, XORed with the
//! magic cookie (and, for IPv6, the transaction id) so a NAT that rewrites
//! addresses inside payloads leaves it alone. Nothing else is answered: a
//! malformed request, a response, or another protocol multiplexed on the port
//! gets silence, which also keeps this a poor reflector (32/44-byte replies).
//!
//! Pure — no socket — so it is tested against the RFC 5769 vectors directly.
//! `gatecast-server` owns the UDP listener.

use std::net::IpAddr;

/// The fixed value in every RFC 5389 message.
pub const MAGIC_COOKIE: u32 = 0x2112_a442;
const HEADER_LENGTH: usize = 20;
const BINDING_REQUEST: u16 = 0x0001;
const BINDING_SUCCESS: u16 = 0x0101;
const ATTR_XOR_MAPPED_ADDRESS: u16 = 0x0020;

/// The Binding success response for `request` received from `ip:port`, or
/// `None` when `request` is not a well-formed RFC 5389 Binding request.
pub fn binding_response(request: &[u8], ip: IpAddr, port: u16) -> Option<Vec<u8>> {
    if request.len() < HEADER_LENGTH {
        return None;
    }
    let message_type = u16::from_be_bytes([request[0], request[1]]);
    // The top two bits of every STUN message are zero.
    if message_type & 0xc000 != 0 || message_type != BINDING_REQUEST {
        return None;
    }
    let body_length = usize::from(u16::from_be_bytes([request[2], request[3]]));
    if body_length % 4 != 0 || body_length != request.len() - HEADER_LENGTH {
        return None;
    }
    if u32::from_be_bytes([request[4], request[5], request[6], request[7]]) != MAGIC_COOKIE {
        return None;
    }
    let transaction_id = &request[8..20];

    // A dual-stack socket reports an IPv4 peer as ::ffff:a.b.c.d; STUN wants
    // the IPv4 family for it.
    let ip = match ip {
        IpAddr::V6(v6) => v6
            .to_ipv4_mapped()
            .map(IpAddr::V4)
            .unwrap_or(IpAddr::V6(v6)),
        v4 => v4,
    };
    let xport = port ^ (MAGIC_COOKIE >> 16) as u16;
    let mut value = vec![0u8, 0u8];
    match ip {
        IpAddr::V4(v4) => {
            value[1] = 0x01;
            value.extend_from_slice(&xport.to_be_bytes());
            let raw = u32::from_be_bytes(v4.octets());
            value.extend_from_slice(&(raw ^ MAGIC_COOKIE).to_be_bytes());
        }
        IpAddr::V6(v6) => {
            value[1] = 0x02;
            value.extend_from_slice(&xport.to_be_bytes());
            let mut mask = [0u8; 16];
            mask[..4].copy_from_slice(&MAGIC_COOKIE.to_be_bytes());
            mask[4..].copy_from_slice(transaction_id);
            for (octet, m) in v6.octets().iter().zip(mask.iter()) {
                value.push(octet ^ m);
            }
        }
    }

    let attribute_length = 4 + value.len();
    let mut out = Vec::with_capacity(HEADER_LENGTH + attribute_length);
    out.extend_from_slice(&BINDING_SUCCESS.to_be_bytes());
    out.extend_from_slice(&(attribute_length as u16).to_be_bytes());
    out.extend_from_slice(&MAGIC_COOKIE.to_be_bytes());
    out.extend_from_slice(transaction_id);
    out.extend_from_slice(&ATTR_XOR_MAPPED_ADDRESS.to_be_bytes());
    out.extend_from_slice(&(value.len() as u16).to_be_bytes());
    out.extend_from_slice(&value);
    Some(out)
}

#[cfg(test)]
#[allow(non_snake_case)]
mod tests {
    use super::*;

    /// RFC 5769 §2.2/§2.3 sample transaction id.
    const TXID: [u8; 12] = [
        0xb7, 0xe7, 0xa7, 0x01, 0xbc, 0x34, 0xd6, 0x86, 0xfa, 0x87, 0xdf, 0xae,
    ];

    fn request(extra: &[u8]) -> Vec<u8> {
        let mut out = vec![0x00, 0x01];
        out.extend_from_slice(&(extra.len() as u16).to_be_bytes());
        out.extend_from_slice(&MAGIC_COOKIE.to_be_bytes());
        out.extend_from_slice(&TXID);
        out.extend_from_slice(extra);
        out
    }

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    #[test]
    fn IPv4_matches_RFC_5769_section_2_2() {
        let res = binding_response(&request(&[]), "192.0.2.1".parse().unwrap(), 32853).unwrap();
        assert_eq!(&res[0..2], &[0x01, 0x01]);
        assert_eq!(&res[8..20], &TXID);
        assert_eq!(hex(&res[24..]), "0001a147e112a643");
        assert_eq!(
            usize::from(u16::from_be_bytes([res[2], res[3]])),
            res.len() - 20
        );
    }

    #[test]
    fn IPv6_matches_RFC_5769_section_2_3() {
        let ip = "2001:db8:1234:5678:11:2233:4455:6677".parse().unwrap();
        let res = binding_response(&request(&[]), ip, 32853).unwrap();
        assert_eq!(hex(&res[24..]), "0002a1470113a9faa5d3f179bc25f4b5bed2b9d9");
    }

    #[test]
    fn an_IPv4_mapped_source_is_reported_as_IPv4() {
        let res =
            binding_response(&request(&[]), "::ffff:192.0.2.1".parse().unwrap(), 32853).unwrap();
        assert_eq!(hex(&res[24..]), "0001a147e112a643");
    }

    #[test]
    fn request_attributes_are_tolerated() {
        let software = [0x80, 0x22, 0x00, 0x04, b't', b'e', b's', b't'];
        assert!(binding_response(&request(&software), "192.0.2.1".parse().unwrap(), 1).is_some());
    }

    #[test]
    fn NOTHING_is_answered_but_a_well_formed_Binding_request() {
        let ip: IpAddr = "192.0.2.1".parse().unwrap();
        let mut no_cookie = request(&[]);
        no_cookie[4..8].copy_from_slice(&[0, 0, 0, 0]);
        let mut indication = request(&[]);
        indication[1] = 0x11;
        let mut response = request(&[]);
        response[1] = 0x01;
        response[0] = 0x01;
        let mut other_protocol = request(&[]);
        other_protocol[0] = 0x40;
        let mut bad_length = request(&[]);
        bad_length[3] = 8;
        for packet in [
            vec![0u8; 19],
            no_cookie,
            indication,
            response,
            other_protocol,
            bad_length,
        ] {
            assert!(
                binding_response(&packet, ip, 1).is_none(),
                "answered {}",
                hex(&packet)
            );
        }
    }
}
