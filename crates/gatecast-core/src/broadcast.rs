//! The broadcast transports' wire format — TypeScript's
//! `src/pubsub/plugins/_broadcast.ts` and each plugin's naming rules (NATS,
//! MQTT, AMQP, Kafka, GCP Pub/Sub, Kinesis, Postgres, multicast), plus SNS's
//! signed string. Pure, and pinned against TypeScript by
//! `pubsub-wire.conformance.test.ts`: a fleet mixing the two runtimes shares a
//! broker only if every byte here agrees.

use std::collections::BTreeMap;

use crate::json::Value;

/// `{"topic":…,"message":…,"_source":instanceId}` — the publisher's id is how
/// a broker's echo back to its sender is recognised and dropped.
pub fn encode_broadcast(topic: &str, message: &BTreeMap<String, Value>, instance_id: &str) -> String {
    let mut envelope = BTreeMap::new();
    envelope.insert("topic".to_string(), Value::String(topic.to_string()));
    envelope.insert("message".to_string(), Value::Object(message.clone()));
    envelope.insert("_source".to_string(), Value::String(instance_id.to_string()));
    Value::Object(envelope).to_string()
}

/// Why an arriving message was not delivered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Undeliverable {
    /// This instance's own message, echoed back. Silent.
    Echo,
    /// Not JSON, or not a JSON object. Logged and dropped: one bad message on
    /// a shared topic must not stall the consumer.
    Invalid,
    /// No topic in the envelope and none from the broker's subject.
    NoTopic,
}

/// Unwrap a broker message: `(topic, message)` to deliver. The envelope's
/// topic wins over `fallback_topic` (the broker subject, whose escaping is not
/// reversible); a payload not in the envelope is delivered as the message.
pub fn decode_broadcast(
    raw: &[u8],
    instance_id: &str,
    fallback_topic: Option<&str>,
) -> Result<(String, BTreeMap<String, Value>), Undeliverable> {
    let Some(Value::Object(parsed)) = crate::json::parse(&String::from_utf8_lossy(raw)) else {
        return Err(Undeliverable::Invalid);
    };
    if parsed.get("_source") == Some(&Value::String(instance_id.to_string())) {
        return Err(Undeliverable::Echo);
    }
    let topic = match parsed.get("topic") {
        Some(Value::String(t)) => t.clone(),
        _ => fallback_topic.ok_or(Undeliverable::NoTopic)?.to_string(),
    };
    let message = match parsed.get("message") {
        Some(Value::Object(m)) => m.clone(),
        _ => parsed,
    };
    Ok((topic, message))
}

/// The broker subject's tail after `prefix` + `separator`, as a fallback topic.
pub fn fallback_topic<'a>(subject: &'a str, prefix: &str, separator: char) -> Option<&'a str> {
    subject.strip_prefix(prefix)?.strip_prefix(separator)
}

/// JavaScript's `\s`.
fn js_space(c: char) -> bool {
    matches!(c, '\t' | '\n' | '\u{0B}' | '\u{0C}' | '\r' | ' ' | '\u{A0}' | '\u{1680}' | '\u{2000}'..='\u{200A}'
        | '\u{2028}' | '\u{2029}' | '\u{202F}' | '\u{205F}' | '\u{3000}' | '\u{FEFF}')
}

fn replace(s: &str, hit: impl Fn(char) -> bool, with: char) -> String {
    s.chars().map(|c| if hit(c) { with } else { c }).collect()
}

/// `<prefix>.<topic>`, NATS wildcards (` `, `*`, `>`) escaped so a topic can
/// never widen a subscription. Default prefix `proxy.pubsub`.
pub fn nats_subject(prefix: &str, topic: &str) -> String {
    format!("{prefix}.{}", replace(topic, |c| matches!(c, ' ' | '*' | '>'), '_'))
}

/// `<prefix>/<topic>`, MQTT wildcards (`+`, `#`) escaped. Default prefix
/// `proxy/pubsub`.
pub fn mqtt_topic(prefix: &str, topic: &str) -> String {
    format!("{prefix}/{}", replace(topic, |c| matches!(c, '+' | '#'), '_'))
}

/// MQTT QoS: 1 or 2, anything else 0.
pub fn mqtt_qos(qos: Option<u8>) -> u8 {
    qos.filter(|q| matches!(q, 1 | 2)).unwrap_or_default()
}

/// `<prefix>.<topic>`, AMQP wildcards (`*`, `#`) and whitespace escaped.
pub fn amqp_routing_key(prefix: &str, topic: &str) -> String {
    format!("{prefix}.{}", replace(topic, |c| matches!(c, '*' | '#') || js_space(c), '_'))
}

/// Replace each UTF-16 code unit of a character outside `keep` — JavaScript's
/// `/[^…]/g` without the `u` flag, which sees an astral character as two.
fn replace_units(s: &str, keep: impl Fn(char) -> bool, with: char) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        if keep(c) {
            out.push(c);
        } else {
            (0..c.len_utf16()).for_each(|_| out.push(with));
        }
    }
    out
}

/// The Redis transport's default key prefix.
pub const REDIS_DEFAULT_PREFIX: &str = "proxy:connections";

/// The Redis key base: the configured prefix (unset or empty means
/// [`REDIS_DEFAULT_PREFIX`]) with exactly ONE trailing `:` removed, because
/// prefix values conventionally carry their trailing delimiter (`app:env:`)
/// and the channel adds its own — without this the channel is `app:env::pubsub:…`.
pub fn redis_key_base(prefix: Option<&str>) -> String {
    let base = prefix.filter(|p| !p.is_empty()).unwrap_or(REDIS_DEFAULT_PREFIX);
    base.strip_suffix(':').unwrap_or(base).to_string()
}

/// The channel a topic travels on: `<base>:pubsub:<topic>`.
pub fn redis_channel(prefix: Option<&str>, topic: &str) -> String {
    format!("{}:pubsub:{topic}", redis_key_base(prefix))
}

/// The NOTIFY channel: an identifier, default `proxy_pubsub`.
pub fn postgres_channel(channel: Option<&str>) -> String {
    replace_units(channel.unwrap_or("proxy_pubsub"), |c| c.is_ascii_alphanumeric() || c == '_', '_')
}

/// NOTIFY's hard payload limit, in bytes.
pub const POSTGRES_MAX_PAYLOAD: usize = 8000;

/// This instance's own GCP subscription: `<prefix>-<instance>`, characters
/// GCP refuses as `-`, at most 255 (UTF-16 units, as `slice`).
pub fn gcp_subscription_name(prefix: Option<&str>, instance_id: &str) -> String {
    let raw = format!("{}-{instance_id}", prefix.unwrap_or("gatecast"));
    let replaced = replace_units(&raw, |c| c.is_ascii_alphanumeric() || "-_.~+%".contains(c), '-');
    // All ASCII now, so units are bytes.
    replaced.chars().take(255).collect()
}

/// This instance's own Kafka consumer group: `<prefix>-<instance>`.
pub fn kafka_group(prefix: Option<&str>, instance_id: &str) -> String {
    format!("{}-{instance_id}", prefix.unwrap_or("gatecast"))
}

/// Kafka's `murmur2` (Java's `Utils.murmur2`, which kafkajs's default
/// partitioner reproduces) — so a keyed message lands on the SAME partition
/// whichever runtime produced it, and one topic's messages stay ordered.
pub fn kafka_murmur2(data: &[u8]) -> i32 {
    const SEED: u32 = 0x9747_b28c;
    const M: u32 = 0x5bd1_e995;
    const R: u32 = 24;
    let length = data.len() as u32;
    let mut h = SEED ^ length;
    let (chunks, tail) = data.as_chunks::<4>();
    for chunk in chunks {
        let mut k = u32::from_le_bytes(*chunk);
        k = k.wrapping_mul(M);
        k ^= k >> R;
        k = k.wrapping_mul(M);
        h = h.wrapping_mul(M);
        h ^= k;
    }
    match tail.len() {
        3 => {
            h ^= u32::from(tail[2]) << 16;
            h ^= u32::from(tail[1]) << 8;
            h ^= u32::from(tail[0]);
            h = h.wrapping_mul(M);
        }
        2 => {
            h ^= u32::from(tail[1]) << 8;
            h ^= u32::from(tail[0]);
            h = h.wrapping_mul(M);
        }
        1 => {
            h ^= u32::from(tail[0]);
            h = h.wrapping_mul(M);
        }
        _ => {}
    }
    h ^= h >> 13;
    h = h.wrapping_mul(M);
    h ^= h >> 15;
    h as i32
}

/// The partition a keyed message goes to: `toPositive(murmur2(key)) % n`.
pub fn kafka_partition(key: &[u8], partitions: u32) -> u32 {
    if partitions == 0 {
        return 0;
    }
    ((kafka_murmur2(key) & 0x7fff_ffff) as u32) % partitions
}

// ── Multicast ────────────────────────────────────────────────────────────

pub const MULTICAST_DEFAULT_ADDRESS: &str = "239.255.42.99";
pub const MULTICAST_DEFAULT_PORT: u16 = 41234;
pub const MULTICAST_DEFAULT_MAX_BYTES: usize = 1400;
const SIGNATURE_BYTES: usize = 32;

/// `HMAC-SHA256(secret, payload) || payload` — prefixed, so a forgery is
/// rejected before any attacker-controlled byte is parsed.
pub fn multicast_sign(payload: &str, secret: &str) -> Vec<u8> {
    use hmac::{Hmac, Mac};
    let mut mac = <Hmac<sha2::Sha256> as Mac>::new_from_slice(secret.as_bytes()).expect("any key length");
    mac.update(payload.as_bytes());
    let mut out = mac.finalize().into_bytes().to_vec();
    out.extend_from_slice(payload.as_bytes());
    out
}

/// The payload of a correctly signed datagram, in constant time; `None`
/// otherwise.
pub fn multicast_verify(datagram: &[u8], secret: &str) -> Option<String> {
    use hmac::{Hmac, Mac};
    if datagram.len() <= SIGNATURE_BYTES {
        return None;
    }
    let (received, payload) = datagram.split_at(SIGNATURE_BYTES);
    let mut mac = <Hmac<sha2::Sha256> as Mac>::new_from_slice(secret.as_bytes()).expect("any key length");
    mac.update(payload);
    mac.verify_slice(received).ok()?;
    Some(String::from_utf8_lossy(payload).into_owned())
}

// ── SNS ──────────────────────────────────────────────────────────────────

/// The string AWS signed: each present field as `Name\nValue\n`, in AWS's
/// order for the message type. `Err` for a type AWS does not sign.
pub fn sns_string_to_sign(message: &BTreeMap<String, Value>) -> Result<String, String> {
    let kind = match message.get("Type") {
        None | Some(Value::Null) => String::new(),
        Some(v) => js_string(v),
    };
    let fields: &[&str] = match kind.as_str() {
        "Notification" => &["Message", "MessageId", "Subject", "Timestamp", "TopicArn", "Type"],
        "SubscriptionConfirmation" | "UnsubscribeConfirmation" => {
            &["Message", "MessageId", "SubscribeURL", "Timestamp", "Token", "TopicArn", "Type"]
        }
        _ => {
            return Err(format!(
                "unsupported SNS message type: {}",
                if kind.is_empty() { "(missing)" } else { &kind }
            ))
        }
    };
    let mut out = String::new();
    for field in fields {
        match message.get(*field) {
            None | Some(Value::Null) => {}
            Some(value) => out.push_str(&format!("{field}\n{}\n", js_string(value))),
        }
    }
    Ok(out)
}

/// JavaScript's `String(value)`.
fn js_string(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        Value::Array(items) => items
            .iter()
            .map(|v| if matches!(v, Value::Null) { String::new() } else { js_string(v) })
            .collect::<Vec<_>>()
            .join(","),
        Value::Object(_) => "[object Object]".to_string(),
        other => other.to_string(),
    }
}

/// Milliseconds since the epoch for an ISO-8601 UTC timestamp as SNS writes
/// it (`2012-04-25T21:49:25.719Z`, offsets accepted). `None` when it is not
/// one — and then, as TypeScript's `Date.parse` → NaN, no age check applies.
pub fn parse_iso8601_ms(s: &str) -> Option<i64> {
    let b = s.as_bytes();
    let num = |from: usize, len: usize| -> Option<i64> {
        let part = s.get(from..from + len)?;
        part.bytes().all(|c| c.is_ascii_digit()).then(|| part.parse().ok())?
    };
    if b.len() < 19 || b[4] != b'-' || b[7] != b'-' || !matches!(b[10], b'T' | b't') || b[13] != b':' || b[16] != b':' {
        return None;
    }
    let (y, mo, d, h, mi, sec) = (num(0, 4)?, num(5, 2)?, num(8, 2)?, num(11, 2)?, num(14, 2)?, num(17, 2)?);
    if !(1..=12).contains(&mo) || !(1..=31).contains(&d) || h > 23 || mi > 59 || sec > 60 {
        return None;
    }
    let mut at = 19;
    let mut ms = 0i64;
    if b.get(at) == Some(&b'.') {
        let start = at + 1;
        at = start;
        while b.get(at).is_some_and(u8::is_ascii_digit) {
            at += 1;
        }
        let frac = s.get(start..at)?;
        if frac.is_empty() {
            return None;
        }
        ms = format!("{frac:0<3}")[..3].parse().ok()?;
    }
    let offset_min = match s.get(at..)? {
        "Z" | "z" => 0,
        tz if tz.len() == 6 && (tz.starts_with('+') || tz.starts_with('-')) && &tz[3..4] == ":" => {
            let sign = if tz.starts_with('-') { -1 } else { 1 };
            sign * (num(at + 1, 2)? * 60 + num(at + 4, 2)?)
        }
        _ => return None,
    };
    // Days from the civil date (Howard Hinnant's algorithm).
    let (y2, m2) = if mo <= 2 { (y - 1, mo + 9) } else { (y, mo - 3) };
    let era = y2.div_euclid(400);
    let yoe = y2 - era * 400;
    let doy = (153 * m2 + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    Some(((days * 86_400 + h * 3600 + mi * 60 + sec) - offset_min * 60) * 1000 + ms)
}

/// Only AWS-owned hosts may serve the signing certificate: otherwise an
/// attacker signs with their own key and points at their own certificate.
/// `^sns\.[a-z0-9-]+\.amazonaws\.com(\.cn)?$`.
pub fn sns_cert_host_trusted(host: &str) -> bool {
    let Some(rest) = host.strip_prefix("sns.") else { return false };
    let rest = rest.strip_suffix(".cn").filter(|r| r.ends_with(".amazonaws.com")).unwrap_or(rest);
    let Some(region) = rest.strip_suffix(".amazonaws.com") else { return false };
    !region.is_empty() && region.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

#[cfg(test)]
#[allow(non_snake_case)] // test names use caps for emphasis
mod tests {
    use super::*;

    fn msg(json: &str) -> BTreeMap<String, Value> {
        match crate::json::parse(json) {
            Some(Value::Object(m)) => m,
            _ => panic!("not an object"),
        }
    }

    #[test]
    fn an_envelope_round_trips_and_its_ECHO_is_dropped() {
        let wire = encode_broadcast("doc.1", &msg(r#"{"a":1}"#), "pod-a");
        assert_eq!(decode_broadcast(wire.as_bytes(), "pod-b", None), Ok(("doc.1".into(), msg(r#"{"a":1}"#))));
        assert_eq!(decode_broadcast(wire.as_bytes(), "pod-a", None), Err(Undeliverable::Echo));
    }

    #[test]
    fn a_bare_payload_needs_the_subject_for_its_topic() {
        assert_eq!(decode_broadcast(br#"{"x":1}"#, "p", Some("t")), Ok(("t".into(), msg(r#"{"x":1}"#))));
        assert_eq!(decode_broadcast(br#"{"x":1}"#, "p", None), Err(Undeliverable::NoTopic));
        assert_eq!(decode_broadcast(b"nope", "p", Some("t")), Err(Undeliverable::Invalid));
        assert_eq!(decode_broadcast(b"[1]", "p", Some("t")), Err(Undeliverable::Invalid));
    }

    #[test]
    fn wildcards_cannot_leak_into_a_subject() {
        assert_eq!(nats_subject("proxy.pubsub", "a b*c>d.e"), "proxy.pubsub.a_b_c_d.e");
        assert_eq!(mqtt_topic("proxy/pubsub", "a+b#c"), "proxy/pubsub/a_b_c");
        assert_eq!(amqp_routing_key("p", "a*b#c d\u{3000}e"), "p.a_b_c_d_e");
    }

    #[test]
    fn names_are_cut_per_UTF16_unit_like_javascript() {
        assert_eq!(postgres_channel(Some("a-b😀")), "a_b__");
        assert_eq!(gcp_subscription_name(None, "x/y😀"), "gatecast-x-y--");
        assert_eq!(gcp_subscription_name(Some(&"p".repeat(300)), "i").len(), 255);
    }

    #[test]
    fn sns_timestamps_parse_like_date_parse() {
        assert_eq!(parse_iso8601_ms("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(parse_iso8601_ms("2012-04-25T21:49:25.719Z"), Some(1_335_390_565_719));
        assert_eq!(parse_iso8601_ms("2012-04-25T23:49:25.7+02:00"), Some(1_335_390_565_700));
        assert_eq!(parse_iso8601_ms("yesterday"), None);
    }

    #[test]
    fn murmur2_matches_KAFKAS_own_test_vectors() {
        // org.apache.kafka.common.utils.UtilsTest#testMurmur2
        for (key, hash) in [
            ("21", -973932308),
            ("foobar", -790332482),
            ("a-little-bit-long-string", -985981536),
            ("a-little-bit-longer-string", -1486304829),
            ("lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8", -58897971),
            ("abc", 479470107),
        ] {
            assert_eq!(kafka_murmur2(key.as_bytes()), hash, "{key}");
        }
        assert_eq!(kafka_partition(b"21", 7), ((-973932308i32 & 0x7fffffff) as u32) % 7);
    }

    #[test]
    fn a_multicast_datagram_verifies_only_with_the_secret() {
        let signed = multicast_sign("hi", "s3cret");
        assert_eq!(multicast_verify(&signed, "s3cret").as_deref(), Some("hi"));
        assert_eq!(multicast_verify(&signed, "other"), None);
        assert_eq!(multicast_verify(&signed[..32], "s3cret"), None);
    }

    #[test]
    fn sns_signs_fields_in_AWS_order_skipping_absent_ones() {
        let m = msg(r#"{"Type":"Notification","Message":"m","MessageId":"1","Timestamp":"t","TopicArn":"arn"}"#);
        assert_eq!(sns_string_to_sign(&m).unwrap(), "Message\nm\nMessageId\n1\nTimestamp\nt\nTopicArn\narn\nType\nNotification\n");
        assert!(sns_string_to_sign(&msg(r#"{"Type":"Other"}"#)).unwrap_err().contains("Other"));
        assert!(sns_cert_host_trusted("sns.us-east-1.amazonaws.com"));
        assert!(sns_cert_host_trusted("sns.cn-north-1.amazonaws.com.cn"));
        assert!(!sns_cert_host_trusted("sns.us-east-1.amazonaws.com.evil.io"));
        assert!(!sns_cert_host_trusted("sns..amazonaws.com"));
    }

    #[test]
    fn redis_channel_strips_exactly_ONE_trailing_delimiter() {
        assert_eq!(redis_channel(Some("app:env:"), "doc.1"), "app:env:pubsub:doc.1");
        assert_eq!(redis_channel(Some("app:env"), "doc.1"), "app:env:pubsub:doc.1");
        assert_eq!(redis_channel(Some("app::"), "t"), "app::pubsub:t");
    }

    #[test]
    fn redis_channel_unset_or_EMPTY_prefix_is_the_default() {
        assert_eq!(redis_channel(None, "t"), "proxy:connections:pubsub:t");
        assert_eq!(redis_channel(Some(""), "t"), "proxy:connections:pubsub:t");
    }
}
