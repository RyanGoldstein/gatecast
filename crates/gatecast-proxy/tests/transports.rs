//! The pub-sub transports end to end: two "pods" (control planes, each with
//! its own transport instance and instance id) on ONE broker. A message
//! published on pod A must reach pod B's topic handlers — and never come back
//! to A (the echo). Brokers whose protocol is small are faked in-process;
//! Kafka, AMQP and Postgres run against a live broker named by an environment
//! variable and are skipped without one. Run with
//! `cargo test -p gatecast-proxy --features transports-all --test transports`.

#![allow(dead_code, unused_imports, non_snake_case)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use gatecast_core::json::Value;
use gatecast_proxy::control::ControlPlane;
use gatecast_proxy::pubsub::{PubSubTransport, TransportContext};

type Seen = Arc<Mutex<Vec<(String, String)>>>;

struct Pod {
    plane: Arc<ControlPlane>,
    transport: Arc<dyn PubSubTransport>,
    ctx: TransportContext,
    seen: Seen,
}

async fn pod(transport: Arc<dyn PubSubTransport>) -> Pod {
    let plane = Arc::new(ControlPlane::new(gatecast_core::messaging::random_secret(), "/_proxy"));
    let seen: Seen = Arc::default();
    let sink = Arc::clone(&seen);
    plane.on_topic(
        None,
        Arc::new(move |topic, value| {
            let text = match &value {
                Value::Object(m) => m.get("text").map(|t| t.to_string()).unwrap_or_default(),
                _ => String::new(),
            };
            sink.lock().unwrap().push((topic, text));
            Box::pin(async {})
        }),
    );
    let ctx = plane.attach_transport(Arc::clone(&transport));
    transport.start(&ctx).await.expect("transport starts");
    Pod { plane, transport, ctx, seen }
}

fn message(text: &str) -> gatecast_core::json::Map {
    gatecast_core::json::Map::from([("text".to_string(), Value::String(text.into()))])
}

async fn eventually(seen: &Seen, want: usize) -> Vec<(String, String)> {
    for _ in 0..100 {
        if seen.lock().unwrap().len() >= want {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    seen.lock().unwrap().clone()
}

/// A on one broker, B on the same: B hears A, A never hears itself.
async fn across(a: Pod, b: Pod, topic: &str) {
    // Let subscriptions settle before the first publish.
    tokio::time::sleep(Duration::from_millis(300)).await;
    a.transport.publish(topic, &message("hello"), &a.ctx).await;
    let got = eventually(&b.seen, 1).await;
    assert_eq!(got, vec![(topic.to_string(), "\"hello\"".to_string())], "pod B hears pod A");
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(a.seen.lock().unwrap().is_empty(), "pod A must not hear its own echo");
    b.transport.publish("back", &message("hi"), &b.ctx).await;
    assert_eq!(eventually(&a.seen, 1).await, vec![("back".to_string(), "\"hi\"".to_string())]);
    a.transport.stop(&a.ctx).await;
    b.transport.stop(&b.ctx).await;
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

// ── multicast: real UDP, on this host ─────────────────────────────────────

#[cfg(feature = "transport-multicast")]
mod multicast {
    use super::*;
    use gatecast_proxy::pubsub::multicast::MulticastTransport;
    use gatecast_proxy::pubsub::MulticastConfig;

    fn config(port: u16, secret: Option<&str>) -> MulticastConfig {
        MulticastConfig {
            address: Some("239.255.42.99".into()),
            port: Some(port),
            loopback: Some(true),
            interface_address: Some("127.0.0.1".into()),
            secret: secret.map(str::to_string),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn two_pods_on_one_group_hear_each_other_and_not_themselves() {
        let port = free_port();
        let a = pod(Arc::new(MulticastTransport::new(config(port, Some("s"))).unwrap())).await;
        let b = pod(Arc::new(MulticastTransport::new(config(port, Some("s"))).unwrap())).await;
        across(a, b, "room.1").await;
    }

    #[tokio::test]
    async fn a_datagram_without_the_secret_is_DISCARDED() {
        let port = free_port();
        let open = pod(Arc::new(MulticastTransport::new(config(port, None)).unwrap())).await;
        let signed = pod(Arc::new(MulticastTransport::new(config(port, Some("s"))).unwrap())).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        open.transport.publish("t", &message("forged"), &open.ctx).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(signed.seen.lock().unwrap().is_empty(), "an unsigned datagram was delivered");
    }

    #[test]
    fn a_unicast_address_is_refused() {
        assert!(MulticastTransport::new(MulticastConfig { address: Some("10.0.0.1".into()), ..Default::default() }).is_err());
    }
}

// ── NATS: a fake server speaking the text protocol ───────────────────────

#[cfg(feature = "transport-nats")]
mod nats {
    use super::*;
    use gatecast_proxy::pubsub::nats::NatsTransport;
    use gatecast_proxy::pubsub::NatsConfig;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    use tokio::sync::mpsc;

    type Clients = Arc<Mutex<Vec<(mpsc::UnboundedSender<Vec<u8>>, Vec<(String, String)>)>>>;

    fn matches(filter: &str, subject: &str) -> bool {
        match filter.strip_suffix(">") {
            Some(prefix) => subject.starts_with(prefix),
            None => filter == subject,
        }
    }

    pub async fn fake_nats() -> u16 {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let clients: Clients = Arc::default();
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let clients = Arc::clone(&clients);
                tokio::spawn(async move {
                    let (read, mut write) = stream.into_split();
                    let (tx, mut rx) = mpsc::unbounded_channel::<Vec<u8>>();
                    let info = format!(
                        "INFO {{\"server_id\":\"fake\",\"server_name\":\"fake\",\"version\":\"2.10.0\",\"proto\":1,\"go\":\"go\",\"host\":\"127.0.0.1\",\"port\":{port},\"headers\":false,\"max_payload\":1048576}}\r\n"
                    );
                    write.write_all(info.as_bytes()).await.unwrap();
                    tokio::spawn(async move {
                        while let Some(bytes) = rx.recv().await {
                            if write.write_all(&bytes).await.is_err() {
                                break;
                            }
                        }
                    });
                    let index = {
                        let mut all = clients.lock().unwrap();
                        all.push((tx.clone(), Vec::new()));
                        all.len() - 1
                    };
                    let mut reader = BufReader::new(read);
                    loop {
                        let mut line = String::new();
                        if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                            break;
                        }
                        let parts: Vec<&str> = line.trim_end().split(' ').collect();
                        match parts[0].to_ascii_uppercase().as_str() {
                            "PING" => tx.send(b"PONG\r\n".to_vec()).unwrap(),
                            "SUB" => clients.lock().unwrap()[index].1.push((parts[1].to_string(), parts[parts.len() - 1].to_string())),
                            "PUB" => {
                                let len: usize = parts[parts.len() - 1].parse().unwrap();
                                let mut payload = vec![0u8; len + 2];
                                reader.read_exact(&mut payload).await.unwrap();
                                payload.truncate(len);
                                let subject = parts[1];
                                for (sender, subs) in clients.lock().unwrap().iter() {
                                    for (filter, sid) in subs {
                                        if matches(filter, subject) {
                                            let mut msg = format!("MSG {subject} {sid} {len}\r\n").into_bytes();
                                            msg.extend_from_slice(&payload);
                                            msg.extend_from_slice(b"\r\n");
                                            let _ = sender.send(msg);
                                        }
                                    }
                                }
                            }
                            _ => {}
                        }
                    }
                });
            }
        });
        port
    }

    #[tokio::test]
    async fn two_pods_on_one_server_hear_each_other_and_not_themselves() {
        let port = fake_nats().await;
        let config = || NatsConfig { servers: Some(format!("nats://127.0.0.1:{port}")), ..Default::default() };
        let a = pod(Arc::new(NatsTransport::new(config()).unwrap())).await;
        let b = pod(Arc::new(NatsTransport::new(config()).unwrap())).await;
        across(a, b, "doc.42 *wild").await;
    }
}

// ── MQTT 3.1.1: a fake broker ─────────────────────────────────────────────

#[cfg(feature = "transport-mqtt")]
mod mqtt {
    use super::*;
    use gatecast_proxy::pubsub::mqtt::MqttTransport;
    use gatecast_proxy::pubsub::MqttConfig;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::sync::mpsc;

    type Clients = Arc<Mutex<Vec<(mpsc::UnboundedSender<Vec<u8>>, Vec<String>)>>>;

    fn remaining(len: usize) -> Vec<u8> {
        let (mut out, mut x) = (Vec::new(), len);
        loop {
            let mut byte = (x % 128) as u8;
            x /= 128;
            if x > 0 {
                byte |= 0x80;
            }
            out.push(byte);
            if x == 0 {
                return out;
            }
        }
    }

    fn matches(filter: &str, topic: &str) -> bool {
        match filter.strip_suffix("/#") {
            Some(prefix) => topic.starts_with(&format!("{prefix}/")),
            None => filter == topic,
        }
    }

    async fn fake_broker() -> u16 {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let clients: Clients = Arc::default();
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let clients = Arc::clone(&clients);
                tokio::spawn(async move {
                    let (mut read, mut write) = stream.into_split();
                    let (tx, mut rx) = mpsc::unbounded_channel::<Vec<u8>>();
                    tokio::spawn(async move {
                        while let Some(bytes) = rx.recv().await {
                            if write.write_all(&bytes).await.is_err() {
                                break;
                            }
                        }
                    });
                    let index = {
                        let mut all = clients.lock().unwrap();
                        all.push((tx.clone(), Vec::new()));
                        all.len() - 1
                    };
                    loop {
                        let mut head = [0u8; 1];
                        if read.read_exact(&mut head).await.is_err() {
                            break;
                        }
                        let (mut len, mut shift) = (0usize, 0);
                        loop {
                            let mut b = [0u8; 1];
                            read.read_exact(&mut b).await.unwrap();
                            len |= ((b[0] & 0x7f) as usize) << shift;
                            shift += 7;
                            if b[0] & 0x80 == 0 {
                                break;
                            }
                        }
                        let mut body = vec![0u8; len];
                        read.read_exact(&mut body).await.unwrap();
                        match head[0] >> 4 {
                            1 => tx.send(vec![0x20, 0x02, 0x00, 0x00]).unwrap(), // CONNACK
                            8 => {
                                // SUBSCRIBE: packet id, then (topic, qos)*.
                                let pid = [body[0], body[1]];
                                let tlen = u16::from_be_bytes([body[2], body[3]]) as usize;
                                let filter = String::from_utf8_lossy(&body[4..4 + tlen]).into_owned();
                                clients.lock().unwrap()[index].1.push(filter);
                                tx.send(vec![0x90, 0x03, pid[0], pid[1], 0x00]).unwrap();
                            }
                            3 => {
                                let tlen = u16::from_be_bytes([body[0], body[1]]) as usize;
                                let topic = String::from_utf8_lossy(&body[2..2 + tlen]).into_owned();
                                let payload = &body[2 + tlen..]; // QoS 0: no packet id
                                for (sender, filters) in clients.lock().unwrap().iter() {
                                    if filters.iter().any(|f| matches(f, &topic)) {
                                        let mut variable = (tlen as u16).to_be_bytes().to_vec();
                                        variable.extend_from_slice(topic.as_bytes());
                                        variable.extend_from_slice(payload);
                                        let mut packet = vec![0x30];
                                        packet.extend(remaining(variable.len()));
                                        packet.extend(variable);
                                        let _ = sender.send(packet);
                                    }
                                }
                            }
                            12 => tx.send(vec![0xd0, 0x00]).unwrap(), // PINGRESP
                            14 => break,                              // DISCONNECT
                            _ => {}
                        }
                    }
                });
            }
        });
        port
    }

    #[tokio::test]
    async fn two_pods_on_one_broker_hear_each_other_and_not_themselves() {
        let port = fake_broker().await;
        let config = || MqttConfig { url: Some(format!("mqtt://127.0.0.1:{port}")), ..Default::default() };
        let a = pod(Arc::new(MqttTransport::new(config()).unwrap())).await;
        let b = pod(Arc::new(MqttTransport::new(config()).unwrap())).await;
        across(a, b, "room+1#x").await;
    }
}

// ── GCP Pub/Sub: a fake of the REST API (the emulator's surface) ─────────

#[cfg(feature = "transport-gcp")]
mod gcp {
    use super::*;
    use bytes::Bytes;
    use gatecast_proxy::pubsub::gcp::GcpTransport;
    use gatecast_proxy::pubsub::GcpPubSubConfig;
    use http_body_util::{BodyExt, Full};
    use hyper::body::Incoming;
    use hyper_util::rt::{TokioExecutor, TokioIo};

    /// subscription → queued base64 messages; and every request seen.
    #[derive(Default)]
    struct Fake {
        subscriptions: Mutex<BTreeMap<String, Vec<serde_json::Value>>>,
        requests: Mutex<Vec<String>>,
    }

    async fn handle(fake: Arc<Fake>, req: hyper::Request<Incoming>) -> Result<hyper::Response<Full<Bytes>>, std::convert::Infallible> {
        let (method, path) = (req.method().to_string(), req.uri().path().to_string());
        fake.requests.lock().unwrap().push(format!("{method} {path}"));
        let body: serde_json::Value =
            serde_json::from_slice(&req.into_body().collect().await.unwrap().to_bytes()).unwrap_or(serde_json::Value::Null);
        let reply = |v: serde_json::Value| Ok(hyper::Response::new(Full::new(Bytes::from(v.to_string()))));
        if method == "PUT" {
            fake.subscriptions.lock().unwrap().entry(path.trim_start_matches("/v1/").to_string()).or_default();
            return reply(serde_json::json!({}));
        }
        if method == "DELETE" {
            fake.subscriptions.lock().unwrap().remove(path.trim_start_matches("/v1/"));
            return reply(serde_json::json!({}));
        }
        if path.ends_with(":publish") {
            for queue in fake.subscriptions.lock().unwrap().values_mut() {
                queue.extend(body["messages"].as_array().cloned().unwrap_or_default());
            }
            return reply(serde_json::json!({ "messageIds": ["1"] }));
        }
        if path.ends_with(":pull") {
            let sub = path.trim_start_matches("/v1/").trim_end_matches(":pull").to_string();
            for _ in 0..10 {
                let drained: Vec<serde_json::Value> =
                    fake.subscriptions.lock().unwrap().get_mut(&sub).map(std::mem::take).unwrap_or_default();
                if !drained.is_empty() {
                    let received: Vec<serde_json::Value> =
                        drained.into_iter().enumerate().map(|(i, m)| serde_json::json!({ "ackId": i.to_string(), "message": m })).collect();
                    return reply(serde_json::json!({ "receivedMessages": received }));
                }
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
            return reply(serde_json::json!({}));
        }
        reply(serde_json::json!({}))
    }

    async fn fake_gcp() -> (u16, Arc<Fake>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let fake = Arc::new(Fake::default());
        let state = Arc::clone(&fake);
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let state = Arc::clone(&state);
                tokio::spawn(async move {
                    let service = hyper::service::service_fn(move |req| handle(Arc::clone(&state), req));
                    let _ = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new())
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        (port, fake)
    }

    #[tokio::test]
    async fn each_pod_gets_its_OWN_subscription_and_deletes_it_on_stop() {
        let (port, fake) = fake_gcp().await;
        let config = || GcpPubSubConfig {
            topic: Some("proxy".into()),
            project_id: Some("p".into()),
            emulator_host: Some(format!("127.0.0.1:{port}")),
            ..Default::default()
        };
        let a = pod(Arc::new(GcpTransport::new(config()).unwrap())).await;
        let b = pod(Arc::new(GcpTransport::new(config()).unwrap())).await;
        assert_eq!(fake.subscriptions.lock().unwrap().len(), 2, "one subscription per instance");
        across(a, b, "doc.1").await;
        assert!(fake.subscriptions.lock().unwrap().is_empty(), "subscriptions deleted on stop");
    }
}

// ── Kinesis: a fake of the AWS JSON 1.1 API ──────────────────────────────

#[cfg(feature = "transport-kinesis")]
mod kinesis {
    use super::*;
    use base64::Engine;
    use bytes::Bytes;
    use gatecast_proxy::pubsub::kinesis::KinesisTransport;
    use gatecast_proxy::pubsub::KinesisConfig;
    use http_body_util::{BodyExt, Full};
    use hyper::body::Incoming;
    use hyper_util::rt::{TokioExecutor, TokioIo};

    async fn handle(log: Arc<Mutex<Vec<(String, String)>>>, req: hyper::Request<Incoming>) -> Result<hyper::Response<Full<Bytes>>, std::convert::Infallible> {
        let target = req.headers().get("x-amz-target").and_then(|v| v.to_str().ok()).unwrap_or("").to_string();
        let body: serde_json::Value =
            serde_json::from_slice(&req.into_body().collect().await.unwrap().to_bytes()).unwrap_or(serde_json::Value::Null);
        let v = match target.rsplit('.').next().unwrap_or("") {
            "ListShards" => serde_json::json!({ "Shards": [{
                "ShardId": "shardId-0",
                "HashKeyRange": { "StartingHashKey": "0", "EndingHashKey": "340282366920938463463374607431768211455" },
                "SequenceNumberRange": { "StartingSequenceNumber": "1" }
            }] }),
            // An iterator is the index of the next record.
            "GetShardIterator" => serde_json::json!({ "ShardIterator": log.lock().unwrap().len().to_string() }),
            "GetRecords" => {
                let from: usize = body["ShardIterator"].as_str().unwrap_or("0").parse().unwrap_or(0);
                let all = log.lock().unwrap().clone();
                let records: Vec<serde_json::Value> = all[from.min(all.len())..]
                    .iter()
                    .enumerate()
                    .map(|(i, (key, data))| serde_json::json!({ "Data": data, "PartitionKey": key, "SequenceNumber": (from + i).to_string() }))
                    .collect();
                serde_json::json!({ "Records": records, "NextShardIterator": all.len().to_string(), "MillisBehindLatest": 0 })
            }
            "PutRecord" => {
                log.lock().unwrap().push((body["PartitionKey"].as_str().unwrap_or("").to_string(), body["Data"].as_str().unwrap_or("").to_string()));
                serde_json::json!({ "ShardId": "shardId-0", "SequenceNumber": "1" })
            }
            _ => serde_json::json!({}),
        };
        let mut response = hyper::Response::new(Full::new(Bytes::from(v.to_string())));
        response.headers_mut().insert("content-type", "application/x-amz-json-1.1".parse().unwrap());
        Ok(response)
    }

    #[tokio::test]
    async fn two_pods_polling_one_stream_hear_each_other_and_not_themselves() {
        // Static credentials, so the SDK never probes for real ones.
        // SAFETY: set once, before any thread reads them.
        unsafe {
            std::env::set_var("AWS_ACCESS_KEY_ID", "test");
            std::env::set_var("AWS_SECRET_ACCESS_KEY", "test");
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let log: Arc<Mutex<Vec<(String, String)>>> = Arc::default();
        let state = Arc::clone(&log);
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let state = Arc::clone(&state);
                tokio::spawn(async move {
                    let service = hyper::service::service_fn(move |req| handle(Arc::clone(&state), req));
                    let _ = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new())
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        let config = || KinesisConfig {
            stream_name: Some("proxy".into()),
            poll_interval_ms: Some(50),
            region: Some("us-east-1".into()),
            aws_endpoint: Some(format!("http://127.0.0.1:{port}")),
            ..Default::default()
        };
        let a = pod(Arc::new(KinesisTransport::new(config()).unwrap())).await;
        let b = pod(Arc::new(KinesisTransport::new(config()).unwrap())).await;
        across(a, b, "doc.9").await;
        // Keyed by pub-sub topic: one topic stays on one shard, in order.
        let first = log.lock().unwrap()[0].clone();
        assert_eq!(first.0, "doc.9");
        let decoded = base64::engine::general_purpose::STANDARD.decode(first.1).unwrap();
        assert!(String::from_utf8(decoded).unwrap().contains("\"_source\""));
    }
}

// ── Live brokers (skipped without one) ───────────────────────────────────

#[cfg(feature = "transport-kafka")]
#[tokio::test]
async fn kafka_LIVE_two_pods() {
    let Ok(brokers) = std::env::var("KAFKA_TEST_BROKERS") else { return eprintln!("skipped: set KAFKA_TEST_BROKERS") };
    use gatecast_proxy::pubsub::{kafka::KafkaTransport, KafkaConfig};
    let config = || KafkaConfig { brokers: Some(brokers.clone()), topic: Some("gatecast-test".into()), ..Default::default() };
    let a = pod(Arc::new(KafkaTransport::new(config()).unwrap())).await;
    let b = pod(Arc::new(KafkaTransport::new(config()).unwrap())).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    across(a, b, "doc.k").await;
}

#[cfg(feature = "transport-amqp")]
#[tokio::test]
async fn amqp_LIVE_two_pods() {
    let Ok(url) = std::env::var("AMQP_TEST_URL") else { return eprintln!("skipped: set AMQP_TEST_URL") };
    use gatecast_proxy::pubsub::{amqp::AmqpTransport, AmqpConfig};
    let config = || AmqpConfig { url: Some(url.clone()), ..Default::default() };
    let a = pod(Arc::new(AmqpTransport::new(config()).unwrap())).await;
    let b = pod(Arc::new(AmqpTransport::new(config()).unwrap())).await;
    across(a, b, "doc.a").await;
}

#[cfg(feature = "transport-postgres")]
#[tokio::test]
async fn postgres_LIVE_two_pods() {
    let Ok(url) = std::env::var("POSTGRES_TEST_URL") else { return eprintln!("skipped: set POSTGRES_TEST_URL") };
    use gatecast_proxy::pubsub::{postgres::PostgresTransport, PostgresConfig};
    let config = || PostgresConfig { url: Some(url.clone()), ..Default::default() };
    let a = pod(Arc::new(PostgresTransport::new(config()).unwrap())).await;
    let b = pod(Arc::new(PostgresTransport::new(config()).unwrap())).await;
    across(a, b, "doc.p").await;
}
