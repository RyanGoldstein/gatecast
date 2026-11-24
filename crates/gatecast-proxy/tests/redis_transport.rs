//! The Redis transport against a fake broker that speaks just enough RESP2:
//! two pods, a publish on one reaching the other's subscriber once, AUTH sent
//! when the URL carries a password, and the subscriber re-subscribing after
//! the broker drops it.

#![allow(non_snake_case)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use gatecast_core::connections::Transport;
use gatecast_proxy::control::{Admission, ControlPlane};
use gatecast_proxy::pubsub::redis::RedisTransport;
use gatecast_proxy::pubsub::PubSubTransport;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::broadcast;

#[derive(Default)]
struct Broker {
    commands: Mutex<Vec<String>>,
}

async fn read_command<R: AsyncBufReadExt + Unpin>(r: &mut R) -> Option<Vec<String>> {
    let mut line = String::new();
    if r.read_line(&mut line).await.ok()? == 0 {
        return None;
    }
    let n: usize = line.trim().strip_prefix('*')?.parse().ok()?;
    let mut args = Vec::new();
    for _ in 0..n {
        line.clear();
        r.read_line(&mut line).await.ok()?;
        let len: usize = line.trim().strip_prefix('$')?.parse().ok()?;
        let mut buf = vec![0; len + 2];
        r.read_exact(&mut buf).await.ok()?;
        args.push(String::from_utf8_lossy(&buf[..len]).into_owned());
    }
    Some(args)
}

fn bulk(s: &str) -> String {
    format!("${}\r\n{s}\r\n", s.len())
}

/// Returns the address, the broker log, and a switch that drops every subscriber.
async fn broker() -> (String, Arc<Broker>, broadcast::Sender<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let log = Arc::new(Broker::default());
    let (messages, _) = broadcast::channel::<(String, String)>(64);
    let (kick, _) = broadcast::channel::<()>(4);
    let (log2, kick2) = (Arc::clone(&log), kick.clone());
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let (log, messages, mut kicked) =
                (Arc::clone(&log2), messages.clone(), kick2.subscribe());
            tokio::spawn(async move {
                let (read, mut write) = stream.into_split();
                let mut read = BufReader::new(read);
                let mut feed = messages.subscribe();
                let mut pattern: Option<String> = None;
                loop {
                    tokio::select! {
                        cmd = read_command(&mut read) => {
                            let Some(args) = cmd else { return };
                            log.commands.lock().unwrap().push(args.join(" "));
                            let reply = match args[0].to_ascii_uppercase().as_str() {
                                "PSUBSCRIBE" => {
                                    pattern = Some(args[1].clone());
                                    format!("*3\r\n{}{}:1\r\n", bulk("psubscribe"), bulk(&args[1]))
                                }
                                "PUBLISH" => {
                                    let _ = messages.send((args[1].clone(), args[2].clone()));
                                    ":1\r\n".to_string()
                                }
                                _ => "+OK\r\n".to_string(),
                            };
                            if write.write_all(reply.as_bytes()).await.is_err() { return }
                        }
                        Ok((channel, message)) = feed.recv(), if pattern.is_some() => {
                            let p = pattern.clone().unwrap();
                            if channel.starts_with(p.trim_end_matches('*')) {
                                let frame = format!("*4\r\n{}{}{}{}", bulk("pmessage"), bulk(&p), bulk(&channel), bulk(&message));
                                if write.write_all(frame.as_bytes()).await.is_err() { return }
                            }
                        }
                        _ = kicked.recv(), if pattern.is_some() => return,
                    }
                }
            });
        }
    });
    (addr, log, kick)
}

fn pod(
    url: &str,
) -> (
    Arc<ControlPlane>,
    Arc<dyn PubSubTransport>,
    gatecast_proxy::pubsub::TransportContext,
) {
    let plane = Arc::new(ControlPlane::new(*b"secret", "/_proxy"));
    let transport: Arc<dyn PubSubTransport> = Arc::new(RedisTransport::new(url, None).unwrap());
    let ctx = plane.attach_transport(Arc::clone(&transport));
    (plane, transport, ctx)
}

fn open(plane: &Arc<ControlPlane>, id: &str) -> tokio::sync::mpsc::UnboundedReceiver<bytes::Bytes> {
    plane.open_admitted(
        id.into(),
        Transport::WebSocket,
        Admission {
            route: "all".into(),
            ..Admission::default()
        },
    )
}

async fn next(rx: &mut tokio::sync::mpsc::UnboundedReceiver<bytes::Bytes>) -> String {
    let frame = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .expect("a frame")
        .unwrap();
    String::from_utf8(frame.to_vec()).unwrap()
}

#[tokio::test]
async fn a_publish_on_one_pod_reaches_the_others_subscriber_ONCE_and_survives_a_dropped_subscriber()
{
    let (addr, log, kick) = broker().await;
    let url = format!("redis://:s3cret@{addr}");
    let (a, ta, ca) = pod(&url);
    let (b, tb, cb) = pod(&url);
    ta.start(&ca).await.unwrap();
    tb.start(&cb).await.unwrap();
    assert!(log
        .commands
        .lock()
        .unwrap()
        .iter()
        .any(|c| c == "AUTH s3cret"));

    let mut on_a = open(&a, "a1");
    let _publisher = open(&b, "b1");
    a.subscribe_action("a1", "doc.1", None).await;
    let mut message = std::collections::BTreeMap::new();
    message.insert("data".to_string(), gatecast_core::json::Value::Number("1".into()));
    b.publish_action("b1", "doc.1", None, &message).await;
    let got = next(&mut on_a).await;
    assert_eq!(
        gatecast_core::json::parse(&got)
            .unwrap()
            .as_object()
            .unwrap()
            .get("data"),
        Some(&gatecast_core::json::Value::Number("1".into()))
    );

    // The broker drops every subscriber; each pod re-subscribes on its own.
    let _ = kick.send(());
    tokio::time::sleep(Duration::from_millis(800)).await;
    b.publish_action("b1", "doc.1", None, &message).await;
    assert!(next(&mut on_a).await.contains(r#""data":1"#));
    // ...and still exactly once.
    assert!(
        tokio::time::timeout(Duration::from_millis(200), on_a.recv())
            .await
            .is_err(),
        "a duplicate arrived"
    );
    let resubscribes = log
        .commands
        .lock()
        .unwrap()
        .iter()
        .filter(|c| c.starts_with("PSUBSCRIBE"))
        .count();
    assert!(resubscribes >= 4, "{resubscribes}");
    ta.stop(&ca).await;
    tb.stop(&cb).await;
}
