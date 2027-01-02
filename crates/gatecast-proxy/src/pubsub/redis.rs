//! Redis pub/sub transport — TypeScript's `src/pubsub/plugins/redis.ts`.
//!
//! Broadcast: every instance pattern-subscribes to `{prefix}:pubsub:*`,
//! publishes a local message onto `{prefix}:pubsub:{topic}` as
//! `{...message, _source: instanceId}`, and drops its own echo. That is the
//! wire format, byte for byte, so TypeScript and Rust pods share a channel.
//!
//! ⚠ A small RESP2 client rather than the `redis` crate. Its TLS support pulls
//! a second crypto provider into a crate the native addon links, and the four
//! commands used here (AUTH, SELECT, PSUBSCRIBE, PUBLISH) do not justify it.
//! `rediss://` is served by the same rustls/ring stack as everything else.
//!
//! Redis requires a dedicated connection in subscriber mode, so there are two:
//! the subscriber (reconnects forever with backoff, re-subscribing each time)
//! and the publisher (reconnected on the next publish after a failure).

use std::sync::Arc;
use std::time::Duration;

use gatecast_core::json::Value;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::Mutex;

use super::{PubSubTransport, TransportContext};

/// TypeScript's `DEFAULT_KEY_PREFIX`.
pub use gatecast_core::broadcast::REDIS_DEFAULT_PREFIX as DEFAULT_KEY_PREFIX;

/// A parsed `redis://` / `rediss://` URL.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RedisUrl {
    pub tls: bool,
    pub host: String,
    pub port: u16,
    pub username: Option<String>,
    pub password: Option<String>,
    pub db: Option<u32>,
}

impl RedisUrl {
    pub fn parse(url: &str) -> Result<Self, String> {
        let (tls, rest) = if let Some(rest) = url.strip_prefix("rediss://") {
            (true, rest)
        } else if let Some(rest) = url.strip_prefix("redis://") {
            (false, rest)
        } else {
            return Err("the redis url must start with redis:// or rediss://".into());
        };
        let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
        let (userinfo, hostport) = match authority.rsplit_once('@') {
            Some((u, h)) => (Some(u), h),
            None => (None, authority),
        };
        let (username, password) = match userinfo {
            None => (None, None),
            Some(info) => match info.split_once(':') {
                Some((u, p)) => (
                    (!u.is_empty()).then(|| crate::percent_decode(u)),
                    Some(crate::percent_decode(p)),
                ),
                None => (
                    (!info.is_empty()).then(|| crate::percent_decode(info)),
                    None,
                ),
            },
        };
        let (host, port) = if let Some(rest) = hostport.strip_prefix('[') {
            let (h, after) = rest.split_once(']').ok_or("unterminated IPv6 host")?;
            (
                h.to_string(),
                after
                    .strip_prefix(':')
                    .map(|p| p.parse::<u16>())
                    .transpose()
                    .map_err(|e| e.to_string())?,
            )
        } else {
            match hostport.rsplit_once(':') {
                Some((h, p)) => (
                    h.to_string(),
                    Some(p.parse::<u16>().map_err(|e| format!("bad port: {e}"))?),
                ),
                None => (hostport.to_string(), None),
            }
        };
        if host.is_empty() {
            return Err("the redis url has no host".into());
        }
        let db = path
            .split(['?', '#'])
            .next()
            .filter(|d| !d.is_empty())
            .map(|d| d.parse::<u32>())
            .transpose()
            .map_err(|e| format!("bad database: {e}"))?;
        Ok(RedisUrl {
            tls,
            host,
            port: port.unwrap_or(6379),
            username,
            password,
            db,
        })
    }
}

/// The channel a topic travels on — TypeScript's `channelFor`.
pub fn channel_for(prefix: &str, topic: &str) -> String {
    format!("{prefix}:pubsub:{topic}")
}

/// The wire payload: the message with `_source` set — TypeScript's
/// `JSON.stringify({ ...message, _source })`.
pub fn encode(message: &gatecast_core::json::Map, instance_id: &str) -> String {
    let mut out = message.clone();
    out.insert("_source".into(), Value::String(instance_id.into()));
    Value::Object(out).to_string()
}

/// What arrived on `channel`, as `(topic, message)` to deliver — or `None` for
/// this instance's own echo, a channel outside the prefix, or a body that is
/// not a JSON object. `_source` is stripped, as TypeScript does.
pub fn decode(
    channel: &str,
    payload: &str,
    prefix: &str,
    instance_id: &str,
) -> Option<(String, gatecast_core::json::Map)> {
    let topic = channel.strip_prefix(&format!("{prefix}:pubsub:"))?;
    let Some(Value::Object(mut message)) = gatecast_core::json::parse(payload) else {
        gatecast_core::dp_error!("gatecast-proxy [redis]: received invalid JSON on {channel}");
        return None;
    };
    if message.get("_source") == Some(&Value::String(instance_id.into())) {
        return None;
    }
    message.shift_remove("_source");
    Some((topic.to_string(), message))
}

// ── RESP2 ────────────────────────────────────────────────────────────────

trait Io: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Io for T {}

#[derive(Debug, Clone, PartialEq)]
enum Reply {
    Simple(String),
    Error(String),
    Integer(i64),
    Bulk(Option<Vec<u8>>),
    Array(Option<Vec<Reply>>),
}

fn command(args: &[&[u8]]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", args.len()).into_bytes();
    for arg in args {
        out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
        out.extend_from_slice(arg);
        out.extend_from_slice(b"\r\n");
    }
    out
}

/// Upper bound on one bulk string — a broker reply larger than this is a bug
/// or an attack, not a message.
const MAX_BULK: usize = 64 * 1024 * 1024;

fn read_reply<'a, R: AsyncBufReadExt + Unpin + Send>(
    reader: &'a mut R,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = std::io::Result<Reply>> + Send + 'a>> {
    Box::pin(async move {
        let mut line = String::new();
        if reader.read_line(&mut line).await? == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "connection closed",
            ));
        }
        let line = line.trim_end_matches(['\r', '\n']);
        let bad = |what: &str| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("bad RESP {what}: {line:?}"),
            )
        };
        let (kind, rest) = line.split_at(line.len().min(1));
        match kind {
            "+" => Ok(Reply::Simple(rest.to_string())),
            "-" => Ok(Reply::Error(rest.to_string())),
            ":" => rest.parse().map(Reply::Integer).map_err(|_| bad("integer")),
            "$" => {
                let len: i64 = rest.parse().map_err(|_| bad("length"))?;
                if len < 0 {
                    return Ok(Reply::Bulk(None));
                }
                let len = len as usize;
                if len > MAX_BULK {
                    return Err(bad("length"));
                }
                let mut buf = vec![0u8; len + 2];
                reader.read_exact(&mut buf).await?;
                buf.truncate(len);
                Ok(Reply::Bulk(Some(buf)))
            }
            "*" => {
                let len: i64 = rest.parse().map_err(|_| bad("length"))?;
                if len < 0 {
                    return Ok(Reply::Array(None));
                }
                let mut items = Vec::with_capacity(len.min(1024) as usize);
                for _ in 0..len {
                    items.push(read_reply(reader).await?);
                }
                Ok(Reply::Array(Some(items)))
            }
            _ => Err(bad("type")),
        }
    })
}

struct Conn {
    reader: BufReader<Box<dyn Io>>,
}

impl Conn {
    async fn open(url: &RedisUrl) -> Result<Conn, String> {
        let tcp = tokio::time::timeout(
            Duration::from_secs(10),
            tokio::net::TcpStream::connect((url.host.as_str(), url.port)),
        )
        .await
        .map_err(|_| "connect timed out".to_string())?
        .map_err(|e| format!("connect: {e}"))?;
        let _ = tcp.set_nodelay(true);
        let io: Box<dyn Io> = if url.tls {
            let mut roots = rustls::RootCertStore::empty();
            roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
            let config = rustls::ClientConfig::builder_with_provider(Arc::new(
                rustls::crypto::ring::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .map_err(|e| e.to_string())?
            .with_root_certificates(roots)
            .with_no_client_auth();
            let name = rustls::pki_types::ServerName::try_from(url.host.clone())
                .map_err(|e| e.to_string())?;
            Box::new(
                tokio_rustls::TlsConnector::from(Arc::new(config))
                    .connect(name, tcp)
                    .await
                    .map_err(|e| format!("tls: {e}"))?,
            )
        } else {
            Box::new(tcp)
        };
        let mut conn = Conn {
            reader: BufReader::new(io),
        };
        if let Some(password) = &url.password {
            let reply = match &url.username {
                Some(user) => {
                    conn.call(&[b"AUTH", user.as_bytes(), password.as_bytes()])
                        .await?
                }
                None => conn.call(&[b"AUTH", password.as_bytes()]).await?,
            };
            if let Reply::Error(e) = reply {
                return Err(format!("AUTH refused: {e}"));
            }
        }
        if let Some(db) = url.db {
            if let Reply::Error(e) = conn.call(&[b"SELECT", db.to_string().as_bytes()]).await? {
                return Err(format!("SELECT refused: {e}"));
            }
        }
        Ok(conn)
    }

    async fn send(&mut self, args: &[&[u8]]) -> Result<(), String> {
        let stream = self.reader.get_mut();
        stream
            .write_all(&command(args))
            .await
            .map_err(|e| e.to_string())?;
        stream.flush().await.map_err(|e| e.to_string())
    }

    async fn call(&mut self, args: &[&[u8]]) -> Result<Reply, String> {
        self.send(args).await?;
        read_reply(&mut self.reader)
            .await
            .map_err(|e| e.to_string())
    }
}

// ── Lists, for replay ────────────────────────────────────────────────────

/// A list store over one connection, for `crate::replay`: every step bounded
/// at one second, the connection dropped on any error and reopened on the next
/// call. TypeScript's replay store uses the same keys and entry format.
pub(crate) struct RedisLists {
    url: RedisUrl,
    conn: tokio::sync::Mutex<Option<Conn>>,
}

const LIST_STEP: Duration = Duration::from_secs(1);

impl RedisLists {
    pub(crate) fn new(url: &str) -> Result<Self, String> {
        Ok(RedisLists { url: RedisUrl::parse(url)?, conn: tokio::sync::Mutex::new(None) })
    }

    async fn call(&self, args: &[&[u8]]) -> Result<Reply, String> {
        self.call_within(args, LIST_STEP).await
    }

    /// `call`, each step (connecting, the command) bounded by `step`.
    async fn call_within(&self, args: &[&[u8]], step: Duration) -> Result<Reply, String> {
        let mut slot = self.conn.lock().await;
        if slot.is_none() {
            let opened = tokio::time::timeout(step, Conn::open(&self.url))
                .await
                .map_err(|_| "redis: connect timed out".to_string())??;
            *slot = Some(opened);
        }
        let conn = slot.as_mut().expect("opened above");
        let result = match tokio::time::timeout(step, conn.call(args)).await {
            Ok(Ok(Reply::Error(e))) => Err(format!("redis: {e}")),
            Ok(result) => result,
            Err(_) => Err("redis: timed out".to_string()),
        };
        if result.is_err() {
            *slot = None;
        }
        result
    }

    /// Append, keep the last `max`, expire after `ttl_ms`.
    pub(crate) async fn push(&self, key: &str, value: &str, max: usize, ttl_ms: u64) -> Result<(), String> {
        self.call(&[b"RPUSH", key.as_bytes(), value.as_bytes()]).await?;
        let start = format!("-{max}");
        self.call(&[b"LTRIM", key.as_bytes(), start.as_bytes(), b"-1"]).await?;
        self.call(&[b"PEXPIRE", key.as_bytes(), ttl_ms.to_string().as_bytes()]).await?;
        Ok(())
    }

    /// Run `GCRA_LUA` on `key`: `Ok(None)` allowed, `Ok(Some(us))` refused
    /// for that long. Each step bounded by `step`.
    pub(crate) async fn gcra(&self, key: &str, interval_us: u64, burst: u32, step: Duration) -> Result<Option<u64>, String> {
        let interval = interval_us.to_string();
        let burst = burst.to_string();
        let reply = self
            .call_within(&[b"EVAL", gatecast_core::rate_limit::GCRA_LUA.as_bytes(), b"1", key.as_bytes(), interval.as_bytes(), burst.as_bytes()], step)
            .await?;
        match reply {
            Reply::Array(Some(items)) => match items.as_slice() {
                [Reply::Integer(1), _] => Ok(None),
                [Reply::Integer(0), Reply::Integer(retry)] => Ok(Some((*retry).max(0) as u64)),
                _ => Err("redis: the rate-limit script answered something else".into()),
            },
            _ => Err("redis: the rate-limit script answered something else".into()),
        }
    }

    /// `EVAL script` with `keys` and `args`, answering the script's text reply.
    pub(crate) async fn eval_text(&self, script: &str, keys: &[String], args: &[String]) -> Result<String, String> {
        let count = keys.len().to_string();
        let mut call: Vec<&[u8]> = vec![b"EVAL", script.as_bytes(), count.as_bytes()];
        call.extend(keys.iter().map(|k| k.as_bytes()));
        call.extend(args.iter().map(|a| a.as_bytes()));
        match self.call(&call).await? {
            Reply::Error(why) => Err(format!("redis: {why}")),
            reply => text(&reply).ok_or_else(|| "redis: the script answered something else".to_string()),
        }
    }

    /// `SET key value PX ttl_ms`.
    pub(crate) async fn set_px(&self, key: &str, value: &str, ttl_ms: u64) -> Result<(), String> {
        self.call(&[b"SET", key.as_bytes(), value.as_bytes(), b"PX", ttl_ms.to_string().as_bytes()]).await.map(|_| ())
    }

    /// `GET key`: `None` when it is not set.
    pub(crate) async fn get(&self, key: &str) -> Result<Option<String>, String> {
        match self.call(&[b"GET", key.as_bytes()]).await? {
            Reply::Bulk(None) => Ok(None),
            reply => Ok(text(&reply)),
        }
    }

    /// `DEL key`.
    pub(crate) async fn del(&self, key: &str) -> Result<(), String> {
        self.call(&[b"DEL", key.as_bytes()]).await.map(|_| ())
    }

    /// `SADD key member`, then `EXPIRE key ttl` (the connection registry).
    pub(crate) async fn sadd_expire(&self, key: &str, member: &str, ttl_secs: u64) -> Result<(), String> {
        self.call(&[b"SADD", key.as_bytes(), member.as_bytes()]).await?;
        self.call(&[b"EXPIRE", key.as_bytes(), ttl_secs.to_string().as_bytes()]).await.map(|_| ())
    }

    /// `SREM key member`, `SCARD key`, and `DEL key` when it is empty.
    pub(crate) async fn srem_or_del(&self, key: &str, member: &str) -> Result<(), String> {
        self.call(&[b"SREM", key.as_bytes(), member.as_bytes()]).await?;
        if let Reply::Integer(0) = self.call(&[b"SCARD", key.as_bytes()]).await? {
            self.call(&[b"DEL", key.as_bytes()]).await?;
        }
        Ok(())
    }

    /// `SMEMBERS key`.
    pub(crate) async fn smembers(&self, key: &str) -> Result<Vec<String>, String> {
        match self.call(&[b"SMEMBERS", key.as_bytes()]).await? {
            Reply::Array(Some(items)) => Ok(items.iter().filter_map(text).collect()),
            Reply::Array(None) => Ok(Vec::new()),
            _ => Err("redis: SMEMBERS answered something else".to_string()),
        }
    }

    /// Open the connection now, so the first write does not wait for it.
    pub(crate) async fn ping(&self) -> Result<(), String> {
        self.call(&[b"PING"]).await.map(|_| ())
    }

    /// Every entry, oldest first.
    pub(crate) async fn range(&self, key: &str) -> Result<Vec<String>, String> {
        match self.call(&[b"LRANGE", key.as_bytes(), b"0", b"-1"]).await? {
            Reply::Array(Some(items)) => Ok(items.iter().filter_map(text).collect()),
            Reply::Array(None) => Ok(Vec::new()),
            _ => Err("redis: LRANGE answered something else".to_string()),
        }
    }
}

fn text(reply: &Reply) -> Option<String> {
    match reply {
        Reply::Bulk(Some(b)) => Some(String::from_utf8_lossy(b).into_owned()),
        Reply::Simple(s) => Some(s.clone()),
        _ => None,
    }
}

// ── The transport ────────────────────────────────────────────────────────

pub struct RedisTransport {
    url: RedisUrl,
    prefix: String,
    publisher: Mutex<Option<Conn>>,
    subscriber: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl RedisTransport {
    /// `url`: the broker URL. `key_prefix`: the channel prefix (default
    /// [`DEFAULT_KEY_PREFIX`]; one trailing `:` is dropped).
    pub fn new(url: &str, key_prefix: Option<&str>) -> Result<Self, String> {
        Ok(RedisTransport {
            url: RedisUrl::parse(url)?,
            // Normalised once (`gatecast_core::broadcast::redis_key_base`):
            // channel_for and decode take the base, not the raw setting.
            prefix: gatecast_core::broadcast::redis_key_base(key_prefix),
            publisher: Mutex::new(None),
            subscriber: Mutex::new(None),
        })
    }

    /// Hold the pattern subscription, reconnecting with backoff, until aborted.
    async fn subscribe_forever(
        url: RedisUrl,
        prefix: String,
        ctx: TransportContext,
        ready: tokio::sync::oneshot::Sender<Result<(), String>>,
    ) {
        let pattern = format!("{prefix}:pubsub:*");
        let mut ready = Some(ready);
        let mut backoff = Duration::from_millis(250);
        loop {
            let outcome = async {
                let mut conn = Conn::open(&url).await?;
                conn.send(&[b"PSUBSCRIBE", pattern.as_bytes()]).await?;
                loop {
                    let reply = read_reply(&mut conn.reader)
                        .await
                        .map_err(|e| e.to_string())?;
                    let Reply::Array(Some(items)) = reply else {
                        if let Reply::Error(e) = reply {
                            return Err(format!("PSUBSCRIBE refused: {e}"));
                        }
                        continue;
                    };
                    match items.first().and_then(text).as_deref() {
                        Some("psubscribe") => {
                            if let Some(tx) = ready.take() {
                                let _ = tx.send(Ok(()));
                            }
                            backoff = Duration::from_millis(250);
                        }
                        Some("pmessage") if items.len() == 4 => {
                            let (Some(channel), Some(payload)) = (text(&items[2]), text(&items[3]))
                            else {
                                continue;
                            };
                            if let Some((topic, message)) =
                                decode(&channel, &payload, &prefix, &ctx.instance_id)
                            {
                                ctx.deliver(&topic, message);
                            }
                        }
                        _ => {}
                    }
                }
                #[allow(unreachable_code)]
                Ok::<(), String>(())
            }
            .await;
            if let Err(why) = outcome {
                gatecast_core::dp_error!(
                    "gatecast-proxy [redis]: subscriber error: {why} — reconnecting in {backoff:?}"
                );
                if let Some(tx) = ready.take() {
                    let _ = tx.send(Err(why));
                }
            }
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(Duration::from_secs(10));
        }
    }
}

#[async_trait::async_trait]
impl PubSubTransport for RedisTransport {
    fn name(&self) -> &str {
        "redis"
    }

    async fn start(&self, ctx: &TransportContext) -> Result<(), String> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(Self::subscribe_forever(
            self.url.clone(),
            self.prefix.clone(),
            ctx.clone(),
            tx,
        ));
        *self.subscriber.lock().await = Some(task);
        // The first subscribe decides whether startup reports success; the
        // loop keeps retrying either way, as node-redis reconnects.
        let first = rx
            .await
            .unwrap_or_else(|_| Err("subscriber stopped".into()));
        *self.publisher.lock().await = Some(Conn::open(&self.url).await?);
        first?;
        gatecast_core::dp_error!("gatecast-proxy [redis]: connected");
        Ok(())
    }

    async fn stop(&self, _ctx: &TransportContext) {
        if let Some(task) = self.subscriber.lock().await.take() {
            task.abort();
        }
        *self.publisher.lock().await = None;
    }

    async fn publish(
        &self,
        topic: &str,
        message: &gatecast_core::json::Map,
        ctx: &TransportContext,
    ) {
        let channel = channel_for(&self.prefix, topic);
        let payload = encode(message, &ctx.instance_id);
        let mut guard = self.publisher.lock().await;
        // One reconnect per publish: a dropped connection costs one message's
        // latency, not the message.
        for attempt in 0..2 {
            if guard.is_none() {
                match Conn::open(&self.url).await {
                    Ok(conn) => *guard = Some(conn),
                    Err(why) => {
                        gatecast_core::dp_error!("gatecast-proxy [redis]: publish failed: {why}");
                        return;
                    }
                }
            }
            let conn = guard.as_mut().expect("just opened");
            match conn
                .call(&[b"PUBLISH", channel.as_bytes(), payload.as_bytes()])
                .await
            {
                Ok(Reply::Error(e)) => {
                    gatecast_core::dp_error!("gatecast-proxy [redis]: publish refused: {e}");
                    return;
                }
                Ok(_) => return,
                Err(why) => {
                    *guard = None;
                    if attempt == 1 {
                        gatecast_core::dp_error!("gatecast-proxy [redis]: publish failed: {why}");
                    }
                }
            }
        }
    }
}

#[cfg(test)]
#[allow(non_snake_case)]
mod tests {
    use super::*;

    #[test]
    fn parses_the_URL_forms_ElastiCache_and_local_dev_use() {
        let plain = RedisUrl::parse("redis://cache.local:6380/2").unwrap();
        assert_eq!(
            (plain.tls, plain.host.as_str(), plain.port, plain.db),
            (false, "cache.local", 6380, Some(2))
        );
        let tls = RedisUrl::parse("rediss://user:p%40ss@master.x.cache.amazonaws.com").unwrap();
        assert_eq!((tls.tls, tls.port), (true, 6379));
        assert_eq!(
            (tls.username.as_deref(), tls.password.as_deref()),
            (Some("user"), Some("p@ss"))
        );
        let password_only = RedisUrl::parse("redis://:secret@[::1]:7000").unwrap();
        assert_eq!(
            (
                password_only.username,
                password_only.password.as_deref(),
                password_only.host.as_str(),
                password_only.port
            ),
            (None, Some("secret"), "::1", 7000)
        );
        assert!(RedisUrl::parse("http://x").is_err());
    }

    #[test]
    fn the_wire_format_is_TypeScripts_and_the_echo_is_dropped() {
        let mut m = gatecast_core::json::Map::new();
        m.insert("data".into(), Value::Number("1".into()));
        assert_eq!(
            channel_for("proxy:connections", "doc.1"),
            "proxy:connections:pubsub:doc.1"
        );
        let wire = encode(&m, "me");
        assert_eq!(wire, r#"{"data":1,"_source":"me"}"#);
        assert_eq!(
            decode(
                "proxy:connections:pubsub:doc.1",
                &wire,
                "proxy:connections",
                "me"
            ),
            None
        );
        let (topic, got) = decode(
            "proxy:connections:pubsub:doc.1",
            &wire,
            "proxy:connections",
            "other",
        )
        .unwrap();
        assert_eq!((topic.as_str(), got), ("doc.1", m));
        assert_eq!(
            decode("elsewhere:doc.1", &wire, "proxy:connections", "other"),
            None
        );
        assert_eq!(
            decode(
                "proxy:connections:pubsub:x",
                "not json",
                "proxy:connections",
                "o"
            ),
            None
        );
    }

    #[test]
    fn commands_are_RESP_arrays_of_bulk_strings() {
        assert_eq!(
            command(&[b"PUBLISH", b"c", b"{}"]),
            b"*3\r\n$7\r\nPUBLISH\r\n$1\r\nc\r\n$2\r\n{}\r\n".to_vec()
        );
    }
}
