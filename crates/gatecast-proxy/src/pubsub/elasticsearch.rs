//! Elasticsearch subscription registry — TypeScript's
//! `src/pubsub/plugins/elasticsearch.ts`, a DIRECTED transport.
//!
//! A subscription is a document: topic → the connection's callback URL, which
//! addresses the exact pod holding it. A publish searches for that topic's
//! subscribers and POSTs `{...message, topic}` to each one on another pod.
//!
//! ⚠ Same index mapping, document shape, document ids and queries as the
//! TypeScript plugin, so pods of both runtimes share one registry. Matching a
//! stored pattern uses THIS plugin's glob (`*` stops at `/`, `**` does not) —
//! the TypeScript plugin's `globToRegExp`, not the proxy's topic matcher.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use gatecast_core::json::Value;
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;

use super::{PubSubTransport, SubscriberRef, TransportContext};

pub const DEFAULT_INDEX: &str = "proxy-subscriptions";
pub const DEFAULT_TTL_SECONDS: u64 = 86_400;
pub const DEFAULT_MAX_SUBSCRIBERS: u64 = 1000;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// TypeScript's `ElasticsearchConfig`.
#[derive(Clone, Debug, Default)]
pub struct ElasticsearchConfig {
    /// **Activates the transport.**
    pub url: Option<String>,
    pub index: Option<String>,
    pub api_key: Option<String>,
    pub username: Option<String>,
    pub password: Option<String>,
    pub ttl_seconds: Option<u64>,
    pub max_subscribers: Option<u64>,
    /// Sent with every delivery POST — needed when `callback` sits behind auth.
    pub callback_headers: Vec<(String, String)>,
}

/// Milliseconds since the epoch; injectable so tests can fix the clock.
pub type Clock = Arc<dyn Fn() -> u64 + Send + Sync>;

pub struct ElasticsearchTransport {
    config: ElasticsearchConfig,
    client: Client<
        hyper_rustls::HttpsConnector<hyper_util::client::legacy::connect::HttpConnector>,
        Full<Bytes>,
    >,
    index_ready: AtomicBool,
    clock: Clock,
}

/// `encodeURIComponent`.
pub fn encode_uri_component(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || b"-_.!~*'()".contains(&b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// One subscription's document id — `${connectionId}:${encodeURIComponent(topic)}`,
/// so re-subscribing is idempotent.
pub fn doc_id(connection_id: &str, topic: &str) -> String {
    format!("{connection_id}:{}", encode_uri_component(topic))
}

/// The plugin's `globToRegExp(pattern).test(topic)`: `**` is any run, `*` any
/// run without `/`, everything else literal, anchored at both ends.
pub fn pattern_matches(pattern: &str, topic: &str) -> bool {
    fn go(p: &[u8], t: &[u8]) -> bool {
        match p.first() {
            None => t.is_empty(),
            Some(b'*') if p.get(1) == Some(&b'*') => (0..=t.len()).any(|i| go(&p[2..], &t[i..])),
            Some(b'*') => {
                let stop = t.iter().position(|c| *c == b'/').unwrap_or(t.len());
                (0..=stop).any(|i| go(&p[1..], &t[i..]))
            }
            Some(c) => t.first() == Some(c) && go(&p[1..], &t[1..]),
        }
    }
    go(pattern.as_bytes(), topic.as_bytes())
}

/// `new Date(ms).toISOString()` — `YYYY-MM-DDTHH:MM:SS.mmmZ`.
pub fn iso(ms: u64) -> String {
    let secs = ms / 1000;
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    // Howard Hinnant's civil_from_days.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:03}Z",
        rem / 3600,
        (rem % 3600) / 60,
        rem % 60,
        ms % 1000
    )
}

fn obj(pairs: Vec<(&str, Value)>) -> Value {
    Value::Object(pairs.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
}

fn s(v: &str) -> Value {
    Value::String(v.to_string())
}

/// The subscription document — TypeScript's `SubscriptionDoc`.
pub fn subscription_doc(
    topic: &str,
    subscriber: &SubscriberRef,
    now_ms: u64,
    ttl_seconds: u64,
) -> Value {
    let mut pairs = vec![
        ("topic", s(topic)),
        (
            "exact",
            if topic.contains('*') {
                Value::Null
            } else {
                s(topic)
            },
        ),
        ("connectionId", s(&subscriber.connection_id)),
        ("callbackUrl", s(&subscriber.callback_url)),
        ("instanceId", s(&subscriber.instance_id)),
        ("createdAt", s(&iso(now_ms))),
        ("expiresAt", s(&iso(now_ms + ttl_seconds * 1000))),
    ];
    if let Some(principal) = &subscriber.principal_id {
        pairs.push(("principalId", s(principal)));
    }
    obj(pairs)
}

/// The subscriber search — exact subscriptions plus every pattern
/// subscription, unexpired; patterns are narrowed in process.
pub fn search_body(topic: &str, now_ms: u64, max: u64) -> Value {
    obj(vec![
        ("size", Value::Number(max.to_string())),
        (
            "query",
            obj(vec![(
                "bool",
                obj(vec![
                    (
                        "filter",
                        Value::Array(vec![obj(vec![(
                            "range",
                            obj(vec![("expiresAt", obj(vec![("gt", s(&iso(now_ms)))]))]),
                        )])]),
                    ),
                    ("minimum_should_match", Value::Number("1".into())),
                    (
                        "should",
                        Value::Array(vec![
                            obj(vec![("term", obj(vec![("exact", s(topic))]))]),
                            obj(vec![(
                                "bool",
                                obj(vec![(
                                    "must_not",
                                    Value::Array(vec![obj(vec![(
                                        "exists",
                                        obj(vec![("field", s("exact"))]),
                                    )])]),
                                )]),
                            )]),
                        ]),
                    ),
                ]),
            )]),
        ),
    ])
}

/// A matching subscription from a search response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hit {
    pub id: String,
    pub connection_id: String,
    pub callback_url: String,
    pub instance_id: String,
}

/// The hits that really match `topic` — `findSubscribers`' in-process filter.
pub fn matching_hits(response: &Value, topic: &str) -> Vec<Hit> {
    let hits = response
        .as_object()
        .and_then(|o| o.get("hits"))
        .and_then(Value::as_object)
        .and_then(|o| o.get("hits"));
    let Some(Value::Array(hits)) = hits else {
        return Vec::new();
    };
    let field = |o: &gatecast_core::json::Map, k: &str| match o.get(k) {
        Some(Value::String(v)) => Some(v.clone()),
        _ => None,
    };
    hits.iter()
        .filter_map(|hit| {
            let hit = hit.as_object()?;
            let source = hit.get("_source")?.as_object()?;
            let stored = field(source, "topic")?;
            let matched = match source.get("exact") {
                Some(Value::Null) | None => pattern_matches(&stored, topic),
                Some(_) => stored == topic,
            };
            matched.then(|| Hit {
                id: field(hit, "_id").unwrap_or_default(),
                connection_id: field(source, "connectionId").unwrap_or_default(),
                callback_url: field(source, "callbackUrl").unwrap_or_default(),
                instance_id: field(source, "instanceId").unwrap_or_default(),
            })
        })
        .collect()
}

/// The index, created on first use — `topic`/`exact` are `keyword`, never
/// analysed `text`, because subscription matching must be exact.
pub fn index_body() -> Value {
    let kw = || obj(vec![("type", s("keyword"))]);
    obj(vec![
        (
            "settings",
            obj(vec![
                ("number_of_shards", Value::Number("1".into())),
                ("index.refresh_interval", s("1s")),
            ]),
        ),
        (
            "mappings",
            obj(vec![(
                "properties",
                obj(vec![
                    ("topic", kw()),
                    ("exact", kw()),
                    ("connectionId", kw()),
                    (
                        "callbackUrl",
                        obj(vec![("type", s("keyword")), ("index", Value::Bool(false))]),
                    ),
                    ("principalId", kw()),
                    ("instanceId", kw()),
                    ("createdAt", obj(vec![("type", s("date"))])),
                    ("expiresAt", obj(vec![("type", s("date"))])),
                ]),
            )]),
        ),
    ])
}

fn term_query(field: &str, value: &str) -> Value {
    obj(vec![(
        "query",
        obj(vec![("term", obj(vec![(field, s(value))]))]),
    )])
}

/// `{ query: { terms: { <field>: [values] } } }` — the prune of several connections.
pub fn terms_query(field: &str, values: &[String]) -> Value {
    obj(vec![(
        "query",
        obj(vec![(
            "terms",
            obj(vec![(field, Value::Array(values.iter().map(|v| s(v)).collect()))]),
        )]),
    )])
}

/// How many documents a `_delete_by_query` deleted — or, when its 200 still
/// carries per-document `failures`, an error with the first one's reason.
/// ⇄ `deleteByQuery`.
pub fn deleted_count(response: &Value) -> Result<u64, String> {
    let o = response.as_object();
    if let Some(Value::Array(failures)) = o.and_then(|o| o.get("failures")) {
        if let Some(first) = failures.first() {
            let detail: String = first.to_string().chars().take(300).collect();
            return Err(format!(
                "ES _delete_by_query: {} document(s) not deleted: {detail}",
                failures.len()
            ));
        }
    }
    Ok(match o.and_then(|o| o.get("deleted")) {
        Some(Value::Number(n)) => n.parse().unwrap_or(0),
        _ => 0,
    })
}

/// Each connection id once, in first-seen order.
fn unique(ids: impl IntoIterator<Item = String>) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for id in ids {
        if !out.contains(&id) {
            out.push(id);
        }
    }
    out
}


impl ElasticsearchTransport {
    pub fn new(config: ElasticsearchConfig) -> Result<Self, String> {
        if config.url.as_deref().is_none_or(|u| u.trim().is_empty()) {
            return Err("the elasticsearch transport needs a url".into());
        }
        let connector = { crate::ensure_crypto_provider(); hyper_rustls::HttpsConnectorBuilder::new() }
            .with_webpki_roots()
            .https_or_http()
            .enable_http1()
            .build();
        Ok(ElasticsearchTransport {
            config,
            client: Client::builder(TokioExecutor::new()).build(connector),
            index_ready: AtomicBool::new(false),
            clock: Arc::new(|| {
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_millis() as u64)
                    .unwrap_or(0)
            }),
        })
    }

    /// Fix the clock (tests).
    pub fn with_clock(mut self, clock: Clock) -> Self {
        self.clock = clock;
        self
    }

    fn base(&self) -> &str {
        self.config
            .url
            .as_deref()
            .unwrap_or_default()
            .trim_end_matches('/')
    }

    fn index(&self) -> &str {
        self.config
            .index
            .as_deref()
            .filter(|i| !i.is_empty())
            .unwrap_or(DEFAULT_INDEX)
    }

    fn auth(&self) -> Option<String> {
        if let Some(key) = self.config.api_key.as_deref().filter(|k| !k.is_empty()) {
            return Some(format!("ApiKey {key}"));
        }
        match (
            self.config.username.as_deref(),
            self.config.password.as_deref(),
        ) {
            (Some(u), Some(p)) if !u.is_empty() && !p.is_empty() => {
                Some(format!("Basic {}", gatecast_core::base64::encode(format!("{u}:{p}").as_bytes())))
            }
            _ => None,
        }
    }

    async fn send(
        &self,
        method: &str,
        url: &str,
        content_type: &str,
        headers: &[(String, String)],
        body: Option<String>,
    ) -> Result<(u16, String), String> {
        let mut request = http::Request::builder()
            .method(method)
            .uri(url)
            .header("content-type", content_type);
        for (k, v) in headers {
            request = request.header(k.as_str(), v.as_str());
        }
        let request = request
            .body(Full::new(Bytes::from(body.unwrap_or_default())))
            .map_err(|e| e.to_string())?;
        let response = tokio::time::timeout(REQUEST_TIMEOUT, self.client.request(request))
            .await
            .map_err(|_| "timed out".to_string())?
            .map_err(|e| e.to_string())?;
        let status = response.status().as_u16();
        let bytes = response
            .into_body()
            .collect()
            .await
            .map_err(|e| e.to_string())?
            .to_bytes();
        Ok((status, String::from_utf8_lossy(&bytes).into_owned()))
    }

    /// `esRequest`: JSON in, JSON out, non-2xx as an error carrying the status.
    async fn es(&self, method: &str, path: &str, body: Option<Value>) -> Result<Value, String> {
        let headers: Vec<(String, String)> = self
            .auth()
            .map(|a| vec![("authorization".to_string(), a)])
            .unwrap_or_default();
        let (status, text) = self
            .send(
                method,
                &format!("{}{path}", self.base()),
                "application/json",
                &headers,
                body.map(|b| b.to_string()),
            )
            .await
            .map_err(|e| format!("ES {method} {path} failed: {e}"))?;
        if !(200..300).contains(&status) {
            let detail: String = text.chars().take(300).collect();
            return Err(format!("ES {method} {path} failed: HTTP {status} {detail}"));
        }
        Ok(gatecast_core::json::parse(&text).unwrap_or(Value::Null))
    }

    async fn ensure_index(&self) -> Result<(), String> {
        if self.index_ready.load(Ordering::Acquire) {
            return Ok(());
        }
        match self
            .es("PUT", &format!("/{}", self.index()), Some(index_body()))
            .await
        {
            Ok(_) => gatecast_core::dp_error!("gatecast-proxy [elasticsearch]: created index {}", self.index()),
            // Every pod but the first — and two may race. Both are fine.
            Err(e) if e.contains("resource_already_exists") => {}
            Err(e) => return Err(e),
        }
        self.index_ready.store(true, Ordering::Release);
        Ok(())
    }

    /// `deleteByQuery`: `conflicts=proceed`, so a document written while the
    /// query runs (a re-subscribe, another pod pruning the same connection)
    /// does not fail the whole call with 409; per-document `failures` in a 200
    /// are an error too. Answers how many went.
    async fn delete_by_query(&self, query: Value) -> Result<u64, String> {
        let response = self
            .es(
                "POST",
                &format!("/{}/_delete_by_query?refresh=true&conflicts=proceed", self.index()),
                Some(query),
            )
            .await?;
        deleted_count(&response)
    }

    /// Every subscription of connections that proved undeliverable, on any
    /// topic. Reports what Elasticsearch did: a refusal is an error with its
    /// reason, never a "pruned". ⇄ `pruneConnections`.
    async fn prune(&self, connection_ids: &[String]) {
        let ids = connection_ids.join(", ");
        match self
            .delete_by_query(terms_query("connectionId", connection_ids))
            .await
        {
            Ok(deleted) => gatecast_core::dp_error!(
                "gatecast-proxy [elasticsearch]: pruned {deleted} subscription(s) of {} undeliverable connection(s): {ids}",
                connection_ids.len()
            ),
            Err(e) => gatecast_core::dp_error!("gatecast-proxy [elasticsearch]: prune of {ids} failed: {e}"),
        }
    }
}

#[async_trait::async_trait]
impl PubSubTransport for ElasticsearchTransport {
    fn directed(&self) -> bool {
        true
    }

    fn name(&self) -> &str {
        "elasticsearch"
    }

    async fn start(&self, _ctx: &TransportContext) -> Result<(), String> {
        self.ensure_index().await?;
        // A pod that was SIGKILLed left subscriptions behind, aimed at an
        // address that now belongs to something else.
        let now = iso((self.clock)());
        match self
            .delete_by_query(obj(vec![(
                "query",
                obj(vec![(
                    "range",
                    obj(vec![("expiresAt", obj(vec![("lte", s(&now))]))]),
                )]),
            )]))
            .await
        {
            Ok(0) => {}
            Ok(deleted) => gatecast_core::dp_error!("gatecast-proxy [elasticsearch]: swept {deleted} expired subscription(s)"),
            Err(e) => gatecast_core::dp_error!("gatecast-proxy [elasticsearch]: expiry sweep failed: {e}"),
        }
        gatecast_core::dp_error!(
            "gatecast-proxy [elasticsearch]: registry ready at {}/{}",
            self.base(),
            self.index()
        );
        Ok(())
    }

    async fn stop(&self, ctx: &TransportContext) {
        match self
            .delete_by_query(term_query("instanceId", &ctx.instance_id))
            .await
        {
            Ok(deleted) => gatecast_core::dp_error!("gatecast-proxy [elasticsearch]: removed this instance's {deleted} subscription(s)"),
            Err(e) => gatecast_core::dp_error!(
                "gatecast-proxy [elasticsearch]: shutdown cleanup failed (TTL sweep will reclaim): {e}"
            ),
        }
        self.index_ready.store(false, Ordering::Release);
    }

    async fn on_subscribe(&self, topic: &str, subscriber: &SubscriberRef, _ctx: &TransportContext) {
        if let Err(e) = self.ensure_index().await {
            gatecast_core::dp_error!("gatecast-proxy [elasticsearch]: subscribe {topic} failed: {e}");
            return;
        }
        let ttl = self.config.ttl_seconds.unwrap_or(DEFAULT_TTL_SECONDS);
        let doc = subscription_doc(topic, subscriber, (self.clock)(), ttl);
        // refresh=wait_for: visible to the next search before this returns.
        let path = format!(
            "/{}/_doc/{}?refresh=wait_for",
            self.index(),
            encode_uri_component(&doc_id(&subscriber.connection_id, topic))
        );
        if let Err(e) = self.es("PUT", &path, Some(doc)).await {
            gatecast_core::dp_error!("gatecast-proxy [elasticsearch]: subscribe {topic} failed: {e}");
        }
    }

    async fn on_unsubscribe(
        &self,
        topic: &str,
        subscriber: &SubscriberRef,
        _ctx: &TransportContext,
    ) {
        let path = format!(
            "/{}/_doc/{}?refresh=true",
            self.index(),
            encode_uri_component(&doc_id(&subscriber.connection_id, topic))
        );
        match self.es("DELETE", &path, None).await {
            // Already gone is the desired state.
            Err(e) if !e.contains("HTTP 404") => {
                gatecast_core::dp_error!("gatecast-proxy [elasticsearch]: unsubscribe {topic} failed: {e}")
            }
            _ => {}
        }
    }

    async fn on_connection_closed(&self, subscriber: &SubscriberRef, _ctx: &TransportContext) {
        if let Err(e) = self
            .delete_by_query(term_query("connectionId", &subscriber.connection_id))
            .await
        {
            gatecast_core::dp_error!(
                "gatecast-proxy [elasticsearch]: cleanup for {} failed: {e}",
                subscriber.connection_id
            );
        }
    }

    async fn publish(
        &self,
        topic: &str,
        message: &gatecast_core::json::Map,
        ctx: &TransportContext,
    ) {
        let max = self
            .config
            .max_subscribers
            .unwrap_or(DEFAULT_MAX_SUBSCRIBERS);
        let response = match self
            .es(
                "POST",
                &format!("/{}/_search", self.index()),
                Some(search_body(topic, (self.clock)(), max)),
            )
            .await
        {
            Ok(r) => r,
            Err(e) => {
                gatecast_core::dp_error!("gatecast-proxy [elasticsearch]: subscriber lookup failed for {topic:?}: {e}");
                return;
            }
        };
        // Local subscribers already have it.
        let remote: Vec<Hit> = matching_hits(&response, topic)
            .into_iter()
            .filter(|h| h.instance_id != ctx.instance_id)
            .collect();
        if remote.is_empty() {
            return;
        }
        let mut payload = message.clone();
        payload.insert("topic".into(), s(topic));
        let payload = Value::Object(payload).to_string();
        // Concurrent: a slow pod must not hold up the others.
        let deliveries = remote.iter().map(|hit| {
            let payload = payload.clone();
            async move {
                match self
                    .send(
                        "POST",
                        &hit.callback_url,
                        "application/json",
                        &self.config.callback_headers,
                        Some(payload),
                    )
                    .await
                {
                    // The owning pod no longer knows this connection — prune
                    // the connection: it holds none of its subscriptions.
                    Ok((404 | 410, _)) => Some(hit.connection_id.clone()),
                    Ok((status, _)) if !(200..300).contains(&status) => {
                        gatecast_core::dp_error!(
                            "gatecast-proxy [elasticsearch]: delivery to {} failed: HTTP {status}",
                            hit.connection_id
                        );
                        None
                    }
                    Ok(_) => None,
                    // Unreachable — most likely gone. Prune.
                    Err(e) => {
                        gatecast_core::dp_error!(
                            "gatecast-proxy [elasticsearch]: delivery to {} failed: {e}",
                            hit.connection_id
                        );
                        Some(hit.connection_id.clone())
                    }
                }
            }
        });
        let stale = unique(join_all(deliveries).await.into_iter().flatten());
        if !stale.is_empty() {
            self.prune(&stale).await;
        }
    }
}

/// Await every future concurrently, keeping order — `Promise.all` without
/// pulling in `futures`.
async fn join_all<F: std::future::Future>(futures: impl Iterator<Item = F>) -> Vec<F::Output> {
    let mut pinned: Vec<std::pin::Pin<Box<F>>> = futures.map(Box::pin).collect();
    let mut out: Vec<Option<F::Output>> = (0..pinned.len()).map(|_| None).collect();
    std::future::poll_fn(|cx| {
        let mut pending = false;
        for (i, fut) in pinned.iter_mut().enumerate() {
            if out[i].is_none() {
                match fut.as_mut().poll(cx) {
                    std::task::Poll::Ready(v) => out[i] = Some(v),
                    std::task::Poll::Pending => pending = true,
                }
            }
        }
        if pending {
            std::task::Poll::Pending
        } else {
            std::task::Poll::Ready(())
        }
    })
    .await;
    out.into_iter()
        .map(|v| v.expect("every future completed"))
        .collect()
}

#[cfg(test)]
#[allow(non_snake_case)]
mod tests {
    use super::*;

    #[test]
    fn iso_is_toISOString() {
        assert_eq!(iso(0), "1970-01-01T00:00:00.000Z");
        assert_eq!(iso(1_790_000_000_123), "2026-09-21T14:13:20.123Z");
        assert_eq!(iso(951_782_400_000), "2000-02-29T00:00:00.000Z");
    }

    #[test]
    fn the_plugins_glob_stops_star_at_slash_not_dot() {
        assert!(pattern_matches("user.*", "user.alice"));
        assert!(
            pattern_matches("user.*", "user.a.b"),
            "the plugin's `*` crosses dots"
        );
        assert!(!pattern_matches("user.*", "user.a/b"));
        assert!(pattern_matches("doc.**", "doc.1/notes/2"));
        assert!(!pattern_matches("user.*", "user"));
        assert!(
            pattern_matches("a.(b)+", "a.(b)+"),
            "regex metacharacters are literal"
        );
    }

    #[test]
    fn document_ids_and_paths_are_encoded_twice_as_TypeScript_does() {
        assert_eq!(doc_id("c1", "doc.1/x y"), "c1:doc.1%2Fx%20y");
        assert_eq!(
            encode_uri_component(&doc_id("c1", "doc.1/x")),
            "c1%3Adoc.1%252Fx"
        );
        assert_eq!(gatecast_core::base64::encode(b"elastic:pw"), "ZWxhc3RpYzpwdw==");
    }

    #[test]
    fn a_prune_names_connections_and_deletes_by_terms() {
        let q = terms_query("connectionId", &["c1".into(), "c2".into()]);
        assert_eq!(q.to_string(), r#"{"query":{"terms":{"connectionId":["c1","c2"]}}}"#);
        assert_eq!(unique(["a".to_string(), "b".into(), "a".into()]), vec!["a", "b"]);
    }

    #[test]
    fn a_delete_by_query_with_failures_is_an_error_not_a_count() {
        let ok = gatecast_core::json::parse(r#"{"deleted":3,"failures":[]}"#).unwrap();
        assert_eq!(deleted_count(&ok), Ok(3));
        let failed = gatecast_core::json::parse(
            r#"{"deleted":0,"failures":[{"id":"c1:doc.1","cause":{"reason":"shard refused"}}]}"#,
        )
        .unwrap();
        let err = deleted_count(&failed).unwrap_err();
        assert!(err.contains("1 document(s) not deleted") && err.contains("shard refused"), "{err}");
    }

    #[test]
    fn hits_are_narrowed_in_process() {
        let response = gatecast_core::json::parse(
            r#"{"hits":{"hits":[
              {"_id":"a","_source":{"topic":"doc.1","exact":"doc.1","connectionId":"c1","callbackUrl":"u1","instanceId":"i1"}},
              {"_id":"b","_source":{"topic":"doc.*","exact":null,"connectionId":"c2","callbackUrl":"u2","instanceId":"i2"}},
              {"_id":"c","_source":{"topic":"user.*","exact":null,"connectionId":"c3","callbackUrl":"u3","instanceId":"i3"}}]}}"#,
        )
        .unwrap();
        let ids: Vec<String> = matching_hits(&response, "doc.1")
            .into_iter()
            .map(|h| h.id)
            .collect();
        assert_eq!(ids, vec!["a", "b"]);
    }
}
