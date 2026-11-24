//! Google Cloud Pub/Sub — TypeScript's `src/pubsub/plugins/gcp-pubsub.ts`,
//! over the REST API.
//!
//! Broadcast, filtered locally. Each instance creates its OWN subscription
//! (`gatecast_core::broadcast::gcp_subscription_name`) — GCP load-balances across a
//! single subscription's pullers — with a 24 h expiration policy so a pod that
//! dies without cleaning up does not leak one, and deletes it on stop.
//! Messages are acked on receipt: live fan-out, redelivery is pure cost.
//! Credentials: Application Default Credentials (`gcp_auth`), as TypeScript's
//! SDK; `emulator_host` talks plaintext to the emulator with none.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use gatecast_core::broadcast::{encode_broadcast, gcp_subscription_name};
use gatecast_core::json::Value;
use serde_json::json;
use tokio::sync::Mutex;

use super::rest::Http;
use super::{GcpPubSubConfig, PubSubTransport, TransportContext};

const SCOPE: &str = "https://www.googleapis.com/auth/pubsub";

#[derive(Clone)]
struct Api {
    http: Http,
    base: String,
    auth: Option<Arc<dyn gcp_auth::TokenProvider>>,
}

impl Api {
    async fn call(&self, method: &str, path: &str, body: Option<serde_json::Value>) -> Result<(u16, serde_json::Value), String> {
        let mut headers = vec![("content-type", "application/json".to_string())];
        if let Some(auth) = &self.auth {
            let token = auth.token(&[SCOPE]).await.map_err(|e| format!("credentials: {e}"))?;
            headers.push(("authorization", format!("Bearer {}", token.as_str())));
        }
        let (status, bytes) = self
            .http
            .send(method, &format!("{}/{path}", self.base), &headers, body.map(|b| b.to_string().into_bytes()))
            .await?;
        Ok((status, serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null)))
    }
}

struct State {
    api: Api,
    topic: String,
    subscription: String,
    task: tokio::task::JoinHandle<()>,
}

pub struct GcpTransport {
    config: GcpPubSubConfig,
    state: Mutex<Option<State>>,
}

impl GcpTransport {
    pub fn new(config: GcpPubSubConfig) -> Result<Self, String> {
        if config.topic.as_deref().is_none_or(|t| t.trim().is_empty()) {
            return Err("the gcp-pubsub transport needs a topic".into());
        }
        Ok(GcpTransport { config, state: Mutex::new(None) })
    }
}

fn b64() -> base64::engine::GeneralPurpose {
    base64::engine::general_purpose::STANDARD
}

#[async_trait::async_trait]
impl PubSubTransport for GcpTransport {
    fn name(&self) -> &str {
        "gcp-pubsub"
    }

    async fn start(&self, ctx: &TransportContext) -> Result<(), String> {
        let (base, auth) = match &self.config.emulator_host {
            Some(host) => (format!("http://{host}/v1"), None),
            None => (
                "https://pubsub.googleapis.com/v1".to_string(),
                Some(gcp_auth::provider().await.map_err(|e| format!("credentials: {e}"))?),
            ),
        };
        let project = match (&self.config.project_id, &auth) {
            (Some(p), _) => p.clone(),
            (None, Some(a)) => a.project_id().await.map_err(|e| format!("no project id: {e}"))?.to_string(),
            (None, None) => return Err("the gcp-pubsub emulator needs a project_id".into()),
        };
        let api = Api { http: Http::new(), base, auth };
        let topic_name = self.config.topic.clone().unwrap_or_default();
        let topic =
            if topic_name.starts_with("projects/") { topic_name.clone() } else { format!("projects/{project}/topics/{topic_name}") };
        let name = gcp_subscription_name(self.config.subscription_prefix.as_deref(), &ctx.instance_id);
        let subscription = format!("projects/{project}/subscriptions/{name}");
        let (status, body) = api
            .call(
                "PUT",
                &subscription,
                Some(json!({
                    "topic": topic,
                    // Reclaimed automatically if this pod dies without cleaning up.
                    "expirationPolicy": { "ttl": "86400s" },
                    "messageRetentionDuration": "600s",
                })),
            )
            .await?;
        match status {
            200..=299 => {}
            // A restart reusing the same instance id — attach to it.
            409 => gatecast_core::dp_warn!("gatecast-proxy [gcp-pubsub]: reusing existing subscription {name}"),
            _ => return Err(format!("creating subscription {name}: HTTP {status} {body}")),
        }
        let (puller, ctx) = (api.clone(), ctx.clone());
        let pull_path = format!("{subscription}:pull");
        let ack_path = format!("{subscription}:acknowledge");
        let task = tokio::spawn(async move {
            loop {
                match puller.call("POST", &pull_path, Some(json!({ "maxMessages": 100 }))).await {
                    Ok((200, body)) => {
                        let received = body["receivedMessages"].as_array().cloned().unwrap_or_default();
                        let ack_ids: Vec<&str> = received.iter().filter_map(|m| m["ackId"].as_str()).collect();
                        if !ack_ids.is_empty() {
                            // Acked first: a message whose subscriber has gone is worthless.
                            let _ = puller.call("POST", &ack_path, Some(json!({ "ackIds": ack_ids }))).await;
                        }
                        for m in &received {
                            if let Some(data) = m["message"]["data"].as_str().and_then(|d| b64().decode(d).ok()) {
                                super::deliver_broadcast(&ctx, "gcp-pubsub", &data, None);
                            }
                        }
                    }
                    Ok((status, body)) => {
                        gatecast_core::dp_error!("gatecast-proxy [gcp-pubsub]: pull HTTP {status} {body}");
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                    Err(e) => {
                        gatecast_core::dp_error!("gatecast-proxy [gcp-pubsub]: pull failed: {e}");
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                }
            }
        });
        gatecast_core::dp_info!("gatecast-proxy [gcp-pubsub]: connected, subscribed to {topic_name} as {name}");
        *self.state.lock().await = Some(State { api, topic, subscription, task });
        Ok(())
    }

    async fn stop(&self, _ctx: &TransportContext) {
        let Some(state) = self.state.lock().await.take() else { return };
        state.task.abort();
        // Delete rather than leak: a stranded subscription accrues backlog and cost.
        match state.api.call("DELETE", &state.subscription, None).await {
            Ok((200..=299, _)) => gatecast_core::dp_info!("gatecast-proxy [gcp-pubsub]: subscription deleted"),
            Ok((status, _)) => gatecast_core::dp_error!("gatecast-proxy [gcp-pubsub]: cleanup HTTP {status} (expiration policy will reclaim it)"),
            Err(e) => gatecast_core::dp_error!("gatecast-proxy [gcp-pubsub]: cleanup failed (expiration policy will reclaim it): {e}"),
        }
    }

    async fn publish(&self, topic: &str, message: &BTreeMap<String, Value>, ctx: &TransportContext) {
        let Some((api, path)) = self.state.lock().await.as_ref().map(|s| (s.api.clone(), format!("{}:publish", s.topic))) else {
            return;
        };
        let data = b64().encode(encode_broadcast(topic, message, &ctx.instance_id));
        let body = json!({ "messages": [{ "data": data, "attributes": { "topic": topic, "source": ctx.instance_id } }] });
        match api.call("POST", &path, Some(body)).await {
            Ok((200..=299, _)) => {}
            Ok((status, body)) => gatecast_core::dp_error!("gatecast-proxy [gcp-pubsub]: publish HTTP {status} {body}"),
            Err(e) => gatecast_core::dp_error!("gatecast-proxy [gcp-pubsub]: publish failed: {e}"),
        }
    }
}
