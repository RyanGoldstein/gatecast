//! NATS — TypeScript's `src/pubsub/plugins/nats.ts`.
//!
//! Broadcast: subscribes to `<prefix>.>`, publishes the envelope on
//! `<prefix>.<topic>` (wildcards escaped), filters locally. The subject is a
//! fallback topic only — the envelope's is authoritative.

use std::collections::BTreeMap;

use gatecast_core::broadcast::{encode_broadcast, fallback_topic, nats_subject};
use gatecast_core::json::Value;
use tokio_stream::StreamExt;
use tokio::sync::Mutex;

use super::{NatsConfig, PubSubTransport, TransportContext};

pub struct NatsTransport {
    config: NatsConfig,
    state: Mutex<Option<(async_nats::Client, tokio::task::JoinHandle<()>)>>,
}

impl NatsTransport {
    pub fn new(config: NatsConfig) -> Result<Self, String> {
        if config.servers.as_deref().is_none_or(|s| s.trim().is_empty()) {
            return Err("the nats transport needs servers".into());
        }
        Ok(NatsTransport { config, state: Mutex::new(None) })
    }

    fn prefix(&self) -> &str {
        self.config.subject_prefix.as_deref().unwrap_or("proxy.pubsub")
    }
}

#[async_trait::async_trait]
impl PubSubTransport for NatsTransport {
    fn name(&self) -> &str {
        "nats"
    }

    async fn start(&self, ctx: &TransportContext) -> Result<(), String> {
        let servers: Vec<async_nats::ServerAddr> = self
            .config
            .servers
            .as_deref()
            .unwrap_or_default()
            .split(',')
            .map(|s| s.trim().parse().map_err(|e| format!("nats server {s:?}: {e}")))
            .collect::<Result<_, _>>()?;
        let mut options = async_nats::ConnectOptions::new();
        if let Some(token) = &self.config.token {
            options = options.token(token.clone());
        }
        if let (Some(user), Some(pass)) = (&self.config.user, &self.config.pass) {
            options = options.user_and_password(user.clone(), pass.clone());
        }
        let client = options.connect(servers).await.map_err(|e| format!("nats connect: {e}"))?;
        let prefix = self.prefix().to_string();
        let mut subscription =
            client.subscribe(format!("{prefix}.>")).await.map_err(|e| format!("nats subscribe: {e}"))?;
        let ctx = ctx.clone();
        let task = tokio::spawn(async move {
            while let Some(message) = subscription.next().await {
                let fallback = fallback_topic(message.subject.as_str(), &prefix, '.');
                super::deliver_broadcast(&ctx, "nats", &message.payload, fallback);
            }
        });
        gatecast_core::dp_info!("gatecast-proxy [nats]: connected, subscribed to {}.>", self.prefix());
        *self.state.lock().await = Some((client, task));
        Ok(())
    }

    async fn stop(&self, _ctx: &TransportContext) {
        if let Some((client, task)) = self.state.lock().await.take() {
            // Flush in-flight publishes before the socket goes away.
            let _ = client.flush().await;
            task.abort();
        }
    }

    async fn publish(&self, topic: &str, message: &BTreeMap<String, Value>, ctx: &TransportContext) {
        let Some(client) = self.state.lock().await.as_ref().map(|(c, _)| c.clone()) else { return };
        let payload = encode_broadcast(topic, message, &ctx.instance_id);
        if let Err(e) = client.publish(nats_subject(self.prefix(), topic), payload.into()).await {
            gatecast_core::dp_error!("gatecast-proxy [nats]: publish failed: {e}");
        }
    }
}
