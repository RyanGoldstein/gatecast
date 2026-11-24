//! RabbitMQ / AMQP 0-9-1 — TypeScript's `src/pubsub/plugins/amqp.ts`.
//!
//! Broadcast via a non-durable `topic` exchange; each instance declares its
//! OWN exclusive, auto-delete queue bound to `#` (a shared queue would
//! load-balance, so one instance would get each message). Routing key
//! `<prefix>.<topic>`, wildcards escaped; consumed with no-ack — live fan-out,
//! not a work queue.

use std::collections::BTreeMap;

use gatecast_core::broadcast::{amqp_routing_key, encode_broadcast, fallback_topic};
use gatecast_core::json::Value;
use lapin::options::{
    BasicConsumeOptions, BasicPublishOptions, ExchangeDeclareOptions, QueueBindOptions, QueueDeclareOptions,
};
use lapin::types::FieldTable;
use lapin::{BasicProperties, Channel, Connection, ConnectionProperties, ExchangeKind};
use tokio::sync::Mutex;
use tokio_stream::StreamExt;

use super::{AmqpConfig, PubSubTransport, TransportContext};

pub struct AmqpTransport {
    config: AmqpConfig,
    state: Mutex<Option<(Connection, Channel, tokio::task::JoinHandle<()>)>>,
}

impl AmqpTransport {
    pub fn new(config: AmqpConfig) -> Result<Self, String> {
        if config.url.as_deref().is_none_or(|u| u.trim().is_empty()) {
            return Err("the amqp transport needs a url".into());
        }
        Ok(AmqpTransport { config, state: Mutex::new(None) })
    }

    fn exchange(&self) -> &str {
        self.config.exchange.as_deref().unwrap_or("proxy.pubsub")
    }

    fn prefix(&self) -> &str {
        self.config.subject_prefix.as_deref().unwrap_or("proxy.pubsub")
    }
}

#[async_trait::async_trait]
impl PubSubTransport for AmqpTransport {
    fn name(&self) -> &str {
        "amqp"
    }

    async fn start(&self, ctx: &TransportContext) -> Result<(), String> {
        let properties = ConnectionProperties::default()
            .with_executor(tokio_executor_trait::Tokio::current())
            .with_reactor(tokio_reactor_trait::Tokio);
        let connection = Connection::connect(self.config.url.as_deref().unwrap_or_default(), properties)
            .await
            .map_err(|e| format!("amqp connect: {e}"))?;
        let channel = connection.create_channel().await.map_err(|e| e.to_string())?;
        let exchange = self.exchange();
        channel
            .exchange_declare(exchange, ExchangeKind::Topic, ExchangeDeclareOptions { durable: false, ..Default::default() }, FieldTable::default())
            .await
            .map_err(|e| format!("exchange: {e}"))?;
        // Exclusive + auto-delete: private to this instance, reclaimed with it.
        let queue = channel
            .queue_declare("", QueueDeclareOptions { exclusive: true, auto_delete: true, ..Default::default() }, FieldTable::default())
            .await
            .map_err(|e| format!("queue: {e}"))?;
        channel
            .queue_bind(queue.name().as_str(), exchange, "#", QueueBindOptions::default(), FieldTable::default())
            .await
            .map_err(|e| format!("bind: {e}"))?;
        let mut consumer = channel
            .basic_consume(queue.name().as_str(), "", BasicConsumeOptions { no_ack: true, ..Default::default() }, FieldTable::default())
            .await
            .map_err(|e| format!("consume: {e}"))?;
        let (prefix, ctx) = (self.prefix().to_string(), ctx.clone());
        let task = tokio::spawn(async move {
            while let Some(delivery) = consumer.next().await {
                match delivery {
                    Ok(d) => {
                        let fallback = fallback_topic(d.routing_key.as_str(), &prefix, '.');
                        super::deliver_broadcast(&ctx, "amqp", &d.data, fallback);
                    }
                    Err(e) => gatecast_core::dp_error!("gatecast-proxy [amqp]: consumer error: {e}"),
                }
            }
        });
        gatecast_core::dp_info!("gatecast-proxy [amqp]: connected, consuming {exchange} on an exclusive queue");
        *self.state.lock().await = Some((connection, channel, task));
        Ok(())
    }

    async fn stop(&self, _ctx: &TransportContext) {
        if let Some((connection, channel, task)) = self.state.lock().await.take() {
            let _ = channel.close(200, "stopping").await;
            let _ = connection.close(200, "stopping").await;
            task.abort();
        }
    }

    async fn publish(&self, topic: &str, message: &BTreeMap<String, Value>, ctx: &TransportContext) {
        let Some(channel) = self.state.lock().await.as_ref().map(|(_, c, _)| c.clone()) else { return };
        let payload = encode_broadcast(topic, message, &ctx.instance_id);
        if let Err(e) = channel
            .basic_publish(self.exchange(), &amqp_routing_key(self.prefix(), topic), BasicPublishOptions::default(), payload.as_bytes(), BasicProperties::default())
            .await
        {
            gatecast_core::dp_error!("gatecast-proxy [amqp]: publish failed: {e}");
        }
    }
}
