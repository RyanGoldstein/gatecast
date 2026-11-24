//! AWS Kinesis Data Streams — TypeScript's `src/pubsub/plugins/kinesis.ts`.
//!
//! Broadcast, filtered locally — but Kinesis is a log, not a bus: every
//! instance polls every shard from LATEST with its own iterators. Latency is
//! bounded below by the poll interval (default 1 s), `GetRecords` is billed
//! and capped at 5/s per shard (shared by every replica), and resharding is
//! picked up on the next shard refresh (default 60 s). Records are keyed by
//! pub-sub topic, so one topic stays on one shard, in order.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use aws_sdk_kinesis::primitives::Blob;
use aws_sdk_kinesis::types::ShardIteratorType;
use aws_sdk_kinesis::Client;
use gatecast_core::broadcast::encode_broadcast;
use gatecast_core::json::Value;
use tokio::sync::Mutex;

use super::{KinesisConfig, PubSubTransport, TransportContext};

pub struct KinesisTransport {
    config: KinesisConfig,
    state: Mutex<Option<(Arc<Client>, tokio::task::JoinHandle<()>)>>,
}

impl KinesisTransport {
    pub fn new(config: KinesisConfig) -> Result<Self, String> {
        if config.stream_name.as_deref().is_none_or(|s| s.trim().is_empty()) {
            return Err("the kinesis transport needs a stream_name".into());
        }
        Ok(KinesisTransport { config, state: Mutex::new(None) })
    }
}

async fn refresh(client: &Client, stream: &str, iterators: &mut BTreeMap<String, String>) -> Result<(), String> {
    let listed = client.list_shards().stream_name(stream).send().await.map_err(|e| format!("{e:?}"))?;
    for shard in listed.shards() {
        let id = shard.shard_id();
        if iterators.contains_key(id) {
            continue;
        }
        let it = client
            .get_shard_iterator()
            .stream_name(stream)
            .shard_id(id)
            .shard_iterator_type(ShardIteratorType::Latest)
            .send()
            .await
            .map_err(|e| format!("{e:?}"))?;
        if let Some(it) = it.shard_iterator() {
            iterators.insert(id.to_string(), it.to_string());
        }
    }
    Ok(())
}

#[async_trait::async_trait]
impl PubSubTransport for KinesisTransport {
    fn name(&self) -> &str {
        "kinesis"
    }

    async fn start(&self, ctx: &TransportContext) -> Result<(), String> {
        let client = Arc::new(Client::new(&super::kinesis_or_sns_config(&self.config.region, &self.config.aws_endpoint).await));
        let stream = self.config.stream_name.clone().unwrap_or_default();
        let poll = Duration::from_millis(self.config.poll_interval_ms.unwrap_or(1000));
        let refresh_every = Duration::from_millis(self.config.shard_refresh_ms.unwrap_or(60_000));
        let (poller, ctx, stream2) = (Arc::clone(&client), ctx.clone(), stream.clone());
        let task = tokio::spawn(async move {
            let mut iterators: BTreeMap<String, String> = BTreeMap::new();
            let mut since_refresh = refresh_every;
            loop {
                if since_refresh >= refresh_every {
                    if let Err(e) = refresh(&poller, &stream2, &mut iterators).await {
                        gatecast_core::dp_error!("gatecast-proxy [kinesis]: poll failed: {e}");
                    }
                    since_refresh = Duration::ZERO;
                }
                for (shard, iterator) in iterators.clone() {
                    match poller.get_records().shard_iterator(iterator).limit(500).send().await {
                        Ok(out) => {
                            for record in out.records() {
                                super::deliver_broadcast(&ctx, "kinesis", record.data().as_ref(), None);
                            }
                            match out.next_shard_iterator() {
                                Some(next) => {
                                    iterators.insert(shard, next.to_string());
                                }
                                // Closed by a reshard; the refresh picks up its children.
                                None => {
                                    iterators.remove(&shard);
                                }
                            }
                        }
                        Err(e) => {
                            gatecast_core::dp_error!("gatecast-proxy [kinesis]: shard {shard} read failed: {e:?}");
                            // An expired iterator never recovers; the refresh re-establishes it.
                            iterators.remove(&shard);
                        }
                    }
                }
                since_refresh += poll;
                tokio::time::sleep(poll).await;
            }
        });
        gatecast_core::dp_info!("gatecast-proxy [kinesis]: polling {stream} every {}ms", poll.as_millis());
        *self.state.lock().await = Some((client, task));
        Ok(())
    }

    async fn stop(&self, _ctx: &TransportContext) {
        if let Some((_, task)) = self.state.lock().await.take() {
            task.abort();
        }
    }

    async fn publish(&self, topic: &str, message: &BTreeMap<String, Value>, ctx: &TransportContext) {
        let Some(client) = self.state.lock().await.as_ref().map(|(c, _)| Arc::clone(c)) else { return };
        let data = encode_broadcast(topic, message, &ctx.instance_id);
        if let Err(e) = client
            .put_record()
            .stream_name(self.config.stream_name.clone().unwrap_or_default())
            .partition_key(topic)
            .data(Blob::new(data.into_bytes()))
            .send()
            .await
        {
            gatecast_core::dp_error!("gatecast-proxy [kinesis]: publish failed: {e:?}");
        }
    }
}
