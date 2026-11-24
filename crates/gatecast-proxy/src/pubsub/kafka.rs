//! Kafka — TypeScript's `src/pubsub/plugins/kafka.ts`.
//!
//! Broadcast over ONE topic, filtered locally. Produced with the pub-sub topic
//! as the key and partitioned by Kafka's murmur2 (`gatecast_core::broadcast::
//! kafka_partition`, kafkajs's default) — so one topic's messages stay on one
//! partition, in order, whichever runtime produced them.
//!
//! ⚠ Consumption DIFFERS in mechanism, not in effect: kafkajs joins a consumer
//! group per instance (`<groupPrefix>-<instanceId>`) to turn Kafka's queue
//! semantics into fan-out; this reads every partition directly from LATEST,
//! with no group at all. Same delivery — every instance sees every message
//! published after it started — without leaving a disposable consumer group
//! behind per pod. `group_prefix` is accepted and unused.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use gatecast_core::broadcast::{encode_broadcast, kafka_partition};
use gatecast_core::json::Value;
use rskafka::client::partition::{Compression, OffsetAt, PartitionClient, UnknownTopicHandling};
use rskafka::client::{Client, ClientBuilder, Credentials, SaslConfig};
use rskafka::record::Record;
use tokio::sync::Mutex;

use super::{KafkaConfig, PubSubTransport, TransportContext};

const REFRESH: Duration = Duration::from_secs(60);

struct State {
    client: Arc<Client>,
    producers: Mutex<BTreeMap<i32, Arc<PartitionClient>>>,
    partitions: Arc<Mutex<Vec<i32>>>,
    task: tokio::task::JoinHandle<()>,
}

pub struct KafkaTransport {
    config: KafkaConfig,
    state: Mutex<Option<Arc<State>>>,
}

impl KafkaTransport {
    pub fn new(config: KafkaConfig) -> Result<Self, String> {
        if config.brokers.as_deref().is_none_or(|b| b.trim().is_empty()) {
            return Err("the kafka transport needs brokers".into());
        }
        if let Some(m) = &config.sasl_mechanism {
            sasl(m, "", "")?;
        }
        Ok(KafkaTransport { config, state: Mutex::new(None) })
    }

    fn topic(&self) -> String {
        self.config.topic.clone().unwrap_or_else(|| "proxy.pubsub".into())
    }
}

fn sasl(mechanism: &str, user: &str, pass: &str) -> Result<SaslConfig, String> {
    let credentials = Credentials::new(user.to_string(), pass.to_string());
    match mechanism.to_ascii_lowercase().as_str() {
        "plain" => Ok(SaslConfig::Plain(credentials)),
        "scram-sha-256" => Ok(SaslConfig::ScramSha256(credentials)),
        "scram-sha-512" => Ok(SaslConfig::ScramSha512(credentials)),
        other => Err(format!("unsupported kafka SASL mechanism {other:?} (plain, scram-sha-256, scram-sha-512)")),
    }
}

async fn partitions(client: &Client, topic: &str) -> Result<Vec<i32>, String> {
    let topics = client.list_topics().await.map_err(|e| e.to_string())?;
    Ok(topics.into_iter().find(|t| t.name == topic).map(|t| t.partitions.into_iter().collect()).unwrap_or_default())
}

/// Create the topic when it does not exist, with the BROKER's defaults for
/// partitions and replication (-1, -1). Without this a fresh deployment drops
/// every message until someone creates the topic by hand — the consumer finds
/// no partitions and publish has nowhere to go. TypeScript does the same with
/// kafkajs's admin client. Already existing is success; any other failure is
/// logged and left to the periodic refresh (a broker that forbids creation
/// needs the topic made by its operator).
async fn ensure_topic(client: &Client, topic: &str) {
    if !partitions(client, topic).await.unwrap_or_default().is_empty() {
        return;
    }
    let controller = match client.controller_client() {
        Ok(c) => c,
        Err(e) => return gatecast_core::dp_error!("gatecast-proxy [kafka]: cannot create topic {topic}: {e}"),
    };
    match controller.create_topic(topic, -1, -1, 5_000).await {
        Ok(()) => gatecast_core::dp_info!("gatecast-proxy [kafka]: created topic {topic}"),
        Err(rskafka::client::error::Error::ServerError { protocol_error: rskafka::client::error::ProtocolError::TopicAlreadyExists, .. }) => {}
        Err(e) => gatecast_core::dp_error!("gatecast-proxy [kafka]: cannot create topic {topic}: {e}"),
    }
}

/// One partition, from LATEST, forever.
async fn consume(partition: PartitionClient, ctx: TransportContext) {
    let mut offset = match partition.get_offset(OffsetAt::Latest).await {
        Ok(o) => o,
        Err(e) => return gatecast_core::dp_error!("gatecast-proxy [kafka]: partition {}: {e}", partition.partition()),
    };
    loop {
        match partition.fetch_records(offset, 1..1_048_576, 500).await {
            Ok((records, _high)) => {
                for r in records {
                    offset = r.offset + 1;
                    if let Some(value) = &r.record.value {
                        super::deliver_broadcast(&ctx, "kafka", value, None);
                    }
                }
            }
            Err(e) => {
                gatecast_core::dp_error!("gatecast-proxy [kafka]: partition {} fetch: {e}", partition.partition());
                tokio::time::sleep(Duration::from_secs(1)).await;
                // An offset the broker no longer holds (retention passed it)
                // never recovers: restart from LATEST — history is not wanted.
                if e.to_string().contains("OffsetOutOfRange") {
                    if let Ok(latest) = partition.get_offset(OffsetAt::Latest).await {
                        offset = latest;
                    }
                }
            }
        }
    }
}

#[async_trait::async_trait]
impl PubSubTransport for KafkaTransport {
    fn name(&self) -> &str {
        "kafka"
    }

    async fn start(&self, ctx: &TransportContext) -> Result<(), String> {
        let brokers: Vec<String> =
            self.config.brokers.as_deref().unwrap_or_default().split(',').map(|b| b.trim().to_string()).collect();
        let mut builder = ClientBuilder::new(brokers).client_id(format!("gatecast-{}", ctx.instance_id));
        if self.config.ssl == Some(true) {
            let mut roots = rustls::RootCertStore::empty();
            roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
            let tls = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
                .with_safe_default_protocol_versions()
                .map_err(|e| e.to_string())?
                .with_root_certificates(roots)
                .with_no_client_auth();
            builder = builder.tls_config(Arc::new(tls));
        }
        if let Some(mechanism) = &self.config.sasl_mechanism {
            builder = builder.sasl_config(sasl(
                mechanism,
                self.config.sasl_username.as_deref().unwrap_or_default(),
                self.config.sasl_password.as_deref().unwrap_or_default(),
            )?);
        }
        let client = Arc::new(builder.build().await.map_err(|e| format!("kafka connect: {e}"))?);
        let topic = self.topic();
        ensure_topic(&client, &topic).await;
        let (known, client2, ctx2, topic2) = (Arc::new(Mutex::new(Vec::<i32>::new())), Arc::clone(&client), ctx.clone(), topic.clone());
        let watched = Arc::clone(&known);
        // Every partition, picked up again on each refresh (new partitions
        // after a resize start at LATEST, as any newcomer).
        let task = tokio::spawn(async move {
            let mut consumers: BTreeMap<i32, tokio::task::JoinHandle<()>> = BTreeMap::new();
            loop {
                match partitions(&client2, &topic2).await {
                    Ok(list) => {
                        for p in &list {
                            if consumers.contains_key(p) {
                                continue;
                            }
                            match client2.partition_client(topic2.clone(), *p, UnknownTopicHandling::Retry).await {
                                Ok(pc) => {
                                    consumers.insert(*p, tokio::spawn(consume(pc, ctx2.clone())));
                                }
                                Err(e) => gatecast_core::dp_error!("gatecast-proxy [kafka]: partition {p}: {e}"),
                            }
                        }
                        *watched.lock().await = list;
                    }
                    Err(e) => gatecast_core::dp_error!("gatecast-proxy [kafka]: listing {topic2}: {e}"),
                }
                tokio::time::sleep(REFRESH).await;
            }
        });
        gatecast_core::dp_info!("gatecast-proxy [kafka]: connected, consuming {topic} from LATEST");
        *self.state.lock().await =
            Some(Arc::new(State { client, producers: Mutex::new(BTreeMap::new()), partitions: known, task }));
        Ok(())
    }

    async fn stop(&self, _ctx: &TransportContext) {
        if let Some(state) = self.state.lock().await.take() {
            state.task.abort();
        }
    }

    async fn publish(&self, topic: &str, message: &BTreeMap<String, Value>, ctx: &TransportContext) {
        let Some(state) = self.state.lock().await.clone() else { return };
        let mut list = state.partitions.lock().await.clone();
        if list.is_empty() {
            list = partitions(&state.client, &self.topic()).await.unwrap_or_default();
        }
        if list.is_empty() {
            return gatecast_core::dp_error!("gatecast-proxy [kafka]: topic {} has no partitions; message for \"{topic}\" dropped", self.topic());
        }
        list.sort_unstable();
        let partition = list[kafka_partition(topic.as_bytes(), list.len() as u32) as usize];
        let producer = {
            let mut producers = state.producers.lock().await;
            match producers.get(&partition) {
                Some(p) => Arc::clone(p),
                None => match state.client.partition_client(self.topic(), partition, UnknownTopicHandling::Retry).await {
                    Ok(p) => Arc::clone(producers.entry(partition).or_insert(Arc::new(p))),
                    Err(e) => return gatecast_core::dp_error!("gatecast-proxy [kafka]: partition {partition}: {e}"),
                },
            }
        };
        let record = Record {
            key: Some(topic.as_bytes().to_vec()),
            value: Some(encode_broadcast(topic, message, &ctx.instance_id).into_bytes()),
            headers: BTreeMap::new(),
            timestamp: rskafka::chrono::DateTime::from_timestamp_millis(
                std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis() as i64).unwrap_or(0),
            )
            .unwrap_or_default(),
        };
        if let Err(e) = producer.produce(vec![record], Compression::NoCompression).await {
            gatecast_core::dp_error!("gatecast-proxy [kafka]: publish failed: {e}");
        }
    }
}
