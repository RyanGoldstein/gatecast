//! PostgreSQL LISTEN/NOTIFY — TypeScript's `src/pubsub/plugins/postgres.ts`.
//!
//! Broadcast, filtered locally, with no new infrastructure. Two dedicated
//! connections: the listener (occupied for life, never from an application
//! pool) and the notifier. A NOTIFY payload is capped at 8000 bytes; a larger
//! message is dropped with an error, never truncated. TLS per the URL's
//! `sslmode` (rustls, web PKI roots).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use gatecast_core::broadcast::{encode_broadcast, postgres_channel, POSTGRES_MAX_PAYLOAD};
use gatecast_core::json::Value;
use tokio::sync::Mutex;
use tokio_postgres::AsyncMessage;

use super::{PostgresConfig, PubSubTransport, TransportContext};

pub struct PostgresTransport {
    config: PostgresConfig,
    state: Mutex<Option<(Arc<tokio_postgres::Client>, tokio::task::JoinHandle<()>)>>,
}

fn tls() -> Result<tokio_postgres_rustls::MakeRustlsConnect, String> {
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let config = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .with_safe_default_protocol_versions()
        .map_err(|e| e.to_string())?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(tokio_postgres_rustls::MakeRustlsConnect::new(config))
}

impl PostgresTransport {
    pub fn new(config: PostgresConfig) -> Result<Self, String> {
        let url = config.url.as_deref().ok_or("the postgres transport needs a url")?;
        url.parse::<tokio_postgres::Config>().map_err(|e| format!("postgres url: {e}"))?;
        Ok(PostgresTransport { config, state: Mutex::new(None) })
    }

    fn channel(&self) -> String {
        postgres_channel(self.config.channel.as_deref())
    }
}

#[async_trait::async_trait]
impl PubSubTransport for PostgresTransport {
    fn name(&self) -> &str {
        "postgres"
    }

    async fn start(&self, ctx: &TransportContext) -> Result<(), String> {
        let url = self.config.url.clone().unwrap_or_default();
        let channel = self.channel();
        // The listener: connected, LISTENing, and its notifications pumped.
        let (listener, mut connection) =
            tokio_postgres::connect(&url, tls()?).await.map_err(|e| format!("postgres connect: {e}"))?;
        let (ctx2, channel2) = (ctx.clone(), channel.clone());
        let pump = tokio::spawn(async move {
            loop {
                match std::future::poll_fn(|cx| connection.poll_message(cx)).await {
                    Some(Ok(AsyncMessage::Notification(n))) if n.channel() == channel2 && !n.payload().is_empty() => {
                        super::deliver_broadcast(&ctx2, "postgres", n.payload().as_bytes(), None);
                    }
                    Some(Ok(_)) => {}
                    Some(Err(e)) => {
                        gatecast_core::dp_error!("gatecast-proxy [postgres]: listener error: {e}");
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                    None => return gatecast_core::dp_error!("gatecast-proxy [postgres]: listener connection closed"),
                }
            }
        });
        listener.batch_execute(&format!("LISTEN {channel}")).await.map_err(|e| format!("LISTEN: {e}"))?;
        // Keep the listening client alive as long as the pump.
        let pump = tokio::spawn(async move {
            let _keep = listener;
            let _ = pump.await;
        });
        let (notifier, connection) =
            tokio_postgres::connect(&url, tls()?).await.map_err(|e| format!("postgres connect: {e}"))?;
        tokio::spawn(async move {
            if let Err(e) = connection.await {
                gatecast_core::dp_error!("gatecast-proxy [postgres]: notifier error: {e}");
            }
        });
        gatecast_core::dp_info!("gatecast-proxy [postgres]: connected, listening on {channel}");
        *self.state.lock().await = Some((Arc::new(notifier), pump));
        Ok(())
    }

    async fn stop(&self, _ctx: &TransportContext) {
        if let Some((_, pump)) = self.state.lock().await.take() {
            pump.abort();
        }
    }

    async fn publish(&self, topic: &str, message: &BTreeMap<String, Value>, ctx: &TransportContext) {
        let Some(notifier) = self.state.lock().await.as_ref().map(|(n, _)| Arc::clone(n)) else { return };
        let payload = encode_broadcast(topic, message, &ctx.instance_id);
        if payload.len() > POSTGRES_MAX_PAYLOAD {
            return gatecast_core::dp_error!(
                "gatecast-proxy [postgres]: message for \"{topic}\" exceeds the {POSTGRES_MAX_PAYLOAD}-byte NOTIFY limit and was dropped"
            );
        }
        // Parameterised: a quote in the payload is data, never SQL.
        if let Err(e) = notifier.execute("SELECT pg_notify($1, $2)", &[&self.channel(), &payload]).await {
            gatecast_core::dp_error!("gatecast-proxy [postgres]: publish failed: {e}");
        }
    }
}
