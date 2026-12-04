//! MQTT — TypeScript's `src/pubsub/plugins/mqtt.ts`.
//!
//! Broadcast: subscribes to `<prefix>/#`, publishes the envelope on
//! `<prefix>/<topic>` (wildcards escaped). The client id is per instance — a
//! shared one makes the broker evict the older session, so two replicas would
//! disconnect each other. Re-subscribes on every (re)connect, the session
//! being clean.
//!
//! TLS: `mqtts://` with the system roots, or `tls` — a CA that replaces the
//! roots (as Node's `ca` does) and a client certificate (AWS IoT Core, any
//! broker requiring mutual TLS). ⚠ rumqttc carries its own rustls (0.22, not
//! the proxy's 0.23), so the config is built with ITS re-export.

use std::time::Duration;

use gatecast_core::broadcast::{encode_broadcast, fallback_topic, mqtt_qos, mqtt_topic};
use rumqttc::{AsyncClient, Event, MqttOptions, Packet, QoS, Transport};
use tokio::sync::Mutex;

use super::{MqttConfig, PubSubTransport, TransportContext};

pub struct MqttTransport {
    config: MqttConfig,
    /// Built once from `config.tls`, checked at `new`.
    tls: Option<std::sync::Arc<rumqttc::tokio_rustls::rustls::ClientConfig>>,
    state: Mutex<Option<(AsyncClient, tokio::task::JoinHandle<()>)>>,
}

fn qos(config: &MqttConfig) -> QoS {
    match mqtt_qos(config.qos) {
        1 => QoS::AtLeastOnce,
        2 => QoS::ExactlyOnce,
        _ => QoS::AtMostOnce,
    }
}

/// `mqtt://host:port` / `mqtts://…` (also `tcp://`, `ssl://`).
fn parse_url(url: &str) -> Result<(bool, String, u16), String> {
    let (tls, rest) = match url.split_once("://") {
        Some(("mqtt" | "tcp", rest)) => (false, rest),
        Some(("mqtts" | "ssl", rest)) => (true, rest),
        _ => return Err(format!("unsupported mqtt url {url:?} (mqtt://, mqtts://)")),
    };
    let authority = rest.split('/').next().unwrap_or(rest);
    let hostport = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
    let (host, port) = match hostport.rsplit_once(':') {
        Some((h, p)) => (h.trim_matches(['[', ']']).to_string(), p.parse().map_err(|_| format!("bad port in {url:?}"))?),
        None => (hostport.to_string(), if tls { 8883 } else { 1883 }),
    };
    Ok((tls, host, port))
}

/// The client id: `<prefix>-<instance id>`, prefix default `gatecast`.
pub fn client_id(config: &MqttConfig, instance_id: &str) -> String {
    format!("{}-{instance_id}", config.client_id_prefix.as_deref().unwrap_or("gatecast"))
}

/// `tls`, as rumqttc's rustls takes it. Every refusal names the field.
fn tls_config(tls: &super::MqttTls) -> Result<rumqttc::tokio_rustls::rustls::ClientConfig, String> {
    use rumqttc::tokio_rustls::rustls::{ClientConfig, RootCertStore};
    let pem = |field: &str, value: &str| crate::tls::read_pem(value).map_err(|e| format!("mqtt tls.{field}: {e}"));
    let roots = match &tls.ca {
        Some(ca) => {
            let mut store = RootCertStore::empty();
            let text = pem("ca", ca)?;
            for cert in rustls_pemfile::certs(&mut text.as_bytes()) {
                store.add(cert.map_err(|e| format!("mqtt tls.ca: {e}"))?).map_err(|e| format!("mqtt tls.ca: {e}"))?;
            }
            if store.is_empty() {
                return Err("mqtt tls.ca: no certificate in it".into());
            }
            store
        }
        None => RootCertStore { roots: webpki_roots::TLS_SERVER_ROOTS.to_vec() },
    };
    let builder = ClientConfig::builder().with_root_certificates(roots);
    match (&tls.cert, &tls.key) {
        (None, None) => Ok(builder.with_no_client_auth()),
        (Some(cert), Some(key)) => {
            let cert_text = pem("cert", cert)?;
            let certs = rustls_pemfile::certs(&mut cert_text.as_bytes())
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| format!("mqtt tls.cert: {e}"))?;
            if certs.is_empty() {
                return Err("mqtt tls.cert: no certificate in it".into());
            }
            let key_text = pem("key", key)?;
            let key = rustls_pemfile::private_key(&mut key_text.as_bytes())
                .map_err(|e| format!("mqtt tls.key: {e}"))?
                .ok_or("mqtt tls.key: no private key in it")?;
            builder.with_client_auth_cert(certs, key).map_err(|e| format!("mqtt tls: the client certificate was refused ({e})"))
        }
        _ => Err("mqtt tls: cert and key go together".into()),
    }
}

impl MqttTransport {
    pub fn new(config: MqttConfig) -> Result<Self, String> {
        let (secure, _, _) = parse_url(config.url.as_deref().ok_or("the mqtt transport needs a url")?)?;
        if config.client_id_prefix.as_deref() == Some("") {
            return Err("mqtt clientIdPrefix: empty".into());
        }
        let tls = match &config.tls {
            Some(_) if !secure => return Err("mqtt tls needs an mqtts:// url".into()),
            Some(tls) => Some(std::sync::Arc::new(tls_config(tls)?)),
            None => None,
        };
        Ok(MqttTransport { config, tls, state: Mutex::new(None) })
    }

    fn prefix(&self) -> &str {
        self.config.subject_prefix.as_deref().unwrap_or("proxy/pubsub")
    }
}

#[async_trait::async_trait]
impl PubSubTransport for MqttTransport {
    fn name(&self) -> &str {
        "mqtt"
    }

    async fn start(&self, ctx: &TransportContext) -> Result<(), String> {
        let (tls, host, port) = parse_url(self.config.url.as_deref().unwrap_or_default())?;
        let mut options = MqttOptions::new(client_id(&self.config, &ctx.instance_id), host, port);
        options.set_clean_session(true).set_keep_alive(Duration::from_secs(30));
        if let Some(user) = &self.config.username {
            options.set_credentials(user.clone(), self.config.password.clone().unwrap_or_default());
        }
        if let Some(config) = &self.tls {
            options.set_transport(Transport::tls_with_config(rumqttc::TlsConfiguration::Rustls(config.clone())));
        } else if tls {
            options.set_transport(Transport::tls_with_default_config());
        }
        let (client, mut events) = AsyncClient::new(options, 64);
        let (prefix, qos, ctx, subscriber) = (self.prefix().to_string(), qos(&self.config), ctx.clone(), client.clone());
        let task = tokio::spawn(async move {
            loop {
                match events.poll().await {
                    Ok(Event::Incoming(Packet::ConnAck(_))) => {
                        if let Err(e) = subscriber.subscribe(format!("{prefix}/#"), qos).await {
                            gatecast_core::dp_error!("gatecast-proxy [mqtt]: subscribe failed: {e}");
                        }
                    }
                    Ok(Event::Incoming(Packet::Publish(p))) => {
                        let fallback = fallback_topic(&p.topic, &prefix, '/');
                        super::deliver_broadcast(&ctx, "mqtt", &p.payload, fallback);
                    }
                    Ok(_) => {}
                    Err(e) => {
                        gatecast_core::dp_error!("gatecast-proxy [mqtt]: client error: {e}");
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                }
            }
        });
        gatecast_core::dp_info!("gatecast-proxy [mqtt]: connecting, subscribing to {}/#", self.prefix());
        *self.state.lock().await = Some((client, task));
        Ok(())
    }

    async fn stop(&self, _ctx: &TransportContext) {
        if let Some((client, task)) = self.state.lock().await.take() {
            let _ = client.disconnect().await;
            tokio::time::sleep(Duration::from_millis(50)).await;
            task.abort();
        }
    }

    async fn publish(&self, topic: &str, message: &gatecast_core::json::Map, ctx: &TransportContext) {
        let Some(client) = self.state.lock().await.as_ref().map(|(c, _)| c.clone()) else { return };
        let payload = encode_broadcast(topic, message, &ctx.instance_id);
        if let Err(e) = client.publish(mqtt_topic(self.prefix(), topic), qos(&self.config), false, payload).await {
            gatecast_core::dp_error!("gatecast-proxy [mqtt]: publish failed: {e}");
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn urls() {
        assert_eq!(super::parse_url("mqtt://b:1884").unwrap(), (false, "b".into(), 1884));
        assert_eq!(super::parse_url("mqtts://u:p@b").unwrap(), (true, "b".into(), 8883));
        assert!(super::parse_url("http://b").is_err());
    }
}
