//! AWS SNS — TypeScript's `src/pubsub/plugins/sns.ts` and `_sns-signature.ts`.
//!
//! This instance subscribes its OWN publish endpoint (`<endpoint_url><publish
//! path>/sns`) to the topic over HTTPS, publishes local messages to the topic,
//! and unwraps the SNS envelope when it comes back ([`PubSubTransport::decode`]).
//!
//! ⚠ The publish endpoint has to be reachable from the public internet for SNS
//! to deliver at all, so the SIGNATURE is what separates a real delivery from
//! anyone who guessed the URL. Verified by default, before any field is acted
//! on (above all before fetching `SubscribeURL`): topic pinned, certificate
//! fetched only over https from an AWS-owned host, a one-hour replay window,
//! RSA-SHA1 (v1) or RSA-SHA256 (v2) over `gatecast_core::broadcast::
//! sns_string_to_sign`. A verified delivery stands in for internal provenance
//! (`Decoded::Message { verified }`); with verification OFF it does not, so the
//! publish still needs an internal caller — fail-closed, where TypeScript
//! serves it and warns.

use std::collections::BTreeMap;
use std::sync::Arc;

use base64::Engine;
use gatecast_core::broadcast::{parse_iso8601_ms, sns_cert_host_trusted, sns_string_to_sign};
use gatecast_core::json::Value;
use tokio::sync::Mutex;

use super::rest::Http;
use super::{Decoded, PubSubTransport, SnsConfig, TransportContext};

/// Fetches a signing certificate (PEM). Injected by tests, as TypeScript's
/// `fetchCert`.
pub type CertFetcher =
    Arc<dyn Fn(String) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<String, String>> + Send>> + Send + Sync>;

const MAX_AGE_MS: i64 = 3_600_000;

pub struct SnsTransport {
    config: SnsConfig,
    client: Mutex<Option<aws_sdk_sns::Client>>,
    subscription: Mutex<Option<String>>,
    certs: Mutex<BTreeMap<String, String>>,
    fetch_cert: CertFetcher,
    http: Http,
}

fn now_ms() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis() as i64).unwrap_or(0)
}

impl SnsTransport {
    pub fn new(config: SnsConfig) -> Result<Self, String> {
        if config.topic_arn.as_deref().is_none_or(|t| t.trim().is_empty())
            || config.endpoint_url.as_deref().is_none_or(|e| e.trim().is_empty())
        {
            return Err("the sns transport needs topic_arn and endpoint_url".into());
        }
        let http = Http::new();
        let fetcher_http = http.clone();
        let fetch_cert: CertFetcher = Arc::new(move |url: String| {
            let http = fetcher_http.clone();
            Box::pin(async move {
                let (status, body) = http.send("GET", &url, &[], None).await?;
                if status != 200 {
                    return Err(format!("certificate fetch failed: HTTP {status}"));
                }
                String::from_utf8(body).map_err(|e| e.to_string())
            })
        });
        Ok(SnsTransport {
            config,
            client: Mutex::new(None),
            subscription: Mutex::new(None),
            certs: Mutex::new(BTreeMap::new()),
            fetch_cert,
            http,
        })
    }

    /// Replace the certificate fetcher (tests).
    pub fn with_cert_fetcher(mut self, fetcher: CertFetcher) -> Self {
        self.fetch_cert = fetcher;
        self
    }

    async fn client(&self) -> aws_sdk_sns::Client {
        let mut guard = self.client.lock().await;
        if guard.is_none() {
            let config = super::kinesis_or_sns_config(&self.config.region, &self.config.aws_endpoint).await;
            *guard = Some(aws_sdk_sns::Client::new(&config));
        }
        guard.clone().expect("set above")
    }

    /// TypeScript's `verifySnsSignature`: `Err(reason)` on any failure.
    pub async fn verify(&self, message: &gatecast_core::json::Map) -> Result<(), String> {
        let text = |k: &str| match message.get(k) {
            Some(Value::String(s)) => Some(s.clone()),
            _ => None,
        };
        let signature = text("Signature").filter(|s| !s.is_empty()).ok_or("missing Signature")?;
        let cert_url = text("SigningCertURL").or_else(|| text("SigningCertUrl")).filter(|s| !s.is_empty()).ok_or("missing SigningCertURL")?;
        let version = match message.get("SignatureVersion") {
            None | Some(Value::Null) => "1".to_string(),
            Some(Value::String(s)) => s.clone(),
            Some(other) => other.to_string(),
        };
        let algorithm: &'static dyn ring::signature::VerificationAlgorithm = match version.as_str() {
            "1" => &ring::signature::RSA_PKCS1_2048_8192_SHA1_FOR_LEGACY_USE_ONLY,
            "2" => &ring::signature::RSA_PKCS1_2048_8192_SHA256,
            other => return Err(format!("unsupported SignatureVersion {other}")),
        };
        // Topic pinning: a valid signature proves AWS sent it, not that it is OURS.
        if let Some(arn) = &self.config.topic_arn {
            if text("TopicArn").as_deref() != Some(arn.as_str()) {
                return Err(format!("unexpected TopicArn {}", message.get("TopicArn").map(Value::to_string).unwrap_or("undefined".into())));
            }
        }
        let parsed: http::Uri = cert_url.parse().map_err(|_| "malformed SigningCertURL")?;
        if parsed.scheme_str() != Some("https") {
            return Err("SigningCertURL is not https".into());
        }
        let host = parsed.host().unwrap_or_default();
        if !sns_cert_host_trusted(host) {
            return Err(format!("SigningCertURL host not trusted: {host}"));
        }
        // Replay window: a captured message stays validly signed forever otherwise.
        if let Some(at) = text("Timestamp").as_deref().and_then(parse_iso8601_ms) {
            if now_ms() - at > MAX_AGE_MS {
                return Err("message too old".into());
            }
        }
        let cached = self.certs.lock().await.get(&cert_url).cloned();
        let pem = match cached {
            Some(pem) => pem,
            None => {
                let pem = (self.fetch_cert)(cert_url.clone()).await.map_err(|e| format!("certificate fetch failed: {e}"))?;
                self.certs.lock().await.insert(cert_url.clone(), pem.clone());
                pem
            }
        };
        let payload = sns_string_to_sign(message)?;
        let der = rustls_pemfile::certs(&mut pem.as_bytes())
            .next()
            .ok_or("verification error: no certificate in PEM")?
            .map_err(|e| format!("verification error: {e}"))?;
        let (_, cert) = x509_parser::parse_x509_certificate(&der).map_err(|e| format!("verification error: {e}"))?;
        let key = cert.public_key().subject_public_key.data.to_vec();
        let signature = base64::engine::general_purpose::STANDARD.decode(signature.as_bytes()).map_err(|e| format!("verification error: {e}"))?;
        ring::signature::UnparsedPublicKey::new(algorithm, key)
            .verify(payload.as_bytes(), &signature)
            .map_err(|_| "signature mismatch".to_string())
    }
}

#[async_trait::async_trait]
impl PubSubTransport for SnsTransport {
    fn name(&self) -> &str {
        "sns"
    }

    async fn start(&self, ctx: &TransportContext) -> Result<(), String> {
        let endpoint = format!("{}{}/sns", self.config.endpoint_url.as_deref().unwrap_or_default(), ctx.publish_path());
        let result = self
            .client()
            .await
            .subscribe()
            .topic_arn(self.config.topic_arn.clone().unwrap_or_default())
            .protocol("https")
            .endpoint(&endpoint)
            .send()
            .await;
        match result {
            Ok(out) => {
                let arn = out.subscription_arn().map(str::to_string);
                gatecast_core::dp_info!("gatecast-proxy [sns]: subscription requested: {}", arn.as_deref().unwrap_or("undefined"));
                *self.subscription.lock().await = arn;
            }
            // As TypeScript: logged, not fatal — the pod still serves its own subscribers.
            Err(e) => gatecast_core::dp_error!("gatecast-proxy [sns]: subscription failed: {e:?}"),
        }
        Ok(())
    }

    async fn stop(&self, _ctx: &TransportContext) {
        let Some(arn) = self.subscription.lock().await.take() else { return };
        // SNS's placeholder before the handshake: nothing to unsubscribe yet.
        if arn == "pending confirmation" {
            return;
        }
        match self.client().await.unsubscribe().subscription_arn(&arn).send().await {
            Ok(_) => gatecast_core::dp_info!("gatecast-proxy [sns]: unsubscribed: {arn}"),
            Err(e) => gatecast_core::dp_error!("gatecast-proxy [sns]: unsubscribe failed: {e:?}"),
        }
    }

    async fn publish(&self, _topic: &str, message: &gatecast_core::json::Map, _ctx: &TransportContext) {
        // The topic travels inside the message body; decode reads it back out.
        let body = Value::Object(message.clone()).to_string();
        if let Err(e) = self
            .client()
            .await
            .publish()
            .topic_arn(self.config.topic_arn.clone().unwrap_or_default())
            .message(body)
            .send()
            .await
        {
            gatecast_core::dp_error!("gatecast-proxy [sns]: publish failed: {e:?}");
        }
    }

    async fn decode(&self, body: &[u8], headers: &http::HeaderMap, url_topic: &str, _ctx: &TransportContext) -> Decoded {
        // Not an SNS envelope: a direct POST, which the endpoint handles itself
        // (and which needs internal provenance, as any publish).
        let Some(kind) = headers.get("x-amz-sns-message-type").and_then(|v| v.to_str().ok()).map(str::to_string) else {
            let _ = url_topic;
            return Decoded::NotDecoded;
        };
        let Some(Value::Object(envelope)) = std::str::from_utf8(body).ok().and_then(gatecast_core::json::parse) else {
            return Decoded::Refused("SNS envelope is not JSON".into());
        };
        let verified = self.config.verify_signatures != Some(false);
        if verified {
            if let Err(reason) = self.verify(&envelope).await {
                gatecast_core::dp_error!("gatecast-proxy [sns]: rejected unverified SNS message: {reason}");
                return Decoded::Refused("SNS signature verification failed".into());
            }
        } else {
            gatecast_core::dp_warn!("gatecast-proxy [sns]: SNS signature verification is DISABLED");
        }
        match kind.as_str() {
            "SubscriptionConfirmation" => {
                let Some(Value::String(url)) = envelope.get("SubscribeURL") else {
                    return Decoded::Refused("Missing SubscribeURL".into());
                };
                match self.http.send("GET", url, &[], None).await {
                    Ok(_) => gatecast_core::dp_info!("gatecast-proxy [sns]: subscription confirmed"),
                    Err(e) => return Decoded::Refused(format!("confirming the subscription failed: {e}")),
                }
                Decoded::Handled
            }
            "UnsubscribeConfirmation" => {
                gatecast_core::dp_info!("gatecast-proxy [sns]: unsubscribe confirmation received");
                Decoded::Handled
            }
            "Notification" => {
                let Some(Value::String(inner)) = envelope.get("Message") else {
                    return Decoded::Refused("Missing SNS Message field".into());
                };
                let Some(Value::Object(message)) = gatecast_core::json::parse(inner) else {
                    return Decoded::Refused("SNS Message is not a JSON object".into());
                };
                let topic = match message.get("topic") {
                    Some(Value::String(t)) => t.clone(),
                    _ => url_topic.to_string(),
                };
                Decoded::Message { topic, body: inner.clone().into_bytes(), verified }
            }
            other => {
                gatecast_core::dp_warn!("gatecast-proxy [sns]: ignoring unknown SNS message type: {other}");
                Decoded::Handled
            }
        }
    }
}
