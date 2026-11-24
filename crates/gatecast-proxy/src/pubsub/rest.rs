//! A small HTTPS client for the transports that speak plain HTTP to their
//! service (GCP Pub/Sub's REST API, SNS's signing-certificate fetch) — the
//! same rustls/ring stack as the Elasticsearch transport.

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;

type Connector = hyper_rustls::HttpsConnector<hyper_util::client::legacy::connect::HttpConnector>;

#[derive(Clone)]
pub(crate) struct Http {
    client: Client<Connector, Full<Bytes>>,
}

const TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

impl Http {
    pub(crate) fn new() -> Self {
        let connector = { crate::ensure_crypto_provider(); hyper_rustls::HttpsConnectorBuilder::new() }
            .with_webpki_roots()
            .https_or_http()
            .enable_http1()
            .build();
        Http { client: Client::builder(TokioExecutor::new()).build(connector) }
    }

    /// `(status, body)`. A transport error or timeout is `Err`.
    pub(crate) async fn send(
        &self,
        method: &str,
        url: &str,
        headers: &[(&str, String)],
        body: Option<Vec<u8>>,
    ) -> Result<(u16, Vec<u8>), String> {
        let mut request = http::Request::builder().method(method).uri(url);
        for (k, v) in headers {
            request = request.header(*k, v.as_str());
        }
        let request = request.body(Full::new(Bytes::from(body.unwrap_or_default()))).map_err(|e| e.to_string())?;
        let response = tokio::time::timeout(TIMEOUT, self.client.request(request))
            .await
            .map_err(|_| "timed out".to_string())?
            .map_err(|e| e.to_string())?;
        let status = response.status().as_u16();
        let bytes = response.into_body().collect().await.map_err(|e| e.to_string())?.to_bytes();
        Ok((status, bytes.to_vec()))
    }
}
