//! AWS for the pipeline (`docs/AWS.md`), behind the `aws` feature: the
//! credential chain over this crate's HTTP client, the `signAws` module that
//! signs what a route forwards, and a KMS Ed25519 session signer. The
//! decisions (signing, the chain's order, parsing every answer) are
//! `gatecast_core::aws`, held to the fixture TypeScript shares; this file
//! only makes the calls. ⇄ TypeScript `gatecast/aws`.
//!
//! No AWS SDK: SigV4 is a page of HMAC, and the four credential sources are
//! one HTTP call each.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use gatecast_core::aws::{self as core, CredentialSource, Credentials};
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::{connect::HttpConnector, Client};
use hyper_util::rt::TokioExecutor;

use crate::module::{Context, Engine, Flow, Module};

type HttpsClient = Client<hyper_rustls::HttpsConnector<HttpConnector>, Full<Bytes>>;

fn now_secs() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0)
}

/// One HTTP client for every AWS call (STS, the container and instance
/// endpoints — plain HTTP — and KMS).
#[derive(Clone)]
pub struct AwsHttp(HttpsClient);

impl Default for AwsHttp {
    fn default() -> Self {
        let connector = {
            crate::ensure_crypto_provider();
            hyper_rustls::HttpsConnectorBuilder::new()
        }
        .with_webpki_roots()
        .https_or_http()
        .enable_http1()
        .build();
        AwsHttp(Client::builder(TokioExecutor::new()).build(connector))
    }
}

impl AwsHttp {
    /// Send, with a timeout; the status and the body as text.
    pub async fn send(&self, request: http::Request<Full<Bytes>>, timeout: Duration) -> Result<(u16, String), String> {
        let what = request.uri().to_string();
        let call = async {
            let response = self.0.request(request).await.map_err(|e| format!("{what}: {e}"))?;
            let status = response.status().as_u16();
            let body = response.into_body().collect().await.map_err(|e| format!("{what}: {e}"))?.to_bytes();
            Ok((status, String::from_utf8_lossy(&body).into_owned()))
        };
        tokio::time::timeout(timeout, call).await.map_err(|_| format!("{what}: timed out"))?
    }
}

fn request(method: &str, url: &str, headers: &[(&str, String)], body: Vec<u8>) -> Result<http::Request<Full<Bytes>>, String> {
    let mut builder = http::Request::builder().method(method).uri(url);
    for (name, value) in headers {
        builder = builder.header(*name, value.as_str());
    }
    builder.body(Full::new(Bytes::from(body))).map_err(|e| format!("{url}: {e}"))
}

/// Credentials from a source, cached until five minutes before they expire,
/// one fetch at a time. ⇄ TypeScript `awsCredentials`.
pub struct CredentialProvider {
    source: CredentialSource,
    http: AwsHttp,
    cache: tokio::sync::Mutex<Option<Credentials>>,
}

impl CredentialProvider {
    pub fn new(source: CredentialSource) -> Self {
        CredentialProvider { source, http: AwsHttp::default(), cache: tokio::sync::Mutex::new(None) }
    }

    /// The SDK's chain, from an environment (`CredentialSource::from_env`).
    pub fn from_env(lookup: &dyn Fn(&str) -> Option<String>, session_name: Option<&str>) -> Self {
        Self::new(CredentialSource::from_env(lookup, session_name))
    }

    /// Which source, for a start-up line (never a secret).
    pub fn describe(&self) -> String {
        self.source.describe()
    }

    pub fn source(&self) -> &CredentialSource {
        &self.source
    }

    pub async fn credentials(&self) -> Result<Credentials, String> {
        let mut cached = self.cache.lock().await;
        if let Some(credentials) = cached.as_ref().filter(|c| core::fresh(c, now_secs())) {
            return Ok(credentials.clone());
        }
        let fetched = self.fetch().await?;
        *cached = Some(fetched.clone());
        Ok(fetched)
    }

    async fn fetch(&self) -> Result<Credentials, String> {
        match &self.source {
            CredentialSource::Static(credentials) => Ok(credentials.clone()),
            CredentialSource::WebIdentity { token_file, role_arn, session_name, sts_url } => {
                let token = std::fs::read_to_string(token_file).map_err(|e| format!("AWS_WEB_IDENTITY_TOKEN_FILE: {e}"))?;
                let body = core::web_identity_request(role_arn, session_name, token.trim());
                let req = request("POST", sts_url, &[("content-type", "application/x-www-form-urlencoded".into())], body.into_bytes())?;
                let (status, text) = self.http.send(req, Duration::from_secs(5)).await?;
                core::web_identity_answer(status, &text)
            }
            CredentialSource::Container { url, token, token_file } => {
                let token = match (token, token_file) {
                    (Some(token), _) => Some(token.clone()),
                    (None, Some(file)) => Some(std::fs::read_to_string(file).map_err(|e| format!("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE: {e}"))?.trim().to_string()),
                    (None, None) => None,
                };
                let headers: Vec<(&str, String)> = token.into_iter().map(|t| ("authorization", t)).collect();
                let (status, text) = self.http.send(request("GET", url, &headers, Vec::new())?, Duration::from_secs(2)).await?;
                core::json_answer("container credentials", status, &text)
            }
            CredentialSource::Instance { endpoint } => {
                let base = endpoint.trim_end_matches('/');
                let second = Duration::from_secs(1);
                let (status, token) = self
                    .http
                    .send(request("PUT", &format!("{base}/latest/api/token"), &[("x-aws-ec2-metadata-token-ttl-seconds", "21600".into())], Vec::new())?, second)
                    .await?;
                if status != 200 {
                    return Err(format!("instance metadata token: HTTP {status}"));
                }
                let auth = [("x-aws-ec2-metadata-token", token.trim().to_string())];
                let roles = format!("{base}/latest/meta-data/iam/security-credentials/");
                let (status, role) = self.http.send(request("GET", &roles, &auth, Vec::new())?, second).await?;
                let role = role.lines().next().unwrap_or("").trim().to_string();
                if status != 200 || role.is_empty() {
                    return Err(format!("instance metadata role: HTTP {status}"));
                }
                let (status, text) = self.http.send(request("GET", &format!("{roles}{role}"), &auth, Vec::new())?, second).await?;
                core::json_answer("instance credentials", status, &text)
            }
            CredentialSource::None => Err("no AWS credentials: none in the environment, and instance metadata is disabled".into()),
        }
    }
}

/// `signAws` on a route: sign what is forwarded with SigV4 — `host`,
/// `content-type` and the `x-amz-*` headers, so nothing a hop adds or drops
/// later breaks the signature; the caller's `Authorization` replaced. The
/// region is the route's, else the backend host's. ⇄ TypeScript `signForAws`.
pub struct SignAwsModule {
    rule: gatecast_core::route::SignAws,
    credentials: Arc<CredentialProvider>,
    route: String,
}

impl SignAwsModule {
    pub fn new(rule: gatecast_core::route::SignAws, credentials: Arc<CredentialProvider>, route: String) -> Arc<Self> {
        Arc::new(SignAwsModule { rule, credentials, route })
    }
}

fn bad_gateway(route: &str, why: &str) -> Flow {
    gatecast_core::dp_warn!("gatecast-proxy [signAws] {route}: {why}");
    let mut headers = http::HeaderMap::new();
    headers.insert(http::header::CONTENT_TYPE, http::HeaderValue::from_static("application/json"));
    Flow::Respond { status: http::StatusCode::BAD_GATEWAY, headers, body: Bytes::from_static(br#"{"error":"Bad gateway"}"#) }
}

#[async_trait::async_trait]
impl Module for SignAwsModule {
    fn name(&self) -> &str {
        "signAws"
    }
    fn engine(&self) -> Engine {
        Engine::Native
    }
    async fn on_request(&self, ctx: &mut Context) -> Flow {
        let Some(handle) = ctx.request.as_ref() else { return Flow::Next };
        let Ok((backend, _)) = crate::stages::chosen_backend(ctx, handle) else { return Flow::Next };
        let origin = backend.origin();
        let authority = backend.authority.clone();
        let Some(region) = self.rule.region.clone().or_else(|| core::region_of_host(&authority)) else {
            return bad_gateway(&self.route, &format!("no region for {authority} (set signAws.region)"));
        };
        let credentials = match self.credentials.credentials().await {
            Ok(c) => c,
            Err(e) => return bad_gateway(&self.route, &format!("no AWS credentials: {e}")),
        };
        let body = match ctx.body().await {
            Ok(b) => b,
            Err(_) => return bad_gateway(&self.route, "the request body could not be read"),
        };
        let content_type = ctx.headers.get(http::header::CONTENT_TYPE).and_then(|v| v.to_str().ok()).map(str::to_string);
        let given: Vec<(String, String)> = content_type.into_iter().map(|v| ("content-type".to_string(), v)).collect();
        let url = format!("{origin}{}", ctx.path);
        let signed = core::sign(
            &core::SignInput { method: ctx.method.as_str(), url: &url, headers: &given, body: &body, region: &region, service: &self.rule.service, unix_secs: now_secs() },
            &credentials,
        );
        let signed = match signed {
            Ok(s) => s,
            Err(e) => return bad_gateway(&self.route, &e),
        };
        let stale: Vec<http::HeaderName> = ctx
            .headers
            .keys()
            .filter(|name| *name == http::header::AUTHORIZATION || name.as_str().starts_with("x-amz-"))
            .cloned()
            .collect();
        for name in stale {
            ctx.headers.remove(name);
        }
        for (name, value) in signed {
            // `host` is the backend's already: the forwarder sets it from the URI.
            if name == "host" {
                continue;
            }
            if let (Ok(name), Ok(value)) = (http::HeaderName::from_bytes(name.as_bytes()), http::HeaderValue::from_str(&value)) {
                ctx.headers.insert(name, value);
            }
        }
        Flow::Next
    }
}

/// A session signer over an AWS KMS Ed25519 key (`ECC_NIST_EDWARDS25519`,
/// `ED25519_SHA_512`): `kms:Sign` with the message RAW, so the signature is
/// the one a local Ed25519 key gives. ⇄ TypeScript `kmsEd25519Signer`.
pub struct KmsEd25519Signer {
    key_id: String,
    region: String,
    endpoint: String,
    credentials: Arc<CredentialProvider>,
    http: AwsHttp,
}

impl KmsEd25519Signer {
    /// `endpoint` defaults from the environment (`AWS_ENDPOINT_URL_KMS`,
    /// `AWS_ENDPOINT_URL`) or `https://kms.<region>.amazonaws.com/`.
    pub fn new(key_id: impl Into<String>, region: impl Into<String>, endpoint: Option<String>, credentials: Arc<CredentialProvider>) -> Self {
        let region = region.into();
        let endpoint = endpoint.unwrap_or_else(|| format!("https://kms.{region}.amazonaws.com/"));
        KmsEd25519Signer { key_id: key_id.into(), region, endpoint, credentials, http: AwsHttp::default() }
    }

    async fn sign_message(&self, message: &[u8]) -> Result<Vec<u8>, String> {
        let credentials = self.credentials.credentials().await?;
        let body = core::kms_sign_request(&self.key_id, message);
        let given = vec![
            ("content-type".to_string(), "application/x-amz-json-1.1".to_string()),
            ("x-amz-target".to_string(), "TrentService.Sign".to_string()),
        ];
        let signed = core::sign(
            &core::SignInput { method: "POST", url: &self.endpoint, headers: &given, body: body.as_bytes(), region: &self.region, service: "kms", unix_secs: now_secs() },
            &credentials,
        )?;
        let headers: Vec<(&str, String)> = signed.iter().filter(|(n, _)| n != "host").map(|(n, v)| (n.as_str(), v.clone())).collect();
        let req = request("POST", &self.endpoint, &headers, body.into_bytes())?;
        let (status, text) = self.http.send(req, Duration::from_secs(5)).await?;
        core::kms_sign_answer(status, &text)
    }
}

impl crate::session::SessionSigner for KmsEd25519Signer {
    fn sign<'a>(&'a self, input: &'a [u8]) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, String>> + Send + 'a>> {
        Box::pin(self.sign_message(input))
    }
}
