//! The GraphQL guard as a pipeline stage (`docs/GRAPHQL.md`): after
//! authentication, before hooks and the backend. The decision is
//! `gatecast_core::graphql::guard`, held to the corpus TypeScript shares.
//! ⇄ TypeScript `src/graphql/stage.ts`.

use std::sync::Arc;

use bytes::Bytes;
use gatecast_core::graphql::{guard, needs_auth, GuardPolicy, Refusal};
use http::{HeaderMap, HeaderValue, Method, StatusCode};

use crate::module::{Context, Engine, Flow, Module};

pub struct GraphqlModule {
    policy: Arc<GuardPolicy>,
}

impl GraphqlModule {
    pub fn new(policy: Arc<GuardPolicy>) -> Arc<Self> {
        Arc::new(GraphqlModule { policy })
    }
}

fn refuse(refusal: &Refusal) -> Flow {
    if refusal.status == 413 {
        crate::telemetry::record_refusal(crate::telemetry::Refusal::BodyTooLarge);
    }
    let mut headers = HeaderMap::new();
    headers.insert(http::header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
    Flow::Respond {
        status: StatusCode::from_u16(refusal.status).unwrap_or(StatusCode::BAD_REQUEST),
        headers,
        body: Bytes::from(refusal.body()),
    }
}

#[async_trait::async_trait]
impl Module for GraphqlModule {
    fn name(&self) -> &str {
        "graphql"
    }

    fn engine(&self) -> Engine {
        Engine::Native
    }

    async fn on_request(&self, ctx: &mut Context) -> Flow {
        let (path, query_string) = match ctx.path.split_once('?') {
            Some((p, q)) => (p.to_string(), q.to_string()),
            None => (ctx.path.clone(), String::new()),
        };
        if self.policy.path.as_deref().is_some_and(|p| p != path) {
            return Flow::Next;
        }
        if ctx.method != Method::GET && ctx.method != Method::POST {
            return Flow::Next;
        }
        let body = if ctx.method == Method::POST {
            match ctx.body().await {
                Ok(body) => body,
                Err(e) => return Flow::reject(StatusCode::BAD_REQUEST, e.to_string()),
            }
        } else {
            Bytes::new()
        };
        let content_type = ctx.headers.get(http::header::CONTENT_TYPE).and_then(|v| v.to_str().ok()).map(str::to_string);
        match guard(ctx.method.as_str(), content_type.as_deref(), &query_string, &body, &self.policy) {
            Ok(Some(passed)) => {
                if ctx.principal.is_none() && needs_auth(&passed, &self.policy) {
                    crate::telemetry::record_refusal(crate::telemetry::Refusal::Unauthorized);
                    return refuse(&Refusal::new(401, "UNAUTHENTICATED", "this operation needs a signed-in caller".to_string()));
                }
                // OpenTelemetry's GraphQL attributes, on the request's span —
                // for a request of one operation (a batch has no single answer).
                if let [(kind, name)] = passed.operations.as_slice() {
                    use opentelemetry::trace::TraceContextExt;
                    let cx = opentelemetry::Context::current();
                    let span = cx.span();
                    span.set_attribute(opentelemetry::KeyValue::new("graphql.operation.type", kind.clone()));
                    if let Some(name) = name {
                        span.set_attribute(opentelemetry::KeyValue::new("graphql.operation.name", name.clone()));
                    }
                }
                if let Some(rewritten) = passed.rewritten {
                    if ctx.method == Method::GET {
                        ctx.path = format!("{path}?{rewritten}");
                    } else {
                        ctx.set_body(Bytes::from(rewritten));
                    }
                }
                Flow::Next
            }
            Ok(None) => Flow::Next,
            Err(refusal) => refuse(&refusal),
        }
    }
}
