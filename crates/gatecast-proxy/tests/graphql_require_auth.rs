//! `graphql.requireAuth` in the Rust stage (`docs/GRAPHQL.md`): an operation
//! of a listed type needs a principal — signed in passes, anonymous is refused
//! 401 `UNAUTHENTICATED`. ⇄ TypeScript `test/graphql-require-auth.test.ts`.

use std::sync::Arc;

use bytes::Bytes;
use gatecast_core::graphql::GuardPolicy;
use gatecast_proxy::graphql::GraphqlModule;
use gatecast_proxy::module::{Context, Flow, Module, Principal};
use http::{HeaderMap, HeaderValue, Method, StatusCode};

async fn decide(query: &str, principal: Option<&str>) -> Flow {
    let policy = GuardPolicy::from_json(&serde_json::json!({ "requireAuth": ["mutation"] })).unwrap();
    let module = GraphqlModule::new(Arc::new(policy));
    let mut headers = HeaderMap::new();
    headers.insert(http::header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
    let mut ctx = Context::new(Method::POST, "/graphql".into(), headers);
    ctx.set_body(Bytes::from(serde_json::json!({ "query": query }).to_string()));
    ctx.principal = principal.map(|id| Principal { id: id.into(), ..Default::default() });
    module.on_request(&mut ctx).await
}

#[tokio::test]
async fn an_anonymous_mutation_is_refused_401() {
    match decide(r#"mutation { rename(name: "x") { id } }"#, None).await {
        Flow::Respond { status, body, .. } => {
            assert_eq!(status, StatusCode::UNAUTHORIZED);
            assert_eq!(
                body,
                r#"{"errors":[{"message":"this operation needs a signed-in caller","extensions":{"code":"UNAUTHENTICATED"}}]}"#
            );
        }
        _ => panic!("not refused"),
    }
}

#[tokio::test]
async fn a_signed_in_mutation_and_an_anonymous_query_pass() {
    assert!(matches!(decide(r#"mutation { rename(name: "x") { id } }"#, Some("alice")).await, Flow::Next));
    assert!(matches!(decide("{ me { id } }", None).await, Flow::Next));
}
