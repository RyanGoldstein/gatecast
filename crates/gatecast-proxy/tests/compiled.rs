//! Route pipelines are COMPILED once, not built per request — ⇄ TypeScript
//! `test/compiled-pipelines.test.ts`.
//!
//! - the table a listener serves from is the same object across requests;
//! - a module's per-request state lives in the context (`locals`), so one
//!   request's CORS origin never reaches another's response;
//! - a reconfigure swaps the whole table, and requests keep being served.

use std::sync::Arc;

use bytes::Bytes;
use gatecast_core::paths::{AuthPathPolicy, PathFilter};
use gatecast_core::pipeline::PolicySet;
use gatecast_core::route::{Route, Router, ShouldHandle};
use gatecast_proxy::handler::{hook, RouteHandler};
use gatecast_proxy::module::{Context, Flow};
use gatecast_proxy::{Backend, ProxyConfig};
use http::{HeaderMap, Request, StatusCode};
use http_body_util::{BodyExt, Empty};

struct Answers;

#[async_trait::async_trait]
impl RouteHandler for Answers {
    fn name(&self) -> &str {
        "web"
    }
    fn should_handle(&self) -> ShouldHandle {
        ShouldHandle::path("/web/**")
    }
    fn hook_mask(&self) -> u8 {
        hook::REQUEST
    }
    async fn on_request(&self, _ctx: &mut Context) -> Flow {
        Flow::Respond { status: StatusCode::OK, headers: HeaderMap::new(), body: Bytes::from_static(b"ok") }
    }
}

fn config() -> Arc<ProxyConfig> {
    let mut config = ProxyConfig::new(Backend::http("127.0.0.1:9".to_string()));
    let mut web = Route::new("web", ShouldHandle::path("/web/**"));
    web.cors = Some(gatecast_core::cors::CorsPolicy::from_json(&serde_json::json!({ "origins": ["app.example.com"] })).unwrap());
    config.policy = Some(Arc::new(PolicySet {
        filter: PathFilter::new(&[], &[], 404),
        auth_paths: AuthPathPolicy::default(),
        router: Router::new(vec![web]),
        surfaces: Vec::new(),
        default_method: None,
    }));
    config.handlers = vec![Arc::new(Answers)];
    Arc::new(config)
}

async fn get(config: &Arc<ProxyConfig>, origin: Option<&str>) -> http::Response<gatecast_proxy::ProxyBody> {
    let mut builder = Request::builder().uri("/web/page").header("host", "api.example.com");
    if let Some(origin) = origin {
        builder = builder.header("origin", origin);
    }
    let request = builder.body(Empty::<Bytes>::new().map_err(|never| match never {}).boxed()).unwrap();
    let client = gatecast_proxy::upstream_client(None, None);
    gatecast_proxy::serve_routed_for_bench(request, Arc::clone(config), client, None).await.unwrap()
}

#[tokio::test]
async fn the_array_is_compiled_once_and_reused_by_every_request() {
    let config = config();
    let before = config.pipelines.table(&config);
    for _ in 0..3 {
        assert_eq!(get(&config, None).await.status(), StatusCode::OK);
    }
    let after = config.pipelines.table(&config);
    assert!(Arc::ptr_eq(&before, &after), "the table was rebuilt");
    assert!(Arc::ptr_eq(before.route(0), after.route(0)));
    let names: Vec<&str> = before.route(0).modules().iter().map(|m| m.name()).collect();
    assert_eq!(names, ["respond", "cors", "authorize", "hooks", "forward"]);
    assert_eq!(before.unrouted().modules().iter().map(|m| m.name()).collect::<Vec<_>>(), ["respond", "forward"]);
}

#[tokio::test]
async fn per_request_state_stays_with_its_request() {
    let config = config();
    let allowed = get(&config, Some("https://app.example.com")).await;
    assert_eq!(allowed.headers().get("access-control-allow-origin").map(|v| v.to_str().unwrap()), Some("https://app.example.com"));
    // The same compiled CorsModule; this request never offered an origin.
    let plain = get(&config, None).await;
    assert!(plain.headers().get("access-control-allow-origin").is_none(), "{:?}", plain.headers());
}

#[tokio::test]
async fn a_reconfigure_swaps_the_whole_table() {
    let config = config();
    let before = config.pipelines.table(&config);
    let swapped = config.pipelines.compile(&config, "reconfigure");
    assert!(!Arc::ptr_eq(&before, &swapped));
    assert!(Arc::ptr_eq(&swapped, &config.pipelines.table(&config)));
    assert!(!Arc::ptr_eq(before.route(0), swapped.route(0)));
    assert_eq!(get(&config, None).await.status(), StatusCode::OK);
}

#[test]
fn a_cloned_configuration_compiles_its_own_table() {
    let config = config();
    let table = config.pipelines.table(&config);
    let clone = (*config).clone();
    assert!(!Arc::ptr_eq(&table, &clone.pipelines.table(&clone)));
}
