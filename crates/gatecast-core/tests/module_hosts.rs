//! The engine-compatibility rule against the shared corpus
//! `packages/gatecast/test/fixtures/module-hosts.json` (TypeScript:
//! `test/module-hosts.test.ts`): a route manifest as TypeScript writes it for
//! the native listener, which modules need Node, and the exact warning and
//! refusal text.

use gatecast_core::config::parse_routes;
use gatecast_core::module_host::{node_module_refusal, node_module_warning, node_modules, Host};

const CORPUS: &str = include_str!("../../../packages/gatecast/test/fixtures/module-hosts.json");

fn decls(value: &serde_json::Value) -> Vec<(String, String, String)> {
    value
        .as_array()
        .unwrap()
        .iter()
        .map(|m| (m["module"].as_str().unwrap().into(), m["host"].as_str().unwrap().into(), m["why"].as_str().unwrap().into()))
        .collect()
}

fn check(route_json: serde_json::Value, case: &serde_json::Value) {
    let routes = parse_routes(&serde_json::Value::Array(vec![route_json]).to_string()).unwrap_or_else(|e| panic!("{case}: {e:?}"));
    let route = &routes[0];
    let found: Vec<(String, String, String)> = node_modules(route)
        .into_iter()
        .map(|m| (m.module, m.host.as_str().to_string(), m.why))
        .collect();
    assert_eq!(found, decls(&case["modules"]), "{}", case["name"]);
    // A node module makes the route one only Node can serve.
    assert_eq!(route.js_only, !found.is_empty(), "{}", case["name"]);
    assert!(found.iter().all(|(_, host, _)| Host::parse(host) == Some(Host::Node)));
    let name = route.name.as_str();
    let refusals: Vec<String> = found.iter().map(|(m, _, why)| node_module_refusal(name, m, why)).collect();
    assert_eq!(serde_json::json!(refusals), case["refusals"], "{}", case["name"]);
    if let Some(warnings) = case.get("warnings") {
        let said: Vec<String> = found.iter().map(|(m, _, why)| node_module_warning(name, m, why)).collect();
        assert_eq!(&serde_json::json!(said), warnings, "{}", case["name"]);
    }
}

#[test]
fn the_shared_corpus() {
    let corpus: serde_json::Value = serde_json::from_str(CORPUS).unwrap();
    let cases = corpus["cases"].as_array().unwrap();
    assert!(cases.len() >= 10);
    for case in cases {
        // What `planNativeRoutes` writes: the route's node modules, when it has any.
        let mut route = serde_json::json!({ "name": case["route"], "path": "/anything/**" });
        if !case["modules"].as_array().unwrap().is_empty() {
            route["modules"] = case["modules"].clone();
        }
        check(route, case);
    }
    for case in corpus["manifestOnly"].as_array().unwrap() {
        check(case["route"].clone(), case);
    }
}

#[test]
fn a_portable_declaration_is_not_a_node_module() {
    let routes = parse_routes(r#"[{"name":"api","path":"/api/**","modules":[{"module":"hooks","host":"portable","why":"onRequest"}]}]"#).unwrap();
    assert!(node_modules(&routes[0]).is_empty());
    assert!(!routes[0].js_only);
}
