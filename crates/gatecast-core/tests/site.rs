//! `gatecast_core::site` held to `packages/gatecast/test/fixtures/site.json`:
//! origins, mounts and the route presets, as TypeScript's `src/site.ts` is
//! (test/site.test.ts). Routes are gatecast-server's JSON.

use gatecast_core::site::{browser_cors_origins, check_mount, expand_route_presets, site_origins, PresetContext};
use serde_json::Value;

fn fixture() -> Value {
    serde_json::from_str(include_str!("../../../packages/gatecast/test/fixtures/site.json")).unwrap()
}

fn strings(value: &Value) -> Vec<String> {
    value.as_array().unwrap().iter().map(|v| v.as_str().unwrap().to_string()).collect()
}

#[test]
fn origins_are_checked_strictly() {
    let f = fixture();
    for ok in f["siteOrigins"]["ok"].as_array().unwrap() {
        assert_eq!(site_origins(&strings(&ok["origins"]), "site").unwrap().hostnames, strings(&ok["hostnames"]));
    }
    for bad in strings(&f["siteOrigins"]["bad"]) {
        assert!(site_origins(std::slice::from_ref(&bad), "site").unwrap_err().contains("not an https origin"), "{bad}");
    }
    assert!(site_origins(&[], "site").unwrap_err().contains("no origins"));
}

#[test]
fn mount_paths() {
    let f = fixture();
    for ok in strings(&f["checkMount"]["ok"]) {
        assert!(check_mount(&ok).is_ok(), "{ok}");
    }
    for bad in strings(&f["checkMount"]["bad"]) {
        assert!(check_mount(&bad).is_err(), "{bad}");
    }
}

#[test]
fn cors_origins_are_the_sites_then_the_extra() {
    let site = site_origins(&strings(&fixture()["context"]["site"]), "site").unwrap();
    assert_eq!(browser_cors_origins(&site, &["b.com".into(), "app.example.com".into()]), vec!["app.example.com", "www.example.com", "b.com"]);
}

#[test]
fn presets_expand_as_typescripts() {
    let f = fixture();
    let site = site_origins(&strings(&f["context"]["site"]), "site").unwrap();
    let session = &f["context"]["session"];
    let context = |c: &Value| PresetContext { site: Some(&site), session: Some(session), signed: c["signed"].as_bool().unwrap(), oidc: c["oidc"].as_bool().unwrap() };
    for c in f["expand"].as_array().unwrap() {
        assert_eq!(expand_route_presets(&c["route"], &context(c)).unwrap(), c["expect"], "{}", c["name"]);
    }
    for c in f["refused"].as_array().unwrap() {
        let error = expand_route_presets(&c["route"], &context(c)).unwrap_err();
        assert_eq!(error, c["error"].as_str().unwrap(), "{}", c["name"]);
    }
    let no_site = PresetContext { site: None, session: Some(session), signed: true, oidc: true };
    assert_eq!(expand_route_presets(&f["noSite"]["route"], &no_site).unwrap_err(), f["noSite"]["error"].as_str().unwrap());
}

/// What the presets expand to is a route `parse_routes` accepts — `match` included.
#[test]
fn expanded_routes_parse() {
    let f = fixture();
    let site = site_origins(&strings(&f["context"]["site"]), "site").unwrap();
    let context = PresetContext { site: Some(&site), session: Some(&f["context"]["session"]), signed: true, oidc: false };
    let mount = serde_json::json!({ "name": "apm", "host": "apm.example.com", "mount": "/_/apm", "auth": false });
    let expanded = expand_route_presets(&mount, &context).unwrap();
    let routes = gatecast_core::config::parse_routes(&Value::Array(vec![expanded]).to_string()).unwrap();
    let router = gatecast_core::route::Router::new(routes);
    let matches = |host: &str, path: &str| {
        let headers = vec![("host".to_string(), host.to_string())];
        router.resolve(&gatecast_core::route::RequestHead { path, headers: &headers }) != gatecast_core::route::Decision::NoMatch
    };
    assert!(matches("apm.example.com", "/x"));
    assert!(matches("app.example.com:8443", "/_/apm/intake"));
    assert!(!matches("app.example.com", "/other"));
}
