//! Function backends — TypeScript's `functions.ts` (docs/FUNCTIONS.md).
//!
//! - `grpc_backend` against the shared corpus
//!   (`packages/gatecast/test/fixtures/function-backends.json`, also run by
//!   `test/function-backends.test.ts`): the same requests, the same answers.
//! - `rest_backend` against the shared REST corpus
//!   (`packages/gatecast/test/fixtures/rest-routes.json`, also run by
//!   `test/function-decorators.test.ts`).
//! - Socket RPCs and bare messages naming a function backend call it in
//!   process, with the connection's verified principal; the RPC timeout and a
//!   failing function answer as a backend's would; a name in both
//!   `functions` and `backends` refuses to bind.

#![allow(non_snake_case)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use gatecast_codec::grpc::status;
use gatecast_core::paths::{AuthPathPolicy, PathFilter};
use gatecast_core::pipeline::PolicySet;
use gatecast_core::route::{Route, Router, ShouldHandle};
use gatecast_proxy::control::ControlPlane;
use gatecast_proxy::functions::{backend_function, grpc_backend, grpc_method, rest_backend, FunctionRequest, FunctionResponse, GrpcBackendOptions, GrpcError, GrpcMethod, RestError, RestRoute};
use gatecast_proxy::{Backend, HttpServer, ProxyConfig};
use serde_json::{json, Value};
use tokio_tungstenite::tungstenite::Message;

const FIXTURES: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../packages/gatecast/test/fixtures/");

/// What every harness binds (the corpus's `about`).
fn pets() -> gatecast_proxy::functions::BackendFunction {
    let corpus: Value = serde_json::from_str(&std::fs::read_to_string(format!("{FIXTURES}function-backends.json")).unwrap()).unwrap();
    let spec = std::fs::read_to_string(format!("{FIXTURES}{}", corpus["spec"].as_str().unwrap())).unwrap();
    let show: GrpcMethod = grpc_method(|message, _call| async move {
        match message["petId"].as_str() {
            Some("7") => Ok(json!({ "id": 7, "name": "Rex", "tag": "dog" })),
            Some("9") => Ok(json!({ "id": 9, "name": "Tom" })),
            _ => Err(GrpcError::new(status::NOT_FOUND, "no such pet")),
        }
    });
    let create: GrpcMethod = grpc_method(|message, _call| async move {
        if message["name"] == "boom" {
            return Err(GrpcError::failed("boom"));
        }
        Ok(message)
    });
    grpc_backend(GrpcBackendOptions {
        spec_json: spec,
        package_name: Some("petstore".into()),
        service_name: Some("PetStore".into()),
        methods: HashMap::from([("ShowPetById".to_string(), show), ("CreatePet".to_string(), create)]),
        max_body_bytes: None,
        rest: None,
    })
    .unwrap()
}

fn b64(text: &str) -> Vec<u8> {
    gatecast_core::base64::decode(text).unwrap()
}

#[tokio::test]
async fn grpc_backend_answers_the_SHARED_CORPUS() {
    let corpus: Value = serde_json::from_str(&std::fs::read_to_string(format!("{FIXTURES}function-backends.json")).unwrap()).unwrap();
    let function = pets();
    for case in corpus["cases"].as_array().unwrap() {
        let name = case["name"].as_str().unwrap();
        let r = &case["request"];
        let body = match r["bodyBase64"].as_str() {
            Some(encoded) => b64(encoded),
            None => r["body"].as_str().unwrap_or("").as_bytes().to_vec(),
        };
        let headers = r["contentType"].as_str().map(|t| vec![("content-type".to_string(), t.to_string())]).unwrap_or_default();
        let answer = function(FunctionRequest {
            method: r["method"].as_str().unwrap().into(),
            path: r["path"].as_str().unwrap().into(),
            headers,
            body: Bytes::from(body),
            principal: None,
            connection_id: "c1".into(),
        })
        .await
        .unwrap();
        let expect = &case["expect"];
        assert_eq!(u64::from(answer.status), expect["status"].as_u64().unwrap(), "{name}");
        let content_type = answer.headers.iter().find(|(k, _)| k == "content-type").map(|(_, v)| v.as_str());
        assert_eq!(content_type, expect["contentType"].as_str(), "{name}");
        if let Some(encoded) = expect["bodyBase64"].as_str() {
            assert_eq!(answer.body.to_vec(), b64(encoded), "{name}");
        } else {
            let mut got: Value = serde_json::from_slice(&answer.body).unwrap();
            if case["engineMessage"] == true {
                assert!(got["error"].is_string(), "{name}");
                got.as_object_mut().unwrap().remove("error");
            }
            assert_eq!(got, expect["body"], "{name}");
        }
    }
}

#[test]
fn a_method_name_that_is_NOT_an_rpc_of_the_spec_is_refused() {
    let spec = std::fs::read_to_string(format!("{FIXTURES}openapi/petstore.json")).unwrap();
    let none: GrpcMethod = grpc_method(|_m, _c| async { Ok(Value::Null) });
    let refused = grpc_backend(GrpcBackendOptions {
        spec_json: spec,
        package_name: Some("petstore".into()),
        service_name: Some("PetStore".into()),
        methods: HashMap::from([("ShowPet".to_string(), none)]),
        max_body_bytes: None,
        rest: None,
    });
    assert!(refused.err().unwrap().contains("not an rpc of the spec: ShowPet"));
}

type Socket = tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn next_json(socket: &mut Socket) -> Value {
    let frame = tokio::time::timeout(Duration::from_secs(5), socket.next()).await.expect("a frame").unwrap().unwrap();
    serde_json::from_str(frame.to_text().unwrap()).unwrap()
}

fn config(seen: Arc<Mutex<Vec<FunctionRequest>>>) -> ProxyConfig {
    let mut rooms = Route::new("rooms", ShouldHandle::path("/rooms"));
    rooms.messaging = true;
    rooms.backend = Some("echo".into());
    // Authenticated by provenance, so the connection HAS a principal.
    rooms.auth = Some(gatecast_core::auth::AuthSelector::required("internal"));
    let policy = PolicySet {
        filter: PathFilter::default(),
        auth_paths: AuthPathPolicy::default(),
        router: Router::new(vec![rooms]),
        surfaces: vec![gatecast_core::surfaces::ResolvedSurface::main("/_proxy", vec!["message".into()])],
        default_method: None,
    };
    let mut config = ProxyConfig::new(Backend::http("127.0.0.1:1"));
    config.policy = Some(Arc::new(policy));
    config.control = Some(Arc::new(ControlPlane::new(gatecast_core::messaging::random_secret(), "/_proxy")));
    config.internal_cidrs = gatecast_core::net::expand_rules(&["private".to_string()]);
    config.rpc_limits = gatecast_core::rpc::RpcLimits { max_in_flight: 32, timeout_ms: 300 };
    config.functions = HashMap::from([
        ("pets".to_string(), pets()),
        (
            "echo".to_string(),
            backend_function(move |request: FunctionRequest| {
                let seen = Arc::clone(&seen);
                async move {
                    let answer = json!({ "method": request.method, "path": request.path, "body": String::from_utf8_lossy(&request.body) });
                    seen.lock().unwrap().push(request);
                    Ok(FunctionResponse::json(&answer))
                }
            }),
        ),
        ("slow".to_string(), backend_function(|_r| async { std::future::pending::<Result<FunctionResponse, String>>().await })),
        ("broken".to_string(), backend_function(|_r| async { Err("secret detail".to_string()) })),
        (
            // Pushes to its caller before answering, and again from a task it spawns.
            "notify".to_string(),
            backend_function(|_r: FunctionRequest| async {
                let from = gatecast_proxy::functions::caller().expect("a caller inside a function call");
                assert!(from.push(&json!({ "topic": "pets.viewed", "data": { "by": from.principal.as_ref().map(|p| p.id.clone()) } })));
                let later = from.clone();
                tokio::spawn(async move { later.push(&json!(r#"{"note":"a string goes as is"}"#)) });
                Ok(FunctionResponse::json(&json!({ "connection": from.connection_id })))
            }),
        ),
    ]);
    config
}

async fn connect(addr: std::net::SocketAddr) -> Socket {
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    let mut request = format!("ws://{addr}/rooms").into_client_request().unwrap();
    request.headers_mut().insert("x-internal-principal", "alice".parse().unwrap());
    request.headers_mut().insert("sec-websocket-protocol", "gatecast.json.v1".parse().unwrap());
    let (mut socket, _) = tokio_tungstenite::connect_async(request).await.unwrap();
    let _hello = socket.next().await.unwrap().unwrap();
    socket
}

#[tokio::test]
async fn socket_RPCs_and_bare_messages_call_function_backends_in_process() {
    let seen: Arc<Mutex<Vec<FunctionRequest>>> = Arc::default();
    let server = HttpServer::bind("127.0.0.1:0".parse().unwrap(), config(Arc::clone(&seen))).await.unwrap();
    let addr = server.local_addr();
    tokio::spawn(server.serve());
    let mut socket = connect(addr).await;

    // A grpcBackend by REST path, and its GrpcError.
    socket.send(Message::Text(r#"{"_ref":"a","request":{"backend":"pets","method":"GET","path":"/pets/9"}}"#.into())).await.unwrap();
    let frame = next_json(&mut socket).await;
    assert_eq!(frame["_ref"], "a");
    assert_eq!(frame["response"]["status"], 200);
    assert_eq!(frame["response"]["body"], json!({ "id": "9", "name": "Tom" }));
    socket.send(Message::Text(r#"{"_ref":"b","request":{"backend":"pets","method":"GET","path":"/pets/1"}}"#.into())).await.unwrap();
    let frame = next_json(&mut socket).await;
    assert_eq!(frame["response"]["status"], 404);
    assert_eq!(frame["response"]["body"], json!({ "error": "no such pet", "code": 5 }));

    // The route's own backend is a function: an RPC carries the verified
    // principal (never the client's), a bare message none.
    socket.send(Message::Text(r#"{"_ref":"q","request":{"method":"PUT","path":"/things/1","headers":{"Proxy-Principal-Id":"mallory"},"body":"raw"}}"#.into())).await.unwrap();
    let frame = next_json(&mut socket).await;
    assert_eq!(frame["response"]["body"], json!({ "method": "PUT", "path": "/things/1", "body": "raw" }));
    socket.send(Message::Text(r#"{"hello":1}"#.into())).await.unwrap();
    let bare = next_json(&mut socket).await;
    assert_eq!(bare["path"], "/rooms");
    {
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 2);
        assert_eq!(seen[0].principal.as_ref().map(|p| p.id.as_str()), Some("alice"));
        assert_eq!(seen[0].header("proxy-principal-id"), Some("alice"));
        assert!(seen[1].principal.is_none());
        assert_eq!(seen[1].header("proxy-principal-id"), None);
    }

    // The RPC timeout bounds a function; a failure is 500 with its text kept out.
    socket.send(Message::Text(r#"{"_ref":"t","request":{"backend":"slow","path":"/x"}}"#.into())).await.unwrap();
    let frame = next_json(&mut socket).await;
    assert_eq!(frame["error"]["status"], 504);
    socket.send(Message::Text(r#"{"_ref":"e","request":{"backend":"broken","path":"/x"}}"#.into())).await.unwrap();
    let frame = next_json(&mut socket).await;
    assert_eq!(frame["error"]["status"], 500);
    assert!(!frame.to_string().contains("secret detail"), "{frame}");
}

#[tokio::test]
async fn a_function_pushes_to_its_caller_through_caller() {
    // ⇄ test/function-backends.test.ts: `caller()` in a plain function backend.
    let server = HttpServer::bind("127.0.0.1:0".parse().unwrap(), config(Arc::default())).await.unwrap();
    let addr = server.local_addr();
    tokio::spawn(server.serve());
    let mut socket = connect(addr).await;
    socket.send(Message::Text(r#"{"_ref":"n","request":{"backend":"notify","path":"/x"}}"#.into())).await.unwrap();
    let mut frames = Vec::new();
    for _ in 0..3 {
        let frame = tokio::time::timeout(Duration::from_secs(5), socket.next()).await.expect("a frame").unwrap().unwrap();
        frames.push(frame.to_text().unwrap().to_string());
    }
    assert!(frames.contains(&r#"{"topic":"pets.viewed","data":{"by":"alice"}}"#.to_string()), "{frames:?}");
    assert!(frames.contains(&r#"{"note":"a string goes as is"}"#.to_string()), "{frames:?}");
    let answer: Value = frames.iter().find_map(|f| serde_json::from_str::<Value>(f).ok().filter(|v| v["_ref"] == "n")).expect("the RPC's answer");
    assert!(answer["response"]["body"]["connection"].as_str().is_some_and(|c| !c.is_empty()), "{answer}");
    // Outside a function call there is none.
    assert!(gatecast_proxy::functions::caller().is_none());
}

#[tokio::test]
async fn a_name_in_BOTH_functions_and_backends_refuses_to_bind() {
    let mut config = config(Arc::default());
    config.backends = HashMap::from([("pets".to_string(), Backend::http("127.0.0.1:9"))]);
    let refused = HttpServer::bind("127.0.0.1:0".parse().unwrap(), config).await.err().unwrap();
    assert!(refused.to_string().contains("pets also named in backends"), "{refused}");
}

/// The corpus's answers, as handlers.
fn corpus_route(spec: &Value) -> RestRoute {
    let name = spec["name"].as_str().unwrap().to_string();
    let answer = spec["answer"].clone();
    RestRoute::new(spec["method"].as_str().unwrap(), spec["path"].as_str().unwrap(), move |req| {
        let (name, answer) = (name.clone(), answer.clone());
        async move {
            match answer.as_str() {
                Some("echo") => return Ok(FunctionResponse::json(&json!({ "route": name, "params": req.params, "query": req.query, "body": req.body.unwrap_or(Value::Null) }))),
                Some("empty") => return Ok(FunctionResponse::empty().with_status(204)),
                Some("throw") => return Err(RestError::Failed("boom".into())),
                _ => {}
            }
            if let Some(reply) = answer.get("reply") {
                let mut r = FunctionResponse::json(&reply["body"]).with_status(reply["status"].as_u64().unwrap() as u16);
                for (k, v) in reply["headers"].as_object().unwrap() {
                    r = r.with_header(k, v.as_str().unwrap());
                }
                return Ok(r);
            }
            if let Some(e) = answer.get("httpError") {
                return Err(RestError::http(e[0].as_u64().unwrap() as u16, e[1].as_str().unwrap()));
            }
            if let Some(e) = answer.get("grpcError") {
                return Err(RestError::Grpc(GrpcError::new(e[0].as_u64().unwrap() as u32, e[1].as_str().unwrap())));
            }
            Ok(FunctionResponse::text(answer["text"].as_str().unwrap()))
        }
    })
}

#[tokio::test]
async fn rest_backend_answers_the_SHARED_REST_CORPUS() {
    let corpus: Value = serde_json::from_str(&std::fs::read_to_string(format!("{FIXTURES}rest-routes.json")).unwrap()).unwrap();
    let function = rest_backend(corpus["routes"].as_array().unwrap().iter().map(corpus_route).collect(), None);
    for case in corpus["cases"].as_array().unwrap() {
        let name = case["name"].as_str().unwrap();
        let r = &case["request"];
        let headers = r["contentType"].as_str().map(|t| vec![("content-type".to_string(), t.to_string())]).unwrap_or_default();
        let answer = function(FunctionRequest {
            method: r["method"].as_str().unwrap().into(),
            path: r["path"].as_str().unwrap().into(),
            headers,
            body: Bytes::from(r["body"].as_str().unwrap_or("").to_string()),
            principal: None,
            connection_id: "c1".into(),
        })
        .await
        .unwrap();
        let expect = &case["expect"];
        assert_eq!(u64::from(answer.status), expect["status"].as_u64().unwrap(), "{name}");
        let header = |k: &str| answer.headers.iter().find(|(n, _)| n == k).map(|(_, v)| v.as_str());
        if let Some(ct) = expect["contentType"].as_str() {
            assert_eq!(header("content-type"), Some(ct), "{name}");
        }
        for (k, v) in expect["headers"].as_object().into_iter().flatten() {
            assert_eq!(header(k), v.as_str(), "{name}: {k}");
        }
        if let Some(text) = expect["text"].as_str() {
            assert_eq!(String::from_utf8_lossy(&answer.body), text, "{name}");
        } else if !expect["body"].is_null() {
            let got: Value = serde_json::from_slice(&answer.body).unwrap();
            assert_eq!(got, expect["body"], "{name}");
        } else {
            assert!(answer.body.is_empty(), "{name}");
        }
    }
}

type Seen = Arc<Mutex<Vec<Value>>>;

/// The corpus's fake REST app (`restAbout`). ⇄ TypeScript `test/helpers/fake-rest.ts`.
fn fake_rest(seen: Seen) -> gatecast_proxy::functions::BackendFunction {
    backend_function(move |req: FunctionRequest| {
        let seen = Arc::clone(&seen);
        async move {
            let mut call = json!({ "method": req.method, "path": req.path, "body": String::from_utf8_lossy(&req.body) });
            if let Some(t) = req.header("content-type") {
                call["type"] = json!(t);
            }
            seen.lock().unwrap().push(call);
            let answer = |status: u16, body: Value| Ok(FunctionResponse::json(&body).with_status(status));
            let (pathname, query) = req.path.split_once('?').unwrap_or((&req.path, ""));
            if let (Some(id), "GET") = (pathname.strip_prefix("/pets/").filter(|id| !id.contains('/')), req.method.as_str()) {
                return if id == "8" { answer(404, json!({ "message": "no such pet" })) } else { answer(200, json!({ "id": id.parse::<i64>().unwrap(), "name": format!("Pet {id}") })) };
            }
            match (req.method.as_str(), pathname) {
                ("GET", "/pets") => {
                    let limit = query.split('&').find_map(|kv| kv.strip_prefix("limit=")).unwrap_or("none");
                    answer(200, json!({ "pets": [{ "id": 1, "name": format!("limit {limit}") }] }))
                }
                ("POST", "/pets") => {
                    let pet: Value = serde_json::from_slice(&req.body).unwrap();
                    match pet["name"].as_str() {
                        Some("-") => answer(400, json!({ "errors": { "name": ["must not be empty"] } })),
                        Some("?") => answer(400, json!({ "message": ["name must be a word", "tag must be a word"], "error": "Bad Request", "statusCode": 400 })),
                        _ => answer(201, pet),
                    }
                }
                ("GET", "/health") => answer(200, json!({ "ok": true })),
                _ => answer(404, json!({ "error": "no route" })),
            }
        }
    })
}

#[tokio::test]
async fn grpc_backend_with_REST_turns_rpcs_into_REST_calls_as_the_SHARED_CORPUS_says() {
    let corpus: Value = serde_json::from_str(&std::fs::read_to_string(format!("{FIXTURES}function-backends.json")).unwrap()).unwrap();
    let spec = std::fs::read_to_string(format!("{FIXTURES}openapi/petstore.json")).unwrap();
    let seen: Seen = Arc::default();
    let function = grpc_backend(GrpcBackendOptions {
        spec_json: spec,
        package_name: Some("petstore".into()),
        service_name: Some("PetStore".into()),
        methods: HashMap::new(),
        max_body_bytes: None,
        rest: Some(fake_rest(Arc::clone(&seen))),
    })
    .unwrap();
    for case in corpus["restCases"].as_array().unwrap() {
        let name = case["name"].as_str().unwrap();
        seen.lock().unwrap().clear();
        let r = &case["request"];
        let body = match r["bodyBase64"].as_str() {
            Some(encoded) => b64(encoded),
            None => r["body"].as_str().unwrap_or("").as_bytes().to_vec(),
        };
        let headers = r["contentType"].as_str().map(|t| vec![("content-type".to_string(), t.to_string())]).unwrap_or_default();
        let answer = function(FunctionRequest {
            method: r["method"].as_str().unwrap().into(),
            path: r["path"].as_str().unwrap().into(),
            headers,
            body: Bytes::from(body),
            principal: None,
            connection_id: "c1".into(),
        })
        .await
        .unwrap();
        let expect = &case["expect"];
        assert_eq!(u64::from(answer.status), expect["status"].as_u64().unwrap(), "{name}");
        let content_type = answer.headers.iter().find(|(k, _)| k == "content-type").map(|(_, v)| v.as_str());
        assert_eq!(content_type, expect["contentType"].as_str(), "{name}");
        if let Some(encoded) = expect["bodyBase64"].as_str() {
            assert_eq!(answer.body.to_vec(), b64(encoded), "{name}");
        } else {
            assert_eq!(serde_json::from_slice::<Value>(&answer.body).unwrap(), expect["body"], "{name}");
        }
        assert_eq!(Value::Array(seen.lock().unwrap().clone()), case["restSaw"], "{name}: the REST calls");
    }
}
