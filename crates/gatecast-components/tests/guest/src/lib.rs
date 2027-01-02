//! The sandbox fixture: the example hook every runtime and every authoring
//! language implements the same way (`packages/gatecast/test/fixtures/plugin-cases.json`),
//! plus paths that probe the sandbox.
//!
//! | path | does |
//! |---|---|
//! | `/spin` | loops forever — the time limit must stop it |
//! | `/grow` | allocates 256 MiB — the memory limit must stop it |
//! | `/fs` | reads `/etc/hosts` — no file is granted |
//! | `/env` | counts environment variables — none is granted |
//! | `/http?url=…` | GETs the URL through wasi:http — only allowed hosts |
//! | `/noop` | continues, changing nothing — the per-call cost (docs/PERFORMANCE.md) |

wit_bindgen::generate!({
    path: "../../wit",
    world: "module",
});

use exports::gatecast::module::http::Guest as Http;
use exports::gatecast::module::plugin::Guest as Plugin;
use gatecast::module::types::{
    AuthResult, Context, Denial, Flow, Manifest, Phase, PhaseResult, Principal, Reply, RequestHandle,
};

struct Sandbox;

fn header<'a>(ctx: &'a Context, name: &str) -> Option<&'a str> {
    ctx.headers.iter().find(|(n, _)| n == name).map(|(_, v)| v.as_str())
}

fn reply(status: u16, body: &str) -> PhaseResult {
    PhaseResult {
        flow: Flow::Reply(Reply {
            status,
            headers: vec![("content-type".into(), "text/plain".into())],
            body: body.as_bytes().to_vec(),
        }),
        context: None,
    }
}

fn probe(path: &str) -> Option<PhaseResult> {
    let (path, query) = path.split_once('?').unwrap_or((path, ""));
    match path {
        "/noop" => Some(PhaseResult { flow: Flow::Continue, context: None }),
        "/spin" => {
            let mut n: u64 = 0;
            loop {
                n = std::hint::black_box(n.wrapping_add(1));
            }
        }
        "/grow" => {
            let mut big: Vec<u8> = Vec::new();
            big.resize(256 << 20, 1);
            Some(reply(200, &format!("grew {}", big.len())))
        }
        "/fs" => Some(reply(
            200,
            match std::fs::read_to_string("/etc/hosts") {
                Ok(_) => "fs: read",
                Err(_) => "fs: denied",
            },
        )),
        "/env" => Some(reply(200, &format!("env: {}", std::env::vars().count()))),
        "/http" => {
            let url = query.strip_prefix("url=").unwrap_or("");
            Some(reply(200, &format!("http: {}", fetch(url))))
        }
        _ => None,
    }
}

/// GET `url` over wasi:http — `denied` when the host refuses the authority.
fn fetch(url: &str) -> String {
    use wasip2::http::outgoing_handler::{handle, ErrorCode};
    use wasip2::http::types::{Fields, OutgoingRequest, Scheme};
    let Some(rest) = url.strip_prefix("http://") else { return "bad url".into() };
    let (authority, path) = rest.split_once('/').map_or((rest, "/".to_string()), |(a, p)| (a, format!("/{p}")));
    let request = OutgoingRequest::new(Fields::new());
    let _ = request.set_scheme(Some(&Scheme::Http));
    let _ = request.set_authority(Some(authority));
    let _ = request.set_path_with_query(Some(&path));
    match handle(request, None) {
        Err(ErrorCode::HttpRequestDenied) => "denied".into(),
        Err(_) => "error".into(),
        Ok(future) => {
            future.subscribe().block();
            match future.get() {
                Some(Ok(Ok(response))) => format!("{}", response.status()),
                Some(Ok(Err(ErrorCode::HttpRequestDenied))) => "denied".into(),
                _ => "error".into(),
            }
        }
    }
}

impl Plugin for Sandbox {
    fn describe() -> Manifest {
        Manifest { name: "sandbox".into(), phases: vec![Phase::Authenticate, Phase::OnRequest, Phase::OnResponse] }
    }
}

impl Http for Sandbox {
    fn authenticate(ctx: Context, _request: &RequestHandle) -> AuthResult {
        match header(&ctx, "authorization") {
            Some("Bearer good") => AuthResult::Allow(Principal {
                id: "u1".into(),
                claims: "{\"role\":\"admin\"}".into(),
                internal: false,
            }),
            Some("Bearer bad") => AuthResult::Unauthenticated,
            Some("Bearer banned") => AuthResult::Deny(Denial { status: 403, reason: "banned token".into() }),
            _ => AuthResult::Pass,
        }
    }

    fn on_request(mut ctx: Context, request: &RequestHandle) -> PhaseResult {
        if let Some(result) = probe(&ctx.path) {
            return result;
        }
        example_on_request(&mut ctx, request)
    }

    fn on_response(mut ctx: Context, request: &RequestHandle) -> PhaseResult {
        if ctx.responded_by.as_deref() != Some("forward") {
            return PhaseResult { flow: Flow::Continue, context: None };
        }
        let kept = ctx.local.clone().unwrap_or_default();
        if let Some(response) = ctx.response.as_mut() {
            response.headers.push(("x-plugin-response".into(), kept));
            if header(&ctx, "x-append").is_some() {
                let body = request.response_body().unwrap_or_default();
                let mut text = String::from_utf8_lossy(&body).into_owned();
                text.push_str("+plugin");
                request.set_response_body(text.as_bytes());
            }
        }
        PhaseResult { flow: Flow::Continue, context: Some(ctx) }
    }
}

/// The example hook — the same in `packages/gatecast/test/fixtures/plugins/example.ts`.
fn example_on_request(ctx: &mut Context, request: &RequestHandle) -> PhaseResult {
    if let Some(reason) = header(ctx, "x-deny") {
        let reason = reason.to_string();
        return PhaseResult { flow: Flow::Deny(Denial { status: 403, reason }), context: None };
    }
    if ctx.path.starts_with("/reply") {
        let who = ctx.principal.as_ref().map_or("anonymous".to_string(), |p| p.id.clone());
        return PhaseResult {
            flow: Flow::Reply(Reply {
                status: 200,
                headers: vec![("content-type".into(), "application/json".into()), ("x-plugin".into(), "example".into())],
                body: format!("{{\"replied\":true,\"method\":\"{}\",\"who\":\"{who}\"}}", ctx.method).into_bytes(),
            }),
            context: None,
        };
    }
    if header(ctx, "x-upper").is_some() {
        let body = request.body().unwrap_or_default();
        request.set_body(&body.to_ascii_uppercase());
    }
    if let Some(backend) = header(ctx, "x-backend") {
        ctx.backend = Some(backend.to_string());
    }
    ctx.headers.retain(|(name, _)| name != "x-remove-me");
    ctx.headers.push(("x-plugin".into(), "example".into()));
    if let Some(principal) = ctx.principal.as_ref() {
        ctx.headers.push(("x-plugin-user".into(), principal.id.clone()));
    }
    ctx.local = Some(ctx.method.clone());
    PhaseResult { flow: Flow::Continue, context: Some(ctx.clone()) }
}

export!(Sandbox);
