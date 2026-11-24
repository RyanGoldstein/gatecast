//! Transcoding for the conformance suite — `gatecast_codec`'s OpenAPI compiler,
//! transcoder, gRPC-Web and streaming bridges, each the twin of a
//! `src/schema/*.ts` function. Bytes cross as base64 in the replay, so one
//! JSON script drives every wire function and the answers compare whole.

use base64::Engine;
use gatecast_codec::{grpc, grpc_web, openapi, streaming, transcode};
use napi::bindgen_prelude::Buffer;
use napi_derive::napi;
use serde_json::{json, Map, Value};

fn reason(e: impl std::fmt::Display) -> napi::Error {
    napi::Error::from_reason(e.to_string())
}

/// A descriptor set by meaning (`gatecast_codec::describe`) — engine-neutral, so it
/// can judge BOTH compilers' output.
#[napi]
pub fn describe_descriptor_set(descriptor_set: Buffer) -> napi::Result<String> {
    gatecast_codec::describe(&descriptor_set).map(|v| v.to_string()).map_err(reason)
}

#[napi(object)]
pub struct CompiledOpenApi {
    pub descriptor_set: Buffer,
    /// JSON `HttpRule[]`.
    pub http_rules: String,
    /// JSON `Diagnostic[]`.
    pub diagnostics: String,
    pub ok: bool,
}

/// `compileOpenApi`, from JSON text. Throws where TypeScript throws.
/// `gatecast_codec::annotate::annotate_http_rules`, for the conformance suite:
/// both runtimes annotate the SAME input and must produce the same bytes.
#[napi]
pub fn annotate_http_rules_native(set: Buffer, rules: String) -> napi::Result<Buffer> {
    let rules: Vec<gatecast_codec::transcode::HttpRule> = serde_json::from_str(&rules).map_err(reason)?;
    Ok(gatecast_codec::annotate::annotate_http_rules(&set, &rules).into())
}

#[napi]
pub fn compile_open_api_native(
    doc: String,
    package_name: Option<String>,
    service_name: Option<String>,
    strict: Option<bool>,
) -> napi::Result<CompiledOpenApi> {
    let options = openapi::CompileOptions { package_name, service_name, strict: strict.unwrap_or(false) };
    let r = openapi::compile_openapi(&doc, &options).map_err(reason)?;
    Ok(CompiledOpenApi {
        descriptor_set: r.descriptor_set.into(),
        http_rules: serde_json::to_string(&r.http_rules).map_err(reason)?,
        diagnostics: serde_json::to_string(&r.diagnostics).map_err(reason)?,
        ok: r.ok,
    })
}

#[napi(object)]
pub struct GrpcRequest {
    pub path: String,
    pub frame: Buffer,
}

/// TypeScript's `Transcoder`.
#[napi(js_name = "TranscoderNative")]
pub struct TranscoderNative {
    inner: transcode::Transcoder,
}

#[napi]
impl TranscoderNative {
    /// `rules` is JSON `HttpRule[]`.
    #[napi(constructor)]
    pub fn new(descriptor_set: Buffer, rules: String) -> napi::Result<Self> {
        let rules: Vec<transcode::HttpRule> = serde_json::from_str(&rules).map_err(reason)?;
        Ok(TranscoderNative { inner: transcode::Transcoder::from(&descriptor_set, &rules).map_err(reason)? })
    }

    /// JSON `{rule, pathParams}`, or null.
    #[napi(js_name = "match")]
    pub fn match_route(&self, method: String, path: String) -> napi::Result<Option<String>> {
        Ok(self.inner.match_route(&method, &path).map_err(reason)?.map(|m| {
            let params: Map<String, Value> = m.path_params.into_iter().map(|(k, v)| (k, Value::String(v))).collect();
            json!({ "rule": m.rule, "pathParams": params }).to_string()
        }))
    }

    /// `matched` is what `match` returned; `query` a JSON object; `body` JSON
    /// text or absent.
    #[napi]
    pub fn rest_to_grpc(&self, matched: String, query: String, body: Option<String>) -> napi::Result<GrpcRequest> {
        let m: Value = serde_json::from_str(&matched).map_err(reason)?;
        let rule: transcode::HttpRule = serde_json::from_value(m["rule"].clone()).map_err(reason)?;
        let path_params = m["pathParams"]
            .as_object()
            .map(|o| o.iter().map(|(k, v)| (k.clone(), v.as_str().unwrap_or_default().to_string())).collect())
            .unwrap_or_default();
        let query: Map<String, Value> = serde_json::from_str(&query).map_err(reason)?;
        let body: Option<Value> = body.map(|b| serde_json::from_str(&b)).transpose().map_err(reason)?;
        let (path, frame) = self
            .inner
            .rest_to_grpc(&transcode::MatchedRoute { rule, path_params }, &query, body.as_ref())
            .map_err(reason)?;
        Ok(GrpcRequest { path, frame: frame.into() })
    }

    /// JSON.
    #[napi]
    pub fn grpc_to_rest(&self, rpc: String, frame: Buffer) -> napi::Result<String> {
        self.inner.grpc_to_rest(&rpc, &frame).map(|v| v.to_string()).map_err(reason)
    }

    /// JSON `{method, path, body?}`.
    #[napi]
    pub fn grpc_to_rest_request(&self, rpc: String, frame: Buffer) -> napi::Result<String> {
        let (method, path, body) = self.inner.grpc_to_rest_request(&rpc, &frame).map_err(reason)?;
        let mut out = json!({ "method": method, "path": path });
        if let Some(body) = body {
            out["body"] = body;
        }
        Ok(out.to_string())
    }

    #[napi]
    pub fn rest_to_grpc_response(&self, rpc: String, json: String) -> napi::Result<Buffer> {
        let value: Value = serde_json::from_str(&json).map_err(reason)?;
        self.inner.rest_to_grpc_response(&rpc, &value).map(Into::into).map_err(reason)
    }
}

fn b64(bytes: &[u8]) -> Value {
    Value::String(base64::engine::general_purpose::STANDARD.encode(bytes))
}

fn bytes(v: &Value) -> Vec<u8> {
    base64::engine::general_purpose::STANDARD.decode(v.as_str().unwrap_or_default()).unwrap_or_default()
}

fn pairs(v: &Value) -> Vec<(String, String)> {
    v.as_array()
        .into_iter()
        .flatten()
        .filter_map(|p| Some((p.get(0)?.as_str()?.to_string(), p.get(1)?.as_str()?.to_string())))
        .collect()
}

fn trailers_json(t: &grpc_web::GrpcWebTrailers) -> Value {
    let mut o = json!({ "status": t.status, "metadata": t.metadata.iter().map(|(k, v)| (k.clone(), Value::String(v.clone()))).collect::<Map<String, Value>>() });
    if let Some(m) = &t.message {
        o["message"] = Value::String(m.clone());
    }
    o
}

fn trailers_from(v: &Value) -> Option<grpc_web::GrpcWebTrailers> {
    v.as_object().map(|o| grpc_web::GrpcWebTrailers {
        status: o.get("status").and_then(Value::as_u64).unwrap_or(2) as u32,
        message: o.get("message").and_then(Value::as_str).map(str::to_string),
        metadata: Vec::new(),
    })
}

fn sse_options(v: &Value) -> streaming::SseEventOptions {
    streaming::SseEventOptions {
        event: v["event"].as_str().map(str::to_string),
        id: v["id"].as_str().map(str::to_string),
        retry: v["retry"].as_u64(),
    }
}

/// Run a script of wire operations; each answers `{ok}` or `{error}`.
#[napi]
pub fn transcoding_replay(script: String) -> String {
    let steps: Vec<Value> = serde_json::from_str(&script).unwrap_or_default();
    let answer = |r: Result<Value, String>| match r {
        Ok(v) => json!({ "ok": v }),
        Err(e) => json!({ "error": e }),
    };
    let out: Vec<Value> = steps
        .iter()
        .map(|s| {
            answer(match s["op"].as_str().unwrap_or_default() {
                "frame" => Ok(b64(&grpc::frame_grpc_message(&bytes(&s["message"])))),
                "unframe" => {
                    let frame = bytes(&s["frame"]);
                    grpc::unframe_grpc_message(&frame)
                        .map(|u| json!({ "message": b64(u.message), "compressed": u.compressed, "rest": b64(u.rest) }))
                }
                "grpcToHttp" => Ok(json!(grpc::grpc_to_http_status(s["status"].as_u64().unwrap_or(0) as u32))),
                "httpToGrpc" => Ok(json!(grpc::http_to_grpc_status(s["status"].as_u64().unwrap_or(0) as u16))),
                "contentType" => Ok(json!(grpc_web::grpc_web_content_type(if s["encoding"] == "text" {
                    grpc_web::GrpcWebEncoding::Text
                } else {
                    grpc_web::GrpcWebEncoding::Binary
                }))),
                "parseContentType" => Ok(match grpc_web::parse_grpc_web_content_type(s["value"].as_str()) {
                    Some(grpc_web::GrpcWebEncoding::Text) => json!("text"),
                    Some(grpc_web::GrpcWebEncoding::Binary) => json!("binary"),
                    None => Value::Null,
                }),
                "frameTrailers" => Ok(b64(&grpc_web::frame_trailers(
                    s["status"].as_u64().unwrap_or(0) as u32,
                    s["message"].as_str(),
                    &pairs(&s["extra"]),
                ))),
                "parseTrailers" => grpc_web::parse_trailers(&bytes(&s["payload"])).map(|t| trailers_json(&t)),
                "parseResponse" => grpc_web::parse_response(&bytes(&s["body"])).map(|r| {
                    let mut o = json!({ "messages": r.messages.iter().map(|m| b64(m)).collect::<Vec<_>>() });
                    if let Some(t) = &r.trailers {
                        o["trailers"] = trailers_json(t);
                    }
                    o
                }),
                "buildResponse" => Ok(b64(&grpc_web::build_response(
                    &s["messages"].as_array().into_iter().flatten().map(bytes).collect::<Vec<_>>(),
                    s["status"].as_u64().unwrap_or(0) as u32,
                    s["message"].as_str(),
                    &pairs(&s["metadata"]),
                ))),
                "encodeText" => Ok(json!(grpc_web::encode_text(&bytes(&s["body"])))),
                "decodeText" => Ok(b64(&grpc_web::decode_text(s["text"].as_str().unwrap_or_default()))),
                "frameReader" => {
                    let mut reader = streaming::FrameReader::new();
                    let pushes: Vec<Value> = s["chunks"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .map(|c| {
                            json!(reader
                                .push(&bytes(c))
                                .iter()
                                .map(|f| json!({ "payload": b64(&f.payload), "trailer": f.trailer }))
                                .collect::<Vec<_>>())
                        })
                        .collect();
                    Ok(json!({ "pushes": pushes, "pending": reader.pending() }))
                }
                "sseEvent" => {
                    let text = s["data"].as_str().unwrap_or_default().to_string();
                    let data = if s["json"] == true { streaming::SseData::Json(text) } else { streaming::SseData::Text(text) };
                    Ok(json!(streaming::to_sse_event(&data, &sse_options(&s["options"]))))
                }
                "sseEnd" => Ok(json!(streaming::sse_end_event(trailers_from(&s["trailers"]).as_ref()))),
                "streamToSse" => {
                    let chunks: Vec<Vec<u8>> = s["chunks"].as_array().into_iter().flatten().map(bytes).collect();
                    streaming::grpc_stream_to_sse(chunks.iter().map(Vec::as_slice), |m| {
                        streaming::SseData::Text(String::from_utf8_lossy(m).into_owned())
                    })
                    .map(|events| json!(events))
                }
                "wsFrame" => Ok(json!(streaming::ws_stream_frame(
                    s["ref"].as_str().unwrap_or_default(),
                    s["data"].as_str().unwrap_or("null")
                ))),
                "wsEnd" => Ok(json!(streaming::ws_stream_end(
                    s["ref"].as_str().unwrap_or_default(),
                    trailers_from(&s["trailers"]).as_ref()
                ))),
                other => Err(format!("unknown op {other}")),
            })
        })
        .collect();
    Value::Array(out).to_string()
}

/// The broadcast transports' wire format (`gatecast_core::broadcast`), by replay —
/// pinned against each TypeScript plugin's own helpers.
#[napi]
pub fn pubsub_wire_replay(script: String) -> String {
    use gatecast_core::broadcast as b;
    let steps: Vec<Value> = serde_json::from_str(&script).unwrap_or_default();
    let s = |v: &Value| v.as_str().unwrap_or_default().to_string();
    let opt = |v: &Value| v.as_str().map(str::to_string);
    let out: Vec<Value> = steps
        .iter()
        .map(|step| match step["op"].as_str().unwrap_or_default() {
            "encode" => {
                let message = match gatecast_core::json::parse(&step["message"].to_string()) {
                    Some(gatecast_core::json::Value::Object(m)) => m,
                    _ => Default::default(),
                };
                json!(b::encode_broadcast(&s(&step["topic"]), &message, &s(&step["instance"])))
            }
            "decode" => match b::decode_broadcast(s(&step["raw"]).as_bytes(), &s(&step["instance"]), step["fallback"].as_str()) {
                Ok((topic, message)) => json!({ "topic": topic, "message": serde_json::from_str::<Value>(&gatecast_core::json::Value::Object(message).to_string()).unwrap_or(Value::Null) }),
                Err(b::Undeliverable::Echo) => json!("echo"),
                Err(b::Undeliverable::Invalid) => json!("invalid"),
                Err(b::Undeliverable::NoTopic) => json!("no-topic"),
            },
            "nats" => json!(b::nats_subject(&s(&step["prefix"]), &s(&step["topic"]))),
            "mqtt" => json!(b::mqtt_topic(&s(&step["prefix"]), &s(&step["topic"]))),
            "amqp" => json!(b::amqp_routing_key(&s(&step["prefix"]), &s(&step["topic"]))),
            "postgres" => json!(b::postgres_channel(opt(&step["channel"]).as_deref())),
            "redis" => json!(b::redis_channel(opt(&step["prefix"]).as_deref(), &s(&step["topic"]))),
            "gcp" => json!(b::gcp_subscription_name(opt(&step["prefix"]).as_deref(), &s(&step["instance"]))),
            "kafkaGroup" => json!(b::kafka_group(opt(&step["prefix"]).as_deref(), &s(&step["instance"]))),
            "sign" => b64(&b::multicast_sign(&s(&step["payload"]), &s(&step["secret"]))),
            "verify" => json!(b::multicast_verify(&bytes(&step["datagram"]), &s(&step["secret"]))),
            "stringToSign" => {
                let message = match gatecast_core::json::parse(&step["message"].to_string()) {
                    Some(gatecast_core::json::Value::Object(m)) => m,
                    _ => Default::default(),
                };
                match b::sns_string_to_sign(&message) {
                    Ok(text) => json!({ "ok": text }),
                    Err(e) => json!({ "error": e }),
                }
            }
            "certHost" => json!(b::sns_cert_host_trusted(&s(&step["host"]))),
            "isoMs" => json!(b::parse_iso8601_ms(&s(&step["value"]))),
            other => json!({ "unknown": other }),
        })
        .collect();
    Value::Array(out).to_string()
}
