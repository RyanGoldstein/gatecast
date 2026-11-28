//! The `pubsub` stage in Rust for a TypeScript server: a `gatecast_proxy`
//! transport behind a class `pubsub/registry.ts` uses in place of the
//! JavaScript plugin of the same name. The transport is the one gatecast-server
//! runs — same wire format, same broker behaviour — delivering through a
//! callback into JavaScript instead of a Rust control plane.
//!
//! Shared by every gatecast addon: the main one (`@gatecast/native`, redis and
//! elasticsearch) and one per broker client (`@gatecast/native-<transport>`,
//! built with that transport's gatecast-proxy feature), so the main addon
//! never grows by a broker client.

use std::sync::Arc;

use gatecast_core::json::{Map, Value};
use gatecast_proxy::pubsub::file_config::PubSubFileConfig;
use gatecast_proxy::pubsub::{PubSubTransport, SubscriberRef, TransportContext};
use napi::bindgen_prelude::*;
use napi::threadsafe_function::{ErrorStrategy, ThreadSafeCallContext, ThreadsafeFunction, ThreadsafeFunctionCallMode};
use napi_derive::napi;

/// The `NativePubSub` interface version, the same in every addon that links
/// this crate. `native-plugin.ts` refuses an addon whose version differs from
/// the one it was written against — a transport package from another build
/// would otherwise be called with a shape it does not have.
pub const PUBSUB_ABI: u32 = 1;

#[napi]
pub fn pubsub_abi() -> u32 {
    PUBSUB_ABI
}

fn reason(e: impl std::fmt::Display) -> Error {
    Error::from_reason(e.to_string())
}

fn object(json: &str) -> Result<Map> {
    match gatecast_core::json::parse(json) {
        Some(Value::Object(map)) => Ok(map),
        _ => Err(reason("pubsub: a message must be a JSON object")),
    }
}

fn subscriber(json: &str) -> Result<SubscriberRef> {
    let map = object(json)?;
    let text = |key: &str| match map.get(key) {
        Some(Value::String(s)) => Some(s.clone()),
        _ => None,
    };
    Ok(SubscriberRef {
        connection_id: text("connectionId").ok_or_else(|| reason("pubsub: a subscriber needs connectionId"))?,
        callback_url: text("callbackUrl").unwrap_or_default(),
        principal_id: text("principalId"),
        instance_id: text("instanceId").unwrap_or_default(),
    })
}

/// A transport, run natively.
#[napi(js_name = "NativePubSub")]
pub struct NativePubSub {
    transport: Arc<dyn PubSubTransport>,
    ctx: TransportContext,
}

#[napi]
impl NativePubSub {
    /// Build transport `name` from `config` (TypeScript's `pubsubConfig`, as
    /// JSON). `deliver(topic, messageJson)` receives what other instances
    /// publish. ⚠ The callback is UNREF'd: a referenced ThreadsafeFunction holds
    /// the event loop open, and a server that cannot exit cannot drain.
    #[napi(constructor)]
    pub fn new(env: Env, name: String, config: String, instance_id: String, publish_path: String, deliver: JsFunction) -> Result<Self> {
        let mut file = PubSubFileConfig::from_json(&config).map_err(reason)?;
        file.plugin = Some(name.clone());
        let transport = gatecast_proxy::pubsub::build(&file.into_config())
            .map_err(reason)?
            .ok_or_else(|| reason(format!("pubsub: transport {name} is not configured")))?;
        let mut tsfn: ThreadsafeFunction<(String, String), ErrorStrategy::Fatal> =
            deliver.create_threadsafe_function(0, |ctx: ThreadSafeCallContext<(String, String)>| Ok(vec![ctx.value.0, ctx.value.1]))?;
        tsfn.unref(&env)?;
        let ctx = TransportContext::with_callback(
            instance_id,
            publish_path,
            Arc::new(move |topic: &str, message: Map| {
                tsfn.call((topic.to_string(), Value::Object(message).to_string()), ThreadsafeFunctionCallMode::NonBlocking);
                // Delivered on the event loop, later: the count is not known here.
                0
            }),
        );
        Ok(NativePubSub { transport, ctx })
    }

    /// Which transport this is.
    #[napi(getter)]
    pub fn name(&self) -> String {
        self.transport.name().to_string()
    }

    /// Open broker connections (after the server is listening).
    #[napi]
    pub async fn start(&self) -> Result<()> {
        self.transport.start(&self.ctx).await.map_err(reason)
    }

    #[napi]
    pub async fn stop(&self) {
        self.transport.stop(&self.ctx).await;
    }

    /// Carry a message published on this instance to the others.
    #[napi]
    pub async fn publish(&self, topic: String, message: String) -> Result<()> {
        let message = object(&message)?;
        self.transport.publish(&topic, &message, &self.ctx).await;
        Ok(())
    }

    /// `subscriber`: JSON `{connectionId, callbackUrl, principalId?, instanceId}`.
    #[napi]
    pub async fn on_subscribe(&self, topic: String, subscriber_json: String) -> Result<()> {
        let s = subscriber(&subscriber_json)?;
        self.transport.on_subscribe(&topic, &s, &self.ctx).await;
        Ok(())
    }

    #[napi]
    pub async fn on_unsubscribe(&self, topic: String, subscriber_json: String) -> Result<()> {
        let s = subscriber(&subscriber_json)?;
        self.transport.on_unsubscribe(&topic, &s, &self.ctx).await;
        Ok(())
    }

    #[napi]
    pub async fn on_connection_closed(&self, subscriber_json: String) -> Result<()> {
        let s = subscriber(&subscriber_json)?;
        self.transport.on_connection_closed(&s, &self.ctx).await;
        Ok(())
    }
}
