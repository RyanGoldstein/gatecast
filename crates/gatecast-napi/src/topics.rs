//! The `topics` stage's fan-out in Rust: `gatecast_core::fanout::SubscriptionIndex`
//! behind a class TypeScript keeps one of (`topics.ts`). String patterns only —
//! a RegExp subscription is a JavaScript value and stays in the JavaScript index.

use std::sync::Mutex;

use gatecast_core::fanout::SubscriptionIndex;
use napi_derive::napi;

/// TypeScript's subscription index, for subscriptions whose route runs `topics` natively.
#[napi(js_name = "NativeSubscriptionIndex")]
pub struct NativeSubscriptionIndex {
    inner: Mutex<SubscriptionIndex>,
}

impl Default for NativeSubscriptionIndex {
    fn default() -> Self {
        Self::new()
    }
}

#[napi]
impl NativeSubscriptionIndex {
    #[napi(constructor)]
    pub fn new() -> Self {
        NativeSubscriptionIndex { inner: Mutex::new(SubscriptionIndex::new()) }
    }

    /// Subscribe a connection to a topic pattern (exact or glob).
    #[napi]
    pub fn add(&self, connection_id: String, pattern: String) {
        self.inner.lock().expect("index lock").add(&connection_id, &pattern);
    }

    /// Unsubscribe one occurrence of a pattern.
    #[napi]
    pub fn remove(&self, connection_id: String, pattern: String) {
        self.inner.lock().expect("index lock").remove(&connection_id, &pattern);
    }

    /// Drop everything a connection holds.
    #[napi]
    pub fn remove_connection(&self, connection_id: String) {
        self.inner.lock().expect("index lock").remove_connection(&connection_id);
    }

    /// The connections with a subscription matching `topic`.
    #[napi]
    pub fn subscribers(&self, topic: String) -> Vec<String> {
        self.inner.lock().expect("index lock").subscribers(&topic)
    }

    /// Connections holding a wildcard — the ones a publish has to match.
    #[napi]
    pub fn wildcard_subscribers(&self) -> u32 {
        self.inner.lock().expect("index lock").wildcard_subscribers() as u32
    }

    /// Forget everything (a test seam, as TypeScript's `clearTopicIndex`).
    #[napi]
    pub fn clear(&self) {
        *self.inner.lock().expect("index lock") = SubscriptionIndex::new();
    }
}
