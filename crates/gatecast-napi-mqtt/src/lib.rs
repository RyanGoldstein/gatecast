//! `@gatecast/native-mqtt`: gatecast's `NativePubSub` with the mqtt transport
//! compiled in. A TypeScript server running `engine: { pubsub: 'native' }` with
//! the `mqtt` transport loads this package (`pubsub/native-plugin.ts`).

use napi_derive::napi;

pub use gatecast_napi_pubsub::NativePubSub;

/// The transports this addon carries — what `native-plugin.ts` checks before
/// handing it a transport.
#[napi]
pub fn transports() -> Vec<String> {
    vec!["mqtt".to_string()]
}
