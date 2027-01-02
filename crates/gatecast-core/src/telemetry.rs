//! What the proxy measures — the same instruments, names, kinds, units and
//! descriptions as TypeScript's `createInstruments` (`src/telemetry.ts`).
//!
//! ⚠ A dashboard or alert reads these NAMES. Two runtimes that disagreed would
//! make a panel go flat the day a pod's image changed engine, with nothing
//! failing. The table is pinned against TypeScript by gatecast's
//! `test/conformance/telemetry.conformance.test.ts`.
//!
//! The recording itself (OpenTelemetry API) is in `gatecast_proxy::telemetry`; this
//! crate stays dependency-free.

/// An instrument's kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Counter,
    UpDownCounter,
    Histogram,
}

impl Kind {
    pub fn as_str(self) -> &'static str {
        match self {
            Kind::Counter => "counter",
            Kind::UpDownCounter => "updowncounter",
            Kind::Histogram => "histogram",
        }
    }
}

/// One instrument. `key` is the TypeScript `Instruments` field name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InstrumentSpec {
    pub key: &'static str,
    pub name: &'static str,
    pub kind: Kind,
    pub description: &'static str,
    pub unit: Option<&'static str>,
}

/// Every instrument, in TypeScript's declaration order.
pub const INSTRUMENTS: &[InstrumentSpec] = &[
    InstrumentSpec {
        key: "httpRequests",
        name: "proxy.http.requests",
        kind: Kind::Counter,
        description: "Total HTTP requests received",
        unit: None,
    },
    InstrumentSpec {
        key: "httpAuthorized",
        name: "proxy.http.authorized",
        kind: Kind::Counter,
        description: "HTTP requests that passed authorization",
        unit: None,
    },
    InstrumentSpec {
        key: "httpUnauthorized",
        name: "proxy.http.unauthorized",
        kind: Kind::Counter,
        description: "HTTP requests rejected by authorization",
        unit: None,
    },
    InstrumentSpec {
        key: "messagesReceived",
        name: "proxy.messages.received",
        kind: Kind::Counter,
        description: "Client messages received (WS or SSE POST)",
        unit: None,
    },
    InstrumentSpec {
        key: "messagesForwarded",
        name: "proxy.messages.forwarded",
        kind: Kind::Counter,
        description: "Client messages forwarded to backend",
        unit: None,
    },
    InstrumentSpec {
        key: "pubsubActions",
        name: "proxy.pubsub.actions",
        kind: Kind::Counter,
        description: "Client pub-sub actions (subscribe, unsubscribe, publish)",
        unit: None,
    },
    InstrumentSpec {
        key: "peerSignals",
        name: "proxy.peer.signals",
        kind: Kind::Counter,
        description: "Peer-mesh signaling messages relayed, by type",
        unit: None,
    },
    InstrumentSpec {
        key: "stunRequests",
        name: "proxy.stun.requests",
        kind: Kind::Counter,
        description: "STUN datagrams received, by outcome (answered, ignored)",
        unit: None,
    },
    InstrumentSpec {
        key: "topicAuthDecisions",
        name: "proxy.pubsub.authz.decisions",
        kind: Kind::Counter,
        description:
            "Topic authorization decisions by action and outcome (allow, deny, unavailable, cached)",
        unit: None,
    },
    InstrumentSpec {
        key: "topicAuthDuration",
        name: "proxy.pubsub.authz.duration",
        kind: Kind::Histogram,
        description: "onTopicAuth duration in milliseconds, when it ran (cache misses)",
        unit: Some("ms"),
    },
    InstrumentSpec {
        key: "principalExpirations",
        name: "proxy.connections.principal_expired",
        kind: Kind::Counter,
        description:
            "Live connections whose credential reached its exp and were downgraded to anonymous",
        unit: None,
    },
    InstrumentSpec {
        key: "pubsubFanout",
        name: "proxy.pubsub.fanout",
        kind: Kind::Counter,
        description: "Total messages fanned out to subscribers",
        unit: None,
    },
    InstrumentSpec {
        key: "callbacksReceived",
        name: "proxy.callbacks.received",
        kind: Kind::Counter,
        description: "Backend callback POSTs received",
        unit: None,
    },
    InstrumentSpec {
        key: "refusals",
        name: "proxy.refusals",
        kind: Kind::Counter,
        description: "Requests, connections and actions refused, by reason (docs/LIMITS.md)",
        unit: None,
    },
    InstrumentSpec {
        key: "limitsStoreErrors",
        name: "proxy.limits.store_errors",
        kind: Kind::Counter,
        description: "Rate-limit decisions the shared store could not make, answered by this process's buckets instead",
        unit: None,
    },
    InstrumentSpec {
        key: "errors",
        name: "proxy.errors",
        kind: Kind::Counter,
        description: "Total errors",
        unit: None,
    },
    InstrumentSpec {
        key: "connectionsActive",
        name: "proxy.connections.active",
        kind: Kind::UpDownCounter,
        description: "Currently active persistent connections",
        unit: None,
    },
    InstrumentSpec {
        key: "subscriptionsActive",
        name: "proxy.subscriptions.active",
        kind: Kind::UpDownCounter,
        description: "Currently active topic subscriptions",
        unit: None,
    },
    InstrumentSpec {
        key: "httpRequestDuration",
        name: "proxy.http.request.duration",
        kind: Kind::Histogram,
        description: "HTTP request duration in milliseconds",
        unit: Some("ms"),
    },
    InstrumentSpec {
        key: "backendRequestDuration",
        name: "proxy.backend.request.duration",
        kind: Kind::Histogram,
        description: "Backend request duration in milliseconds",
        unit: Some("ms"),
    },
    InstrumentSpec {
        key: "pubsubFanoutRecipients",
        name: "proxy.pubsub.fanout.recipients",
        kind: Kind::Histogram,
        description: "Number of recipients per pub-sub fan-out",
        unit: None,
    },
    InstrumentSpec {
        key: "rpcRequests",
        name: "proxy.rpc.requests",
        kind: Kind::Counter,
        description: "Request/response messages handled over a persistent connection",
        unit: None,
    },
    InstrumentSpec {
        key: "rpcRejected",
        name: "proxy.rpc.rejected",
        kind: Kind::Counter,
        description: "RPC requests refused at the per-connection in-flight cap",
        unit: None,
    },
    InstrumentSpec {
        key: "rpcInFlight",
        name: "proxy.rpc.in_flight",
        kind: Kind::UpDownCounter,
        description: "RPC requests currently awaiting a backend response",
        unit: None,
    },
    InstrumentSpec {
        key: "rpcDuration",
        name: "proxy.rpc.duration",
        kind: Kind::Histogram,
        description: "RPC round-trip duration in milliseconds",
        unit: Some("ms"),
    },
    InstrumentSpec {
        key: "transcodeOperations",
        name: "proxy.transcode.operations",
        kind: Kind::Counter,
        description: "REST/gRPC transcoding operations, by direction and outcome",
        unit: None,
    },
    InstrumentSpec {
        key: "transcodeDuration",
        name: "proxy.transcode.duration",
        kind: Kind::Histogram,
        description: "Transcoding duration in milliseconds",
        unit: Some("ms"),
    },
    InstrumentSpec {
        key: "pubsubFanoutDuration",
        name: "proxy.pubsub.fanout.duration",
        kind: Kind::Histogram,
        description: "Time to resolve a topic to its subscribers, in milliseconds",
        unit: Some("ms"),
    },
    InstrumentSpec {
        key: "httpInFlight",
        name: "proxy.http.in_flight",
        kind: Kind::UpDownCounter,
        description: "Proxied requests currently being served",
        unit: None,
    },
    InstrumentSpec {
        key: "backendInFlight",
        name: "proxy.backend.in_flight",
        kind: Kind::UpDownCounter,
        description: "Upstream requests currently outstanding",
        unit: None,
    },
    InstrumentSpec {
        key: "upstreamAltSvcDiscovered",
        name: "proxy.upstream.altsvc.discovered",
        kind: Kind::Counter,
        description: "Times a backend was newly discovered to advertise HTTP/3",
        unit: None,
    },
    InstrumentSpec {
        key: "upstreamHttp3Requests",
        name: "proxy.upstream.http3.requests",
        kind: Kind::Counter,
        description: "Requests forwarded to a backend over HTTP/3",
        unit: None,
    },
    InstrumentSpec {
        key: "upstreamHttp3Failures",
        name: "proxy.upstream.http3.failures",
        kind: Kind::Counter,
        description: "HTTP/3 forwards that failed and fell back to HTTP/1.1",
        unit: None,
    },
    InstrumentSpec {
        key: "upstreamHttp3Skipped",
        name: "proxy.upstream.http3.skipped",
        kind: Kind::Counter,
        description: "Requests eligible by backend but not upgraded, by reason",
        unit: None,
    },
    InstrumentSpec {
        key: "reconfigurations",
        name: "proxy.reconfigurations",
        kind: Kind::Counter,
        description: "Runtime configuration overrides applied since startup",
        unit: None,
    },
    InstrumentSpec {
        key: "forwardRetries",
        name: "proxy.forward.retries",
        kind: Kind::Counter,
        description: "Forwards replayed after a failure that proved the request never arrived",
        unit: None,
    },
    InstrumentSpec {
        key: "forwardRetriesSkipped",
        name: "proxy.forward.retries.skipped",
        kind: Kind::Counter,
        description: "Failed forwards that were not retried, by reason",
        unit: None,
    },
    InstrumentSpec {
        key: "bytes",
        name: "proxy.bytes",
        kind: Kind::Counter,
        description: "Payload bytes moved through the proxy, by direction and transport",
        unit: Some("By"),
    },
    InstrumentSpec {
        key: "stageDuration",
        name: "proxy.pipeline.stage.duration",
        kind: Kind::Histogram,
        description: "Wall time inside one pipeline stage, in milliseconds",
        unit: Some("ms"),
    },
    // The module pipeline (docs/MODULES.md §Metrics). Every attribute set is
    // built when a route is compiled, so cardinality is bounded by
    // configuration (routes × modules × engines), never by a request.
    InstrumentSpec {
        key: "moduleDuration",
        name: "proxy.pipeline.module.duration",
        kind: Kind::Histogram,
        description: "Wall time inside one module of a route pipeline, in milliseconds, by route, module, phase and engine",
        unit: Some("ms"),
    },
    InstrumentSpec {
        key: "pipelineCrossings",
        name: "proxy.pipeline.crossings",
        kind: Kind::Counter,
        description: "Engine boundaries crossed by a request context, by route, from_engine, to_engine, direction and boundary (module, listener)",
        unit: None,
    },
    InstrumentSpec {
        key: "crossingDuration",
        name: "proxy.pipeline.crossing.duration",
        kind: Kind::Histogram,
        description: "Time spent marshalling across an engine boundary, in milliseconds, by route, engines, direction, boundary and step",
        unit: Some("ms"),
    },
    InstrumentSpec {
        key: "pipelineCompileDuration",
        name: "proxy.pipeline.compile.duration",
        kind: Kind::Histogram,
        description: "Time to compile every route pipeline, in milliseconds, by reason (startup, reconfigure)",
        unit: Some("ms"),
    },
    InstrumentSpec {
        key: "pipelineModules",
        name: "proxy.pipeline.modules",
        kind: Kind::UpDownCounter,
        description: "Modules in the compiled route pipelines, by host (portable, node) and the engine whose controller compiled them (js, native)",
        unit: None,
    },
    InstrumentSpec {
        key: "pubsubPeerConnected",
        name: "proxy.pubsub.peer.connected",
        kind: Kind::UpDownCounter,
        description: "Peers connected (the peer transport)",
        unit: None,
    },
    InstrumentSpec {
        key: "pubsubPeerMessages",
        name: "proxy.pubsub.peer.messages",
        kind: Kind::Counter,
        description: "Messages exchanged with peers (direction: sent, received)",
        unit: None,
    },
    InstrumentSpec {
        key: "pubsubPeerBytes",
        name: "proxy.pubsub.peer.bytes",
        kind: Kind::Counter,
        description: "Bytes of messages exchanged with peers (direction: sent, received)",
        unit: Some("By"),
    },
    InstrumentSpec {
        key: "pubsubPeerInterest",
        name: "proxy.pubsub.peer.interest",
        kind: Kind::UpDownCounter,
        description: "Entries in the table of peers' interest",
        unit: None,
    },
    InstrumentSpec {
        key: "pubsubPeerReconnects",
        name: "proxy.pubsub.peer.reconnects",
        kind: Kind::Counter,
        description: "Connections to a peer made again after one was lost",
        unit: None,
    },
    InstrumentSpec {
        key: "pubsubPeerRefused",
        name: "proxy.pubsub.peer.refused",
        kind: Kind::Counter,
        description: "Peer connections refused (reason: network, unauthorized)",
        unit: None,
    },
    InstrumentSpec {
        key: "pubsubPeerDropped",
        name: "proxy.pubsub.peer.dropped",
        kind: Kind::Counter,
        description: "Messages for a peer dropped from its queue (reason: queue_full, expired)",
        unit: None,
    },
    InstrumentSpec {
        key: "replayRemoteRequests",
        name: "proxy.replay.remote.requests",
        kind: Kind::Counter,
        description: "Resumes this instance asked the others to answer (replay.request)",
        unit: None,
    },
    InstrumentSpec {
        key: "replayRemoteAnswers",
        name: "proxy.replay.remote.answers",
        kind: Kind::Counter,
        description: "Answers to replay.request (direction: sent, received)",
        unit: None,
    },
    InstrumentSpec {
        key: "replayRemoteGaps",
        name: "proxy.replay.remote.gaps",
        kind: Kind::Counter,
        description: "Resumes no instance could answer",
        unit: None,
    },
    InstrumentSpec {
        key: "gossipDatagrams",
        name: "proxy.cluster.gossip.datagrams",
        kind: Kind::Counter,
        description: "Gossip datagrams (direction: sent, received; kind: ping, ack, ping-req, sync, members, leave)",
        unit: None,
    },
    InstrumentSpec {
        key: "gossipDropped",
        name: "proxy.cluster.gossip.dropped",
        kind: Kind::Counter,
        description: "Gossip datagrams dropped unread (reason: network, oversize, malformed, signature, stale, replay)",
        unit: None,
    },
    InstrumentSpec {
        key: "gossipMembers",
        name: "proxy.cluster.gossip.members",
        kind: Kind::UpDownCounter,
        description: "Gossip members known, this instance included (state: alive, suspect, dead, left)",
        unit: None,
    },
    InstrumentSpec {
        key: "gossipSuspicions",
        name: "proxy.cluster.gossip.suspicions",
        kind: Kind::Counter,
        description: "Gossip members that became suspect",
        unit: None,
    },
    InstrumentSpec {
        key: "gossipDeaths",
        name: "proxy.cluster.gossip.deaths",
        kind: Kind::Counter,
        description: "Gossip members declared dead",
        unit: None,
    },
    InstrumentSpec {
        key: "gossipRefutations",
        name: "proxy.cluster.gossip.refutations",
        kind: Kind::Counter,
        description: "Suspicions of this instance it refuted",
        unit: None,
    },
    InstrumentSpec {
        key: "gossipInterest",
        name: "proxy.cluster.gossip.interest",
        kind: Kind::Counter,
        description: "Full interest lists due to a peer with gossip on (outcome: sent, skipped when its view matched)",
        unit: None,
    },
    InstrumentSpec {
        key: "pluginCompileDuration",
        name: "proxy.plugin.compile.duration",
        kind: Kind::Histogram,
        description: "Time to compile and link one WebAssembly component plugin at load, in milliseconds, by plugin",
        unit: Some("ms"),
    },
    InstrumentSpec {
        key: "pluginInstantiateDuration",
        name: "proxy.plugin.instantiate.duration",
        kind: Kind::Histogram,
        description: "Time to make one instance of a WebAssembly component plugin, in milliseconds, by plugin",
        unit: Some("ms"),
    },
    InstrumentSpec {
        key: "pluginInstances",
        name: "proxy.plugin.instances",
        kind: Kind::UpDownCounter,
        description: "Instances of each WebAssembly component plugin, by plugin and state (busy, idle)",
        unit: None,
    },
];

/// The instrument with this TypeScript key.
pub fn spec(key: &str) -> Option<&'static InstrumentSpec> {
    INSTRUMENTS.iter().find(|s| s.key == key)
}

/// The meter and tracer name when the host names none — TypeScript's default.
pub const DEFAULT_SCOPE: &str = "gatecast";

/// `route_type` for HTTP metrics — TypeScript's `classifyRoute`: a hosted
/// control endpoint by name, else `sse` for an event stream, else `proxy`.
/// `endpoints` are the control endpoints THIS listener hosts.
/// TypeScript's `classifyRoute`: the first surface (longest prefix first)
/// whose control endpoint `url` addresses names the type.
pub fn classify_route(url: &str, is_sse: bool, surfaces: &[crate::surfaces::ResolvedSurface]) -> &'static str {
    for surface in surfaces {
        let kind = route_type(url, false, &surface.prefix, &surface.endpoints);
        if kind != "proxy" {
            return kind;
        }
    }
    if is_sse {
        "sse"
    } else {
        "proxy"
    }
}

pub fn route_type(url: &str, is_sse: bool, prefix: &str, endpoints: &[String]) -> &'static str {
    let hosts = |e: &str| endpoints.iter().any(|h| h == e);
    let is = |name: &str| url == format!("{prefix}/{name}") || url == format!("{prefix}/{name}.js");
    if hosts("client") && is("client") {
        return "client";
    }
    if hosts("worker") && is("worker") {
        return "worker";
    }
    for name in ["message", "publish", "callback"] {
        if hosts(name) && url.starts_with(&format!("{prefix}/{name}/")) {
            return match name {
                "message" => "message",
                "publish" => "publish",
                _ => "callback",
            };
        }
    }
    if is_sse {
        "sse"
    } else {
        "proxy"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_and_names_are_unique() {
        for (i, a) in INSTRUMENTS.iter().enumerate() {
            for b in &INSTRUMENTS[i + 1..] {
                assert_ne!(a.key, b.key);
                assert_ne!(a.name, b.name);
            }
        }
        assert_eq!(INSTRUMENTS.len(), 64);
    }

    #[test]
    fn route_type_is_classify_route() {
        let all: Vec<String> = ["client", "worker", "message", "publish", "callback"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        assert_eq!(
            route_type("/_proxy/client.js", false, "/_proxy", &all),
            "client"
        );
        assert_eq!(
            route_type("/_proxy/message/abc", false, "/_proxy", &all),
            "message"
        );
        assert_eq!(
            route_type("/_proxy/message/abc", true, "/_proxy", &[]),
            "sse"
        );
        assert_eq!(route_type("/x", false, "/_proxy", &all), "proxy");
    }
}
