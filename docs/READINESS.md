# Readiness: `<prefix>/ready`

`GET <prefix>/ready` (default `/_/ready`) is served on the surface that takes
proxied traffic — the port a load balancer and the kubelet probe — in both
runtimes. Derived like every control endpoint: a deployment that lists its
surfaces' `endpoints` explicitly must list `ready` too. It answers whether this process can proxy **now**, and whether it is
**staying**.

| Answer | When |
|---|---|
| `200 {"status":"ready"}` | A real request went through the upstream client to the in-process echo backend and came back. |
| `503 {"status":"draining","reason":"draining"}` | A drain has begun (`stop()`, SIGTERM). The process is still serving its pre-stop window. |
| `503 {"status":"unready","reason":"echo-failed" \| "echo-mismatch" \| "not-started"}` | The probe did not come back, in time or intact. |

`HEAD` gives the same status with no body; any other method is 405. Always
`Cache-Control: no-store`.

## A real request, not a port check

At start, gatecast runs a tiny echo backend bound to `127.0.0.1` on an
ephemeral port, reachable from this process only. Each probe sends it a random
nonce through the same upstream client every proxied request uses: connection
setup, the backend timeout and header handling. The probe is 200 only when the
nonce comes back within 1 s. So `ready` proves the listener accepts, the event
loop is responsive and the process can forward, without depending on anything
outside it.

⚠ **No real backend is involved, on purpose.** If a backend (an APM server, a
metrics store, a pub-sub broker) were part of readiness, its outage would take
every pod out of rotation at once, and every host with it. Check backends in a
deep health check or in monitoring, never in a probe.

## Draining

From the moment a drain begins, `ready` answers 503 while the listener keeps
accepting through its pre-stop window (`DRAIN_PRE_STOP_MS`, `preStopDelayMs`).
A load balancer and the kubelet stop sending **new** connections before the
listener stops accepting them. Without this, a client can be routed to a pod
that is about to close, which shows up as a reset ("socket hang up").

An application's own health route (liveness) is separate and stays up through
the drain.

## Not authenticated, not a route

`ready` answers whatever the surface's `auth` says, because a probe carries no
credential, and it reveals nothing but ready, draining or unready. It is a
control endpoint, not a route: a route cannot shadow it, and the path filter
(`ALLOW_PATHS`, `DENY_PATHS`) still applies, so list it in an `ALLOW_PATHS`
inventory. `gatecast-server` serves it whatever `CONTROL_ENDPOINTS` lists, and
needs no control plane for it.

## Kubernetes

```yaml
readinessProbe:
  httpGet: { path: /_/ready, port: http }
  periodSeconds: 5
  failureThreshold: 2
```

With an NLB in IP mode, point its health check at `/_/ready` on the traffic port
too. Then the load balancer itself has seen a real request through the pipeline
before it sends traffic. Size the pre-stop delay to cover the load balancer
noticing the pod is leaving (a health-check interval or two), the drain timeout
to match the target group's deregistration delay, and
`terminationGracePeriodSeconds` to cover both.
