import { createSocket, type Socket } from 'node:dgram';
import { createHmac, timingSafeEqual } from 'node:crypto';
import type { PubSubPlugin, PubSubPluginContext } from '../types.js';
import type { BroadcastConfig } from './_broadcast.js';
import { deliverBroadcast, encodeBroadcast } from './_broadcast.js';

/**
 * Configuration for the `MulticastConfig` consumer.
 *
 * Brokerless UDP multicast. LAN/bare-metal only — EKS does not forward multicast.
 */
export interface MulticastConfig extends BroadcastConfig {
  /** Group address; an IPv6 address selects udp6. **Activates the plugin.** Default: 239.255.42.99. (was `MULTICAST_ADDRESS`) */
  address?: string;
  /** Activate on the defaults without naming an address. (was `MULTICAST_ENABLED`) */
  enabled?: boolean;
  /** Group port. Default: 41234. (was `MULTICAST_PORT`) */
  port?: number;
  /** Local interface address, for multi-homed hosts. (was `MULTICAST_INTERFACE`) */
  interfaceAddress?: string;
  /** Hop limit. Default: 1 — stays on the local segment. (was `MULTICAST_TTL`) */
  ttl?: number;
  /** Deliver to other processes on this host. Default: true. (was `MULTICAST_LOOPBACK`) */
  loopback?: boolean;
  /** Refuse payloads above this. Default: 1400. (was `MULTICAST_MAX_BYTES`) */
  maxBytes?: number;
  /** Shared secret; datagrams are HMAC-signed and unsigned ones discarded. Without it the group is open to anything on the segment. (was `MULTICAST_SECRET`) */
  secret?: string;
}


/**
 * UDP multicast transport.
 *
 * Cross-instance pub-sub with no broker at all: each instance joins a multicast
 * group and every publish is one datagram that the network fans out. Nothing to
 * run, nothing to configure per instance, and instances discover each other by
 * virtue of being on the same segment.
 *
 * That is the whole appeal, and the limits are real. Read them before choosing it:
 *
 *   - **Delivery is best-effort.** UDP has no acknowledgement, retry or ordering.
 *     A dropped datagram is a message some subscribers simply never see. Fine for
 *     presence, cache invalidation, or live updates that the next one supersedes;
 *     wrong for anything a user would notice missing.
 *   - **One datagram per message.** Payloads above the network's MTU fragment, and
 *     a fragment lost is the whole message lost, so oversized messages are dropped
 *     with an error rather than sent (see `MULTICAST_MAX_BYTES`).
 *   - **Most cloud networks do not carry multicast.** AWS VPC does not, outside
 *     Transit Gateway multicast domains, and neither the AWS VPC CNI nor Calico
 *     forwards it between pods. This is a transport for a LAN, a bare-metal
 *     cluster, a docker bridge network, or local development — not for EKS.
 *   - **The group is open by default.** Anything that can send to the address can
 *     publish to any topic. Set `MULTICAST_SECRET` on any network you do not
 *     wholly control; datagrams are then signed and unsigned ones are ignored.
 *
 * Configuration:
 *   MULTICAST_ADDRESS   — group address (default: `239.255.42.99`, admin-scoped).
 *                         An IPv6 address (`ff02::...`) selects udp6.
 *   MULTICAST_PORT      — group port (default: 41234)
 *   MULTICAST_INTERFACE — local interface address, for multi-homed hosts
 *   MULTICAST_TTL       — hop limit (default: 1 — stays on the local segment)
 *   MULTICAST_LOOPBACK  — deliver to other processes on this host (default: true)
 *   MULTICAST_MAX_BYTES — refuse payloads above this (default: 1400)
 *   MULTICAST_SECRET    — shared secret; when set, datagrams are HMAC-signed and
 *                         unsigned or mis-signed ones are discarded
 */

const DEFAULT_ADDRESS = '239.255.42.99';
const DEFAULT_PORT = 41234;
/** Below the 1500-byte Ethernet MTU with room for IP and UDP headers. */
const DEFAULT_MAX_BYTES = 1400;

let socket: Socket | null = null;

function address(ctx: PubSubPluginContext<MulticastConfig>): string {
  return ctx.config.address ?? DEFAULT_ADDRESS;
}

function port(ctx: PubSubPluginContext<MulticastConfig>): number {
  const raw = Number(ctx.config.port ?? DEFAULT_PORT);
  return Number.isInteger(raw) && raw > 0 && raw < 65536 ? raw : DEFAULT_PORT;
}

function maxBytes(ctx: PubSubPluginContext<MulticastConfig>): number {
  const raw = Number(ctx.config.maxBytes ?? DEFAULT_MAX_BYTES);
  return Number.isInteger(raw) && raw > 0 ? raw : DEFAULT_MAX_BYTES;
}

/** IPv6 group addresses select a udp6 socket. */
function isIPv6(addr: string): boolean {
  return addr.includes(':');
}

// ── Datagram authentication ──────────────────────────────────────────

const SIGNATURE_BYTES = 32;

/**
 * Sign a payload, when a shared secret is configured.
 *
 * The signature is prefixed rather than wrapped in JSON so verification can
 * reject a forgery without parsing attacker-controlled input first.
 */
export function sign(payload: string, secret: string): Buffer {
  const mac = createHmac('sha256', secret).update(payload, 'utf8').digest();
  return Buffer.concat([mac, Buffer.from(payload, 'utf8')]);
}

/** Verify and strip a signature. Returns null when it does not check out. */
export function verify(datagram: Buffer, secret: string): string | null {
  if (datagram.length <= SIGNATURE_BYTES) return null;
  const received = datagram.subarray(0, SIGNATURE_BYTES);
  const payload = datagram.subarray(SIGNATURE_BYTES);
  const expected = createHmac('sha256', secret).update(payload).digest();
  // Constant-time: a timing oracle on a signature check is still an oracle.
  if (received.length !== expected.length) return null;
  if (!timingSafeEqual(received, expected)) return null;
  return payload.toString('utf8');
}

const plugin: PubSubPlugin<MulticastConfig> = {
  name: 'multicast',
  description: 'Brokerless cross-instance pub-sub over UDP multicast (LAN only)',
  // Last by default: it is the least reliable transport here, so it should never
  // win automatic selection over a broker that is also configured.
  priority: 200,

  canActivate: (ctx) => Boolean(ctx.config.address || ctx.config.enabled === true),

  async start(ctx: PubSubPluginContext<MulticastConfig>): Promise<void> {
    const group = address(ctx);
    const groupPort = port(ctx);
    const iface = ctx.config.interfaceAddress;
    const secret = ctx.config.secret;

    if (!secret) {
      ctx.log.warn(
        'no MULTICAST_SECRET set — anything that can reach the group may publish to any topic',
      );
    }

    socket = createSocket({ type: isIPv6(group) ? 'udp6' : 'udp4', reuseAddr: true });

    socket.on('error', (err) => ctx.log.error('socket error:', err));

    socket.on('message', (datagram) => {
      let payload: string | null;
      if (secret) {
        payload = verify(datagram, secret);
        if (payload === null) {
          // Expected on a shared segment carrying other traffic; not alarming
          // on its own, but silence would hide a misconfigured secret.
          ctx.log.warn('discarded a datagram that failed signature verification');
          return;
        }
      } else {
        payload = datagram.toString('utf8');
      }
      // deliverBroadcast drops this instance's own echo, which matters here
      // because loopback is on by default.
      deliverBroadcast(payload, ctx);
    });

    await new Promise<void>((resolve, reject) => {
      const onError = (err: Error): void => reject(err);
      socket!.once('error', onError);
      // Bound to the group port on all interfaces so every member receives.
      socket!.bind(groupPort, () => {
        socket!.off('error', onError);
        try {
          socket!.addMembership(group, iface);
          socket!.setMulticastTTL(Number(ctx.config.ttl ?? 1));
          // Loopback on by default so several instances on one host — the usual
          // local-development shape — actually hear each other.
          socket!.setMulticastLoopback(ctx.config.loopback !== false);
          if (iface) socket!.setMulticastInterface(iface);
          resolve();
        } catch (err) {
          reject(err instanceof Error ? err : new Error(String(err)));
        }
      });
    });

    // Never hold the process open for a socket that carries best-effort traffic.
    socket.unref();
    ctx.log.info(`joined ${group}:${groupPort}${iface ? ` on ${iface}` : ''}`);
  },

  stop(ctx: PubSubPluginContext<MulticastConfig>): void {
    if (!socket) return;
    try {
      socket.dropMembership(address(ctx), ctx.config.interfaceAddress);
    } catch {
      // Already gone, or the interface disappeared — closing covers it.
    }
    socket.close();
    socket = null;
    ctx.log.info('left the group');
  },

  publish(topic, message, ctx): void {
    if (!socket) return;

    const payload = encodeBroadcast(topic, message, ctx.instanceId);
    const secret = ctx.config.secret;
    const datagram = secret ? sign(payload, secret) : Buffer.from(payload, 'utf8');
    const limit = maxBytes(ctx);

    if (datagram.length > limit) {
      // Fragmenting would make one lost fragment cost the whole message, and a
      // silently truncated message is worse than an absent one.
      ctx.log.error(
        `message for "${topic}" is ${datagram.length} bytes, over the ${limit}-byte ` +
          'datagram limit, and was dropped. Use a broker transport for payloads this size.',
      );
      return;
    }

    socket.send(datagram, port(ctx), address(ctx), (err) => {
      if (err) ctx.log.error('send failed:', err);
    });
  },
};

export default plugin;
