/**
 * The MQTT plugin's connect options (`mqttConnectOptions`): the client id
 * prefix, and TLS beyond `mqtts://` — a CA and a client certificate, inline or
 * a file — with the same refusals as the Rust transport
 * (`crates/gatecast-proxy/tests/transports.rs`, which also proves mutual TLS
 * end to end against a broker requiring a client certificate).
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { mqttConnectOptions } from '../src/pubsub/plugins/mqtt.js';

let dir: string;
let cert: string;
let key: string;

beforeAll(() => {
  dir = mkdtempSync(join(tmpdir(), 'gatecast-mqtt-tls-'));
  execFileSync('openssl', ['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-keyout', join(dir, 'key.pem'), '-out', join(dir, 'cert.pem'), '-days', '1', '-subj', '/CN=pod'], { stdio: 'ignore' });
  cert = readFileSync(join(dir, 'cert.pem'), 'utf8');
  key = readFileSync(join(dir, 'key.pem'), 'utf8');
});
afterAll(() => rmSync(dir, { recursive: true, force: true }));

describe('mqttConnectOptions', () => {
  it('the client id: gatecast-<instance>, or the prefix asked for', () => {
    expect(mqttConnectOptions({ url: 'mqtt://b' }, 'i1')).toEqual({ clientId: 'gatecast-i1', clean: true });
    expect(mqttConnectOptions({ url: 'mqtt://b', clientIdPrefix: 'fleet' }, 'i1').clientId).toBe('fleet-i1');
    expect(() => mqttConnectOptions({ url: 'mqtt://b', clientIdPrefix: '' }, 'i1')).toThrow('mqtt clientIdPrefix: empty');
  });

  it('⚠ TLS for AWS IoT Core: a client certificate (a file or inline) and a CA, on mqtts://', () => {
    const options = mqttConnectOptions({
      url: 'mqtts://abc-ats.iot.us-west-2.amazonaws.com:8883',
      tls: { ca: join(dir, 'cert.pem'), cert: join(dir, 'cert.pem'), key },
    }, 'i1');
    expect(options).toMatchObject({ ca: cert, cert, key });
    expect(mqttConnectOptions({ url: 'ssl://b', tls: { ca: cert } }, 'i1')).toMatchObject({ ca: cert });
    expect(mqttConnectOptions({ url: 'mqtts://b', tls: { ca: cert } }, 'i1')).not.toHaveProperty('cert');
  });

  it.each([
    [{ url: 'mqtt://b', tls: {} }, 'mqtt tls needs an mqtts:// url'],
    [{ url: 'mqtts://b', tls: { cert: 'x' } }, 'mqtt tls: cert and key go together'],
    [{ url: 'mqtts://b', tls: { key: 'x' } }, 'mqtt tls: cert and key go together'],
    [{ url: 'mqtts://b', tls: { ca: '/no/such/ca.pem' } }, /^mqtt tls\.ca: /],
  ] as const)('refuses %j', (config, message) => {
    expect(() => mqttConnectOptions(config, 'i1')).toThrow(message);
  });
});
