/** @type {import('next').NextConfig} */
export default {
  // The server action imports only `gatecast/attached` (no gateway code), so
  // nothing of the gateway is bundled into the app; it runs in server.mjs.
};
