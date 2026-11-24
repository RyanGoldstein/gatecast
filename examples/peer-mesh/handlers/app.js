// One route for the whole example: page loads go to the `page` backend, and a
// WebSocket or SSE request on the same path becomes a messaging connection.
export default {
  shouldHandle: '/',
  backend: 'page',
  auth: false,          // demo only — a real deployment authenticates connections
  messaging: true,
};
