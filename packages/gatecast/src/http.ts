import { IncomingHttpHeaders } from 'node:http';

/**
 * Extended HTTP headers that includes CORS headers missing from Node's
 * built-in `IncomingHttpHeaders` type.
 */
export interface HttpHeaders extends IncomingHttpHeaders {
  'access-control-allow-credentials'?: string,
}
