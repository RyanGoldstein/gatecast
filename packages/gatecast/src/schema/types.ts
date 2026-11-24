/**
 * Compiling OpenAPI into protobuf descriptors.
 *
 * One artifact, two engines. The TypeScript and Rust transcoders both read the
 * descriptor set this produces, which is what stops them drifting — the same
 * reason the glob conformance suite exists.
 *
 * **OpenAPI → proto is the lossy direction, and deliberately so.** Envoy's
 * `grpc_json_transcoder` and gRPC-Gateway both go proto → REST because protobuf
 * is the narrower type system. Going the other way means every construct
 * protobuf cannot express has to be mapped or reported, never silently dropped —
 * which is what `Diagnostic` is for.
 */

/** How an rpc is reached over HTTP. */
export interface HttpRule {
  /** Method name on the service, e.g. `GetDocument`. */
  rpc: string;
  /** Fully-qualified service name. */
  service: string;
  method: string;
  /** Path template with `{param}` placeholders, as written in the OpenAPI doc. */
  path: string;
  /** Request message field carrying the body, or `*` for the whole message. */
  body?: string;
  /** Request fields sourced from the path template. */
  pathParams: string[];
  /** Request fields sourced from the query string. */
  queryParams: string[];
  requestType: string;
  responseType: string;
  /** Streaming, which OpenAPI cannot express — see `x-grpc-streaming`. */
  streaming: 'none' | 'server' | 'client' | 'bidi';
}

export type DiagnosticCode =
  | 'allof-conflict'
  | 'anyof-erased'
  | 'freeform-erased'
  | 'map-key-stringified'
  | 'missing-operation-id'
  | 'unsupported-type'
  | 'unresolved-ref'
  | 'duplicate-rpc'
  | 'no-success-response'
  | 'nullable-optional';

export interface Diagnostic {
  /** `error` fails the compile; `warning` records a documented loss. */
  severity: 'error' | 'warning';
  code: DiagnosticCode;
  /** Where in the OpenAPI document, as a JSON pointer. */
  pointer: string;
  message: string;
}

export interface CompileOptions {
  /** Proto package for generated messages. Default: `openapi`. */
  packageName?: string;
  /** Service name for generated rpcs. Default: `Api`. */
  serviceName?: string;
  /**
   * Treat lossy constructs as errors rather than warnings.
   *
   * Off by default: a real specification almost always contains something
   * protobuf cannot express exactly, and refusing to compile would make the
   * tool unusable. On for a spec you intend to round-trip faithfully.
   */
  strict?: boolean;
}

export interface CompileResult {
  /** Encoded `FileDescriptorSet` — the artifact both engines read. */
  descriptorSet: Buffer;
  /** HTTP ↔ rpc mapping. Not in the descriptor; see the note in `compile`. */
  httpRules: HttpRule[];
  diagnostics: Diagnostic[];
  /** True when no diagnostic has severity `error`. */
  ok: boolean;
}
