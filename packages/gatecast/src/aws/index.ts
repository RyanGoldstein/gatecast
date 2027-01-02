/**
 * `gatecast/aws`: AWS request signing (SigV4), the AWS credential chain and
 * a KMS Ed25519 session signer — with `node:crypto` and `fetch` only. The
 * AWS SDK is never needed; any SDK credential provider still works as an
 * `AwsCredentialSource`. `docs/AWS.md`.
 */
export {
  signAwsRequest, awsSigner, awsFetch, awsRegionOfHost, resolveAwsCredentials, amzDate, parseIso8601, sha256Hex,
  type AwsCredentials, type AwsCredentialSource, type AwsSignInput, type AwsSigner,
} from './sigv4.js';
export {
  awsCredentials, awsCredentialSource, describeAwsCredentialSource, awsRegionFromEnv, awsServiceEndpoint,
  webIdentityRequest, webIdentityAnswer, jsonCredentialsAnswer, awsCredentialsFresh,
  AWS_CONTAINER_HOST, AWS_INSTANCE_ENDPOINT, AWS_DEFAULT_SESSION_NAME, AWS_REFRESH_BEFORE_SECONDS,
  type AwsCredentialProvider, type AwsCredentialsOptions, type AwsCredentialSourceKind, type AwsEnv,
} from './credentials.js';
export { kmsEd25519Signer, kmsSignRequest, kmsSignAnswer, type KmsSignerOptions } from './kms.js';
