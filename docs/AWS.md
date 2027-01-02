# AWS: signed upstreams and a KMS session signer

gatecast can sign what it forwards with AWS Signature Version 4. That lets a
route front an API Gateway (`execute-api`) or a Lambda function URL (`lambda`)
that requires IAM authorization. The mint of a [session](SESSION.md) can also
sign its tokens with an Ed25519 key held in AWS KMS. Both use the credential
chain below, and neither needs the AWS SDK.

## Signing a route's forwarded requests: `signAws`

```ts
export default {
  name: 'reports', shouldHandle: { host: /^reports\./ }, backend: 'https://abc123.execute-api.us-west-2.amazonaws.com',
  auth: 'signed',
  signAws: { service: 'execute-api' },          // region: from the backend's host, or give it
};
```

```json
{ "name": "reports", "host": "reports.example.com", "backend": "https://abc123.execute-api.us-west-2.amazonaws.com",
  "auth": "signed", "signAws": { "service": "execute-api" } }
```

- **`service`** is required: `execute-api`, `lambda`, or any other AWS service
  name.
- **`region`** defaults to the region in the backend's hostname
  (`<id>.execute-api.<region>.amazonaws.com`, `<id>.lambda-url.<region>.on.aws`).
  A backend whose host names no region, such as a custom domain, needs it.
  Start-up refuses a `service` or `region` that is not a lowercase name, and
  any other field.
- **What is signed:** the method, the path the backend receives, the query,
  the body (the module reads it whole), `host`, `content-type` and the
  `x-amz-*` headers the signer adds (`x-amz-date`, `x-amz-content-sha256`,
  `x-amz-security-token`). Nothing else is signed, so a header a hop adds or drops
  later cannot break the signature.
- **What is replaced:** the caller's `Authorization` and any `x-amz-*` headers
  it sent never reach the backend. The route's own authentication has already
  run by then (`auth`, `principalHeader`).
- **Failure:** when no credentials are configured or they cannot be fetched,
  or no region is known, the request is answered **502** and never forwarded
  unsigned. The reason is logged as a warning, without the credentials.
- **Order:** the `signAws` module is the last before `forward`
  (`docs/MODULES.md`). Hooks and transcoding see the request before it is
  signed.

The path is normalised as the AWS SDK does before it is signed: empty and `.`
segments are dropped, `..` removes the segment before it, a trailing slash is
kept, and each segment is URI-encoded. The signer is held to
`packages/gatecast/test/fixtures/aws.json`, which
`scripts/gen-aws-fixture.mjs` generates from `@smithy/signature-v4`, the AWS
SDK's own signer. Both runtimes reproduce it byte for byte.

## Credentials

gatecast reads the same environment variables as the AWS SDKs, in the same
order:

1. **Static keys:** `AWS_ACCESS_KEY_ID` + `AWS_SECRET_ACCESS_KEY`
   (+ `AWS_SESSION_TOKEN`).
2. **Web identity (EKS IRSA):** `AWS_WEB_IDENTITY_TOKEN_FILE` + `AWS_ROLE_ARN`
   (+ `AWS_ROLE_SESSION_NAME`, default `gatecast`). The token is exchanged at
   the regional STS endpoint (`AssumeRoleWithWebIdentity`; region from
   `AWS_REGION`, else `us-east-1`; `AWS_ENDPOINT_URL_STS` changes it).
3. **Container endpoint (ECS, EKS Pod Identity):**
   `AWS_CONTAINER_CREDENTIALS_RELATIVE_URI` or `…_FULL_URI`, with
   `AWS_CONTAINER_AUTHORIZATION_TOKEN` or `…_TOKEN_FILE`.
4. **Instance metadata (EC2, IMDSv2):** unless `AWS_EC2_METADATA_DISABLED` is
   `true` (`AWS_EC2_METADATA_SERVICE_ENDPOINT` changes the address).

Temporary credentials are cached and fetched again five minutes before they
expire, one fetch at a time. Start-up logs which source was chosen
(`describeAwsCredentialSource`), never a value. The region comes from
`AWS_REGION`, else `AWS_DEFAULT_REGION`. `AWS_ENDPOINT_URL_<SERVICE>` and
`AWS_ENDPOINT_URL` change an endpoint, for LocalStack and tests.

- **TypeScript:** `startServer({ awsCredentials })` takes credentials or a
  provider. `awsCredentials({ env: process.env })` from `gatecast/aws` is the
  chain above, and any AWS SDK provider also works. A `signAws` route with no
  `awsCredentials` answers 502 and logs why.
- **Rust:** `ProxyConfig.aws_credentials` takes an
  `Arc<gatecast_proxy::aws::CredentialProvider>`
  (`CredentialProvider::from_env(&lookup, None)`). This needs the `aws`
  feature of `gatecast-proxy`. Without it, a `signAws` route answers 502.
- **`gatecast-server`** builds the chain from its environment when any route
  has `signAws` or the mint uses `kms`. It is built with `aws`, a default
  feature.

## A KMS session signer

The mint signs session tokens with an Ed25519 key. With KMS, the private key
never leaves AWS. Create the key with key spec `ECC_NIST_EDWARDS25519` and
usage `SIGN_VERIFY`. Give the gateway's role `kms:Sign` on that key, and give
whoever publishes the public key `kms:GetPublicKey`. Ed25519 signatures are
deterministic, so a KMS key and a local copy of the same key give identical
tokens, and tests can use the local signer.

```ts
import { awsCredentials, kmsEd25519Signer } from 'gatecast/aws';

startServer({
  session: {
    mint: { keyId: 'k1', audience: 'apm',
            sign: kmsEd25519Signer('alias/session-signing', { credentials: awsCredentials({ env: process.env }), env: process.env }) },
    accept: { audience: 'apm', keys: [publicKeySpkiBase64] },
  },
});
```

`gatecast-server`: `"session": { "mint": { "kms": { "keyId": "alias/session-signing", "region": "us-west-2" } } }`
in place of `privateKeyFile`. Giving both is refused. `region` defaults to
`AWS_REGION`, and `endpoint` to `AWS_ENDPOINT_URL_KMS`. Rust library callers
use `gatecast_proxy::aws::KmsEd25519Signer::new(key_id, region, endpoint, credentials)`,
a `SessionSigner`.

When KMS fails, the mint answers 503 and the failure is logged with the
error's type (`AccessDeniedException`, …), never its message.

## TypeScript building blocks (`gatecast/aws`)

- **Signing:** `signAwsRequest(input, credentials)` is pure and returns the
  headers to add. `awsSigner({ service, region?, credentials })` and
  `awsFetch(signer)` build a signing `fetch`. `awsRegionOfHost(host)` reads
  the region from a hostname.
- **Credentials:** `awsCredentials({ env })`, `awsCredentialSource(env)`,
  `describeAwsCredentialSource(source)`, `awsRegionFromEnv(env)`,
  `awsServiceEndpoint(env, service, region)`, and the pure request and answer
  rules `webIdentityRequest`, `webIdentityAnswer`, `jsonCredentialsAnswer` and
  `awsCredentialsFresh`.
- **KMS:** `kmsEd25519Signer(keyId, options)`, `kmsSignRequest`,
  `kmsSignAnswer`.

Rust has the same pieces: the pure rules are in `gatecast_core::aws` (feature
`aws`), and the I/O is in `gatecast_proxy::aws`.
