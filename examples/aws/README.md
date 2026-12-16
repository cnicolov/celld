# Named AWS roles

```js
const role = env.AWS.getRole("my-customer");
const { Account } = await role.getCallerIdentity();
const report = await role.invoke("make-report", { account: Account, requestId });
```

`getRole` is synchronous. The first call exchanges a projected OIDC token for
a 15-minute AWS STS session. celld signs regional requests with SigV4 and
refreshes the session on demand in its last minute. The Worker sees the
allowed `role.functions` and operation results. The token, session credentials,
and signing operations stay on the host. There is no fallback to the node's
storage credentials.

## Configure the host

Set `CELLD_AWS_ROLES` to a JSON array on every node running the Worker, or
in the environment of `celld dev .`. The setting is absent by default.
These example account numbers, paths and external ID are illustrative:

```json
[
  {
    "script": "aws-reports",
    "name": "my-account",
    "region": "eu-west-1",
    "tokenFile": "/var/run/secrets/celld/aws-token",
    "roleArn": "arn:aws:iam::111111111111:role/ReportReader"
  },
  {
    "script": "aws-reports",
    "name": "my-customer",
    "region": "eu-west-1",
    "tokenFile": "/var/run/secrets/celld/aws-token",
    "roleArn": "arn:aws:iam::222222222222:role/CustomerReports",
    "via": {
      "roleArn": "arn:aws:iam::111111111111:role/ReportBroker",
      "externalId": "replace-with-a-unique-provider-generated-id"
    },
    "functions": ["make-report"]
  }
]
```

`script` is the deployed Wrangler name. Anyone able to deploy that name
can exercise its grants. Use a fleet with trusted deployment writers. A
script with no grants gets no AWS binding. Restart nodes to change grants.
Never put a token in the manifest or the grants. Mount a rotating token
file readable by celld; the issuer (for example Kubernetes) supplies it.

- **Direct OIDC:** register the issuer in the target account. The role trusts
  that provider for `sts:AssumeRoleWithWebIdentity` with exact `aud` and
  `sub` conditions for the intended workload. Use a dedicated subject and
  token mount if the customer needs independent workload identity.
- **Brokered access:** configure that OIDC trust on the broker role in
  your account. Allow the broker `sts:AssumeRole` on the exact customer
  ARN. The customer role trusts that broker ARN with a `StringEquals`
  condition on `sts:ExternalId`. Generate a distinct ID per customer
  account and verify that assuming without it or with the wrong ID fails
  before onboarding. See [AWS third-party access guidance](https://docs.aws.amazon.com/IAM/latest/UserGuide/id_roles_common-scenarios_third-party.html).

In either case grant the **target** role `lambda:InvokeFunction` only on
the intended function ARNs. `functions` further restricts invocation to
unqualified names in the configured region and account. Without `functions`
or `mcpRegion` only `GetCallerIdentity` is available. This binding supports commercial AWS regions,
synchronous JSON Lambda invocations, 6 MiB payloads and a 30-second HTTP
timeout per request. Lambda code runs with its own execution role; validate
its input and limit its permissions.

## Workflows and agent tools

[`index.js`](index.js) shows two ways to use the same grant:

- `Report` calls STS and Lambda in separate durable `step.do` actions. Only
  results are recorded. Deduplicate writes using the Workflow instance ID
  in the function: a retry can repeat an invocation after a lost response.
- `CustomerTools` is a private service entrypoint with a stateless MCP
  Streamable HTTP POST handler. It advertises `aws_identity` and one
  `lambda_<name>` tool per allowed function. The caller supplies the Lambda
  event as tool arguments. Only expose functions suitable for agent input.
  This small server implements its own tools, not AWS's managed MCP catalog.

The public handler returns 404. Bind the named entrypoint in a trusted gateway
using `"services": [{"binding":"CUSTOMER","service":"aws-reports","entrypoint":"CustomerTools"}]`.
After authenticating the agent and authorizing it for this customer, forward
server-to-server MCP requests with `env.CUSTOMER.fetch(request)` or start
the Workflow with `await env.CUSTOMER.startReport()`. The gateway owns access
control. The example rejects browser Origin headers. Keep the alias fixed
by the authorized route, never supplied by a tool argument.

## AWS's managed MCP server

To expose the [official AWS MCP Server](https://docs.aws.amazon.com/agent-toolkit/latest/userguide/getting-started-aws-mcp-server.html)
to an authorized agent, set `mcpRegion` on a grant. For example, add this
entry to the array above, using the same customer external ID:

```json
{
  "script": "aws-reports",
  "name": "my-customer-agent",
  "region": "eu-west-1",
  "mcpRegion": "eu-west-1",
  "tokenFile": "/var/run/secrets/celld/aws-token",
  "roleArn": "arn:aws:iam::222222222222:role/CustomerAgent",
  "via": {
    "roleArn": "arn:aws:iam::111111111111:role/ReportBroker",
    "externalId": "replace-with-a-unique-provider-generated-id"
  }
}
```

```js
// After gateway authentication and authorization for this customer:
return env.AWS.getRole("my-customer-agent").mcp.fetch(request);
```

The same code works for direct OIDC. You can enable `mcpRegion` on an
existing role to reuse its session. **Managed tools use the target role's
IAM permissions, independently of `functions`.** Prefer a separate,
least-privilege agent role. The Lambda allowlist only governs direct
`role.invoke` calls. Restrict services, regions and resources in IAM.

The `ManagedAws` example entrypoint can be bound by the gateway instead of
`CustomerTools`. Authorize that route separately. Maintain the same customer
and role for each MCP session. Server-to-server POST, GET and DELETE go only
to `https://aws-mcp.<mcpRegion>.api.aws/mcp`. celld signs for `aws-mcp` in
that endpoint region, not necessarily the region of the resources. Supported
endpoints: `us-east-1`, `us-west-2`, `eu-central-1`, `eu-west-1`, `eu-west-2`,
`ap-southeast-1`, `ap-southeast-2`, `ap-northeast-1`.

Request URLs, cookies and gateway authorization are discarded. Protocol
version, session ID and GET resumption ID are forwarded. JSON POSTs are
limited to 6 MiB; JSON and SSE responses stream for up to five minutes
per HTTP request. HTTP errors preserve status but omit AWS response bodies.
The gateway must handle reconnects and session expiry. No MCP capability
is present when `mcpRegion` is omitted.

## Runtime customer roles for workspace Connections

A trusted script can verify and assume a customer role passed at runtime,
without registering each tenant or role in the host manifest. This is a
separate opt-in per script: set `CELLD_AWS_BROKERS` to a JSON array on every
node, or in the environment of `celld dev .`. It is absent by default and
existing `CELLD_AWS_ROLES` grants behave unchanged.

```json
[
  {
    "script": "aws-reports",
    "region": "eu-west-1",
    "roleArn": "arn:aws:iam::111111111111:role/AtelierWorkspaceBroker",
    "source": "imds",
    "functions": ["make-report"]
  },
  {
    "script": "aws-reports",
    "region": "us-east-1",
    "roleArn": "arn:aws:iam::111111111111:role/AtelierWorkspaceBroker",
    "source": "oidc",
    "tokenFile": "/var/run/secrets/celld/aws-token"
  }
]
```

Each entry is validated strictly and applies only to the named deployed
script (never a loader). There is no wildcard, and duplicate `(script,
region)` entries are rejected. `region` must be one of the eight supported
managed MCP regions and is the STS, identity and managed-MCP region for roles
assumed through that entry. `roleArn` is a dedicated broker role, not a
customer target; `functions` is optional and defaults to empty.

- **`source: "imds"`** uses EC2 instance profile credentials. celld requests
  an IMDSv2 token with `PUT /latest/api/token`, then sends the role and
  credential GETs with `x-aws-ec2-metadata-token` to the fixed
  `http://169.254.169.254` endpoint only. There is no IMDSv1 fallback, no
  proxy and no redirects. Those source credentials are used only for STS
  `AssumeRole` on the configured broker role; they are never used as the
  target session.
- **`source: "oidc"`** reads the rotating projected token at the absolute
  `tokenFile` path and calls `AssumeRoleWithWebIdentity` for the broker role.

Only this script can call:

```js
const role = await env.AWS.assumeRole({
  roleArn: "arn:aws:iam::222222222222:role/CustomerWorkspace",
  externalId: "atelier-" + "0123456789abcdef".repeat(3) + "0123" + "222222222222",
  region: "eu-west-1",
});
const { Account } = await role.getCallerIdentity();
await role.invoke("make-report", { account: Account });
await role.mcp.fetch(request);
```

`assumeRole` exists only when a host broker is configured for the calling
script. Options are exactly `{ roleArn, externalId, region }`; extra keys are
rejected. The target contains only a commercial partition IAM role ARN
(`arn:aws:iam::<12 digits>:role/...`, not the broker role itself). `externalId`
is `atelier-` followed by a 52-character lowercase hex workspace prefix and
the 12-decimal-digit account ID from CloudFormation
(`^atelier-[0-9a-f]{52}[0-9]{12}$`). Its 12-digit account suffix must equal the
target role ARN's AWS account ID; a mismatch is rejected natively before any
network request. `region` must match a broker entry for this script. No target
registration is needed in host configuration. The returned frozen role
exposes `functions`, `getCallerIdentity()`, `mcp.fetch(request)` with the same
pinned regional endpoint and transport rules as `getRole`, and
`invoke(name, payload)` only when the broker configures at least one function
(calls are still checked against that allowlist). Credentials, tokens and
signing stay on the host; JS never receives raw credentials.

When `assumeRole` is available, `env.AWS.brokers` is a frozen readonly array of
frozen `{ region, roleArn }` entries advertising only the brokers configured
for that exact script, so a Workspace can fail closed when no configured broker
matches a region and show only enabled regions. The metadata contains no
tokens, files, credentials or allowlists, and it does not change native
authorization. `brokers` and `assumeRole` are absent for scripts with only
static grants, and `env.AWS` is absent when neither grants nor brokers are
configured.

Before `assumeRole` resolves, the host first obtains a broker role session
(through IMDSv2 or OIDC as configured) and uses **broker credentials** for all
target calls. It fails closed unless all three checks hold:

1. `AssumeRole` on the target without an `ExternalId` is denied with STS
   `AccessDenied`.
2. `AssumeRole` with a different present, valid Atelier `ExternalId` is denied
   with `AccessDenied`. The probe changes only the 52-hex workspace prefix and
   preserves the 12-digit account suffix, so a wildcard workspace condition is
   detected while the wrong ID stays well-formed.
3. `AssumeRole` with the exact requested `ExternalId` succeeds.

Probe success, any other error code, or transport/parse failure returns an
error and caches nothing. On the target account, trust the broker role ARN
with a `StringEquals` condition on `sts:ExternalId` for the provider-generated
workspace ID, and let the broker role call `sts:AssumeRole` only on intended
customer role ARNs. Grant the target role only the Lambda and managed AWS MCP
permissions the workspace should have; the Lambda allowlist governs only
`role.invoke`, while managed MCP actions follow the target role's IAM policy.

At the native boundary every call re-checks the calling script, broker region,
target ARN, ExternalId format and function allowlist. Target sessions are
cached per broker keyed by script, role ARN, ExternalId and region in a
bounded LRU/TTL cache; a cached session is not reused for another tenant,
script or region, and an expired session is verified again before refresh.
There is no arbitrary endpoint, header or signing API. This feature does not
provision IAM resources or create public routes.

## Offline checks

From the repository root:

```sh
cargo test --locked -p celld --lib aws::
cargo build --locked -p celld
node tests/aws/run.mjs
```

Rust tests use STS and IMDSv2 fixtures, including missing and wrong-present
ExternalId denials (the wrong probe changes only the 52-hex workspace prefix
and preserves the 12-digit account suffix), target-account suffix binding with
no egress, tenant scoping and bounded-cache eviction. The integration test runs
the real local runtime with missing token files to exercise denial,
off-by-default and grant-only behavior, script-isolated frozen broker metadata
and the Workflow binding without contacting AWS.
