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
unqualified names in the configured region and account; omitting it allows
only `GetCallerIdentity`. This binding supports commercial AWS regions,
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

## Offline checks

From the repository root:

```sh
cargo test --locked -p celld --lib aws::tests
cargo build --locked -p celld
node tests/aws/run.mjs
```

Rust tests use STS fixtures. The integration test runs the real local
runtime with a missing token to exercise denial without contacting AWS.
