// Offline integration: real celld dev, V8, service RPC and Workflow storage.
// The projected token deliberately does not exist. No calls can reach AWS.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { resolve } from "node:path";
import { setTimeout as delay } from "node:timers/promises";

const binary = resolve(process.argv[2] ?? "target/debug/celld");
const directory = await mkdtemp(resolve(tmpdir(), "celld-aws-"));
const example = new URL("../../examples/aws/", import.meta.url);
const config = JSON.parse(await readFile(new URL("wrangler.jsonc", example), "utf8"));
config.workflows.push({ binding: "CHECK", name: "check", class_name: "Check" });
await writeFile(resolve(directory, "wrangler.jsonc"), JSON.stringify(config));
const source = await readFile(new URL("index.js", example), "utf8");
await writeFile(resolve(directory, "index.js"), source.replace("export default {", "const publicHandler = {") + `
async function failure(f) {
  try { await f(); return "unexpected success"; } catch (e) { return e.message; }
}
export class Check extends WorkflowEntrypoint {
  async run(event, step) {
    return step.do("role isolation", async () => {
      const role = customer(this.env);
      return [
        await failure(() => this.env.AWS.getRole("another-worker")),
        await failure(() => role.invoke("not-granted")),
        await failure(() => role.getCallerIdentity()),
        await failure(() => this.env.AWS.assumeRole({
          roleArn: "arn:aws:iam::222222222222:role/Customer",
          externalId: "atelier-" + "b".repeat(52) + "222222222222", region: "eu-west-1",
        })),
        JSON.stringify(role),
      ];
    });
  }
}
export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    if (url.pathname === "/mcp") return ctx.exports.CustomerTools.fetch(request);
    if (url.pathname === "/managed") {
      try { return await ctx.exports.ManagedAws.fetch(request); }
      catch (error) { return Response.json({ error: error.message }, { status: 502 }); }
    }
    if (url.pathname === "/capabilities") {
      return Response.json({ direct: !!customer(env).mcp,
        agent: typeof env.AWS.getRole("my-customer-agent").mcp.fetch,
        assumeRole: typeof env.AWS.assumeRole });
    }
    if (url.pathname === "/aws") {
      const aws = env.AWS;
      let mutation = "none";
      if (aws?.brokers) {
        try { aws.brokers.push({ region: "x", roleArn: "y" }); mutation = "allowed"; }
        catch { mutation = "threw"; }
      }
      return Response.json({
        present: typeof aws,
        api: aws ? Object.keys(aws) : [],
        hasBrokers: aws ? "brokers" in aws : false,
        assumeRole: aws ? typeof aws.assumeRole : "undefined",
        brokers: aws?.brokers ?? null,
        frozen: aws ? Object.isFrozen(aws) : false,
        brokersFrozen: aws?.brokers ? Object.isFrozen(aws.brokers) : false,
        entriesFrozen: aws?.brokers?.length ? aws.brokers.every(Object.isFrozen) : false,
        brokerKeys: aws?.brokers?.length ? Object.keys(aws.brokers[0]) : [],
        mutation,
      });
    }
    if (url.pathname === "/assume") {
      try {
        const role = await env.AWS.assumeRole(await request.json());
        return Response.json({ role: Object.keys(role) });
      } catch (error) {
        return Response.json({ error: error.message });
      }
    }
    if (url.pathname === "/start") return Response.json({ id: (await env.CHECK.create()).id });
    if (url.pathname === "/status") return Response.json(await (await env.CHECK.get(url.searchParams.get("id"))).status());
    return publicHandler.fetch(request);
  },
};
`);
const listener = createServer().listen(0, "127.0.0.1");
await once(listener, "listening");
const { port } = listener.address();
await new Promise((done) => listener.close(done));
const base = `http://127.0.0.1:${port}`;
const grant = {
  script: config.name, name: "my-customer", region: "eu-west-1",
  tokenFile: resolve(directory, "missing"), roleArn: "arn:aws:iam::111111111111:role/Report",
  functions: ["make-report"],
};
const broker = {
  script: config.name, region: "eu-west-1",
  roleArn: "arn:aws:iam::111111111111:role/AtelierBroker",
  source: "oidc", tokenFile: resolve(directory, "missing"), functions: ["make-report"],
};
const cleanEnv = { ...process.env, CELLD_MONITOR: "0", CELLD_OTEL: "0" };
delete cleanEnv.CELLD_AWS_ROLES;
delete cleanEnv.CELLD_AWS_BROKERS;
let child = null;
let exited = null;
function launch(awsEnv) {
  child = spawn(binary, ["dev", directory, "--port", String(port), "--no-watch"], {
    env: { ...cleanEnv, ...awsEnv },
    stdio: "inherit",
  });
  exited = once(child, "exit");
  return exited;
}
async function stop() {
  if (child && child.exitCode === null) child.kill("SIGTERM");
  if (exited) await exited;
  child = null;
  exited = null;
}
async function until(read) {
  const deadline = Date.now() + 15000;
  while (Date.now() < deadline && child && child.exitCode === null) {
    const value = await read();
    if (value) return value;
    await delay(50);
  }
  throw new Error("celld did not complete the check");
}
async function mcp(method, params) {
  const res = await fetch(`${base}/mcp`, {
    method: "POST", headers: { "content-type": "application/json" },
    body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }),
  });
  const text = await res.text();
  assert.equal(res.status, 200, text);
  return JSON.parse(text);
}
try {
  launch({
    CELLD_AWS_ROLES: JSON.stringify([
      grant, { ...grant, script: "other", name: "another-worker" },
      { ...grant, name: "my-customer-agent", functions: [], mcpRegion: "us-east-1" },
    ]),
    CELLD_AWS_BROKERS: JSON.stringify([
      broker,
      { script: "other", region: "us-east-1",
        roleArn: "arn:aws:iam::111111111111:role/OtherBroker", source: "imds" },
    ]),
  });
  const response = await until(() => fetch(base).catch(() => null));
  assert.equal(response.status, 404);
  assert.equal((await mcp("initialize", { protocolVersion: "2025-06-18" })).result.protocolVersion, "2025-06-18");
  assert.deepEqual((await mcp("tools/list")).result.tools.map(t => t.name), ["aws_identity", "lambda_make-report"]);
  assert.equal((await mcp("tools/call", { name: "lambda_other" })).error.code, -32602);
  assert.equal((await mcp("tools/call", { name: "lambda_make-report" })).result.isError, true);
  assert.deepEqual(await (await fetch(`${base}/capabilities`)).json(), {
    direct: false, agent: "function", assumeRole: "function",
  });
  assert.deepEqual(await (await fetch(`${base}/aws`)).json(), {
    present: "object",
    api: ["getRole", "brokers", "assumeRole"],
    hasBrokers: true,
    assumeRole: "function",
    brokers: [{ region: "eu-west-1", roleArn: "arn:aws:iam::111111111111:role/AtelierBroker" }],
    frozen: true,
    brokersFrozen: true,
    entriesFrozen: true,
    brokerKeys: ["region", "roleArn"],
    mutation: "threw",
  });
  const assume = (options) => fetch(`${base}/assume`, {
    method: "POST", headers: { "content-type": "application/json" },
    body: JSON.stringify(options),
  }).then((res) => res.json());
  const roleArn = "arn:aws:iam::222222222222:role/Customer";
  const externalId = "atelier-" + "a".repeat(52) + "222222222222";
  assert.match((await assume({ roleArn, externalId, region: "eu-west-1", extra: true })).error,
    /expects only roleArn, externalId and region/);
  assert.equal((await assume({ roleArn, externalId: "atelier-short", region: "eu-west-1" })).error,
    "invalid AWS external ID");
  assert.equal((await assume({ roleArn, externalId: "atelier-" + "a".repeat(64), region: "eu-west-1" })).error,
    "invalid AWS external ID");
  assert.equal((await assume({ roleArn, externalId: "atelier-" + "a".repeat(52) + "22222222222a", region: "eu-west-1" })).error,
    "invalid AWS external ID");
  assert.equal((await assume({ roleArn: "arn:aws-cn:iam::222222222222:role/Customer", externalId, region: "eu-west-1" })).error,
    "invalid AWS role ARN");
  assert.equal((await assume({ roleArn, externalId, region: "ap-south-1" })).error,
    "AWS broker not granted");
  // No token file and no host registration of the target role. The broker
  // path fails closed before any STS request.
  assert.equal((await assume({ roleArn, externalId, region: "eu-west-1" })).error,
    "cannot read AWS web identity token");
  const managed = (init) => fetch(`${base}/managed`, init);
  assert.equal((await managed({ method: "PUT" })).status, 405);
  assert.equal((await managed({ headers: { Origin: "https://example.com" } })).status, 403);
  assert.equal((await managed({ method: "POST", body: "{}" })).status, 415);
  const discovery = await managed({
    method: "POST", headers: { "content-type": "application/json", "mcp-protocol-version": "2025-06-18" },
    body: JSON.stringify({ jsonrpc: "2.0", id: 2, method: "tools/list" }),
  });
  assert.equal(discovery.status, 502);
  assert.match((await discovery.json()).error, /cannot read AWS web identity token/);
  const { id } = await (await fetch(`${base}/start`)).json();
  const status = await until(async () => {
    const state = await (await fetch(`${base}/status?id=${id}`)).json();
    return ["complete", "errored"].includes(state.status) && state;
  });
  assert.deepEqual(status.output, [
    "AWS role not granted", "AWS action not granted", "cannot read AWS web identity token",
    "cannot read AWS web identity token", '{"functions":["make-report"]}',
  ]);
  await stop();
  // No AWS host configuration: the binding is absent by default.
  launch({});
  const unconfigured = await until(async () => {
    const res = await fetch(`${base}/aws`).catch(() => null);
    return res && res.ok ? res.json() : null;
  });
  assert.deepEqual(unconfigured, {
    present: "undefined", api: [], hasBrokers: false, assumeRole: "undefined",
    brokers: null, frozen: false, brokersFrozen: false, entriesFrozen: false,
    brokerKeys: [], mutation: "none",
  });
  await stop();
  // Static grants only: getRole exists, but no broker metadata or assumeRole.
  launch({ CELLD_AWS_ROLES: JSON.stringify([grant]) });
  const grantsOnly = await until(async () => {
    const res = await fetch(`${base}/aws`).catch(() => null);
    return res && res.ok ? res.json() : null;
  });
  assert.deepEqual(grantsOnly, {
    present: "object", api: ["getRole"], hasBrokers: false, assumeRole: "undefined",
    brokers: null, frozen: true, brokersFrozen: false, entriesFrozen: false,
    brokerKeys: [], mutation: "none",
  });
  console.log("AWS role isolation, Workflow, MCP, broker metadata and dynamic broker checks passed");
} finally {
  await stop();
  await rm(directory, { recursive: true, force: true });
}
