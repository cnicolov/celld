import { WorkerEntrypoint, WorkflowEntrypoint } from "cloudflare:workers";

// Resolve the alias in trusted application code, never from tool arguments.
const customer = (env) => env.AWS.getRole("my-customer");

export class Report extends WorkflowEntrypoint {
  async run(event, step) {
    const role = customer(this.env);
    const { Account } = await step.do("identify account", () => role.getCallerIdentity());
    // The Lambda must deduplicate repeated delivery of the same requestId.
    return step.do("generate report", () => role.invoke("make-report", {
      account: Account, requestId: event.instanceId,
    }));
  }
}

// Only this named entrypoint is available to the trusted gateway. The
// gateway authenticates the caller and authorizes this customer's route.
export class CustomerTools extends WorkerEntrypoint {
  async startReport() {
    return (await this.env.REPORTS.create()).id;
  }

  async fetch(request) {
    if (request.method !== "POST") {
      return new Response(null, { status: 405, headers: { Allow: "POST" } });
    }
    if (request.headers.has("origin")) return new Response(null, { status: 403 });
    const message = await request.json().catch(() => null);
    const error = (code, text, id = null) =>
      Response.json({ jsonrpc: "2.0", id, error: { code, message: text } });
    if (message?.jsonrpc !== "2.0" || typeof message.method !== "string") {
      return error(-32600, "Invalid Request");
    }
    const { id, method, params } = message;
    if (id === undefined) return new Response(null, { status: 202 });
    if (typeof id !== "string" && !Number.isInteger(id)) return error(-32600, "Invalid id");
    const reply = (result) => Response.json({ jsonrpc: "2.0", id, result });
    if (method === "initialize") {
      const versions = ["2025-11-25", "2025-06-18", "2025-03-26"];
      return reply({
        protocolVersion: versions.includes(params?.protocolVersion) ? params.protocolVersion : versions[0],
        capabilities: { tools: {} },
        serverInfo: { name: "aws-reports", version: "1.0.0" },
      });
    }
    if (method === "ping") return reply({});
    const role = customer(this.env);
    const tools = [
      {
        name: "aws_identity", description: "Identify the connected AWS account",
        inputSchema: { type: "object", properties: {}, additionalProperties: false },
        annotations: { readOnlyHint: true },
      },
      ...role.functions.map((fn) => ({
        name: `lambda_${fn}`, description: `Invoke AWS Lambda ${fn}`,
        inputSchema: { type: "object" },
      })),
    ];
    if (method === "tools/list") return reply({ tools });
    if (method !== "tools/call") return error(-32601, "Method not found", id);
    const name = params?.name;
    const args = params?.arguments ?? {};
    if (!tools.some((tool) => tool.name === name) || typeof args !== "object" ||
        Array.isArray(args) || (name === "aws_identity" && Object.keys(args).length)) {
      return error(-32602, "Invalid tool or arguments", id);
    }
    try {
      const result = name === "aws_identity"
        ? await role.getCallerIdentity()
        : await role.invoke(name.slice("lambda_".length), args);
      return reply({ content: [{ type: "text", text: JSON.stringify(result) }] });
    } catch {
      return reply({ isError: true, content: [{ type: "text", text: "AWS action failed" }] });
    }
  }
}

// Separate gateway route and grant: this is the AWS-managed catalog.
// The target IAM role determines which operations the agent may perform.
export class ManagedAws extends WorkerEntrypoint {
  async fetch(request) {
    const role = this.env.AWS.getRole("my-customer-agent");
    if (!role.mcp) return new Response(null, { status: 403 });
    return role.mcp.fetch(request);
  }
}

export default {
  fetch() { return new Response("Not found", { status: 404 }); },
};
