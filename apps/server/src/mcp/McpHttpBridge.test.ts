// @effect-diagnostics nodeBuiltinImport:off - the bridge is a Node stdio transport.
import * as NodeStream from "node:stream";

import { assert, it } from "@effect/vitest";
import * as Predicate from "effect/Predicate";

import {
  closeMcpHttpBridgeTransports,
  MCP_HTTP_BRIDGE_AUTHORIZATION_ENV,
  MCP_HTTP_BRIDGE_ENDPOINT_ENV,
  MCP_HTTP_BRIDGE_SUBCOMMAND,
  makeMcpHttpBridgeServer,
  readMcpHttpBridgeEnvironment,
  startMcpHttpBridge,
} from "./McpHttpBridge.ts";

it("does not wait for stalled upstream session deletion before closing transports", async () => {
  let finishTermination!: () => void;
  const termination = new Promise<void>((resolve) => {
    finishTermination = resolve;
  });
  const calls: string[] = [];

  const closing = closeMcpHttpBridgeTransports({
    hasSession: true,
    terminateSession: () => {
      calls.push("terminate");
      return termination;
    },
    closeHttp: async () => {
      calls.push("http.close");
    },
    closeStdio: async () => {
      calls.push("stdio.close");
    },
    reportError: () => undefined,
  });

  assert.deepEqual(calls, ["terminate", "http.close", "stdio.close"]);
  await closing;
  finishTermination();
});

interface CapturedFetch {
  readonly method: string;
  readonly headers: Headers;
  readonly body: unknown;
}

const parseBody = (body: unknown): unknown =>
  Predicate.isString(body) ? (JSON.parse(body) as unknown) : undefined;

const makeOutputCapture = (stdout: NodeStream.PassThrough) => {
  const messages: Array<Record<string, unknown>> = [];
  const waiters: Array<{ readonly count: number; readonly resolve: () => void }> = [];
  let buffer = "";

  stdout.on("data", (chunk: Buffer) => {
    buffer += chunk.toString("utf8");
    let newline = buffer.indexOf("\n");
    while (newline !== -1) {
      const line = buffer.slice(0, newline);
      buffer = buffer.slice(newline + 1);
      if (line) {
        messages.push(JSON.parse(line) as Record<string, unknown>);
      }
      newline = buffer.indexOf("\n");
    }
    for (const waiter of waiters.splice(0, waiters.length)) {
      if (messages.length >= waiter.count) {
        waiter.resolve();
      } else {
        waiters.push(waiter);
      }
    }
  });

  return {
    messages,
    waitForCount: (count: number) =>
      messages.length >= count
        ? Promise.resolve()
        : new Promise<void>((resolve) => {
            waiters.push({ count, resolve });
          }),
  };
};

const writeMessage = (stdin: NodeStream.PassThrough, message: unknown) => {
  stdin.write(`${JSON.stringify(message)}\n`);
};

it("constructs a stdio ACP server command without putting credentials in arguments", () => {
  const server = makeMcpHttpBridgeServer({
    endpoint: "http://127.0.0.1:43123/mcp",
    authorizationHeader: "Bearer secret-token",
    executablePath: "/runtime/node",
    cliEntryPath: "/opt/t3/dist/bin.mjs",
    hostEnvironment: { ELECTRON_RUN_AS_NODE: "1" },
  });

  assert.equal(server.command, "/runtime/node");
  assert.deepEqual(server.args, ["/opt/t3/dist/bin.mjs", MCP_HTTP_BRIDGE_SUBCOMMAND]);
  assert.deepEqual(server.env, [
    { name: MCP_HTTP_BRIDGE_ENDPOINT_ENV, value: "http://127.0.0.1:43123/mcp" },
    { name: MCP_HTTP_BRIDGE_AUTHORIZATION_ENV, value: "Bearer secret-token" },
    { name: "ELECTRON_RUN_AS_NODE", value: "1" },
  ]);
  assert.notInclude(server.args.join(" "), "secret-token");
  assert.notInclude(server.args.join(" "), "43123");
});

it("validates bridge configuration from environment variables", () => {
  assert.deepEqual(
    readMcpHttpBridgeEnvironment({
      [MCP_HTTP_BRIDGE_ENDPOINT_ENV]: "https://example.test/mcp",
      [MCP_HTTP_BRIDGE_AUTHORIZATION_ENV]: "Bearer token",
    }),
    {
      endpoint: "https://example.test/mcp",
      authorizationHeader: "Bearer token",
    },
  );
  assert.throws(
    () =>
      readMcpHttpBridgeEnvironment({
        [MCP_HTTP_BRIDGE_ENDPOINT_ENV]: "file:///tmp/mcp",
        [MCP_HTTP_BRIDGE_AUTHORIZATION_ENV]: "Bearer token",
      }),
    /HTTP or HTTPS/,
  );
});

it("relays JSON-RPC in both directions with session, protocol, and auth headers", async () => {
  const stdin = new NodeStream.PassThrough();
  const stdout = new NodeStream.PassThrough();
  const output = makeOutputCapture(stdout);
  const calls: Array<CapturedFetch> = [];
  const encoder = new TextEncoder();

  const fetchMock = async (_input: string | URL | Request, init?: RequestInit) => {
    const method = init?.method ?? "GET";
    const headers = new Headers(init?.headers);
    const body = parseBody(init?.body);
    calls.push({ method, headers, body });

    if (method === "GET") {
      const stream = new ReadableStream<Uint8Array>({
        start(controller) {
          controller.enqueue(
            encoder.encode(
              `event: message\ndata: ${JSON.stringify({
                jsonrpc: "2.0",
                id: "server-request",
                method: "sampling/createMessage",
                params: { messages: [] },
              })}\n\n`,
            ),
          );
          init?.signal?.addEventListener("abort", () => controller.close(), { once: true });
        },
      });
      return new Response(stream, {
        status: 200,
        headers: { "content-type": "text/event-stream" },
      });
    }

    if (method === "DELETE") {
      return new Response(null, { status: 204 });
    }

    if (Predicate.isObject(body) && body.method === "initialize" && body.id === "initialize") {
      return Response.json(
        {
          jsonrpc: "2.0",
          id: "initialize",
          result: {
            protocolVersion: "2025-06-18",
            capabilities: {},
            serverInfo: { name: "t3-test", version: "1.0.0" },
          },
        },
        {
          headers: {
            "mcp-session-id": "session-1",
          },
        },
      );
    }

    if (Predicate.isObject(body) && body.method === "tools/list") {
      return Response.json({
        jsonrpc: "2.0",
        id: "tools",
        result: { tools: [{ name: "preview_status" }] },
      });
    }

    return new Response(null, { status: 202 });
  };

  const bridge = await startMcpHttpBridge({
    endpoint: "http://127.0.0.1:43123/mcp",
    authorizationHeader: "Bearer bridge-token",
    stdin,
    stdout,
    fetch: fetchMock,
  });

  writeMessage(stdin, {
    jsonrpc: "2.0",
    id: "initialize",
    method: "initialize",
    params: {
      protocolVersion: "2025-06-18",
      capabilities: {},
      clientInfo: { name: "devin", version: "1.0.0" },
    },
  });
  await output.waitForCount(1);

  writeMessage(stdin, {
    jsonrpc: "2.0",
    method: "notifications/initialized",
  });
  await output.waitForCount(2);

  writeMessage(stdin, {
    jsonrpc: "2.0",
    id: "server-request",
    result: { role: "assistant", content: { type: "text", text: "ok" } },
  });
  writeMessage(stdin, {
    jsonrpc: "2.0",
    id: "tools",
    method: "tools/list",
    params: {},
  });
  await output.waitForCount(3);
  await bridge.close();

  assert.equal(output.messages[0]?.id, "initialize");
  assert.equal(output.messages[1]?.id, "server-request");
  assert.equal(output.messages[2]?.id, "tools");

  const posts = calls.filter(({ method }) => method === "POST");
  assert.equal(posts.length, 4);
  assert.isFalse(posts[0]?.headers.has("mcp-session-id"));
  for (const call of calls) {
    assert.equal(call.headers.get("authorization"), "Bearer bridge-token");
  }
  for (const call of posts.slice(1)) {
    assert.equal(call.headers.get("mcp-session-id"), "session-1");
    assert.equal(call.headers.get("mcp-protocol-version"), "2025-06-18");
  }
  assert.isTrue(calls.some(({ method }) => method === "GET"));
  assert.isTrue(calls.some(({ method }) => method === "DELETE"));

  stdin.destroy();
  stdout.destroy();
});
