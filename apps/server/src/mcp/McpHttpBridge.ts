import * as NodeProcess from "node:process";
import type * as NodeStream from "node:stream";

import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import type { FetchLike } from "@modelcontextprotocol/sdk/shared/transport.js";
import {
  isJSONRPCRequest,
  isJSONRPCResultResponse,
  type JSONRPCMessage,
  type RequestId,
} from "@modelcontextprotocol/sdk/types.js";
import * as Predicate from "effect/Predicate";
import type * as EffectAcpSchema from "effect-acp/schema";

export const MCP_HTTP_BRIDGE_SUBCOMMAND = "mcp-http-bridge";
export const MCP_HTTP_BRIDGE_ENDPOINT_ENV = "T3_MCP_HTTP_BRIDGE_ENDPOINT";
export const MCP_HTTP_BRIDGE_AUTHORIZATION_ENV = "T3_MCP_HTTP_BRIDGE_AUTHORIZATION";

export interface McpHttpBridgeServerOptions {
  readonly endpoint: string;
  readonly authorizationHeader: string;
  readonly name?: string;
  readonly executablePath?: string;
  readonly cliEntryPath?: string;
  readonly hostEnvironment?: NodeJS.ProcessEnv;
}

export function makeMcpHttpBridgeServer(
  options: McpHttpBridgeServerOptions,
): EffectAcpSchema.McpServerStdio {
  const endpoint = normalizeEndpoint(options.endpoint);
  const authorizationHeader = requireNonEmpty(
    options.authorizationHeader,
    "MCP bridge authorization header",
  );
  const executablePath = requireNonEmpty(
    options.executablePath ?? NodeProcess.execPath,
    "MCP bridge executable path",
  );
  const cliEntryPath = requireNonEmpty(
    options.cliEntryPath ?? NodeProcess.argv[1],
    "MCP bridge CLI entry path",
  );
  const electronRunAsNode =
    (options.hostEnvironment ?? NodeProcess.env).ELECTRON_RUN_AS_NODE === "1";

  return {
    name: options.name ?? "t3-code",
    command: executablePath,
    args: [cliEntryPath, MCP_HTTP_BRIDGE_SUBCOMMAND],
    env: [
      { name: MCP_HTTP_BRIDGE_ENDPOINT_ENV, value: endpoint },
      { name: MCP_HTTP_BRIDGE_AUTHORIZATION_ENV, value: authorizationHeader },
      ...(electronRunAsNode ? [{ name: "ELECTRON_RUN_AS_NODE", value: "1" }] : []),
    ],
  };
}

export interface McpHttpBridgeEnvironment {
  readonly [name: string]: string | undefined;
  readonly [MCP_HTTP_BRIDGE_ENDPOINT_ENV]?: string;
  readonly [MCP_HTTP_BRIDGE_AUTHORIZATION_ENV]?: string;
}

export function readMcpHttpBridgeEnvironment(
  environment: McpHttpBridgeEnvironment,
): McpHttpBridgeConnectionOptions {
  return {
    endpoint: normalizeEndpoint(environment[MCP_HTTP_BRIDGE_ENDPOINT_ENV]),
    authorizationHeader: requireNonEmpty(
      environment[MCP_HTTP_BRIDGE_AUTHORIZATION_ENV],
      "MCP bridge authorization header",
    ),
  };
}

export interface McpHttpBridgeConnectionOptions {
  readonly endpoint: string;
  readonly authorizationHeader: string;
}

export interface StartMcpHttpBridgeOptions extends McpHttpBridgeConnectionOptions {
  readonly stdin?: NodeStream.Readable;
  readonly stdout?: NodeStream.Writable;
  readonly fetch?: FetchLike;
  readonly reportError?: (error: unknown) => void;
}

export interface McpHttpBridge {
  readonly closed: Promise<void>;
  readonly close: () => Promise<void>;
}

export async function closeMcpHttpBridgeTransports(input: {
  readonly hasSession: boolean;
  readonly terminateSession: () => Promise<void>;
  readonly closeHttp: () => Promise<void>;
  readonly closeStdio: () => Promise<void>;
  readonly reportError: (error: unknown) => void;
}): Promise<void> {
  if (input.hasSession) {
    // Session deletion is best-effort. Waiting for its HTTP response before
    // closing the transport can orphan this stdio bridge when the endpoint is
    // unavailable; closing the HTTP transport aborts a stalled DELETE.
    try {
      void input.terminateSession().catch(input.reportError);
    } catch (error) {
      input.reportError(error);
    }
  }
  await Promise.allSettled([input.closeHttp(), input.closeStdio()]);
}

function requireNonEmpty(value: string | undefined, label: string): string {
  const normalized = value?.trim();
  if (!normalized) {
    throw new Error(`${label} is required.`);
  }
  return normalized;
}

function normalizeEndpoint(value: string | undefined): string {
  const endpoint = requireNonEmpty(value, "MCP bridge endpoint");
  const url = new URL(endpoint);
  if (url.protocol !== "http:" && url.protocol !== "https:") {
    throw new Error("MCP bridge endpoint must use HTTP or HTTPS.");
  }
  return url.toString();
}

function protocolVersionFromInitializeResponse(
  message: JSONRPCMessage,
  initializeRequestId: RequestId | undefined,
): string | undefined {
  if (
    initializeRequestId === undefined ||
    !isJSONRPCResultResponse(message) ||
    message.id !== initializeRequestId ||
    !Predicate.isObject(message.result) ||
    !Predicate.isString(message.result.protocolVersion)
  ) {
    return undefined;
  }
  return message.result.protocolVersion;
}

export async function startMcpHttpBridge(
  options: StartMcpHttpBridgeOptions,
): Promise<McpHttpBridge> {
  const endpoint = new URL(normalizeEndpoint(options.endpoint));
  const authorizationHeader = requireNonEmpty(
    options.authorizationHeader,
    "MCP bridge authorization header",
  );
  const stdin = options.stdin ?? NodeProcess.stdin;
  const stdout = options.stdout ?? NodeProcess.stdout;
  const reportError =
    options.reportError ??
    ((error: unknown) => {
      const detail = error instanceof Error ? error.message : String(error);
      NodeProcess.stderr.write(`T3 MCP HTTP bridge transport error: ${detail}\n`);
    });

  const httpTransport = new StreamableHTTPClientTransport(endpoint, {
    requestInit: {
      headers: {
        Authorization: authorizationHeader,
      },
    },
    ...(options.fetch ? { fetch: options.fetch } : {}),
  });
  const stdioTransport = new StdioServerTransport(stdin, stdout);

  let initializeRequestId: RequestId | undefined;
  let upstream = Promise.resolve();
  let downstream = Promise.resolve();
  let resolveClosed!: () => void;
  const closed = new Promise<void>((resolve) => {
    resolveClosed = resolve;
  });
  let closing: Promise<void> | undefined;

  const safelyReport = (error: unknown) => {
    try {
      reportError(error);
    } catch {
      // Reporting must never break the protocol relay.
    }
  };

  const sendDownstream = (message: JSONRPCMessage) => {
    downstream = downstream
      .then(() => stdioTransport.send(message))
      .catch((error: unknown) => {
        safelyReport(error);
      });
    return downstream;
  };

  /* oxlint-disable unicorn/prefer-add-event-listener -- MCP transports expose callback properties, not EventTargets. */
  stdioTransport.onmessage = (message) => {
    if (isJSONRPCRequest(message) && message.method === "initialize") {
      initializeRequestId = message.id;
    }
    upstream = upstream
      .then(() => httpTransport.send(message))
      .catch(async () => {
        if (isJSONRPCRequest(message)) {
          await sendDownstream({
            jsonrpc: "2.0",
            id: message.id,
            error: {
              code: -32603,
              message: "T3 MCP HTTP bridge request failed.",
            },
          });
        }
      });
  };
  stdioTransport.onerror = safelyReport;

  httpTransport.onmessage = (message) => {
    const protocolVersion = protocolVersionFromInitializeResponse(message, initializeRequestId);
    if (protocolVersion) {
      httpTransport.setProtocolVersion(protocolVersion);
    }
    void sendDownstream(message);
  };
  httpTransport.onerror = safelyReport;
  /* oxlint-enable unicorn/prefer-add-event-listener */

  const onInputClosed = () => {
    void close();
  };

  const close = (): Promise<void> => {
    if (closing) {
      return closing;
    }
    closing = (async () => {
      stdin.off("end", onInputClosed);
      stdin.off("close", onInputClosed);
      await closeMcpHttpBridgeTransports({
        hasSession: Boolean(httpTransport.sessionId),
        terminateSession: () => httpTransport.terminateSession(),
        closeHttp: () => httpTransport.close(),
        closeStdio: () => stdioTransport.close(),
        reportError: safelyReport,
      });
      resolveClosed();
    })();
    return closing;
  };

  stdin.once("end", onInputClosed);
  stdin.once("close", onInputClosed);

  try {
    await httpTransport.start();
    await stdioTransport.start();
  } catch (error) {
    await close();
    throw error;
  }

  return { closed, close };
}

export function startMcpHttpBridgeFromEnvironment(
  environment: McpHttpBridgeEnvironment = NodeProcess.env,
): Promise<McpHttpBridge> {
  return startMcpHttpBridge(readMcpHttpBridgeEnvironment(environment));
}
