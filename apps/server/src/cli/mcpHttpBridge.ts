import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import { Command } from "effect/unstable/cli";

import {
  MCP_HTTP_BRIDGE_SUBCOMMAND,
  startMcpHttpBridgeFromEnvironment,
} from "../mcp/McpHttpBridge.ts";

export class McpHttpBridgeCommandError extends Schema.TaggedErrorClass<McpHttpBridgeCommandError>()(
  "McpHttpBridgeCommandError",
  {
    cause: Schema.Defect(),
  },
) {
  override get message(): string {
    return "Unable to start the T3 MCP HTTP bridge.";
  }
}

const runMcpHttpBridge = Effect.acquireUseRelease(
  Effect.tryPromise({
    try: () => startMcpHttpBridgeFromEnvironment(),
    catch: (cause) => new McpHttpBridgeCommandError({ cause }),
  }),
  (bridge) => Effect.promise(() => bridge.closed),
  (bridge) => Effect.promise(() => bridge.close()),
);

export const mcpHttpBridgeCommand = Command.make(MCP_HTTP_BRIDGE_SUBCOMMAND).pipe(
  Command.withDescription("Relay an MCP stdio connection to T3 Code's HTTP MCP endpoint."),
  Command.withHidden,
  Command.withHandler(() => runMcpHttpBridge),
);
