/**
 * Optional integration check against an authenticated real `devin acp` install.
 * Enable with:
 *   T3_DEVIN_ACP_PROBE=1 T3_DEVIN_MODEL=swe-1-7-medium vp test run DevinAcpCliProbe
 */
import * as NodeServices from "@effect/platform-node/NodeServices";
import { it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";
import { ChildProcessSpawner } from "effect/unstable/process";
import { describe, expect } from "vite-plus/test";

import { makeDevinAcpRuntime } from "./DevinAcpSupport.ts";

const PROBE_RESPONSE = "T3_DEVIN_ACP_PROBE_OK";

const makeProbeRuntime = Effect.gen(function* () {
  const childProcessSpawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  return yield* makeDevinAcpRuntime({
    devinSettings: { binaryPath: process.env.T3_DEVIN_BINARY?.trim() || "devin" },
    environment: process.env,
    childProcessSpawner,
    cwd: process.cwd(),
  });
});

describe.runIf(process.env.T3_DEVIN_ACP_PROBE === "1")("Devin ACP CLI probe", () => {
  it.effect("runs a real free-model turn through Devin's ACP transport", () =>
    Effect.gen(function* () {
      const runtime = yield* makeProbeRuntime;
      yield* runtime.handleRequestPermission(() =>
        Effect.succeed({ outcome: { outcome: "cancelled" as const } }),
      );
      const started = yield* runtime.start();

      expect(started.initializeResult.agentCapabilities?.loadSession).toBe(true);
      expect(started.sessionSetupResult.modes?.availableModes.map((mode) => mode.id)).toContain(
        "ask",
      );

      yield* runtime.setModel(process.env.T3_DEVIN_MODEL?.trim() || "swe-1-7-medium");
      yield* runtime.setMode("ask");

      const outputFiber = yield* runtime.getEvents().pipe(
        Stream.filter(
          (event) => event._tag === "ContentDelta" && event.streamKind === "assistant_text",
        ),
        Stream.map((event) => (event._tag === "ContentDelta" ? event.text : "")),
        Stream.scan("", (output, chunk) => output + chunk),
        Stream.filter((output) => output.includes(PROBE_RESPONSE)),
        Stream.take(1),
        Stream.runHead,
        Effect.forkChild,
      );

      const response = yield* runtime.prompt({
        prompt: [
          {
            type: "text",
            text: `Reply with exactly ${PROBE_RESPONSE} and do not use tools.`,
          },
        ],
      });
      const output = yield* Fiber.join(outputFiber).pipe(Effect.timeoutOption("60 seconds"));

      expect(response.stopReason).not.toBe("cancelled");
      expect(Option.isSome(output)).toBe(true);
      if (Option.isSome(output)) {
        expect(Option.getOrUndefined(output.value)).toContain(PROBE_RESPONSE);
      }
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );
});
