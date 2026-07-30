// @effect-diagnostics nodeBuiltinImport:off
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeURL from "node:url";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import {
  ApprovalRequestId,
  DevinSettings,
  EnvironmentId,
  ProviderDriverKind,
  ProviderInstanceId,
  type ProviderRuntimeEvent,
  ThreadId,
  TurnId,
} from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import { ServerConfig } from "../../config.ts";
import * as McpProviderSession from "../../mcp/McpProviderSession.ts";
import { ServerSettingsService } from "../../serverSettings.ts";
import type { DevinAdapterShape } from "../Services/DevinAdapter.ts";
import {
  coerceDevinElicitationAnswers,
  makeDevinAdapter,
  makeDevinElicitationQuestions,
  resolveDevinAcpModeId,
} from "./DevinAdapter.ts";

const decodeDevinSettings = Schema.decodeSync(DevinSettings);

class DevinAdapter extends Context.Service<DevinAdapter, DevinAdapterShape>()(
  "t3/provider/Layers/DevinAdapter.test/DevinAdapter",
) {}

const __dirname = NodePath.dirname(NodeURL.fileURLToPath(import.meta.url));
const mockAgentPath = NodePath.join(__dirname, "../../../scripts/acp-mock-agent.ts");

async function makeMockAgentWrapper(extraEnv?: Record<string, string>, requestLogPath?: string) {
  const dir = await NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "devin-acp-mock-"));
  const wrapperPath = NodePath.join(dir, "fake-devin.sh");
  const envExports = Object.entries({
    T3_ACP_USE_DEVIN_MODES: "1",
    ...(requestLogPath ? { T3_ACP_REQUEST_LOG_PATH: requestLogPath } : {}),
    ...extraEnv,
  })
    .map(([key, value]) => `export ${key}=${JSON.stringify(value)}`)
    .join("\n");
  const script = `#!/bin/sh
${envExports}
exec ${JSON.stringify(process.execPath)} ${JSON.stringify(mockAgentPath)} "$@"
`;
  await NodeFSP.writeFile(wrapperPath, script, "utf8");
  await NodeFSP.chmod(wrapperPath, 0o755);
  return wrapperPath;
}

async function readJsonLines(filePath: string) {
  try {
    const raw = await NodeFSP.readFile(filePath, "utf8");
    return raw
      .split("\n")
      .map((line) => line.trim())
      .filter((line) => line.length > 0)
      .map((line) => JSON.parse(line) as Record<string, unknown>);
  } catch {
    return [];
  }
}

function methodOf(entry: Record<string, unknown>): string | undefined {
  return typeof entry.method === "string" ? entry.method : undefined;
}

function paramsOf(entry: Record<string, unknown>): Record<string, unknown> | undefined {
  return typeof entry.params === "object" && entry.params !== null
    ? (entry.params as Record<string, unknown>)
    : undefined;
}

const makeResolveDevinSettings = Effect.gen(function* () {
  const serverSettings = yield* ServerSettingsService;
  return yield* Effect.succeed(
    serverSettings.getSettings.pipe(
      Effect.map((snapshot) => snapshot.providers.devin),
      Effect.orDie,
    ),
  );
});

const devinAdapterTestLayer = it.layer(
  Layer.effect(
    DevinAdapter,
    Effect.gen(function* () {
      const resolveSettings = yield* makeResolveDevinSettings;
      return yield* makeDevinAdapter(decodeDevinSettings({}), { resolveSettings });
    }),
  ).pipe(
    Layer.provideMerge(ServerSettingsService.layerTest()),
    Layer.provideMerge(
      ServerConfig.layerTest(process.cwd(), {
        prefix: "t3code-devin-adapter-test-",
      }),
    ),
    Layer.provideMerge(NodeServices.layer),
  ),
);

it("maps every runtime mode to Devin's negotiated ACP mode", () => {
  const input = {
    currentModeId: "accept-edits",
    availableModes: [
      { id: "accept-edits", name: "Code" },
      { id: "ask", name: "Ask" },
      { id: "plan", name: "Plan" },
      { id: "bypass", name: "Bypass Permissions" },
      { id: "smart", name: "Smart" },
    ],
  } as const;

  assert.equal(resolveDevinAcpModeId({ ...input, runtimeMode: "approval-required" }), "ask");
  assert.equal(
    resolveDevinAcpModeId({ ...input, runtimeMode: "auto-accept-edits" }),
    "accept-edits",
  );
  assert.equal(resolveDevinAcpModeId({ ...input, runtimeMode: "auto" }), "smart");
  assert.equal(resolveDevinAcpModeId({ ...input, runtimeMode: "full-access" }), "bypass");
  assert.equal(
    resolveDevinAcpModeId({
      ...input,
      runtimeMode: "full-access",
      interactionMode: "plan",
    }),
    "plan",
  );
  assert.isUndefined(
    resolveDevinAcpModeId({
      currentModeId: "accept-edits",
      availableModes: [
        { id: "auto", name: "Auto Approve", description: "Handles routine tasks automatically" },
        { id: "bypass", name: "Bypass Permissions" },
      ],
      runtimeMode: "approval-required",
    }),
  );
  const onlyBypass = {
    currentModeId: "bypass",
    availableModes: [{ id: "bypass", name: "Bypass Permissions" }],
  } as const;
  assert.isUndefined(resolveDevinAcpModeId({ ...onlyBypass, runtimeMode: "approval-required" }));
  assert.isUndefined(resolveDevinAcpModeId({ ...onlyBypass, runtimeMode: "auto" }));
  assert.isUndefined(resolveDevinAcpModeId({ ...onlyBypass, runtimeMode: "auto-accept-edits" }));
  assert.isUndefined(
    resolveDevinAcpModeId({
      ...onlyBypass,
      runtimeMode: "full-access",
      interactionMode: "plan",
    }),
  );
  assert.equal(resolveDevinAcpModeId({ ...onlyBypass, runtimeMode: "full-access" }), "bypass");
});

it("round-trips displayed form labels to ACP schema values", () => {
  const request = {
    mode: "form",
    sessionId: "mock-session-1",
    message: "Choose how Devin should continue.",
    requestedSchema: {
      type: "object",
      properties: {
        scope: {
          type: "string",
          title: "Scope",
          oneOf: [
            { const: "workspace", title: "Workspace" },
            { const: "session", title: "Session" },
          ],
        },
        confirmed: {
          type: "boolean",
          title: "Confirmation",
        },
        confidence: {
          type: "number",
          title: "Confidence",
        },
        checks: {
          type: "array",
          title: "Checks",
          items: {
            anyOf: [
              { const: "tests", title: "Tests" },
              { const: "lint", title: "Lint" },
            ],
          },
        },
      },
    },
  } as const;

  const questions = makeDevinElicitationQuestions(request);
  assert.deepEqual(
    questions.map((question) => ({
      id: question.id,
      labels: question.options.map((option) => option.label),
      multiSelect: question.multiSelect,
    })),
    [
      { id: "scope", labels: ["Workspace", "Session"], multiSelect: false },
      { id: "confirmed", labels: ["Yes", "No"], multiSelect: false },
      { id: "confidence", labels: [], multiSelect: false },
      { id: "checks", labels: ["Tests", "Lint"], multiSelect: true },
    ],
  );
  assert.deepEqual(
    coerceDevinElicitationAnswers(request.requestedSchema, {
      scope: "Workspace",
      confirmed: "Yes",
      confidence: "0.75",
      checks: ["Tests", "Lint"],
    }),
    {
      scope: "workspace",
      confirmed: true,
      confidence: 0.75,
      checks: ["tests", "lint"],
    },
  );
});

devinAdapterTestLayer("DevinAdapterLive", (it) => {
  it.effect("starts Devin ACP without interactive auth and maps reasoning plus usage", () =>
    Effect.gen(function* () {
      const adapter = yield* DevinAdapter;
      const settings = yield* ServerSettingsService;
      const threadId = ThreadId.make("devin-runtime-events");
      const requestLogPath = NodePath.join(
        yield* Effect.promise(() => NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "devin-log-"))),
        "requests.ndjson",
      );
      const wrapperPath = yield* Effect.promise(() =>
        makeMockAgentWrapper({ T3_ACP_EMIT_DEVIN_UPDATES: "1" }, requestLogPath),
      );
      yield* settings.updateSettings({ providers: { devin: { binaryPath: wrapperPath } } });
      yield* Effect.sync(() =>
        McpProviderSession.setMcpProviderSession({
          environmentId: EnvironmentId.make("devin-adapter-environment"),
          threadId,
          providerSessionId: "devin-provider-session",
          providerInstanceId: ProviderInstanceId.make("devin"),
          endpoint: "http://127.0.0.1:7331/mcp",
          authorizationHeader: "Bearer devin-preview-token",
        }),
      );
      yield* Effect.addFinalizer(() =>
        Effect.sync(() => McpProviderSession.clearMcpProviderSession(threadId)),
      );

      const eventsFiber = yield* adapter.streamEvents.pipe(
        Stream.filter((event) => event.threadId === threadId),
        Stream.takeUntil((event) => event.type === "turn.completed"),
        Stream.runCollect,
        Effect.forkChild({ startImmediately: true }),
      );

      const session = yield* adapter.startSession({
        threadId,
        provider: ProviderDriverKind.make("devin"),
        cwd: process.cwd(),
        runtimeMode: "full-access",
        modelSelection: {
          instanceId: ProviderInstanceId.make("devin"),
          model: "swe-1-7-medium",
        },
      });
      assert.equal(session.provider, "devin");
      assert.deepStrictEqual(session.resumeCursor, {
        schemaVersion: 1,
        sessionId: "mock-session-1",
      });

      yield* adapter.sendTurn({
        threadId,
        input: "inspect the workspace",
        attachments: [],
      });

      const events = Array.from(yield* Fiber.join(eventsFiber));
      const reasoning = events.find(
        (event) => event.type === "content.delta" && event.payload.streamKind === "reasoning_text",
      );
      assert.isDefined(reasoning);
      if (reasoning?.type === "content.delta") {
        assert.equal(reasoning.payload.delta, "reasoning from mock Devin");
      }
      const usage = events.find((event) => event.type === "thread.token-usage.updated");
      assert.isDefined(usage);
      if (usage?.type === "thread.token-usage.updated") {
        assert.deepStrictEqual(usage.payload.usage, {
          usedTokens: 120,
          maxTokens: 262000,
          inputTokens: 100,
          outputTokens: 20,
        });
      }

      const requests = yield* Effect.promise(() => readJsonLines(requestLogPath));
      const initialize = requests.find((entry) => methodOf(entry) === "initialize");
      const initializeParams = initialize ? paramsOf(initialize) : undefined;
      assert.deepEqual(initializeParams?.clientInfo, {
        name: "windsurf",
        version: "0.0.0",
      });
      const clientCapabilities = initializeParams?.clientCapabilities;
      assert.deepEqual(
        typeof clientCapabilities === "object" && clientCapabilities !== null
          ? (clientCapabilities as Record<string, unknown>).elicitation
          : undefined,
        { form: {} },
      );
      assert.notInclude(requests.map(methodOf), "authenticate");
      const createSession = requests.find((entry) => methodOf(entry) === "session/new");
      const mcpServers = paramsOf(createSession ?? {})?.mcpServers;
      assert.isArray(mcpServers);
      assert.lengthOf(mcpServers as ReadonlyArray<unknown>, 1);
      const bridge = (mcpServers as ReadonlyArray<Record<string, unknown>>)[0];
      assert.equal(bridge?.name, "t3-code");
      assert.isString(bridge?.command);
      assert.deepEqual((bridge?.args as ReadonlyArray<string> | undefined)?.slice(-1), [
        "mcp-http-bridge",
      ]);
      assert.deepInclude(bridge?.env as ReadonlyArray<unknown>, {
        name: "T3_MCP_HTTP_BRIDGE_ENDPOINT",
        value: "http://127.0.0.1:7331/mcp",
      });
      assert.deepInclude(bridge?.env as ReadonlyArray<unknown>, {
        name: "T3_MCP_HTTP_BRIDGE_AUTHORIZATION",
        value: "Bearer devin-preview-token",
      });

      const configWrites = requests
        .filter((entry) => methodOf(entry) === "session/set_config_option")
        .map(paramsOf);
      assert.includeDeepMembers(configWrites, [
        { sessionId: "mock-session-1", configId: "model", value: "swe-1-7-medium" },
        { sessionId: "mock-session-1", configId: "mode", value: "bypass" },
      ]);
    }),
  );

  it.effect("loads native sessions and suppresses replay from the canonical runtime stream", () =>
    Effect.gen(function* () {
      const adapter = yield* DevinAdapter;
      const settings = yield* ServerSettingsService;
      const threadId = ThreadId.make("devin-resume");
      const requestLogPath = NodePath.join(
        yield* Effect.promise(() => NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "devin-log-"))),
        "requests.ndjson",
      );
      const wrapperPath = yield* Effect.promise(() =>
        makeMockAgentWrapper({ T3_ACP_EMIT_LOAD_REPLAY: "1" }, requestLogPath),
      );
      yield* settings.updateSettings({ providers: { devin: { binaryPath: wrapperPath } } });

      const eventsFiber = yield* Stream.take(adapter.streamEvents, 3).pipe(
        Stream.runCollect,
        Effect.forkChild({ startImmediately: true }),
      );
      const session = yield* adapter.startSession({
        threadId,
        provider: ProviderDriverKind.make("devin"),
        cwd: process.cwd(),
        runtimeMode: "approval-required",
        resumeCursor: { schemaVersion: 1, sessionId: "existing-devin-session" },
      });
      const events = Array.from(yield* Fiber.join(eventsFiber));

      assert.deepStrictEqual(session.resumeCursor, {
        schemaVersion: 1,
        sessionId: "existing-devin-session",
      });
      assert.deepEqual(
        events.map((event) => event.type),
        ["session.started", "session.state.changed", "thread.started"],
      );

      const requests = yield* Effect.promise(() => readJsonLines(requestLogPath));
      assert.notInclude(requests.map(methodOf), "session/new");
      const load = requests.find((entry) => methodOf(entry) === "session/load");
      assert.deepNestedInclude(paramsOf(load ?? {}), {
        sessionId: "existing-devin-session",
        mcpServers: [],
      });
      const modeWrite = requests.find(
        (entry) =>
          methodOf(entry) === "session/set_config_option" && paramsOf(entry)?.configId === "mode",
      );
      assert.equal(paramsOf(modeWrite ?? {})?.value, "ask");
    }),
  );

  it.effect("auto-cancels permission and form callbacks raised during session startup", () =>
    Effect.gen(function* () {
      const adapter = yield* DevinAdapter;
      const settings = yield* ServerSettingsService;
      const threadId = ThreadId.make("devin-startup-callbacks");
      const wrapperPath = yield* Effect.promise(() =>
        makeMockAgentWrapper({
          T3_ACP_EMIT_STARTUP_PERMISSION: "1",
          T3_ACP_EMIT_STARTUP_ELICITATION: "1",
        }),
      );
      yield* settings.updateSettings({ providers: { devin: { binaryPath: wrapperPath } } });

      const eventsFiber = yield* adapter.streamEvents.pipe(
        Stream.filter((event) => event.threadId === threadId),
        Stream.take(3),
        Stream.runCollect,
        Effect.forkChild({ startImmediately: true }),
      );
      const session = yield* adapter.startSession({
        threadId,
        provider: ProviderDriverKind.make("devin"),
        cwd: process.cwd(),
        runtimeMode: "approval-required",
      });
      const events = Array.from(yield* Fiber.join(eventsFiber));

      assert.equal(session.status, "ready");
      assert.deepEqual(
        events.map((event) => event.type),
        ["session.started", "session.state.changed", "thread.started"],
      );
      assert.isFalse(events.some((event) => event.type === "request.opened"));
      assert.isFalse(events.some((event) => event.type === "user-input.requested"));
    }),
  );

  it.effect("fails closed when a constrained mode would otherwise retain bypass", () =>
    Effect.gen(function* () {
      const adapter = yield* DevinAdapter;
      const settings = yield* ServerSettingsService;
      const threadId = ThreadId.make("devin-mode-fail-closed");
      const wrapperPath = yield* Effect.promise(() =>
        makeMockAgentWrapper({ T3_ACP_DEVIN_ONLY_BYPASS_MODE: "1" }),
      );
      yield* settings.updateSettings({ providers: { devin: { binaryPath: wrapperPath } } });

      const error = yield* adapter
        .startSession({
          threadId,
          provider: ProviderDriverKind.make("devin"),
          cwd: process.cwd(),
          runtimeMode: "approval-required",
        })
        .pipe(Effect.flip);

      assert.equal(error._tag, "ProviderAdapterRequestError");
      assert.match(error.message, /none safely implements 'approval-required'/);
      assert.isFalse(yield* adapter.hasSession(threadId));
    }),
  );

  it.effect("routes standard Devin permission option ids through canonical approvals", () =>
    Effect.gen(function* () {
      const adapter = yield* DevinAdapter;
      const settings = yield* ServerSettingsService;
      const threadId = ThreadId.make("devin-permission");
      const requestLogPath = NodePath.join(
        yield* Effect.promise(() => NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "devin-log-"))),
        "requests.ndjson",
      );
      const wrapperPath = yield* Effect.promise(() =>
        makeMockAgentWrapper(
          {
            T3_ACP_EMIT_TOOL_CALLS: "1",
            T3_ACP_ALLOW_ONCE_OPTION_ID: "allow_once",
            T3_ACP_ALLOW_ALWAYS_OPTION_ID: "switch_bypass",
            T3_ACP_REJECT_ONCE_OPTION_ID: "reject_once",
          },
          requestLogPath,
        ),
      );
      yield* settings.updateSettings({ providers: { devin: { binaryPath: wrapperPath } } });

      yield* adapter.startSession({
        threadId,
        provider: ProviderDriverKind.make("devin"),
        cwd: process.cwd(),
        runtimeMode: "approval-required",
      });
      const approvalFiber = yield* adapter.streamEvents.pipe(
        Stream.filter((event) => event.threadId === threadId && event.type === "request.opened"),
        Stream.take(1),
        Stream.runHead,
        Effect.forkChild({ startImmediately: true }),
      );
      const turnFiber = yield* adapter
        .sendTurn({ threadId, input: "read package metadata", attachments: [] })
        .pipe(Effect.forkChild);
      const approval = yield* Fiber.join(approvalFiber);
      assert.isTrue(Option.isSome(approval));
      if (Option.isNone(approval)) {
        return;
      }
      const approvalRequestId = ApprovalRequestId.make(String(approval.value.requestId));
      const responseExits = yield* Effect.all(
        [
          adapter.respondToRequest(threadId, approvalRequestId, "accept").pipe(Effect.exit),
          adapter.respondToRequest(threadId, approvalRequestId, "accept").pipe(Effect.exit),
        ],
        { concurrency: "unbounded" },
      );
      assert.equal(responseExits.filter(Exit.isSuccess).length, 1);
      assert.equal(responseExits.filter(Exit.isFailure).length, 1);
      yield* Fiber.join(turnFiber);

      const responses = yield* Effect.promise(() => readJsonLines(requestLogPath));
      const selected = responses.find((entry) => {
        const result = entry.result;
        if (typeof result !== "object" || result === null) return false;
        const outcome = (result as Record<string, unknown>).outcome;
        return (
          typeof outcome === "object" &&
          outcome !== null &&
          (outcome as Record<string, unknown>).optionId === "allow_once"
        );
      });
      assert.isDefined(selected);
    }),
  );

  it.effect(
    "cancels the native prompt when sendTurn is externally interrupted and clears approvals",
    () =>
      Effect.gen(function* () {
        const adapter = yield* DevinAdapter;
        const settings = yield* ServerSettingsService;
        const threadId = ThreadId.make("devin-external-send-interrupt");
        const requestLogPath = NodePath.join(
          yield* Effect.promise(() =>
            NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "devin-log-")),
          ),
          "requests.ndjson",
        );
        const wrapperPath = yield* Effect.promise(() =>
          makeMockAgentWrapper({ T3_ACP_EMIT_TOOL_CALLS: "1" }, requestLogPath),
        );
        yield* settings.updateSettings({ providers: { devin: { binaryPath: wrapperPath } } });
        yield* adapter.startSession({
          threadId,
          provider: ProviderDriverKind.make("devin"),
          cwd: process.cwd(),
          runtimeMode: "approval-required",
        });

        const terminal =
          yield* Deferred.make<Extract<ProviderRuntimeEvent, { type: "turn.completed" }>>();
        const eventsFiber = yield* Stream.runForEach(adapter.streamEvents, (event) =>
          event.threadId === threadId && event.type === "turn.completed"
            ? Deferred.succeed(terminal, event).pipe(Effect.asVoid)
            : Effect.void,
        ).pipe(Effect.forkChild({ startImmediately: true }));
        const approvalFiber = yield* adapter.streamEvents.pipe(
          Stream.filter((event) => event.threadId === threadId && event.type === "request.opened"),
          Stream.take(1),
          Stream.runHead,
          Effect.forkChild({ startImmediately: true }),
        );
        const turnFiber = yield* adapter
          .sendTurn({ threadId, input: "wait for external cancellation", attachments: [] })
          .pipe(Effect.forkChild);
        const approval = yield* Fiber.join(approvalFiber);
        assert.isTrue(Option.isSome(approval));
        if (Option.isNone(approval)) {
          return;
        }
        const requestId = ApprovalRequestId.make(String(approval.value.requestId));

        yield* Fiber.interrupt(turnFiber);
        const completed = yield* Deferred.await(terminal);
        assert.equal(completed.payload.state, "cancelled");

        const staleResponseError = yield* adapter
          .respondToRequest(threadId, requestId, "accept")
          .pipe(Effect.flip);
        assert.equal(staleResponseError._tag, "ProviderAdapterRequestError");

        const requests = yield* Effect.promise(() => readJsonLines(requestLogPath));
        assert.equal(requests.filter((entry) => methodOf(entry) === "session/cancel").length, 1);
        const session = (yield* adapter.listSessions()).find(
          (candidate) => candidate.threadId === threadId,
        );
        assert.equal(session?.status, "ready");
        assert.isUndefined(session?.activeTurnId);
        yield* Fiber.interrupt(eventsFiber);
      }),
  );

  it.effect("settles a caller interruption before native prompt preparation starts", () =>
    Effect.gen(function* () {
      const settings = yield* ServerSettingsService;
      const threadId = ThreadId.make("devin-preparation-interrupt");
      const preparationStarted = yield* Deferred.make<TurnId>();
      const resolveSettings = yield* makeResolveDevinSettings;
      const adapter = yield* makeDevinAdapter(decodeDevinSettings({}), {
        resolveSettings,
        onBeforePromptSubmission: (_threadId, turnId) =>
          Deferred.succeed(preparationStarted, turnId).pipe(Effect.andThen(Effect.never)),
      });
      const wrapperPath = yield* Effect.promise(() => makeMockAgentWrapper());
      yield* settings.updateSettings({ providers: { devin: { binaryPath: wrapperPath } } });

      const completedFiber = yield* adapter.streamEvents.pipe(
        Stream.filter((event) => event.threadId === threadId && event.type === "turn.completed"),
        Stream.take(1),
        Stream.runHead,
        Effect.forkChild({ startImmediately: true }),
      );
      yield* adapter.startSession({
        threadId,
        provider: ProviderDriverKind.make("devin"),
        cwd: process.cwd(),
        runtimeMode: "approval-required",
      });

      const turnFiber = yield* adapter
        .sendTurn({ threadId, input: "interrupt before preparation", attachments: [] })
        .pipe(Effect.forkChild);
      const turnId = yield* Deferred.await(preparationStarted);
      yield* Fiber.interrupt(turnFiber);

      const completed = yield* Fiber.join(completedFiber);
      assert.isTrue(Option.isSome(completed));
      if (Option.isSome(completed) && completed.value.type === "turn.completed") {
        assert.equal(completed.value.turnId, turnId);
        assert.equal(completed.value.payload.state, "cancelled");
      }
      const sessions = yield* adapter.listSessions();
      assert.lengthOf(sessions, 1);
      assert.equal(sessions[0]?.status, "ready");
      assert.isUndefined(sessions[0]?.activeTurnId);
    }),
  );

  it.effect("preserves native success when interruption races final settlement", () =>
    Effect.gen(function* () {
      const settings = yield* ServerSettingsService;
      const threadId = ThreadId.make("devin-result-interrupt-race");
      const nativeResult = yield* Deferred.make<TurnId>();
      const releaseSettlement = yield* Deferred.make<void>();
      yield* Effect.addFinalizer(() =>
        Deferred.succeed(releaseSettlement, undefined).pipe(Effect.ignore),
      );
      const resolveSettings = yield* makeResolveDevinSettings;
      const adapter = yield* makeDevinAdapter(decodeDevinSettings({}), {
        resolveSettings,
        onPromptResult: (_threadId, turnId) =>
          Deferred.succeed(nativeResult, turnId).pipe(
            Effect.andThen(Deferred.await(releaseSettlement)),
          ),
      });
      const wrapperPath = yield* Effect.promise(() => makeMockAgentWrapper());
      yield* settings.updateSettings({ providers: { devin: { binaryPath: wrapperPath } } });

      const completedFiber = yield* adapter.streamEvents.pipe(
        Stream.filter((event) => event.threadId === threadId && event.type === "turn.completed"),
        Stream.take(1),
        Stream.runHead,
        Effect.forkChild({ startImmediately: true }),
      );
      yield* adapter.startSession({
        threadId,
        provider: ProviderDriverKind.make("devin"),
        cwd: process.cwd(),
        runtimeMode: "approval-required",
      });

      const turnFiber = yield* adapter
        .sendTurn({ threadId, input: "finish before interruption", attachments: [] })
        .pipe(Effect.forkChild);
      const turnId = yield* Deferred.await(nativeResult);
      yield* adapter.interruptTurn(threadId, turnId);
      yield* Deferred.succeed(releaseSettlement, undefined);
      const receipt = yield* Fiber.join(turnFiber);
      assert.equal(receipt.turnId, turnId);

      const completed = yield* Fiber.join(completedFiber);
      assert.isTrue(Option.isSome(completed));
      if (Option.isSome(completed) && completed.value.type === "turn.completed") {
        assert.equal(completed.value.turnId, turnId);
        assert.equal(completed.value.payload.state, "completed");
      }
    }),
  );

  it.effect("closes a tainted session when native cancellation does not settle", () =>
    Effect.gen(function* () {
      const settings = yield* ServerSettingsService;
      const threadId = ThreadId.make("devin-cancellation-timeout");
      const resolveSettings = yield* makeResolveDevinSettings;
      const adapter = yield* makeDevinAdapter(decodeDevinSettings({}), {
        resolveSettings,
        promptCancellationTimeout: "100 millis",
      });
      const wrapperPath = yield* Effect.promise(() =>
        makeMockAgentWrapper({
          T3_ACP_HANG_PROMPT_FOREVER: "1",
          T3_ACP_EMIT_PROMPT_READY_BEFORE_HANG: "1",
        }),
      );
      yield* settings.updateSettings({ providers: { devin: { binaryPath: wrapperPath } } });

      const readyFiber = yield* adapter.streamEvents.pipe(
        Stream.filter(
          (event) =>
            event.threadId === threadId &&
            event.type === "content.delta" &&
            event.payload.delta === "uncancellable prompt ready",
        ),
        Stream.take(1),
        Stream.runHead,
        Effect.forkChild({ startImmediately: true }),
      );
      const failureEventsFiber = yield* adapter.streamEvents.pipe(
        Stream.filter(
          (event) =>
            event.threadId === threadId &&
            (event.type === "runtime.error" || event.type === "session.exited"),
        ),
        Stream.takeUntil((event) => event.type === "session.exited"),
        Stream.runCollect,
        Effect.forkChild({ startImmediately: true }),
      );
      yield* adapter.startSession({
        threadId,
        provider: ProviderDriverKind.make("devin"),
        cwd: process.cwd(),
        runtimeMode: "approval-required",
      });

      const turnFiber = yield* adapter
        .sendTurn({ threadId, input: "ignore cancellation", attachments: [] })
        .pipe(Effect.forkChild);
      const ready = yield* Fiber.join(readyFiber);
      assert.isTrue(Option.isSome(ready));
      if (Option.isNone(ready)) {
        return;
      }
      const interruptFiber = yield* adapter
        .interruptTurn(threadId, ready.value.turnId)
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* TestClock.adjust("100 millis");
      yield* Fiber.join(interruptFiber);
      yield* Fiber.interrupt(turnFiber);

      const failureEvents = Array.from(yield* Fiber.join(failureEventsFiber));
      const runtimeError = failureEvents.find((event) => event.type === "runtime.error");
      const exited = failureEvents.find((event) => event.type === "session.exited");
      assert.isDefined(runtimeError);
      assert.isDefined(exited);
      if (runtimeError?.type === "runtime.error") {
        assert.equal(runtimeError.turnId, ready.value.turnId);
        assert.equal(runtimeError.payload.class, "transport_error");
        assert.include(runtimeError.payload.message, "session was closed");
      }
      if (exited?.type === "session.exited") {
        assert.equal(exited.turnId, ready.value.turnId);
        assert.equal(exited.payload.exitKind, "error");
        assert.equal(exited.payload.recoverable, false);
        assert.include(exited.payload.reason ?? "", "session was closed");
      }
      assert.isFalse(yield* adapter.hasSession(threadId));
    }),
  );

  it.effect("maps form elicitation to T3 user input and returns typed answers", () =>
    Effect.gen(function* () {
      const adapter = yield* DevinAdapter;
      const settings = yield* ServerSettingsService;
      const threadId = ThreadId.make("devin-elicitation");
      const wrapperPath = yield* Effect.promise(() =>
        makeMockAgentWrapper({ T3_ACP_EMIT_ELICITATION: "1" }),
      );
      yield* settings.updateSettings({ providers: { devin: { binaryPath: wrapperPath } } });

      yield* adapter.startSession({
        threadId,
        provider: ProviderDriverKind.make("devin"),
        cwd: process.cwd(),
        runtimeMode: "full-access",
      });
      const eventsFiber = yield* adapter.streamEvents.pipe(
        Stream.filter((event) => event.threadId === threadId),
        Stream.takeUntil((event) => event.type === "turn.completed"),
        Stream.runCollect,
        Effect.forkChild({ startImmediately: true }),
      );
      const inputFiber = yield* adapter.streamEvents.pipe(
        Stream.filter(
          (event) => event.threadId === threadId && event.type === "user-input.requested",
        ),
        Stream.take(1),
        Stream.runHead,
        Effect.forkChild({ startImmediately: true }),
      );
      const turnFiber = yield* adapter
        .sendTurn({ threadId, input: "ask before continuing", attachments: [] })
        .pipe(Effect.forkChild);

      const inputRequest = yield* Fiber.join(inputFiber);
      assert.isTrue(Option.isSome(inputRequest));
      if (Option.isNone(inputRequest)) {
        return;
      }
      if (inputRequest.value.type !== "user-input.requested") {
        return;
      }
      assert.deepStrictEqual(inputRequest.value.payload.questions, [
        {
          id: "scope",
          header: "Scope",
          question: "Which scope should Devin use?",
          options: [
            { label: "Workspace", description: "Workspace" },
            { label: "Session", description: "Session" },
          ],
          multiSelect: false,
        },
        {
          id: "checks",
          header: "Checks",
          question: "Which checks should Devin run?",
          options: [
            { label: "Tests", description: "Tests" },
            { label: "Lint", description: "Lint" },
          ],
          multiSelect: true,
        },
        {
          id: "confirmed",
          header: "Confirmation",
          question: "Should Devin continue?",
          options: [
            { label: "Yes", description: "Yes" },
            { label: "No", description: "No" },
          ],
          multiSelect: false,
        },
        {
          id: "confidence",
          header: "Confidence",
          question: "What confidence threshold should Devin use?",
          options: [],
          multiSelect: false,
        },
      ]);
      const inputRequestId = ApprovalRequestId.make(String(inputRequest.value.requestId));
      const answers = {
        scope: "Workspace",
        checks: ["Tests"],
        confirmed: "Yes",
        confidence: "0.75",
      };
      const responseExits = yield* Effect.all(
        [
          adapter.respondToUserInput(threadId, inputRequestId, answers).pipe(Effect.exit),
          adapter.respondToUserInput(threadId, inputRequestId, answers).pipe(Effect.exit),
        ],
        { concurrency: "unbounded" },
      );
      assert.equal(responseExits.filter(Exit.isSuccess).length, 1);
      assert.equal(responseExits.filter(Exit.isFailure).length, 1);
      yield* Fiber.join(turnFiber);

      const events = Array.from(yield* Fiber.join(eventsFiber));
      assert.isTrue(
        events.some(
          (event) =>
            event.type === "user-input.resolved" && event.payload.answers.scope === "workspace",
        ),
      );
      assert.isTrue(
        events.some(
          (event) =>
            event.type === "content.delta" && event.payload.delta === "elicitation:workspace",
        ),
      );
    }),
  );

  it.effect("clears pending form input when a turn is cancelled", () =>
    Effect.gen(function* () {
      const adapter = yield* DevinAdapter;
      const settings = yield* ServerSettingsService;
      const threadId = ThreadId.make("devin-cancel-form");
      const wrapperPath = yield* Effect.promise(() =>
        makeMockAgentWrapper({ T3_ACP_EMIT_ELICITATION: "1" }),
      );
      yield* settings.updateSettings({ providers: { devin: { binaryPath: wrapperPath } } });
      yield* adapter.startSession({
        threadId,
        provider: ProviderDriverKind.make("devin"),
        cwd: process.cwd(),
        runtimeMode: "approval-required",
      });

      const inputFiber = yield* adapter.streamEvents.pipe(
        Stream.filter(
          (event) => event.threadId === threadId && event.type === "user-input.requested",
        ),
        Stream.take(1),
        Stream.runHead,
        Effect.forkChild({ startImmediately: true }),
      );
      const turnFiber = yield* adapter
        .sendTurn({ threadId, input: "cancel this form", attachments: [] })
        .pipe(Effect.forkChild);
      const inputRequest = yield* Fiber.join(inputFiber);
      assert.isTrue(Option.isSome(inputRequest));
      if (Option.isNone(inputRequest) || inputRequest.value.type !== "user-input.requested") {
        return;
      }
      const requestId = ApprovalRequestId.make(String(inputRequest.value.requestId));

      yield* adapter.interruptTurn(threadId, inputRequest.value.turnId);
      yield* Fiber.join(turnFiber);
      const staleResponseError = yield* adapter
        .respondToUserInput(threadId, requestId, { confirmed: "Yes" })
        .pipe(Effect.flip);
      assert.equal(staleResponseError._tag, "ProviderAdapterRequestError");
    }),
  );

  it.effect("settles a failed prompt and restores the session to ready", () =>
    Effect.gen(function* () {
      const adapter = yield* DevinAdapter;
      const settings = yield* ServerSettingsService;
      const threadId = ThreadId.make("devin-prompt-failure");
      const wrapperPath = yield* Effect.promise(() =>
        makeMockAgentWrapper({ T3_ACP_FAIL_PROMPT: "1" }),
      );
      yield* settings.updateSettings({ providers: { devin: { binaryPath: wrapperPath } } });
      yield* adapter.startSession({
        threadId,
        provider: ProviderDriverKind.make("devin"),
        cwd: process.cwd(),
        runtimeMode: "full-access",
      });

      const eventsFiber = yield* adapter.streamEvents.pipe(
        Stream.filter((event) => event.threadId === threadId),
        Stream.takeUntil((event) => event.type === "turn.completed"),
        Stream.runCollect,
        Effect.forkChild({ startImmediately: true }),
      );
      const error = yield* adapter
        .sendTurn({ threadId, input: "fail this prompt", attachments: [] })
        .pipe(Effect.flip);
      const events = Array.from(yield* Fiber.join(eventsFiber));
      const terminal = events.find((event) => event.type === "turn.completed");
      assert.equal(error._tag, "ProviderAdapterRequestError");
      assert.isDefined(terminal);
      if (terminal?.type === "turn.completed") {
        assert.equal(terminal.payload.state, "failed");
        assert.match(terminal.payload.errorMessage ?? "", /prompt/i);
      }
      const session = (yield* adapter.listSessions()).find(
        (candidate) => candidate.threadId === threadId,
      );
      assert.equal(session?.status, "ready");
      assert.isUndefined(session?.activeTurnId);
      yield* adapter.stopSession(threadId);
    }),
  );

  it.effect("ignores a stale turn-scoped interrupt without cancelling the active turn", () =>
    Effect.gen(function* () {
      const adapter = yield* DevinAdapter;
      const settings = yield* ServerSettingsService;
      const threadId = ThreadId.make("devin-stale-interrupt");
      const requestLogPath = NodePath.join(
        yield* Effect.promise(() => NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "devin-log-"))),
        "requests.ndjson",
      );
      const wrapperPath = yield* Effect.promise(() =>
        makeMockAgentWrapper({ T3_ACP_PROMPT_DELAY_MS: "100" }, requestLogPath),
      );
      yield* settings.updateSettings({ providers: { devin: { binaryPath: wrapperPath } } });
      yield* adapter.startSession({
        threadId,
        provider: ProviderDriverKind.make("devin"),
        cwd: process.cwd(),
        runtimeMode: "full-access",
      });

      const startedFiber = yield* adapter.streamEvents.pipe(
        Stream.filter((event) => event.threadId === threadId && event.type === "turn.started"),
        Stream.take(1),
        Stream.runHead,
        Effect.forkChild({ startImmediately: true }),
      );
      const turnFiber = yield* adapter
        .sendTurn({ threadId, input: "wait for interrupt", attachments: [] })
        .pipe(Effect.forkChild);
      const started = yield* Fiber.join(startedFiber);
      assert.isTrue(Option.isSome(started));
      if (Option.isNone(started) || started.value.type !== "turn.started") {
        return;
      }

      yield* adapter.interruptTurn(threadId, TurnId.make("stale-devin-turn"));
      const requests = yield* Effect.promise(() => readJsonLines(requestLogPath));
      assert.notInclude(requests.map(methodOf), "session/cancel");

      yield* Fiber.join(turnFiber);
      const session = (yield* adapter.listSessions()).find(
        (candidate) => candidate.threadId === threadId,
      );
      assert.equal(session?.status, "ready");
      assert.isUndefined(session?.activeTurnId);
      yield* adapter.stopSession(threadId);
    }),
  );

  it.effect("fences late cancelled output before an immediate follow-up turn", () =>
    Effect.gen(function* () {
      const adapter = yield* DevinAdapter;
      const settings = yield* ServerSettingsService;
      const threadId = ThreadId.make("devin-cancel-follow-up-fence");
      const requestLogPath = NodePath.join(
        yield* Effect.promise(() => NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "devin-log-"))),
        "requests.ndjson",
      );
      const wrapperPath = yield* Effect.promise(() =>
        makeMockAgentWrapper(
          {
            T3_ACP_HANG_FIRST_PROMPT_FOREVER: "1",
            T3_ACP_SETTLE_HANGING_PROMPT_ON_CANCEL: "1",
            T3_ACP_EMIT_LATE_UPDATE_AFTER_CANCEL: "1",
            T3_ACP_PROMPT_RESPONSE_TEXT: "follow-up from mock",
          },
          requestLogPath,
        ),
      );
      yield* settings.updateSettings({ providers: { devin: { binaryPath: wrapperPath } } });
      yield* adapter.startSession({
        threadId,
        provider: ProviderDriverKind.make("devin"),
        cwd: process.cwd(),
        runtimeMode: "full-access",
      });

      const runtimeEvents: ProviderRuntimeEvent[] = [];
      const cancellablePromptReady = yield* Deferred.make<TurnId>();
      const twoTurnsCompleted = yield* Deferred.make<void>();
      let completedCount = 0;
      const eventsFiber = yield* Stream.runForEach(adapter.streamEvents, (event) =>
        Effect.sync(() => {
          if (event.threadId !== threadId) {
            return;
          }
          runtimeEvents.push(event);
          if (event.type === "turn.completed") {
            completedCount += 1;
          }
        }).pipe(
          Effect.andThen(
            event.threadId === threadId &&
              event.type === "content.delta" &&
              event.payload.delta === "cancellable prompt ready" &&
              event.turnId !== undefined
              ? Deferred.succeed(cancellablePromptReady, event.turnId).pipe(Effect.asVoid)
              : Effect.void,
          ),
          Effect.andThen(
            Effect.suspend(() =>
              completedCount === 2
                ? Deferred.succeed(twoTurnsCompleted, undefined).pipe(Effect.asVoid)
                : Effect.void,
            ),
          ),
        ),
      ).pipe(Effect.forkChild({ startImmediately: true }));

      const firstTurnFiber = yield* adapter
        .sendTurn({ threadId, input: "cancel A", attachments: [] })
        .pipe(Effect.forkChild);
      const firstTurnId = yield* Deferred.await(cancellablePromptReady);
      yield* adapter.interruptTurn(threadId, firstTurnId);
      yield* Fiber.join(firstTurnFiber);

      const followUp = yield* adapter.sendTurn({
        threadId,
        input: "run B immediately",
        attachments: [],
      });
      yield* Deferred.await(twoTurnsCompleted);

      assert.notEqual(followUp.turnId, firstTurnId);
      assert.isFalse(
        runtimeEvents.some(
          (event) => event.type === "content.delta" && event.payload.delta === "late after cancel",
        ),
      );
      assert.isTrue(
        runtimeEvents.some(
          (event) =>
            event.type === "content.delta" &&
            event.turnId === followUp.turnId &&
            event.payload.delta === "follow-up from mock",
        ),
      );

      const requests = yield* Effect.promise(() => readJsonLines(requestLogPath));
      const methods = requests.map(methodOf);
      const firstPromptIndex = methods.indexOf("session/prompt");
      const cancelIndex = methods.indexOf("session/cancel");
      const secondPromptIndex = methods.indexOf("session/prompt", firstPromptIndex + 1);
      assert.isAtLeast(firstPromptIndex, 0);
      assert.isAbove(cancelIndex, firstPromptIndex);
      assert.isAbove(secondPromptIndex, cancelIndex);
      yield* Fiber.interrupt(eventsFiber);
    }),
  );

  it.effect("sends image blocks, steers one native turn, reads, and stops", () =>
    Effect.gen(function* () {
      const adapter = yield* DevinAdapter;
      const settings = yield* ServerSettingsService;
      const serverConfig = yield* ServerConfig;
      const threadId = ThreadId.make("devin-steer-image");
      const requestLogPath = NodePath.join(
        yield* Effect.promise(() => NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "devin-log-"))),
        "requests.ndjson",
      );
      const wrapperPath = yield* Effect.promise(() =>
        makeMockAgentWrapper({ T3_ACP_PROMPT_DELAY_MS: "100" }, requestLogPath),
      );
      yield* settings.updateSettings({ providers: { devin: { binaryPath: wrapperPath } } });
      yield* Effect.promise(() => NodeFSP.mkdir(serverConfig.attachmentsDir, { recursive: true }));
      yield* Effect.promise(() =>
        NodeFSP.writeFile(
          NodePath.join(serverConfig.attachmentsDir, "devin-image.png"),
          Buffer.from([0x89, 0x50, 0x4e, 0x47]),
        ),
      );

      yield* adapter.startSession({
        threadId,
        provider: ProviderDriverKind.make("devin"),
        cwd: process.cwd(),
        runtimeMode: "full-access",
      });

      const eventsFiber = yield* adapter.streamEvents.pipe(
        Stream.filter((event) => event.threadId === threadId),
        Stream.takeUntil((event) => event.type === "turn.completed"),
        Stream.runCollect,
        Effect.forkChild({ startImmediately: true }),
      );
      const firstFiber = yield* adapter
        .sendTurn({
          threadId,
          input: "inspect this image",
          attachments: [
            {
              type: "image",
              id: "devin-image",
              name: "image.png",
              mimeType: "image/png",
              sizeBytes: 4,
            },
          ],
        })
        .pipe(Effect.forkChild);
      const secondFiber = yield* adapter
        .sendTurn({ threadId, input: "also summarize it", attachments: [] })
        .pipe(Effect.forkChild);

      const first = yield* Fiber.join(firstFiber);
      const second = yield* Fiber.join(secondFiber);
      assert.equal(first.turnId, second.turnId);
      const events = Array.from(yield* Fiber.join(eventsFiber));
      const eventTypes = events.map((event) => event.type);
      assert.equal(eventTypes.filter((type) => type === "turn.started").length, 1);
      assert.equal(eventTypes.filter((type) => type === "turn.completed").length, 1);
      assert.include(eventTypes, "content.delta");
      assert.isAbove(
        eventTypes.lastIndexOf("turn.completed"),
        eventTypes.lastIndexOf("content.delta"),
      );

      const requests = yield* Effect.promise(() => readJsonLines(requestLogPath));
      const imagePrompt = requests.find((entry) => {
        if (methodOf(entry) !== "session/prompt") {
          return false;
        }
        const prompt = paramsOf(entry)?.prompt;
        return (
          Array.isArray(prompt) &&
          prompt.some(
            (block) =>
              typeof block === "object" &&
              block !== null &&
              (block as Record<string, unknown>).type === "image",
          )
        );
      });
      const prompt = paramsOf(imagePrompt ?? {})?.prompt;
      assert.isArray(prompt);
      assert.deepInclude(prompt as ReadonlyArray<unknown>, {
        type: "image",
        mimeType: "image/png",
        data: "iVBORw==",
      });

      const thread = yield* adapter.readThread(threadId);
      assert.lengthOf(thread.turns, 1);
      assert.lengthOf(thread.turns[0]?.items ?? [], 2);
      const rollbackError = yield* adapter.rollbackThread(threadId, 1).pipe(Effect.flip);
      assert.equal(rollbackError._tag, "ProviderAdapterRequestError");
      if (rollbackError._tag === "ProviderAdapterRequestError") {
        assert.equal(
          rollbackError.detail,
          "Devin ACP sessions do not support provider-side rollback yet.",
        );
      }

      yield* adapter.stopSession(threadId);
      assert.isFalse(yield* adapter.hasSession(threadId));
    }),
  );
});
