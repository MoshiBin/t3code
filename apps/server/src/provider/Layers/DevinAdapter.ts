/**
 * DevinAdapterLive — Devin CLI (`devin acp`) via ACP.
 *
 * @module DevinAdapterLive
 */

import {
  ApprovalRequestId,
  type DevinSettings,
  EventId,
  type ProviderApprovalDecision,
  type ProviderInteractionMode,
  type ProviderRuntimeEvent,
  type ProviderSession,
  type ProviderUserInputAnswers,
  type UserInputQuestion,
  ProviderDriverKind,
  ProviderInstanceId,
  RuntimeRequestId,
  type RuntimeMode,
  type ThreadId,
  TurnId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Cause from "effect/Cause";
import * as Crypto from "effect/Crypto";
import * as Deferred from "effect/Deferred";
import type * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as PubSub from "effect/PubSub";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as SynchronizedRef from "effect/SynchronizedRef";
import * as ChildProcessSpawner from "effect/unstable/process/ChildProcessSpawner";
import * as EffectAcpErrors from "effect-acp/errors";
import type * as EffectAcpSchema from "effect-acp/schema";

import { resolveAttachmentPath } from "../../attachmentStore.ts";
import { ServerConfig } from "../../config.ts";
import { makeMcpHttpBridgeServer } from "../../mcp/McpHttpBridge.ts";
import * as McpProviderSession from "../../mcp/McpProviderSession.ts";
import {
  ProviderAdapterProcessError,
  ProviderAdapterRequestError,
  ProviderAdapterSessionNotFoundError,
  ProviderAdapterValidationError,
} from "../Errors.ts";
import { mapAcpToAdapterError } from "../acp/AcpAdapterSupport.ts";
import type * as AcpSessionRuntime from "../acp/AcpSessionRuntime.ts";
import {
  makeAcpAssistantItemEvent,
  makeAcpContentDeltaEvent,
  makeAcpPlanUpdatedEvent,
  makeAcpRequestOpenedEvent,
  makeAcpRequestResolvedEvent,
  makeAcpTokenUsageUpdatedEvent,
  makeAcpToolCallEvent,
} from "../acp/AcpCoreRuntimeEvents.ts";
import {
  type AcpSessionMode,
  type AcpSessionModeState,
  parsePermissionRequest,
} from "../acp/AcpRuntimeModel.ts";
import { makeAcpNativeLoggerFactory } from "../acp/AcpNativeLogging.ts";
import { applyDevinAcpModelSelection, makeDevinAcpRuntime } from "../acp/DevinAcpSupport.ts";
import { type DevinAdapterShape } from "../Services/DevinAdapter.ts";
import { type EventNdjsonLogger, makeEventNdjsonLogger } from "./EventNdjsonLogger.ts";
const encodeUnknownJsonStringExit = Schema.encodeUnknownExit(Schema.fromJsonString(Schema.Unknown));

const PROVIDER = ProviderDriverKind.make("devin");
const DEVIN_RESUME_VERSION = 1 as const;
const ACP_PLAN_MODE_ALIASES = ["plan"];
const ACP_APPROVAL_MODE_ALIASES = ["ask"];
const ACP_ACCEPT_EDITS_MODE_ALIASES = ["accept-edits", "code"];
const ACP_SMART_MODE_ALIASES = ["smart"];
const ACP_BYPASS_MODE_ALIASES = ["bypass", "dangerous", "yolo"];

function encodeJsonStringForDiagnostics(input: unknown): string | undefined {
  const result = encodeUnknownJsonStringExit(input);
  return Exit.isSuccess(result) ? result.value : undefined;
}

export interface DevinAdapterLiveOptions {
  readonly environment?: NodeJS.ProcessEnv;
  readonly nativeEventLogPath?: string;
  readonly nativeEventLogger?: EventNdjsonLogger;
  /**
   * Selections are honored when `modelSelection.instanceId` matches this value.
   * Defaults to the legacy built-in instance id (`devin`).
   */
  readonly instanceId?: ProviderInstanceId;
  /**
   * Optional per-session settings resolver. When provided the adapter yields
   * this effect at the start of every session and uses the result instead of
   * the `devinSettings` captured at construction.
   *
   * Production instances bind settings to the instance scope (the hydration
   * layer rebuilds the adapter on config change) and leave this undefined.
   * Test suites that mutate `ServerSettingsService` mid-flight — e.g. to
   * swap `binaryPath` to a mock ACP wrapper — pass a resolver that reads
   * the latest snapshot so the closure isn't stale.
   */
  readonly resolveSettings?: Effect.Effect<DevinSettings>;
  /** Test/runtime override for the native prompt cancellation fence. */
  readonly promptCancellationTimeout?: Duration.Input;
  /** Test seam fired after turn start but before the native prompt is submitted. */
  readonly onBeforePromptSubmission?: (threadId: ThreadId, turnId: TurnId) => Effect.Effect<void>;
  /** Test seam for interrupting after the native prompt result but before settlement. */
  readonly onPromptResult?: (threadId: ThreadId, turnId: TurnId) => Effect.Effect<void>;
  /** Test seam fired after a native prompt handle is registered. */
  readonly onPromptHandleRegistered?: (threadId: ThreadId, turnId: TurnId) => Effect.Effect<void>;
}

interface PendingApproval {
  readonly decision: Deferred.Deferred<ProviderApprovalDecision>;
  readonly kind: string | "unknown";
}

type PendingUserInputResolution =
  | { readonly _tag: "answered"; readonly answers: ProviderUserInputAnswers }
  | { readonly _tag: "cancelled" };

interface PendingUserInput {
  readonly resolution: Deferred.Deferred<PendingUserInputResolution>;
  readonly requestedSchema: DevinElicitationFormSchema;
}

interface DevinPromptHandle {
  readonly turnId: TurnId;
  readonly promptParts: ReadonlyArray<EffectAcpSchema.ContentBlock>;
  readonly resolvedModel: string | undefined;
  readonly submitted: Deferred.Deferred<void>;
  readonly fiber: Fiber.Fiber<EffectAcpSchema.PromptResponse, EffectAcpErrors.AcpError>;
}

type DevinElicitationFormSchema = Extract<
  EffectAcpSchema.ElicitationRequest,
  { readonly mode: "form" }
>["requestedSchema"];

interface DevinSessionContext {
  readonly threadId: ThreadId;
  session: ProviderSession;
  readonly scope: Scope.Closeable;
  readonly acp: AcpSessionRuntime.AcpSessionRuntime["Service"];
  notificationFiber: Fiber.Fiber<void, never> | undefined;
  readonly pendingApprovals: Map<ApprovalRequestId, PendingApproval>;
  readonly pendingUserInputs: Map<ApprovalRequestId, PendingUserInput>;
  readonly interruptedTurnIds: Set<TurnId>;
  readonly cancellationRequestedTurnIds: Set<TurnId>;
  readonly cancellationStartedTurnIds: Set<TurnId>;
  readonly promptHandles: Set<DevinPromptHandle>;
  readonly stoppedSignal: Deferred.Deferred<void>;
  readonly turns: Array<{ id: TurnId; items: Array<unknown> }>;
  lastPlanFingerprint: string | undefined;
  activeTurnId: TurnId | undefined;
  activeTurnStarted: boolean;
  activeTurnHasPlanPrompt: boolean;
  /** Number of sendTurn prompts currently in flight or being prepared.
   * >0 means a turn is actively running, so a new sendTurn is a steer that
   * continues it, and only the last remaining prompt settles the turn. */
  promptsInFlight: number;
  stopped: boolean;
}

interface DevinSessionFailure {
  readonly message: string;
  readonly detail?: unknown;
}

function settlePendingApprovalsAsCancelled(
  pendingApprovals: Map<ApprovalRequestId, PendingApproval>,
): Effect.Effect<void> {
  return Effect.uninterruptible(
    Effect.suspend(() => {
      const pendingEntries = Array.from(pendingApprovals.values());
      pendingApprovals.clear();
      return Effect.forEach(
        pendingEntries,
        (pending) => Deferred.succeed(pending.decision, "cancel").pipe(Effect.ignore),
        {
          discard: true,
        },
      );
    }),
  );
}

function settlePendingUserInputsAsCancelled(
  pendingUserInputs: Map<ApprovalRequestId, PendingUserInput>,
): Effect.Effect<void> {
  return Effect.uninterruptible(
    Effect.suspend(() => {
      const pendingEntries = Array.from(pendingUserInputs.values());
      pendingUserInputs.clear();
      return Effect.forEach(
        pendingEntries,
        (pending) =>
          Deferred.succeed(pending.resolution, { _tag: "cancelled" }).pipe(Effect.ignore),
        {
          discard: true,
        },
      );
    }),
  );
}

function claimPending<K, V>(pending: Map<K, V>, key: K): V | undefined {
  const claimed = pending.get(key);
  if (claimed !== undefined) {
    pending.delete(key);
  }
  return claimed;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function parseDevinResume(raw: unknown): { sessionId: string } | undefined {
  if (!isRecord(raw)) return undefined;
  if (raw.schemaVersion !== DEVIN_RESUME_VERSION) return undefined;
  if (typeof raw.sessionId !== "string" || !raw.sessionId.trim()) return undefined;
  return { sessionId: raw.sessionId.trim() };
}

function normalizeModeSearchText(mode: AcpSessionMode): string {
  return [mode.id, mode.name, mode.description]
    .filter((value): value is string => typeof value === "string" && value.length > 0)
    .join(" ")
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, " ")
    .trim();
}

function findModeByAliases(
  modes: ReadonlyArray<AcpSessionMode>,
  aliases: ReadonlyArray<string>,
): AcpSessionMode | undefined {
  const normalizedAliases = aliases.map((alias) => alias.toLowerCase());
  for (const alias of normalizedAliases) {
    const exact = modes.find((mode) => {
      const id = mode.id.toLowerCase();
      const name = mode.name.toLowerCase();
      return id === alias || name === alias;
    });
    if (exact) {
      return exact;
    }
  }
  for (const alias of normalizedAliases) {
    const normalizedAlias = alias.replace(/[^a-z0-9]+/g, " ").trim();
    const partial = modes.find((mode) =>
      ` ${normalizeModeSearchText(mode)} `.includes(` ${normalizedAlias} `),
    );
    if (partial) {
      return partial;
    }
  }
  return undefined;
}

function resolveRequestedModeId(input: {
  readonly interactionMode: ProviderInteractionMode | undefined;
  readonly runtimeMode: RuntimeMode;
  readonly modeState: AcpSessionModeState | undefined;
}): string | undefined {
  const modeState = input.modeState;
  if (!modeState) {
    return undefined;
  }

  if (input.interactionMode === "plan") {
    return findModeByAliases(modeState.availableModes, ACP_PLAN_MODE_ALIASES)?.id;
  }

  if (input.runtimeMode === "full-access") {
    return (
      findModeByAliases(modeState.availableModes, ACP_BYPASS_MODE_ALIASES)?.id ??
      modeState.currentModeId
    );
  }

  if (input.runtimeMode === "auto") {
    return (
      findModeByAliases(modeState.availableModes, ACP_SMART_MODE_ALIASES)?.id ??
      findModeByAliases(modeState.availableModes, ACP_ACCEPT_EDITS_MODE_ALIASES)?.id
    );
  }

  if (input.runtimeMode === "approval-required") {
    return findModeByAliases(modeState.availableModes, ACP_APPROVAL_MODE_ALIASES)?.id;
  }

  return findModeByAliases(modeState.availableModes, ACP_ACCEPT_EDITS_MODE_ALIASES)?.id;
}

export function resolveDevinAcpModeId(input: {
  readonly runtimeMode: RuntimeMode;
  readonly interactionMode?: ProviderInteractionMode;
  readonly currentModeId: string;
  readonly availableModes: ReadonlyArray<AcpSessionMode>;
}): string | undefined {
  return resolveRequestedModeId({
    runtimeMode: input.runtimeMode,
    interactionMode: input.interactionMode,
    modeState: {
      currentModeId: input.currentModeId,
      availableModes: input.availableModes,
    },
  });
}

function applyRequestedSessionConfiguration<E>(input: {
  readonly runtime: AcpSessionRuntime.AcpSessionRuntime["Service"];
  readonly runtimeMode: RuntimeMode;
  readonly interactionMode: ProviderInteractionMode | undefined;
  readonly modelSelection:
    | {
        readonly model: string;
      }
    | undefined;
  readonly mapError: (context: {
    readonly cause: import("effect-acp/errors").AcpError;
    readonly method: "session/set_config_option" | "session/set_mode";
  }) => E;
  readonly makeMissingModeError: (detail: string) => E;
}): Effect.Effect<void, E> {
  return Effect.gen(function* () {
    if (input.modelSelection) {
      yield* applyDevinAcpModelSelection({
        runtime: input.runtime,
        model: input.modelSelection.model,
        mapError: (cause) =>
          input.mapError({
            cause,
            method: "session/set_config_option",
          }),
      });
    }

    const modeState = yield* input.runtime.getModeState;
    const requestedModeId = resolveRequestedModeId({
      interactionMode: input.interactionMode,
      runtimeMode: input.runtimeMode,
      modeState,
    });
    if (!requestedModeId) {
      const requiresConstrainedMode =
        input.interactionMode === "plan" || input.runtimeMode !== "full-access";
      if (requiresConstrainedMode && modeState && modeState.availableModes.length > 0) {
        const requestedMode = input.interactionMode === "plan" ? "plan" : input.runtimeMode;
        return yield* Effect.fail(
          input.makeMissingModeError(
            `Devin advertised ACP modes but none safely implements '${requestedMode}'. Current mode '${modeState.currentModeId}' was not reused.`,
          ),
        );
      }
      return;
    }

    yield* input.runtime.setMode(requestedModeId).pipe(
      Effect.mapError((cause) =>
        input.mapError({
          cause,
          method: "session/set_mode",
        }),
      ),
    );
  });
}

function selectAutoApprovedPermissionOption(
  request: EffectAcpSchema.RequestPermissionRequest,
): string | undefined {
  const allowAlwaysOption = request.options.find((option) => option.kind === "allow_always");
  if (typeof allowAlwaysOption?.optionId === "string" && allowAlwaysOption.optionId.trim()) {
    return allowAlwaysOption.optionId.trim();
  }

  const allowOnceOption = request.options.find((option) => option.kind === "allow_once");
  if (typeof allowOnceOption?.optionId === "string" && allowOnceOption.optionId.trim()) {
    return allowOnceOption.optionId.trim();
  }

  return undefined;
}

function selectPermissionOptionId(
  request: EffectAcpSchema.RequestPermissionRequest,
  decision: Exclude<ProviderApprovalDecision, "cancel">,
): string | undefined {
  const kind =
    decision === "acceptForSession"
      ? "allow_always"
      : decision === "accept"
        ? "allow_once"
        : "reject_once";
  return request.options.find((option) => option.kind === kind)?.optionId.trim() || undefined;
}

function trimText(value: unknown): string | undefined {
  if (typeof value !== "string") {
    return undefined;
  }
  const trimmed = value.trim();
  return trimmed.length > 0 ? trimmed : undefined;
}

function elicitationOptions(
  property: EffectAcpSchema.ElicitationPropertySchema,
): ReadonlyArray<{ readonly label: string; readonly description: string }> {
  if (property.type === "string") {
    if (property.oneOf) {
      return property.oneOf.map((option) => ({
        label: option.title,
        description: option.title,
      }));
    }
    return (property.enum ?? []).map((value) => ({
      label: value,
      description: value,
    }));
  }
  if (property.type === "array") {
    const values =
      "anyOf" in property.items
        ? property.items.anyOf.map((option) => ({
            label: option.title,
            description: option.title,
          }))
        : property.items.enum.map((value) => ({
            label: value,
            description: value,
          }));
    return values;
  }
  if (property.type === "boolean") {
    return [
      { label: "Yes", description: "Yes" },
      { label: "No", description: "No" },
    ];
  }
  return [];
}

export function makeDevinElicitationQuestions(
  request: Extract<EffectAcpSchema.ElicitationRequest, { readonly mode: "form" }>,
): ReadonlyArray<UserInputQuestion> {
  const schemaTitle = trimText(request.requestedSchema.title);
  const schemaDescription = trimText(request.requestedSchema.description);
  return Object.entries(request.requestedSchema.properties ?? {}).map(([id, property], index) => ({
    id,
    header: trimText(property.title) ?? schemaTitle ?? `Question ${index + 1}`,
    question: trimText(property.description) ?? schemaDescription ?? request.message,
    options: elicitationOptions(property),
    multiSelect: property.type === "array",
  }));
}

function enumOptionValue(
  value: string,
  options: ReadonlyArray<EffectAcpSchema.EnumOption>,
): string | undefined {
  const normalized = value.trim();
  return (
    options.find((option) => option.const === normalized)?.const ??
    options.find((option) => option.title === normalized)?.const
  );
}

function coerceElicitationValue(
  property: EffectAcpSchema.ElicitationPropertySchema,
  value: unknown,
): EffectAcpSchema.ElicitationContentValue | undefined {
  switch (property.type) {
    case "string": {
      if (typeof value !== "string") {
        return undefined;
      }
      if (property.oneOf) {
        return enumOptionValue(value, property.oneOf);
      }
      return value;
    }
    case "number":
    case "integer": {
      const parsed =
        typeof value === "number"
          ? value
          : typeof value === "string" && value.trim().length > 0
            ? Number(value)
            : Number.NaN;
      if (!Number.isFinite(parsed) || (property.type === "integer" && !Number.isInteger(parsed))) {
        return undefined;
      }
      return parsed;
    }
    case "boolean": {
      if (typeof value === "boolean") {
        return value;
      }
      if (typeof value !== "string") {
        return undefined;
      }
      switch (value.trim().toLowerCase()) {
        case "yes":
        case "true":
        case "1":
          return true;
        case "no":
        case "false":
        case "0":
          return false;
        default:
          return undefined;
      }
    }
    case "array": {
      const rawValues = Array.isArray(value) ? value : typeof value === "string" ? [value] : [];
      const stringValues = rawValues.filter((entry): entry is string => typeof entry === "string");
      if ("anyOf" in property.items) {
        const options = property.items.anyOf;
        return stringValues.flatMap((entry) => {
          const resolved = enumOptionValue(entry, options);
          return resolved === undefined ? [] : [resolved];
        });
      }
      const allowed = new Set(property.items.enum);
      return stringValues.filter((entry) => allowed.has(entry));
    }
  }
}

export function coerceDevinElicitationAnswers(
  requestedSchema: DevinElicitationFormSchema,
  answers: ProviderUserInputAnswers,
): Record<string, EffectAcpSchema.ElicitationContentValue> {
  const properties = requestedSchema.properties ?? {};
  return Object.fromEntries(
    Object.entries(answers).flatMap(([id, value]) => {
      const property = properties[id];
      if (!property) {
        return [];
      }
      const coerced = coerceElicitationValue(property, value);
      return coerced === undefined ? [] : [[id, coerced] as const];
    }),
  );
}

function isElicitationContentValue(
  value: unknown,
): value is EffectAcpSchema.ElicitationContentValue {
  return (
    typeof value === "string" ||
    typeof value === "boolean" ||
    (typeof value === "number" && Number.isFinite(value)) ||
    (Array.isArray(value) && value.every((entry) => typeof entry === "string"))
  );
}

function elicitationContent(
  answers: ProviderUserInputAnswers,
): Record<string, EffectAcpSchema.ElicitationContentValue> {
  return Object.fromEntries(
    Object.entries(answers).filter(
      (entry): entry is [string, EffectAcpSchema.ElicitationContentValue] =>
        isElicitationContentValue(entry[1]),
    ),
  );
}

function resolveDevinModelId(model: string | undefined): string | undefined {
  const trimmed = model?.trim();
  return trimmed ? trimmed : undefined;
}

export function makeDevinAdapter(devinSettings: DevinSettings, options?: DevinAdapterLiveOptions) {
  return Effect.gen(function* () {
    const boundInstanceId = options?.instanceId ?? ProviderInstanceId.make("devin");
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const childProcessSpawner = yield* ChildProcessSpawner.ChildProcessSpawner;
    const adapterScope = yield* Scope.Scope;
    const serverConfig = yield* Effect.service(ServerConfig);
    const crypto = yield* Crypto.Crypto;
    const nativeEventLogger =
      options?.nativeEventLogger ??
      (options?.nativeEventLogPath !== undefined
        ? yield* makeEventNdjsonLogger(options.nativeEventLogPath, {
            stream: "native",
          })
        : undefined);
    const managedNativeEventLogger =
      options?.nativeEventLogger === undefined ? nativeEventLogger : undefined;
    const makeAcpNativeLoggers = yield* makeAcpNativeLoggerFactory();

    const sessions = new Map<ThreadId, DevinSessionContext>();
    const threadLocksRef = yield* SynchronizedRef.make(new Map<string, Semaphore.Semaphore>());
    const runtimeEventPubSub = yield* PubSub.unbounded<ProviderRuntimeEvent>();

    const nowIso = Effect.map(DateTime.now, DateTime.formatIso);
    const randomUUIDv4 = crypto.randomUUIDv4.pipe(
      Effect.mapError(
        (cause) =>
          new ProviderAdapterRequestError({
            provider: PROVIDER,
            method: "crypto/randomUUIDv4",
            detail: "Failed to generate Devin runtime identifier.",
            cause,
          }),
      ),
    );
    const nextEventId = Effect.map(randomUUIDv4, (id) => EventId.make(id));
    const makeEventStamp = () => Effect.all({ eventId: nextEventId, createdAt: nowIso });
    const mapCallbackFailure = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
      effect.pipe(
        Effect.mapError(
          (cause) =>
            new EffectAcpErrors.AcpTransportError({
              detail: "Failed to process Devin ACP client callback.",
              cause,
            }),
        ),
      );

    const offerRuntimeEvent = (event: ProviderRuntimeEvent) =>
      PubSub.publish(runtimeEventPubSub, event).pipe(Effect.asVoid);

    const getThreadSemaphore = (threadId: string) =>
      SynchronizedRef.modifyEffect(threadLocksRef, (current) => {
        const existing: Option.Option<Semaphore.Semaphore> = Option.fromNullishOr(
          current.get(threadId),
        );
        return Option.match(existing, {
          onNone: () =>
            Semaphore.make(1).pipe(
              Effect.map((semaphore) => {
                const next = new Map(current);
                next.set(threadId, semaphore);
                return [semaphore, next] as const;
              }),
            ),
          onSome: (semaphore) => Effect.succeed([semaphore, current] as const),
        });
      });

    const withThreadLock = <A, E, R>(threadId: string, effect: Effect.Effect<A, E, R>) =>
      Effect.flatMap(getThreadSemaphore(threadId), (semaphore) => semaphore.withPermit(effect));

    const logNative = (
      threadId: ThreadId,
      method: string,
      payload: unknown,
      _source: "acp.jsonrpc",
    ) =>
      Effect.gen(function* () {
        if (!nativeEventLogger) return;
        const observedAt = yield* nowIso;
        yield* nativeEventLogger.write(
          {
            observedAt,
            event: {
              id: yield* randomUUIDv4,
              kind: "notification",
              provider: PROVIDER,
              createdAt: observedAt,
              method,
              threadId,
              payload,
            },
          },
          threadId,
        );
      }).pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("Failed to write native Devin notification log.", {
            cause,
            threadId,
            method,
          }),
        ),
      );

    const emitPlanUpdate = (
      ctx: DevinSessionContext,
      turnId: TurnId,
      payload: {
        readonly explanation?: string | null;
        readonly plan: ReadonlyArray<{
          readonly step: string;
          readonly status: "pending" | "inProgress" | "completed";
        }>;
      },
      rawPayload: unknown,
      source: "acp.jsonrpc",
      method: string,
    ) =>
      Effect.gen(function* () {
        const fingerprint = `${turnId}:${encodeJsonStringForDiagnostics(payload) ?? "[unserializable payload]"}`;
        if (ctx.lastPlanFingerprint === fingerprint) {
          return;
        }
        ctx.lastPlanFingerprint = fingerprint;
        yield* offerRuntimeEvent(
          makeAcpPlanUpdatedEvent({
            stamp: yield* makeEventStamp(),
            provider: PROVIDER,
            threadId: ctx.threadId,
            turnId,
            payload,
            source,
            method,
            rawPayload,
          }),
        );
      });

    const requireSession = (
      threadId: ThreadId,
    ): Effect.Effect<DevinSessionContext, ProviderAdapterSessionNotFoundError> => {
      const ctx = sessions.get(threadId);
      if (!ctx || ctx.stopped) {
        return Effect.fail(
          new ProviderAdapterSessionNotFoundError({ provider: PROVIDER, threadId }),
        );
      }
      return Effect.succeed(ctx);
    };

    const drainContextEvents = (ctx: DevinSessionContext) =>
      Effect.raceFirst(ctx.acp.drainEvents, Deferred.await(ctx.stoppedSignal));

    const settlePromptInFlight = (
      ctx: DevinSessionContext,
      turnId: TurnId,
      outcome:
        | {
            readonly state: "completed" | "cancelled";
            readonly stopReason: EffectAcpSchema.StopReason | null;
          }
        | {
            readonly state: "failed";
            readonly errorMessage: string;
          },
      options?: {
        readonly emitTurnCompletion?: boolean;
        readonly settleAllPrompts?: boolean;
      },
    ) =>
      Effect.gen(function* () {
        const liveCtx = sessions.get(ctx.threadId);
        if (liveCtx !== ctx || liveCtx.stopped) {
          return;
        }
        if (liveCtx.activeTurnId !== turnId || liveCtx.session.activeTurnId !== turnId) {
          if (liveCtx.activeTurnId === undefined && liveCtx.session.activeTurnId === undefined) {
            liveCtx.promptsInFlight = Math.max(0, liveCtx.promptsInFlight - 1);
          }
          return;
        }
        liveCtx.promptsInFlight = options?.settleAllPrompts
          ? 0
          : Math.max(0, liveCtx.promptsInFlight - 1);
        if (liveCtx.promptsInFlight > 0) {
          return;
        }

        liveCtx.activeTurnId = undefined;
        liveCtx.activeTurnStarted = false;
        liveCtx.activeTurnHasPlanPrompt = false;
        liveCtx.cancellationRequestedTurnIds.delete(turnId);
        liveCtx.cancellationStartedTurnIds.delete(turnId);
        const { activeTurnId: _activeTurnId, ...readySession } = liveCtx.session;
        liveCtx.session = {
          ...readySession,
          status: "ready",
          updatedAt: yield* nowIso,
        };
        if (options?.emitTurnCompletion === false) {
          return;
        }
        yield* offerRuntimeEvent({
          type: "turn.completed",
          ...(yield* makeEventStamp()),
          provider: PROVIDER,
          threadId: ctx.threadId,
          turnId,
          payload:
            outcome.state === "failed"
              ? {
                  state: "failed",
                  errorMessage: outcome.errorMessage,
                }
              : {
                  state: outcome.state,
                  stopReason: outcome.stopReason,
                },
        });
      });

    const makePromptReceipt = (ctx: DevinSessionContext, turnId: TurnId) => ({
      threadId: ctx.threadId,
      turnId,
      resumeCursor: ctx.session.resumeCursor,
    });

    const settleCompletedPromptHandleLocked = (
      ctx: DevinSessionContext,
      handle: DevinPromptHandle,
      result: EffectAcpSchema.PromptResponse,
    ) =>
      Effect.gen(function* () {
        const receipt = makePromptReceipt(ctx, handle.turnId);
        if (!ctx.promptHandles.delete(handle)) {
          return receipt;
        }
        if (
          ctx.interruptedTurnIds.has(handle.turnId) ||
          ctx.activeTurnId !== handle.turnId ||
          ctx.session.activeTurnId !== handle.turnId
        ) {
          return receipt;
        }

        const turnRecord = ctx.turns.find((turn) => turn.id === handle.turnId);
        const item = { prompt: handle.promptParts, result };
        if (turnRecord) {
          turnRecord.items.push(item);
        } else {
          ctx.turns.push({ id: handle.turnId, items: [item] });
        }
        ctx.session = {
          ...ctx.session,
          status: "running",
          activeTurnId: handle.turnId,
          updatedAt: yield* nowIso,
          ...(handle.resolvedModel ? { model: handle.resolvedModel } : {}),
        };
        yield* settlePromptInFlight(ctx, handle.turnId, {
          state: result.stopReason === "cancelled" ? "cancelled" : "completed",
          stopReason: result.stopReason ?? null,
        });
        return receipt;
      });

    const settleFailedPromptHandleLocked = (
      ctx: DevinSessionContext,
      handle: DevinPromptHandle,
      errorMessage: string,
    ) =>
      Effect.gen(function* () {
        if (!ctx.promptHandles.delete(handle)) {
          return;
        }
        if (
          ctx.interruptedTurnIds.has(handle.turnId) ||
          ctx.activeTurnId !== handle.turnId ||
          ctx.session.activeTurnId !== handle.turnId
        ) {
          return;
        }
        yield* settlePromptInFlight(ctx, handle.turnId, {
          state: "failed",
          errorMessage,
        });
      });

    const cancelTurnLocked = (ctx: DevinSessionContext, turnId: TurnId) =>
      Effect.uninterruptible(
        Effect.gen(function* () {
          if (ctx.cancellationStartedTurnIds.has(turnId)) {
            return;
          }
          ctx.cancellationStartedTurnIds.add(turnId);
          const promptHandles = Array.from(ctx.promptHandles).filter(
            (handle) => handle.turnId === turnId,
          );
          const promptExits = promptHandles.map(
            (handle) => [handle, handle.fiber.pollUnsafe()] as const,
          );
          const completedPromptExits = promptExits.filter(
            (
              entry,
            ): entry is readonly [
              DevinPromptHandle,
              Exit.Exit<EffectAcpSchema.PromptResponse, EffectAcpErrors.AcpError>,
            ] => entry[1] !== undefined,
          );
          const pendingPromptHandles = promptExits
            .filter(([, exit]) => exit === undefined)
            .map(([handle]) => handle);

          if (completedPromptExits.length > 0) {
            yield* drainContextEvents(ctx);
            for (const [handle, exit] of completedPromptExits) {
              if (Exit.isSuccess(exit)) {
                yield* settleCompletedPromptHandleLocked(ctx, handle, exit.value);
              } else if (Cause.hasInterruptsOnly(exit.cause)) {
                yield* settleCompletedPromptHandleLocked(ctx, handle, {
                  stopReason: "cancelled",
                });
              } else {
                yield* settleFailedPromptHandleLocked(
                  ctx,
                  handle,
                  "Devin prompt request failed before cancellation.",
                );
              }
            }
          }

          if (pendingPromptHandles.length === 0) {
            if (
              ctx.activeTurnId === turnId &&
              ctx.session.activeTurnId === turnId &&
              ctx.promptsInFlight > 0
            ) {
              yield* settlePromptInFlight(
                ctx,
                turnId,
                { state: "cancelled", stopReason: "cancelled" },
                {
                  emitTurnCompletion: ctx.activeTurnStarted,
                  settleAllPrompts: true,
                },
              );
            }
            ctx.cancellationRequestedTurnIds.delete(turnId);
            ctx.cancellationStartedTurnIds.delete(turnId);
            return;
          }

          ctx.interruptedTurnIds.add(turnId);
          yield* settlePendingApprovalsAsCancelled(ctx.pendingApprovals);
          yield* settlePendingUserInputsAsCancelled(ctx.pendingUserInputs);
          yield* Effect.forEach(
            pendingPromptHandles,
            (handle) =>
              Deferred.poll(handle.submitted).pipe(
                Effect.flatMap((submitted) =>
                  Option.isNone(submitted)
                    ? Fiber.interrupt(handle.fiber).pipe(Effect.ignore)
                    : Effect.void,
                ),
              ),
            { discard: true },
          );

          const cancelExit = yield* ctx.acp.cancelAndWait.pipe(
            Effect.mapError((error) =>
              mapAcpToAdapterError(PROVIDER, ctx.threadId, "session/cancel", error),
            ),
            Effect.exit,
          );
          if (Exit.isFailure(cancelExit)) {
            yield* Effect.logWarning("Failed to fence a cancelled Devin prompt.", {
              cause: cancelExit.cause,
              threadId: ctx.threadId,
              turnId,
            });
            yield* stopSessionInternal(ctx, {
              message:
                "Devin prompt cancellation did not reach a safe completion boundary; the session was closed.",
              detail: Cause.pretty(cancelExit.cause),
            });
            return;
          }
          yield* drainContextEvents(ctx);
          for (const handle of pendingPromptHandles) {
            ctx.promptHandles.delete(handle);
          }
          yield* settlePromptInFlight(
            ctx,
            turnId,
            { state: "cancelled", stopReason: "cancelled" },
            { settleAllPrompts: true },
          );
        }),
      );

    const cancelTurn = (ctx: DevinSessionContext, turnId: TurnId) =>
      Effect.sync(() => {
        ctx.cancellationRequestedTurnIds.add(turnId);
      }).pipe(
        Effect.andThen(
          withThreadLock(
            ctx.threadId,
            Effect.gen(function* () {
              const liveCtx = sessions.get(ctx.threadId);
              if (liveCtx !== ctx || liveCtx.stopped) {
                return;
              }
              yield* cancelTurnLocked(liveCtx, turnId);
            }),
          ),
        ),
      );

    const stopSessionInternal = (ctx: DevinSessionContext, failure?: DevinSessionFailure) =>
      Effect.gen(function* () {
        if (ctx.stopped) return;
        const activeTurnId = ctx.activeTurnId ?? ctx.session.activeTurnId;
        ctx.stopped = true;
        yield* settlePendingApprovalsAsCancelled(ctx.pendingApprovals);
        yield* settlePendingUserInputsAsCancelled(ctx.pendingUserInputs);
        ctx.promptHandles.clear();
        yield* Deferred.succeed(ctx.stoppedSignal, undefined).pipe(Effect.ignore);
        sessions.delete(ctx.threadId);
        if (failure) {
          yield* offerRuntimeEvent({
            type: "runtime.error",
            ...(yield* makeEventStamp()),
            provider: PROVIDER,
            threadId: ctx.threadId,
            ...(activeTurnId ? { turnId: activeTurnId } : {}),
            payload: {
              message: failure.message,
              class: "transport_error",
              ...(failure.detail !== undefined ? { detail: failure.detail } : {}),
            },
          });
          yield* offerRuntimeEvent({
            type: "session.exited",
            ...(yield* makeEventStamp()),
            provider: PROVIDER,
            threadId: ctx.threadId,
            ...(activeTurnId ? { turnId: activeTurnId } : {}),
            payload: {
              reason: failure.message,
              recoverable: false,
              exitKind: "error",
            },
          });
        }
        if (ctx.notificationFiber) {
          yield* Fiber.interrupt(ctx.notificationFiber);
        }
        yield* Effect.ignore(Scope.close(ctx.scope, Exit.void));
        if (!failure) {
          yield* offerRuntimeEvent({
            type: "session.exited",
            ...(yield* makeEventStamp()),
            provider: PROVIDER,
            threadId: ctx.threadId,
            payload: { exitKind: "graceful" },
          });
        }
      });

    const startSession: DevinAdapterShape["startSession"] = (input) =>
      withThreadLock(
        input.threadId,
        Effect.gen(function* () {
          if (input.provider !== undefined && input.provider !== PROVIDER) {
            return yield* new ProviderAdapterValidationError({
              provider: PROVIDER,
              operation: "startSession",
              issue: `Expected provider '${PROVIDER}' but received '${input.provider}'.`,
            });
          }
          if (!input.cwd?.trim()) {
            return yield* new ProviderAdapterValidationError({
              provider: PROVIDER,
              operation: "startSession",
              issue: "cwd is required and must be non-empty.",
            });
          }

          const cwd = path.resolve(input.cwd.trim());
          const devinModelSelection =
            input.modelSelection?.instanceId === boundInstanceId ? input.modelSelection : undefined;
          const existing = sessions.get(input.threadId);
          if (existing && !existing.stopped) {
            yield* stopSessionInternal(existing);
          }

          const pendingApprovals = new Map<ApprovalRequestId, PendingApproval>();
          const pendingUserInputs = new Map<ApprovalRequestId, PendingUserInput>();
          const stoppedSignal = yield* Deferred.make<void>();
          const sessionScope = yield* Scope.make("sequential");
          let sessionScopeTransferred = false;
          yield* Effect.addFinalizer(() =>
            sessionScopeTransferred ? Effect.void : Scope.close(sessionScope, Exit.void),
          );
          let ctx!: DevinSessionContext;

          const resumeSessionId = parseDevinResume(input.resumeCursor)?.sessionId;
          const acpNativeLoggers = makeAcpNativeLoggers({
            nativeEventLogger,
            provider: PROVIDER,
            threadId: input.threadId,
          });

          // Resolve the DevinSettings used to spawn the ACP child. Production
          // leaves `options.resolveSettings` undefined so we use the value
          // captured at adapter construction — per-instance isolation is
          // enforced by the hydration layer rebuilding this adapter whenever
          // its config changes. Tests set `resolveSettings` to pull the latest
          // snapshot from `ServerSettingsService` so that mid-suite
          // `updateSettings({ providers: { devin: { binaryPath } } })` calls
          // actually take effect when the next session spawns.
          const effectiveDevinSettings = options?.resolveSettings
            ? yield* options.resolveSettings
            : devinSettings;
          const mcpSession = McpProviderSession.readMcpProviderSession(input.threadId);

          const acp = yield* makeDevinAcpRuntime({
            devinSettings: effectiveDevinSettings,
            ...(options?.environment ? { environment: options.environment } : {}),
            childProcessSpawner,
            cwd,
            ...(resumeSessionId ? { resumeSessionId } : {}),
            ...(options?.promptCancellationTimeout !== undefined
              ? { promptCancellationTimeout: options.promptCancellationTimeout }
              : {}),
            ...(mcpSession
              ? {
                  mcpServers: [
                    makeMcpHttpBridgeServer({
                      endpoint: mcpSession.endpoint,
                      authorizationHeader: mcpSession.authorizationHeader,
                    }),
                  ],
                }
              : {}),
            ...acpNativeLoggers,
          }).pipe(
            Effect.provideService(Crypto.Crypto, crypto),
            Effect.provideService(Scope.Scope, sessionScope),
            Effect.mapError(
              (cause) =>
                new ProviderAdapterProcessError({
                  provider: PROVIDER,
                  threadId: input.threadId,
                  detail: cause.message,
                  cause,
                }),
            ),
          );
          const started = yield* Effect.gen(function* () {
            yield* acp.handleElicitation((params) =>
              mapCallbackFailure(
                Effect.gen(function* () {
                  yield* logNative(input.threadId, "elicitation/create", params, "acp.jsonrpc");
                  if (params.mode !== "form") {
                    return {
                      action: { action: "cancel" as const },
                    };
                  }
                  const callbackCtx = ctx;
                  if (!callbackCtx) {
                    return {
                      action: { action: "cancel" as const },
                    };
                  }
                  const requestId = ApprovalRequestId.make(yield* randomUUIDv4);
                  const runtimeRequestId = RuntimeRequestId.make(requestId);
                  const resolution = yield* Deferred.make<PendingUserInputResolution>();
                  const registered = yield* Effect.sync(() => {
                    const liveCtx = sessions.get(input.threadId);
                    const callbackTurnId = callbackCtx.activeTurnId;
                    if (
                      liveCtx !== callbackCtx ||
                      callbackCtx.stopped ||
                      callbackTurnId === undefined ||
                      callbackCtx.cancellationRequestedTurnIds.has(callbackTurnId) ||
                      callbackCtx.interruptedTurnIds.has(callbackTurnId)
                    ) {
                      return undefined;
                    }
                    pendingUserInputs.set(requestId, {
                      resolution,
                      requestedSchema: params.requestedSchema,
                    });
                    return { callbackTurnId };
                  });
                  if (!registered) {
                    return {
                      action: { action: "cancel" as const },
                    };
                  }
                  yield* offerRuntimeEvent({
                    type: "user-input.requested",
                    ...(yield* makeEventStamp()),
                    provider: PROVIDER,
                    threadId: input.threadId,
                    turnId: registered.callbackTurnId,
                    requestId: runtimeRequestId,
                    payload: { questions: makeDevinElicitationQuestions(params) },
                    raw: {
                      source: "acp.jsonrpc",
                      method: "elicitation/create",
                      payload: params,
                    },
                  });
                  const resolved = yield* Deferred.await(resolution);
                  const resolvedAnswers = resolved._tag === "answered" ? resolved.answers : {};
                  yield* offerRuntimeEvent({
                    type: "user-input.resolved",
                    ...(yield* makeEventStamp()),
                    provider: PROVIDER,
                    threadId: input.threadId,
                    turnId: registered.callbackTurnId,
                    requestId: runtimeRequestId,
                    payload: { answers: resolvedAnswers },
                  });
                  return resolved._tag === "answered"
                    ? {
                        action: {
                          action: "accept" as const,
                          content: elicitationContent(resolved.answers),
                        },
                      }
                    : {
                        action: { action: "cancel" as const },
                      };
                }),
              ),
            );
            yield* acp.handleRequestPermission((params) =>
              mapCallbackFailure(
                Effect.gen(function* () {
                  yield* logNative(
                    input.threadId,
                    "session/request_permission",
                    params,
                    "acp.jsonrpc",
                  );
                  const callbackCtx = ctx;
                  const activeCallbackTurnId = callbackCtx?.activeTurnId;
                  if (
                    !callbackCtx ||
                    sessions.get(input.threadId) !== callbackCtx ||
                    callbackCtx.stopped ||
                    activeCallbackTurnId === undefined ||
                    callbackCtx.cancellationRequestedTurnIds.has(activeCallbackTurnId) ||
                    callbackCtx.interruptedTurnIds.has(activeCallbackTurnId)
                  ) {
                    return {
                      outcome: { outcome: "cancelled" as const },
                    };
                  }
                  if (input.runtimeMode === "full-access" && !callbackCtx.activeTurnHasPlanPrompt) {
                    const autoApprovedOptionId = selectAutoApprovedPermissionOption(params);
                    if (autoApprovedOptionId !== undefined) {
                      return {
                        outcome: {
                          outcome: "selected" as const,
                          optionId: autoApprovedOptionId,
                        },
                      };
                    }
                  }
                  const permissionRequest = parsePermissionRequest(params);
                  const requestId = ApprovalRequestId.make(yield* randomUUIDv4);
                  const runtimeRequestId = RuntimeRequestId.make(requestId);
                  const decision = yield* Deferred.make<ProviderApprovalDecision>();
                  const registered = yield* Effect.sync(() => {
                    const liveCtx = sessions.get(input.threadId);
                    const callbackTurnId = callbackCtx.activeTurnId;
                    if (
                      liveCtx !== callbackCtx ||
                      callbackCtx.stopped ||
                      callbackTurnId === undefined ||
                      callbackCtx.cancellationRequestedTurnIds.has(callbackTurnId) ||
                      callbackCtx.interruptedTurnIds.has(callbackTurnId)
                    ) {
                      return undefined;
                    }
                    pendingApprovals.set(requestId, {
                      decision,
                      kind: permissionRequest.kind,
                    });
                    return { callbackTurnId };
                  });
                  if (!registered) {
                    return {
                      outcome: { outcome: "cancelled" as const },
                    };
                  }
                  yield* offerRuntimeEvent(
                    makeAcpRequestOpenedEvent({
                      stamp: yield* makeEventStamp(),
                      provider: PROVIDER,
                      threadId: input.threadId,
                      turnId: registered.callbackTurnId,
                      requestId: runtimeRequestId,
                      permissionRequest,
                      detail:
                        permissionRequest.detail ??
                        encodeJsonStringForDiagnostics(params)?.slice(0, 2000) ??
                        "[unserializable params]",
                      args: params,
                      source: "acp.jsonrpc",
                      method: "session/request_permission",
                      rawPayload: params,
                    }),
                  );
                  const resolved = yield* Deferred.await(decision);
                  yield* offerRuntimeEvent(
                    makeAcpRequestResolvedEvent({
                      stamp: yield* makeEventStamp(),
                      provider: PROVIDER,
                      threadId: input.threadId,
                      turnId: registered.callbackTurnId,
                      requestId: runtimeRequestId,
                      permissionRequest,
                      decision: resolved,
                    }),
                  );
                  const selectedOptionId =
                    resolved === "cancel" ? undefined : selectPermissionOptionId(params, resolved);
                  return {
                    outcome: selectedOptionId
                      ? {
                          outcome: "selected" as const,
                          optionId: selectedOptionId,
                        }
                      : ({ outcome: "cancelled" } as const),
                  };
                }),
              ),
            );
            return yield* acp.start();
          }).pipe(
            Effect.mapError((error) =>
              mapAcpToAdapterError(PROVIDER, input.threadId, "session/start", error),
            ),
          );

          yield* applyRequestedSessionConfiguration({
            runtime: acp,
            runtimeMode: input.runtimeMode,
            interactionMode: undefined,
            modelSelection: devinModelSelection,
            mapError: ({ cause, method }) =>
              mapAcpToAdapterError(PROVIDER, input.threadId, method, cause),
            makeMissingModeError: (detail) =>
              new ProviderAdapterRequestError({
                provider: PROVIDER,
                method: "session/set_mode",
                detail,
              }),
          });

          const now = yield* nowIso;
          const session: ProviderSession = {
            provider: PROVIDER,
            providerInstanceId: boundInstanceId,
            status: "ready",
            runtimeMode: input.runtimeMode,
            cwd,
            model: devinModelSelection?.model,
            threadId: input.threadId,
            resumeCursor: {
              schemaVersion: DEVIN_RESUME_VERSION,
              sessionId: started.sessionId,
            },
            createdAt: now,
            updatedAt: now,
          };

          ctx = {
            threadId: input.threadId,
            session,
            scope: sessionScope,
            acp,
            notificationFiber: undefined,
            pendingApprovals,
            pendingUserInputs,
            interruptedTurnIds: new Set(),
            cancellationRequestedTurnIds: new Set(),
            cancellationStartedTurnIds: new Set(),
            promptHandles: new Set(),
            stoppedSignal,
            turns: [],
            lastPlanFingerprint: undefined,
            activeTurnId: undefined,
            activeTurnStarted: false,
            activeTurnHasPlanPrompt: false,
            promptsInFlight: 0,
            stopped: false,
          };

          const nf = yield* Stream.runDrain(
            Stream.mapEffect(acp.getEvents(), (event) =>
              Effect.gen(function* () {
                if (event._tag === "EventStreamBarrier") {
                  yield* Deferred.succeed(event.acknowledge, undefined);
                  return;
                }
                if (event._tag === "ModeChanged") {
                  return;
                }
                const notificationTurnId = ctx.activeTurnId;
                if (
                  notificationTurnId === undefined ||
                  ctx.interruptedTurnIds.has(notificationTurnId)
                ) {
                  return;
                }
                switch (event._tag) {
                  case "AssistantItemStarted":
                    yield* offerRuntimeEvent(
                      makeAcpAssistantItemEvent({
                        stamp: yield* makeEventStamp(),
                        provider: PROVIDER,
                        threadId: ctx.threadId,
                        turnId: notificationTurnId,
                        itemId: event.itemId,
                        lifecycle: "item.started",
                      }),
                    );
                    return;
                  case "AssistantItemCompleted":
                    yield* offerRuntimeEvent(
                      makeAcpAssistantItemEvent({
                        stamp: yield* makeEventStamp(),
                        provider: PROVIDER,
                        threadId: ctx.threadId,
                        turnId: notificationTurnId,
                        itemId: event.itemId,
                        lifecycle: "item.completed",
                      }),
                    );
                    return;
                  case "PlanUpdated":
                    yield* logNative(
                      ctx.threadId,
                      "session/update",
                      event.rawPayload,
                      "acp.jsonrpc",
                    );
                    yield* emitPlanUpdate(
                      ctx,
                      notificationTurnId,
                      event.payload,
                      event.rawPayload,
                      "acp.jsonrpc",
                      "session/update",
                    );
                    return;
                  case "ToolCallUpdated":
                    yield* logNative(
                      ctx.threadId,
                      "session/update",
                      event.rawPayload,
                      "acp.jsonrpc",
                    );
                    yield* offerRuntimeEvent(
                      makeAcpToolCallEvent({
                        stamp: yield* makeEventStamp(),
                        provider: PROVIDER,
                        threadId: ctx.threadId,
                        turnId: notificationTurnId,
                        toolCall: event.toolCall,
                        rawPayload: event.rawPayload,
                      }),
                    );
                    return;
                  case "ContentDelta":
                    yield* logNative(
                      ctx.threadId,
                      "session/update",
                      event.rawPayload,
                      "acp.jsonrpc",
                    );
                    yield* offerRuntimeEvent(
                      makeAcpContentDeltaEvent({
                        stamp: yield* makeEventStamp(),
                        provider: PROVIDER,
                        threadId: ctx.threadId,
                        turnId: notificationTurnId,
                        ...(event.itemId ? { itemId: event.itemId } : {}),
                        streamKind: event.streamKind,
                        text: event.text,
                        rawPayload: event.rawPayload,
                      }),
                    );
                    return;
                  case "TokenUsageUpdated":
                    yield* logNative(
                      ctx.threadId,
                      "session/update",
                      event.rawPayload,
                      "acp.jsonrpc",
                    );
                    yield* offerRuntimeEvent(
                      makeAcpTokenUsageUpdatedEvent({
                        stamp: yield* makeEventStamp(),
                        provider: PROVIDER,
                        threadId: ctx.threadId,
                        turnId: notificationTurnId,
                        usage: event.usage,
                        rawPayload: event.rawPayload,
                      }),
                    );
                    return;
                }
              }),
            ),
          ).pipe(
            Effect.catch((cause) =>
              Effect.logError("Failed to process Devin runtime notification.", { cause }),
            ),
            Effect.forkIn(sessionScope),
          );

          ctx.notificationFiber = nf;
          sessions.set(input.threadId, ctx);
          sessionScopeTransferred = true;

          yield* offerRuntimeEvent({
            type: "session.started",
            ...(yield* makeEventStamp()),
            provider: PROVIDER,
            threadId: input.threadId,
            payload: { resume: started.initializeResult },
          });
          yield* offerRuntimeEvent({
            type: "session.state.changed",
            ...(yield* makeEventStamp()),
            provider: PROVIDER,
            threadId: input.threadId,
            payload: { state: "ready", reason: "Devin ACP session ready" },
          });
          yield* offerRuntimeEvent({
            type: "thread.started",
            ...(yield* makeEventStamp()),
            provider: PROVIDER,
            threadId: input.threadId,
            payload: { providerThreadId: started.sessionId },
          });

          return session;
        }).pipe(Effect.scoped),
      );

    const sendTurn: DevinAdapterShape["sendTurn"] = (input) =>
      Effect.suspend(() => {
        let interruptionTarget:
          | {
              readonly ctx: DevinSessionContext;
              readonly turnId: TurnId;
            }
          | undefined;
        let prepared:
          | {
              readonly ctx: DevinSessionContext;
              readonly promptParts: Array<EffectAcpSchema.ContentBlock>;
              readonly resolvedModel: string | undefined;
              readonly turnId: TurnId;
              readonly promptHandle: DevinPromptHandle;
            }
          | undefined;
        let promptSettled = false;
        let promptFailureMessage = "Devin prompt request failed.";

        const settleNativePromptResult = (
          preparedPrompt: NonNullable<typeof prepared>,
          result: EffectAcpSchema.PromptResponse,
        ) =>
          Effect.gen(function* () {
            yield* drainContextEvents(preparedPrompt.ctx);
            return yield* withThreadLock(
              input.threadId,
              Effect.gen(function* () {
                const liveCtx = sessions.get(input.threadId);
                if (liveCtx !== preparedPrompt.ctx || liveCtx.stopped) {
                  return yield* new ProviderAdapterRequestError({
                    provider: PROVIDER,
                    method: "session/prompt",
                    detail: "Devin session changed before the turn completed.",
                  });
                }
                return yield* settleCompletedPromptHandleLocked(
                  liveCtx,
                  preparedPrompt.promptHandle,
                  result,
                );
              }),
            );
          });

        const handleExternalInterruption = Effect.suspend(() => {
          promptSettled = true;
          const target = interruptionTarget;
          if (!target) {
            return Effect.void;
          }
          target.ctx.cancellationRequestedTurnIds.add(target.turnId);
          // Interruption can arrive while prompt preparation still owns the
          // thread semaphore. Schedule cancellation in the adapter scope so
          // this finalizer can unwind and release that permit before the
          // cancellation transaction acquires it.
          return cancelTurn(target.ctx, target.turnId).pipe(
            Effect.forkIn(adapterScope),
            Effect.asVoid,
          );
        });

        const program = Effect.gen(function* () {
          prepared = yield* withThreadLock(
            input.threadId,
            Effect.gen(function* () {
              const ctx = yield* requireSession(input.threadId);
              const steeringTurnId = ctx.promptsInFlight > 0 ? ctx.activeTurnId : undefined;
              const turnId = steeringTurnId ?? TurnId.make(yield* randomUUIDv4);
              ctx.promptsInFlight += 1;
              ctx.activeTurnId = turnId;
              if (steeringTurnId === undefined) {
                ctx.activeTurnStarted = false;
              }
              ctx.activeTurnHasPlanPrompt =
                ctx.activeTurnHasPlanPrompt || input.interactionMode === "plan";
              ctx.session = {
                ...ctx.session,
                status: steeringTurnId === undefined ? "connecting" : "running",
                activeTurnId: turnId,
                updatedAt: yield* nowIso,
              };
              interruptionTarget = { ctx, turnId };

              return yield* Effect.gen(function* () {
                const turnModelSelection =
                  input.modelSelection?.instanceId === boundInstanceId
                    ? input.modelSelection
                    : undefined;
                const model = turnModelSelection?.model ?? ctx.session.model;
                const resolvedModel = resolveDevinModelId(model);
                yield* applyRequestedSessionConfiguration({
                  runtime: ctx.acp,
                  runtimeMode: ctx.session.runtimeMode,
                  interactionMode: input.interactionMode,
                  modelSelection:
                    model === undefined
                      ? undefined
                      : {
                          model,
                        },
                  mapError: ({ cause, method }) =>
                    mapAcpToAdapterError(PROVIDER, input.threadId, method, cause),
                  makeMissingModeError: (detail) =>
                    new ProviderAdapterRequestError({
                      provider: PROVIDER,
                      method: "session/set_mode",
                      detail,
                    }),
                });
                const promptParts: Array<EffectAcpSchema.ContentBlock> = [];
                if (input.input?.trim()) {
                  promptParts.push({ type: "text", text: input.input.trim() });
                }
                if (input.attachments && input.attachments.length > 0) {
                  for (const attachment of input.attachments) {
                    const attachmentPath = resolveAttachmentPath({
                      attachmentsDir: serverConfig.attachmentsDir,
                      attachment,
                    });
                    if (!attachmentPath) {
                      return yield* new ProviderAdapterRequestError({
                        provider: PROVIDER,
                        method: "session/prompt",
                        detail: `Invalid attachment id '${attachment.id}'.`,
                      });
                    }
                    const bytes = yield* fileSystem.readFile(attachmentPath).pipe(
                      Effect.mapError(
                        (cause) =>
                          new ProviderAdapterRequestError({
                            provider: PROVIDER,
                            method: "session/prompt",
                            detail: cause.message,
                            cause,
                          }),
                      ),
                    );
                    promptParts.push({
                      type: "image",
                      data: Buffer.from(bytes).toString("base64"),
                      mimeType: attachment.mimeType,
                    });
                  }
                }

                if (promptParts.length === 0) {
                  return yield* new ProviderAdapterValidationError({
                    provider: PROVIDER,
                    operation: "sendTurn",
                    issue: "Turn requires non-empty text or attachments.",
                  });
                }
                if (
                  ctx.cancellationRequestedTurnIds.has(turnId) ||
                  ctx.interruptedTurnIds.has(turnId)
                ) {
                  return yield* new ProviderAdapterRequestError({
                    provider: PROVIDER,
                    method: "session/prompt",
                    detail: "Devin prompt was interrupted during preparation.",
                  });
                }

                if (steeringTurnId === undefined) {
                  ctx.lastPlanFingerprint = undefined;
                }
                ctx.session = {
                  ...ctx.session,
                  status: "running",
                  activeTurnId: turnId,
                  updatedAt: yield* nowIso,
                };
                if (steeringTurnId === undefined) {
                  yield* Effect.uninterruptible(
                    Effect.gen(function* () {
                      yield* offerRuntimeEvent({
                        type: "turn.started",
                        ...(yield* makeEventStamp()),
                        provider: PROVIDER,
                        threadId: input.threadId,
                        turnId,
                        payload: { model: resolvedModel },
                      });
                      ctx.activeTurnStarted = true;
                    }),
                  );
                }
                yield* options?.onBeforePromptSubmission?.(input.threadId, turnId) ?? Effect.void;

                if (
                  ctx.cancellationRequestedTurnIds.has(turnId) ||
                  ctx.interruptedTurnIds.has(turnId)
                ) {
                  return yield* new ProviderAdapterRequestError({
                    provider: PROVIDER,
                    method: "session/prompt",
                    detail: "Devin prompt was interrupted before submission.",
                  });
                }
                const submitted = yield* Deferred.make<void>();
                const promptHandle = yield* Effect.uninterruptible(
                  Effect.gen(function* () {
                    const promptFiber = yield* ctx.acp
                      .prompt({ prompt: promptParts }, { submitted })
                      .pipe(Effect.forkIn(ctx.scope));
                    const handle = {
                      turnId,
                      promptParts,
                      resolvedModel,
                      submitted,
                      fiber: promptFiber,
                    };
                    ctx.promptHandles.add(handle);
                    return handle;
                  }),
                );
                yield* options?.onPromptHandleRegistered?.(input.threadId, turnId) ?? Effect.void;
                return { ctx, promptParts, resolvedModel, turnId, promptHandle };
              }).pipe(
                Effect.tapError(() => {
                  const cancelled =
                    ctx.cancellationRequestedTurnIds.has(turnId) ||
                    ctx.interruptedTurnIds.has(turnId);
                  return settlePromptInFlight(
                    ctx,
                    turnId,
                    cancelled
                      ? { state: "cancelled", stopReason: "cancelled" }
                      : {
                          state: "failed",
                          errorMessage: "Devin prompt preparation failed.",
                        },
                    { emitTurnCompletion: ctx.activeTurnStarted },
                  ).pipe(
                    Effect.tap(() =>
                      Effect.sync(() => {
                        promptSettled = true;
                      }),
                    ),
                  );
                }),
              );
            }),
          );

          const result = yield* Fiber.join(prepared.promptHandle.fiber).pipe(
            Effect.catchCause((cause) =>
              Cause.hasInterruptsOnly(cause)
                ? Effect.succeed({
                    stopReason: "cancelled" as const,
                  })
                : Effect.failCause(cause),
            ),
            Effect.mapError((error) =>
              mapAcpToAdapterError(PROVIDER, input.threadId, "session/prompt", error),
            ),
            Effect.tapError((error) =>
              Effect.sync(() => {
                promptFailureMessage = error.message;
              }),
            ),
          );
          yield* options?.onPromptResult?.(input.threadId, prepared.turnId) ?? Effect.void;
          const receipt = yield* settleNativePromptResult(prepared, result);
          promptSettled = true;
          return receipt;
        });

        return program.pipe(
          Effect.onInterrupt(() => handleExternalInterruption),
          Effect.ensuring(
            Effect.gen(function* () {
              if (promptSettled || !interruptionTarget) {
                return;
              }
              const { ctx, turnId } = interruptionTarget;
              yield* drainContextEvents(ctx);
              yield* withThreadLock(
                input.threadId,
                Effect.gen(function* () {
                  if (prepared) {
                    yield* settleFailedPromptHandleLocked(
                      ctx,
                      prepared.promptHandle,
                      promptFailureMessage,
                    );
                    return;
                  }
                  yield* settlePromptInFlight(ctx, turnId, {
                    state: "failed",
                    errorMessage: promptFailureMessage,
                  });
                }),
              );
            }).pipe(Effect.catch(() => Effect.void)),
          ),
        );
      });

    const interruptTurn: DevinAdapterShape["interruptTurn"] = (threadId, turnId) =>
      Effect.gen(function* () {
        const observed = yield* Effect.sync(() => {
          const ctx = sessions.get(threadId);
          if (!ctx || ctx.stopped) {
            return undefined;
          }
          const activeTurnId = ctx.activeTurnId ?? ctx.session.activeTurnId;
          if (turnId !== undefined && activeTurnId !== turnId) {
            return { _tag: "Ignore" as const };
          }
          const interruptedTurnId = turnId ?? activeTurnId;
          if (interruptedTurnId === undefined) {
            return { _tag: "Ignore" as const };
          }
          ctx.cancellationRequestedTurnIds.add(interruptedTurnId);
          return { _tag: "Proceed" as const, ctx, interruptedTurnId };
        });
        if (observed === undefined) {
          yield* requireSession(threadId);
          return;
        }
        if (observed._tag === "Ignore") {
          return;
        }
        yield* cancelTurn(observed.ctx, observed.interruptedTurnId);
      });

    const respondToRequest: DevinAdapterShape["respondToRequest"] = (
      threadId,
      requestId,
      decision,
    ) =>
      withThreadLock(
        threadId,
        Effect.uninterruptible(
          Effect.gen(function* () {
            const ctx = yield* requireSession(threadId);
            const pending = claimPending(ctx.pendingApprovals, requestId);
            if (!pending) {
              return yield* new ProviderAdapterRequestError({
                provider: PROVIDER,
                method: "session/request_permission",
                detail: `Unknown or already resolved pending approval request: ${requestId}`,
              });
            }
            yield* Deferred.succeed(pending.decision, decision);
          }),
        ),
      );

    const respondToUserInput: DevinAdapterShape["respondToUserInput"] = (
      threadId,
      requestId,
      answers,
    ) =>
      withThreadLock(
        threadId,
        Effect.uninterruptible(
          Effect.gen(function* () {
            const ctx = yield* requireSession(threadId);
            const pending = claimPending(ctx.pendingUserInputs, requestId);
            if (!pending) {
              return yield* new ProviderAdapterRequestError({
                provider: PROVIDER,
                method: "elicitation/create",
                detail: `Unknown or already resolved pending user-input request: ${requestId}`,
              });
            }
            yield* Deferred.succeed(pending.resolution, {
              _tag: "answered",
              answers: coerceDevinElicitationAnswers(pending.requestedSchema, answers),
            });
          }),
        ),
      );

    const readThread: DevinAdapterShape["readThread"] = (threadId) =>
      Effect.gen(function* () {
        const ctx = yield* requireSession(threadId);
        return { threadId, turns: ctx.turns };
      });

    const rollbackThread: DevinAdapterShape["rollbackThread"] = (threadId, numTurns) =>
      Effect.gen(function* () {
        yield* requireSession(threadId);
        if (!Number.isInteger(numTurns) || numTurns < 1) {
          return yield* new ProviderAdapterValidationError({
            provider: PROVIDER,
            operation: "rollbackThread",
            issue: "numTurns must be an integer >= 1.",
          });
        }
        return yield* new ProviderAdapterRequestError({
          provider: PROVIDER,
          method: "thread/rollback",
          detail: "Devin ACP sessions do not support provider-side rollback yet.",
        });
      });

    const stopSession: DevinAdapterShape["stopSession"] = (threadId) =>
      withThreadLock(
        threadId,
        Effect.gen(function* () {
          const ctx = yield* requireSession(threadId);
          yield* stopSessionInternal(ctx);
        }),
      );

    const listSessions: DevinAdapterShape["listSessions"] = () =>
      Effect.sync(() => Array.from(sessions.values(), (c) => ({ ...c.session })));

    const hasSession: DevinAdapterShape["hasSession"] = (threadId) =>
      Effect.sync(() => {
        const c = sessions.get(threadId);
        return c !== undefined && !c.stopped;
      });

    const stopAll: DevinAdapterShape["stopAll"] = () =>
      Effect.forEach(sessions.values(), (ctx) => stopSessionInternal(ctx), {
        discard: true,
      });

    yield* Effect.addFinalizer(() =>
      Effect.forEach(sessions.values(), (ctx) => stopSessionInternal(ctx), {
        discard: true,
      }).pipe(
        Effect.catch((cause) =>
          Effect.logError("Failed to emit Devin session shutdown event.", { cause }),
        ),
        Effect.tap(() => PubSub.shutdown(runtimeEventPubSub)),
        Effect.tap(() => managedNativeEventLogger?.close() ?? Effect.void),
      ),
    );

    const streamEvents = Stream.fromPubSub(runtimeEventPubSub);

    return {
      provider: PROVIDER,
      capabilities: { sessionModelSwitch: "in-session" },
      startSession,
      sendTurn,
      interruptTurn,
      readThread,
      rollbackThread,
      respondToRequest,
      respondToUserInput,
      stopSession,
      listSessions,
      hasSession,
      stopAll,
      streamEvents,
    } satisfies DevinAdapterShape;
  });
}
