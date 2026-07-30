import {
  type DevinSettings,
  type ModelCapabilities,
  type ServerProvider,
  type ServerProviderAuth,
  type ServerProviderModel,
  type ServerProviderSkill,
  type ServerProviderSlashCommand,
  type ServerProviderState,
} from "@t3tools/contracts";
import { createModelCapabilities } from "@t3tools/shared/model";
import { causeErrorTag } from "@t3tools/shared/observability";
import { resolveSpawnCommand } from "@t3tools/shared/shell";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import { HttpClient } from "effect/unstable/http";
import { ChildProcess, ChildProcessSpawner } from "effect/unstable/process";

import {
  buildServerProvider,
  isCommandMissingCause,
  parseGenericCliVersion,
  providerModelsFromSettings,
  spawnAndCollect,
  type CommandResult,
  type ServerProviderDraft,
} from "../providerSnapshot.ts";
import {
  enrichProviderSnapshotWithVersionAdvisory,
  type ProviderMaintenanceCapabilities,
} from "../providerMaintenance.ts";

const DEVIN_PRESENTATION = {
  displayName: "Devin",
  showInteractionModeToggle: true,
} as const;

const EMPTY_CAPABILITIES: ModelCapabilities = createModelCapabilities({
  optionDescriptors: [],
});

const DEFAULT_DEVIN_MODEL = "swe-1-7-medium";
const VERSION_PROBE_TIMEOUT_MS = 4_000;
const AUTH_PROBE_TIMEOUT_MS = 10_000;
const MODEL_DISCOVERY_TIMEOUT_MS = 15_000;
const SKILL_DISCOVERY_TIMEOUT_MS = 15_000;

const DEVIN_CORE_SLASH_COMMANDS: ReadonlyArray<ServerProviderSlashCommand> = [
  { name: "login", description: "Log in to Devin" },
  { name: "logout", description: "Log out of Devin" },
  { name: "status", description: "Show Devin status" },
  { name: "workspace", description: "Manage workspace access" },
  { name: "ask", description: "Switch to ask mode" },
  { name: "plan", description: "Switch to plan mode" },
  { name: "compact", description: "Compact the conversation context" },
  { name: "context", description: "Show context usage" },
  { name: "fast", description: "Switch to SWE-1.6 Fast" },
  { name: "loop", description: "Configure loop mode" },
  { name: "btw", description: "Ask a side question" },
  { name: "session-stats", description: "Show session statistics" },
  { name: "share", description: "Share this conversation with your team" },
  { name: "add-dir", description: "Add a workspace directory" },
  { name: "remove-dir", description: "Remove a workspace directory" },
  { name: "mcp", description: "Manage MCP servers" },
  { name: "bug", description: "Report a Devin CLI bug" },
  { name: "help", description: "Show Devin CLI help" },
];

const DEVIN_FALLBACK_MODELS: ReadonlyArray<ServerProviderModel> = [
  {
    slug: DEFAULT_DEVIN_MODEL,
    name: "SWE-1.7 Medium",
    isCustom: false,
    isDefault: true,
    capabilities: EMPTY_CAPABILITIES,
  },
  {
    slug: "swe-1-6",
    name: "SWE-1.6",
    isCustom: false,
    capabilities: EMPTY_CAPABILITIES,
  },
];

const DevinModelVariant = Schema.Struct({
  model_uid: Schema.String,
  label: Schema.String,
});

const DevinModelFamily = Schema.Struct({
  family_label: Schema.String,
  variants: Schema.Array(DevinModelVariant),
});

export const DevinModelsListResponse = Schema.Struct({
  families: Schema.Array(DevinModelFamily),
});
export type DevinModelsListResponse = typeof DevinModelsListResponse.Type;

const DevinSkillListEntry = Schema.Struct({
  name: Schema.String,
  description: Schema.String,
  triggers: Schema.Array(Schema.String),
  provider: Schema.String,
  base_dir: Schema.String,
  display_name: Schema.String,
  errors: Schema.Array(Schema.String),
});

export const DevinSkillsListResponse = Schema.Array(DevinSkillListEntry);
export type DevinSkillsListResponse = typeof DevinSkillsListResponse.Type;

const decodeDevinModelsListResponse = Schema.decodeUnknownEffect(
  Schema.fromJsonString(DevinModelsListResponse),
);
const decodeDevinSkillsListResponse = Schema.decodeUnknownEffect(
  Schema.fromJsonString(DevinSkillsListResponse),
);

function stripAnsi(text: string): string {
  // eslint-disable-next-line no-control-regex
  return text.replace(/\x1b\[[0-9;]*[A-Za-z]|\x1b\].*?\x07/g, "");
}

function extractAuthField(plain: string, key: string): string | undefined {
  const escapedKey = key.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  const match = new RegExp(`^\\s*${escapedKey}:\\s{2,}(.+)$`, "mi").exec(plain);
  const value = match?.[1]?.trim();
  return value && value.length > 0 ? value : undefined;
}

export interface DevinAuthStatusResult {
  readonly status: Exclude<ServerProviderState, "disabled">;
  readonly auth: ServerProviderAuth;
  readonly defaultModel?: string;
  readonly message?: string;
}

export function parseDevinAuthStatus(result: CommandResult): DevinAuthStatusResult {
  const plain = stripAnsi(`${result.stdout}\n${result.stderr}`);
  const lower = plain.toLowerCase();
  const defaultModel = extractAuthField(plain, "Default model");
  const unauthenticated =
    lower.includes("not logged in") ||
    lower.includes("not authenticated") ||
    lower.includes("login required") ||
    lower.includes("authentication required") ||
    lower.includes("no credentials");

  if (unauthenticated) {
    return {
      status: "error",
      auth: { status: "unauthenticated" },
      ...(defaultModel ? { defaultModel } : {}),
      message: "Devin CLI is not authenticated. Run `devin auth login` and try again.",
    };
  }

  const loginMatch = /^\s*Logged in(?:\s+\(via ([^)]+)\))?\./im.exec(plain);
  if (result.code === 0 && loginMatch) {
    const authMethod = loginMatch[1]?.trim().toLowerCase();
    const email = extractAuthField(plain, "Email");
    const apiKeyAuth = authMethod?.replace(/[\s_-]+/g, "") === "apikey";
    return {
      status: "ready",
      auth: {
        status: "authenticated",
        ...(apiKeyAuth ? { type: "apiKey", label: "Devin API Key" } : {}),
        ...(email ? { email } : {}),
      },
      ...(defaultModel ? { defaultModel } : {}),
    };
  }

  return {
    status: "warning",
    auth: { status: "unknown" },
    ...(defaultModel ? { defaultModel } : {}),
    message:
      result.code === 0
        ? "Could not determine Devin CLI authentication status."
        : "Failed to verify Devin CLI authentication status.",
  };
}

export function buildDevinDiscoveredModels(
  response: DevinModelsListResponse,
  defaultModel: string = DEFAULT_DEVIN_MODEL,
): ReadonlyArray<ServerProviderModel> {
  const seen = new Set<string>();
  const models: ServerProviderModel[] = [];

  for (const family of response.families) {
    for (const variant of family.variants) {
      const slug = variant.model_uid.trim();
      const name = variant.label.trim();
      if (!slug || !name || seen.has(slug)) {
        continue;
      }
      seen.add(slug);
      models.push({
        slug,
        name,
        isCustom: false,
        ...(slug === defaultModel ? { isDefault: true } : {}),
        capabilities: EMPTY_CAPABILITIES,
      });
    }
  }

  return models;
}

export const parseDevinModelsListOutput = (output: string, defaultModel?: string) =>
  decodeDevinModelsListResponse(output).pipe(
    Effect.map((response) => buildDevinDiscoveredModels(response, defaultModel)),
  );

export function buildDevinSlashCommands(
  skills: DevinSkillsListResponse,
): ReadonlyArray<ServerProviderSlashCommand> {
  const commands = new Map(
    DEVIN_CORE_SLASH_COMMANDS.map((command) => [command.name.toLowerCase(), command]),
  );

  for (const skill of skills) {
    if (
      skill.errors.length > 0 ||
      !skill.triggers.some((trigger) => trigger.trim().toLowerCase() === "user")
    ) {
      continue;
    }
    const name = skill.name.trim();
    if (!name) {
      continue;
    }
    const description = skill.description.trim();
    commands.set(name.toLowerCase(), {
      name,
      ...(description ? { description } : {}),
    });
  }

  return [...commands.values()];
}

export function buildDevinProviderSkills(
  skills: DevinSkillsListResponse,
): ReadonlyArray<ServerProviderSkill> {
  const discovered = new Map<string, ServerProviderSkill>();

  for (const skill of skills) {
    if (
      skill.errors.length > 0 ||
      !skill.triggers.some((trigger) => trigger.trim().toLowerCase() === "user")
    ) {
      continue;
    }
    const name = skill.name.trim();
    const path = skill.base_dir.trim();
    if (!name || !path) {
      continue;
    }
    const description = skill.description.trim();
    const displayName = skill.display_name.trim();
    discovered.set(name.toLowerCase(), {
      name,
      path,
      enabled: true,
      invocation: "slash",
      ...(description ? { description } : {}),
      ...(displayName && displayName !== name ? { displayName } : {}),
    });
  }

  return [...discovered.values()];
}

export interface DevinSkillCapabilities {
  readonly slashCommands: ReadonlyArray<ServerProviderSlashCommand>;
  readonly skills: ReadonlyArray<ServerProviderSkill>;
}

export const parseDevinSkillsListOutput = (output: string) =>
  decodeDevinSkillsListResponse(output).pipe(
    Effect.map(
      (skills): DevinSkillCapabilities => ({
        slashCommands: buildDevinSlashCommands(skills),
        skills: buildDevinProviderSkills(skills),
      }),
    ),
  );

function modelsFromSettings(
  customModels: ReadonlyArray<string>,
  builtInModels: ReadonlyArray<ServerProviderModel> = DEVIN_FALLBACK_MODELS,
): ReadonlyArray<ServerProviderModel> {
  return providerModelsFromSettings(builtInModels, customModels, EMPTY_CAPABILITIES);
}

function joinMessages(...messages: ReadonlyArray<string | undefined>): string | undefined {
  const parts = messages.flatMap((message) => {
    const trimmed = message?.trim();
    return trimmed ? [trimmed] : [];
  });
  return parts.length > 0 ? parts.join(" ") : undefined;
}

const runDevinCommand = (
  devinSettings: DevinSettings,
  args: ReadonlyArray<string>,
  environment: NodeJS.ProcessEnv = process.env,
) =>
  Effect.gen(function* () {
    const command = devinSettings.binaryPath || "devin";
    const spawnCommand = yield* resolveSpawnCommand(command, args, { env: environment });
    return yield* spawnAndCollect(
      command,
      ChildProcess.make(spawnCommand.command, spawnCommand.args, {
        env: environment,
        shell: spawnCommand.shell,
      }),
    );
  });

export function buildInitialDevinProviderSnapshot(
  devinSettings: DevinSettings,
): Effect.Effect<ServerProviderDraft> {
  return Effect.gen(function* () {
    const checkedAt = DateTime.formatIso(yield* DateTime.now);
    const models = modelsFromSettings(devinSettings.customModels);

    if (!devinSettings.enabled) {
      return buildServerProvider({
        presentation: DEVIN_PRESENTATION,
        enabled: false,
        checkedAt,
        models,
        probe: {
          installed: false,
          version: null,
          status: "warning",
          auth: { status: "unknown" },
          message: "Devin is disabled in T3 Code settings.",
        },
      });
    }

    return buildServerProvider({
      presentation: DEVIN_PRESENTATION,
      enabled: true,
      checkedAt,
      models,
      probe: {
        installed: true,
        version: null,
        status: "warning",
        auth: { status: "unknown" },
        message: "Checking Devin CLI availability...",
      },
    });
  });
}

export const checkDevinProviderStatus = Effect.fn("checkDevinProviderStatus")(function* (
  devinSettings: DevinSettings,
  environment: NodeJS.ProcessEnv = process.env,
): Effect.fn.Return<ServerProviderDraft, never, ChildProcessSpawner.ChildProcessSpawner> {
  const checkedAt = DateTime.formatIso(yield* DateTime.now);
  const fallbackModels = modelsFromSettings(devinSettings.customModels);

  if (!devinSettings.enabled) {
    return buildServerProvider({
      presentation: DEVIN_PRESENTATION,
      enabled: false,
      checkedAt,
      models: fallbackModels,
      probe: {
        installed: false,
        version: null,
        status: "warning",
        auth: { status: "unknown" },
        message: "Devin is disabled in T3 Code settings.",
      },
    });
  }

  const versionResult = yield* runDevinCommand(devinSettings, ["--version"], environment).pipe(
    Effect.timeoutOption(VERSION_PROBE_TIMEOUT_MS),
    Effect.result,
  );

  if (Result.isFailure(versionResult)) {
    const error = versionResult.failure;
    yield* Effect.logWarning("Devin CLI health check failed.", {
      errorTag: error._tag,
    });
    return buildServerProvider({
      presentation: DEVIN_PRESENTATION,
      enabled: true,
      checkedAt,
      models: fallbackModels,
      probe: {
        installed: !isCommandMissingCause(error),
        version: null,
        status: "error",
        auth: { status: "unknown" },
        message: isCommandMissingCause(error)
          ? "Devin CLI (`devin`) is not installed or not on PATH."
          : "Failed to execute Devin CLI health check.",
      },
    });
  }

  if (Option.isNone(versionResult.success)) {
    return buildServerProvider({
      presentation: DEVIN_PRESENTATION,
      enabled: true,
      checkedAt,
      models: fallbackModels,
      probe: {
        installed: true,
        version: null,
        status: "error",
        auth: { status: "unknown" },
        message: "Devin CLI is installed but timed out while running `devin --version`.",
      },
    });
  }

  const versionOutput = versionResult.success.value;
  const version = parseGenericCliVersion(`${versionOutput.stdout}\n${versionOutput.stderr}`);
  if (versionOutput.code !== 0) {
    return buildServerProvider({
      presentation: DEVIN_PRESENTATION,
      enabled: true,
      checkedAt,
      models: fallbackModels,
      probe: {
        installed: true,
        version,
        status: "error",
        auth: { status: "unknown" },
        message: "Devin CLI is installed but failed to run.",
      },
    });
  }

  const authResult = yield* runDevinCommand(devinSettings, ["auth", "status"], environment).pipe(
    Effect.timeoutOption(AUTH_PROBE_TIMEOUT_MS),
    Effect.result,
  );

  if (Result.isFailure(authResult) || Option.isNone(authResult.success)) {
    const timedOut = Result.isSuccess(authResult) && Option.isNone(authResult.success);
    if (Result.isFailure(authResult)) {
      yield* Effect.logWarning("Devin CLI authentication probe failed.", {
        errorTag: authResult.failure._tag,
      });
    }
    return buildServerProvider({
      presentation: DEVIN_PRESENTATION,
      enabled: true,
      checkedAt,
      models: fallbackModels,
      probe: {
        installed: true,
        version,
        status: "warning",
        auth: { status: "unknown" },
        message: timedOut
          ? "Devin CLI authentication check timed out."
          : "Failed to verify Devin CLI authentication status.",
      },
    });
  }

  const parsedAuth = parseDevinAuthStatus(authResult.success.value);
  if (parsedAuth.auth.status === "unauthenticated") {
    return buildServerProvider({
      presentation: DEVIN_PRESENTATION,
      enabled: true,
      checkedAt,
      models: fallbackModels,
      probe: {
        installed: true,
        version,
        status: parsedAuth.status,
        auth: parsedAuth.auth,
        ...(parsedAuth.message ? { message: parsedAuth.message } : {}),
      },
    });
  }

  const [modelsResult, slashCommandsResult] = yield* Effect.all(
    [
      runDevinCommand(devinSettings, ["models", "list", "--format", "json"], environment).pipe(
        Effect.timeoutOption(MODEL_DISCOVERY_TIMEOUT_MS),
        Effect.result,
      ),
      runDevinCommand(
        devinSettings,
        ["skills", "list", "--trigger", "user", "--json"],
        environment,
      ).pipe(Effect.timeoutOption(SKILL_DISCOVERY_TIMEOUT_MS), Effect.result),
    ],
    { concurrency: "unbounded" },
  );

  let discoveredModels: ReadonlyArray<ServerProviderModel> = [];
  let discoveryWarning: string | undefined;

  if (Result.isFailure(modelsResult)) {
    yield* Effect.logWarning("Devin CLI model discovery failed.", {
      errorTag: modelsResult.failure._tag,
    });
    discoveryWarning = "Devin CLI model discovery failed. Using fallback models.";
  } else if (Option.isNone(modelsResult.success)) {
    discoveryWarning = "Devin CLI model discovery timed out. Using fallback models.";
  } else if (modelsResult.success.value.code !== 0) {
    discoveryWarning = "Devin CLI model discovery failed. Using fallback models.";
  } else {
    const parsedModels = yield* parseDevinModelsListOutput(
      modelsResult.success.value.stdout,
      parsedAuth.defaultModel,
    ).pipe(Effect.result);
    if (Result.isFailure(parsedModels)) {
      yield* Effect.logWarning("Devin CLI returned an invalid model catalog.", {
        errorTag: parsedModels.failure._tag,
      });
      discoveryWarning = "Devin CLI returned an invalid model catalog. Using fallback models.";
    } else if (parsedModels.success.length === 0) {
      discoveryWarning = "Devin CLI returned no models. Using fallback models.";
    } else {
      discoveredModels = parsedModels.success;
    }
  }

  const models = modelsFromSettings(
    devinSettings.customModels,
    discoveredModels.length > 0 ? discoveredModels : DEVIN_FALLBACK_MODELS,
  );
  let slashCommands = DEVIN_CORE_SLASH_COMMANDS;
  let skills: ReadonlyArray<ServerProviderSkill> = [];

  if (Result.isSuccess(slashCommandsResult) && Option.isSome(slashCommandsResult.success)) {
    const commandResult = slashCommandsResult.success.value;
    if (commandResult.code === 0) {
      const parsedSlashCommands = yield* parseDevinSkillsListOutput(commandResult.stdout).pipe(
        Effect.result,
      );
      if (Result.isSuccess(parsedSlashCommands)) {
        slashCommands = parsedSlashCommands.success.slashCommands;
        skills = parsedSlashCommands.success.skills;
      } else {
        yield* Effect.logWarning("Devin CLI returned an invalid skill catalog.", {
          errorTag: parsedSlashCommands.failure._tag,
        });
      }
    }
  } else if (Result.isFailure(slashCommandsResult)) {
    yield* Effect.logWarning("Devin CLI skill discovery failed.", {
      errorTag: slashCommandsResult.failure._tag,
    });
  }
  const message = joinMessages(parsedAuth.message, discoveryWarning);

  return buildServerProvider({
    presentation: DEVIN_PRESENTATION,
    enabled: true,
    checkedAt,
    models,
    slashCommands,
    skills,
    probe: {
      installed: true,
      version,
      status: discoveryWarning && parsedAuth.status === "ready" ? "warning" : parsedAuth.status,
      auth: parsedAuth.auth,
      ...(message ? { message } : {}),
    },
  });
});

export const enrichDevinSnapshot = (input: {
  readonly snapshot: ServerProvider;
  readonly maintenanceCapabilities: ProviderMaintenanceCapabilities;
  readonly enableProviderUpdateChecks?: boolean;
  readonly publishSnapshot: (snapshot: ServerProvider) => Effect.Effect<void>;
  readonly httpClient: HttpClient.HttpClient;
}): Effect.Effect<void> =>
  enrichProviderSnapshotWithVersionAdvisory(input.snapshot, input.maintenanceCapabilities, {
    enableProviderUpdateChecks: input.enableProviderUpdateChecks,
  }).pipe(
    Effect.provideService(HttpClient.HttpClient, input.httpClient),
    Effect.flatMap(input.publishSnapshot),
    Effect.catchCause((cause) =>
      Effect.logWarning("Devin version advisory enrichment failed.", {
        errorTag: causeErrorTag(cause),
      }),
    ),
    Effect.asVoid,
  );
