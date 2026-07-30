import { type DevinSettings, type ModelSelection, TextGenerationError } from "@t3tools/contracts";
import { sanitizeBranchFragment, sanitizeFeatureBranchName } from "@t3tools/shared/git";
import { extractJsonObject } from "@t3tools/shared/schemaJson";
import { resolveSpawnCommand } from "@t3tools/shared/shell";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import { ChildProcess, ChildProcessSpawner } from "effect/unstable/process";

import * as TextGeneration from "./TextGeneration.ts";
import {
  buildBranchNamePrompt,
  buildCommitMessagePrompt,
  buildPrContentPrompt,
  buildThreadTitlePrompt,
} from "./TextGenerationPrompts.ts";
import {
  normalizeCliError,
  sanitizeCommitSubject,
  sanitizePrTitle,
  sanitizeThreadTitle,
} from "./TextGenerationUtils.ts";

const DEVIN_TIMEOUT_MS = 180_000;
const DEVIN_TEXT_GENERATION_AGENT_CONFIG = '{"allowed_tools":[]}\n';
const DEVIN_TEXT_GENERATION_CLI_CONFIG =
  '{"auto_update":false,"subagents_enabled":false,"read_config_from":{"agents_standard":false,"cursor":false,"windsurf":false,"claude":false,"copilot":false,"opencode":false,"vscode":false,"zed":false}}\n';

type DevinTextGenerationOperation =
  | "generateCommitMessage"
  | "generatePrContent"
  | "generateBranchName"
  | "generateThreadTitle";

export const makeDevinTextGeneration = Effect.fn("makeDevinTextGeneration")(function* (
  devinSettings: DevinSettings,
  environment: NodeJS.ProcessEnv = process.env,
) {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const commandSpawner = yield* ChildProcessSpawner.ChildProcessSpawner;

  const readStreamAsString = <E>(
    operation: DevinTextGenerationOperation,
    stream: Stream.Stream<Uint8Array, E>,
  ): Effect.Effect<string, TextGenerationError> =>
    stream.pipe(
      Stream.decodeText(),
      Stream.runFold(
        () => "",
        (acc, chunk) => acc + chunk,
      ),
      Effect.mapError((cause) =>
        normalizeCliError("devin", operation, cause, "Failed to collect Devin CLI output."),
      ),
    );

  const prepareIsolatedWorkspace = (
    operation: DevinTextGenerationOperation,
    prompt: string,
  ): Effect.Effect<
    {
      readonly directory: string;
      readonly promptPath: string;
      readonly agentConfigPath: string;
      readonly cliConfigPath: string;
    },
    TextGenerationError,
    Scope.Scope
  > =>
    fileSystem
      .makeTempDirectoryScoped({
        prefix: `t3code-devin-generation-${process.pid}-`,
      })
      .pipe(
        Effect.flatMap((directory) => {
          const promptPath = path.join(directory, "prompt.txt");
          const agentConfigPath = path.join(directory, "agent-config.json");
          const cliConfigPath = path.join(directory, "config.json");
          return Effect.all(
            [
              fileSystem.writeFileString(promptPath, prompt),
              fileSystem.writeFileString(agentConfigPath, DEVIN_TEXT_GENERATION_AGENT_CONFIG),
              fileSystem.writeFileString(cliConfigPath, DEVIN_TEXT_GENERATION_CLI_CONFIG),
            ],
            { discard: true },
          ).pipe(
            Effect.as({
              directory,
              promptPath,
              agentConfigPath,
              cliConfigPath,
            }),
          );
        }),
        Effect.mapError(
          (cause) =>
            new TextGenerationError({
              operation,
              detail: "Failed to prepare the isolated Devin generation workspace.",
              cause,
            }),
        ),
      );

  const runDevinJsonUnscoped = Effect.fn("runDevinJson")(function* <S extends Schema.Top>({
    operation,
    prompt,
    outputSchema,
    modelSelection,
  }: {
    operation: DevinTextGenerationOperation;
    prompt: string;
    outputSchema: S;
    modelSelection: ModelSelection;
  }): Effect.fn.Return<S["Type"], TextGenerationError, S["DecodingServices"]> {
    const workspace = yield* prepareIsolatedWorkspace(operation, prompt);
    const binaryPath = devinSettings.binaryPath || "devin";
    const spawnCommand = yield* resolveSpawnCommand(
      binaryPath,
      [
        "--config",
        workspace.cliConfigPath,
        "--model",
        modelSelection.model,
        "--permission-mode",
        "auto",
        "--respect-workspace-trust",
        "false",
        "--agent-config",
        workspace.agentConfigPath,
        "--prompt-file",
        workspace.promptPath,
        "-p",
      ],
      { env: environment },
    );
    const command = ChildProcess.make(spawnCommand.command, spawnCommand.args, {
      cwd: workspace.directory,
      env: environment,
      shell: spawnCommand.shell,
    });

    const child = yield* commandSpawner
      .spawn(command)
      .pipe(
        Effect.mapError((cause) =>
          normalizeCliError("devin", operation, cause, "Failed to spawn Devin CLI."),
        ),
      );

    const [stdout, stderr, exitCode] = yield* Effect.all(
      [
        readStreamAsString(operation, child.stdout),
        readStreamAsString(operation, child.stderr),
        child.exitCode.pipe(
          Effect.map(Number),
          Effect.mapError((cause) =>
            normalizeCliError("devin", operation, cause, "Failed to read Devin CLI exit code."),
          ),
        ),
      ],
      { concurrency: "unbounded" },
    );

    if (exitCode !== 0) {
      const detail = stderr.trim() || stdout.trim();
      return yield* new TextGenerationError({
        operation,
        detail:
          detail.length > 0
            ? `Devin CLI command failed: ${detail}`
            : `Devin CLI command failed with code ${exitCode}.`,
      });
    }

    const extracted = extractJsonObject(stdout);
    if (!extracted.trim()) {
      return yield* new TextGenerationError({
        operation,
        detail: "Devin CLI returned empty output.",
      });
    }

    return yield* Schema.decodeEffect(Schema.fromJsonString(outputSchema))(extracted).pipe(
      Effect.catchTags({
        SchemaError: (cause) =>
          Effect.fail(
            new TextGenerationError({
              operation,
              detail: "Devin CLI returned invalid structured output.",
              cause,
            }),
          ),
      }),
    );
  });

  const runDevinJson = <S extends Schema.Top>(input: {
    operation: DevinTextGenerationOperation;
    prompt: string;
    outputSchema: S;
    modelSelection: ModelSelection;
  }): Effect.Effect<S["Type"], TextGenerationError, S["DecodingServices"]> =>
    runDevinJsonUnscoped(input).pipe(
      Effect.scoped,
      Effect.timeoutOption(DEVIN_TIMEOUT_MS),
      Effect.flatMap(
        Option.match({
          onNone: () =>
            Effect.fail(
              new TextGenerationError({
                operation: input.operation,
                detail: "Devin CLI request timed out.",
              }),
            ),
          onSome: Effect.succeed,
        }),
      ),
    );

  const generateCommitMessage: TextGeneration.TextGeneration["Service"]["generateCommitMessage"] =
    Effect.fn("DevinTextGeneration.generateCommitMessage")(function* (input) {
      const { prompt, outputSchema } = buildCommitMessagePrompt({
        branch: input.branch,
        stagedSummary: input.stagedSummary,
        stagedPatch: input.stagedPatch,
        includeBranch: input.includeBranch === true,
        policy: input.policy,
      });
      const generated = yield* runDevinJson({
        operation: "generateCommitMessage",
        prompt,
        outputSchema,
        modelSelection: input.modelSelection,
      });
      return {
        subject: sanitizeCommitSubject(generated.subject),
        body: generated.body.trim(),
        ...("branch" in generated && typeof generated.branch === "string"
          ? { branch: sanitizeFeatureBranchName(generated.branch) }
          : {}),
      };
    });

  const generatePrContent: TextGeneration.TextGeneration["Service"]["generatePrContent"] =
    Effect.fn("DevinTextGeneration.generatePrContent")(function* (input) {
      const { prompt, outputSchema } = buildPrContentPrompt({
        baseBranch: input.baseBranch,
        headBranch: input.headBranch,
        commitSummary: input.commitSummary,
        diffSummary: input.diffSummary,
        diffPatch: input.diffPatch,
        policy: input.policy,
        changeRequestTemplate: input.changeRequestTemplate,
      });
      const generated = yield* runDevinJson({
        operation: "generatePrContent",
        prompt,
        outputSchema,
        modelSelection: input.modelSelection,
      });
      return {
        title: sanitizePrTitle(generated.title),
        body: generated.body.trim(),
      };
    });

  const generateBranchName: TextGeneration.TextGeneration["Service"]["generateBranchName"] =
    Effect.fn("DevinTextGeneration.generateBranchName")(function* (input) {
      const { prompt, outputSchema } = buildBranchNamePrompt({
        message: input.message,
        attachments: input.attachments,
      });
      const generated = yield* runDevinJson({
        operation: "generateBranchName",
        prompt,
        outputSchema,
        modelSelection: input.modelSelection,
      });
      return {
        branch: sanitizeBranchFragment(generated.branch),
      };
    });

  const generateThreadTitle: TextGeneration.TextGeneration["Service"]["generateThreadTitle"] =
    Effect.fn("DevinTextGeneration.generateThreadTitle")(function* (input) {
      const { prompt, outputSchema } = buildThreadTitlePrompt({
        message: input.message,
        attachments: input.attachments,
      });
      const generated = yield* runDevinJson({
        operation: "generateThreadTitle",
        prompt,
        outputSchema,
        modelSelection: input.modelSelection,
      });
      return {
        title: sanitizeThreadTitle(generated.title),
      } satisfies TextGeneration.ThreadTitleGenerationResult;
    });

  return {
    generateCommitMessage,
    generatePrContent,
    generateBranchName,
    generateThreadTitle,
  } satisfies TextGeneration.TextGeneration["Service"];
});
