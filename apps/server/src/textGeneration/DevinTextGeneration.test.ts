import * as NodeServices from "@effect/platform-node/NodeServices";
import { it } from "@effect/vitest";
import { DevinSettings, ProviderInstanceId } from "@t3tools/contracts";
import { createModelSelection } from "@t3tools/shared/model";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Schema from "effect/Schema";
import { describe, expect } from "vite-plus/test";

import * as TextGeneration from "./TextGeneration.ts";
import { makeDevinTextGeneration } from "./DevinTextGeneration.ts";

const decodeDevinSettings = Schema.decodeSync(DevinSettings);
const MODEL_SELECTION = createModelSelection(ProviderInstanceId.make("devin"), "swe-1-7-medium");

function makeFakeDevinBinary(
  directory: string,
  input: {
    readonly output: string;
    readonly promptMustContain: string;
    readonly exitCode?: number;
    readonly stderr?: string;
  },
) {
  return Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const binaryPath = `${directory}/devin`;
    yield* fileSystem.writeFileString(
      binaryPath,
      [
        "#!/bin/sh",
        'seen_model=""',
        'seen_permission=""',
        'seen_trust=""',
        'seen_agent_config=""',
        'seen_cli_config=""',
        'seen_prompt_file=""',
        'seen_print="0"',
        "while [ $# -gt 0 ]; do",
        '  case "$1" in',
        "    --model)",
        "      shift",
        '      seen_model="$1"',
        "      ;;",
        "    --permission-mode)",
        "      shift",
        '      seen_permission="$1"',
        "      ;;",
        "    --respect-workspace-trust)",
        "      shift",
        '      seen_trust="$1"',
        "      ;;",
        "    --agent-config)",
        "      shift",
        '      seen_agent_config="$1"',
        "      ;;",
        "    --config)",
        "      shift",
        '      seen_cli_config="$1"',
        "      ;;",
        "    --prompt-file)",
        "      shift",
        '      seen_prompt_file="$1"',
        "      ;;",
        "    -p)",
        '      seen_print="1"',
        "      ;;",
        "  esac",
        "  shift",
        "done",
        'if [ "$seen_model" != "swe-1-7-medium" ]; then',
        '  printf "%s\\n" "unexpected model: $seen_model" >&2',
        "  exit 10",
        "fi",
        'if [ "$seen_permission" != "auto" ]; then',
        '  printf "%s\\n" "unexpected permission mode: $seen_permission" >&2',
        "  exit 11",
        "fi",
        'if [ "$seen_trust" != "false" ]; then',
        '  printf "%s\\n" "unexpected workspace trust: $seen_trust" >&2',
        "  exit 12",
        "fi",
        'if [ ! -f "$seen_agent_config" ] || ! grep -F -- \'"allowed_tools":[]\' "$seen_agent_config" >/dev/null; then',
        '  printf "%s\\n" "missing no-tools agent config" >&2',
        "  exit 15",
        "fi",
        'if [ ! -f "$seen_cli_config" ] || [ "$(tr -d \'[:space:]\' < "$seen_cli_config")" != \'{"auto_update":false,"subagents_enabled":false,"read_config_from":{"agents_standard":false,"cursor":false,"windsurf":false,"claude":false,"copilot":false,"opencode":false,"vscode":false,"zed":false}}\' ]; then',
        '  printf "%s\\n" "missing isolated CLI config" >&2',
        "  exit 16",
        "fi",
        'case "$seen_prompt_file:$seen_agent_config:$seen_cli_config" in',
        '  "$PWD"/*:"$PWD"/*:"$PWD"/*) ;;',
        "  *)",
        '    printf "%s\\n" "generation files were not isolated from the caller workspace" >&2',
        "    exit 17",
        "    ;;",
        "esac",
        'if [ "$seen_print" != "1" ] || [ ! -f "$seen_prompt_file" ]; then',
        '  printf "%s\\n" "missing print mode or prompt file" >&2',
        "  exit 13",
        "fi",
        // @effect-diagnostics-next-line preferSchemaOverJson:off
        `if ! grep -F -- ${JSON.stringify(input.promptMustContain)} "$seen_prompt_file" >/dev/null; then`,
        '  printf "%s\\n" "prompt missing expected content" >&2',
        "  exit 14",
        "fi",
        ...(input.stderr
          ? [
              // @effect-diagnostics-next-line preferSchemaOverJson:off
              `printf "%s\\n" ${JSON.stringify(input.stderr)} >&2`,
            ]
          : []),
        "cat <<'__T3_DEVIN_OUTPUT__'",
        input.output,
        "__T3_DEVIN_OUTPUT__",
        `exit ${input.exitCode ?? 0}`,
        "",
      ].join("\n"),
    );
    yield* fileSystem.chmod(binaryPath, 0o755);
    return binaryPath;
  });
}

function withFakeDevin<A, E, R>(
  input: {
    readonly output: string;
    readonly promptMustContain: string;
    readonly exitCode?: number;
    readonly stderr?: string;
  },
  useTextGeneration: (service: TextGeneration.TextGeneration["Service"]) => Effect.Effect<A, E, R>,
) {
  return Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const directory = yield* fileSystem.makeTempDirectoryScoped({
      prefix: "t3code-devin-text-",
    });
    const binaryPath = yield* makeFakeDevinBinary(directory, input);
    const service = yield* makeDevinTextGeneration(
      decodeDevinSettings({ binaryPath }),
      process.env,
    );
    return yield* useTextGeneration(service);
  }).pipe(Effect.scoped);
}

it.effect("generates thread titles with the exact Devin model and prompt-file mode", () =>
  withFakeDevin(
    {
      output: [
        "Some harmless startup text",
        "```json",
        '{"title":"  Fix provider wiring.  "}',
        "```",
      ].join("\n"),
      promptMustContain: "Wire Devin into the provider registry",
    },
    (service) =>
      Effect.gen(function* () {
        const generated = yield* service.generateThreadTitle({
          cwd: process.cwd(),
          message: "Wire Devin into the provider registry",
          modelSelection: MODEL_SELECTION,
        });
        expect(generated).toEqual({ title: "Fix provider wiring." });
      }),
  ).pipe(Effect.provide(NodeServices.layer)),
);

it.effect("generates and sanitizes Devin commit content", () =>
  withFakeDevin(
    {
      output: JSON.stringify({
        subject: "  Add Devin provider support.  ",
        body: "\n- discover models\n- generate titles\n",
      }),
      promptMustContain: "Staged patch:",
    },
    (service) =>
      Effect.gen(function* () {
        const generated = yield* service.generateCommitMessage({
          cwd: process.cwd(),
          branch: "feature/devin",
          stagedSummary: "M provider.ts",
          stagedPatch: "diff --git a/provider.ts b/provider.ts",
          modelSelection: MODEL_SELECTION,
        });
        expect(generated).toEqual({
          subject: "Add Devin provider support",
          body: "- discover models\n- generate titles",
        });
      }),
  ).pipe(Effect.provide(NodeServices.layer)),
);

describe.runIf(process.env.T3_DEVIN_CLI_PROBE === "1")("real Devin text generation", () => {
  it.effect("generates a thread title with a free Devin model", () =>
    Effect.gen(function* () {
      const service = yield* makeDevinTextGeneration(
        decodeDevinSettings({
          binaryPath: process.env.T3_DEVIN_BINARY?.trim() || "devin",
        }),
        process.env,
      );
      const generated = yield* service.generateThreadTitle({
        cwd: process.cwd(),
        message: "Add first-class Devin CLI support to T3 Code",
        modelSelection: createModelSelection(
          ProviderInstanceId.make("devin"),
          process.env.T3_DEVIN_MODEL?.trim() || "swe-1-7-medium",
        ),
      });

      expect(generated.title.length).toBeGreaterThan(0);
      expect(generated.title.length).toBeLessThanOrEqual(80);
    }).pipe(Effect.provide(NodeServices.layer)),
  );
});
