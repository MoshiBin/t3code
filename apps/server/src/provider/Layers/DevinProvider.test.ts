import * as NodeServices from "@effect/platform-node/NodeServices";
import { it } from "@effect/vitest";
import { DevinSettings } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import { expect } from "vite-plus/test";

import {
  buildDevinDiscoveredModels,
  buildDevinProviderSkills,
  buildDevinSlashCommands,
  checkDevinProviderStatus,
  parseDevinAuthStatus,
  parseDevinModelsListOutput,
  parseDevinSkillsListOutput,
  type DevinModelsListResponse,
  type DevinSkillsListResponse,
} from "./DevinProvider.ts";

const decodeDevinSettings = Schema.decodeSync(DevinSettings);

it("parses authenticated Devin status with account metadata and the native default model", () => {
  const parsed = parseDevinAuthStatus({
    code: 0,
    stderr: "",
    stdout: [
      "Logged in (via API key).",
      "",
      "User:",
      "  Email:             developer@example.com",
      "",
      "Team settings:",
      "  Default model:     swe-1-7-medium",
    ].join("\n"),
  });

  expect(parsed).toEqual({
    status: "ready",
    auth: {
      status: "authenticated",
      type: "apiKey",
      label: "Devin API Key",
      email: "developer@example.com",
    },
    defaultModel: "swe-1-7-medium",
  });
});

it("classifies logged-out Devin status without exposing command output", () => {
  const parsed = parseDevinAuthStatus({
    code: 1,
    stderr: "Not logged in. Run `devin auth login`.",
    stdout: "",
  });

  expect(parsed.auth).toEqual({ status: "unauthenticated" });
  expect(parsed.status).toBe("error");
  expect(parsed.message).toBe(
    "Devin CLI is not authenticated. Run `devin auth login` and try again.",
  );
});

it("flattens exact Devin model variants and marks the native default", () => {
  const response: DevinModelsListResponse = {
    families: [
      {
        family_label: "SWE-1.7",
        variants: [
          { model_uid: "swe-1-7", label: "SWE-1.7 Max" },
          { model_uid: "swe-1-7-medium", label: "SWE-1.7 Medium" },
        ],
      },
      {
        family_label: "SWE-1.6",
        variants: [{ model_uid: "swe-1-6", label: "SWE-1.6" }],
      },
      {
        family_label: "SWE-1.6 Fast",
        variants: [{ model_uid: "swe-1-6-fast", label: "SWE-1.6 Fast" }],
      },
    ],
  };

  const models = buildDevinDiscoveredModels(response, "swe-1-7-medium");

  expect(models.map((model) => model.slug)).toEqual([
    "swe-1-7",
    "swe-1-7-medium",
    "swe-1-6",
    "swe-1-6-fast",
  ]);
  expect(models.find((model) => model.slug === "swe-1-7-medium")?.isDefault).toBe(true);
  expect(models.find((model) => model.slug === "swe-1-6")?.isDefault).toBeUndefined();
  expect(models.every((model) => model.capabilities?.optionDescriptors?.length === 0)).toBe(true);
});

it.effect("decodes the live Devin model-list JSON shape", () =>
  Effect.gen(function* () {
    const models = yield* parseDevinModelsListOutput(
      // @effect-diagnostics-next-line preferSchemaOverJson:off -- fixture mirrors Devin CLI output.
      JSON.stringify({
        families: [
          {
            family_label: "SWE-1.7",
            family_uid: "swe-1.7",
            slug: "swe-1.7",
            aliases: [],
            variants: [
              {
                model_uid: "swe-1-7-medium",
                label: "SWE-1.7 Medium",
                max_context_tokens: 262000,
                max_output_tokens: 128000,
                cost_tier: "Free",
                is_new: false,
                is_beta: true,
              },
            ],
          },
          {
            family_label: "SWE-1.6",
            family_uid: "swe-1.6",
            slug: "swe-1.6",
            aliases: [],
            variants: [
              {
                model_uid: "swe-1-6",
                label: "SWE-1.6",
                max_context_tokens: 200000,
                max_output_tokens: 128000,
                cost_tier: "Free",
                is_new: false,
                is_beta: false,
              },
            ],
          },
        ],
      }),
      "swe-1-7-medium",
    );

    expect(models.map((model) => model.slug)).toEqual(["swe-1-7-medium", "swe-1-6"]);
  }),
);

it.effect("rejects malformed Devin model-list JSON", () =>
  Effect.gen(function* () {
    const result = yield* Effect.exit(parseDevinModelsListOutput('{"families":"invalid"}'));
    expect(Exit.isFailure(result)).toBe(true);
  }),
);

it("combines Devin core commands with user-invocable skills", () => {
  const skills: DevinSkillsListResponse = [
    {
      name: "review-pr",
      description: "Review a pull request",
      triggers: ["user", "model"],
      provider: "Devin",
      base_dir: "/tmp/skills/review-pr",
      display_name: "Review PR",
      errors: [],
    },
    {
      name: "model-only",
      description: "Agent-only context",
      triggers: ["model"],
      provider: "Devin",
      base_dir: "/tmp/skills/model-only",
      display_name: "Model only",
      errors: [],
    },
  ];

  const commands = buildDevinSlashCommands(skills);

  expect(commands.map((command) => command.name)).toEqual([
    "login",
    "logout",
    "status",
    "workspace",
    "ask",
    "plan",
    "compact",
    "context",
    "fast",
    "loop",
    "btw",
    "session-stats",
    "share",
    "add-dir",
    "remove-dir",
    "mcp",
    "bug",
    "help",
    "review-pr",
  ]);
  expect(commands).toContainEqual({
    name: "review-pr",
    description: "Review a pull request",
  });
  expect(commands.some((command) => command.name === "model-only")).toBe(false);
});

it("maps healthy user-invocable Devin skills to slash-backed picker entries", () => {
  const skills: DevinSkillsListResponse = [
    {
      name: "review-pr",
      description: "Review a pull request",
      triggers: ["user", "model"],
      provider: "Devin",
      base_dir: "/tmp/skills/review-pr",
      display_name: "Review PR",
      errors: [],
    },
    {
      name: "broken",
      description: "Broken skill",
      triggers: ["user"],
      provider: "Devin",
      base_dir: "/tmp/skills/broken",
      display_name: "Broken",
      errors: ["missing SKILL.md"],
    },
  ];

  expect(buildDevinProviderSkills(skills)).toEqual([
    {
      name: "review-pr",
      description: "Review a pull request",
      displayName: "Review PR",
      path: "/tmp/skills/review-pr",
      enabled: true,
      invocation: "slash",
    },
  ]);
  expect(buildDevinSlashCommands(skills).some((command) => command.name === "broken")).toBe(false);
});

it.effect("decodes the native Devin skill-list JSON shape", () =>
  Effect.gen(function* () {
    const commands = yield* parseDevinSkillsListOutput(
      // @effect-diagnostics-next-line preferSchemaOverJson:off -- fixture mirrors Devin CLI output.
      JSON.stringify([
        {
          name: "feature-dev",
          description: "Develop a feature",
          triggers: ["user", "model"],
          provider: "Devin",
          base_dir: "/tmp/skills/feature-dev",
          display_name: "Feature development",
          warnings: [],
          errors: [],
        },
      ]),
    );

    expect(commands.slashCommands).toContainEqual({
      name: "feature-dev",
      description: "Develop a feature",
    });
    expect(commands.skills).toContainEqual({
      name: "feature-dev",
      description: "Develop a feature",
      displayName: "Feature development",
      path: "/tmp/skills/feature-dev",
      enabled: true,
      invocation: "slash",
    });
  }),
);

it.layer(NodeServices.layer)("checkDevinProviderStatus", (it) => {
  it.effect("runs the native version, auth, and JSON model discovery commands", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const fileSystem = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const directory = yield* fileSystem.makeTempDirectoryScoped({
          prefix: "t3code-devin-provider-",
        });
        const binaryPath = path.join(directory, "devin");
        yield* fileSystem.writeFileString(
          binaryPath,
          [
            "#!/bin/sh",
            'if [ "$1" = "--version" ] && [ "$#" = "1" ]; then',
            '  printf "%s\\n" "devin 3000.3.22 (d5152ff58)"',
            "  exit 0",
            "fi",
            'if [ "$1" = "auth" ] && [ "$2" = "status" ] && [ "$#" = "2" ]; then',
            '  printf "%s\\n" "Logged in (via API key)."',
            '  printf "%s\\n" "  Email:             developer@example.com"',
            '  printf "%s\\n" "  Default model:     swe-1-7-medium"',
            "  exit 0",
            "fi",
            'if [ "$1" = "models" ] && [ "$2" = "list" ] && [ "$3" = "--format" ] && [ "$4" = "json" ] && [ "$#" = "4" ]; then',
            "  cat <<'__T3_DEVIN_MODELS__'",
            '{"families":[{"family_label":"SWE-1.7","variants":[{"model_uid":"swe-1-7-medium","label":"SWE-1.7 Medium"}]},{"family_label":"SWE-1.6","variants":[{"model_uid":"swe-1-6","label":"SWE-1.6"}]}]}',
            "__T3_DEVIN_MODELS__",
            "  exit 0",
            "fi",
            'if [ "$1" = "skills" ] && [ "$2" = "list" ] && [ "$3" = "--trigger" ] && [ "$4" = "user" ] && [ "$5" = "--json" ] && [ "$#" = "5" ]; then',
            "  cat <<'__T3_DEVIN_SKILLS__'",
            '[{"name":"review-pr","description":"Review a pull request","triggers":["user","model"],"provider":"Devin","base_dir":"/tmp/review-pr","display_name":"Review PR","warnings":[],"errors":[]}]',
            "__T3_DEVIN_SKILLS__",
            "  exit 0",
            "fi",
            'printf "%s\\n" "unexpected command: $*" >&2',
            "exit 99",
            "",
          ].join("\n"),
        );
        yield* fileSystem.chmod(binaryPath, 0o755);

        const snapshot = yield* checkDevinProviderStatus(
          decodeDevinSettings({
            binaryPath,
            customModels: ["local-devin-model"],
          }),
        );

        expect(snapshot.status).toBe("ready");
        expect(snapshot.installed).toBe(true);
        expect(snapshot.version).toBe("3000.3.22");
        expect(snapshot.auth).toEqual({
          status: "authenticated",
          type: "apiKey",
          label: "Devin API Key",
          email: "developer@example.com",
        });
        expect(snapshot.models.map((model) => model.slug)).toEqual([
          "swe-1-7-medium",
          "swe-1-6",
          "local-devin-model",
        ]);
        expect(snapshot.models[0]?.isDefault).toBe(true);
        expect(snapshot.slashCommands).toContainEqual({
          name: "review-pr",
          description: "Review a pull request",
        });
        expect(snapshot.skills).toContainEqual({
          name: "review-pr",
          description: "Review a pull request",
          displayName: "Review PR",
          path: "/tmp/review-pr",
          enabled: true,
          invocation: "slash",
        });
      }),
    ),
  );
});
