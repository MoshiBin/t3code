import { describe, expect, it } from "vite-plus/test";

import {
  buildDevinAcpSpawnInput,
  DEVIN_ACP_CLIENT_CAPABILITIES,
  DEVIN_ACP_CLIENT_INFO,
} from "./DevinAcpSupport.ts";

describe("DevinAcpSupport", () => {
  it("spawns the configured Devin CLI in ACP mode", () => {
    expect(
      buildDevinAcpSpawnInput(
        {
          binaryPath: "/opt/devin/bin/devin",
        },
        "/workspace",
        { DEVIN_MODEL: "swe-1-7-medium" },
      ),
    ).toEqual({
      command: "/opt/devin/bin/devin",
      args: ["acp"],
      cwd: "/workspace",
      env: { DEVIN_MODEL: "swe-1-7-medium" },
    });
  });

  it("uses Devin's required ACP host identity and advertises form elicitation", () => {
    expect(DEVIN_ACP_CLIENT_INFO).toEqual({
      name: "windsurf",
      version: "0.0.0",
    });
    expect(DEVIN_ACP_CLIENT_CAPABILITIES).toEqual({
      elicitation: {
        form: {},
      },
    });
  });
});
