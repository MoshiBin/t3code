# Devin

T3 Code runs Devin CLI through its Agent Client Protocol (ACP) mode. Install and authenticate Devin
on the machine running the T3 Code environment—not only on the phone, browser, or desktop client
used to connect to it.

## Install Devin CLI

Follow the [official Devin CLI quickstart](https://docs.devin.ai/cli), or use the command for
your platform.

macOS, Linux, or WSL:

```bash
curl -fsSL https://cli.devin.ai/install.sh | bash
```

macOS with Homebrew:

```bash
brew install --cask devin-cli
```

Windows PowerShell:

```powershell
irm https://static.devin.ai/cli/setup.ps1 | iex
```

Confirm that the executable is available:

```bash
devin --version
```

## Authenticate

Log in and verify the account:

```bash
devin auth login
devin auth status
```

On a remote or SSH-only machine where the browser flow cannot open, use:

```bash
devin auth login --force-manual-token-flow
```

Devin can also authenticate from `WINDSURF_API_KEY`. Add that variable to the Devin provider
instance in Settings and mark it sensitive rather than putting it in a global shell startup file.

## Configure T3 Code

The default Devin provider uses:

```text
Display name: Devin
Binary path: devin
```

T3 Code discovers the models available to your account from Devin CLI. If discovery is unavailable,
it falls back to `swe-1-7-medium` and `swe-1-6`. `swe-1-7-medium` is one complete model identifier;
“Medium” is not a separate reasoning-effort setting. You can add another model ID in the provider's
Models section.

Interactive threads use `devin acp`. T3 Code selects the chosen model through ACP and can use Devin
for bounded background text generation such as thread titles and source-control copy.

## Supported features

- New and resumed native Devin sessions
- In-session model selection and free-form custom model IDs
- Plan mode and all four T3 Code [permission modes](./permission-modes.md)
- Tool approvals, form questions, images, reasoning, token usage, and interruption
- Native slash commands and user-invocable skills in the command and skill pickers
- In-app preview tools when agent preview access is enabled

Devin ACP does not expose conversation rollback. Reverting a checkpoint is therefore unavailable
for Devin threads.

## Troubleshooting

If Devin is unavailable in T3 Code:

1. Run `devin auth status` on the environment host.
2. Confirm `devin acp` starts successfully.
3. In Settings, confirm the Binary path resolves to the same Devin installation.
4. Refresh the provider status.

For a self-managed installation, update the CLI with:

```bash
devin update
```
