# opencode-omp

Registers an `opencode-cli` provider in [Oh My Pi (OMP)](https://omp.dev) and delegates model calls to the local `opencode` CLI — no OpenCode login required.

Intended for the free OpenCode models such as:

- `opencode/deepseek-v4-flash-free`
- `opencode/mimo-v2.5-free`
- `opencode/nemotron-3-super-free`
- `opencode/big-pickle`

## Requirements

- [Oh My Pi (OMP)](https://omp.dev) coding agent
- [OpenCode](https://opencode.ai) 2.x installed and on PATH (the 1.x server API is not supported):

```bash
opencode --version
opencode models            # verify free `opencode/…` models are listed
```

## Install

```bash
omp plugin install github:thegeneralist01/opencode-omp
```

Then `/reload` in OMP (or restart). Pick the model with `/model` and select from the `opencode-cli` provider, or pass it directly:

```bash
omp -p --model opencode-cli/opencode/deepseek-v4-flash-free "Reply with exactly OK"
```

> **npm** (`npm:opencode-omp`) currently serves 1.0.0. Use the GitHub install path above to get 1.2.0.

## Commands

```
/opencode-omp status    version, server state, registered models
/opencode-omp models    list registered model IDs
/opencode-omp update    re-query opencode for the current free model roster
/opencode-omp test      print a smoke-test command to run manually
/opencode-omp help      usage summary
```

## Configuration

| Variable | Description |
|---|---|
| `OPENCODE_OMP_BIN` | Override the opencode executable path (default: `opencode`) |
| `OPENCODE_OMP_MODELS` | Comma- or space-separated model list to register instead of auto-discovery |

```bash
OPENCODE_OMP_MODELS="opencode/deepseek-v4-flash-free,opencode/big-pickle" omp
```

## How it works

On the first model turn the extension starts a persistent `opencode serve` subprocess in a locked-down temp directory, protected by a random password. OpenCode's own tools never run. `shell` and `read` stay in the request, because OpenCode's Zen free tier rejects any request whose tools array lacks them ([anomalyco/opencode#49723](https://github.com/anomalyco/opencode/issues/49723)), but every call to them waits for an approval the extension never gives, including calls you once set to "Allow always" in OpenCode. The server is reused across turns and shut down when the OMP session ends.

For each turn:

1. Serializes the OMP conversation context (system prompt, tools, message history) into a plain-text bridge prompt.
2. Creates a new OpenCode session for the bridge agent and the chosen model (`POST /api/session`).
3. Subscribes to the server's `/api/event` stream, then sends the prompt (`POST /api/session/:id/prompt`).
4. Streams that session's `session.text.delta` and `session.reasoning.delta` events back to OMP; the matching `*.ended` events fill in anything the deltas missed.
5. Converts `<omp_tool_call>{...}</omp_tool_call>` markers in the response into real OMP tool calls. If the model calls OpenCode's own `read` or `shell` instead, that call becomes OMP's `read` or `bash` call and the OpenCode session stops there.
6. Ends the turn when the execution succeeds. A failed or interrupted execution, a retry only the user can clear (free or budget limit), a retry more than a minute away, or a closed event stream ends it with an error. Then the OpenCode session is interrupted if still running, and deleted.

File access and edits stay under OMP's normal tool pipeline; OpenCode cannot touch your filesystem.

## Limitations

- SSE bridge, not a native HTTP provider — streaming quality depends on what the underlying model exposes through OpenCode's event layer.
- Tool calling is prompt-bridged; native providers will be more reliable for heavy tool use.
- Image input is not supported (free models are text-only).
- When the model calls OpenCode's own `read` or `shell` and the matching OMP tool is not enabled, the model gets a denial.

## Update / uninstall

```bash
omp plugin install github:thegeneralist01/opencode-omp   # update
omp plugin uninstall opencode-omp                        # remove
```
