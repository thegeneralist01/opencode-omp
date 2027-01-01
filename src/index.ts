import { spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import type { ChildProcess } from "node:child_process";
import { existsSync, readFileSync } from "node:fs";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { isAbsolute, join, relative } from "node:path";
import type { ExtensionAPI } from "@oh-my-pi/pi-coding-agent";

import { AssistantMessageEventStream } from "@oh-my-pi/pi-ai/utils/event-stream";
import {
  type Api,
  type AssistantMessage,
  type Context,
  type ImageContent,
  type Message,
  type Model,
  type SimpleStreamOptions,
  type TextContent,
  type Tool,
  type ToolCall,
} from "@oh-my-pi/pi-ai";

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

const PROVIDER_ID = "opencode-cli";
const API_ID = "opencode-cli-runner";
const AGENT_ID = "omp-model";
const VERSION: string = (() => {
  try {
    return (JSON.parse(readFileSync(new URL("../package.json", import.meta.url), "utf8")) as { version: string }).version;
  } catch {
    return "unknown";
  }
})();
const DEFAULT_CONTEXT_WINDOW = 128_000;
const DEFAULT_MAX_TOKENS = 16_384;
const DISCOVERY_TIMEOUT_MS = 8_000;
const SERVER_START_TIMEOUT_MS = 12_000;
const STDERR_LIMIT = 20_000;
/** opencode's own backoff waits seconds; a longer wait is a rate limit the turn should not sit through. */
const RETRY_WAIT_LIMIT_MS = 60_000;
/** Retries after one of these only succeed once the user changes plan, model or budget. */
const USER_ACTION_ERRORS: Record<string, true> = {
  "provider.free-limit": true,
  "provider.go-access": true,
  "provider.go-active": true,
  "provider.go-limit": true,
  "provider.budget-limit": true,
  "provider.model-budget-limit": true,
  "provider.chatgpt-limit": true,
  "provider.chatgpt-workspace-limit": true,
  "provider.quota": true,
};

const DEFAULT_FREE_MODELS = [
  "opencode/deepseek-v4-flash-free",
  "opencode/mimo-v2.5-free",
  "opencode/nemotron-3-super-free",
  "opencode/big-pickle",
];

// ---------------------------------------------------------------------------
// Named types
// ---------------------------------------------------------------------------

interface OcServer {
  url: string;
  proc: ChildProcess;
  /** The server rejects a request without its password; each spawn gets a fresh one. */
  headers: Record<string, string>;
  dir: string;
}

/** The `data` of the `/api/event` events this bridge reads; each event type fills its own fields. */
interface OcEventData {
  sessionID?: string;
  assistantMessageID?: string;
  ordinal?: number;
  delta?: string;
  text?: string;
  /** `session.retry.scheduled`: when the next attempt starts, epoch ms. */
  at?: number;
  reason?: string;
  error?: { type?: string; message?: string };
  /** `session.tool.*`: the call's id; `input.started` carries its name, `called` its parsed input. */
  id?: string;
  name?: string;
  input?: unknown;
  /** `permission.asked`: what is asked (`id` is the request's), and the tool call that asks. */
  action?: string;
  source?: { id?: string };
}

interface OcEvent {
  type: string;
  data: OcEventData;
}

/** The turn's error text for a failure or retry opencode reported on its session. */
function sessionErrorText(data: OcEventData): string {
  return `opencode: ${data.error?.message ?? data.error?.type ?? "unknown error"}`;
}

type NotifyFn = (msg: string, level?: "error" | "info" | "warning") => void;

// ---------------------------------------------------------------------------
// Module-level state
// ---------------------------------------------------------------------------

let registeredModels: string[] = [];
let lastDiscoveryTime: number | undefined;
let lastDiscoveryError: string | undefined;
let ocAgentDir: string | undefined;
let ocServer: OcServer | undefined;

// ---------------------------------------------------------------------------
// Config helpers
// ---------------------------------------------------------------------------

function opencodeBin(): string {
  return process.env.OPENCODE_OMP_BIN?.trim() || "opencode";
}

function configuredModels(): string[] | undefined {
  const raw = process.env.OPENCODE_OMP_MODELS?.trim();
  if (!raw) return undefined;
  return raw
    .split(/[\s,]+/)
    .map((part) => part.trim())
    .filter(Boolean)
    .map((model) => (model.includes("/") ? model : `opencode/${model}`));
}

function modelDisplayName(model: string): string {
  const [, id = model] = model.split(/\/(.*)/s);
  return `OpenCode ${id}`;
}

function contextWindowFor(model: string): number {
  if (model.includes("big-pickle")) return 200_000;
  return DEFAULT_CONTEXT_WINDOW;
}

function maxTokensFor(model: string): number {
  if (model.includes("big-pickle")) return 32_000;
  return DEFAULT_MAX_TOKENS;
}

// ---------------------------------------------------------------------------
// Model discovery
// ---------------------------------------------------------------------------

function runCapture(
  args: string[],
  input?: string,
  timeoutMs = DISCOVERY_TIMEOUT_MS,
): Promise<{ stdout: string; stderr: string; code: number | null }> {
  const { promise, resolve, reject } =
    Promise.withResolvers<{ stdout: string; stderr: string; code: number | null }>();

  const child = spawn(opencodeBin(), args, {
    stdio: [input === undefined ? "ignore" : "pipe", "pipe", "pipe"],
    env: { ...process.env, OPENCODE_DISABLE_UPDATE_CHECK: "1" },
  });

  let stdout = "";
  let stderr = "";
  const timer = setTimeout(() => {
    child.kill("SIGTERM");
    reject(new Error(`opencode timed out after ${timeoutMs}ms`));
  }, timeoutMs);

  child.stdout!.setEncoding("utf8");
  child.stderr!.setEncoding("utf8");
  child.stdout!.on("data", (chunk: string) => { stdout += chunk; });
  child.stderr!.on("data", (chunk: string) => { stderr = (stderr + chunk).slice(-STDERR_LIMIT); });
  child.on("error", (error) => { clearTimeout(timer); reject(error); });
  child.on("close", (code) => { clearTimeout(timer); resolve({ stdout, stderr, code }); });

  if (input !== undefined) child.stdin!.end(input);
  return promise;
}

async function discoverModels(): Promise<{
  models: string[];
  time: number;
  error: string | undefined;
}> {
  const configured = configuredModels();
  if (configured?.length) {
    lastDiscoveryError = undefined;
    return { models: [...new Set(configured)], time: Date.now(), error: undefined };
  }
  try {
    // `models` takes no provider argument; the stdout filter below keeps the `opencode/` lines.
    // Without --standalone it starts opencode's background service, which outlives OMP.
    const result = await runCapture(["models", "--standalone"]);
    if (result.code !== 0) {
      throw new Error(result.stderr.trim() || `opencode models exited with code ${result.code}`);
    }
    const discovered = result.stdout
      .split(/\r?\n/)
      .map((line) => line.trim())
      .filter((line) => line.startsWith("opencode/"))
      .filter((m) => /(^opencode\/.*-free$)|(^opencode\/big-pickle$)/.test(m));
    lastDiscoveryError = undefined;
    return {
      models: [...new Set(discovered.length > 0 ? discovered : DEFAULT_FREE_MODELS)],
      time: Date.now(),
      error: undefined,
    };
  } catch (error) {
    lastDiscoveryError = error instanceof Error ? error.message : String(error);
    return { models: DEFAULT_FREE_MODELS, time: Date.now(), error: lastDiscoveryError };
  }
}

async function refreshModels(
  pi: ExtensionAPI,
  ctx: { ui: { notify: NotifyFn } },
): Promise<void> {
  const previousModels = new Set(registeredModels);
  const { models, time, error } = await discoverModels();
  registeredModels = models;
  lastDiscoveryTime = time;
  try {
    pi.registerProvider(PROVIDER_ID, {
      baseUrl: "cli:opencode",
      apiKey: "opencode-cli-no-api-key",
      api: API_ID,
      models: models.map((model) => ({
        id: model,
        name: `${modelDisplayName(model)} (OpenCode CLI)`,
        reasoning: false,
        input: ["text"] as const,
        contextWindow: contextWindowFor(model),
        maxTokens: maxTokensFor(model),
        cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
      })),
      streamSimple: streamOpenCode,
    });
  } catch { /* re-register silently if already registered */ }
  const newModels = models.filter((m) => !previousModels.has(m));
  let msg = `opencode-omp: refreshed ${models.length} model(s).`;
  if (newModels.length > 0)
    msg += ` ${newModels.length} new: ${newModels.slice(0, 5).join(", ")}${newModels.length > 5 ? ", ..." : ""}`;
  if (error) msg += ` Discovery issue: ${error}`;
  ctx.ui.notify(msg, "info");
}

// ---------------------------------------------------------------------------
// Server management
// ---------------------------------------------------------------------------

// The Zen free tier rejects a request whose tools array lacks `bash` or `read`
// (anomalyco/opencode#49723): a flat `deny` — and the request-level
// `tools: { bash: false }` map this extension used to send — remove the tool
// from the outgoing request entirely (opencode's Permission.disabled() hides a
// tool when its last matching rule is pattern `*` with action `deny`).
// `ask` keeps both advertised and holds a call until the bridge has handed it
// to OMP and stopped the session; a denial would go back to the model in
// another request.
const AGENT_INSTRUCTIONS = `---
description: Text-only OMP bridge agent. OpenCode tools never run; OMP tool calls are emitted as text markers.
mode: primary
permissions:
  - { action: "*", resource: "*", effect: deny }
  - { action: shell, resource: "*", effect: ask }
  - { action: read, resource: "*", effect: ask }
  - { action: external_directory, resource: "*", effect: ask }
---
You are the OpenCode side of an OMP coding agent bridge. OpenCode tools are disabled. Reply in plain text, or emit <omp_tool_call>{"name":"...","arguments":{...}}</omp_tool_call> exactly when the prompt asks you to request an OMP tool.
`;

// Without this policy, an "Allow always" the user once saved in opencode answers an `ask`, and the tool runs.
const SERVER_CONFIG = JSON.stringify({
  policies: [{ action: "experimental.tool.auto", resource: "*", effect: "deny" }],
});

async function ensureAgentDir(): Promise<string> {
  if (ocAgentDir) return ocAgentDir;
  const dir = await mkdtemp(join(tmpdir(), "opencode-omp-"));
  await mkdir(join(dir, ".opencode", "agents"), { recursive: true });
  await writeFile(join(dir, ".opencode", "agents", `${AGENT_ID}.md`), AGENT_INSTRUCTIONS, "utf8");
  await writeFile(join(dir, ".opencode", "opencode.json"), SERVER_CONFIG, "utf8");
  ocAgentDir = dir;
  return dir;
}

async function ensureServer(): Promise<OcServer> {
  if (ocServer) return ocServer;

  const dir = await ensureAgentDir();
  const password = randomBytes(24).toString("hex");
  const { promise, resolve, reject } = Promise.withResolvers<string>();

  // Port 0: opencode takes a free one and prints it. A port picked here could already be in use.
  const proc = spawn(opencodeBin(), ["serve", "--port=0"], {
    cwd: dir,
    env: { ...process.env, OPENCODE_DISABLE_UPDATE_CHECK: "1", OPENCODE_PASSWORD: password },
    stdio: ["ignore", "pipe", "pipe"],
  });

  const timer = setTimeout(() => {
    proc.kill("SIGTERM");
    reject(new Error(`opencode serve start timeout after ${SERVER_START_TIMEOUT_MS}ms`));
  }, SERVER_START_TIMEOUT_MS);

  proc.stdout!.setEncoding("utf8");
  proc.stdout!.on("data", (chunk: string) => {
    const match = chunk.match(/on\s+(https?:\/\/[^\s]+)/);
    if (match) { clearTimeout(timer); resolve(match[1]); }
  });
  let stderr = "";
  proc.stderr!.setEncoding("utf8");
  proc.stderr!.on("data", (chunk: string) => { if (stderr.length < 500) stderr += chunk; });
  proc.on("error", (err) => { clearTimeout(timer); reject(err); });
  proc.on("exit", () => { ocServer = undefined; });
  // `close` comes after the last stderr chunk. Once the server is up, rejecting has no effect.
  proc.on("close", (code) => {
    clearTimeout(timer);
    reject(new Error(`opencode serve exited with code ${code} before it was ready: ${stderr.trim().slice(0, 500)}`));
  });

  const url = await promise;
  const authorization = `Basic ${Buffer.from(`opencode:${password}`).toString("base64")}`;
  ocServer = { url, proc, dir, headers: { Authorization: authorization, "Content-Type": "application/json" } };
  return ocServer;
}

function stopServer(): void {
  ocServer?.proc.kill("SIGTERM");
  ocServer = undefined;
}

async function cleanupAgentDir(): Promise<void> {
  if (ocAgentDir) {
    await rm(ocAgentDir, { recursive: true, force: true }).catch(() => undefined);
    ocAgentDir = undefined;
  }
}

// ---------------------------------------------------------------------------
// Message/context serialization
// ---------------------------------------------------------------------------

function emptyUsage(): AssistantMessage["usage"] {
  return {
    input: 0, output: 0, cacheRead: 0, cacheWrite: 0, totalTokens: 0,
    cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 },
  };
}

function estimateTokens(text: string): number {
  return Math.max(1, Math.ceil(text.length / 4));
}

function setEstimatedUsage(output: AssistantMessage, prompt: string, text: string) {
  if (output.usage.totalTokens > 0) return;
  output.usage.input = estimateTokens(prompt);
  output.usage.output = estimateTokens(text);
  output.usage.totalTokens = output.usage.input + output.usage.output;
}

function contentToText(content: string | (TextContent | ImageContent)[]): string {
  if (typeof content === "string") return content;
  return content
    .map((item) => {
      if (item.type === "text") return item.text;
      return `[image omitted: ${item.mimeType}, ${item.data.length} base64 chars]`;
    })
    .join("\n");
}

function safeJson(value: unknown): string {
  try { return JSON.stringify(value, null, 2); } catch { return String(value); }
}

function serializeMessage(message: Message): string {
  if (message.role === "user") {
    return `USER:\n${contentToText(message.content as string | (TextContent | ImageContent)[])}`;
  }
  if (message.role === "toolResult") {
    return [
      `OMP TOOL RESULT (${message.toolName}, id=${message.toolCallId}, isError=${message.isError}):`,
      contentToText(message.content as string | (TextContent | ImageContent)[]),
    ].join("\n");
  }
  const rawContent = message.content;
  if (typeof rawContent === "string") return `ASSISTANT:\n${rawContent}`;
  const parts = (rawContent as unknown[]).map((part) => {
    if (part === null || typeof part !== "object") return String(part);
    if ("type" in part) {
      if (part.type === "text" && "text" in part && typeof part.text === "string") return part.text;
      if (part.type === "thinking" && "thinking" in part && typeof part.thinking === "string")
        return `<thinking>${part.thinking}</thinking>`;
      if (part.type === "toolCall" && "name" in part && "arguments" in part)
        return `<omp_tool_call>${safeJson({ name: part.name, arguments: part.arguments })}</omp_tool_call>`;
    }
    return safeJson(part);
  });
  return `ASSISTANT:\n${parts.join("\n")}`;
}

function serializeTools(tools?: Tool[]): string {
  if (!tools || tools.length === 0) return "No OMP tools are available for this turn.";
  return safeJson(tools.map((tool) => ({ name: tool.name, description: tool.description, parameters: tool.parameters })));
}

function buildPrompt(context: Context): string {
  const sections: string[] = [];
  sections.push(`# OMP/OpenCode bridge instructions

You are being used as the model backend for Oh My Pi (OMP) coding agent through the OpenCode CLI.
OpenCode's own tools are disabled. Do not try to use OpenCode tools.

OUTPUT RULES — follow exactly:

1. If you need OMP to run a tool, output ONLY the tool-call block(s) with absolutely no preamble,
   explanation, or prose before or after:
   <omp_tool_call>{"name":"tool_name","arguments":{}}</omp_tool_call>
   Do not say "Let me read..." or "I'll check...". Start the output with <omp_tool_call> immediately.

2. If you can answer without a tool, answer in plain text only — no XML tags.

3. After OMP returns tool results, either answer in plain text or emit another tool call.

4. The JSON inside <omp_tool_call> must be valid JSON with "name" and "arguments" fields.
   Use only tools listed in the "Available OMP tools" section.
   Do not wrap tool calls in Markdown fences.

5. Do not output internal reasoning or thinking as part of your response text.
   If you need to think, do it silently — never include it in the output.`);

  const sysPrompt = Array.isArray(context.systemPrompt)
    ? context.systemPrompt.join("\n").trim()
    : (context.systemPrompt ?? "").trim();
  if (sysPrompt) sections.push(`# OMP system prompt\n\n${sysPrompt}`);

  sections.push(`# Available OMP tools\n\n${serializeTools(context.tools)}`);

  if (context.messages.length > 0) {
    sections.push(`# Conversation transcript\n\n${context.messages.map(serializeMessage).join("\n\n---\n\n")}`);
  } else {
    sections.push("# Conversation transcript\n\n(no prior messages)");
  }

  sections.push("Now produce the next assistant message for OMP.");
  return sections.join("\n\n---\n\n");
}

interface OmpToolCall {
  name: string;
  arguments: Record<string, unknown>;
}

/**
 * The OMP call that a call to one of opencode's own tools stands for. Models pick the advertised `read` and
 * `shell` although the prompt says not to; opencode never runs them, so the bridge hands the call to OMP instead.
 * opencode tells the model that `serverDir` is the working directory, so paths inside it are relative to OMP's.
 */
function ompCallFor(name: string | undefined, input: unknown, serverDir: string): OmpToolCall | undefined {
  if (input === null || typeof input !== "object") return undefined;
  const local = (path: string): string => {
    const inside = relative(serverDir, path);
    return isAbsolute(path) && inside !== ".." && !inside.startsWith("../") ? inside || "." : path;
  };
  if (name === "read" && "path" in input && typeof input.path === "string") {
    return { name: "read", arguments: { ...input, path: local(input.path) } };
  }
  if (name === "shell" && "command" in input && typeof input.command === "string") {
    const workdir = "workdir" in input && typeof input.workdir === "string" ? local(input.workdir) : ".";
    const command = workdir === "." ? input.command : `cd '${workdir.replaceAll("'", "'\\''")}' && ${input.command}`;
    // opencode counts milliseconds, OMP seconds.
    const timeout = "timeout" in input && typeof input.timeout === "number" ? { timeout: Math.ceil(input.timeout / 1000) } : {};
    return { name: "bash", arguments: { command, ...timeout } };
  }
  return undefined;
}

function parseToolCalls(text: string): OmpToolCall[] {
  const trimmed = text.trim();
  const tagRegex = /<omp_tool_call>([\s\S]*?)<\/omp_tool_call>/g;
  const matches = [...trimmed.matchAll(tagRegex)];
  if (matches.length > 0) return matches.flatMap((match) => parseToolCallJson(match[1] ?? ""));
  return parseToolCallJson(trimmed);
}

function parseToolCallJson(raw: string): OmpToolCall[] {
  let value: unknown;
  try { value = JSON.parse(raw.trim()); } catch { return []; }

  const candidates: unknown[] = Array.isArray(value)
    ? value
    : value !== null && typeof value === "object" && "tool_calls" in value && Array.isArray(value.tool_calls)
      ? value.tool_calls
      : [value];

  const calls: OmpToolCall[] = [];
  for (const candidate of candidates) {
    if (candidate === null || typeof candidate !== "object") continue;
    let name: string | undefined;
    if ("name" in candidate && typeof candidate.name === "string") name = candidate.name;
    else if ("tool" in candidate && typeof candidate.tool === "string") name = candidate.tool;
    if (!name) continue;
    let args: unknown = {};
    if ("arguments" in candidate) args = candidate.arguments;
    else if ("args" in candidate) args = candidate.args;
    else if ("input" in candidate) args = candidate.input;
    if (typeof args !== "object" || args === null || Array.isArray(args)) continue;
    calls.push({ name, arguments: args as Record<string, unknown> });
  }
  return calls;
}

// ---------------------------------------------------------------------------
// SSE parsing
// ---------------------------------------------------------------------------

function parseSseBlocks(raw: string): OcEvent[] {
  const events: OcEvent[] = [];
  for (const block of raw.split(/\n\n/)) {
    const dataLine = block.split("\n").find((l) => l.startsWith("data:"));
    if (!dataLine) continue;
    try {
      const ev = JSON.parse(dataLine.slice(5).trim()) as { type?: unknown; data?: OcEventData };
      if (typeof ev.type === "string") events.push({ type: ev.type, data: ev.data ?? {} });
    } catch { /* skip malformed */ }
  }
  return events;
}

// ---------------------------------------------------------------------------
// Streaming via opencode serve + SSE
// ---------------------------------------------------------------------------

function streamOpenCode(
  _model: Model<Api>,
  context: Context,
  options?: SimpleStreamOptions,
): AssistantMessageEventStream {
  const stream = new AssistantMessageEventStream();

  (async () => {
    const output: AssistantMessage = {
      role: "assistant",
      content: [],
      api: _model.api,
      provider: _model.provider,
      model: _model.id,
      usage: emptyUsage(),
      stopReason: "stop",
      timestamp: Date.now(),
    };

    const hasTool = (context.tools?.length ?? 0) > 0;

    const st = {
      textMode: "gating" as "gating" | "streaming" | "buffered",
      gateBuffer: "",
      textContentIndex: -1,
    };

    let reasoningContentIndex = -1;
    let accumulatedText = "";
    let sessionId: string | undefined;
    let turnEnded = false;
    let sseReader: ReadableStreamDefaultReader<Uint8Array> | undefined;
    const prompt = buildPrompt(context);

    const textByFragment = new Map<string, string>();
    const reasoningByFragment = new Map<string, string>();
    const nativeNames = new Map<string, string>();
    const nativeCalls = new Map<string, OmpToolCall>();
    let handedOver = false;

    const handleReasoningDelta = (delta: string): void => {
      if (!delta) return;
      if (reasoningContentIndex === -1) {
        reasoningContentIndex = (output.content as unknown[]).length;
        (output.content as unknown[]).push({ type: "thinking", thinking: "" });
        stream.push({ type: "thinking_start", contentIndex: reasoningContentIndex, partial: output });
      }
      const block = (output.content as unknown[])[reasoningContentIndex] as { thinking: string };
      block.thinking += delta;
      stream.push({ type: "thinking_delta", contentIndex: reasoningContentIndex, delta, partial: output });
    };

    const handleTextDelta = (delta: string): void => {
      accumulatedText += delta;
      if (hasTool) return;

      if (st.textMode === "buffered") return;

      if (st.textMode === "streaming") {
        const block = (output.content as unknown[])[st.textContentIndex] as { text: string };
        block.text += delta;
        stream.push({ type: "text_delta", contentIndex: st.textContentIndex, delta, partial: output });
        return;
      }

      st.gateBuffer += delta;
      const firstNonWS = st.gateBuffer.trimStart()[0];
      if (firstNonWS === undefined) return;

      if (firstNonWS === "<" || firstNonWS === "{" || firstNonWS === "[") {
        st.textMode = "buffered";
      } else {
        st.textMode = "streaming";
        st.textContentIndex = (output.content as unknown[]).length;
        (output.content as unknown[]).push({ type: "text", text: "" });
        stream.push({ type: "text_start", contentIndex: st.textContentIndex, partial: output });
        const gateBlock = (output.content as unknown[])[st.textContentIndex] as { text: string };
        gateBlock.text = st.gateBuffer;
        stream.push({ type: "text_delta", contentIndex: st.textContentIndex, delta: st.gateBuffer, partial: output });
        st.gateBuffer = "";
      }
    };

    /** Forwards what a delta, or an `ended` event's full text, adds to the fragment it belongs to. */
    const advance = (seen: Map<string, string>, data: OcEventData, emit: (delta: string) => void): void => {
      const key = `${data.assistantMessageID}:${data.ordinal}`;
      const previous = seen.get(key) ?? "";
      const delta = data.delta ?? data.text?.slice(previous.length) ?? "";
      if (!delta) return;
      seen.set(key, previous + delta);
      emit(delta);
    };

    const cleanup = async () => {
      sseReader?.cancel().catch(() => undefined);
      const server = ocServer;
      if (sessionId && server) {
        const session = `${server.url}/api/session/${sessionId}`;
        // DELETE alone leaves a running session working: a retry loop keeps calling the provider. Interrupt it first.
        if (!turnEnded) {
          await fetch(`${session}/interrupt`, { method: "POST", headers: server.headers }).catch(() => undefined);
        }
        await fetch(session, { method: "DELETE", headers: server.headers }).catch(() => undefined);
        sessionId = undefined;
      }
    };

    try {
      stream.push({ type: "start", partial: output });

      const server = await ensureServer();
      const slashIdx = _model.id.indexOf("/");
      const providerID = slashIdx >= 0 ? _model.id.slice(0, slashIdx) : _model.id;
      const modelID = slashIdx >= 0 ? _model.id.slice(slashIdx + 1) : _model.id;

      const sessResp = await fetch(`${server.url}/api/session`, {
        method: "POST",
        headers: server.headers,
        body: JSON.stringify({ agent: AGENT_ID, model: { providerID, id: modelID }, location: { directory: server.dir } }),
      });
      if (!sessResp.ok) throw new Error(`session create failed: ${sessResp.status} ${await sessResp.text()}`);
      const created = (await sessResp.json()) as { data?: { id?: string } };
      sessionId = created.data?.id;
      if (!sessionId) throw new Error("session create returned no session id");

      const sseAbort = new AbortController();
      const onAbort = () => sseAbort.abort();
      options?.signal?.addEventListener("abort", onAbort, { once: true });

      // Subscribe before prompting: earlier events are not replayed.
      const evtResp = await fetch(`${server.url}/api/event`, { headers: server.headers, signal: sseAbort.signal });
      if (!evtResp.ok) throw new Error(`event stream failed: ${evtResp.status}`);
      sseReader = evtResp.body!.getReader();

      const promptResp = await fetch(`${server.url}/api/session/${sessionId}/prompt`, {
        method: "POST",
        headers: server.headers,
        body: JSON.stringify({ text: prompt }),
      });
      if (!promptResp.ok) throw new Error(`prompt failed: ${promptResp.status} ${await promptResp.text()}`);

      const dec = new TextDecoder();
      let sseRemainder = "";

      while (!turnEnded && !handedOver) {
        if (options?.signal?.aborted) throw new Error("Request was aborted");

        const { done: rdDone, value } = await sseReader.read();
        if (rdDone) throw new Error("opencode: the event stream ended before the turn did");

        sseRemainder += dec.decode(value, { stream: true });
        const blockBoundary = sseRemainder.lastIndexOf("\n\n");
        if (blockBoundary < 0) continue;

        const toProcess = sseRemainder.slice(0, blockBoundary + 2);
        sseRemainder = sseRemainder.slice(blockBoundary + 2);

        for (const { type, data } of parseSseBlocks(toProcess)) {
          if (data.sessionID !== sessionId) continue;
          if (type === "session.text.delta" || type === "session.text.ended") {
            advance(textByFragment, data, handleTextDelta);
          } else if (type === "session.reasoning.delta" || type === "session.reasoning.ended") {
            advance(reasoningByFragment, data, handleReasoningDelta);
          } else if (type === "session.tool.input.started") {
            if (data.id && data.name) nativeNames.set(data.id, data.name);
          } else if (type === "session.tool.called") {
            const call = data.id ? ompCallFor(nativeNames.get(data.id), data.input, server.dir) : undefined;
            if (call && context.tools?.some((tool) => tool.name === call.name)) nativeCalls.set(data.id!, call);
          } else if (type === "permission.asked") {
            // A call OMP takes over stays pending until the session is interrupted. The model hears about any other;
            // without a message, opencode would end the turn as if the user had stopped it.
            if (nativeCalls.has(data.source?.id ?? "")) continue;
            const replied = await fetch(`${server.url}/api/session/${sessionId}/permission/${data.id}/reply`, {
              method: "POST",
              headers: server.headers,
              body: JSON.stringify({ decision: "reject", message: `Permission denied: ${data.action}` }),
            });
            if (!replied.ok) throw new Error(`permission reply failed: ${replied.status} ${await replied.text()}`);
          } else if (type === "session.step.streamed" && nativeCalls.size > 0) {
            // The model's step is complete, and its calls wait for an approval that never comes.
            handedOver = true;
            break;
          } else if (type === "session.execution.succeeded") {
            turnEnded = true;
            break;
          } else if (type === "session.execution.failed") {
            // End with opencode's error, not an empty reply.
            turnEnded = true;
            throw new Error(sessionErrorText(data));
          } else if (type === "session.execution.interrupted") {
            turnEnded = true;
            throw new Error(`opencode: the turn was interrupted (${data.reason})`);
          } else if (type === "session.retry.scheduled") {
            // A limit only the user can lift, or a long wait, ends the turn instead of sitting out the retries.
            if (USER_ACTION_ERRORS[data.error?.type ?? ""] || (data.at ?? 0) - Date.now() > RETRY_WAIT_LIMIT_MS) {
              throw new Error(sessionErrorText(data));
            }
          }
        }
      }

      options?.signal?.removeEventListener("abort", onAbort);
      sseAbort.abort();

      if (options?.signal?.aborted) throw new Error("Request was aborted");

      setEstimatedUsage(output, prompt, accumulatedText);

      if (reasoningContentIndex !== -1) {
        const block = (output.content as unknown[])[reasoningContentIndex] as { thinking: string };
        stream.push({ type: "thinking_end", contentIndex: reasoningContentIndex, content: block.thinking, partial: output });
      }

      const markerCalls = parseToolCalls(accumulatedText);
      const toolCalls = markerCalls.length > 0 ? markerCalls : [...nativeCalls.values()];
      if (toolCalls.length > 0) {
        if (st.textMode === "streaming") {
          stream.push({ type: "text_end", contentIndex: st.textContentIndex, content: accumulatedText, partial: output });
        }
        output.stopReason = "toolUse";
        for (const call of toolCalls) {
          const toolCall: ToolCall = {
            type: "toolCall",
            id: `opencode_omp_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`,
            name: call.name,
            arguments: call.arguments,
          };
          const contentIndex = (output.content as unknown[]).length;
          (output.content as unknown[]).push(toolCall);
          stream.push({ type: "toolcall_start", contentIndex, partial: output });
          stream.push({ type: "toolcall_delta", contentIndex, delta: safeJson(toolCall.arguments), partial: output });
          stream.push({ type: "toolcall_end", contentIndex, toolCall, partial: output });
        }
        stream.push({ type: "done", reason: "toolUse", message: output });
        stream.end();
        return;
      }

      if (st.textMode === "streaming") {
        stream.push({ type: "text_end", contentIndex: st.textContentIndex, content: accumulatedText, partial: output });
      } else {
        st.textContentIndex = (output.content as unknown[]).length;
        (output.content as unknown[]).push({ type: "text", text: accumulatedText });
        stream.push({ type: "text_start", contentIndex: st.textContentIndex, partial: output });
        if (accumulatedText) {
          stream.push({ type: "text_delta", contentIndex: st.textContentIndex, delta: accumulatedText, partial: output });
        }
        stream.push({ type: "text_end", contentIndex: st.textContentIndex, content: accumulatedText, partial: output });
      }
      stream.push({ type: "done", reason: "stop", message: output });
      stream.end();
    } catch (error) {
      output.stopReason = options?.signal?.aborted ? "aborted" : "error";
      output.errorMessage = error instanceof Error ? error.message : String(error);
      stream.push({ type: "error", reason: output.stopReason, error: output });
      stream.end();
    } finally {
      await cleanup();
    }
  })();

  return stream;
}

// ---------------------------------------------------------------------------
// Status display
// ---------------------------------------------------------------------------

function statusLines(): string[] {
  const lines = [
    `opencode-omp version: ${VERSION}`,
    `Provider: ${PROVIDER_ID}`,
    `OpenCode binary: ${opencodeBin()}`,
    `OpenCode installed: ${existsSync(opencodeBin()) || opencodeBin() === "opencode" ? "yes (check PATH)" : "no"}`,
    `Server running: ${ocServer ? ocServer.url : "no"}`,
    `Registered models: ${registeredModels.length}`,
    `Last discovery: ${lastDiscoveryTime ? new Date(lastDiscoveryTime).toLocaleString() : "never"}`,
  ];
  if (lastDiscoveryError) lines.push(`Discovery fallback: ${lastDiscoveryError}`);
  lines.push("");
  for (const model of registeredModels) lines.push(`  - ${PROVIDER_ID}/${model}`);
  lines.push("");
  lines.push("OpenCode login is not required for the bundled free OpenCode models.");
  lines.push("OpenCode tools are disabled; OMP tool use is bridged with prompt-level markers.");
  lines.push("Run /opencode-omp update to refresh the model list from opencode.");
  return lines;
}

// ---------------------------------------------------------------------------
// Extension factory
// ---------------------------------------------------------------------------

export default async function openCodeOmpExtension(pi: ExtensionAPI) {
  const { models, time } = await discoverModels();
  registeredModels = models;
  lastDiscoveryTime = time;

  pi.registerProvider(PROVIDER_ID, {
    baseUrl: "cli:opencode",
    apiKey: "opencode-cli-no-api-key",
    api: API_ID,
    models: registeredModels.map((model) => ({
      id: model,
      name: `${modelDisplayName(model)} (OpenCode CLI)`,
      reasoning: false,
      input: ["text"] as const,
      contextWindow: contextWindowFor(model),
      maxTokens: maxTokensFor(model),
      cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
    })),
    streamSimple: streamOpenCode,
  });

  pi.on("session_start", async (_event, ctx) => {
    ctx.ui.notify(
      `opencode-omp ${VERSION}: registered ${registeredModels.length} OpenCode CLI model(s). Use /model and pick ${PROVIDER_ID}.`,
      "info",
    );
    if (lastDiscoveryError) {
      ctx.ui.notify(`opencode-omp: model discovery used fallback (${lastDiscoveryError})`, "warning");
    }
  });

  pi.on("session_shutdown", async () => {
    stopServer();
    await cleanupAgentDir();
  });

  pi.registerCommand("opencode-omp", {
    description: "OpenCode CLI bridge status and setup help",
    handler: async (args, ctx) => {
      const sub = args.trim().split(/\s+/).filter(Boolean)[0] ?? "status";
      if (sub === "status") {
              ctx.ui.notify(statusLines().join("\n"), "info");
              return;
            }
      if (sub === "models") {
              const modelLines = registeredModels.map((m) => `  ${PROVIDER_ID}/${m}`);
              modelLines.push(`\nOverride with OPENCODE_OMP_MODELS="opencode/model-a,opencode/model-b"`);
              ctx.ui.notify(modelLines.join("\n"), "info");
              return;
            }
      if (sub === "test") {
        const testModel = registeredModels[0] ?? DEFAULT_FREE_MODELS[0];
        ctx.ui.notify(`Run: omp -p --model ${PROVIDER_ID}/${testModel} "Reply with exactly OK"`, "info");
        return;
      }
      if (sub === "update") {
              await refreshModels(pi, ctx);
              ctx.ui.notify(statusLines().join("\n"), "info");
              return;
            }
      if (sub === "help") {
              ctx.ui.notify([
                "Usage: /opencode-omp [status|models|test|update|help]",
                "Set OPENCODE_OMP_BIN to override the opencode executable.",
                "Set OPENCODE_OMP_MODELS to register a custom comma-separated model list.",
              ].join("\n"), "info");
              return;
            }
      ctx.ui.notify(`Unknown /opencode-omp subcommand: ${sub}. Try /opencode-omp help`, "warning");
    },
  });
}
