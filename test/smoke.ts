/**
 * Smoke test for the event-bridge protocol.
 * Run with: bun test/smoke.ts
 *
 * Uses a fake opencode 2.x HTTP server so no real model call is made.
 * Covers eleven invariants:
 *
 *  1. prose     — other sessions ignored; the final text completes the deltas.
 *  2. toolcall  — gating sees '<', buffered, tool emitted, no text events.
 *  3. mixed     — tool-capable turn: hasTool=true buffers all text so NO
 *                 text_start/text_delta/text_end events appear and no text
 *                 block containing preamble/XML leaks into done.message.content;
 *                 reasoning goes through thinking_*; done(toolUse).
 *  4. gate      — the session uses the bridge agent, which runs no tool but
 *                 keeps shell/read advertised (anomalyco/opencode#49723: the
 *                 Zen free tier rejects a request whose tools array lacks
 *                 them).
 *  5. error     — a failed execution ends the turn with opencode's message,
 *                 not an empty done(stop).
 *  6. retry     — a retry that needs the user (free-tier limit) ends the turn
 *                 and interrupts the session; a plain backoff retry does not.
 *  7. longwait  — a retry an hour away ends the turn.
 *  8. cutoff    — a stream that closes mid-reply is an error, not a reply.
 *  9. native    — calls to opencode's own read and shell become OMP calls, and
 *                 the session is interrupted while they wait for approval.
 * 10. nativeoff — without the matching OMP tool the call is rejected and the
 *                 model's own reply stands.
 * 11. noserve   — a server that exits at once ends the turn with its own error,
 *                 not the start timeout.
 *
 * Between cases the singleton server is killed via the captured
 * `session_shutdown` handler so each case spawns a fresh child inheriting
 * the updated FAKE_OC_MODE env var.
 */
import { readFileSync, rmSync } from "node:fs";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { ExtensionAPI } from "@oh-my-pi/pi-coding-agent";
import type { Api, Context, Model, Tool } from "@oh-my-pi/pi-ai";
import type { AssistantMessageEventStream } from "@oh-my-pi/pi-ai/utils/event-stream";
import openCodeOmpExtension from "../src/index.ts";

// ---------------------------------------------------------------------------
// Fake binary — Bun HTTP server, already chmod +x'd
// ---------------------------------------------------------------------------

process.env.OPENCODE_OMP_BIN = join(import.meta.dirname, "fake-opencode.ts");
const fixturesPath = join(tmpdir(), `opencode-omp-fixtures-${process.pid}.json`);
process.env.FAKE_OC_FIXTURES = fixturesPath;

// ---------------------------------------------------------------------------
// Capture streamSimple and event handlers
// ---------------------------------------------------------------------------

type StreamSimple = (model: Model<Api>, context: Context) => AssistantMessageEventStream;
type EventHandler = (...args: unknown[]) => unknown;

let streamSimple: StreamSimple | undefined;
const eventHandlers = new Map<string, EventHandler>();

const mockPi = {
  registerProvider(_name: string, config: Record<string, unknown>) {
    streamSimple = config.streamSimple as StreamSimple;
  },
  on(event: string, handler: EventHandler) {
    eventHandlers.set(event, handler);
  },
  registerCommand() {},
} satisfies Partial<ExtensionAPI> as unknown as ExtensionAPI;

await openCodeOmpExtension(mockPi);
if (!streamSimple) throw new Error("registerProvider was not called");

// ---------------------------------------------------------------------------
// Fixtures
// ---------------------------------------------------------------------------

const model = {
  api: "opencode-cli-runner" as Api,
  provider: "opencode-cli",
  id: "opencode/test-free",
} as unknown as Model<Api>;

/** No tools — gating buffer and streaming paths. */
const context: Context = {
  systemPrompt: ["You are a helpful assistant."],
  messages: [{ role: "user", content: "hello" }],
  tools: [],
};

/** Has tools — hasTool=true path: buffer all text, emit at session.idle. */
const contextWithTools: Context = {
  systemPrompt: ["You are a helpful assistant."],
  messages: [{ role: "user", content: "explain this repo" }],
  tools: [{ name: "read", description: "Read a file or directory", parameters: { type: "object", properties: { path: { type: "string" }, i: { type: "string" } }, required: ["path", "i"] } }] as Tool[],
};

// ---------------------------------------------------------------------------
// Path 1: prose (no tools)
// ---------------------------------------------------------------------------

{
  process.env.FAKE_OC_MODE = "prose";
  const stream = streamSimple(model, context);

  const types: string[] = [];
  const deltas: string[] = [];
  let finalText = "<not seen>";
  let doneReason = "<not seen>";

  for await (const ev of stream) {
    const e = ev as Record<string, unknown>;
    types.push(e.type as string);
    if (e.type === "text_delta") deltas.push(e.delta as string);
    if (e.type === "text_end")   finalText = e.content as string;
    if (e.type === "done")       doneReason = e.reason as string;
  }

  const startIdx  = types.indexOf("text_start");
  const deltaIdxs = types.reduce<number[]>((a, t, i) => (t === "text_delta" ? [...a, i] : a), []);
  const endIdx    = types.indexOf("text_end");
  const doneIdx   = types.indexOf("done");

  if (startIdx === -1) throw new Error("prose: missing text_start");
  if (deltaIdxs.length < 3) throw new Error(`prose: expected ≥3 text_delta, got ${deltaIdxs.length}: ${JSON.stringify(deltas)}`);
  if (endIdx === -1) throw new Error("prose: missing text_end");
  if (doneIdx === -1) throw new Error("prose: missing done");
  if (startIdx > deltaIdxs[0]!) throw new Error("prose: text_start after first delta");
  if (endIdx < deltaIdxs.at(-1)!) throw new Error("prose: text_end before last delta");
  if (endIdx > doneIdx) throw new Error("prose: text_end after done");

  if (deltas.join("").includes("DECOY"))
    throw new Error(`prose: decoy text leaked: ${JSON.stringify(deltas)}`);
  if (!deltas.includes("Hello"))
    throw new Error(`prose: expected buffered "Hello" delta, got ${JSON.stringify(deltas)}`);
  if (!deltas.includes(", world"))
    throw new Error(`prose: expected ", world" delta (updated with delta), got ${JSON.stringify(deltas)}`);
  if (!deltas.includes("!"))
    throw new Error(`prose: expected "!" delta (snapshot diff), got ${JSON.stringify(deltas)}`);

  const expectedText = "Hello, world!";
  if (finalText !== expectedText) throw new Error(`prose: text_end.content "${finalText}" ≠ "${expectedText}"`);
  if (deltas.join("") !== expectedText) throw new Error(`prose: delta concat "${deltas.join("")}" ≠ "${expectedText}"`);
  if (doneReason !== "stop") throw new Error(`prose: done.reason="${doneReason}"`);

  console.log(`✓ prose: start → delta(×${deltaIdxs.length}: ${JSON.stringify(deltas)}) → end("${finalText}") → done(stop)`);
}

// ---------------------------------------------------------------------------
// Path 1b: gate (view of the requests the fake recorded during the prose turn)
// ---------------------------------------------------------------------------

{
  const { session, prompt, agentFile, config } = JSON.parse(readFileSync(fixturesPath, "utf8")) as {
    session: { agent?: string; model?: unknown; location?: { directory?: string } };
    prompt: { text?: string };
    agentFile: string;
    config?: unknown;
  };
  if (session.agent !== "omp-model") throw new Error(`gate: session agent="${String(session.agent)}"`);
  if (JSON.stringify(session.model) !== '{"providerID":"opencode","id":"test-free"}')
    throw new Error(`gate: session model=${JSON.stringify(session.model)}`);
  if (!session.location?.directory) throw new Error("gate: session has no location, so the agent file is not loaded");
  if (!prompt.text?.includes("USER:\nhello")) throw new Error(`gate: prompt text=${JSON.stringify(prompt.text)}`);

  // Deny everything but shell and read, which ask: that keeps both in the request, as the Zen free tier requires.
  // The policy keeps the user's saved approvals from answering for the bridge.
  const rules = agentFile.split("\n").filter((line) => line.startsWith("  - {"));
  const expected = [
    '  - { action: "*", resource: "*", effect: deny }',
    '  - { action: shell, resource: "*", effect: ask }',
    '  - { action: read, resource: "*", effect: ask }',
    '  - { action: external_directory, resource: "*", effect: ask }',
  ];
  if (rules.join("\n") !== expected.join("\n")) throw new Error(`gate: agent permissions changed:\n${agentFile}`);
  if (JSON.stringify(config) !== '{"policies":[{"action":"experimental.tool.auto","resource":"*","effect":"deny"}]}')
    throw new Error(`gate: server config=${JSON.stringify(config)}`);

  console.log("✓ gate: bridge agent and model selected; shell/read advertised but never approved");
}

await eventHandlers.get("session_shutdown")?.();
process.env.FAKE_OC_MODE = "toolcall";

// ---------------------------------------------------------------------------
// Path 2: toolcall (no tools — gating buffer path)
// ---------------------------------------------------------------------------

{
  const stream = streamSimple(model, context);

  const types: string[] = [];
  let toolName = "<not seen>";
  let toolArgs: unknown = undefined;
  let doneReason = "<not seen>";

  for await (const ev of stream) {
    const e = ev as Record<string, unknown>;
    types.push(e.type as string);
    if (e.type === "toolcall_end") {
      const tc = e.toolCall as Record<string, unknown>;
      toolName = tc.name as string;
      toolArgs = tc.arguments;
    }
    if (e.type === "done") doneReason = e.reason as string;
  }

  if (types.includes("text_start"))    throw new Error("toolcall: unexpected text_start");
  if (types.includes("text_delta"))    throw new Error("toolcall: unexpected text_delta");
  if (!types.includes("toolcall_end")) throw new Error("toolcall: missing toolcall_end");
  if (toolName !== "bash")             throw new Error(`toolcall: tool name "${toolName}"`);
  if (doneReason !== "toolUse")        throw new Error(`toolcall: done.reason="${doneReason}"`);

  console.log(`✓ toolcall: no text → toolcall_end(${toolName}, ${JSON.stringify(toolArgs)}) → done(toolUse)`);
}

await eventHandlers.get("session_shutdown")?.();
process.env.FAKE_OC_MODE = "mixed";

// ---------------------------------------------------------------------------
// Path 3: mixed (tools in context → hasTool=true)
//
//  What this covers:
//  • a reasoning delta, then the fragment's final text, which adds the rest
//  • thinking_start / thinking_delta(×2) / thinking_end fire
//  • NO text_start / text_delta / text_end (hasTool buffers all text)
//  • done.message.content has no text block containing preamble or XML —
//    catches finalization-only leaks that mid-stream checks would miss
//  • toolcall_end(read) + done(toolUse)
//
//  What this does NOT cover:
//  • Untagged chain-of-thought emitted as field:"text" on a prose turn —
//    hasTool buffering only applies when context.tools is non-empty; models
//    that leak reasoning as ordinary text on tool-free turns will still
//    show it (prompt instruction reduces likelihood, doesn't eliminate it).
// ---------------------------------------------------------------------------

{
  const stream = streamSimple(model, contextWithTools);

  const types: string[] = [];
  const thinkingDeltas: string[] = [];
  let toolName = "<not seen>";
  let doneReason = "<not seen>";
  let doneContent: unknown[] = [];

  for await (const ev of stream) {
    const e = ev as Record<string, unknown>;
    types.push(e.type as string);
    if (e.type === "thinking_delta") thinkingDeltas.push(e.delta as string);
    if (e.type === "toolcall_end") toolName = (e.toolCall as Record<string, unknown>).name as string;
    if (e.type === "done") {
      doneReason = e.reason as string;
      doneContent = ((e.message as Record<string, unknown>)?.content as unknown[]) ?? [];
    }
  }

  // ── No text events at any stage ───────────────────────────────────────────
  if (types.includes("text_start"))
    throw new Error(`mixed: text_start leaked (hasTool must buffer): ${JSON.stringify(types)}`);
  if (types.includes("text_delta"))
    throw new Error(`mixed: text_delta leaked (hasTool must buffer): ${JSON.stringify(types)}`);
  if (types.includes("text_end"))
    throw new Error(`mixed: text_end leaked (hasTool must buffer): ${JSON.stringify(types)}`);

  // ── done.message.content must have no text block with preamble or XML ────
  // Catches leaks that occur only at finalization (e.g. a stray text block
  // emitted after all streaming events are done).
  const leakedTextBlock = doneContent.find((block) => {
    if (typeof block !== "object" || block === null) return false;
    const b = block as Record<string, unknown>;
    return b.type === "text" && typeof b.text === "string" &&
      (b.text.includes("Let me read") || b.text.includes("omp_tool_call"));
  });
  if (leakedTextBlock)
    throw new Error(`mixed: preamble/XML leaked into done.message.content: ${JSON.stringify(leakedTextBlock)}`);

  // ── Reasoning routed through thinking channel ─────────────────────────────
  if (!types.includes("thinking_start"))
    throw new Error("mixed: missing thinking_start");
  if (thinkingDeltas.length < 2)
    throw new Error(`mixed: expected ≥2 thinking_delta, got ${thinkingDeltas.length}: ${JSON.stringify(thinkingDeltas)}`);
  if (!types.includes("thinking_end"))
    throw new Error("mixed: missing thinking_end");

  // The streamed delta, then only what the fragment's final text added to it.
  if (thinkingDeltas.join("") !== "The user wants to explore the repo. I should read it.")
    throw new Error(`mixed: reasoning deltas ${JSON.stringify(thinkingDeltas)}`);

  // ── Tool call emitted cleanly ─────────────────────────────────────────────
  if (!types.includes("toolcall_end"))
    throw new Error("mixed: missing toolcall_end");
  if (toolName !== "read")
    throw new Error(`mixed: expected tool "read", got "${toolName}"`);
  if (doneReason !== "toolUse")
    throw new Error(`mixed: done.reason="${doneReason}"`);

  console.log(`✓ mixed: thinking_delta(×${thinkingDeltas.length}) → no text_* → toolcall_end(${toolName}) → done(toolUse)`);
}

/** Every event of one turn; fails the test if the turn has not ended within 5s. */
async function drain(stream: AsyncIterable<unknown>, label: string): Promise<Record<string, unknown>[]> {
  const events: Record<string, unknown>[] = [];
  const { promise: deadline, reject } = Promise.withResolvers<never>();
  const timer = setTimeout(() => reject(new Error(`${label}: the turn did not end within 5s`)), 5_000);
  const read = (async () => { for await (const ev of stream) events.push(ev as Record<string, unknown>); })();
  try { await Promise.race([read, deadline]); } finally { clearTimeout(timer); }
  return events;
}

/** The error text of a turn's `error` event; fails the test when the turn did not end in one. */
function turnError(events: Record<string, unknown>[], label: string): string {
  const types = events.map((e) => e.type as string);
  const failure = events.find((e) => e.type === "error");
  if (!failure) throw new Error(`${label}: expected an error event, got ${JSON.stringify(types)}`);
  if (types.includes("done")) throw new Error(`${label}: a failed turn also ended as done: ${JSON.stringify(types)}`);
  if (failure.reason !== "error") throw new Error(`${label}: error.reason="${failure.reason}"`);
  return (failure.error as Record<string, unknown>).errorMessage as string;
}

await eventHandlers.get("session_shutdown")?.();
process.env.FAKE_OC_MODE = "error";

// ---------------------------------------------------------------------------
// Path 4: error (opencode reports a failed execution)
// ---------------------------------------------------------------------------

{
  const message = turnError(await drain(streamSimple(model, context), "error"), "error");
  if (message !== "opencode: Model not found: opencode/no-such-model")
    throw new Error(`error: errorMessage="${message}"`);
  console.log(`✓ error: session.execution.failed → error("${message}")`);
}

await eventHandlers.get("session_shutdown")?.();
process.env.FAKE_OC_MODE = "retry";
const callsDir = await mkdtemp(join(tmpdir(), "opencode-omp-smoke-"));
process.env.FAKE_OC_CALLS = join(callsDir, "calls.txt");

// ---------------------------------------------------------------------------
// Path 5: retry with an action (free-tier limit; the stream stays open)
// ---------------------------------------------------------------------------

{
  const message = turnError(await drain(streamSimple(model, context), "retry"), "retry");
  const expected = "opencode: Free usage limit reached.";
  if (message !== expected) throw new Error(`retry: errorMessage="${message}", expected "${expected}"`);

  // The session is released after the turn ends: interrupt first, since a DELETE leaves the retry loop running.
  let calls = "";
  for (let i = 0; i < 40 && !calls.includes("delete"); i++) {
    await Bun.sleep(50);
    calls = await readFile(process.env.FAKE_OC_CALLS, "utf8").catch(() => "");
  }
  if (calls !== "interrupt\ndelete\n") throw new Error(`retry: session release calls ${JSON.stringify(calls)}, expected interrupt then delete`);
  console.log(`✓ retry: free-tier retry → error("${message}") → interrupt, delete`);
}

delete process.env.FAKE_OC_CALLS;
await rm(callsDir, { recursive: true, force: true });

// ---------------------------------------------------------------------------
// Paths 7, 8 and 11: a retry an hour away, an event stream cut mid-reply, and
// a server that does not start
// ---------------------------------------------------------------------------

for (const [mode, expected] of [
  ["longwait", "opencode: Rate limit exceeded"],
  ["cutoff", "opencode: the event stream ended before the turn did"],
  ["noserve", "opencode serve exited with code 1 before it was ready: Error: Failed to start server. Is port 0 in use?"],
] as const) {
  await eventHandlers.get("session_shutdown")?.();
  process.env.FAKE_OC_MODE = mode;
  const message = turnError(await drain(streamSimple(model, context), mode), mode);
  if (message !== expected) throw new Error(`${mode}: errorMessage="${message}"`);
  console.log(`✓ ${mode}: error("${message}")`);
}

// ---------------------------------------------------------------------------
// Paths 9 and 10: the model calls opencode's own tools instead of writing a marker
// ---------------------------------------------------------------------------

{
  await eventHandlers.get("session_shutdown")?.();
  process.env.FAKE_OC_MODE = "native";
  const nativeCallsDir = await mkdtemp(join(tmpdir(), "opencode-omp-smoke-"));
  process.env.FAKE_OC_CALLS = join(nativeCallsDir, "calls.txt");
  const bash = { name: "bash", description: "Run a command", parameters: { type: "object", properties: { command: { type: "string" } } } };
  const withBash: Context = { ...contextWithTools, tools: [...contextWithTools.tools!, bash] as Tool[] };

  const events = await drain(streamSimple(model, withBash), "native");
  const calls = events.filter((e) => e.type === "toolcall_end").map((e) => {
    const { name, arguments: args } = e.toolCall as Record<string, unknown>;
    return { name, args };
  });
  const expected = [
    { name: "read", args: { path: "src/a.ts", offset: 5 } },
    { name: "read", args: { path: "/etc/hostname" } },
    { name: "bash", args: { command: "cd '/tmp/it'\\''s' && ls", timeout: 2 } },
  ];
  if (JSON.stringify(calls) !== JSON.stringify(expected)) throw new Error(`native: tool calls ${JSON.stringify(calls)}`);
  const last = events.at(-1)!;
  if (last.type !== "done" || last.reason !== "toolUse") throw new Error(`native: ended as ${JSON.stringify(last.type)} ${String(last.reason)}`);
  if (JSON.stringify(last.message).includes("Permission denied")) throw new Error("native: opencode's denial leaked into the reply");

  let released = "";
  for (let i = 0; i < 40 && !released.includes("delete"); i++) {
    await Bun.sleep(50);
    released = await readFile(process.env.FAKE_OC_CALLS, "utf8").catch(() => "");
  }
  if (released !== "interrupt\ndelete\n") throw new Error(`native: session release calls ${JSON.stringify(released)}`);
  delete process.env.FAKE_OC_CALLS;
  await rm(nativeCallsDir, { recursive: true, force: true });
  console.log("✓ native: opencode read/shell calls → toolcall_end(read, read, bash) → done(toolUse) → interrupt, delete");
}

{
  await eventHandlers.get("session_shutdown")?.();
  process.env.FAKE_OC_MODE = "nativeoff";
  const nativeCallsDir = await mkdtemp(join(tmpdir(), "opencode-omp-smoke-"));
  process.env.FAKE_OC_CALLS = join(nativeCallsDir, "calls.txt");
  const events = await drain(streamSimple(model, contextWithTools), "nativeoff");
  const last = events.at(-1)!;
  if (events.some((e) => e.type === "toolcall_end")) throw new Error("nativeoff: called a tool OMP does not offer");
  if (last.type !== "done" || last.reason !== "stop" || !JSON.stringify(last.message).includes("No shell here."))
    throw new Error(`nativeoff: ended as ${JSON.stringify(last)}`);
  const replies = await readFile(process.env.FAKE_OC_CALLS, "utf8");
  if (!replies.startsWith("per-1 reject Permission denied: shell\n")) throw new Error(`nativeoff: calls ${JSON.stringify(replies)}`);
  delete process.env.FAKE_OC_CALLS;
  await rm(nativeCallsDir, { recursive: true, force: true });
  console.log("✓ nativeoff: no OMP bash → call rejected → the model's reply, done(stop)");
}

// Kill server so the process exits cleanly.
await eventHandlers.get("session_shutdown")?.();
rmSync(fixturesPath, { force: true });

console.log("\nAll smoke tests passed.");
