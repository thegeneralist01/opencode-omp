#!/usr/bin/env bun
/**
 * Fake opencode binary for smoke testing.
 *
 * Handles:
 *   models opencode  — model discovery
 *   serve --port=N   — the part of the 2.x HTTP API the bridge calls
 *
 * IMPORTANT: `FAKE_OC_MODE` is read per-request inside `buildSseBody()`, NOT
 * captured at server startup. The smoke test kills the singleton server between
 * cases and spawns a fresh child that inherits the updated env var.
 *
 * Modes
 * ─────
 * prose     Another session's events are ignored; the fragment's final text
 *           completes what the deltas left out.
 * toolcall  Gating buffer detects '<', no tool context, tool-only output.
 * mixed     Tool-capable turn: reasoning through thinking_*, the final
 *           reasoning text completes the delta, no text_delta at all.
 * error     session.execution.failed ends the turn with its message.
 * retry     A backoff retry, then a free-tier limit; the stream stays open,
 *           as opencode waits to retry.
 * longwait  A rate-limit retry an hour away.
 * cutoff    The event stream closes before the turn ends.
 * native    The model calls opencode's own read and shell; the calls wait for
 *           approval and the stream stays open.
 * nativeoff A shell call waits the same way; the model replies once the bridge
 *           has rejected it.
 * noserve   The server exits at once. So does every mode when the bridge names
 *           a port instead of 0, as if that port were in use.
 *
 * FAKE_OC_CALLS, when set, names a file that gets one line per permission
 * reply, interrupt and delete request, so a test can see what the bridge did.
 */

import { appendFileSync } from "node:fs";

const args = process.argv.slice(2);

// ── model discovery ───────────────────────────────────────────────────────────
if (args[0] === "models") {
  console.log("opencode/deepseek-v4-flash-free");
  console.log("opencode/big-pickle");
  process.exit(0);
}

// ── HTTP serve (opencode 2.x API) ─────────────────────────────────────────────
if (args[0] === "serve") {
  const portArg = args.find((a) => a.startsWith("--port=")) ?? "--port=49000";
  const port = parseInt(portArg.slice("--port=".length), 10);

  if (port !== 0 || process.env.FAKE_OC_MODE === "noserve") {
    console.error(`Error: Failed to start server. Is port ${port} in use?`);
    process.exit(1);
  }

  const SESSION_ID = "test-session";
  const ASST_MSG_ID = "asst-msg-1";
  const password = process.env.OPENCODE_PASSWORD;
  if (!password) {
    console.error("fake opencode serve: OPENCODE_PASSWORD is not set");
    process.exit(1);
  }
  const authorization = `Basic ${Buffer.from(`opencode:${password}`).toString("base64")}`;

  // Smoke-test probe: the session and prompt bodies and the generated agent config.
  // The Zen free tier rejects requests that drop bash/read (#49723), so the
  // smoke test asserts this extension keeps both tools advertised.
  const fixturesFile = process.env.FAKE_OC_FIXTURES;
  let sessionBody: unknown;
  let openStream: ReadableStreamDefaultController<Uint8Array> | undefined;

  function sseEvent(type: string, data: unknown): string {
    return `data: ${JSON.stringify({ id: "evt", type, data })}\n\n`;
  }
  const own = (type: string, data: Record<string, unknown> = {}) => sseEvent(type, { sessionID: SESSION_ID, ...data });
  const other = (type: string, data: Record<string, unknown> = {}) => sseEvent(type, { sessionID: "other-session", ...data });
  const text = (type: "delta" | "ended", value: string, ordinal = 0) =>
    own(`session.text.${type}`, { assistantMessageID: ASST_MSG_ID, ordinal, [type === "delta" ? "delta" : "text"]: value });
  const reasoning = (type: "delta" | "ended", value: string) =>
    own(`session.reasoning.${type}`, { assistantMessageID: ASST_MSG_ID, ordinal: 0, [type === "delta" ? "delta" : "text"]: value });
  const retry = (type: string, message: string, waitMs: number) =>
    own("session.retry.scheduled", { assistantMessageID: ASST_MSG_ID, attempt: 2, at: Date.now() + waitMs, error: { type, message } });
  const succeeded = () => own("session.execution.succeeded");
  const nativeCall = (id: string, name: string, input: Record<string, unknown>) => [
    own("session.tool.input.started", { assistantMessageID: ASST_MSG_ID, id, name }),
    own("session.tool.called", { assistantMessageID: ASST_MSG_ID, id, input, executed: false }),
  ];
  const asked = (request: string, action: string, call: string) =>
    own("permission.asked", { id: request, action, resources: ["*"], source: { type: "tool", messageID: ASST_MSG_ID, id: call } });

  function buildSseBody(): string {
    const mode = process.env.FAKE_OC_MODE ?? "prose";
    const connected = sseEvent("server.connected", { stream: "s" }) + ": heartbeat\n\n";

    if (mode === "prose") {
      return connected + [
        other("session.text.delta", { assistantMessageID: "x", ordinal: 0, delta: "DECOY DELTA" }),
        other("session.execution.failed", { error: { type: "unknown", message: "DECOY FAILURE" } }),
        text("delta", "Hello"),
        text("delta", ", world"),
        // "!" arrives only in the fragment's final text.
        text("ended", "Hello, world!"),
        succeeded(),
      ].join("");
    }

    if (mode === "error") {
      return connected + [
        own("session.execution.started"),
        own("session.execution.failed", { error: { type: "unknown", message: "Model not found: opencode/no-such-model" } }),
      ].join("");
    }

    // A backoff retry of this turn and another session's limit must not end it; its own limit does.
    if (mode === "retry") {
      return connected + [
        other("session.retry.scheduled", { at: Date.now(), error: { type: "provider.free-limit", message: "not this turn" } }),
        retry("provider.rate-limit", "slow down", 2_000),
        retry("provider.free-limit", "Free usage limit reached.", 2_000),
      ].join("");
    }

    if (mode === "longwait") return connected + retry("provider.rate-limit", "Rate limit exceeded", 3_600_000);

    if (mode === "cutoff") return connected + text("delta", "half a rep");

    if (mode === "native") {
      return connected + [
        ...nativeCall("call-1", "read", { path: `${process.cwd()}/src/a.ts`, offset: 5 }),
        asked("per-1", "read", "call-1"),
        ...nativeCall("call-2", "read", { path: "/etc/hostname" }),
        asked("per-2", "external_directory", "call-2"),
        ...nativeCall("call-3", "shell", { command: "ls", workdir: "/tmp/it's", timeout: 1500 }),
        own("session.step.streamed", { assistantMessageID: ASST_MSG_ID }),
        asked("per-3", "external_directory", "call-3"),
      ].join("");
    }

    if (mode === "nativeoff") {
      return connected + [
        ...nativeCall("call-1", "shell", { command: "ls" }),
        own("session.step.streamed", { assistantMessageID: ASST_MSG_ID }),
        asked("per-1", "shell", "call-1"),
      ].join("");
    }

    if (mode === "toolcall") {
      return connected + [
        text("delta", '<omp_tool_call>{"name":"bash","arguments":{"command":"echo hi"}}</omp_tool_call>'),
        succeeded(),
      ].join("");
    }

    // mixed (hasTool=true: buffer text, route reasoning, emit only the tool call)
    return connected + [
      reasoning("delta", "The user wants to explore the repo."),
      // The rest of the reasoning arrives only in the fragment's final text.
      reasoning("ended", "The user wants to explore the repo. I should read it."),
      text("delta", "Let me read the directory."),
      text("delta", '\n<omp_tool_call>{"name":"read","arguments":{"i":"explore","path":"."}}</omp_tool_call>'),
      succeeded(),
    ].join("");
  }

  function record(call: string): void {
    if (process.env.FAKE_OC_CALLS) appendFileSync(process.env.FAKE_OC_CALLS, `${call}\n`);
  }

  const server = Bun.serve({
    port,
    idleTimeout: 0,
    async fetch(req) {
      const path = new URL(req.url).pathname;
      if (req.headers.get("authorization") !== authorization) return new Response("unauthorized", { status: 401 });
      if (req.method === "POST" && path === "/api/session") {
        sessionBody = await req.json().catch(() => undefined);
        return Response.json({ data: { id: SESSION_ID } });
      }
      if (req.method === "GET" && path === "/api/event") {
        const body = buildSseBody();
        const headers = { "Content-Type": "text/event-stream", "Cache-Control": "no-cache" };
        if (!["retry", "longwait", "native", "nativeoff"].includes(process.env.FAKE_OC_MODE ?? "")) {
          return new Response(body, { headers });
        }
        // Like opencode, keep the stream open while the session waits to retry or goes on working.
        const open = new ReadableStream<Uint8Array>({
          start(controller) {
            openStream = controller;
            controller.enqueue(new TextEncoder().encode(body));
          },
        });
        return new Response(open, { headers });
      }
      if (req.method === "POST" && path === `/api/session/${SESSION_ID}/prompt`) {
        const prompt = await req.json().catch(() => undefined);
        if (fixturesFile) {
          const agentFile = await Bun.file(".opencode/agents/omp-model.md").text().catch(() => "");
          const config = await Bun.file(".opencode/opencode.json").json().catch(() => undefined);
          await Bun.write(fixturesFile, JSON.stringify({ session: sessionBody, prompt, agentFile, config }));
        }
        return Response.json({ data: { id: "msg-1" } });
      }
      if (req.method === "POST" && path.startsWith(`/api/session/${SESSION_ID}/permission/`) && path.endsWith("/reply")) {
        const { decision, message } = (await req.json()) as { decision?: string; message?: string };
        record(`${path.split("/").at(-2)} ${decision} ${message}`);
        openStream?.enqueue(new TextEncoder().encode(text("ended", "No shell here.", 1) + succeeded()));
        return new Response(null, { status: 204 });
      }
      if (req.method === "POST" && path === `/api/session/${SESSION_ID}/interrupt`) { record("interrupt"); return Response.json({}); }
      if (req.method === "DELETE" && path === `/api/session/${SESSION_ID}`) { record("delete"); return new Response(null, { status: 204 }); }
      return new Response("not found", { status: 404 });
    },
  });

  console.log(`server listening on http://127.0.0.1:${server.port}`);
}
