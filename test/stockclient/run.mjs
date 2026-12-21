// Holds a multi-turn conversation with a backend through an unmodified
// @ag-ui/client HttpAgent, the way a stock AG-UI frontend would.
//
//   BASE_URL=http://localhost:8080 TOKEN=... node run.mjs
//
// The backend's default profile must be the scripted agent.
import { randomUUID } from "node:crypto";
import { HttpAgent } from "@ag-ui/client";

const base = (process.env.BASE_URL ?? "http://localhost:8080").replace(/\/$/, "");
const headers = { Authorization: `Bearer ${process.env.TOKEN ?? ""}` };

function fail(message) {
  console.error(`FAIL: ${message}`);
  process.exit(1);
}

function check(condition, message) {
  if (!condition) fail(message);
}

// A prompt the scripted agent acts out.
function script(...steps) {
  return "fake-harness-script:" + Buffer.from(JSON.stringify({ steps })).toString("base64url");
}

async function canonical(threadId) {
  const res = await fetch(`${base}/v1/sessions/${threadId}/messages`, { headers });
  check(res.ok, `GET /messages answered ${res.status}`);
  return res.json();
}

// The client's list, as it would send it, must be the server's history.
async function sameHistory(agent, turn) {
  const mine = agent.messages.filter((m) => m.role !== "activity").map((m) => `${m.role}:${m.id}`);
  const theirs = (await canonical(agent.threadId)).messages.map((m) => `${m.role}:${m.id}`);
  check(
    JSON.stringify(mine) === JSON.stringify(theirs),
    `turn ${turn}: the client holds ${JSON.stringify(mine)} but the server ${JSON.stringify(theirs)}`,
  );
}

async function turn(agent, n, prompt) {
  const seen = [];
  let failure;
  agent.addMessage({ id: randomUUID(), role: "user", content: prompt });
  await agent.runAgent(
    {},
    {
      onEvent: ({ event }) => void seen.push(event.type),
      onRunFailed: ({ error }) => void (failure = error),
    },
  );
  check(!failure, `turn ${n}: the client rejected the stream: ${failure?.message}`);
  check(seen[0] === "RUN_STARTED", `turn ${n}: first event was ${seen[0]}`);
  return seen;
}

const agent = new HttpAgent({ url: `${base}/v1/sessions`, headers, threadId: `stock-${randomUUID()}` });

// Turn 1: reasoning, text in pieces, a tool call with its result, more text.
let seen = await turn(agent, 1, script(
  { think: "The user wants a greeting." },
  { say: "Hello! Let me look something up.", chunks: 5 },
  { tool: { id: "call-1", title: "lookup", input: { q: "greeting" }, output: "found it" } },
  { say: "Here is what I found." },
));
check(seen.at(-1) === "RUN_FINISHED", `turn 1 ended with ${seen.at(-1)}`);
const texts = agent.messages.filter((m) => m.role === "assistant" && m.content).map((m) => m.content);
check(
  JSON.stringify(texts) === JSON.stringify(["Hello! Let me look something up.", "Here is what I found."]),
  `turn 1 assistant text was ${JSON.stringify(texts)}`,
);
const call = agent.messages.flatMap((m) => m.toolCalls ?? []).find((c) => c.id === "call-1");
check(call?.function.name === "lookup" && call.function.arguments === '{"q":"greeting"}', `turn 1 tool call was ${JSON.stringify(call)}`);
check(agent.messages.some((m) => m.role === "tool" && m.toolCallId === "call-1" && m.content === "found it"), "turn 1 has no tool result");
check(agent.messages.some((m) => m.role === "reasoning"), "turn 1 has no reasoning message");
await sameHistory(agent, 1);

// Turn 2: the client resends everything it holds; the server must accept it.
seen = await turn(agent, 2, script({ plan: [{ content: "answer", priority: "high", status: "in_progress" }] }, { say: "Second answer." }));
check(seen.at(-1) === "RUN_FINISHED", `turn 2 ended with ${seen.at(-1)}`);
check(agent.messages.at(-1).content === "Second answer." || agent.messages.some((m) => m.content === "Second answer."), "turn 2 answer is missing");
await sameHistory(agent, 2);

// Turn 3: a failing turn ends with RUN_ERROR, which the client accepts.
seen = await turn(agent, 3, script({ say: "This will not end well." }, { fail: { code: -32000, message: "model unavailable" } }));
check(seen.at(-1) === "RUN_ERROR", `turn 3 ended with ${seen.at(-1)}`);
await sameHistory(agent, 3);

// Turn 4: the conversation goes on after the failure, without a script.
seen = await turn(agent, 4, "plain words");
check(seen.at(-1) === "RUN_FINISHED", `turn 4 ended with ${seen.at(-1)}`);
check(agent.messages.at(-1).content === "echo: plain words", `turn 4 answered ${JSON.stringify(agent.messages.at(-1))}`);
await sameHistory(agent, 4);

const runs = await (await fetch(`${base}/v1/sessions/${agent.threadId}/runs`, { headers })).json();
check(runs.items.length === 4, `the session has ${runs.items.length} runs, want 4`);
check(
  JSON.stringify(runs.items.map((r) => r.status)) === JSON.stringify(["succeeded", "succeeded", "failed", "succeeded"]),
  `run statuses were ${JSON.stringify(runs.items.map((r) => r.status))}`,
);
await fetch(`${base}/v1/sessions/${agent.threadId}/close`, { method: "POST", headers });
console.log(`ok: 4 turns, ${agent.messages.length} messages, thread ${agent.threadId}`);
