/** Verified representative native fixtures for the pinned `@cline/sdk`
 * contract (issue #443).
 *
 * Every fixture here is typed directly against the installed package's real
 * public declarations — derived from the actual `ClineCore` method return
 * signatures and the SDK's exported types — never from handwritten mirror
 * types or casts. `npm run typecheck` (tsc over `tests/`, run in CI) fails
 * when a fixture stops satisfying the pinned contract, and the representative
 * negative cases in `contract.test.ts` demonstrate the rejection at the type
 * level.
 *
 * The serialized export (`native-fixtures.json`, committed) is the single
 * verified shape source shared with the Python adapter tests
 * (`tests/fakes/native_cline_fixtures.py`); the contract test keeps the
 * export byte-for-byte in sync with these typed fixtures. Fixtures cover the
 * fields and variants the bridge and Python adapter consume plus
 * representative declared optionals. Opaque surfaces without public types
 * (`run.enqueue`/`run.list`/`session.resume` replies, Hub event envelope
 * payloads) deliberately have no fixture here: their shapes are grounded in
 * pinned-source and qualification evidence instead — see
 * `QUALIFICATION-0-2-1.md`, the adapter qualification record, and the
 * hub/observation tests.
 */

import { ClineCore } from "@cline/sdk";
import type {
  MessageWithMetadata,
  ProviderCatalogResponse,
  ProviderListItem,
  ProviderModel,
  ProviderModelsResponse,
} from "@cline/shared";
// The pinned @cline/shared 0.2.1 public index does not re-export the Agent*
// family (AgentResult/AgentEvent), so `@cline/core`'s own re-exports of them
// fail and collapse to `any` (hidden by skipLibCheck). The `@cline/sdk-internal`
// path mapping in `tsconfig.contract.json` reads the pinned package's actual
// declaration file directly, keeping these types real — a documented
// workaround for the pinned packaging, never a handwritten mirror.
import type { AgentResult, AgentUsageEvent } from "@cline/sdk-internal/agents/types";

import { toPlainJson } from "../../src/bridge.js";

/** Native types derived from the installed SDK's real public declarations —
 * these fail to compile when the pinned declarations change. */
export type NativeConversationMessages = Awaited<ReturnType<ClineCore["readMessages"]>>;
export type NativeSendResult = AgentResult;
export type NativeStartResult = Awaited<ReturnType<ClineCore["start"]>>;
export type NativeSessionRecord = NonNullable<Awaited<ReturnType<ClineCore["get"]>>>;
export type NativeUsageSummary = NonNullable<Awaited<ReturnType<ClineCore["getAccumulatedUsage"]>>>;
export type NativeAgentUsageEvent = AgentUsageEvent;

/** Verified conversation messages covering the declared message/content
 * variants the adapter consumes: string content, joined text blocks,
 * unconsumed tool blocks, blank content, and the declared optional
 * `agent`/`sessionId`/`modelInfo`/`metrics`/`metadata` fields. */
const USER_TEXT_MESSAGE = {
  id: "m1",
  role: "user",
  content: "Reviewer message one.",
  ts: 1,
} satisfies MessageWithMetadata;

const ASSISTANT_BLOCK_MESSAGE = {
  id: "m2",
  role: "assistant",
  content: [
    { type: "text", text: "Reviewer message two." },
    { type: "tool_use", id: "t1", name: "read_file", input: { path: "/workspace/task" } },
    { type: "text", text: "Trailing commentary." },
  ],
  ts: 2,
  metadata: { internal: { detail: 1 } },
} satisfies MessageWithMetadata;

const TOOL_RESULT_MESSAGE = {
  id: "m3",
  role: "assistant",
  content: [
    { type: "tool_result", tool_use_id: "t1", name: "read_file", content: "tool result body" },
  ],
  ts: 3,
} satisfies MessageWithMetadata;

const BLANK_CONTENT_MESSAGE = {
  id: "m4",
  role: "assistant",
  content: "   ",
  ts: 4,
} satisfies MessageWithMetadata;

const REPLAY_SUMMARY_MESSAGE = {
  id: "m5",
  role: "assistant",
  agent: "orchestrator",
  sessionId: "cline-session-1",
  content: [{ type: "text", text: "Assistant replay summary." }],
  modelInfo: { id: "model-a", provider: "provider-a", family: "anthropic" },
  metrics: { inputTokens: 10, outputTokens: 5, cost: 0.01 },
  metadata: { activity: [1, { kind: "tool" }, null] },
  ts: 5,
} satisfies MessageWithMetadata;

export const CONVERSATION_MESSAGES = [
  USER_TEXT_MESSAGE,
  ASSISTANT_BLOCK_MESSAGE,
  TOOL_RESULT_MESSAGE,
  BLANK_CONTENT_MESSAGE,
  REPLAY_SUMMARY_MESSAGE,
] satisfies NativeConversationMessages;

/** The pinned successful `AgentResult` (every declared required field present;
 * the declared contract carries no `error` payload — the adapter consumes
 * `finishReason`/`text` only). */
export const SEND_RESULT = {
  text: "final answer",
  usage: { inputTokens: 10, outputTokens: 5, cacheReadTokens: 0, cacheWriteTokens: 0, totalCost: 0.02 },
  messages: [ASSISTANT_BLOCK_MESSAGE, TOOL_RESULT_MESSAGE],
  toolCalls: [
    {
      id: "t1",
      name: "read_file",
      input: { path: "/workspace/task" },
      output: "file body",
      durationMs: 12,
      startedAt: new Date("2026-01-02T03:04:05.678Z"),
      endedAt: new Date("2026-01-02T03:04:05.690Z"),
    },
  ],
  iterations: 3,
  finishReason: "completed",
  model: { id: "model-a", provider: "provider-a" },
  startedAt: new Date("2026-01-02T03:04:05.678Z"),
  endedAt: new Date("2026-01-02T03:04:10.678Z"),
  durationMs: 5000,
} satisfies NativeSendResult;

/** The pinned non-success `AgentResult` with the declared `aborted`
 * interruption finish reason (`SDK_INTERRUPTED_FINISH_REASON`). */
export const ABORTED_SEND_RESULT = {
  text: "interrupted turn",
  usage: { inputTokens: 4, outputTokens: 2, cacheReadTokens: 0, cacheWriteTokens: 0, totalCost: 0.004 },
  messages: [ASSISTANT_BLOCK_MESSAGE],
  toolCalls: [],
  iterations: 1,
  finishReason: "aborted",
  model: { id: "model-a", provider: "provider-a" },
  startedAt: new Date("2026-01-02T03:04:05.678Z"),
  endedAt: new Date("2026-01-02T03:04:06.678Z"),
  durationMs: 1000,
} satisfies NativeSendResult;

/** The pinned `StartSessionResult` with a legitimately absent optional
 * `result` (no initial turn executed). */
export const START_RESULT = {
  sessionId: "cline-session-1",
  manifest: {
    version: 1,
    session_id: "cline-session-1",
    source: "core",
    pid: 4242,
    started_at: "2026-01-02T03:04:05.678Z",
    status: "running",
    interactive: true,
    provider: "provider-a",
    model: "model-a",
    cwd: "/workspace/task",
    workspace_root: "/workspace/task",
    enable_tools: true,
    enable_spawn: false,
    enable_teams: false,
    messages_path: "/workspace/task/.cline/sessions/cline-session-1/messages.jsonl",
  },
  manifestPath: "/workspace/task/.cline/sessions/cline-session-1/manifest.json",
  messagesPath: "/workspace/task/.cline/sessions/cline-session-1/messages.jsonl",
} satisfies NativeStartResult;

/** The pinned session record (`get` reply) — the declared required shape with
 * the declared `SessionStatus`/`SessionSource` vocabulary. */
export const SESSION_RECORD = {
  sessionId: "cline-session-1",
  isSubagent: false,
  pid: 4242,
  startedAt: "2026-01-02T03:04:05.678Z",
  endedAt: null,
  exitCode: null,
  source: "core",
  status: "running",
  interactive: true,
  provider: "provider-a",
  model: "model-a",
  cwd: "/workspace/task",
  workspaceRoot: "/workspace/task",
  enableTools: true,
  enableSpawn: false,
  enableTeams: false,
  messagesPath: "/workspace/task/.cline/sessions/cline-session-1/messages.jsonl",
  updatedAt: "2026-01-02T03:05:05.678Z",
  metadata: { title: "OpenOrc Producer session" },
} satisfies NativeSessionRecord;

/** The pinned accumulated-usage summary with both declared scopes and every
 * declared `SessionAccumulatedUsage` field. */
export const USAGE_SUMMARY = {
  usage: { inputTokens: 100, outputTokens: 40, cacheReadTokens: 0, cacheWriteTokens: 0, totalCost: 0.02 },
  aggregateUsage: { inputTokens: 150, outputTokens: 60, cacheReadTokens: 5, cacheWriteTokens: 1, totalCost: 0.03 },
} satisfies NativeUsageSummary;

/** The pinned `agent_event` usage event (`AgentUsageEvent`) — the per-turn
 * figures and accumulated totals the activity projection consumes. */
export const AGENT_USAGE_EVENT = {
  type: "usage",
  inputTokens: 10,
  outputTokens: 20,
  cacheReadTokens: 5,
  cacheWriteTokens: 6,
  cost: 0.01,
  totalInputTokens: 100,
  totalOutputTokens: 200,
  totalCacheReadTokens: 50,
  totalCacheWriteTokens: 60,
  totalCost: 0.5,
} satisfies NativeAgentUsageEvent;

/** A fully populated declared provider/model record carrying every
 * secret-bearing and irrelevant field the pinned `providers.list` /
 * `providers.models.list` replies embed, in the declared vocabulary
 * (`ProviderAuthInfo`, `ProviderModel` facts, `ModelToolName` — the typed
 * check rejects promotional or invented shapes). */
export const DISCOVERY_MODEL = {
  id: "anthropic/claude-sonnet-4",
  name: "Claude Sonnet 4",
  description: "balanced model",
  operation: "language",
  contextWindow: 200000,
  supportsAttachments: true,
  supportsVision: true,
  supportsReasoning: true,
  operationModes: ["streaming"],
  inputModalities: ["text", "image"],
  outputModalities: ["text"],
  featured: { tier: "recommended", rank: 1, tags: ["NEW"] },
} satisfies ProviderModel;

export const DISCOVERY_PROVIDER = {
  id: "anthropic",
  name: "Anthropic",
  enabled: true,
  configured: true,
  models: 12,
  apiKey: "sk-ant-SECRET-VALUE",
  oauthAccessTokenPresent: true,
  configValues: { apiKey: "SECRET", baseUrl: "https://api.example" },
  auth: { providerId: "anthropic" },
  baseUrl: "https://api.anthropic.com",
  authDescription: "how auth works",
  baseUrlDescription: "where to reach it",
  configFields: [{ path: "apiKey", label: "API key", type: "password", secret: true }],
  modelList: [DISCOVERY_MODEL],
  color: "#ff0000",
  letter: "A",
  family: "anthropic",
  protocol: "anthropic",
  client: "anthropic",
  capabilities: ["streaming", "vision"],
  modelTools: ["web_search"],
} satisfies ProviderListItem;

export const PROVIDERS_LIST_REPLY = {
  providers: [DISCOVERY_PROVIDER],
  settingsPath: "/home/user/.cline/settings.json",
  voiceInput: { providerId: "anthropic", modelId: "m" },
} satisfies ProviderCatalogResponse;

export const MODELS_LIST_REPLY = {
  providerId: "anthropic",
  models: [DISCOVERY_MODEL],
} satisfies ProviderModelsResponse;

/** The verified fixture aggregate exported as the shared JSON contract. */
export const NATIVE_CONTRACT_FIXTURES = {
  conversationMessages: CONVERSATION_MESSAGES,
  sendResult: SEND_RESULT,
  abortedSendResult: ABORTED_SEND_RESULT,
  startResult: START_RESULT,
  sessionRecord: SESSION_RECORD,
  usageSummary: USAGE_SUMMARY,
  agentUsageEvent: AGENT_USAGE_EVENT,
  providerCatalogReply: PROVIDERS_LIST_REPLY,
  providerModelsReply: MODELS_LIST_REPLY,
};

/** The bridge's own native-JSON serialization applied to the typed fixtures —
 * Dates become ISO strings exactly as the live bridge would forward them. */
export function serializedNativeFixtures(): Record<string, unknown> {
  // The aggregate is always a plain object; this boundary cast only records
  // that fact and never weakens the fixture typing above.
  return toPlainJson(NATIVE_CONTRACT_FIXTURES) as Record<string, unknown>;
}
