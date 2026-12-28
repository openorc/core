/** The bridge core: fixed JSON-RPC 2.0 method surface over an injected SDK
 * client (issue #72 §2).
 *
 * `BridgeCore` is SDK-free: it consumes the structural `BridgeSdkClient`
 * surface, maps wire parameters onto it, forwards SDK observations as plain
 * JSON, classifies native failures into the D2 error classes, and preserves
 * request IDs across out-of-order completion. It never serializes all SDK
 * work behind one operation: requests are dispatched independently, event
 * forwarding stays live during in-flight sends, and the bridge makes no
 * retry, resend, reconnect, or session-replacement decisions.
 *
 * Wire methods (fixed): `connect`, `start`, `resume`, `send`, `stop`,
 * `abort`, `get`, `read_messages`, `list_history`, `get_accumulated_usage`,
 * `subscribe`, `unsubscribe`, `dispose`, plus the Hub-native
 * admission/observation methods `enqueue`, `list_runs`, and `subscribe_hub`
 * (issue #321) and the session-independent discovery reads `list_providers`
 * and `list_provider_models` (issue #409). Asynchronous SDK session events
 * are emitted as `cline.event`
 * notifications carrying the subscription handle, exact event session
 * identity, safe machine kind, and the unchanged JSON payload; asynchronous
 * Hub event envelopes are emitted as `cline.hub_event` notifications carrying
 * the subscription handle and the envelope's own session identity, event
 * name, durable-log sequence, and unchanged payload. Both notifications are
 * gated by a strict native event-type allowlist (issue #590): only the event
 * kinds the qualified Python consumers interpret are serialized, and raw
 * streaming deltas, unqualified nested agent events, and unknown kinds are
 * dropped before any frame is built.
 */

import {
  classifyNativeError,
  WireBackendError,
  WireProtocolError,
  wireErrorBody,
  NOT_ATTACHED_ERROR_CODE,
} from "./errors.js";
import {
  validateAbortParams,
  validateConnectParams,
  validateEnqueueParams,
  validateListProviderModelsParams,
  validateListRunsParams,
  validateResumeParams,
  validateSendParams,
  validateStartParams,
  validateSubscribeParams,
  validateUnsubscribeParams,
} from "./params.js";
import { errorResponseFrame, eventNotificationFrame, LineSplitter, parseLine, responseFrame } from "./protocol.js";
import type {
  JsonObject,
  JsonValue,
  WireHubEventParams,
  WireProvider,
  WireProviderModel,
  WireRemoteConfig,
  WireRunAdmission,
  WireSessionEventParams,
} from "./types.js";
import {
  type WireReasoningEffort,
} from "./types.js";
import { isJsonObject, isNonEmptyString } from "./types.js";

/** The strict native event-type allowlist (issue #590), applied before any
 * wire serialization. It is the closed set of native event kinds today's
 * qualified Python consumers interpret: the Hub run start/terminal
 * classification and the liveness tracker (hub_projection.py /
 * telemetry_live.py), and the session activity projection plus the usage
 * pulse derived from it (activity.py / hub_observation.py). Everything else
 * — raw assistant/reasoning streaming deltas (including the unqualified
 * `chunk` kind), unqualified nested agent events, and unknown kinds — is
 * dropped before a frame is built and never reaches the Python dispatch
 * queues. Discriminator/content-type filtering only: surviving payloads are
 * still forwarded verbatim, and the consumers' own projections remain in
 * place. */
const HUB_EVENT_KIND_ALLOWLIST = new Set([
  "run.started",
  "run.completed",
  "run.failed",
  "run.aborted",
  "run.heartbeat",
]);

const SESSION_EVENT_KIND_ALLOWLIST = new Set(["agent_event", "status", "ended", "session_snapshot"]);

/** The nested agent-event discriminators the qualified projection can
 * interpret. `usage` is the qualifying usage/accounting signal; every other
 * qualified nested type is presentation traffic. */
const AGENT_EVENT_TYPE_ALLOWLIST = new Set([
  "content_start",
  "content_update",
  "content_end",
  "iteration_start",
  "iteration_end",
  "notice",
  "usage",
  "done",
  "error",
]);

/** The content types each content-kind nested agent event may carry for the
 * qualified projection. Streaming text/reasoning updates are raw deltas and
 * are never supported: only completed content ends become commentary, and
 * only tool updates are safe progress. */
const AGENT_CONTENT_TYPES: Readonly<Record<string, ReadonlySet<string>>> = {
  content_start: new Set(["reasoning", "tool"]),
  content_update: new Set(["tool"]),
  content_end: new Set(["reasoning", "tool", "text"]),
};

/** Whether one `agent_event` payload carries a nested agent event the
 * qualified projection can interpret. The nested discriminator and content
 * type are the only payload fields inspected here. */
function isQualifiedAgentEvent(payload: JsonObject): boolean {
  const nested = payload["event"];
  if (!isJsonObject(nested)) {
    return false;
  }
  const type = nested["type"];
  if (typeof type !== "string" || !AGENT_EVENT_TYPE_ALLOWLIST.has(type)) {
    return false;
  }
  const contentTypes = AGENT_CONTENT_TYPES[type];
  if (contentTypes === undefined) {
    return true;
  }
  const contentType = nested["contentType"];
  return typeof contentType === "string" && contentTypes.has(contentType);
}

/** Notification method carrying asynchronous SDK session events. */
export const EVENT_NOTIFICATION_METHOD = "cline.event";

/** Notification method carrying asynchronous Hub event envelopes (issue
 * #321). Fields are the Hub envelope's own values, forwarded verbatim. */
export const HUB_EVENT_NOTIFICATION_METHOD = "cline.hub_event";

/** SDK start config mapped from the D2 construction bundle.
 *
 * `enableSpawnAgent` / `enableAgentTeams` are deliberately absent: the D2
 * contract forbids synthesizing them and the pinned 0.2.1 runtime treats
 * absent runtime-feature flags as disabled (its own remote session-creation
 * path omits them too). `reasoningEffort` (issue #435) is the runtime-neutral
 * preference carried verbatim from the wire; the pinned SDK's native
 * `thinking`/`reasoningEffort` expansion happens only in `sdk-client.ts` at
 * the actual call boundary ("none" is the neutral explicit-off level, never
 * a native `reasoningEffort` value).
 */
export interface SdkStartConfigInput {
  providerId: string;
  modelId: string;
  mode: "plan" | "act";
  rules: string;
  systemPrompt: string;
  /** The paired construction working context, or both absent together as
   * the intentional native-workspace selection (issue #455): the pinned SDK
   * selects the session's neutral chat working context when both fields are
   * omitted from the construction payload. */
  cwd?: string;
  workspaceRoot?: string;
  enableTools: boolean;
  reasoningEffort?: WireReasoningEffort;
}

/** SDK start input mapped from the D2 `ClineStartRequest`. Fresh
 * construction only: same-ID reconstruction is the native `resume`
 * operation (issue #408), never a same-ID re-start carrying a transcript. */
export interface SdkStartInput {
  config: SdkStartConfigInput;
  interactive: boolean;
  toolPolicies: JsonObject;
}

/** SDK resume input mapped from the D2 `ClineResumeRequest` (issue #408):
 * the complete construction bundle the Hub's native `session.resume`
 * applies to the exact existing session with Hub-side saved-history
 * loading. No transcript is ever uploaded. */
export interface SdkResumeInput {
  sessionId: string;
  construction: {
    providerId: string;
    modelId: string;
    mode: "plan" | "act";
    rules: string;
    systemPrompt: string;
    /** The paired construction working context, or both absent together as
     * the intentional native-workspace selection (issue #455): the pinned
     * SDK selects the session's neutral chat working context when both
     * fields are omitted from the reconstruction payload. */
    cwd?: string;
    workspaceRoot?: string;
    enableTools: boolean;
    interactive: boolean;
    reasoningEffort?: WireReasoningEffort;
  };
  toolPolicies: JsonObject;
}

/** SDK resume result: the verified exact session identity of the restored
 * incarnation. */
export interface SdkResumeResult {
  sessionId: string;
}

/** SDK start result observed through the structural client surface. */
export interface SdkStartResult {
  sessionId: string;
  result?: unknown;
}

/** SDK session event observed through the structural client surface. */
export interface SdkSessionEvent {
  type: string;
  payload: unknown;
}

/** Raw Hub event envelope observed through the structural hub surface
 * (issue #321). Carries only the envelope's own fields — session identity,
 * durable-log sequence, event name, payload — never invented identity. */
export interface SdkHubEvent {
  event: string;
  sessionId?: string;
  sequence?: number;
  payload?: unknown;
}

/** Structural SDK client surface the bridge consumes (fake-friendly).
 *
 * Implementations return SDK-native values; the bridge converts them to
 * plain JSON. Native failures are thrown uncaught and classified by the
 * bridge boundary.
 */
export interface BridgeSdkClient {
  start(input: SdkStartInput): Promise<SdkStartResult>;
  /** Native same-session reconstruction (issue #408): the public
   * `NodeHubClient.command("session.resume", …)` surface with Hub-side
   * saved-history loading. Resolves with the verified exact restored
   * session identity; native refusals, transport failures, and timeouts are
   * thrown uncaught for boundary classification. Never a transcript upload
   * and never a retry — a lost reply is an uncertain outcome. */
  resume(input: SdkResumeInput): Promise<SdkResumeResult>;
  send(input: { sessionId: string; prompt: string }): Promise<unknown>;
  stop(sessionId: string): Promise<void>;
  abort(sessionId: string, reason?: unknown): Promise<void>;
  get(sessionId: string): Promise<unknown>;
  readMessages(sessionId: string): Promise<unknown[]>;
  listHistory(): Promise<unknown[]>;
  getAccumulatedUsage(sessionId: string): Promise<unknown>;
  subscribe(listener: (event: SdkSessionEvent) => void, options?: { sessionId?: string }): () => void;
  /** Hub-native nonblocking run admission (issue #321): the official
   * `NodeHubClient.command("run.enqueue", {prompt}, sessionId)` surface.
   * Resolves with the raw ok-reply payload for bridge-side verification;
   * native refusals, transport failures, and timeouts are thrown uncaught
   * for boundary classification. Deliberately distinct from `send`. */
  enqueue(input: { sessionId: string; prompt: string }): Promise<unknown>;
  /** Status-only Hub `run.list` observation: resolves with the raw ok-reply
   * payload for bridge-side `runs` extraction. */
  listRuns(sessionId: string | null): Promise<unknown>;
  /** Session-independent provider discovery read (issue #409): the public
   * `NodeHubClient.command("providers.list", …)` surface with ordinary
   * defaults. Resolves with the raw ok-reply payload for bridge-side
   * allowlisted projection. */
  listProviders(): Promise<unknown>;
  /** One provider's session-independent model discovery read (issue #409):
   * the public `NodeHubClient.command("providers.models.list", …)` surface
   * with ordinary defaults (no forced refresh). Resolves with the raw
   * ok-reply payload for bridge-side allowlisted projection and identity
   * validation. */
  listProviderModels(providerId: string): Promise<unknown>;
  /** Hub-event envelope subscription through the same hub client; async
   * because the hub attachment itself is established lazily on first hub
   * operation. */
  subscribeHub(
    listener: (event: SdkHubEvent) => void,
    options?: { sessionId?: string },
  ): Promise<() => void>;
  dispose(): Promise<void>;
}

/** Creates one SDK client attachment for the supplied remote inputs. */
export type BridgeClientFactory = (remote: WireRemoteConfig) => Promise<BridgeSdkClient>;

export interface BridgeCoreOptions {
  clientFactory: BridgeClientFactory;
  /** Writes one complete outbound JSON-RPC frame (called once per frame). */
  writeFrame: (frame: JsonObject) => void;
}

interface BridgeSubscription {
  id: string;
  filter: string | null;
  sdkUnsubscribe: () => void;
}

type JsonRpcId = string | number | null;

export class BridgeCore {
  private readonly clientFactory: BridgeClientFactory;
  private readonly writeFrame: (frame: JsonObject) => void;
  private readonly splitter = new LineSplitter();
  private client: BridgeSdkClient | null = null;
  private readonly subscriptions = new Map<string, BridgeSubscription>();
  private subscriptionCounter = 0;

  constructor(options: BridgeCoreOptions) {
    this.clientFactory = options.clientFactory;
    this.writeFrame = options.writeFrame;
  }

  /** Feed one raw inbound chunk (handles split and coalesced lines). */
  handleData(chunk: Uint8Array): void {
    for (const line of this.splitter.push(chunk)) {
      this.handleLine(line);
    }
  }

  /** Flush any trailing partial line at end of input. */
  handleEnd(): void {
    for (const line of this.splitter.flush()) {
      this.handleLine(line);
    }
  }

  private handleLine(line: string): void {
    const parsed = parseLine(line);
    if (parsed.type === "notification") {
      return;
    }
    if (parsed.type === "error") {
      this.writeFrame(errorResponseFrame(null, wireErrorBody(parsed.error)));
      return;
    }
    const { id, method, params } = parsed.request;
    void this.dispatch(id, method, params);
  }

  private respond(id: JsonRpcId, result: JsonValue): void {
    this.writeFrame(responseFrame(id, result));
  }

  private fail(id: JsonRpcId, error: unknown): void {
    this.writeFrame(errorResponseFrame(id, wireErrorBody(error)));
  }

  private async dispatch(id: JsonRpcId, method: string, params: unknown): Promise<void> {
    try {
      const result = await this.invoke(method, params);
      this.respond(id, result);
    } catch (error) {
      this.fail(id, error);
    }
  }

  private requireClient(): BridgeSdkClient {
    if (this.client === null) {
      throw new WireProtocolError("not_attached", NOT_ATTACHED_ERROR_CODE);
    }
    return this.client;
  }

  private async invoke(method: string, params: unknown): Promise<JsonValue> {
    switch (method) {
      case "connect":
        return await this.connect(params);
      case "start":
        return await this.start(params);
      case "resume":
        return await this.resume(params);
      case "send":
        return await this.send(params);
      case "stop":
        return await this.stop(params);
      case "abort":
        return await this.abort(params);
      case "get":
        return await this.get(params);
      case "read_messages":
        return await this.readMessages(params);
      case "list_history":
        return await this.listHistory();
      case "get_accumulated_usage":
        return await this.getAccumulatedUsage(params);
      case "subscribe":
        return await this.subscribe(params);
      case "unsubscribe":
        return await this.unsubscribe(params);
      case "enqueue":
        return await this.enqueue(params);
      case "list_runs":
        return await this.listRuns(params);
      case "list_providers":
        return await this.listProviders();
      case "list_provider_models":
        return await this.listProviderModels(params);
      case "subscribe_hub":
        return await this.subscribeHub(params);
      case "dispose":
        return await this.dispose();
      default:
        throw new WireProtocolError("method_not_found");
    }
  }

  private async guarded<T>(operation: string, work: () => Promise<T>): Promise<T> {
    try {
      return await work();
    } catch (error) {
      if (error instanceof WireBackendError || error instanceof WireProtocolError) {
        throw error;
      }
      throw classifyNativeError(operation, error);
    }
  }

  private async connect(params: unknown): Promise<JsonValue> {
    const remote = validateConnectParams(params);
    const previous = this.client;
    this.client = null;
    if (previous !== null) {
      // Releasing the replaced attachment is a local resource action; its
      // failure must not block the replacement and never affects external
      // Task sessions.
      await previous.dispose().catch(() => undefined);
    }
    await this.guarded("connect", async () => {
      this.client = await this.clientFactory(remote);
    });
    return null;
  }

  private async start(params: unknown): Promise<JsonValue> {
    const request = validateStartParams(params);
    const client = this.requireClient();
    const input: SdkStartInput = {
      config: {
        providerId: request.provider_id,
        modelId: request.model_id,
        mode: request.mode,
        rules: request.rules,
        systemPrompt: request.system_prompt,
        // Intentional native-workspace selection (issue #455): an omitted
        // pair stays absent from the config so the pinned SDK selects the
        // session's own neutral chat working context; an explicit pair is
        // forwarded verbatim.
        ...(request.cwd === undefined
          ? {}
          : { cwd: request.cwd, workspaceRoot: request.workspace_root }),
        enableTools: request.enable_tools,
        ...(request.reasoning_effort === undefined
          ? {}
          : { reasoningEffort: request.reasoning_effort }),
      },
      interactive: request.interactive,
      toolPolicies: request.tool_policies,
    };
    return await this.guarded("start", async () => {
      const result = await client.start(input);
      return {
        session_id: result.sessionId,
        result: result.result === undefined ? null : toPlainJson(result.result),
      };
    });
  }

  /** Native same-session reconstruction (issue #408): the wire `resume`
   * operation maps the complete construction bundle onto the public
   * `NodeHubClient.command("session.resume", …)` call — Hub-side saved
   * loading, no transcript upload. The verified exact restored identity is
   * the only success value; every native refusal, transport failure, or
   * timeout classifies at the boundary and never authorizes a resend. */
  private async resume(params: unknown): Promise<JsonValue> {
    const request = validateResumeParams(params);
    const client = this.requireClient();
    const input: SdkResumeInput = {
      sessionId: request.session_id,
      construction: {
        providerId: request.provider_id,
        modelId: request.model_id,
        mode: request.mode,
        rules: request.rules,
        systemPrompt: request.system_prompt,
        // Intentional native-workspace selection (issue #455): an omitted
        // pair stays absent from the reconstruction bundle so the pinned
        // SDK selects the session's own neutral chat working context; an
        // explicit pair is forwarded verbatim.
        ...(request.cwd === undefined
          ? {}
          : { cwd: request.cwd, workspaceRoot: request.workspace_root }),
        enableTools: request.enable_tools,
        interactive: request.interactive,
        ...(request.reasoning_effort === undefined
          ? {}
          : { reasoningEffort: request.reasoning_effort }),
      },
      toolPolicies: request.tool_policies,
    };
    return await this.guarded("resume", async () => {
      const result = await client.resume(input);
      return { session_id: result.sessionId };
    });
  }

  private async send(params: unknown): Promise<JsonValue> {
    const request = validateSendParams(params);
    const client = this.requireClient();
    return await this.guarded("send", async () => {
      const result = await client.send({ sessionId: request.session_id, prompt: request.prompt });
      return result === undefined ? null : toPlainJson(result);
    });
  }

  private async stop(params: unknown): Promise<JsonValue> {
    const sessionId = requireSessionIdParam(params);
    const client = this.requireClient();
    await this.guarded("stop", () => client.stop(sessionId));
    return null;
  }

  private async abort(params: unknown): Promise<JsonValue> {
    const request = validateAbortParams(params);
    const client = this.requireClient();
    await this.guarded("abort", () => client.abort(request.session_id, request.reason));
    return null;
  }

  private async get(params: unknown): Promise<JsonValue> {
    const sessionId = requireSessionIdParam(params);
    const client = this.requireClient();
    return await this.guarded("get", async () => {
      const record = await client.get(sessionId);
      return record === undefined ? null : toPlainJson(record);
    });
  }

  private async readMessages(params: unknown): Promise<JsonValue> {
    const sessionId = requireSessionIdParam(params);
    const client = this.requireClient();
    return await this.guarded("read_messages", async () => toPlainJson(await client.readMessages(sessionId)));
  }

  private async listHistory(): Promise<JsonValue> {
    const client = this.requireClient();
    return await this.guarded("list_history", async () => toPlainJson(await client.listHistory()));
  }

  private async getAccumulatedUsage(params: unknown): Promise<JsonValue> {
    const sessionId = requireSessionIdParam(params);
    const client = this.requireClient();
    return await this.guarded("get_accumulated_usage", async () => {
      const usage = await client.getAccumulatedUsage(sessionId);
      return usage === undefined ? null : toPlainJson(usage);
    });
  }

  private async subscribe(params: unknown): Promise<JsonValue> {
    const request = validateSubscribeParams(params);
    const client = this.requireClient();
    this.subscriptionCounter += 1;
    const subscription: BridgeSubscription = {
      id: `sub-${this.subscriptionCounter}`,
      filter: request.session_id,
      sdkUnsubscribe: () => undefined,
    };
    subscription.sdkUnsubscribe = client.subscribe(
      (event) => this.forwardEvent(subscription, event),
      request.session_id !== null ? { sessionId: request.session_id } : undefined,
    );
    this.subscriptions.set(subscription.id, subscription);
    return { subscription_id: subscription.id };
  }

  private async unsubscribe(params: unknown): Promise<JsonValue> {
    const request = validateUnsubscribeParams(params);
    const subscription = this.subscriptions.get(request.subscription_id);
    if (subscription !== undefined) {
      this.subscriptions.delete(request.subscription_id);
      // Idempotent, and only ever stops this one handle.
      subscription.sdkUnsubscribe();
    }
    return null;
  }

  /** Hub-native nonblocking run admission (issue #321). The wire result is
   * the verified ack `{run_id, accepted_at, queue_position}` — transport
   * evidence for later exact correlation, never a workflow decision. */
  private async enqueue(params: unknown): Promise<JsonValue> {
    const request = validateEnqueueParams(params);
    const client = this.requireClient();
    return await this.guarded("enqueue", async () => {
      const payload = await client.enqueue({ sessionId: request.session_id, prompt: request.prompt });
      return verifyRunAdmission(payload);
    });
  }

  /** Status-only Hub `run.list` observation (issue #321); records stay
   * opaque and the bridge never interprets run state. */
  private async listRuns(params: unknown): Promise<JsonValue> {
    const request = validateListRunsParams(params);
    const client = this.requireClient();
    return await this.guarded("list_runs", async () => {
      const payload = await client.listRuns(request.session_id);
      return extractRunRecords(payload);
    });
  }

  /** Session-independent provider discovery read (issue #409). The wire
   * result is the allowlisted projection only; the native reply's
   * secret-bearing fields (apiKey, configValues, auth, settingsPath, …)
   * never leave the bridge. */
  private async listProviders(): Promise<JsonValue> {
    const client = this.requireClient();
    return await this.guarded("list_providers", async () => {
      const payload = await client.listProviders();
      return extractProviderCatalog(payload);
    });
  }

  /** One provider's session-independent model discovery read (issue #409).
   * The reply's own provider identity is validated against the requested
   * opaque ID verbatim; a mismatched or malformed reply fails unavailable,
   * never a fabricated empty list. */
  private async listProviderModels(params: unknown): Promise<JsonValue> {
    const request = validateListProviderModelsParams(params);
    const client = this.requireClient();
    return await this.guarded("list_provider_models", async () => {
      const payload = await client.listProviderModels(request.provider_id);
      return extractProviderModels(payload, request.provider_id);
    });
  }

  /** Hub-event envelope subscription (issue #321). Shares the subscription
   * registry and idempotent `unsubscribe` with session subscriptions; the
   * async hub attach happens inside the client surface. */
  private async subscribeHub(params: unknown): Promise<JsonValue> {
    const request = validateSubscribeParams(params);
    const client = this.requireClient();
    this.subscriptionCounter += 1;
    const subscription: BridgeSubscription = {
      id: `sub-${this.subscriptionCounter}`,
      filter: request.session_id,
      sdkUnsubscribe: () => undefined,
    };
    // Guarded classification (issue #495): native connection or
    // registration failures from the hub subscription path must flow
    // through `classifyNativeError("subscribe_hub", …)` so positively
    // identified SDK refusal codes (and transport-code handling) survive
    // the boundary instead of collapsing into the generic unclassified
    // fallback.
    subscription.sdkUnsubscribe = await this.guarded("subscribe_hub", async () =>
      client.subscribeHub(
        (event) => this.forwardHubEvent(subscription, event),
        request.session_id !== null ? { sessionId: request.session_id } : undefined,
      ),
    );
    this.subscriptions.set(subscription.id, subscription);
    return { subscription_id: subscription.id };
  }

  private async dispose(): Promise<JsonValue> {
    this.clearSubscriptions();
    const client = this.client;
    this.client = null;
    if (client !== null) {
      try {
        await this.guarded("dispose", () => client.dispose());
      } catch {
        // Local resource release; containment here is the safe behavior and
        // never implies any external session decision.
      }
    }
    return null;
  }

  /** Best-effort local shutdown used at end of input; never a session
   * decision. Errors are contained; the caller bounds any hang. */
  async disposeForExit(): Promise<void> {
    this.clearSubscriptions();
    const client = this.client;
    this.client = null;
    if (client === null) {
      return;
    }
    try {
      await client.dispose();
    } catch {
      // Local resource release at process exit; nothing safe to report.
    }
  }

  private clearSubscriptions(): void {
    for (const subscription of this.subscriptions.values()) {
      try {
        subscription.sdkUnsubscribe();
      } catch {
        // Local unsubscribe must never block shutdown.
      }
    }
    this.subscriptions.clear();
  }

  private forwardEvent(subscription: BridgeSubscription, event: SdkSessionEvent): void {
    if (typeof event.type !== "string" || event.type.length === 0) {
      return;
    }
    // Strict allowlist gate (issue #590): unsupported session events are
    // dropped before any frame is built or serialized.
    if (!SESSION_EVENT_KIND_ALLOWLIST.has(event.type)) {
      return;
    }
    const payload = event.payload;
    if (payload === null || typeof payload !== "object" || Array.isArray(payload)) {
      return;
    }
    const sessionId = (payload as { sessionId?: unknown }).sessionId;
    if (typeof sessionId !== "string" || sessionId.length === 0) {
      return;
    }
    if (subscription.filter !== null && sessionId !== subscription.filter) {
      return;
    }
    // The payload was verified to be a non-null, non-array object above.
    if (event.type === "agent_event" && !isQualifiedAgentEvent(payload as JsonObject)) {
      return;
    }
    const params: WireSessionEventParams = {
      subscription_id: subscription.id,
      session_id: sessionId,
      kind: event.type,
      // The payload was verified to be a JSON object above; its JSON
      // round-trip is therefore an object too.
      payload: toPlainJson(payload) as JsonObject,
    };
    this.writeFrame(eventNotificationFrame(EVENT_NOTIFICATION_METHOD, params));
  }

  private forwardHubEvent(subscription: BridgeSubscription, event: SdkHubEvent): void {
    if (typeof event.event !== "string" || event.event.length === 0) {
      return;
    }
    // Strict allowlist gate (issue #590): unsupported Hub event names are
    // dropped before any frame is built or serialized.
    if (!HUB_EVENT_KIND_ALLOWLIST.has(event.event)) {
      return;
    }
    const sessionId = event.sessionId;
    const hasSessionId = typeof sessionId === "string" && sessionId.length > 0;
    // Session identity comes from the Hub envelope itself, never from the
    // payload; a filtered subscription drops envelopes it cannot attribute.
    if (subscription.filter !== null && (!hasSessionId || sessionId !== subscription.filter)) {
      return;
    }
    const payload = event.payload;
    if (payload === null || typeof payload !== "object" || Array.isArray(payload)) {
      return;
    }
    const params: WireHubEventParams = {
      subscription_id: subscription.id,
      session_id: hasSessionId ? (sessionId as string) : null,
      kind: event.event,
      sequence:
        typeof event.sequence === "number" && Number.isFinite(event.sequence) ? event.sequence : null,
      payload: toPlainJson(payload) as JsonObject,
    };
    this.writeFrame(eventNotificationFrame(HUB_EVENT_NOTIFICATION_METHOD, params));
  }
}

function requireSessionIdParam(params: unknown): string {
  if (params === null || typeof params !== "object" || Array.isArray(params)) {
    throw new WireProtocolError("invalid_params");
  }
  const sessionId = (params as { session_id?: unknown }).session_id;
  if (typeof sessionId !== "string" || sessionId.trim().length === 0) {
    throw new WireProtocolError("invalid_params");
  }
  return sessionId;
}

/** Verify one Hub `run.enqueue` admission acknowledgement (issue #321).
 *
 * The Hub's ok reply must carry the qualified ack shape — non-empty `runId`,
 * safe-integer `acceptedAt`, non-negative safe-integer `queuePosition`. Any
 * other ok reply cannot carry a verified run handle, so the outcome stays an
 * uncertain one (admission may still have happened); it is never reshaped
 * into a refusal or a synthesized identity. */
function verifyRunAdmission(payload: unknown): WireRunAdmission {
  // An ok reply outside the qualified ack shape is an invalid acknowledgement
  // (issue #564): the command was dispatched and answered, but no verified
  // run handle can be carried, so the outcome stays uncertain with the
  // bounded reply-stage evidence. This classified WireBackendError bypasses
  // `classifyNativeError()` — the diagnostic is built here, before
  // normalization. Explicit Hub refusals keep their own classification.
  const invalidAck = (): WireBackendError =>
    new WireBackendError({
      kind: "uncertain_outcome",
      diagnostic: { stage: "reply_received", reason: "invalid_ack" },
    });
  if (!isJsonObject(payload)) {
    throw invalidAck();
  }
  const runId = payload["runId"];
  const acceptedAt = payload["acceptedAt"];
  const queuePosition = payload["queuePosition"];
  if (
    typeof runId !== "string" ||
    runId.trim().length === 0 ||
    typeof acceptedAt !== "number" ||
    !Number.isSafeInteger(acceptedAt) ||
    typeof queuePosition !== "number" ||
    !Number.isSafeInteger(queuePosition) ||
    queuePosition < 0
  ) {
    throw invalidAck();
  }
  return { run_id: runId, accepted_at: acceptedAt, queue_position: queuePosition };
}

/** Extract the status-only `runs` array from a Hub `run.list` ok reply.
 *
 * The qualified reply payload is `{runs: [...]}`. A missing or malformed
 * array is an unavailable observation — never an empty list, which would be
 * false "no runs" evidence downstream — so it fails as an uncertain
 * outcome. Records stay opaque. */
function extractRunRecords(payload: unknown): JsonValue {
  if (!isJsonObject(payload)) {
    throw new WireBackendError({ kind: "uncertain_outcome" });
  }
  const runs = payload["runs"];
  if (!Array.isArray(runs) || !runs.every(isJsonObject)) {
    throw new WireBackendError({ kind: "uncertain_outcome" });
  }
  return runs as JsonValue;
}

/** Project the pinned `providers.list` ok reply (issue #409) down to the
 * allowlisted provider facts.
 *
 * The qualified reply payload is `{providers: ProviderListItem[], …}` whose
 * records carry plaintext `apiKey`, potentially secret `configValues`,
 * `auth` metadata, `configFields`, `baseUrl`, and the full embedded
 * `modelList`. Only `id`/`name`/`enabled`/`configured`/model-count survive
 * this projection; everything else is dropped here and never forwarded to
 * Python. A record whose declared facts are missing or outside their
 * declared types fails the whole catalog as an unavailable observation —
 * never an empty answer, which would be false "no providers" evidence
 * downstream, and never a silently rewritten malformed fact. */
function extractProviderCatalog(payload: unknown): JsonValue {
  if (!isJsonObject(payload)) {
    throw new WireBackendError({ kind: "uncertain_outcome" });
  }
  const providers = payload["providers"];
  if (!Array.isArray(providers)) {
    throw new WireBackendError({ kind: "uncertain_outcome" });
  }
  const projected: WireProvider[] = [];
  for (const record of providers) {
    const provider = projectProvider(record);
    if (provider === null) {
      throw new WireBackendError({ kind: "uncertain_outcome" });
    }
    projected.push(provider);
  }
  return { providers: projected };
}

/** Project one native provider record onto its allowlisted facts; a record
 * outside the projectable shape returns null for the caller to fail on.
 * The required id/name/enabled/configured facts must carry their declared
 * types — a present fact outside its declared type is a malformed native
 * response, never silently rewritten — while the nullable model count
 * projects as null when absent or null. */
function projectProvider(record: unknown): WireProvider | null {
  if (!isJsonObject(record)) {
    return null;
  }
  const id = record["id"];
  const name = record["name"];
  const enabled = record["enabled"];
  const configured = record["configured"];
  if (
    !isNonEmptyString(id) ||
    !isNonEmptyString(name) ||
    typeof enabled !== "boolean" ||
    typeof configured !== "boolean"
  ) {
    return null;
  }
  const modelCount = record["models"];
  if (modelCount !== null && modelCount !== undefined) {
    if (typeof modelCount !== "number" || !Number.isSafeInteger(modelCount) || modelCount < 0) {
      return null;
    }
  }
  return {
    id,
    name,
    enabled,
    configured,
    model_count: typeof modelCount === "number" ? modelCount : null,
  };
}

/** Project the pinned `providers.models.list` ok reply (issue #409) down to
 * the allowlisted model facts.
 *
 * The qualified reply payload is `{providerId, models: ProviderModel[]}`.
 * The reply must attribute itself to the exact requested opaque provider ID,
 * verbatim; an unattributable reply is an unavailable observation, never a
 * projection. Promotional feed metadata (`featured`) is deliberately
 * dropped, and a record whose declared facts are missing or outside their
 * declared types fails the whole read — never an empty answer and never a
 * silently rewritten malformed fact. Absent optional native facts project
 * as null, never an invented false/zero, and native category tokens are
 * preserved verbatim. */
function extractProviderModels(payload: unknown, requestedProviderId: string): JsonValue {
  if (!isJsonObject(payload)) {
    throw new WireBackendError({ kind: "uncertain_outcome" });
  }
  if (payload["providerId"] !== requestedProviderId) {
    throw new WireBackendError({ kind: "uncertain_outcome" });
  }
  const models = payload["models"];
  if (!Array.isArray(models)) {
    throw new WireBackendError({ kind: "uncertain_outcome" });
  }
  const projected: WireProviderModel[] = [];
  for (const record of models) {
    const model = projectProviderModel(record);
    if (model === null) {
      throw new WireBackendError({ kind: "uncertain_outcome" });
    }
    projected.push(model);
  }
  return { models: projected };
}

/** The unambiguous malformed-value sentinel of the optional-fact projectors.
 *
 * A dedicated unique symbol, never a plausible native value: a legitimate
 * `false` capability or empty string must survive projection unchanged,
 * so the malformed marker can never collide with projected fact. */
const MALFORMED: unique symbol = Symbol("malformed");

type Malformed = typeof MALFORMED;

/** Project one native model record onto its allowlisted facts; a record
 * outside the projectable shape returns null for the caller to fail on.
 * Every optional fact is preserved verbatim when present with its declared
 * type, projects as null when absent, and makes the record malformed when
 * present outside its declared type. */
function projectProviderModel(record: unknown): WireProviderModel | null {
  if (!isJsonObject(record)) {
    return null;
  }
  const id = record["id"];
  const name = record["name"];
  if (!isNonEmptyString(id) || !isNonEmptyString(name)) {
    return null;
  }
  const description = optionalString(record["description"]);
  const contextWindow = optionalSafeInteger(record["contextWindow"]);
  const supportsAttachments = optionalBoolean(record["supportsAttachments"]);
  const supportsVision = optionalBoolean(record["supportsVision"]);
  const supportsReasoning = optionalBoolean(record["supportsReasoning"]);
  const operation = optionalString(record["operation"]);
  const operationModes = optionalStringArray(record["operationModes"]);
  const inputModalities = optionalStringArray(record["inputModalities"]);
  const outputModalities = optionalStringArray(record["outputModalities"]);
  if (
    description === MALFORMED ||
    contextWindow === MALFORMED ||
    supportsAttachments === MALFORMED ||
    supportsVision === MALFORMED ||
    supportsReasoning === MALFORMED ||
    operation === MALFORMED ||
    operationModes === MALFORMED ||
    inputModalities === MALFORMED ||
    outputModalities === MALFORMED
  ) {
    return null;
  }
  return {
    id,
    name,
    description,
    context_window: contextWindow,
    supports_attachments: supportsAttachments,
    supports_vision: supportsVision,
    supports_reasoning: supportsReasoning,
    operation,
    operation_modes: operationModes,
    input_modalities: inputModalities,
    output_modalities: outputModalities,
  };
}

/** Absent projects as null; a present value must carry its declared type —
 * otherwise the dedicated MALFORMED sentinel marks the record malformed for
 * the caller to fail on. Valid declared values (including `false`) are
 * returned unchanged. */
function optionalString(value: unknown): string | null | Malformed {
  if (value === undefined || value === null) {
    return null;
  }
  return typeof value === "string" ? value : MALFORMED;
}

function optionalBoolean(value: unknown): boolean | null | Malformed {
  if (value === undefined || value === null) {
    return null;
  }
  return typeof value === "boolean" ? value : MALFORMED;
}

function optionalSafeInteger(value: unknown): number | null | Malformed {
  if (value === undefined || value === null) {
    return null;
  }
  return typeof value === "number" && Number.isSafeInteger(value) ? value : MALFORMED;
}

function optionalStringArray(value: unknown): string[] | null | Malformed {
  if (value === undefined || value === null) {
    return null;
  }
  return Array.isArray(value) && value.every((element) => typeof element === "string")
    ? (value as string[])
    : MALFORMED;
}

/** Convert an SDK-native value to plain JSON. Dates serialize as ISO strings;
 * `undefined`-valued object properties drop, which is stable JSON behavior.
 * Non-serializable values fail closed into backend error classification. */
export function toPlainJson(value: unknown): JsonValue {
  return JSON.parse(JSON.stringify(value)) as JsonValue;
}