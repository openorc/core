/** Wire parameter validation for the fixed JSON-RPC method surface (#72 §2).
 *
 * Validation is bridge-local and structural: it never interprets prompt,
 * rule, transcript, or option contents beyond the declared JSON shapes, and
 * failures produce bounded payload-free wire errors without echoing inputs.
 */

import {
  type WireReasoningEffort,
  type WireRemoteConfig,
  type WireResumeRequest,
  type WireStartRequest,
  isJsonObject,
  isNonEmptyString,
  type JsonObject,
} from "./types.js";
import { WireProtocolError } from "./errors.js";

function invalidParams(): WireProtocolError {
  return new WireProtocolError("invalid_params");
}

function requireObject(params: unknown): JsonObject {
  if (!isJsonObject(params)) {
    throw invalidParams();
  }
  return params;
}

function requireNonEmptyString(params: JsonObject, key: string): string {
  const value = params[key];
  if (!isNonEmptyString(value)) {
    throw invalidParams();
  }
  return value;
}

function requireString(params: JsonObject, key: string): string {
  const value = params[key];
  if (typeof value !== "string") {
    throw invalidParams();
  }
  return value;
}

function requireBoolean(params: JsonObject, key: string): boolean {
  const value = params[key];
  if (typeof value !== "boolean") {
    throw invalidParams();
  }
  return value;
}

function optionalString(params: JsonObject, key: string): string | undefined {
  const value = params[key];
  if (value === undefined || value === null) {
    return undefined;
  }
  if (!isNonEmptyString(value)) {
    throw invalidParams();
  }
  return value;
}

/** The neutral reasoning-effort vocabulary (issue #435); the bridge carries
 * the neutral preference and never interprets it natively — the pinned SDK's
 * native `thinking`/`reasoningEffort` expansion happens only in
 * `sdk-client.ts` at the actual call boundary. */
const REASONING_EFFORT_LEVELS: readonly string[] = [
  "none",
  "minimal",
  "low",
  "medium",
  "high",
  "xhigh",
  "max",
];

function optionalReasoningEffort(
  params: JsonObject,
  key: string,
): WireReasoningEffort | undefined {
  // Absent and null are equivalent: both mean no explicit override and stay
  // absent on the validated wire shape.
  const value = params[key];
  if (value === undefined || value === null) {
    return undefined;
  }
  if (typeof value !== "string" || !REASONING_EFFORT_LEVELS.includes(value)) {
    throw invalidParams();
  }
  return value as WireReasoningEffort;
}

function requireSessionId(params: JsonObject): string {
  return requireNonEmptyString(params, "session_id");
}

/** The paired construction working-context fields (issue #455): both are
 * supplied together verbatim, or both are absent together as the
 * intentional native-workspace selection. A partially supplied pair, a
 * null value, or a present-but-empty/whitespace value is invalid params —
 * never a guessed or client-local default. */
function optionalConstructionPaths(params: JsonObject): { cwd?: string; workspace_root?: string } {
  const cwd = params["cwd"];
  const workspaceRoot = params["workspace_root"];
  if (cwd === undefined && workspaceRoot === undefined) {
    return {};
  }
  if (!isNonEmptyString(cwd) || !isNonEmptyString(workspaceRoot)) {
    throw invalidParams();
  }
  return { cwd, workspace_root: workspaceRoot };
}

/** `connect` params: the flattened D2 `ClineRemoteConfig`. */
export function validateConnectParams(params: unknown): WireRemoteConfig {
  const object = requireObject(params);
  const endpoint = requireNonEmptyString(object, "endpoint");
  const clientIdentity = requireNonEmptyString(object, "client_identity");
  const authToken = optionalString(object, "auth_token");
  const remoteOptionsValue = object["remote_options"];
  let remoteOptions: JsonObject | undefined;
  if (remoteOptionsValue !== undefined && remoteOptionsValue !== null) {
    if (!isJsonObject(remoteOptionsValue)) {
      throw invalidParams();
    }
    remoteOptions = remoteOptionsValue;
  }
  const config: WireRemoteConfig = { endpoint, client_identity: clientIdentity };
  if (authToken !== undefined) {
    config.auth_token = authToken;
  }
  if (remoteOptions !== undefined) {
    config.remote_options = remoteOptions;
  }
  return config;
}

/** `start` params: the flattened D2 `ClineStartRequest` (fresh construction
 * only; same-ID reconstruction is the native `resume` operation, issue
 * #408). */
export function validateStartParams(params: unknown): WireStartRequest {
  const object = requireObject(params);
  const mode = requireString(object, "mode");
  if (mode !== "plan" && mode !== "act") {
    throw invalidParams();
  }
  const toolPolicies = object["tool_policies"];
  if (!isJsonObject(toolPolicies)) {
    throw invalidParams();
  }
  const request: WireStartRequest = {
    provider_id: requireNonEmptyString(object, "provider_id"),
    model_id: requireNonEmptyString(object, "model_id"),
    mode,
    rules: requireString(object, "rules"),
    system_prompt: requireString(object, "system_prompt"),
    enable_tools: requireBoolean(object, "enable_tools"),
    interactive: requireBoolean(object, "interactive"),
    tool_policies: toolPolicies,
    ...optionalConstructionPaths(object),
  };
  const reasoningEffort = optionalReasoningEffort(object, "reasoning_effort");
  if (reasoningEffort !== undefined) {
    request.reasoning_effort = reasoningEffort;
  }
  return request;
}

/** `resume` params (issue #408): the exact existing session ID plus the
 * complete construction bundle the Hub's native `session.resume` applies
 * with Hub-side saved-history loading. No transcript is ever uploaded. */
export function validateResumeParams(params: unknown): WireResumeRequest {
  const object = requireObject(params);
  const mode = requireString(object, "mode");
  if (mode !== "plan" && mode !== "act") {
    throw invalidParams();
  }
  const toolPolicies = object["tool_policies"];
  if (!isJsonObject(toolPolicies)) {
    throw invalidParams();
  }
  const request: WireResumeRequest = {
    session_id: requireSessionId(object),
    provider_id: requireNonEmptyString(object, "provider_id"),
    model_id: requireNonEmptyString(object, "model_id"),
    mode,
    rules: requireString(object, "rules"),
    system_prompt: requireString(object, "system_prompt"),
    enable_tools: requireBoolean(object, "enable_tools"),
    interactive: requireBoolean(object, "interactive"),
    tool_policies: toolPolicies,
    ...optionalConstructionPaths(object),
  };
  const reasoningEffort = optionalReasoningEffort(object, "reasoning_effort");
  if (reasoningEffort !== undefined) {
    request.reasoning_effort = reasoningEffort;
  }
  return request;
}

/** `send` params: exact target session ID and verbatim prompt. */
export function validateSendParams(params: unknown): { session_id: string; prompt: string } {
  const object = requireObject(params);
  return { session_id: requireSessionId(object), prompt: requireString(object, "prompt") };
}

/** `enqueue` params (issue #321): exact target session ID and verbatim
 * prompt for nonblocking Hub admission. The bridge maps this onto exactly
 * `{prompt}` on the Hub envelope — no delivery mode is ever constructed or
 * forwarded. Deliberately distinct from `send`. */
export function validateEnqueueParams(params: unknown): { session_id: string; prompt: string } {
  const object = requireObject(params);
  return { session_id: requireSessionId(object), prompt: requireString(object, "prompt") };
}

/** `list_runs` params (issue #321): optional exact session ID filter; null
 * lists the attachment's runs across sessions. Status-only observation. */
export function validateListRunsParams(params: unknown): { session_id: string | null } {
  const object = requireObject(params);
  const value = object["session_id"];
  if (value === undefined || value === null) {
    return { session_id: null };
  }
  return { session_id: requireSessionId(object) };
}

/** `list_provider_models` params (issue #409): the exact opaque requested
 * provider ID, preserved verbatim. `list_providers` (issue #409) takes no
 * parameters. */
export function validateListProviderModelsParams(params: unknown): { provider_id: string } {
  const object = requireObject(params);
  return { provider_id: requireNonEmptyString(object, "provider_id") };
}

/** `abort` params: exact target session ID with optional opaque reason. */
export function validateAbortParams(params: unknown): { session_id: string; reason?: string | null } {
  const object = requireObject(params);
  const sessionId = requireSessionId(object);
  const reasonValue = object["reason"];
  let reason: string | null | undefined;
  if (reasonValue !== undefined) {
    if (reasonValue === null) {
      reason = null;
    } else if (typeof reasonValue === "string") {
      reason = reasonValue;
    } else {
      throw invalidParams();
    }
  }
  return reason === undefined ? { session_id: sessionId } : { session_id: sessionId, reason };
}

/** `subscribe` params: exact session ID or null for unfiltered delivery. */
export function validateSubscribeParams(params: unknown): { session_id: string | null } {
  const object = requireObject(params);
  const value = object["session_id"];
  if (value === null) {
    return { session_id: null };
  }
  return { session_id: requireSessionId(object) };
}

/** `unsubscribe` params: the bridge-local opaque subscription ID. */
export function validateUnsubscribeParams(params: unknown): { subscription_id: string } {
  const object = requireObject(params);
  return { subscription_id: requireNonEmptyString(object, "subscription_id") };
}