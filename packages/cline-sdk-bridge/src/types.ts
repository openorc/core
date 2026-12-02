/** Shared wire-level JSON types of the Cline SDK bridge (issue #72).
 *
 * Everything crossing the JSON-RPC 2.0 stdio boundary is a JSON value. The
 * D2 Python contract (`src/openorc/adapters/cline/values.py`) is the source
 * of the wire shapes; the bridge transports them verbatim and never
 * interprets their contents.
 */

export type JsonValue = null | boolean | number | string | JsonValue[] | JsonObject;

export interface JsonObject {
  [key: string]: JsonValue;
}

export type JsonArray = JsonValue[];

/** The five D2 backend failure classifications carried in `error.data.kind`.
 *
 * These map one-to-one onto `openorc.adapters.cline.errors`:
 *
 * - `remote_attachment_rejected`       -> ClineRemoteAttachmentRejectedError
 * - `remote_attachment_unavailable`    -> ClineRemoteAttachmentUnavailableError
 * - `uncertain_outcome`                -> ClineBackendUncertainOutcomeError
 * - `session_not_found`                -> ClineSessionNotFoundError
 * - `sdk_operation_rejected`           -> ClineSdkOperationRejectedError
 */
export type WireBackendErrorKind =
  | "remote_attachment_rejected"
  | "remote_attachment_unavailable"
  | "uncertain_outcome"
  | "session_not_found"
  | "sdk_operation_rejected";

/** Bounded reasons of wire-protocol errors. These never carry native error
 * text; D4 recognizes them as wire errors rather than backend errors. */
export type WireProtocolReason =
  | "parse_error"
  | "invalid_request"
  | "method_not_found"
  | "invalid_params"
  | "not_attached";

/** Wire shape of `ClineRemoteConfig` (connect params, flattened). */
export type WireRemoteConfig = {
  endpoint: string;
  client_identity: string;
  auth_token?: string;
  remote_options?: JsonObject;
};

/** The runtime-neutral reasoning-effort preference vocabulary (issue #435).
 * Mirrors the D2 schema's `REASONING_EFFORT_LEVELS`; "none" is the explicit
 * off preference, distinct from an unset (absent) field. The bridge carries
 * the neutral preference; the pinned SDK's native `thinking`/`reasoningEffort`
 * expansion happens only in `sdk-client.ts` at the actual call boundary. */
export type WireReasoningEffort =
  | "none"
  | "minimal"
  | "low"
  | "medium"
  | "high"
  | "xhigh"
  | "max";

/** Wire shape of `ClineStartRequest` (start params, flattened). Fresh
 * construction only: same-ID reconstruction no longer re-uses `start` —
 * it is the native `resume` operation (issue #408). */
export type WireStartRequest = {
  provider_id: string;
  model_id: string;
  mode: "plan" | "act";
  rules: string;
  system_prompt: string;
  /** The paired construction working context, or both absent together as
   * the intentional native-workspace selection (issue #455): the pinned SDK
   * selects the session's neutral chat working context when both fields are
   * omitted. Never null, never empty, never a partial pair. */
  cwd?: string;
  workspace_root?: string;
  enable_tools: boolean;
  interactive: boolean;
  tool_policies: JsonObject;
  reasoning_effort?: WireReasoningEffort;
};

/** Wire shape of `ClineResumeRequest` (resume params, flattened). The
 * complete v1 construction bundle for the exact existing external session,
 * applied by the Hub's native `session.resume` with Hub-side saved-history
 * loading (issue #408) — no transcript is ever uploaded. */
export type WireResumeRequest = {
  session_id: string;
  provider_id: string;
  model_id: string;
  mode: "plan" | "act";
  rules: string;
  system_prompt: string;
  /** The paired construction working context, or both absent together as
   * the intentional native-workspace selection (issue #455): the pinned SDK
   * selects the session's neutral chat working context when both fields are
   * omitted. Never null, never empty, never a partial pair. */
  cwd?: string;
  workspace_root?: string;
  enable_tools: boolean;
  interactive: boolean;
  tool_policies: JsonObject;
  reasoning_effort?: WireReasoningEffort;
};

/** Wire shape of the D2 `ClineResumeResult`: the verified exact session
 * identity of the restored incarnation. */
export type WireResumeResult = {
  session_id: string;
};

/** Wire shape of the D2 `ClineStartResult`. */
export type WireStartResult = {
  session_id: string;
  result: JsonObject | null;
};

/** Wire params of the asynchronous `cline.event` notification. */
export type WireSessionEventParams = {
  subscription_id: string;
  session_id: string;
  kind: string;
  payload: JsonObject;
};

/** Wire params of the asynchronous `cline.hub_event` notification (issue
 * #321). Every field is the Hub envelope's own value, forwarded verbatim:
 * `session_id` is the envelope's session identity (null when the envelope
 * carried none), `kind` the envelope event name, `sequence` the durable-log
 * sequence when present. Run identity is never synthesized here. */
export type WireHubEventParams = {
  subscription_id: string;
  session_id: string | null;
  kind: string;
  sequence: number | null;
  payload: JsonObject;
};

/** Wire shape of the verified Hub `run.enqueue` admission acknowledgement
 * (issue #321). The bridge maps the Hub's camelCase ack fields onto this
 * shape only after verifying them; it is transport evidence for later exact
 * correlation, never a workflow decision. */
export type WireRunAdmission = {
  run_id: string;
  accepted_at: number;
  queue_position: number;
};

/** One allowlisted projected provider of the discovery catalog (issue #409).
 * Only these fields ever cross the bridge boundary; native secret-bearing
 * provider fields are dropped in the Node projection. The required
 * id/name/enabled/configured facts carry their declared types; only the
 * model count is nullable. */
export type WireProvider = {
  id: string;
  name: string;
  enabled: boolean;
  configured: boolean;
  model_count: number | null;
};

/** One allowlisted projected model of one provider's discovery catalog
 * (issue #409). Absent optional native facts project as null, never an
 * invented false/zero; native category tokens are preserved verbatim. */
export type WireProviderModel = {
  id: string;
  name: string;
  description: string | null;
  context_window: number | null;
  supports_attachments: boolean | null;
  supports_vision: boolean | null;
  supports_reasoning: boolean | null;
  operation: string | null;
  operation_modes: string[] | null;
  input_modalities: string[] | null;
  output_modalities: string[] | null;
};

export function isJsonObject(value: unknown): value is JsonObject {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

export function isNonEmptyString(value: unknown): value is string {
  return typeof value === "string" && value.trim().length > 0;
}