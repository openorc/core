/** Safe wire error types and native-failure classification (issue #72 §4).
 *
 * The bridge classifies native SDK failures into the five D2 backend error
 * classes using only machine-checkable evidence, and never forwards raw
 * SDK/provider exception messages, stacks, URLs, tokens, prompts, result
 * bodies, or transcripts. A fixed harmless message plus a constrained
 * `error.data` classification is all that crosses the wire.
 *
 * Classification discipline (evidence-based, in order):
 *
 * 1. Positively identified exact-session absence: the SDK's session-not-found
 *    shape (`error.code === "session_not_found"`, the pinned 0.2.1 class
 *    constant) maps to `session_not_found`.
 * 2. A safe machine code on `error.code` (lowercase snake_case, bounded) maps
 *    to `sdk_operation_rejected` carrying that code — e.g. the qualified
 *    hub transport codes `hub_connect_failed` / `hub_connection_closed` — plus
 *    a numeric `close_code` when the SDK exposes one. Codes are preserved for
 *    downstream classification and never interpreted here: a bare
 *    `hub_connect_failed` does not identify bad credentials versus a down Hub.
 * 3. A Node system code on `error.code` (uppercase OS shape, not expressible
 *    in the D2 safe-code shape) is positive network/OS-level failure
 *    evidence: `remote_attachment_unavailable` for connect, otherwise
 *    `uncertain_outcome`. The raw code is never forwarded.
 * 4. Connect failures throwing JS built-in type/range/syntax errors indicate
 *    input/configuration rejection before any attachment could exist:
 *    `remote_attachment_rejected`.
 * 5. Everything else: connect failures produce no client attachment, so they
 *    map to `remote_attachment_unavailable`; every other operation may have
 *    reached the Hub with unproven non-effect and maps to `uncertain_outcome`.
 *    Uncertain outcomes are never relabeled as safe non-delivery.
 */

import type { JsonValue, WireBackendErrorKind, WireProtocolReason } from "./types.js";

/** Fixed harmless JSON-RPC `error.message` for backend failures. */
export const BACKEND_ERROR_MESSAGE = "cline sdk backend operation failed";

/** Standard JSON-RPC 2.0 protocol error codes. */
export const PROTOCOL_ERROR_CODES = {
  parse_error: -32700,
  invalid_request: -32600,
  method_not_found: -32601,
  invalid_params: -32602,
} as const;

export const NOT_ATTACHED_ERROR_CODE = PROTOCOL_ERROR_CODES.invalid_params;

export const PROTOCOL_ERROR_MESSAGES: Record<WireProtocolReason, string> = {
  parse_error: "parse error",
  invalid_request: "invalid request",
  method_not_found: "method not found",
  invalid_params: "invalid params",
  not_attached: "invalid params",
};

/** Constrained `error.data` of backend failures. */
export type WireBackendErrorData = {
  kind: WireBackendErrorKind;
  code?: string;
  close_code?: number;
  /** Bounded diagnostic of an uncertain backend failure: for enqueue, the
   * #564 admission pair (last observed SDK step + bounded failure reason);
   * for other hub-command operations, the reason-only bounded transport
   * diagnostic (issue #612). It is transport evidence only — never delivery,
   * non-delivery, or Hub-acceptance evidence — and never carries raw native
   * detail. */
  diagnostic?: WireAdmissionDiagnostic;
};

/** Closed vocabulary of the SDK-side enqueue steps the real client adapter
 * can observe per invocation (issue #564). A command timeout can occur
 * during registration, so `command_pending` stays the truthful last step
 * when the dispatch callback never fired. */
export const ADMISSION_STAGES = [
  "hub_acquire",
  "command_pending",
  "dispatch_callback",
  "reply_received",
] as const;

export type ObservedAdmissionStage = (typeof ADMISSION_STAGES)[number] | "unknown";

/** Closed bounded reason vocabulary mapped from qualified native evidence
 * before normalization (issue #564). */
export const ADMISSION_REASONS = [
  "command_timeout",
  "connect_timeout",
  "connect_failed",
  "connection_closed",
  "connection_not_open",
  "invalid_ack",
  "unknown",
] as const;

export type WireAdmissionReason = (typeof ADMISSION_REASONS)[number];

/** The bounded `{stage, reason}` pair carried on uncertain enqueue
 * failures (issue #564); a reason-only diagnostic (no stage) is carried on
 * the uncertain replies of the other hub-command operations (issue #612). */
export type WireAdmissionDiagnostic = {
  stage?: ObservedAdmissionStage;
  reason: WireAdmissionReason;
};

/** The per-invocation tracking property the real client adapter attaches to
 * a thrown native failure (issue #564). Attached to the thrown value — never
 * stored on the shared client — and read back only through the bounded
 * allowlist check, so arbitrary or malformed values degrade to `unknown`. */
const ADMISSION_STAGE_PROPERTY = "openorcTrackedAdmissionStage";

/** Attach the last observed SDK step of one enqueue invocation to the thrown
 * failure value (issue #564). No-op for non-object throws; never stored on
 * the shared client; never an inference about delivery, non-delivery, or Hub
 * acceptance. */
export function trackAdmissionStage(error: unknown, stage: string): void {
  if (error !== null && typeof error === "object") {
    (error as Record<string, unknown>)[ADMISSION_STAGE_PROPERTY] = stage;
  }
}

/** Bounded read of a tracked admission stage: only the closed vocabulary is
 * honored; anything else — absent, malformed, or unfamiliar — is `unknown`.
 * Exported as the diagnostic surface for the real client's tests (issue
 * #564); never a delivery, non-delivery, or Hub-acceptance claim. */
export function observedAdmissionStage(error: unknown): ObservedAdmissionStage {
  const candidate = (error as Record<string, unknown> | null | undefined)?.[ADMISSION_STAGE_PROPERTY];
  if (typeof candidate === "string" && (ADMISSION_STAGES as readonly string[]).includes(candidate)) {
    return candidate as (typeof ADMISSION_STAGES)[number];
  }
  return "unknown";
}

/** The bounded reason mapped from one qualified native evidence code for the
 * uncertain enqueue admission path (issue #564). Unrecognized evidence is
 * `unknown`; refusal codes never reach this mapping (they keep the
 * `sdk_operation_rejected` classification). */
const ENQUEUE_ADMISSION_REASONS: ReadonlyMap<string, WireAdmissionReason> = new Map([
  ["hub_command_timeout", "command_timeout"],
  ["hub_connect_timeout", "connect_timeout"],
  ["hub_connect_failed", "connect_failed"],
  ["hub_connection_closed", "connection_closed"],
  ["hub_connection_not_open", "connection_not_open"],
]);

function enqueueAdmissionDiagnostic(error: unknown): WireAdmissionDiagnostic {
  return {
    stage: observedAdmissionStage(error),
    reason: ENQUEUE_ADMISSION_REASONS.get(safeCodeOf(error) ?? "") ?? "unknown",
  };
}

/** The bounded reason-only transport diagnostic of a non-enqueue uncertain
 * reply (issue #612), when the native evidence code maps onto the closed
 * qualified reason vocabulary. Absent when no qualified reason maps — no
 * evidence is never fabricated as `unknown`. */
function uncertainTransportDiagnostic(error: unknown): WireAdmissionDiagnostic | undefined {
  const reason = ENQUEUE_ADMISSION_REASONS.get(safeCodeOf(error) ?? "");
  return reason === undefined ? undefined : { reason };
}

/** The bounded uncertain-reply diagnostic of one hub-command operation:
 * the full #564 admission pair for enqueue, the reason-only transport
 * diagnostic otherwise (issue #612). */
function hubCommandUncertainDiagnostic(operation: string, error: unknown): WireAdmissionDiagnostic | undefined {
  if (operation === "enqueue") {
    return enqueueAdmissionDiagnostic(error);
  }
  return uncertainTransportDiagnostic(error);
}

/** A classified backend failure, thrown by bridge operation handlers. */
export class WireBackendError extends Error {
  readonly data: WireBackendErrorData;

  constructor(data: WireBackendErrorData) {
    super(BACKEND_ERROR_MESSAGE);
    this.name = "WireBackendError";
    this.data = data;
  }
}

/** A wire-protocol failure (framing, envelope, params, attachment state). */
export class WireProtocolError extends Error {
  readonly jsonRpcCode: number;
  readonly reason: WireProtocolReason;

  constructor(reason: WireProtocolReason, jsonRpcCode?: number) {
    super(PROTOCOL_ERROR_MESSAGES[reason]);
    this.name = "WireProtocolError";
    this.reason = reason;
    this.jsonRpcCode = jsonRpcCode ?? PROTOCOL_ERROR_CODES[reason as Exclude<WireProtocolReason, "not_attached">];
  }
}

const SAFE_CODE_PATTERN = /^[a-z][a-z0-9_]*$/;
const SYSTEM_CODE_PATTERN = /^[A-Z][A-Z0-9_]*$/;
const MAX_CODE_LENGTH = 64;

function codeOf(error: unknown): string | undefined {
  const candidate = (error as { code?: unknown } | null | undefined)?.code;
  return typeof candidate === "string" ? candidate : undefined;
}

/** The forwardable safe machine code of a native error, if any. */
function safeCodeOf(error: unknown): string | undefined {
  const code = codeOf(error);
  if (code === undefined || code.length > MAX_CODE_LENGTH || !SAFE_CODE_PATTERN.test(code)) {
    return undefined;
  }
  return code;
}

/** A Node system error code (uppercase OS shape), if present. */
function systemCodeOf(error: unknown): string | undefined {
  const code = codeOf(error);
  if (code === undefined || code.length > MAX_CODE_LENGTH || !SYSTEM_CODE_PATTERN.test(code)) {
    return undefined;
  }
  return code;
}

/** The numeric WebSocket close code exposed by the pinned SDK transport
 * errors (`HubTransportError.details.closeCode`), if present. The SDK's
 * `closeReason` string is never forwarded. */
function closeCodeOf(error: unknown): number | undefined {
  const details = (error as { details?: unknown } | null | undefined)?.details;
  const candidates: unknown[] = [details, error];
  for (const candidate of candidates) {
    if (candidate !== null && typeof candidate === "object") {
      const closeCode = (candidate as { closeCode?: unknown }).closeCode;
      if (typeof closeCode === "number" && Number.isFinite(closeCode)) {
        return closeCode;
      }
    }
  }
  return undefined;
}

/** Bridge operations backed by Hub-native commands through the official
 * `NodeHubClient` (issue #321; the native `session.resume` reconstruction,
 * issue #408). Their transport failures classify as uncertain outcomes,
 * never as refusals. */
export const HUB_COMMAND_OPERATIONS: ReadonlySet<string> = new Set([
  "enqueue",
  "list_runs",
  "subscribe_hub",
  "resume",
]);

/** The pinned 0.2.1 `HubTransportErrorCode` union (unchanged from 0.0.90).
 * These codes report the client transport, not a Hub answer, so hub-command
 * failures carrying them are uncertain outcomes. */
export const HUB_TRANSPORT_CODES: ReadonlySet<string> = new Set([
  "hub_connect_timeout",
  "hub_connect_failed",
  "hub_connection_closed",
  "hub_connection_not_open",
]);

/** Classify one native SDK failure for one bridge operation.
 *
 * Hub-command operations (`enqueue`, `list_runs`, `subscribe_hub`, issue
 * #321) follow the three-way admission discipline: a positively received
 * Hub refusal keeps its safe machine code, while a client-side dispatch
 * timeout (`hub_command_timeout`, synthesized by the pinned SDK client) and
 * any pinned Hub transport code (`hub_connect_timeout`, `hub_connect_failed`,
 * `hub_connection_closed`, `hub_connection_not_open`) resolve as
 * `uncertain_outcome` — a lost acknowledgement or transport loss after a
 * possibly-dispatched command is never proof of non-delivery or refusal, and
 * never authorizes a resend. Established session-operation and connect
 * classification is unchanged.
 */
export function classifyNativeError(operation: string, error: unknown): WireBackendError {
  if (codeOf(error) === "session_not_found") {
    return new WireBackendError({ kind: "session_not_found" });
  }

  const safeCode = safeCodeOf(error);
  if (safeCode !== undefined) {
    if (safeCode === "hub_command_timeout") {
      // A client-side dispatch timeout is never a Hub answer: the command
      // may already have been admitted, so the outcome stays uncertain.
      const data: WireBackendErrorData = { kind: "uncertain_outcome" };
      const diagnostic = hubCommandUncertainDiagnostic(operation, error);
      if (diagnostic !== undefined) {
        data.diagnostic = diagnostic;
      }
      return new WireBackendError(data);
    }
    if (HUB_COMMAND_OPERATIONS.has(operation) && HUB_TRANSPORT_CODES.has(safeCode)) {
      // Hub transport failure around a possibly-dispatched hub command:
      // admission and refusal are both unproven; downstream reconciles
      // against public reads instead of resending.
      const data: WireBackendErrorData = { kind: "uncertain_outcome" };
      const diagnostic = hubCommandUncertainDiagnostic(operation, error);
      if (diagnostic !== undefined) {
        data.diagnostic = diagnostic;
      }
      return new WireBackendError(data);
    }
    const closeCode = closeCodeOf(error);
    const data: WireBackendErrorData = { kind: "sdk_operation_rejected", code: safeCode };
    if (closeCode !== undefined) {
      data.close_code = closeCode;
    }
    return new WireBackendError(data);
  }

  if (systemCodeOf(error) !== undefined) {
    return new WireBackendError(backendUncertaintyOrUnavailability(operation, error));
  }

  if (operation === "connect" && (error instanceof TypeError || error instanceof RangeError || error instanceof SyntaxError)) {
    return new WireBackendError({ kind: "remote_attachment_rejected" });
  }

  return new WireBackendError(backendUncertaintyOrUnavailability(operation, error));
}

/** The connect/enqueue fallback data: connect failures produce no client
 * attachment (known unavailability); every other operation may have reached
 * the Hub, so it is an uncertain outcome — for enqueue carrying the bounded
 * admission diagnostic (issue #564). */
function backendUncertaintyOrUnavailability(operation: string, error: unknown): WireBackendErrorData {
  if (operation === "connect") {
    return { kind: "remote_attachment_unavailable" };
  }
  const data: WireBackendErrorData = { kind: "uncertain_outcome" };
  if (operation === "enqueue") {
    data.diagnostic = enqueueAdmissionDiagnostic(error);
  }
  return data;
}

/** JSON `error.data` for wire-protocol errors: bounded reason only. */
export function protocolErrorData(reason: WireProtocolReason): { kind: "wire_protocol"; reason: WireProtocolReason } {
  return { kind: "wire_protocol", reason };
}

/** Build one JSON-RPC error frame body from a bridge error. */
export function wireErrorBody(error: unknown): { code: number; message: string; data: JsonValue } {
  if (error instanceof WireBackendError) {
    return { code: -32000, message: BACKEND_ERROR_MESSAGE, data: error.data };
  }
  if (error instanceof WireProtocolError) {
    return { code: error.jsonRpcCode, message: error.message, data: protocolErrorData(error.reason) };
  }
  // Unclassified bridge-internal failure: conservative backend uncertainty
  // with no detail. Never forward native text from unexpected bridge errors.
  return { code: -32000, message: BACKEND_ERROR_MESSAGE, data: { kind: "uncertain_outcome" } };
}
