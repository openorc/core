"""Deterministic parsing and validation of OpenOrc formal responses (issue #65).

``parse_formal_response`` is the shared boundary every OpenOrc-facing agent
response passes through: it isolates exactly one explicit JSON object from the
response text, classifies its response family and schema version, validates it
against the canonical v1 JSON Schema asset, and returns a typed protocol
model.

Harmless presentation tolerance only:

- surrounding whitespace;
- a single Markdown code fence around an otherwise valid JSON object;
- exactly one independently parseable JSON object amid non-JSON prose;
- unknown extra properties in the formal object itself (issue #565), which are
  projected away: only the schema-defined fields reach the typed result, and
  extra values are never semantic input or trusted evidence.

Extraction is defined on JSON-object candidates, not raw brace-balanced text:
a brace-balanced span is a candidate if and only if it parses as a complete
JSON object. Brace-like prose (``{big}``, ``{name}``) is harmless noise that
neither creates ambiguity nor gets repaired. Nested objects inside an outer
span never become separate candidates, and valid objects are never salvaged
out of malformed outer spans.

The surrounding prose is never semantic input: it cannot supply, repair,
override, or disambiguate any field of the formal object.

One bounded best-effort repair fallback exists (issue #588): when ordinary
extraction fails syntactically on a response the caller explicitly expects to
be one of the canonical v1 response families, the single identifiable
malformed JSON-object candidate isolated by the existing candidate extraction
is supplied to exactly one repair attempt, ``json_repair.repair_json(candidate,
strict=True, skip_json_loads=True, stream_stable=True, return_objects=True)``.
A surrounding Markdown fence contributes no braces, so the same span isolation
already covers a fenced response; the raw response text itself is never handed
to the library, and a response with more than one brace-balanced span keeps
its ordinary failure so multi-object ambiguity stays rejected. The library
owns best-effort syntax repair heuristics; nothing schema-guided or
family-specific is passed to it and no schema is supplied. A library exception
or a non-object result keeps the original extraction failure, and there is no
recursive repair. A repaired object follows exactly the same
response-family/version,
expected-family, canonical-schema validation and typed projection path as an
ordinarily decoded object: heuristic repair cannot guarantee exact content
preservation, so repaired objects receive no relaxed validation. A response
with no expected family, an ambiguous multi-object response, a syntactically
valid response (including a schema-invalid one), any runtime/provider
envelope, MCP/API input, or Owner-Reviewer discussion never reaches the
fallback. There is no retry, replay, or authority inference.

Classification precedence is deterministic: unknown ``type``, then unsupported
``schema_version``, then expected-family mismatch, then canonical-schema
validation. A Reviewer ``CHANGES_REQUESTED`` outcome is a valid protocol
result, never a protocol failure. An explicit ``ACCEPTED`` review outcome
ignores any supplied ``findings`` value completely and yields the typed result
with an empty findings collection.

Runtime/provider-specific outer envelopes are not handled here: an Agent
Runtime adapter strips its own transport wrapper before invoking this parser
(issue #67).
"""

from __future__ import annotations

import json
from typing import Any

import json_repair
from jsonschema import Draft202012Validator

from openorc.protocol import schema_assets
from openorc.protocol.errors import (
    AmbiguousFormalResponseError,
    FormalObjectNotFoundError,
    MalformedFormalObjectError,
    SchemaInvalidPayloadError,
    UnexpectedResponseTypeError,
    UnknownResponseTypeError,
    UnsupportedSchemaVersionError,
)
from openorc.protocol.models import (
    FORMAL_RESPONSE_FAMILIES,
    IMPLEMENTATION_RESULT_FAMILY,
    PLAN_RESULT_FAMILY,
    REVIEW_OUTCOME_ACCEPTED,
    REVIEW_RESULT_FAMILY,
    SCHEMA_VERSION,
    SESSION_READY_FAMILY,
    WORKSPACE_RESULT_FAMILY,
    FormalResponse,
    ImplementationResult,
    PlanResult,
    PrResult,
    ReviewFinding,
    ReviewResult,
    SessionReady,
    WorkspaceResult,
)

_MAX_REPORTED_SCHEMA_ERRORS = 5


def parse_formal_response(
    raw: str | dict[str, Any],
    *,
    expected_family: str | None = None,
) -> FormalResponse:
    """Parse one formal response from response text or an already-isolated object.

    Returns the typed protocol result for the response family. Raises a
    ``ProtocolError`` subclass when the response fails the protocol contract;
    the error is a protocol failure for the caller to handle, never a semantic
    outcome.
    """
    if isinstance(raw, dict):
        payload = raw
    else:
        try:
            payload = _extract_formal_object(raw)
        except (MalformedFormalObjectError, FormalObjectNotFoundError) as extraction_failure:
            # Bounded best-effort repair (issue #588): only a response the
            # caller explicitly expects to be one of the canonical v1 response
            # families is eligible, and only after ordinary syntactic
            # extraction fails. An ambiguous multi-object response is never a
            # repair candidate; the fallback's single library attempt is the
            # only repair gate.
            if expected_family not in FORMAL_RESPONSE_FAMILIES:
                raise
            repaired = _best_effort_repaired_payload(raw)
            if repaired is None:
                raise extraction_failure from None
            payload = repaired
    family = _response_family(payload)
    _response_schema_version(payload)
    if expected_family is not None and family != expected_family:
        raise UnexpectedResponseTypeError(
            f"formal response family {family!r} does not match the expected response family"
        )
    _validate_against_canonical_schema(family, payload)
    return _build_result(family, payload)


def _extract_formal_object(text: str) -> dict[str, Any]:
    """Isolate exactly one explicit JSON object without semantic inference."""
    stripped = text.strip()
    if not stripped:
        raise FormalObjectNotFoundError("formal response contains no JSON object")

    parsed_candidates: list[dict[str, Any]] = []
    unparsable_span_count = 0
    for span in _top_level_object_spans(stripped):
        parsed = _parse_json_object(span)
        if parsed is None:
            unparsable_span_count += 1
        else:
            parsed_candidates.append(parsed)

    if len(parsed_candidates) > 1:
        raise AmbiguousFormalResponseError(
            "formal response contains multiple JSON-object candidates; "
            "protocol parsing never chooses among them"
        )
    if len(parsed_candidates) == 1:
        return parsed_candidates[0]
    if unparsable_span_count:
        raise MalformedFormalObjectError("the isolated JSON-object payload is not valid JSON")
    raise FormalObjectNotFoundError(
        "formal response contains no syntactically identifiable JSON object"
    )


def _parse_json_object(span: str) -> dict[str, Any] | None:
    try:
        parsed = json.loads(span)
    except ValueError:  # json.JSONDecodeError is a ValueError
        return None
    return parsed if isinstance(parsed, dict) else None


def _top_level_object_spans(text: str) -> list[str]:
    """Return the outermost brace-balanced spans of the text.

    The scan tracks JSON string literals and escapes so braces inside strings
    never break span boundaries. Unmatched braces in surrounding prose are
    ignored, and nested braces belong to their outermost span.
    """
    spans: list[str] = []
    depth = 0
    start = -1
    in_string = False
    escaped = False
    for index, char in enumerate(text):
        if in_string:
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == '"':
                in_string = False
            continue
        if char == '"':
            in_string = True
        elif char == "{":
            if depth == 0:
                start = index
            depth += 1
        elif char == "}" and depth > 0:
            depth -= 1
            if depth == 0:
                spans.append(text[start : index + 1])
                start = -1
    return spans


# --- shared best-effort formal-response JSON repair (issue #588) ---------------


def _best_effort_repaired_payload(raw: str) -> dict[str, Any] | None:
    """Attempt one best-effort JSON syntax repair of the isolated candidate.

    The malformed JSON-object candidate is isolated by the
    existing candidate extraction; a surrounding Markdown fence contributes no
    braces, so the same span isolation covers a fenced response, and the raw
    response text itself is never handed to the library. The pinned library
    owns the repair heuristics under the qualified configuration; this
    boundary never supplies a schema, a response family, or any
    family-specific logic. Without exactly one identifiable candidate — no
    object at all, or more than one, so multi-object ambiguity stays rejected —
    and on any repair exception or unusable (non-object) result, ``None`` is
    returned so the original ordinary extraction failure — the existing typed
    protocol failure — is preserved; there is no recursive repair. A returned
    object is never trusted beyond being a JSON object: it proceeds through
    the unchanged family/version, expected-family, canonical-schema validation
    and typed projection path.
    """
    spans = _top_level_object_spans(raw.strip())
    if len(spans) != 1:
        return None
    try:
        repaired = json_repair.repair_json(
            spans[0],
            strict=True,
            skip_json_loads=True,
            stream_stable=True,
            return_objects=True,
        )
    except Exception:  # any repair failure is a non-repair, never a new failure mode
        return None
    return repaired if isinstance(repaired, dict) else None


def _response_family(payload: dict[str, Any]) -> str:
    family = payload.get("type")
    if not isinstance(family, str) or family not in FORMAL_RESPONSE_FAMILIES:
        raise UnknownResponseTypeError(
            "formal response 'type' does not name a canonical v1 response family"
        )
    return family


def _response_schema_version(payload: dict[str, Any]) -> int:
    version = payload.get("schema_version")
    if type(version) is not int or version != SCHEMA_VERSION:
        raise UnsupportedSchemaVersionError(
            f"formal response 'schema_version' is not the supported canonical "
            f"v{SCHEMA_VERSION} value"
        )
    return version


def _validate_against_canonical_schema(family: str, payload: dict[str, Any]) -> None:
    schema = schema_assets.load_schema(family)
    errors = sorted(
        Draft202012Validator(schema).iter_errors(payload),
        key=lambda error: (error.json_path, str(error.validator)),
    )
    if errors:
        reported = "; ".join(
            f"{error.json_path} failed '{error.validator}'"
            for error in errors[:_MAX_REPORTED_SCHEMA_ERRORS]
        )
        raise SchemaInvalidPayloadError(
            f"{family} payload failed canonical v{SCHEMA_VERSION} schema validation: {reported}"
        )


def _build_result(family: str, payload: dict[str, Any]) -> FormalResponse:
    if family == SESSION_READY_FAMILY:
        return SessionReady(status=payload["status"])
    if family == PLAN_RESULT_FAMILY:
        return PlanResult(plan=payload["plan"])
    if family == REVIEW_RESULT_FAMILY:
        if payload["outcome"] == REVIEW_OUTCOME_ACCEPTED:
            # An explicit ACCEPTED outcome ignores any supplied findings value
            # completely (issue #565): absent, null, empty, populated, or
            # wrong-shaped findings are never inspected, validated, or
            # persisted.
            return ReviewResult(outcome=payload["outcome"], summary=payload["summary"], findings=())
        findings = tuple(
            ReviewFinding(summary=finding["summary"], details=finding["details"])
            for finding in payload["findings"]
        )
        return ReviewResult(
            outcome=payload["outcome"], summary=payload["summary"], findings=findings
        )
    if family == IMPLEMENTATION_RESULT_FAMILY:
        return ImplementationResult(
            status=payload["status"],
            branch=payload["branch"],
            summary=payload["summary"],
            changes=tuple(payload["changes"]),
            validation=tuple(payload["validation"]),
            notes=payload.get("notes"),
        )
    if family == WORKSPACE_RESULT_FAMILY:
        return WorkspaceResult(
            operation=payload["operation"], status=payload["status"], summary=payload["summary"]
        )
    # PR_RESULT_FAMILY is the only remaining canonical family.
    return PrResult(title=payload["title"], body=payload["body"])
