"""Scoped admission-diagnostic context and the bounded admission warning
(issue #564).

An uncertain detached-turn admission used to be diagnosable only by
inferring from queue state. This module owns the two small artifacts that
make it diagnosable from ordinary worker logs without creating a second
copy of workflow state:

- one scoped ``ContextVar`` binding the safe identifiers of the exact
  committed dispatch attempt (workspace, task, operation, send claim,
  detached-turn receipt) around a single admission call on the calling
  thread, always reset in ``finally``;
- one searchable ``runtime_admission_uncertain`` warning emitted on the
  calling thread before backend failure normalization discards the bounded
  evidence, carrying the bound identifiers, the last observed step, the
  bounded reason, and the monotonic elapsed milliseconds — visible both in
  the ordinary stderr message and as structured log-record attributes.

Safety is structural: stage and reason are validated against closed
allowlists before emission (unfamiliar values degrade to ``unknown``), and
only the bound safe identifiers may appear. The optional attempt identity
(issue #612) carries the committed attempt's own kind label and id under
their own bounded fields — never reshaped into a send claim — and every
field is validated at the emission boundary, so no arbitrary text can pass.
No arbitrary error text, raw
native codes, native request IDs, payloads, prompts, endpoints, credentials,
transcripts, or private environment details can pass through this boundary.
Diagnostics are never workflow authority: they never authorize settlement,
retry, redispatch, or release.
"""

from __future__ import annotations

import logging
import re
import uuid as uuid_module
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar, Token
from dataclasses import dataclass

from openorc.observability.attributes import (
    DETACHED_TURN_RECEIPT_ID,
    OPERATION,
    ORIGINAL_ATTEMPT_ID,
    ORIGINAL_ATTEMPT_KIND,
    RUNTIME_ADMISSION_ELAPSED_MS,
    RUNTIME_ADMISSION_REASON,
    RUNTIME_ADMISSION_STAGE,
    SEND_CLAIM_ID,
    TASK_ID,
    WORKSPACE_ID,
)

__all__ = [
    "ADMISSION_REASON_ALLOWLIST",
    "ADMISSION_STAGE_ALLOWLIST",
    "AdmissionDiagnosticContext",
    "SDK_ADMISSION_STAGES",
    "admission_diagnostic_context",
    "admission_diagnostic_context_snapshot",
    "emit_runtime_admission_uncertain",
]

# The closed stage vocabulary (issue #564): the SDK-side enqueue steps the
# bridge can observe per invocation, the local bridge-process failure steps
# recorded when SDK progress is unavailable, and the ``unknown`` fallback.
SDK_ADMISSION_STAGES: frozenset[str] = frozenset(
    {"hub_acquire", "command_pending", "dispatch_callback", "reply_received"}
)
LOCAL_ADMISSION_STAGES: frozenset[str] = frozenset(
    {
        "bridge_write_failed",
        "bridge_timeout",
        "bridge_lost",
        "invalid_rpc_response",
        "invalid_rpc_result",
    }
)
ADMISSION_STAGE_ALLOWLIST: frozenset[str] = (
    SDK_ADMISSION_STAGES | LOCAL_ADMISSION_STAGES | {"unknown"}
)

# The closed bounded reason vocabulary mapped from qualified native evidence.
ADMISSION_REASON_ALLOWLIST: frozenset[str] = frozenset(
    {
        "command_timeout",
        "connect_timeout",
        "connect_failed",
        "connection_closed",
        "connection_not_open",
        "invalid_ack",
        "unknown",
    }
)

logger = logging.getLogger(__name__)

# The bounded safe shapes of the optional attempt-identity fields (issue
# #612): the kind label is a lowercase snake_case machine identifier of
# bounded length and the id a parseable UUID string, so arbitrary text can
# never pass through this boundary.
_MACHINE_IDENTIFIER = re.compile(r"[a-z][a-z0-9_]*")
_MAX_ATTEMPT_LABEL_LENGTH = 64


@dataclass(frozen=True)
class AdmissionDiagnosticContext:
    """The bounded safe identifiers of one committed dispatch attempt.

    Bound around one admission call on the calling thread; never durable,
    never workflow authority, and never carrying payload content. The
    optional attempt identity (issue #612) carries the committed attempt's
    OWN kind label and id — a bootstrap claim is never reshaped into a send
    claim — and the optional receipt is the positively recorded
    detached-turn receipt when the composition recorded one before the
    admission. Absent identifiers render ``unknown`` in the warning; none
    is ever invented.
    """

    workspace_id: str
    task_id: str
    operation: str
    send_claim_id: str | None = None
    receipt_id: str | None = None
    attempt_kind: str | None = None
    attempt_id: str | None = None


_ADMISSION_DIAGNOSTIC_CONTEXT: ContextVar[AdmissionDiagnosticContext | None] = ContextVar(
    "openorc_admission_diagnostic", default=None
)


@contextmanager
def admission_diagnostic_context(
    *,
    workspace_id: str,
    task_id: str,
    operation: str,
    send_claim_id: str | None = None,
    receipt_id: str | None = None,
    attempt_kind: str | None = None,
    attempt_id: str | None = None,
) -> Iterator[None]:
    """Bind the committed attempt's safe identifiers around one admission
    call; the binding is always reset (the context manager's ``finally``),
    including on failure.
    """
    token: Token[AdmissionDiagnosticContext | None] = _ADMISSION_DIAGNOSTIC_CONTEXT.set(
        AdmissionDiagnosticContext(
            workspace_id=workspace_id,
            task_id=task_id,
            operation=operation,
            send_claim_id=send_claim_id,
            receipt_id=receipt_id,
            attempt_kind=attempt_kind,
            attempt_id=attempt_id,
        )
    )
    try:
        yield
    finally:
        _ADMISSION_DIAGNOSTIC_CONTEXT.reset(token)


def admission_diagnostic_context_snapshot() -> AdmissionDiagnosticContext | None:
    """The currently bound attempt identifiers, or ``None`` when unbound."""
    return _ADMISSION_DIAGNOSTIC_CONTEXT.get()


def _parseable_uuid(value: str) -> bool:
    try:
        uuid_module.UUID(value)
    except (TypeError, ValueError):
        return False
    return True


def emit_runtime_admission_uncertain(
    *, stage: str | None, reason: str | None, elapsed_ms: float
) -> None:
    """Emit the searchable bounded admission warning on the calling thread.

    The message carries the literal ``runtime_admission_uncertain`` marker so
    ordinary worker logs are searchable, plus the bound safe identifiers, the
    last observed step, the bounded reason, and the monotonic elapsed
    milliseconds; the same safe fields ride the record's structured
    attributes (the default stderr formatter renders only the message).
    Stage and reason are validated against the closed allowlists — an absent,
    malformed, or unfamiliar value degrades to ``unknown`` — so no arbitrary
    text can pass. Exactly one warning is emitted per admission failure
    carrying evidence; callers are responsible for that one-shot discipline.
    """
    safe_stage = (
        stage if isinstance(stage, str) and stage in ADMISSION_STAGE_ALLOWLIST else "unknown"
    )
    safe_reason = (
        reason if isinstance(reason, str) and reason in ADMISSION_REASON_ALLOWLIST else "unknown"
    )
    elapsed = int(round(max(0.0, float(elapsed_ms))))
    context = _ADMISSION_DIAGNOSTIC_CONTEXT.get()
    attempt_kind = (
        context.attempt_kind
        if context is not None
        and isinstance(context.attempt_kind, str)
        and _MACHINE_IDENTIFIER.fullmatch(context.attempt_kind) is not None
        and len(context.attempt_kind) <= _MAX_ATTEMPT_LABEL_LENGTH
        else None
    )
    attempt_id = (
        context.attempt_id
        if context is not None
        and isinstance(context.attempt_id, str)
        and len(context.attempt_id) <= _MAX_ATTEMPT_LABEL_LENGTH
        and _parseable_uuid(context.attempt_id)
        else None
    )
    send_claim = context.send_claim_id if context is not None else None
    receipt = context.receipt_id if context is not None else None
    fields = [
        f"workspace_id={context.workspace_id if context is not None else 'unknown'}",
        f"task_id={context.task_id if context is not None else 'unknown'}",
        f"operation={context.operation if context is not None else 'unknown'}",
        f"send_claim_id={send_claim if send_claim is not None else 'unknown'}",
        f"receipt_id={receipt if receipt is not None else 'unknown'}",
    ]
    if attempt_kind is not None:
        fields.append(f"attempt_kind={attempt_kind}")
    if attempt_id is not None:
        fields.append(f"attempt_id={attempt_id}")
    fields.extend(
        [
            f"stage={safe_stage}",
            f"reason={safe_reason}",
            f"elapsed_ms={elapsed}",
        ]
    )
    extra: dict[str, str | int] = {
        RUNTIME_ADMISSION_STAGE: safe_stage,
        RUNTIME_ADMISSION_REASON: safe_reason,
        RUNTIME_ADMISSION_ELAPSED_MS: elapsed,
    }
    if context is not None:
        extra.update(
            {
                WORKSPACE_ID: context.workspace_id,
                TASK_ID: context.task_id,
                OPERATION: context.operation,
            }
        )
        if context.send_claim_id is not None:
            extra[SEND_CLAIM_ID] = context.send_claim_id
        if context.receipt_id is not None:
            extra[DETACHED_TURN_RECEIPT_ID] = context.receipt_id
        if attempt_kind is not None:
            extra[ORIGINAL_ATTEMPT_KIND] = attempt_kind
        if attempt_id is not None:
            extra[ORIGINAL_ATTEMPT_ID] = attempt_id
    logger.warning("runtime_admission_uncertain %s", " ".join(fields), extra=extra)
