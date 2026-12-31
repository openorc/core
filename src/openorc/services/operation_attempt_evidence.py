"""Level 1-produced attempt-identity and currentness evidence (F5b, issue #262).

The explicitly threaded, process-local collector the F5b operation coordinator
reads when a Level 1 invocation fails: the durable attempt identities and the
authoritative Task state token that the failing invocation's own Level 1
services produced. Every fact here is trustworthy because it was returned by
the service call that durably committed it inside this invocation — never
re-derived from current durable state, which cannot distinguish this
invocation's attempt from another invocation's still-outstanding work.

- ``ProducedAttemptIdentity`` is one Level 1-produced attempt identity: the
  closed F4 operation family, the durable identity kind, the exact claim /
  iteration / execution UUID, the effect row when it differs (a durably
  authorized retry execution reports the episode's original identity while
  naming its own Execution as the effect row), and a safe machine phase label.
  A service re-records the same attempt with a refined family when the
  invocation reaches the next phase of the same durable identity (the
  planning bootstrap's single claim token roots both the PREPARE and the
  planning-context TRANSITION families); the latest record is authoritative.
- ``InvocationAttemptEvidence`` collects those identities plus the Task
  state token Level 1 established as current for the addressed subject —
  seeded by the caller with the invocation payload's exact token and updated
  at authoritative token rotations (the planning-bootstrap claim rotates the
  token before its failure-prone runtime phases, so the post-claim token is
  recorded at the claim commit itself). The coordinator reports this
  Level 1-established token to Level 2; it never derives expected currentness
  from an unrelated post-failure Task snapshot.

The collector is diagnostic handoff plumbing only: it is never workflow
authority, never durable state, never a session/queue identity, and never
read on the success path. Recording is optional everywhere (``None`` disables
it), so existing callers stay source-compatible and the coordinator fails
closed when a failing invocation produced no identity at all. The optional
runtime-failure annotations (issue #612) extend the same discipline: the
exact failing call's positively known role and bounded initialization
context are bound at the call boundary, snapshotted for an escaping failure
before the binding resets, and consumed at most once — they are part of no
attempt identity and never authority.
"""

from __future__ import annotations

import re
from contextlib import contextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING
from uuid import UUID

from openorc.domain.connections import WorkflowRole
from openorc.domain.operational_failures import (
    GitHubMergeOperation,
    ImplementationAuthorizationPresentationOperation,
    OperationalFailureFamily,
    OriginalAttemptKind,
    PRAuthorizationPresentationOperation,
)
from openorc.domain.pending_interactions import PendingTaskRuntimeInteractionOperation

if TYPE_CHECKING:
    from collections.abc import Iterator

__all__ = [
    "InvocationAttemptEvidence",
    "ProducedAttemptIdentity",
    "RUNTIME_CONTEXT_ALLOWLIST",
    "RuntimeFailureAnnotations",
]

# The closed bounded runtime-context vocabulary (issue #612): the caller-
# positively-known establishment context the failing call carries. Initial
# establishment (session initialization) is distinguished from later calls
# on the same claim (for example a Producer-only workspace preparation)
# because only the establishment call carries the initialization label.
RUNTIME_CONTEXT_ALLOWLIST: frozenset[str] = frozenset({"session_initialization"})

# The bounded machine-identifier shape of the runtime-context label.
_CONTEXT_LABEL_PATTERN = re.compile(r"[a-z][a-z0-9_]*")
_MAX_CONTEXT_LABEL_LENGTH = 64


@dataclass(frozen=True, slots=True)
class RuntimeFailureAnnotations:
    """The bounded safe annotations of the exact failing runtime call.

    The establishment caller's positively known workflow role and bounded
    initialization context, bound at the call boundary — never durable, part
    of no attempt identity, never workflow authority, and never carrying
    payload content. Both fields degrade to absent when the caller does not
    positively know them.
    """

    workflow_role: WorkflowRole | None = None
    runtime_context: str | None = None


@dataclass(frozen=True, slots=True)
class ProducedAttemptIdentity:
    """One Level 1-produced durable attempt identity of the failing invocation.

    ``family`` is the closed Level 2 operation family the attempt belongs to
    (the pending-interaction vocabulary plus, F5d #267, the exact-head GitHub
    merge family and, F5f #269, the exact-head PR-authorization presentation
    family); ``original_attempt_kind``/``original_attempt_id`` name the
    exact durable claim/iteration/execution/attempt row the service
    committed; ``effect_attempt_id`` is the effect row when it differs from
    the original identity (a durably authorized retry's resulting Execution,
    or the merge retry's own consumed attempt); ``phase`` is a safe machine
    label of the service phase that produced it.
    """

    family: OperationalFailureFamily
    original_attempt_kind: OriginalAttemptKind
    original_attempt_id: UUID
    effect_attempt_id: UUID | None
    phase: str


class InvocationAttemptEvidence:
    """The failing invocation's own Level 1-produced handoff facts.

    Append-only for attempt identities (a later record refines an earlier
    one when the same durable identity advances to its next operation
    family) and set-once-per-update for the Level 1-established Task token.
    Construction and recording validate their inputs fail-closed: a malformed
    record is a programming error, never silently discarded.
    """

    def __init__(self) -> None:
        self._identities: list[ProducedAttemptIdentity] = []
        self._current_task_token: UUID | None = None
        self._pending_failure_annotations = RuntimeFailureAnnotations()

    def record_attempt(
        self,
        *,
        family: OperationalFailureFamily,
        original_attempt_kind: OriginalAttemptKind,
        original_attempt_id: UUID,
        effect_attempt_id: UUID | None = None,
        phase: str,
    ) -> None:
        """Record one Level 1-produced durable attempt identity."""
        if not isinstance(
            family,
            (
                PendingTaskRuntimeInteractionOperation,
                GitHubMergeOperation,
                PRAuthorizationPresentationOperation,
                ImplementationAuthorizationPresentationOperation,
            ),
        ):
            raise TypeError(
                "attempt family must be a PendingTaskRuntimeInteractionOperation, "
                "a GitHubMergeOperation, a PRAuthorizationPresentationOperation, "
                "or an ImplementationAuthorizationPresentationOperation"
            )
        if not isinstance(original_attempt_kind, OriginalAttemptKind):
            raise TypeError("attempt kind must be an OriginalAttemptKind")
        if not isinstance(original_attempt_id, UUID):
            raise TypeError("the original attempt id must be a UUID")
        if effect_attempt_id is not None and not isinstance(effect_attempt_id, UUID):
            raise TypeError("the effect attempt id must be a UUID or None")
        if not isinstance(phase, str) or not phase.strip():
            raise TypeError("the attempt phase must be a non-blank string")
        self._identities.append(
            ProducedAttemptIdentity(
                family=family,
                original_attempt_kind=original_attempt_kind,
                original_attempt_id=original_attempt_id,
                effect_attempt_id=effect_attempt_id,
                phase=phase,
            )
        )

    def record_task_token(self, token: UUID) -> None:
        """Record the Task state token Level 1 established as current."""
        if not isinstance(token, UUID):
            raise TypeError("the recorded task state token must be a UUID")
        self._current_task_token = token

    @contextmanager
    def runtime_establishment_scope(
        self,
        *,
        role: WorkflowRole,
        runtime_context: str | None = None,
    ) -> Iterator[None]:
        """Bind the failing-call role/initialization annotations (issue #612).

        Bound around ONE runtime call whose caller positively knows the
        exact workflow role (an establishment, a workspace preparation, a
        detached dispatch). On an exception escaping the scope, the exact
        bound annotations are snapshotted for the escaping failure BEFORE
        the active binding is reset — the coordinator catches only after
        Level 1 unwinds, so the active binding alone would already be
        cleared when it reads. On a normal exit nothing is snapshotted: a
        later call on the same invocation binds its own annotations, so a
        Reviewer establishment failure never leaks onto a later
        Producer-only workspace-preparation failure, and the initialization
        label is carried only by the calls that are initial establishment.
        Annotations are never durable, part of no attempt identity, and
        never workflow authority.
        """
        if not isinstance(role, WorkflowRole):
            raise TypeError("the establishment role must be a WorkflowRole value")
        if runtime_context is not None and (
            not isinstance(runtime_context, str)
            or len(runtime_context) > _MAX_CONTEXT_LABEL_LENGTH
            or _CONTEXT_LABEL_PATTERN.fullmatch(runtime_context) is None
            or runtime_context not in RUNTIME_CONTEXT_ALLOWLIST
        ):
            raise TypeError(
                "the establishment runtime context must be None or a member of "
                "RUNTIME_CONTEXT_ALLOWLIST"
            )
        try:
            yield
        except BaseException:
            self._pending_failure_annotations = RuntimeFailureAnnotations(
                workflow_role=role, runtime_context=runtime_context
            )
            raise

    def consume_failure_annotations(self) -> RuntimeFailureAnnotations:
        """The snapshotted annotations of the escaping failure, read once.

        The pending slot is atomically cleared on read, so a later failing
        call on the same invocation can never inherit an earlier call's
        annotations; a call that fails outside any establishment scope
        yields the absent annotations.
        """
        annotations = self._pending_failure_annotations
        self._pending_failure_annotations = RuntimeFailureAnnotations()
        return annotations

    @property
    def latest_identity(self) -> ProducedAttemptIdentity | None:
        """The latest recorded attempt identity, or ``None`` when none exists.

        The latest record is the phase the failing invocation reached: a
        failure during or after a phase reports that phase's identity, and an
        invocation that produced no durable identity reports nothing.
        """
        return self._identities[-1] if self._identities else None

    @property
    def current_task_token(self) -> UUID | None:
        """The Task state token Level 1 established as current, if any."""
        return self._current_task_token
