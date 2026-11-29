"""The authorized on-demand Task telemetry snapshot read (issue #424).

The Owner-facing current-facts read surface of the merged optional
``RuntimeTelemetryReader`` capability (G5a, issue #418): one authorized,
bounded, read-and-discard consultation per existing Task role session,
returned as a Task-scoped collection keyed by the internal TaskAgentSession
identity and its explicit workflow role. No live presentation interest is
registered, no second observer exists, and nothing is recorded durably:
the runtime owns the observations, OpenOrc projects them to the authorized
caller at read time, and the projection exists only for that one response.

Availability discipline (consumed from G5a, never reinterpreted here): a
fact's absence is unknown, unsupported, or unavailable — never a zero, an
idle state, or health. A session that cannot be read (a non-READY binding,
no external identity, a runtime without the reader capability, a failed
read, or a returned snapshot whose identity is not the addressed session)
contributes honestly unknown facts; that is never a failure of the
otherwise authorized Task read. Existing application initialization
evidence may inform CONNECTING; WORKING/READY are never derived from the
Task phase, attachment presence, or admission. Retained costs and the
configured provider/model remain G2-owned reads; the runtime-reported
usage and provenance facts here are separate observations.

The projection is deliberately narrow — no native mapping, no heartbeat
qualification, no presentation lifecycle (G5b2), no SSE (G5c), no session
creation/recovery/wake effects, and no workflow authority.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass
from typing import Final, Protocol, cast
from uuid import UUID

from openorc.adapters.agent_runtime.contract import AgentRuntimeAdapter
from openorc.adapters.agent_runtime.telemetry import RuntimeTelemetrySnapshot
from openorc.domain.connections import WorkflowRole
from openorc.domain.sessions import TaskAgentSession, TaskSessionLifecycleStatus
from openorc.observability import annotate_span, application_span
from openorc.persistence.pool import DatabasePool
from openorc.persistence.sessions import (
    get_task_agent_session_by_id,
    list_task_agent_sessions,
)
from openorc.services.cline_attachment import ClineAttachmentPhase, attach_cline_runtime
from openorc.services.errors import ConflictError, InvalidCommandError
from openorc.services.profile_lifecycle_guard import require_account_operational
from openorc.services.transaction_composition import composed_transaction
from openorc.services.workspace_authorization import require_workspace_task

__all__ = [
    "TaskSessionTelemetry",
    "TaskTelemetrySnapshotProjection",
    "TelemetryRuntimeAttachmentFactory",
    "build_cline_telemetry_factory",
    "project_task_telemetry_snapshot",
]

_TRACER_SCOPE: Final = "openorc.services.task_telemetry_projection"
_SNAPSHOT_SPAN_NAME = "task_telemetry_projection.project_task_telemetry_snapshot"

logger = logging.getLogger(__name__)

TelemetryRuntimeAttachmentFactory = Callable[
    [TaskAgentSession], AbstractContextManager[AgentRuntimeAdapter]
]


class TelemetryReaderRuntime(Protocol):
    """The duck-typed telemetry-reader capability of the attached runtime."""

    def read_telemetry_snapshot(self, session_id: str) -> object:
        """Read the session's independent current facts without effects."""
        ...


@dataclass(frozen=True, slots=True)
class TaskSessionTelemetry:
    """One existing Task role session's read-and-discard telemetry entry.

    ``snapshot`` is the exact G5a neutral snapshot read for the session's
    exact external identity, carried verbatim and never reinterpreted;
    ``None`` when the session could not be read (a non-READY binding, no
    external identity, a runtime without the reader capability, a failed
    read, or a returned snapshot whose identity is not the addressed
    session) — the transport then reports every fact honestly unknown.
    Nothing here is persisted anywhere by this service.
    """

    task_agent_session_id: UUID
    role: WorkflowRole
    lifecycle_status: TaskSessionLifecycleStatus
    snapshot: RuntimeTelemetrySnapshot | None


@dataclass(frozen=True, slots=True)
class TaskTelemetrySnapshotProjection:
    """The transient projection of one Task's existing sessions' telemetry.

    The collection follows the durable bindings' deterministic order and
    never fabricates a session: only the Task's own existing role/session
    bindings and their admitted Connections appear.
    """

    task_id: UUID
    sessions: tuple[TaskSessionTelemetry, ...]


def build_cline_telemetry_factory(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
) -> TelemetryRuntimeAttachmentFactory:
    """Compose the production per-session telemetry read attachment factory.

    The deferred-attachment seam the projection consumes: the service
    decides WHEN the adapter is acquired (strictly after its authorization,
    once per READY binding with an external identity), and this composition
    owns HOW — the exact durable READY binding of the session's own role on
    its admitted Connection, with the session's durable construction context
    supplying the working directory. Construction composes no attachment and
    touches no runtime.
    """

    def factory(session: TaskAgentSession) -> AbstractContextManager[AgentRuntimeAdapter]:
        external_session_id = session.external_session_id
        if external_session_id is None or not external_session_id.strip():
            raise ConflictError("the task session binding carries no external session identity")

        @contextmanager
        def lease() -> Iterator[AgentRuntimeAdapter]:
            with attach_cline_runtime(
                pool,
                workspace_id=workspace_id,
                task_id=task_id,
                role=session.role,
                phase=ClineAttachmentPhase.BOUND,
                external_session_id=external_session_id,
                # The pure observational read-and-discard lease (issue #424):
                # no usage-observer registration and no boundary cost
                # checkpoint — no additional live subscription beside the
                # operational observer and no durable cost-accounting side
                # effect.
                register_usage_observer=False,
            ) as attached:
                yield attached.adapter

        return lease()

    return factory


def _require_uuid_command(value: object, name: str) -> UUID:
    """Reject a malformed command identifier before any read or effect."""
    if not isinstance(value, UUID):
        raise InvalidCommandError(f"{name} must be a UUID")
    return value


def _require_factory(value: object) -> TelemetryRuntimeAttachmentFactory:
    """Require the deferred telemetry attachment factory dependency."""
    if not callable(value):
        raise InvalidCommandError(
            "telemetry_runtime_factory must be a callable returning one adapter "
            "attachment context manager for the exact resolved session binding"
        )
    return cast(TelemetryRuntimeAttachmentFactory, value)


def _read_binding_snapshot(
    binding: TaskAgentSession,
    factory: TelemetryRuntimeAttachmentFactory,
) -> RuntimeTelemetrySnapshot | None:
    """One bounded read-and-discard consultation of one READY binding.

    The exact existing binding is the only session ever read. A runtime
    without the capability, an attachment or read failure, an unreadable
    snapshot shape, or a snapshot whose identity is not the addressed
    external session degrades to ``None`` — honestly unknown facts, never a
    failure of the otherwise authorized Task read. The temporary attachment
    lease is always released; no presentation interest is ever registered
    and ongoing operational consumers are never disturbed.
    """
    if binding.lifecycle_status is not TaskSessionLifecycleStatus.READY:
        return None
    external_session_id = binding.external_session_id
    if external_session_id is None or not external_session_id.strip():
        return None
    try:
        with factory(binding) as runtime:
            read_snapshot = getattr(runtime, "read_telemetry_snapshot", None)
            if not callable(read_snapshot):
                logger.warning(
                    "task telemetry read degraded: the runtime does not implement "
                    "the telemetry reader capability for task session %s",
                    binding.id,
                )
                return None
            reader = cast(TelemetryReaderRuntime, runtime)
            snapshot = reader.read_telemetry_snapshot(external_session_id)
    except Exception as error:  # noqa: BLE001 - the read degrades, never fails the read
        logger.warning(
            "task telemetry read degraded to unknown (%s) for task session %s",
            type(error).__name__,
            binding.id,
        )
        return None
    if not isinstance(snapshot, RuntimeTelemetrySnapshot):
        logger.warning(
            "task telemetry read degraded: an unreadable snapshot shape was "
            "returned for task session %s",
            binding.id,
        )
        return None
    if snapshot.session_id != external_session_id:
        logger.warning(
            "task telemetry read degraded: the returned snapshot identity is not "
            "the addressed session for task session %s",
            binding.id,
        )
        return None
    return snapshot


def project_task_telemetry_snapshot(
    pool: DatabasePool,
    *,
    profile_id: UUID,
    workspace_id: UUID,
    task_id: UUID,
    telemetry_runtime_factory: TelemetryRuntimeAttachmentFactory,
) -> TaskTelemetrySnapshotProjection:
    """Read the Task's existing sessions' current telemetry for its Owner.

    One short authorization transaction (the account-operational barrier and
    the exact authenticated Owner Workspace/Task scope for the claimed
    ``profile_id``) closes before any attachment, credential resolution, or
    runtime access; absent and foreign Tasks keep the uniform not-found
    semantics. The Task's own existing durable bindings are enumerated in
    their deterministic order, and each READY binding with an external
    identity is read once outside any database transaction through the
    deferred authorized attachment factory. After the external I/O, one
    short revalidation transaction re-proves the current authorization and
    the exact unchanged binding identity of every read session — a changed
    binding or lost currentness fails closed and no observation is
    returned. The read takes no effect, registers no presentation interest,
    and records nothing durable.
    """
    with application_span(_TRACER_SCOPE, _SNAPSHOT_SPAN_NAME) as span:
        # --- Phase 0: command shape (no I/O). ---
        _require_uuid_command(profile_id, "profile_id")
        _require_uuid_command(workspace_id, "workspace_id")
        _require_uuid_command(task_id, "task_id")
        factory = _require_factory(telemetry_runtime_factory)
        annotate_span(
            span,
            operation=_SNAPSHOT_SPAN_NAME,
            workspace_id=str(workspace_id),
            task_id=str(task_id),
        )

        # --- Phase 1: authorization (one short transaction, strictly
        # before any attachment, credential resolution, or runtime I/O). ---
        with composed_transaction(pool) as transaction_pool:
            require_account_operational(transaction_pool, profile_id=profile_id)
            require_workspace_task(
                transaction_pool,
                profile_id=profile_id,
                workspace_id=workspace_id,
                task_id=task_id,
            )

        # --- Phase 2: the Task's own existing durable bindings. ---
        bindings = [
            binding
            for binding in list_task_agent_sessions(pool, task_id=task_id)
            if binding.workspace_id == workspace_id and binding.task_id == task_id
        ]

        # --- Phase 3: the bounded observational reads (no transaction
        # open; per-session degradation to unknown, never a read failure). ---
        read_bindings: list[TaskAgentSession] = []
        entries: list[TaskSessionTelemetry] = []
        for binding in bindings:
            snapshot = _read_binding_snapshot(binding, factory)
            if snapshot is not None:
                read_bindings.append(binding)
            entries.append(
                TaskSessionTelemetry(
                    task_agent_session_id=binding.id,
                    role=binding.role,
                    lifecycle_status=binding.lifecycle_status,
                    snapshot=snapshot,
                )
            )

        # --- Phase 4: revalidation after external I/O (one short
        # transaction): the exact binding/current authorization of every
        # read session must still hold before any observation is returned. ---
        with composed_transaction(pool) as transaction_pool:
            require_account_operational(transaction_pool, profile_id=profile_id)
            require_workspace_task(
                transaction_pool,
                profile_id=profile_id,
                workspace_id=workspace_id,
                task_id=task_id,
            )
            for binding in read_bindings:
                current = get_task_agent_session_by_id(
                    transaction_pool, task_agent_session_id=binding.id
                )
                if (
                    current is None
                    or current.workspace_id != workspace_id
                    or current.task_id != task_id
                    or current.external_session_id != binding.external_session_id
                    or current.lifecycle_status is not TaskSessionLifecycleStatus.READY
                ):
                    raise ConflictError(
                        "the addressed task session binding changed during the "
                        "telemetry read; no observations are returned"
                    )

        return TaskTelemetrySnapshotProjection(task_id=task_id, sessions=tuple(entries))
