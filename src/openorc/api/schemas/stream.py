"""Wire DTOs for the authorized Workspace SSE live-update stream (issue #399).

Thin transport models only: the subscription policy belongs to the application
services and these models never duplicate it. The ``data_changed`` message is
the exact identifier-only invalidation envelope; the ``workflow_event``
message reuses the existing G2c :class:`WorkflowEventRead` DTO unchanged so
the two wire shapes for the same audit fact can never drift. The
``runtime_telemetry`` message (issue #422) is the optional Task-interest
telemetry category: three explicitly discriminated safe payload variants
(registration, observation, scoped loss) projecting the G5b2 neutral
delivery boundary — internal identities, the G5a kind/freshness vocabulary,
and nothing opaque, native, credential-bearing, or audit-bearing.
"""

from __future__ import annotations

from typing import Literal
from uuid import UUID

from pydantic import BaseModel, StrictBool, StrictFloat, StrictInt, StrictStr

from openorc.api.schemas.tasks import TaskTelemetryUsageRead

__all__ = [
    "WorkspaceStreamDataChangedRead",
    "WorkspaceStreamTelemetryLossRead",
    "WorkspaceStreamTelemetryObservationRead",
    "WorkspaceStreamTelemetryRegistrationRead",
    "WorkspaceStreamTelemetrySessionRegistrationRead",
]


class WorkspaceStreamDataChangedRead(BaseModel):
    """The public ``data_changed`` live-stream message (issue #399).

    Identifier-only invalidation hint: the Workspace scope, the changed
    resource's type from the closed vocabulary (workspace, project,
    repository, issue, task, connection, role_binding, refresh), and the
    resource's internal UUID. The workspace resource's ID equals the
    ``workspace_id``; the role_binding resource ID is the binding row's own
    identity (or the broader Workspace hint as published). The resource may
    already be deleted: a correctly scoped invalidation never requires the
    resource to still exist. No full resources, patches, frontend cache keys,
    table names, or raw metadata are carried, and dependent list/detail/
    history/action query invalidation is documented against the G4b
    publication coverage map.
    """

    workspace_id: UUID
    resource_type: StrictStr
    resource_id: UUID


# --- the optional runtime_telemetry category (issue #422) -----------------------


class WorkspaceStreamTelemetrySessionRegistrationRead(BaseModel):
    """One existing Task role session's presentation registration outcome.

    The internal TaskAgentSession identity with its explicit workflow role,
    the ``registered``/``unavailable`` availability, and — for an
    unavailable outcome — exactly one safe machine reason from the G5b2
    refusal vocabulary (host_unavailable, presentation_unsupported,
    observer_unavailable, observer_at_capacity,
    observation_attachment_failed, operational_registration_pending,
    session_not_established). No external session identity, native
    coordinate, or credential material ever appears here.
    """

    task_agent_session_id: UUID
    role: StrictStr
    availability: StrictStr
    unavailable_reason: StrictStr | None


class WorkspaceStreamTelemetryRegistrationRead(BaseModel):
    """The ``registration`` variant of a ``runtime_telemetry`` message.

    Emitted exactly once per stream after the optional acquisition completes
    and strictly before that interest's observations — never a substitute
    for the transport-level readiness comment, which establishes nothing
    about presentation registration. ``available=false`` with a Task-level
    reason (``host_unavailable`` when the serving process hosts no
    observation host, ``task_unavailable`` when the optional acquisition
    itself failed) carries an empty session list; an available outcome with
    an empty session list is the honest no-session case — no session ID is
    ever fabricated, and a partially registered Task reports each existing
    session's outcome explicitly.
    """

    variant: Literal["registration"] = "registration"
    workspace_id: UUID
    task_id: UUID
    available: bool
    task_unavailable_reason: StrictStr | None
    sessions: list[WorkspaceStreamTelemetrySessionRegistrationRead]


class WorkspaceStreamTelemetryObservationRead(BaseModel):
    """The ``observation`` variant of a ``runtime_telemetry`` message.

    One drained neutral presentation observation: the internal Workspace/
    Task/TaskAgentSession identity with the explicit role, the G5a neutral
    observation ``kind`` and ``freshness``, and the safe bounded
    observational fields the G5b2 delivery boundary projects — bounded
    commentary text (with its ``truncated`` flag), the neutral
    tool/notice/error vocabulary, and runtime-reported usage readings.
    No raw reasoning, transcript, formal-result payload, credentials,
    native runtime coordinates, opaque handles, or audit facts appear
    here; transient usage is not a second retained-cost delivery path (G2
    retained cost and G4 invalidation remain canonical).
    """

    variant: Literal["observation"] = "observation"
    workspace_id: UUID
    task_id: UUID
    task_agent_session_id: UUID
    role: StrictStr
    kind: StrictStr
    freshness: StrictStr
    text: StrictStr | None
    truncated: StrictBool
    tool_name: StrictStr | None
    tool_call_id: StrictStr | None
    tool_category: StrictStr | None
    duration_ms: StrictInt | StrictFloat | None
    iteration: StrictInt | None
    had_tool_calls: StrictBool | None
    tool_call_count: StrictInt | None
    notice_category: StrictStr | None
    notice_reason: StrictStr | None
    error_class: StrictStr | None
    recoverable: StrictBool | None
    turn_usage: TaskTelemetryUsageRead | None
    cumulative_usage: TaskTelemetryUsageRead | None
    reasoning_tokens: StrictInt | StrictFloat | None
    usage_scope: StrictStr


class WorkspaceStreamTelemetryLossRead(BaseModel):
    """The ``loss`` variant of a ``runtime_telemetry`` message.

    One scoped presentation loss/unavailable outcome over the closed safe
    token vocabulary (``known_loss``, ``invalidated``, ``retired``,
    ``overflow``, ``task_unavailable``). A per-session loss names only the
    affected internal session identity and never carries the discarded
    evidence or any unauthorized session detail; the Task-scoped case
    (``task_agent_session_id=null``, ``task_unavailable``) carries no
    session identity at all. Affected stale live state must be
    invalidated; the documented resubscription and snapshot-read sequence
    re-establishes current facts. No replay, backfill, or ordering
    guarantee exists.
    """

    variant: Literal["loss"] = "loss"
    workspace_id: UUID
    task_id: UUID
    task_agent_session_id: UUID | None
    reason: StrictStr
