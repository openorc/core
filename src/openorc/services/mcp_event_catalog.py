"""The approved MCP Events catalog, filter validation and projection seam.

The shared seam behind the official MCP Events extension (SEP-3415 Beta,
pinned snapshot ``537c03d0815f422ce2b347651185164d53abbd32``, MCP
2026-07-28) for the approved 11-event AX catalog (issue #544) — one seam
owned by the MCP Events transport capability and consumed by both the
protocol surface and the later asynchronous delivery leaf (issue #529):

- the static event-type descriptors served by ``events/list`` — exactly one
  entry per approved event, never paginated, webhook delivery only, with
  exact closed ``inputSchema``/``payloadSchema`` objects;
- the subscription-argument validation and canonicalization the actual
  service-side authorization and matching key on (closed shapes, canonical
  UUID renderings — validation and projection agree with discovery by
  construction); and
- the safe occurrence projection of a committed WorkflowEvent into the
  pinned occurrence shape (``eventId``/``name``/``timestamp``/``data``/
  ``cursor: null``) with the exact allowlisted payload fields per event.

This module is pure: no I/O, no SDK import, and only the locked domain
event vocabulary — no service, persistence, or transport import. The
occurrence projection (issue #529) consumes exactly the authorized
``PublicWorkflowEvent`` shape the focused Owner event read
(``services/event_reads.read_workflow_event_for_owner``) returns — typed
structurally so the pure module never imports the read machinery while
pyright still proves the alignment. Everything unprojectable fails closed —
required scope, subject pair, or outcome evidence that a producer did not
record is never fabricated, filled, or guessed.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Final, Protocol
from uuid import UUID

from jsonschema import Draft202012Validator

from openorc.domain.events import WorkflowEventType

__all__ = [
    "APPROVED_EVENT_COUNT",
    "EventDescriptor",
    "ProjectableEvent",
    "UnprojectableEventError",
    "describe_catalog",
    "event_descriptor",
    "project_occurrence",
    "project_occurrence_data",
    "validate_and_canonicalize_arguments",
]

APPROVED_EVENT_COUNT: Final[int] = 11

_UUID_FIELD: Final[dict[str, object]] = {"type": "string", "format": "uuid"}

# The safe committed gate outcomes an ``owner_gate_resolved`` occurrence may
# project (the settled v1 OwnerGate terminal vocabulary; ``pending`` is not a
# resolution). Anything else in a committed context is omitted — the fact is
# unprojectable, never invented.
_GATE_OUTCOME_VALUES: Final[frozenset[str]] = frozenset(
    {"approved", "rejected", "cancelled", "settled"}
)


class UnprojectableEventError(Exception):
    """A committed WorkflowEvent cannot be projected onto its approved shape.

    Raised fail-closed when a committed fact lacks the required scope,
    modeled subject pair, or safe outcome evidence its approved payload shape
    requires. The caller treats the fact as not projectable — it never
    fabricates identifiers, never null-fills, and never widens the payload.
    The exception carries no event content.
    """


class ProjectableEvent(Protocol):
    """The exact authorized public event shape the projector consumes.

    Structurally ``services.event_reads.PublicWorkflowEvent`` — the safe
    public projection of one committed WorkflowEvent as returned by the
    focused Owner read. The event type is the locked string vocabulary
    (never the domain enum), so an unprojectable or unknown type fails
    closed instead of being converted unchecked."""

    @property
    def id(self) -> UUID: ...

    @property
    def workspace_id(self) -> UUID: ...

    @property
    def task_id(self) -> UUID | None: ...

    @property
    def event_type(self) -> str: ...

    @property
    def subject_type(self) -> str | None: ...

    @property
    def subject_id(self) -> UUID | None: ...

    @property
    def context(self) -> Mapping[str, object]: ...

    @property
    def created_at(self) -> datetime: ...


@dataclass(frozen=True, slots=True)
class EventDescriptor:
    """One approved event type's static descriptor (the ``EventType`` shape)."""

    name: str
    title: str
    description: str
    input_schema: dict[str, object]
    payload_schema: dict[str, object]

    def as_descriptor(self) -> dict[str, object]:
        """Return the pinned ``EventType`` wire shape (webhook delivery only)."""
        return {
            "name": self.name,
            "title": self.title,
            "description": self.description,
            "delivery": ["webhook"],
            "inputSchema": self.input_schema,
            "payloadSchema": self.payload_schema,
        }


def _input_schema(*, allow_task: bool) -> dict[str, object]:
    """The closed subscription-argument schema for one catalog family.

    ``workspace_id`` is required everywhere; Task events additionally allow
    the optional non-null ``task_id`` (its omission selects all authorized
    Task occurrences in the Workspace). Every other property is invalid.
    """
    properties: dict[str, object] = {"workspace_id": _UUID_FIELD}
    if allow_task:
        properties["task_id"] = _UUID_FIELD
    return {
        "type": "object",
        "properties": properties,
        "required": ["workspace_id"],
        "additionalProperties": False,
    }


def _payload_schema(*fields: tuple[str, str]) -> dict[str, object]:
    """The closed payload schema from one event's ordered required fields."""
    properties: dict[str, object] = {}
    required: list[str] = []
    for name, kind in fields:
        if kind == "uuid":
            properties[name] = _UUID_FIELD
        else:
            properties[name] = {"type": "string", "enum": sorted(_GATE_OUTCOME_VALUES)}
        required.append(name)
    return {
        "type": "object",
        "properties": properties,
        "required": required,
        "additionalProperties": False,
    }


def _descriptor(
    name: str,
    title: str,
    description: str,
    *,
    allow_task: bool,
    payload: tuple[tuple[str, str], ...],
) -> EventDescriptor:
    return EventDescriptor(
        name=name,
        title=title,
        description=description,
        input_schema=_input_schema(allow_task=allow_task),
        payload_schema=_payload_schema(*payload),
    )


# The approved 11-event catalog (issue #544). Event names and semantics
# derive from the locked committed WorkflowEvent vocabulary; the subject
# fields name the actual modeled typed subject pair, never a derived id.
EVENT_CATALOG: Final[tuple[EventDescriptor, ...]] = (
    _descriptor(
        "workspace_configuration_changed",
        "Workspace configuration changed",
        "A committed Workspace configuration change was recorded. Read "
        "get_workspace for the current settings; the payload never carries "
        "the settings contents.",
        allow_task=False,
        payload=(("workspace_id", "uuid"),),
    ),
    _descriptor(
        "task_created",
        "Task created",
        "A Task was recorded from intake. Read get_task for the Task.",
        allow_task=True,
        payload=(("workspace_id", "uuid"), ("task_id", "uuid")),
    ),
    _descriptor(
        "task_started",
        "Task started",
        "The Owner Start was recorded and the Task queued for admission — "
        "not a scheduler execution. Read get_task for the Task.",
        allow_task=True,
        payload=(("workspace_id", "uuid"), ("task_id", "uuid")),
    ),
    _descriptor(
        "planning_started",
        "Planning started",
        "Planning admission or start was recorded. Read get_task for the Task.",
        allow_task=True,
        payload=(("workspace_id", "uuid"), ("task_id", "uuid")),
    ),
    _descriptor(
        "implementation_authorized",
        "Implementation authorized",
        "The Owner authorized the exact recorded plan revision. Read get_task for the Task.",
        allow_task=True,
        payload=(
            ("workspace_id", "uuid"),
            ("task_id", "uuid"),
            ("plan_revision_id", "uuid"),
        ),
    ),
    _descriptor(
        "pr_created",
        "Pull request created",
        "The canonical pull request publication was recorded. Read get_task for the Task.",
        allow_task=True,
        payload=(
            ("workspace_id", "uuid"),
            ("task_id", "uuid"),
            ("task_pull_request_id", "uuid"),
        ),
    ),
    _descriptor(
        "owner_gate_created",
        "Owner gate created",
        "An Owner gate was created. Read get_task for the exact current gate, "
        "its offered actions and the Owner decision — never assume a gate is "
        "still actionable.",
        allow_task=True,
        payload=(
            ("workspace_id", "uuid"),
            ("task_id", "uuid"),
            ("owner_gate_id", "uuid"),
        ),
    ),
    _descriptor(
        "owner_gate_resolved",
        "Owner gate resolved",
        "An Owner gate resolution was recorded. Read get_task for the current Task state.",
        allow_task=True,
        payload=(
            ("workspace_id", "uuid"),
            ("task_id", "uuid"),
            ("owner_gate_id", "uuid"),
            ("outcome", "outcome"),
        ),
    ),
    _descriptor(
        "pr_merged",
        "Pull request merged",
        "The merge was recorded — not proof of Task quiescence or archival. "
        "Read get_task for the Task.",
        allow_task=True,
        payload=(
            ("workspace_id", "uuid"),
            ("task_id", "uuid"),
            ("task_pull_request_id", "uuid"),
        ),
    ),
    _descriptor(
        "task_completed",
        "Task completed",
        "Task completion was recorded. Read get_task for terminal and archival facts.",
        allow_task=True,
        payload=(("workspace_id", "uuid"), ("task_id", "uuid")),
    ),
    _descriptor(
        "task_cancelled",
        "Task cancelled",
        "Task cancellation was recorded. Read get_task for terminal and archival facts.",
        allow_task=True,
        payload=(("workspace_id", "uuid"), ("task_id", "uuid")),
    ),
)

assert len(EVENT_CATALOG) == APPROVED_EVENT_COUNT, "the approved catalog is exactly 11 events"
assert len({descriptor.name for descriptor in EVENT_CATALOG}) == APPROVED_EVENT_COUNT, (
    "the approved catalog names are unique"
)

_CATALOG_BY_NAME: Final[dict[str, EventDescriptor]] = {
    descriptor.name: descriptor for descriptor in EVENT_CATALOG
}

# The modeled typed subject pair each payload's subject field projects from.
_SUBJECT_TYPE_BY_FIELD: Final[dict[str, str]] = {
    "plan_revision_id": "plan_revision",
    "task_pull_request_id": "task_pull_request",
    "owner_gate_id": "owner_gate",
}

# The payload fields per approved event type, in pinned order.
_PAYLOAD_FIELDS: Final[dict[WorkflowEventType, tuple[tuple[str, str], ...]]] = {
    WorkflowEventType.WORKSPACE_CONFIGURATION_CHANGED: (("workspace_id", "uuid"),),
    WorkflowEventType.TASK_CREATED: (("workspace_id", "uuid"), ("task_id", "uuid")),
    WorkflowEventType.TASK_STARTED: (("workspace_id", "uuid"), ("task_id", "uuid")),
    WorkflowEventType.PLANNING_STARTED: (("workspace_id", "uuid"), ("task_id", "uuid")),
    WorkflowEventType.IMPLEMENTATION_AUTHORIZED: (
        ("workspace_id", "uuid"),
        ("task_id", "uuid"),
        ("plan_revision_id", "uuid"),
    ),
    WorkflowEventType.PR_CREATED: (
        ("workspace_id", "uuid"),
        ("task_id", "uuid"),
        ("task_pull_request_id", "uuid"),
    ),
    WorkflowEventType.OWNER_GATE_CREATED: (
        ("workspace_id", "uuid"),
        ("task_id", "uuid"),
        ("owner_gate_id", "uuid"),
    ),
    WorkflowEventType.OWNER_GATE_RESOLVED: (
        ("workspace_id", "uuid"),
        ("task_id", "uuid"),
        ("owner_gate_id", "uuid"),
        ("outcome", "outcome"),
    ),
    WorkflowEventType.PR_MERGED: (
        ("workspace_id", "uuid"),
        ("task_id", "uuid"),
        ("task_pull_request_id", "uuid"),
    ),
    WorkflowEventType.TASK_COMPLETED: (("workspace_id", "uuid"), ("task_id", "uuid")),
    WorkflowEventType.TASK_CANCELLED: (("workspace_id", "uuid"), ("task_id", "uuid")),
}

assert set(_PAYLOAD_FIELDS) == {
    WorkflowEventType(descriptor.name) for descriptor in EVENT_CATALOG
}, "the payload inventory covers exactly the approved catalog"


def event_descriptor(name: object) -> EventDescriptor | None:
    """Return the approved descriptor for one event name, or None.

    An unknown or non-string name has no descriptor: the caller rejects it
    with the pinned NotFound contract — never a fabricated type.
    """
    if not isinstance(name, str):
        return None
    return _CATALOG_BY_NAME.get(name)


def describe_catalog() -> list[dict[str, object]]:
    """Return the complete static catalog in one list, no pagination.

    The order is the approved catalog order and is stable across calls and
    restarts; there is no cursor and no dynamic event type.
    """
    return [descriptor.as_descriptor() for descriptor in EVENT_CATALOG]


def validate_and_canonicalize_arguments(
    descriptor: EventDescriptor, arguments: object
) -> dict[str, str]:
    """Validate subscription arguments against the closed input schema.

    The arguments must be a JSON object whose members exactly match the
    event's closed ``inputSchema`` — unknown members, explicit nulls, and
    non-UUID values are invalid before any external effect. Validated UUID
    values are canonicalized to their lowercase hyphenated rendering so the
    matching key and identity are stable across equivalent spellings.

    Raises :class:`ValueError` (safe static message, no argument values) for
    any malformed shape.
    """
    if not isinstance(arguments, dict):
        raise ValueError("the subscription arguments must be an object")
    errors = list(Draft202012Validator(descriptor.input_schema).iter_errors(arguments))
    if errors:
        raise ValueError(
            f"the subscription arguments for event '{descriptor.name}' do not "
            "conform to the event's advertised input schema"
        )
    canonical: dict[str, str] = {}
    for key, value in arguments.items():
        try:
            canonical[str(key)] = str(UUID(str(value)))
        except ValueError as error:
            raise ValueError(
                f"the subscription arguments for event '{descriptor.name}' do not "
                "conform to the event's advertised input schema"
            ) from error
    return canonical


def project_occurrence_data(event: ProjectableEvent) -> dict[str, object]:
    """Project one committed WorkflowEvent onto its allowlisted payload.

    The one projection boundary for the approved catalog, consuming exactly
    the authorized public event shape the focused Owner read returns: the
    workspace and Task scope come from the event's own durable scope, each
    subject field comes from the actual modeled typed subject pair, and the
    gate outcome comes from the safe committed context vocabulary. Anything
    the producer did not record — a missing Task scope, an absent or
    mistyped subject pair, an outcome outside the safe vocabulary, or a
    locked event type outside the approved catalog — fails closed through
    :class:`UnprojectableEventError`. No actor identity, plan text, gate
    notes, secrets, state tokens, costs, messages, telemetry, or action
    instructions are ever projected.
    """
    try:
        event_type = WorkflowEventType(event.event_type)
    except ValueError as error:
        raise UnprojectableEventError(
            "the event type is not in the approved events catalog"
        ) from error
    fields = _PAYLOAD_FIELDS.get(event_type)
    if fields is None:
        raise UnprojectableEventError("the event type is not in the approved events catalog")
    data: dict[str, object] = {"workspace_id": str(event.workspace_id)}
    for field, _kind in fields:
        if field == "workspace_id":
            continue
        if field == "task_id":
            if event.task_id is None:
                raise UnprojectableEventError("the committed event carries no Task scope")
            data[field] = str(event.task_id)
            continue
        if field == "outcome":
            outcome = event.context.get("outcome")
            if not isinstance(outcome, str) or outcome not in _GATE_OUTCOME_VALUES:
                raise UnprojectableEventError(
                    "the committed event carries no safe resolution outcome"
                )
            data[field] = outcome
            continue
        subject_type = _SUBJECT_TYPE_BY_FIELD.get(field)
        if subject_type is None or event.subject_type != subject_type or event.subject_id is None:
            raise UnprojectableEventError(
                "the committed event carries no modeled subject pair for its payload"
            )
        data[field] = str(event.subject_id)
    return data


def project_occurrence(event: ProjectableEvent) -> dict[str, object]:
    """Project one committed WorkflowEvent into the pinned occurrence shape.

    ``{eventId: <WorkflowEvent.id>, name: <event_type>, timestamp:
    <created_at UTC>, data: <allowlisted fields>, cursor: null}`` — the
    emit-only, live-from-now semantics of the approved event types: the
    cursor is always null and there is no replay watermark.
    """
    return {
        "eventId": str(event.id),
        "name": event.event_type,
        "timestamp": event.created_at.astimezone(UTC).isoformat(),
        "data": project_occurrence_data(event),
        "cursor": None,
    }
