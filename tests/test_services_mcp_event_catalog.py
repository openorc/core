"""Deterministic tests for the MCP Events catalog and projection seam (#544).

The seam is pure, so these tests prove the whole approved-catalog contract
without any database: the exact 11-event catalog with closed schemas and
webhook-only delivery, the subscription-argument validation and
canonicalization, and the fail-closed occurrence projection of committed
WorkflowEvents onto the allowlisted payload shapes.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any, cast
from uuid import UUID, uuid4

import pytest

from openorc.domain.events import WorkflowEventType
from openorc.services.event_reads import PublicWorkflowEvent
from openorc.services.mcp_event_catalog import (
    APPROVED_EVENT_COUNT,
    EventDescriptor,
    UnprojectableEventError,
    describe_catalog,
    event_descriptor,
    project_occurrence,
    project_occurrence_data,
    validate_and_canonicalize_arguments,
)

_WORKSPACE_ID = uuid4()
_TASK_ID = uuid4()
_SUBJECT_ID = uuid4()
_OBSERVED = datetime(2026, 12, 20, 12, 0, 0, tzinfo=UTC)


def _event(event_type: WorkflowEventType, **overrides: Any) -> PublicWorkflowEvent:
    """One authorized public event exactly as the focused Owner read returns it."""
    values: dict[str, Any] = {
        "id": uuid4(),
        "workspace_id": _WORKSPACE_ID,
        "task_id": _TASK_ID
        if event_type is not WorkflowEventType.WORKSPACE_CONFIGURATION_CHANGED
        else None,
        "event_type": event_type.value,
        "actor_type": "openorc",
        "actor_id": None,
        "subject_type": None,
        "subject_id": None,
        "context": {},
        "created_at": _OBSERVED,
    }
    values.update(overrides)
    return PublicWorkflowEvent(**values)


def _catalog() -> list[dict[str, Any]]:
    """The served catalog with JSON-accessible typing for assertions."""
    return [cast(dict[str, Any], entry) for entry in describe_catalog()]


def _descriptor_for(name: str) -> EventDescriptor:
    descriptor = event_descriptor(name)
    assert descriptor is not None
    return descriptor


class TestApprovedCatalog:
    def test_the_catalog_is_exactly_the_approved_11_events(self) -> None:
        assert len(EVENT_CATALOG := _catalog()) == APPROVED_EVENT_COUNT == 11
        names = [entry["name"] for entry in EVENT_CATALOG]
        assert len(names) == len(set(names))
        assert set(names) == {
            "workspace_configuration_changed",
            "task_created",
            "task_started",
            "planning_started",
            "implementation_authorized",
            "pr_created",
            "owner_gate_created",
            "owner_gate_resolved",
            "pr_merged",
            "task_completed",
            "task_cancelled",
        }

    def test_every_descriptor_is_webhook_only_with_closed_schemas(self) -> None:
        for entry in _catalog():
            assert entry["delivery"] == ["webhook"]
            assert isinstance(entry["title"], str) and entry["title"]
            assert isinstance(entry["description"], str) and entry["description"]
            input_schema = cast(dict[str, Any], entry["inputSchema"])
            payload_schema = cast(dict[str, Any], entry["payloadSchema"])
            assert input_schema["type"] == "object"
            assert input_schema["additionalProperties"] is False
            assert payload_schema["type"] == "object"
            assert payload_schema["additionalProperties"] is False
            assert set(input_schema["required"]) == {"workspace_id"}
            assert set(payload_schema["required"]) == set(payload_schema["properties"])

    def test_the_payload_fields_match_the_approved_data_contract(self) -> None:
        expected = {
            "workspace_configuration_changed": {"workspace_id"},
            "task_created": {"workspace_id", "task_id"},
            "task_started": {"workspace_id", "task_id"},
            "planning_started": {"workspace_id", "task_id"},
            "implementation_authorized": {"workspace_id", "task_id", "plan_revision_id"},
            "pr_created": {"workspace_id", "task_id", "task_pull_request_id"},
            "owner_gate_created": {"workspace_id", "task_id", "owner_gate_id"},
            "owner_gate_resolved": {
                "workspace_id",
                "task_id",
                "owner_gate_id",
                "outcome",
            },
            "pr_merged": {"workspace_id", "task_id", "task_pull_request_id"},
            "task_completed": {"workspace_id", "task_id"},
            "task_cancelled": {"workspace_id", "task_id"},
        }
        for entry in _catalog():
            assert (
                set(cast(dict[str, Any], entry["payloadSchema"])["properties"])
                == expected[entry["name"]]
            )

    def test_unknown_event_names_have_no_descriptor(self) -> None:
        assert event_descriptor("no_such_event") is None
        assert event_descriptor(None) is None
        assert event_descriptor(123) is None

    def test_only_the_workspace_event_forbids_the_task_filter(self) -> None:
        workspace_descriptor = _descriptor_for("workspace_configuration_changed")
        assert "task_id" not in cast(
            dict[str, Any], workspace_descriptor.input_schema["properties"]
        )
        for entry in _catalog():
            if entry["name"] != "workspace_configuration_changed":
                assert "task_id" in cast(dict[str, Any], entry["inputSchema"]["properties"])

    def test_the_gate_outcome_enum_is_the_safe_committed_vocabulary(self) -> None:
        entry = next(e for e in _catalog() if e["name"] == "owner_gate_resolved")
        assert cast(
            dict[str, Any], cast(dict[str, Any], entry["payloadSchema"]["properties"])["outcome"]
        )["enum"] == [
            "approved",
            "cancelled",
            "rejected",
            "settled",
        ]


class TestArgumentValidation:
    def test_a_workspace_only_filter_canonicalizes(self) -> None:
        descriptor = _descriptor_for("workspace_configuration_changed")
        canonical = validate_and_canonicalize_arguments(
            descriptor, {"workspace_id": str(_WORKSPACE_ID).upper()}
        )
        assert canonical == {"workspace_id": str(_WORKSPACE_ID)}

    def test_a_task_filter_accepts_both_shapes(self) -> None:
        descriptor = _descriptor_for("task_created")
        assert validate_and_canonicalize_arguments(
            descriptor, {"workspace_id": str(_WORKSPACE_ID)}
        ) == {"workspace_id": str(_WORKSPACE_ID)}
        assert validate_and_canonicalize_arguments(
            descriptor, {"workspace_id": str(_WORKSPACE_ID), "task_id": str(_TASK_ID)}
        ) == {"workspace_id": str(_WORKSPACE_ID), "task_id": str(_TASK_ID)}

    @pytest.mark.parametrize(
        ("event_name", "arguments"),
        [
            ("task_created", {"task_id": str(_TASK_ID)}),
            ("task_created", {"workspace_id": str(_WORKSPACE_ID), "extra": "x"}),
            ("task_created", {"workspace_id": None}),
            ("task_created", {"workspace_id": "not-a-uuid"}),
            ("task_created", {"workspace_id": str(_WORKSPACE_ID), "task_id": None}),
            (
                "workspace_configuration_changed",
                {"workspace_id": str(_WORKSPACE_ID), "task_id": str(_TASK_ID)},
            ),
        ],
    )
    def test_malformed_filters_are_rejected(self, event_name: str, arguments: object) -> None:
        descriptor = _descriptor_for(event_name)
        with pytest.raises(ValueError):
            validate_and_canonicalize_arguments(descriptor, arguments)


class TestOccurrenceProjection:
    def test_a_workspace_event_projects_the_exact_base_shape(self) -> None:
        event = _event(WorkflowEventType.WORKSPACE_CONFIGURATION_CHANGED)
        assert project_occurrence_data(event) == {"workspace_id": str(_WORKSPACE_ID)}

    def test_a_task_event_projects_scope_and_subject_pair(self) -> None:
        event = _event(
            WorkflowEventType.IMPLEMENTATION_AUTHORIZED,
            subject_type="plan_revision",
            subject_id=_SUBJECT_ID,
        )
        assert project_occurrence_data(event) == {
            "workspace_id": str(_WORKSPACE_ID),
            "task_id": str(_TASK_ID),
            "plan_revision_id": str(_SUBJECT_ID),
        }

    def test_the_gate_outcome_projects_from_the_safe_committed_context(self) -> None:
        event = _event(
            WorkflowEventType.OWNER_GATE_RESOLVED,
            subject_type="owner_gate",
            subject_id=_SUBJECT_ID,
            context={"outcome": "approved"},
        )
        assert project_occurrence_data(event) == {
            "workspace_id": str(_WORKSPACE_ID),
            "task_id": str(_TASK_ID),
            "owner_gate_id": str(_SUBJECT_ID),
            "outcome": "approved",
        }

    @pytest.mark.parametrize(
        "overrides",
        [
            {"task_id": None},
            {"subject_type": "review_iteration", "subject_id": _SUBJECT_ID},
            {"subject_type": None, "subject_id": None},
        ],
    )
    def test_unprojectable_facts_fail_closed(self, overrides: dict[str, Any]) -> None:
        event = _event(WorkflowEventType.PR_CREATED, **overrides)
        with pytest.raises(UnprojectableEventError):
            project_occurrence_data(event)

    def test_an_unsafe_outcome_fails_closed(self) -> None:
        event = _event(
            WorkflowEventType.OWNER_GATE_RESOLVED,
            subject_type="owner_gate",
            subject_id=_SUBJECT_ID,
            context={"outcome": "pending"},
        )
        with pytest.raises(UnprojectableEventError):
            project_occurrence_data(event)

    def test_an_event_type_outside_the_catalog_is_unprojectable(self) -> None:
        event = _event(WorkflowEventType.EXECUTION_STARTED)
        with pytest.raises(UnprojectableEventError):
            project_occurrence_data(event)

    def test_the_full_occurrence_shape_is_the_pinned_emit_only_form(self) -> None:
        event = _event(
            WorkflowEventType.PR_MERGED,
            subject_type="task_pull_request",
            subject_id=_SUBJECT_ID,
        )
        occurrence = project_occurrence(event)
        assert occurrence["eventId"] == str(event.id)
        assert occurrence["name"] == "pr_merged"
        assert occurrence["timestamp"] == _OBSERVED.isoformat()
        assert occurrence["data"] == {
            "workspace_id": str(_WORKSPACE_ID),
            "task_id": str(_TASK_ID),
            "task_pull_request_id": str(_SUBJECT_ID),
        }
        assert occurrence["cursor"] is None
        assert set(occurrence) == {"eventId", "name", "timestamp", "data", "cursor"}

    def test_the_workspace_event_scope_is_never_invented(self) -> None:
        workspace_id = uuid4()
        event = _event(WorkflowEventType.TASK_CANCELLED, workspace_id=workspace_id)
        assert project_occurrence_data(event)["workspace_id"] == str(workspace_id)
        assert isinstance(UUID(str(workspace_id)), UUID)
