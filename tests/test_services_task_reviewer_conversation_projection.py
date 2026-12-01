"""Focused composition regression: the Reviewer conversation read (issue #419).

The real Cline adapter and the real Reviewer conversation projection service
compose over the #71 fake SDK backend with faked authorization/persistence
seams — the adapter→service ``ConversationMessage`` capability being repaired
is exercised for real, and the suite asserts actual nonempty message kinds,
text, and order at the service output. It does not re-prove the #339
authorization, parser, workflow, or API matrices (their own suites keep
those) and requires no database, network, or live runtime.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any
from unittest.mock import patch as mock_patch

from openorc.domain.connections import WorkflowRole
from openorc.domain.sessions import TaskAgentSession, TaskSessionLifecycleStatus
from openorc.services import task_reviewer_conversation_projection as projection_service
from openorc.services.task_reviewer_conversation_projection import (
    ReviewerConversationMessage,
    project_task_reviewer_conversation,
)
from tests.test_adapters_cline_adapter import (
    _TASK_ID,
    _WORKSPACE_ID,
    _context,
    _identity,
    _ready_adapter,
)

_PROFILE_ID = uuid.uuid4()
# The persistence seams are faked, so the pool value is never used; typed as
# Any to satisfy the service signature without a real DatabasePool.
_FAKE_POOL: Any = object()
_OBSERVED = datetime(2026, 12, 1, 12, 0, 0, tzinfo=UTC)

# Representative verified native message shapes (the pinned 0.2.1
# ``{role, content, ...metadata}`` contract, issue #419): string content,
# a mixed content-block array, a tool-result-only array, and blank content.
_NATIVE_MESSAGES = [
    {"id": "m1", "role": "user", "content": "Owner question about the review.", "ts": 1},
    {
        "id": "m2",
        "role": "assistant",
        "content": [
            {"type": "text", "text": "The backoff is sufficient."},
            {
                "type": "tool_use",
                "id": "t1",
                "name": "read_file",
                "input": {"path": "/workspace/task"},
            },
            {"type": "text", "text": "Trailing commentary."},
        ],
        "ts": 2,
        "metadata": {"internal": {"detail": 1}},
    },
    {
        "id": "m3",
        "role": "assistant",
        "content": [
            {
                "type": "tool_result",
                "tool_use_id": "t1",
                "name": "read_file",
                "content": "tool result body",
            },
        ],
        "ts": 3,
    },
    {"id": "m4", "role": "assistant", "content": "   ", "ts": 4},
]


@contextmanager
def _composed_transaction_seam(pool: Any) -> Iterator[Any]:
    """The authorization transaction seam: the guarded reads are faked, so
    the composition opens no real database transaction."""
    yield pool


def _ready_reviewer_binding(external_session_id: str) -> TaskAgentSession:
    return TaskAgentSession(
        id=uuid.uuid4(),
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        role=WorkflowRole.REVIEWER,
        connection_id=uuid.uuid4(),
        external_session_id=external_session_id,
        lifecycle_status=TaskSessionLifecycleStatus.READY,
        effective_config_snapshot={
            "cline": {"provider": "configured-provider", "model": "configured-model"}
        },
        reported_provider=None,
        reported_model=None,
        reported_runtime_version=None,
        initialized_at=_OBSERVED,
        ended_at=None,
        created_at=_OBSERVED,
        updated_at=_OBSERVED,
    )


def test_real_adapter_and_service_project_the_reviewer_conversation() -> None:
    """The real Cline adapter's conversation-read capability composes with
    the real projection service: the runtime-neutral ``ConversationMessage``
    records are consumed directly and meaningful, ordered message kinds and
    text reach the service output."""
    adapter, backend, _resolver, session_id = _ready_adapter(
        context=_context(identity=_identity(role=WorkflowRole.REVIEWER))
    )
    binding = _ready_reviewer_binding(session_id)
    backend.queue_read_messages(session_id, list(_NATIVE_MESSAGES))

    @contextmanager
    def factory(session: TaskAgentSession) -> Iterator[Any]:
        # The exact resolved READY Reviewer binding is the only session the
        # projection ever reads.
        assert session.id == binding.id
        assert session.external_session_id == session_id
        yield adapter

    with (
        mock_patch.object(projection_service, "composed_transaction", _composed_transaction_seam),
        mock_patch.object(projection_service, "require_account_operational") as account_guard,
        mock_patch.object(projection_service, "require_workspace_task") as workspace_guard,
        mock_patch.object(
            projection_service, "get_task_agent_session", return_value=binding
        ) as session_lookup,
    ):
        projection = project_task_reviewer_conversation(
            _FAKE_POOL,
            profile_id=_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            reviewer_runtime_factory=factory,
        )

    account_guard.assert_called_once()
    workspace_guard.assert_called_once()
    session_lookup.assert_called_once_with(_FAKE_POOL, task_id=_TASK_ID, role=WorkflowRole.REVIEWER)

    assert projection.task_id == _TASK_ID
    assert projection.reviewer_session_id == binding.id
    assert projection.external_session_id == session_id
    # Actual nonempty message kinds/text and order at the service output —
    # not record counts or merely the absence of errors.
    assert projection.messages == (
        ReviewerConversationMessage(index=0, kind="user", text="Owner question about the review."),
        ReviewerConversationMessage(
            index=1,
            kind="assistant",
            text="The backoff is sufficient.\n\nTrailing commentary.",
        ),
        ReviewerConversationMessage(index=2, kind="assistant", text=None),
        ReviewerConversationMessage(index=3, kind="assistant", text=None),
    )
    # The composition is observational: no send beyond the construction-time
    # readiness handshake.
    assert [call.operation for call in backend.calls()].count("send") == 1
    # The read is a pure observational read-and-discard (issue #419, as
    # consolidated by issue #446): no live session subscription, no usage
    # read, and no durable cost-accounting side effect ever rides the
    # read-only lease.
    assert [call for call in backend.calls() if call.operation == "subscribe"] == []
    assert [call for call in backend.calls() if call.operation == "get_accumulated_usage"] == []
