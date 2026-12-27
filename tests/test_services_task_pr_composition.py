"""Deterministic tests for the E8 PR composition and publication seam (issue #83).

A scripted SQL-connection seam, a routing fake GitHub App client, the shared
deterministic fake Agent Runtime, and a recording publication fake prove the
E8 orchestration seams on their critical paths:

- durable approval admission: the persisted APPROVED historical gate plus its
  single OWNER-attributed ``owner_gate_resolved`` audit uniquely authorize the
  composition; pending/cancelled/rejected/foreign gates, a missing or
  ambiguous audit, a mismatched caller/approver, stale tokens, moved status,
  and an unoperational account refuse before any runtime interaction, any
  send, and any publication;
- the one PR_COMPOSE interaction: the exact pre-existing READY Producer
  binding and the canonical ``PrComposeInteraction`` are used once with the
  current optional Workspace guidance and a validated ``pr_result`` through
  the shared #67 -> #65 funnel; uncertain and known-failed runtime outcomes
  are distinct, never resent, and never published; no Reviewer interaction,
  no new session, and no hidden prompt exists;
- the deterministic closing reference: a missing effective exact-issue
  closing reference is appended once, an existing one is preserved, and
  wrong-issue, other-repository, fenced, inline-code, and keyword-less
  references never satisfy it;
- the B8 handoff: the fully grounded ``PublicationCommand`` is captured and
  the existing primitive is invoked exactly once with the exact approving
  Profile; ``PUBLISHED``, ``PREFLIGHT_STALE``, ``POST_CREATE_HEAD_MISMATCH``,
  and ``POST_CREATE_AUTHORITY_STALE`` classifications yield the correct
  orchestration consequences without an extra create;
- finalization and staleness: only the review-eligible canonical record
  commits ``waiting_for_owner -> reviewing`` plus exactly one ``pr_created``
  event; the narrow continuation of this module's own interrupted publication
  reconciles authoritatively and completes without repeating the composition
  or the create; closed-unmerged, merged, and retargeted records fail closed;
  a forced late event failure rolls back and the continuation completes;
  stale post-create authority blocks recoverably or mutates nothing;
- telemetry carries only the sanctioned safe identifier vocabulary.

No live GitHub, runtime, or Postgres access; the real race matrix of the
publication primitive is deliberately not duplicated here (issue #64's own
suite owns it) and the new SQL composition seams are proven by the
integration-marked suite against a real Postgres.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any, cast

import pytest

from openorc.adapters.agent_runtime.results import AgentSessionCreationRequest
from openorc.adapters.github import (
    GitHubPullRequestObservation,
    GitHubRepositoryObservation,
)
from openorc.domain.connections import WorkflowRole
from openorc.domain.send_claims import (
    TaskRuntimeSendClaim,
    TaskRuntimeSendClaimKind,
    TaskRuntimeSendClaimStatus,
)
from openorc.persistence.pool import DatabasePool
from openorc.protocol.models import PR_RESULT_FAMILY, PrResult
from openorc.protocol.parsing import parse_formal_response
from openorc.services import pull_request_publication, task_pr_composition
from openorc.services.errors import (
    ApplicationError,
    AuthorizationError,
    ConflictError,
    ExternalOperationFailedError,
    ExternalOperationUncertainError,
    StaleOperationError,
)
from openorc.services.pull_request_publication import (
    ExternalOperationReconciliationRequiredError,
    PublicationCommand,
    PublicationCreationOutcome,
    PublicationEffectEvidence,
    TaskPullRequestPublication,
    TaskPullRequestPublicationOutcome,
)
from openorc.services.task_pr_composition import (
    ProducerRuntimeAttachmentFactory,
    SettledTaskPrPublication,
    dispatch_pr_compose_detached,
    publish_settled_task_pr_composition,
    settle_observed_pr_compose_result,
)
from openorc.services.task_terminal_finalization import TerminalFinalizationSubmissionOutcome
from tests.fakes.agent_runtime import (
    FakeAgentRuntimeAdapter,
    pr_result_candidate,
    session_ready_candidate,
)
from tests.fakes.task_rows import task_row

_OBSERVED = datetime(2026, 10, 21, 12, 0, 0, tzinfo=UTC)
_ACCOUNT_OPERATIONAL_ROW: tuple[Any, ...] = (None, None, None)
_ACCOUNT_DELETION_ACTIVE_ROW: tuple[Any, ...] = ("active", uuid.uuid4(), _OBSERVED)
_WORKSPACE_ID = uuid.uuid4()
_OWNER_PROFILE_ID = uuid.uuid4()
_OTHER_PROFILE_ID = uuid.uuid4()
_REPOSITORY_ID = uuid.uuid4()
_TASK_ID = uuid.uuid4()
_PR_GATE_ID = uuid.uuid4()
_INSTALLATION_RECORD = uuid.uuid4()
_SESSION_ID = uuid.uuid4()
_GITHUB_REPOSITORY_ID = 987654321
_GITHUB_ISSUE_ID = 503
_ISSUE_NUMBER = 42
_STATE_TOKEN = uuid.uuid4()
_ROTATED_TOKEN = uuid.uuid4()
_HEAD_SHA = "0123456789abcdef0123456789abcdef01234567"
_OTHER_HEAD_SHA = "0123456789abcdef0123456789abcdef89abcdef"
_RACED_SHA = "fedcba9876543210fedcba9876543210fedcba98"
_BRANCH = "openorc/task-42-implementation"
_GITHUB_PR_ID = 900_719_925_474_099
_PR_NUMBER = 77
_TITLE = "feat: implement task 42"
_BODY = "Implemented the retry loop."
_EXTERNAL_SESSION_ID = "fake-session-1"

_SANCTIONED_ATTRIBUTE_NAMES = frozenset(
    {
        "openorc.request_id",
        "openorc.workspace_id",
        "openorc.task_id",
        "openorc.execution_id",
        "openorc.connection_id",
        "openorc.workflow_role",
        "openorc.operation",
        "openorc.github_installation_id",
        "openorc.github_repository",
        "openorc.github_issue_number",
        "openorc.github_pull_request_number",
        "openorc.github_head_sha",
        "openorc.rq_job_id",
    }
)


def _sql_has(*markers: str) -> Callable[[str, tuple[Any, ...] | None], bool]:
    def predicate(sql: str, _params: tuple[Any, ...] | None) -> bool:
        return all(marker in sql for marker in markers)

    return predicate


def _sql_lacks(
    base: Callable[[str, tuple[Any, ...] | None], bool], *markers: str
) -> Callable[[str, tuple[Any, ...] | None], bool]:
    def predicate(sql: str, params: tuple[Any, ...] | None) -> bool:
        return base(sql, params) and not any(marker in sql for marker in markers)

    return predicate


class FakeCursor:
    def __init__(self, row: tuple[Any, ...] | None, rows: list[tuple[Any, ...]] | None) -> None:
        self._row = row
        self._rows = rows if rows is not None else ([] if row is None else [row])

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._row

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)


_Predicate = Callable[[str, tuple[Any, ...] | None], bool]
_CannedResult = tuple[Any, ...] | list[tuple[Any, ...]] | Exception | None


class ScriptedConnection:
    """Routes each execute to the first matching scripted handler.

    Handlers are consumed in registration order unless registered as
    repeating, so same-shaped reads with different scripted outcomes script
    in call order.
    """

    def __init__(self) -> None:
        self.executed: list[tuple[str, tuple[Any, ...] | None]] = []
        self._handlers: list[tuple[_Predicate, _CannedResult, bool]] = []

    def on(self, predicate: _Predicate, result: _CannedResult) -> None:
        self._handlers.append((predicate, result, True))

    def on_repeat(self, predicate: _Predicate, result: _CannedResult) -> None:
        self._handlers.append((predicate, result, False))

    def execute(self, sql: str, params: tuple[Any, ...] | None = None) -> FakeCursor:
        self.executed.append((sql, params))
        lowered = " ".join(sql.split()).lower()
        for index, (predicate, result, once) in enumerate(self._handlers):
            if predicate(lowered, params):
                if once:
                    del self._handlers[index]
                if isinstance(result, Exception):
                    raise result
                if isinstance(result, list):
                    return FakeCursor(None, result)
                return FakeCursor(result, None)
        raise AssertionError(f"no scripted handler matched: {sql}")

    @contextmanager
    def transaction(self) -> Iterator[None]:
        # Nested psycopg transaction blocks (SAVEPOINTs under composition).
        yield


class FakePool:
    """Pool fake tracking checked-out connections for the transaction proof."""

    def __init__(self, conn: ScriptedConnection) -> None:
        self._conn = conn
        self.active_connections = 0

    def connection(self) -> Any:
        @contextmanager
        def managed() -> Iterator[ScriptedConnection]:
            self.active_connections += 1
            try:
                yield self._conn
            finally:
                self.active_connections -= 1

        return managed()

    def close(self) -> None:
        raise AssertionError("composition tests never close pools")


def _pool(conn: ScriptedConnection) -> DatabasePool:
    return cast(DatabasePool, FakePool(conn))


_ACCOUNT_BARRIER = _sql_has("from openorc.profiles", "for key share")
_WORKSPACE_READ = _sql_has("from openorc.workspaces")
_TASK_READ = _sql_lacks(_sql_has("from openorc.tasks where id"), "for update")
_TASK_READ_LOCKED = _sql_has("from openorc.tasks where id", "for update")
_PR_READ = _sql_has("from openorc.task_pull_requests")
_PR_UPDATE = _sql_has("update openorc.task_pull_requests")
_REPO_READ = _sql_lacks(_sql_has("from openorc.repositories"), "for update")
_REPO_READ_LOCKED = _sql_has("from openorc.repositories", "for update")
_INSTALLATION_READ = _sql_has("from openorc.github_installations")
_GATE_READ = _sql_has("from openorc.owner_gates where id")
_SESSION_READ = _sql_has("from openorc.task_agent_sessions")
_EVENTS_BY_SUBJECT = _sql_has("from openorc.workflow_events", "subject_id = %s")
_STATUS_UPDATE = _sql_has("update openorc.tasks set status", "queued_at = case")
_COMMIT_WRITE = _sql_has("update openorc.tasks", "terminalization_outcome = %s")
_LOOPS_READ = _sql_has("from openorc.review_loops", "status = %s")
_BLOCK_INSERT = _sql_has("insert into openorc.task_blocks")
_GATES_INSERT = _sql_has("insert into openorc.owner_gates")
_TASK_GATE_WRITE = _sql_has("update openorc.tasks set current_owner_gate_id")
_EVENT_INSERT = _sql_has("insert into openorc.workflow_events")


def _ws_row(*, guidance: str = "") -> tuple[Any, ...]:
    return (_WORKSPACE_ID, _OWNER_PROFILE_ID, "platform", _OBSERVED, _OBSERVED, 2, guidance, None)


def _task_row(
    *,
    status: str = "waiting_for_owner",
    state_token: Any = _STATE_TOKEN,
    canonical_branch: Any = _BRANCH,
    archived_at: Any = None,
    terminal_cause: Any = None,
    gate_id: Any = None,
    terminalization_outcome: Any = None,
    terminalization_origin: Any = None,
    terminalization_established_at: Any = None,
) -> tuple[Any, ...]:
    return task_row(
        id=_TASK_ID,
        workspace_id=_WORKSPACE_ID,
        repository_id=_REPOSITORY_ID,
        status=status,
        archived_at=archived_at,
        canonical_feature_branch=canonical_branch,
        state_token=state_token,
        current_owner_gate_id=gate_id,
        source_requirements_fingerprint="a" * 64,
        created_at=_OBSERVED,
        updated_at=_OBSERVED,
        terminal_cause=terminal_cause,
        terminalization_outcome=terminalization_outcome,
        terminalization_origin=terminalization_origin,
        terminalization_established_at=terminalization_established_at,
    )


def _gate_row(
    *,
    gate_id: Any = _PR_GATE_ID,
    gate_type: str = "pr_authorization",
    status: str = "approved",
    plan_revision_id: Any = None,
    subject_head_sha: Any = _HEAD_SHA,
) -> tuple[Any, ...]:
    return (
        gate_id,
        _WORKSPACE_ID,
        _TASK_ID,
        gate_type,
        status,
        plan_revision_id,
        subject_head_sha,
        None,
        None,
        _OBSERVED if status != "pending" else None,
        _OBSERVED,
    )


def _session_row() -> tuple[Any, ...]:
    return (
        _SESSION_ID,
        _WORKSPACE_ID,
        _TASK_ID,
        "producer",
        uuid.uuid4(),
        _EXTERNAL_SESSION_ID,
        "ready",
        {"repository_base": "/workspace/task-42"},
        None,
        None,
        None,
        _OBSERVED,
        None,
        _OBSERVED,
        _OBSERVED,
        None,
        None,
    )


def _repository_row() -> tuple[Any, ...]:
    return (
        _REPOSITORY_ID,
        uuid.uuid4(),
        _WORKSPACE_ID,
        _GITHUB_REPOSITORY_ID,
        "octocat",
        "hello-world",
        "https://github.com/octocat/hello-world",
        False,
        "main",
        _OBSERVED,
        _OBSERVED,
        _INSTALLATION_RECORD,
    )


def _installation_row() -> tuple[Any, ...]:
    return (
        _INSTALLATION_RECORD,
        _WORKSPACE_ID,
        12345678,
        501,
        "octocat",
        "Organization",
        None,
        _OBSERVED,
        _OBSERVED,
    )


def _pr_row(
    *,
    head_ref: str = _BRANCH,
    base_ref: str = "main",
    head_sha: str = _HEAD_SHA,
    state: str = "open",
    merged_at: Any = None,
) -> tuple[Any, ...]:
    return (
        uuid.uuid4(),
        _WORKSPACE_ID,
        _TASK_ID,
        _REPOSITORY_ID,
        _GITHUB_PR_ID,
        _PR_NUMBER,
        head_ref,
        base_ref,
        head_sha,
        state,
        merged_at,
        _OBSERVED,
        _OBSERVED,
        # The #376-extended row shape: honest legacy-NULL presentation and
        # mergeability columns (the row shape the #376 migration carries).
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
    )


def _approved_audit_row(
    *, actor_id: Any = str(_OWNER_PROFILE_ID), outcome: str = "approved"
) -> tuple[Any, ...]:
    return (
        uuid.uuid4(),
        _WORKSPACE_ID,
        _TASK_ID,
        "owner_gate_resolved",
        "owner",
        actor_id,
        "owner_gate",
        _PR_GATE_ID,
        {"outcome": outcome},
        _OBSERVED,
    )


def _block_row(*, reason: str = "stale_operation") -> tuple[Any, ...]:
    return (
        uuid.uuid4(),
        _WORKSPACE_ID,
        _TASK_ID,
        reason,
        {"authorized_head_sha": _HEAD_SHA},
        None,
        _OBSERVED,
    )


_STALE_GATE_ID = uuid.uuid4()


def _stale_publication_gate_row() -> tuple[Any, ...]:
    """The pending Type B ``BLOCK_RESOLUTION`` gate a stale publication installs."""
    row = list(
        _gate_row(
            gate_id=_STALE_GATE_ID,
            gate_type="block_resolution",
            status="pending",
            plan_revision_id=None,
            subject_head_sha=None,
        )
    )
    row[8] = uuid.uuid4()  # the gate's fresh TaskBlock subject binding
    return tuple(row)


def _event_row() -> tuple[Any, ...]:
    return (
        uuid.uuid4(),
        _WORKSPACE_ID,
        _TASK_ID,
        "pr_created",
        "openorc",
        None,
        "task_pull_request",
        uuid.uuid4(),
        {},
        _OBSERVED,
    )


def _count(conn: ScriptedConnection, predicate: _Predicate) -> int:
    return sum(1 for sql, _params in conn.executed if predicate(sql, None))


def _event_inserts(conn: ScriptedConnection) -> list[tuple[Any, ...]]:
    return [params for sql, params in conn.executed if _EVENT_INSERT(sql, None) and params]


def _event_types(conn: ScriptedConnection) -> list[str]:
    return [str(params[2]) for params in _event_inserts(conn)]


def _event_params_of_type(conn: ScriptedConnection, event_type: str) -> list[tuple[Any, ...]]:
    return [params for params in _event_inserts(conn) if params[2] == event_type]


class _FakeGitHub:
    def list_repository_open_issues(
        self,
        *,
        github_installation_id: int,
        owner_login: str,
        repository_name: str,
    ) -> Any:
        raise AssertionError("this fake must not observe the open-issue listing")

    """A routing fake GitHub App client asserting the no-transaction rule.

    Every method the E8 seams must never call raises ``AssertionError``; the
    reconciliation path's reads are scripted observations.
    """

    def __init__(
        self,
        *,
        pool: FakePool,
        repository_observation: GitHubRepositoryObservation | None = None,
        pull_request_observation: GitHubPullRequestObservation | None = None,
        pull_request_error: Exception | None = None,
    ) -> None:
        self._pool = pool
        self._repository_observation = repository_observation
        self._pull_request_observation = pull_request_observation
        self._pull_request_error = pull_request_error
        self.repository_calls: list[dict[str, int]] = []
        self.pull_request_calls: list[dict[str, Any]] = []

    def get_installation_repository(
        self, *, github_installation_id: int, github_repository_id: int
    ) -> GitHubRepositoryObservation:
        assert self._pool.active_connections == 0, (
            "the service must never hold a database transaction open across "
            "the external GitHub call"
        )
        self.repository_calls.append(
            {
                "github_installation_id": github_installation_id,
                "github_repository_id": github_repository_id,
            }
        )
        assert self._repository_observation is not None
        return self._repository_observation

    def get_repository_pull_request(
        self,
        *,
        github_installation_id: int,
        owner_login: str,
        repository_name: str,
        pull_number: int,
    ) -> GitHubPullRequestObservation:
        assert self._pool.active_connections == 0, (
            "the service must never hold a database transaction open across "
            "the external GitHub call"
        )
        self.pull_request_calls.append(
            {
                "github_installation_id": github_installation_id,
                "owner_login": owner_login,
                "repository_name": repository_name,
                "pull_number": pull_number,
            }
        )
        if self._pull_request_error is not None:
            raise self._pull_request_error
        assert self._pull_request_observation is not None
        return self._pull_request_observation

    def create_pull_request(self, **_kwargs: Any) -> Any:
        raise AssertionError("the E8 seam must not create pull requests directly")

    def get_repository_issue(self, **_kwargs: Any) -> Any:
        raise AssertionError("the E8 seam must not read issues")

    def get_repository_branch(self, **_kwargs: Any) -> Any:
        raise AssertionError("the E8 seam must not observe branches directly")

    def merge_pull_request(self, **_kwargs: Any) -> Any:
        raise AssertionError("the E8 seam must not request merges")

    def close_pull_request(self, **_kwargs: Any) -> Any:
        raise AssertionError("this fake must not close pull requests")

    def validate_user_installation_repository_access(self, **_kwargs: Any) -> Any:
        raise AssertionError("publication credential validation belongs to B8")

    def validate_installation_repository_access(self, **_kwargs: Any) -> Any:
        raise AssertionError("the E8 seam must not compose raw validation operations")

    def get_commit_check_runs(self, **_kwargs: Any) -> Any:
        raise AssertionError("the E8 seam must not project check runs")

    def get_commit_combined_status(self, **_kwargs: Any) -> Any:
        raise AssertionError("the E8 seam must not project combined status")

    def get_installation_capabilities(self, github_installation_id: int) -> Any:
        raise AssertionError("the E8 seam must not compose raw adapter operations")

    def get_issue_blocked_by(self, **_kwargs: Any) -> Any:
        raise AssertionError("the E8 seam must not observe relationships")

    def get_issue_sub_issues(self, **_kwargs: Any) -> Any:
        raise AssertionError("the E8 seam must not observe relationships")

    def get_issue_parent(self, **_kwargs: Any) -> Any:
        raise AssertionError("the E8 seam must not observe relationships")

    def resolve_related_issue_endpoints(self, **_kwargs: Any) -> Any:
        raise AssertionError("the E8 seam must not resolve endpoints")


class _FakeResolver:
    """A scripted #142 resolver recording the exact Profile it resolves for."""

    def __init__(self) -> None:
        self.resolve_calls: list[uuid.UUID] = []

    def resolve(self, pool: DatabasePool, *, profile_id: uuid.UUID) -> Any:
        self.resolve_calls.append(profile_id)
        from openorc.adapters.github import GitHubUserAccessToken

        return GitHubUserAccessToken(value="ghu_owner_user_token", expires_at=_OBSERVED)

    def evict_cached_access_token(self, profile_id: uuid.UUID) -> None:
        raise AssertionError("the E8 seam never evicts credentials")


class _RecordingPublication:
    """A recording fake for the existing publication primitive (issue #64)."""

    def __init__(
        self,
        *,
        result: TaskPullRequestPublication | None = None,
        error: Exception | None = None,
    ) -> None:
        self.commands: list[PublicationCommand] = []
        self._result = result
        self._error = error

    def __call__(
        self,
        pool: DatabasePool,
        github: Any,
        user_token_resolver: Any,
        command: PublicationCommand,
    ) -> TaskPullRequestPublication:
        assert cast(FakePool, pool).active_connections == 0, (
            "the service must never hold a database transaction open across "
            "the publication primitive"
        )
        self.commands.append(command)
        if self._error is not None:
            raise self._error
        assert self._result is not None
        return self._result


def _publication_fake(
    monkeypatch: pytest.MonkeyPatch,
    *,
    result: TaskPullRequestPublication | None = None,
    error: Exception | None = None,
) -> _RecordingPublication:
    fake = _RecordingPublication(result=result, error=error)
    monkeypatch.setattr(pull_request_publication, "publish_task_pull_request", fake)
    return fake


def _prepared_adapter(*, send_outcomes: tuple[Any, ...] = ()) -> FakeAgentRuntimeAdapter:
    """One fake runtime holding the live Producer session on the exact id."""
    adapter = FakeAgentRuntimeAdapter()
    adapter.queue_creation(session_ready_candidate())
    created = adapter.create_session(
        AgentSessionCreationRequest(
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            role=WorkflowRole.PRODUCER,
            initialization="prepared",
        )
    )
    assert created.external_session_id == _EXTERNAL_SESSION_ID
    for outcome in send_outcomes:
        adapter.queue_send(_EXTERNAL_SESSION_ID, outcome)
    return adapter


def _runtime_factory(
    adapter: FakeAgentRuntimeAdapter, invocations: list[int] | None = None
) -> ProducerRuntimeAttachmentFactory:
    @contextmanager
    def factory() -> Iterator[FakeAgentRuntimeAdapter]:
        if invocations is not None:
            invocations.append(1)
        yield adapter

    return factory


# --- scripted sequences (in service call order) --------------------------------------


_CLAIM_ID = uuid.uuid4()
_CLAIM_AT = datetime(2026, 10, 26, 9, 30, 0, tzinfo=UTC)

_CLAIM_PRECHECK = _sql_has("from openorc.task_runtime_send_claims", "task_id = %s and kind = %s")
_CLAIM_INSERT = _sql_has("insert into openorc.task_runtime_send_claims")
_CLAIM_SETTLE = _sql_has("update openorc.task_runtime_send_claims", "settled_at = now()")


def _claim_row(
    *,
    kind: str = "pr_compose_dispatch",
    status: str = "claimed",
    outcome: Any = None,
    settled: bool = False,
    claim_id: Any = _CLAIM_ID,
) -> tuple[Any, ...]:
    settled_at = _CLAIM_AT if settled or status != "claimed" else None
    return (
        claim_id,
        _WORKSPACE_ID,
        _TASK_ID,
        kind,
        _SESSION_ID,
        None,
        _PR_GATE_ID,
        _HEAD_SHA,
        None,
        status,
        {} if outcome is None else outcome,
        _CLAIM_AT,
        settled_at,
        _CLAIM_AT,
    )


def _script_pr_compose_claim(
    conn: ScriptedConnection,
    *,
    task_row: tuple[Any, ...] | None = None,
    pr_read: Any = None,
    existing_claim: tuple[Any, ...] | None = None,
) -> None:
    """The PR_COMPOSE claim transaction's canned sequence, in call order.

    The locked Task re-read, the canonical-PR reproof read (still absent on
    the fresh path), the gate/Producer-binding reproofs (the gate and
    session reads ride the repeating reads), the exact-subject pre-check
    (``None`` means unclaimed), and the committed claim row (issue #87)."""
    conn.on(_TASK_READ_LOCKED, task_row if task_row is not None else _task_row())
    conn.on(_PR_READ, pr_read)
    conn.on(_CLAIM_PRECHECK, existing_claim)
    conn.on(_CLAIM_INSERT, _claim_row())


def _script_repeating_reads(
    conn: ScriptedConnection,
    *,
    barrier: tuple[Any, ...] = _ACCOUNT_OPERATIONAL_ROW,
    guidance: str = "",
    gate_row: tuple[Any, ...] | None = None,
    audit_rows: list[tuple[Any, ...]] | None = None,
) -> None:
    """Same-shaped reads whose result never changes across the whole flow."""
    conn.on_repeat(_ACCOUNT_BARRIER, barrier)
    conn.on_repeat(_WORKSPACE_READ, _ws_row(guidance=guidance))
    conn.on_repeat(_GATE_READ, gate_row if gate_row is not None else _gate_row())
    conn.on_repeat(
        _EVENTS_BY_SUBJECT, audit_rows if audit_rows is not None else [_approved_audit_row()]
    )
    conn.on_repeat(_REPO_READ, _repository_row())
    conn.on_repeat(_INSTALLATION_READ, _installation_row())
    conn.on_repeat(_SESSION_READ, _session_row())


def _script_admission_pass(
    conn: ScriptedConnection, *, task_row: tuple[Any, ...], pr_read: Any
) -> None:
    """One admission pass: Workspace/Task guard, lock, currentness, PR, the
    gate/audit reads (repeats), then the approving-Profile re-prove guard —
    the route/session/guidance reads all repeat."""
    conn.on(_TASK_READ, task_row)
    conn.on(_TASK_READ_LOCKED, task_row)
    conn.on(_TASK_READ, task_row)
    conn.on(_PR_READ, pr_read)
    conn.on(_TASK_READ, task_row)


def _script_fresh_publication(
    conn: ScriptedConnection,
    *,
    passes: int = 3,
    task_rows: list[tuple[Any, ...]] | None = None,
    pr_reads: list[Any] | None = None,
    guidance: str = "",
    final_task_row: tuple[Any, ...] | None = None,
    fail_final_event: bool = False,
) -> None:
    """The fresh-path composition: `passes` admission passes, then the
    finalization pass (guarded transition + pr_created audit)."""
    _script_repeating_reads(conn, guidance=guidance)
    rows = task_rows if task_rows is not None else [_task_row() for _ in range(passes)]
    prs = pr_reads if pr_reads is not None else [None for _ in range(passes)]
    for index in range(passes):
        _script_admission_pass(conn, task_row=rows[index], pr_read=prs[index])
        if index == 0:
            # The F2 pre-send dispatch claim commits after the first
            # admission pass and strictly before the PR_COMPOSE send
            # (issue #87).
            _script_pr_compose_claim(conn)
    final = final_task_row if final_task_row is not None else _task_row()
    conn.on(_TASK_READ, final)
    conn.on(_TASK_READ_LOCKED, final)
    conn.on(_TASK_READ, final)
    conn.on(_PR_READ, _pr_row())
    if fail_final_event:
        conn.on(_EVENT_INSERT, RuntimeError("forced late event failure"))
    conn.on(_STATUS_UPDATE, _task_row(status="reviewing", state_token=_ROTATED_TOKEN))
    conn.on_repeat(_EVENT_INSERT, _event_row())
    # The validated pr_result settles the send claim exactly once inside the
    # post-interaction revalidation transaction — before publication, and
    # without pretending GitHub publication has completed (issue #87).
    conn.on(_CLAIM_SETTLE, _claim_row(status="settled"))


def _script_continuation(
    conn: ScriptedConnection,
    *,
    observed_pr_row: tuple[Any, ...],
    finalize: str = "reviewing",
) -> None:
    """The continuation path: one admission pass over the persisted record,
    the authoritative reconciliation, then the finalization (or the recover
    block, or the merged refusal)."""
    _script_repeating_reads(conn)
    # --- admission over the persisted record (with the re-prove guard) ---
    conn.on(_TASK_READ, _task_row())
    conn.on(_TASK_READ_LOCKED, _task_row())
    conn.on(_TASK_READ, _task_row())
    conn.on(_PR_READ, _pr_row())
    conn.on(_TASK_READ, _task_row())
    # --- reconciliation phase 1: task, canonical PR, route reads ---
    conn.on(_TASK_READ, _task_row())
    conn.on(_PR_READ, _pr_row())
    # --- reconciliation write phase: barrier/repo-lock/observed update ---
    conn.on(_REPO_READ_LOCKED, _repository_row())
    conn.on(_PR_READ, _pr_row())  # the locked pre-image read
    conn.on(_PR_UPDATE, observed_pr_row)
    # --- finalization pass ---
    conn.on(_TASK_READ, _task_row())
    conn.on(_TASK_READ_LOCKED, _task_row())
    conn.on(_TASK_READ, _task_row())
    conn.on(_PR_READ, observed_pr_row)
    if finalize == "reviewing":
        conn.on(_STATUS_UPDATE, _task_row(status="reviewing", state_token=_ROTATED_TOKEN))
    elif finalize == "block":
        conn.on(_TASK_READ_LOCKED, _task_row())
        conn.on(_TASK_READ, _task_row())
        conn.on(_TASK_READ_LOCKED, _task_row())  # the installer's locked re-read
        conn.on(_TASK_READ, _task_row())  # the installer's currentness re-proof
        conn.on(_BLOCK_INSERT, _block_row())
        conn.on(_GATES_INSERT, _stale_publication_gate_row())
        conn.on(
            _TASK_GATE_WRITE,
            _task_row(status="blocked", state_token=_ROTATED_TOKEN, gate_id=_STALE_GATE_ID),
        )
    elif finalize == "cancel":
        # The trusted E10c cancellation composition (issue #229) replaces
        # the recoverable block: the workspace-derived account barrier and
        # the barrier reads come from the repeating reads, then the locked
        # Task, the locked canonical PR evidence, the loop reads, the
        # guarded archival with its terminal cause, and the terminal event.
        conn.on(_TASK_READ_LOCKED, _task_row())
        conn.on(_PR_READ, observed_pr_row)
        conn.on(_LOOPS_READ, [])
        conn.on(
            _COMMIT_WRITE,
            _task_row(
                status="cancelled",
                state_token=_ROTATED_TOKEN,
                archived_at=_OBSERVED,
                terminal_cause="pr_closed_unmerged",
            ),
        )
    conn.on_repeat(_EVENT_INSERT, _event_row())


class _AcceptedFinalization:
    """The wired finalization seam: accepted delivery, no in-process fallback."""

    def submit(self, *, workspace_id: Any, task_id: Any) -> Any:
        return TerminalFinalizationSubmissionOutcome.ACCEPTED_FOR_DELIVERY


def _publication_result(
    outcome: TaskPullRequestPublicationOutcome,
    *,
    pull_request: Any = None,
) -> TaskPullRequestPublication:
    """The primitive's typed result carrying the mapped canonical record."""
    from openorc.domain.pull_requests import TaskPullRequest, TaskPullRequestState

    if pull_request is None:
        return TaskPullRequestPublication(outcome=outcome, pull_request=None)
    domain_pr = TaskPullRequest(
        id=pull_request[0],
        workspace_id=pull_request[1],
        task_id=pull_request[2],
        repository_id=pull_request[3],
        github_pr_id=pull_request[4],
        github_pr_number=pull_request[5],
        head_ref=pull_request[6],
        base_ref=pull_request[7],
        head_sha=pull_request[8],
        state=TaskPullRequestState(pull_request[9]),
        merged_at=pull_request[10],
        created_at=pull_request[11],
        updated_at=pull_request[12],
    )
    return TaskPullRequestPublication(outcome=outcome, pull_request=domain_pr)


# --- command classification -----------------------------------------------------------


# --- durable approval admission and attribution ----------------------------------------


# --- the deterministic closing reference -----------------------------------------------


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        ("Implemented.", f"Implemented.\n\nCloses #{_ISSUE_NUMBER}"),
        (f"Implemented.\n\nCloses #{_ISSUE_NUMBER}", f"Implemented.\n\nCloses #{_ISSUE_NUMBER}"),
        (
            f"Fixes octocat/hello-world#{_ISSUE_NUMBER} and more.",
            f"Fixes octocat/hello-world#{_ISSUE_NUMBER} and more.",
        ),
        ("Resolves #99 and #7.", f"Resolves #99 and #7.\n\nCloses #{_ISSUE_NUMBER}"),
        ("See other/repo#42.", f"See other/repo#42.\n\nCloses #{_ISSUE_NUMBER}"),
        (
            "A bare #42 without a keyword.",
            f"A bare #42 without a keyword.\n\nCloses #{_ISSUE_NUMBER}",
        ),
        (
            "```\nCloses #42\n```",
            "```\nCloses #42\n```" + f"\n\nCloses #{_ISSUE_NUMBER}",
        ),
        (
            "Use `Closes #42` in the description.",
            "Use `Closes #42` in the description." + f"\n\nCloses #{_ISSUE_NUMBER}",
        ),
    ],
)
def test_the_closing_reference_is_normalized_deterministically(body: str, expected: str) -> None:
    from openorc.services.task_pr_composition import _normalized_pr_body

    result = PrResult(title=_TITLE, body=body)
    assert (
        _normalized_pr_body(
            result, repository_full_name="octocat/hello-world", issue_number=_ISSUE_NUMBER
        )
        == expected
    )


# --- admission refusals before any external call ----------------------------------------


# --- the narrow continuation of an interrupted publication ------------------------------


def _reconciliation_observation(
    *,
    head_sha: str = _HEAD_SHA,
    state: str = "open",
) -> GitHubPullRequestObservation:
    return GitHubPullRequestObservation(
        github_pr_id=_GITHUB_PR_ID,
        pull_number=_PR_NUMBER,
        head_ref=_BRANCH,
        head_sha=head_sha,
        base_ref="main",
        state=state,
        merged=False,
        merged_at=None,
    )


# --- publication outcomes, runtime failures, and atomicity ------------------------------


# --- reconciled head-SHA drift (review remediation) -------------------------------------


# --- the detached PR_COMPOSE dispatch, settlement, and continuation (#337) -------------

_RECEIPT_INSERT = _sql_has("insert into openorc.task_hub_run_receipts")
_RECEIPT_FOR_UPDATE = _sql_has("from openorc.task_hub_run_receipts", "where id = %s for update")
_RECEIPT_ATTACH = _sql_has("update openorc.task_hub_run_receipts", "set status = 'admitted'")
_RECEIPT_SETTLE = _sql_has("update openorc.task_hub_run_receipts", "set status = 'settled'")
_RECEIPT_REFUSE = _sql_has("update openorc.task_hub_run_receipts", "set status = 'refused'")
_EARLY_COMPLETION_READ = _sql_has("from openorc.task_hub_run_early_completions", "for update")
_EARLY_COMPLETION_CONSUME = _sql_has("delete from openorc.task_hub_run_early_completions")
_CLAIM_READ = _sql_has("from openorc.task_runtime_send_claims where id = %s")


def _claim_write(status: str) -> Callable[[str, tuple[Any, ...] | None], bool]:
    """One claim terminal write with its target status as the first param."""

    def predicate(sql: str, params: tuple[Any, ...] | None) -> bool:
        return (
            "update openorc.task_runtime_send_claims" in sql
            and params is not None
            and params[0] == status
        )

    return predicate


_CLAIM_SETTLE_WRITE = _claim_write("settled")
_CLAIM_NON_DELIVERY = _claim_write("known_nondelivery")
_RECEIPT_ID = uuid.uuid4()
_TURN_REFERENCE = "fake-run-1"
_RECEIPT_CLAIMED_AT = datetime(2026, 10, 26, 9, 30, 5, tzinfo=UTC)


def _detached_pr_receipt_row(
    *,
    status: str = "claimed",
    admitted_turn_reference: str | None = None,
) -> tuple[Any, ...]:
    """The 19-column detached-turn receipt row for the PR_COMPOSE family."""
    admitted_at = _OBSERVED if status in ("admitted", "settled") else None
    settled_at = _OBSERVED if status in ("settled", "refused") else None
    if status == "settled":
        outcome: dict[str, Any] = {"settlement": "validated_result"}
    elif status == "refused":
        outcome = {"refusal_kind": "admission_refused"}
    else:
        outcome = {}
    return (
        _RECEIPT_ID,
        _WORKSPACE_ID,
        _TASK_ID,
        _SESSION_ID,
        "pr_compose_dispatch",
        "runtime_send_claim",
        _CLAIM_ID,
        "pr_result",
        admitted_turn_reference,
        status,
        outcome,
        None,
        _RECEIPT_CLAIMED_AT,
        admitted_at,
        settled_at,
        _OBSERVED,
        None,
        None,
        None,
        None,
        None,
    )


def _staged_pr_completion_row(*, kind: str = "run.completed") -> tuple[Any, ...]:
    """One staged early completion carrying the validated pr_result candidate."""
    return (
        uuid.uuid4(),
        _WORKSPACE_ID,
        _TASK_ID,
        _RECEIPT_ID,
        kind,
        7,
        json.dumps(pr_result_candidate(title=_TITLE, body=_BODY)),
        False,
        _OBSERVED,
    )


class _RecordingRegistrar:
    """Records the pre-admission observation registrations (issue #323 seam)."""

    def __init__(self, error: Exception | None = None) -> None:
        self._error = error
        self.registrations: list[dict[str, Any]] = []

    def register_session(
        self,
        *,
        workspace_id: Any,
        task_id: Any,
        task_agent_session_id: Any,
        connection_id: Any,
        external_session_id: Any,
    ) -> None:
        self.registrations.append(
            {
                "workspace_id": workspace_id,
                "task_id": task_id,
                "task_agent_session_id": task_agent_session_id,
                "connection_id": connection_id,
                "external_session_id": external_session_id,
            }
        )
        if self._error is not None:
            raise self._error


class _RecordingHandoff:
    """Records the ONE post-commit completion handoff invocations (issue #337)."""

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []
        self.interrupt_calls: list[dict[str, Any]] = []

    def handoff_settled_completion(
        self,
        *,
        workspace_id: Any,
        task_id: Any,
        operation: Any,
        validated_result: Any = None,
    ) -> None:
        self.calls.append(
            {
                "workspace_id": workspace_id,
                "task_id": task_id,
                "operation": operation,
                "validated_result": validated_result,
            }
        )

    def handoff_settled_interrupt(
        self,
        *,
        workspace_id: Any,
        task_id: Any,
        task_agent_session_id: Any,
        external_session_id: str,
    ) -> None:
        self.interrupt_calls.append(
            {
                "workspace_id": workspace_id,
                "task_id": task_id,
                "task_agent_session_id": task_agent_session_id,
                "external_session_id": external_session_id,
            }
        )


def _validated_pr_result() -> Any:
    return parse_formal_response(
        pr_result_candidate(title=_TITLE, body=_BODY), expected_family=PR_RESULT_FAMILY
    )


def _settlement_claim() -> TaskRuntimeSendClaim:
    return TaskRuntimeSendClaim(
        id=_CLAIM_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        kind=TaskRuntimeSendClaimKind.PR_COMPOSE_DISPATCH,
        task_agent_session_id=_SESSION_ID,
        review_iteration_id=None,
        owner_gate_id=_PR_GATE_ID,
        subject_head_sha=_HEAD_SHA,
        dispatch_repository_base_sha=None,
        status=TaskRuntimeSendClaimStatus.CLAIMED,
        outcome={},
        claimed_at=_CLAIM_AT,
        settled_at=None,
        updated_at=_CLAIM_AT,
    )


def _dispatch_claim_evidence() -> Any:
    class _Evidence:
        def __init__(self) -> None:
            self.attempts: list[dict[str, Any]] = []

        def record_attempt(self, **kwargs: Any) -> None:
            self.attempts.append(kwargs)

    return _Evidence()


def _script_detached_fresh_dispatch(conn: ScriptedConnection) -> None:
    """The detached fresh-path SQL: one admission pass, the claim+receipt
    dispatch transaction, the plain attach, and the post-dispatch reload."""
    _script_repeating_reads(conn)
    _script_admission_pass(conn, task_row=_task_row(), pr_read=None)
    _script_pr_compose_claim(conn)
    conn.on(_RECEIPT_INSERT, _detached_pr_receipt_row())
    conn.on(_RECEIPT_FOR_UPDATE, _detached_pr_receipt_row())
    conn.on(
        _RECEIPT_ATTACH,
        _detached_pr_receipt_row(status="admitted", admitted_turn_reference=_TURN_REFERENCE),
    )
    conn.on(_EARLY_COMPLETION_READ, None)
    conn.on(_TASK_READ, _task_row())


def _script_pr_settlement(conn: ScriptedConnection, *, task_row: tuple[Any, ...]) -> None:
    """The settlement transaction's reads: the Task read under the exclusive
    Task row lock (the settlement's currentness serialization, issue #337),
    the canonical record read (absent on the applicable subject), the
    Workspace-scope task read under the route-subject resolution, and the
    repeating gate/audit/session/route reads — then the claim's one-shot
    settlement."""
    _script_repeating_reads(conn)
    conn.on(_TASK_READ_LOCKED, task_row)
    conn.on(_PR_READ, None)
    conn.on(_TASK_READ, task_row)
    conn.on(_CLAIM_SETTLE_WRITE, _claim_row(status="settled"))


def test_the_observed_pr_result_settles_the_claim_with_only_the_head_identity() -> None:
    conn = ScriptedConnection()
    _script_pr_settlement(conn, task_row=_task_row())
    pool = _pool(conn)

    subjects = settle_observed_pr_compose_result(
        pool,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        send_claim=_settlement_claim(),
        result=_validated_pr_result(),
    )

    assert subjects is not None
    assert subjects.approving_profile_id == _OWNER_PROFILE_ID
    assert subjects.gate.subject_head_sha == _HEAD_SHA
    (settle_params,) = [params for sql, params in conn.executed if _CLAIM_SETTLE_WRITE(sql, params)]
    assert settle_params is not None
    # The claim settles truthfully with only the safe approved head identity
    # — without pretending GitHub publication has completed.
    outcome = getattr(settle_params[1], "obj", settle_params[1])
    assert outcome == {"subject_head_sha": _HEAD_SHA}
    assert not any(_RECEIPT_INSERT(sql, None) for sql, _ in conn.executed)
    # The settlement's currentness observation is serialized on the Task row
    # lock: a concurrent Owner Abort/blocking/cancellation either won the
    # lock before the settlement (observed here) or serializes behind it.
    assert any(_TASK_READ_LOCKED(sql, None) for sql, _ in conn.executed)


def test_a_concurrent_task_transition_before_the_settlement_settles_result_not_applied() -> None:
    """The settlement-currentness race regression (issue #337 review): the
    settlement writes no Task row of its own, so its currentness observation
    is serialized on the Task row lock — a concurrent Owner Abort (or any
    other composed transition) that won the lock first is observed as the
    moved-on subject, and the validated result can never settle a stale
    claim+receipt as ``validated_result``."""
    conn = ScriptedConnection()
    _script_repeating_reads(conn)
    # The concurrent transition won the lock first: the locked observation
    # sees the aborted Task under its rotated token.
    conn.on(
        _TASK_READ_LOCKED,
        _task_row(status="blocked", state_token=_ROTATED_TOKEN, gate_id=_STALE_GATE_ID),
    )
    pool = _pool(conn)

    subjects = settle_observed_pr_compose_result(
        pool,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        send_claim=_settlement_claim(),
        result=_validated_pr_result(),
    )

    assert subjects is None
    # Nothing settled: the claim stays conservatively claimed and the receipt
    # settles result-not-applied at the routing layer — never a
    # validated_result for a no-longer-current subject.
    assert any(_TASK_READ_LOCKED(sql, None) for sql, _ in conn.executed)
    assert not any(_CLAIM_SETTLE_WRITE(sql, params) for sql, params in conn.executed)
    assert not any(_RECEIPT_INSERT(sql, None) for sql, _ in conn.executed)


def _script_settled_publication(
    conn: ScriptedConnection,
    *,
    publication: TaskPullRequestPublicationOutcome,
    observed_pr_row: tuple[Any, ...] | None = None,
) -> None:
    """The publication continuation's SQL: the one short revalidation
    transaction (audit/lock/current/record/gate/route reads), then the
    publication and the guarded finalization."""
    _script_repeating_reads(conn)
    conn.on(_TASK_READ_LOCKED, _task_row())
    conn.on(_TASK_READ, _task_row())
    conn.on(_PR_READ, None)
    conn.on(_TASK_READ, _task_row())
    conn.on(_TASK_READ, _task_row())
    conn.on(_TASK_READ_LOCKED, _task_row())
    conn.on(_TASK_READ, _task_row())
    conn.on(_PR_READ, _pr_row())
    conn.on(
        _STATUS_UPDATE,
        _task_row(status="reviewing", state_token=_ROTATED_TOKEN),
    )
    conn.on_repeat(_EVENT_INSERT, _event_row())


def test_the_settled_publication_continuation_publishes_once_and_finalizes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    _script_settled_publication(conn, publication=TaskPullRequestPublicationOutcome.PUBLISHED)
    pool = _pool(conn)
    github = _FakeGitHub(pool=cast(FakePool, pool))
    publication = _publication_fake(
        monkeypatch,
        result=_publication_result(
            TaskPullRequestPublicationOutcome.PUBLISHED, pull_request=_pr_row()
        ),
    )

    published = publish_settled_task_pr_composition(
        pool,
        github,
        _FakeResolver(),
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        owner_gate_id=_PR_GATE_ID,
        expected_state_token=_STATE_TOKEN,
        pr_result=_validated_pr_result(),
        terminal_finalization_submission=_AcceptedFinalization(),
    )

    # Exactly one B8 invocation with the exact approved head under the
    # re-derived approving Profile.
    assert len(publication.commands) == 1
    command = publication.commands[0]
    assert command.authorized_head_sha == _HEAD_SHA
    assert command.profile_id == _OWNER_PROFILE_ID
    assert command.canonical_branch == _BRANCH
    assert command.title == _TITLE
    assert isinstance(published, SettledTaskPrPublication)
    assert published.approving_profile_id == _OWNER_PROFILE_ID
    assert published.task.state_token == _ROTATED_TOKEN
    assert _event_types(conn) == ["pr_created"]
    assert cast(FakePool, pool).active_connections == 0


def test_the_settled_publication_continuation_blocks_on_head_drift(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    _script_settled_publication(conn, publication=TaskPullRequestPublicationOutcome.PREFLIGHT_STALE)
    # The recoverable block composition after the primitive's classification.
    conn.on(_TASK_READ_LOCKED, _task_row())
    conn.on(_TASK_READ, _task_row())
    conn.on(_TASK_READ_LOCKED, _task_row())
    conn.on(_TASK_READ, _task_row())
    conn.on(_BLOCK_INSERT, _block_row())
    conn.on(_GATES_INSERT, _stale_publication_gate_row())
    conn.on(
        _TASK_GATE_WRITE,
        _task_row(status="blocked", state_token=_ROTATED_TOKEN, gate_id=_STALE_GATE_ID),
    )
    pool = _pool(conn)
    github = _FakeGitHub(pool=cast(FakePool, pool))
    publication = _publication_fake(
        monkeypatch,
        result=_publication_result(
            TaskPullRequestPublicationOutcome.PREFLIGHT_STALE, pull_request=None
        ),
    )

    with pytest.raises(StaleOperationError):
        publish_settled_task_pr_composition(
            pool,
            github,
            _FakeResolver(),
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            owner_gate_id=_PR_GATE_ID,
            expected_state_token=_STATE_TOKEN,
            pr_result=_validated_pr_result(),
        )

    assert len(publication.commands) == 1
    assert _count(conn, _BLOCK_INSERT) == 1
    assert _count(conn, _TASK_GATE_WRITE) == 1
    assert not any(_STATUS_UPDATE(sql, None) for sql, _ in conn.executed)


def test_the_settled_publication_continuation_propagates_publication_uncertainty(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    _script_settled_publication(conn, publication=TaskPullRequestPublicationOutcome.PUBLISHED)
    pool = _pool(conn)
    github = _FakeGitHub(pool=cast(FakePool, pool))
    _publication_fake(
        monkeypatch,
        error=ExternalOperationUncertainError("the create outcome is unknown"),
    )

    with pytest.raises(ExternalOperationUncertainError):
        publish_settled_task_pr_composition(
            pool,
            github,
            _FakeResolver(),
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            owner_gate_id=_PR_GATE_ID,
            expected_state_token=_STATE_TOKEN,
            pr_result=_validated_pr_result(),
        )

    # The uncertain effect is never a finalize: no reviewing transition and
    # no pr_created event exist.
    assert not any(_STATUS_UPDATE(sql, None) for sql, _ in conn.executed)
    assert _event_types(conn) == []


# --- issue #508: the dispatch-failure dispositions ------------------------------------


class _FailingAttachment:
    """The zero-arg producer attachment factory that fails on acquisition."""

    def __init__(self, error: Exception) -> None:
        self._error = error

    def __call__(self) -> Any:
        @contextmanager
        def lease() -> Iterator[Any]:
            raise self._error
            yield  # pragma: no cover - unreachable

        return lease()


class _CapabilityMissingRuntime:
    """A runtime lease without the detached-turn capability."""

    def __enter__(self) -> _CapabilityMissingRuntime:
        return self

    def __exit__(self, *args: Any) -> None:
        return None


_KNOWN_NONDELIVERY = _sql_has("update openorc.task_runtime_send_claims", "settled_at = now()")


def _nondelivery_failure_kind(conn: ScriptedConnection) -> str:
    updates = [
        params
        for sql, params in conn.executed
        if _KNOWN_NONDELIVERY(sql, params)
        and params is not None
        and params[0] == "known_nondelivery"
    ]
    assert len(updates) == 1
    (params,) = updates
    outcome = getattr(params[1], "obj", params[1])
    assert isinstance(outcome, dict)
    return str(outcome["failure_kind"])


def _compose_dispatch_call(
    conn: ScriptedConnection,
    *,
    factory: Any,
    registrar: Any,
    handoff: Any,
) -> Any:
    return dispatch_pr_compose_detached(
        _pool(conn),
        cast(Any, object()),
        cast(Any, object()),
        factory,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        profile_id=_OWNER_PROFILE_ID,
        owner_gate_id=_PR_GATE_ID,
        expected_state_token=_STATE_TOKEN,
        observation_registrar=registrar,
        completion_handoff=handoff,
    )


def test_a_fresh_compose_attachment_failure_is_a_proven_non_delivery_of_the_turn() -> None:
    """The committed PR_COMPOSE reservation precedes the fallible attachment
    boundary (issue #508): a known attachment failure refuses the receipt,
    records the claim's known non-delivery with the runtime-pre-effect
    label, and propagates the original typed error for the F5b
    coordinator — the model turn was positively never submitted."""
    conn = ScriptedConnection()
    _script_repeating_reads(conn)
    _script_admission_pass(conn, task_row=_task_row(), pr_read=None)
    _script_pr_compose_claim(conn)
    conn.on(_RECEIPT_INSERT, _detached_pr_receipt_row())
    conn.on(_RECEIPT_REFUSE, _detached_pr_receipt_row(status="refused"))
    conn.on(_KNOWN_NONDELIVERY, _claim_row(status="known_nondelivery"))
    registrar = _RecordingRegistrar()
    handoff = _RecordingHandoff()

    with pytest.raises(ExternalOperationFailedError, match="runtime attachment failed"):
        _compose_dispatch_call(
            conn,
            factory=_FailingAttachment(
                ExternalOperationFailedError(
                    "the cline runtime attachment failed before any workflow effect"
                )
            ),
            registrar=registrar,
            handoff=handoff,
        )

    assert any(_RECEIPT_REFUSE(sql, None) for sql, _ in conn.executed)
    assert _nondelivery_failure_kind(conn) == "runtime_pre_effect"
    assert registrar.registrations == []
    assert handoff.calls == []


def test_an_uncertain_compose_attachment_outcome_is_also_a_proven_non_delivery() -> None:
    """Attachment uncertainty is not dispatch uncertainty (issue #508
    review): attachment precedes registration and admission, so the turn is
    positively not submitted — the same truthful non-delivery accounting
    applies while the original typed uncertainty propagates."""
    conn = ScriptedConnection()
    _script_repeating_reads(conn)
    _script_admission_pass(conn, task_row=_task_row(), pr_read=None)
    _script_pr_compose_claim(conn)
    conn.on(_RECEIPT_INSERT, _detached_pr_receipt_row())
    conn.on(_RECEIPT_REFUSE, _detached_pr_receipt_row(status="refused"))
    conn.on(_KNOWN_NONDELIVERY, _claim_row(status="known_nondelivery"))
    registrar = _RecordingRegistrar()
    handoff = _RecordingHandoff()

    with pytest.raises(ExternalOperationUncertainError, match="runtime attachment"):
        _compose_dispatch_call(
            conn,
            factory=_FailingAttachment(
                ExternalOperationUncertainError(
                    "the outcome of the cline runtime attachment is unknown"
                )
            ),
            registrar=registrar,
            handoff=handoff,
        )

    assert any(_RECEIPT_REFUSE(sql, None) for sql, _ in conn.executed)
    assert _nondelivery_failure_kind(conn) == "runtime_pre_effect"


def test_a_missing_detached_compose_capability_refuses_and_records_non_delivery() -> None:
    """A runtime without the detached-turn capability is a proven pre-effect
    failure after the committed reservation: truthful non-delivery accounting
    and the typed failure for the F5b coordinator."""
    conn = ScriptedConnection()
    _script_repeating_reads(conn)
    _script_admission_pass(conn, task_row=_task_row(), pr_read=None)
    _script_pr_compose_claim(conn)
    conn.on(_RECEIPT_INSERT, _detached_pr_receipt_row())
    conn.on(_RECEIPT_REFUSE, _detached_pr_receipt_row(status="refused"))
    conn.on(_KNOWN_NONDELIVERY, _claim_row(status="known_nondelivery"))
    registrar = _RecordingRegistrar()
    handoff = _RecordingHandoff()

    with pytest.raises(ExternalOperationFailedError, match="detached turn"):
        _compose_dispatch_call(
            conn,
            factory=lambda: _CapabilityMissingRuntime(),
            registrar=registrar,
            handoff=handoff,
        )

    assert any(_RECEIPT_REFUSE(sql, None) for sql, _ in conn.executed)
    assert _nondelivery_failure_kind(conn) == "runtime_pre_effect"


def test_an_uncontinuable_continuation_read_installs_the_type_b_block(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The narrow continuation's authoritative reconciliation read failed
    before any claim existed (issue #508): the attributed failure reaches the
    guarded direct Level 3 Type B ``BLOCK_RESOLUTION`` disposition through
    the shared publication-subject reproof, and no runtime lease is ever
    acquired."""
    conn = ScriptedConnection()
    _script_repeating_reads(conn)
    _script_admission_pass(conn, task_row=_task_row(), pr_read=_pr_row())
    conn.on(_TASK_READ_LOCKED, _task_row())
    conn.on(_TASK_READ, _task_row())
    conn.on(_PR_READ, _pr_row())
    # The F3 foundation's own guarded currentness re-proof.
    conn.on(_TASK_READ_LOCKED, _task_row())
    conn.on(_TASK_READ, _task_row())
    conn.on(_BLOCK_INSERT, _block_row(reason="unknown"))
    conn.on(_GATES_INSERT, _stale_publication_gate_row())
    conn.on(
        _TASK_GATE_WRITE,
        _task_row(status="blocked", state_token=_ROTATED_TOKEN, gate_id=_STALE_GATE_ID),
    )
    conn.on_repeat(_EVENT_INSERT, _event_row())
    invocations: list[int] = []
    registrar = _RecordingRegistrar()
    handoff = _RecordingHandoff()

    def _access_failed_reconcile(*args: Any, **kwargs: Any) -> Any:
        raise AuthorizationError("the addressed repository is not accessible")

    monkeypatch.setattr(
        task_pr_composition.task_pull_request_reconciliation,
        "reconcile_task_pull_request",
        _access_failed_reconcile,
    )

    with pytest.raises(AuthorizationError):
        _compose_dispatch_call(
            conn,
            factory=_runtime_factory(_prepared_adapter(), invocations),
            registrar=registrar,
            handoff=handoff,
        )

    assert _count(conn, _BLOCK_INSERT) == 1
    block_params_list = [params for sql, params in conn.executed if _BLOCK_INSERT(sql, None)]
    (block_params,) = block_params_list
    assert block_params is not None and block_params[2] == "unknown"
    block_context = getattr(block_params[3], "obj", block_params[3])
    assert block_context["detection"] == "github_reconciliation_access_failed"
    assert invocations == []
    assert registrar.registrations == []


def test_a_moved_on_continuation_read_failure_installs_no_block(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A moved-on subject applies nothing on the continuation read-failure
    path: the shared publication-subject reproof refuses the block and the
    typed error propagates (issue #508)."""
    conn = ScriptedConnection()
    moved_row = _task_row(state_token=_ROTATED_TOKEN, status="reviewing")
    _script_repeating_reads(conn)
    _script_admission_pass(conn, task_row=_task_row(), pr_read=_pr_row())
    conn.on(_TASK_READ_LOCKED, moved_row)
    conn.on(_TASK_READ, moved_row)
    registrar = _RecordingRegistrar()
    handoff = _RecordingHandoff()

    def _uncertain_reconcile(*args: Any, **kwargs: Any) -> Any:
        raise ExternalOperationUncertainError("the authoritative read is unknown")

    monkeypatch.setattr(
        task_pr_composition.task_pull_request_reconciliation,
        "reconcile_task_pull_request",
        _uncertain_reconcile,
    )

    with pytest.raises(ExternalOperationUncertainError):
        _compose_dispatch_call(
            conn,
            factory=_runtime_factory(_prepared_adapter()),
            registrar=registrar,
            handoff=handoff,
        )

    assert _count(conn, _BLOCK_INSERT) == 0


# --- issue #511: the failed-publication dispositions ----------------------------------


def _publication_failure(
    *, error: ApplicationError, evidence: PublicationEffectEvidence
) -> Exception:
    """One evidence-carrying publication failure exactly as the primitive raises it."""
    return pull_request_publication._with_effect_evidence(error, evidence)


def _script_failed_publication_disposition(
    conn: ScriptedConnection, *, reason: str = "external_operation_uncertain"
) -> None:
    """The guarded Type B disposition transaction's SQL (issue #511): the
    account barrier and gate reproof ride the repeating reads, then the
    locked Task/currentness/canonical-record reproof, the installer's locked
    re-read and currentness re-proof, and the atomic block/gate/transition
    writes."""
    conn.on(_TASK_READ_LOCKED, _task_row())
    conn.on(_TASK_READ, _task_row())
    conn.on(_PR_READ, None)
    conn.on(_TASK_READ_LOCKED, _task_row())
    conn.on(_TASK_READ, _task_row())
    conn.on(_BLOCK_INSERT, _block_row(reason=reason))
    conn.on(_GATES_INSERT, _stale_publication_gate_row())
    conn.on(
        _TASK_GATE_WRITE,
        _task_row(status="blocked", state_token=_ROTATED_TOKEN, gate_id=_STALE_GATE_ID),
    )


def _installed_block_context(conn: ScriptedConnection) -> dict[str, Any]:
    """The recovery context of the one installed TaskBlock insert."""
    (insert_params,) = [
        params for sql, params in conn.executed if _BLOCK_INSERT(sql, None) and params
    ]
    return next(
        getattr(param, "obj", param)
        for param in insert_params
        if isinstance(getattr(param, "obj", param), dict)
    )


def _run_settled_publication_failure(
    monkeypatch: pytest.MonkeyPatch,
    conn: ScriptedConnection,
    error: Exception,
) -> None:
    pool = _pool(conn)
    github = _FakeGitHub(pool=cast(FakePool, pool))
    _publication_fake(monkeypatch, error=error)
    with pytest.raises(type(error)):
        publish_settled_task_pr_composition(
            pool,
            github,
            _FakeResolver(),
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            owner_gate_id=_PR_GATE_ID,
            expected_state_token=_STATE_TOKEN,
            pr_result=_validated_pr_result(),
        )


def test_a_known_pre_create_refusal_installs_the_type_b_disposition(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A known pre-create publication refusal (issue #511) receives the
    guarded direct Level 3 Type B ``BLOCK_RESOLUTION`` disposition — the
    durable Owner gate — and the original typed error still propagates."""
    conn = ScriptedConnection()
    _script_settled_publication(conn, publication=TaskPullRequestPublicationOutcome.PUBLISHED)
    _script_failed_publication_disposition(conn)

    _run_settled_publication_failure(
        monkeypatch,
        conn,
        _publication_failure(
            error=ExternalOperationFailedError(
                "the publication failed as a known provider condition"
            ),
            evidence=PublicationEffectEvidence(
                creation_outcome=PublicationCreationOutcome.NOT_ATTEMPTED
            ),
        ),
    )

    assert _count(conn, _BLOCK_INSERT) == 1
    assert _count(conn, _TASK_GATE_WRITE) == 1
    assert not any(_STATUS_UPDATE(sql, None) for sql, _ in conn.executed)
    context = _installed_block_context(conn)
    assert context["creation_outcome"] == "not_attempted"
    assert context["detection"] == "github_pr_publication_failed"


def test_an_uncertain_create_installs_the_uncertain_effect_disposition(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An uncertain create (issue #511) is the unresolved consequential
    effect its own uncertainty reason names — never resolved by a second
    create, and never silently stranded without a gate."""
    conn = ScriptedConnection()
    _script_settled_publication(conn, publication=TaskPullRequestPublicationOutcome.PUBLISHED)
    _script_failed_publication_disposition(conn)

    _run_settled_publication_failure(
        monkeypatch,
        conn,
        _publication_failure(
            error=ExternalOperationUncertainError("the create outcome is unknown"),
            evidence=PublicationEffectEvidence(
                creation_outcome=PublicationCreationOutcome.UNCERTAIN
            ),
        ),
    )

    assert _count(conn, _BLOCK_INSERT) == 1
    context = _installed_block_context(conn)
    assert context["creation_outcome"] == "uncertain"
    assert context["detection"] == "github_pr_creation_uncertain"


def test_a_confirmed_creation_preserves_its_identity_in_the_disposition(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A confirmed created identity with a failed post-create read (issue
    #511) keeps the confirmed returned PR identity in the block's evidence —
    never discarded with the failed read, never review-unverified."""
    conn = ScriptedConnection()
    _script_settled_publication(conn, publication=TaskPullRequestPublicationOutcome.PUBLISHED)
    _script_failed_publication_disposition(conn)

    _run_settled_publication_failure(
        monkeypatch,
        conn,
        _publication_failure(
            error=ExternalOperationReconciliationRequiredError(
                "the authoritative reconciliation of the created pull request failed"
            ),
            evidence=PublicationEffectEvidence(
                creation_outcome=PublicationCreationOutcome.KNOWN,
                github_pr_id=_GITHUB_PR_ID,
                pull_number=_PR_NUMBER,
            ),
        ),
    )

    assert _count(conn, _BLOCK_INSERT) == 1
    context = _installed_block_context(conn)
    assert context["creation_outcome"] == "known"
    assert context["detection"] == "github_pr_creation_unreconciled"
    assert context["github_pull_request_id"] == str(_GITHUB_PR_ID)
    assert context["github_pr_number"] == str(_PR_NUMBER)


def test_a_non_adoption_refusal_installs_the_truthful_type_b_disposition(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The provider's positive non-adoption refusal (issue #511) is a
    current attributable failure with truthful evidence — never a stranded
    handoff, never an adoption, and never a second create."""
    conn = ScriptedConnection()
    _script_settled_publication(conn, publication=TaskPullRequestPublicationOutcome.PUBLISHED)
    _script_failed_publication_disposition(conn, reason="unknown")

    _run_settled_publication_failure(
        monkeypatch,
        conn,
        _publication_failure(
            error=ConflictError(
                "a pull request already exists for the canonical branch and base; "
                "external pull requests are never adopted"
            ),
            evidence=PublicationEffectEvidence(
                creation_outcome=PublicationCreationOutcome.NOT_ATTEMPTED,
                refused_as_existing=True,
            ),
        ),
    )

    assert _count(conn, _BLOCK_INSERT) == 1
    context = _installed_block_context(conn)
    assert context["creation_outcome"] == "not_attempted"
    assert context["detection"] == "github_pr_publication_refused_existing"


def test_a_moved_on_subject_installs_no_publication_failure_block(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A stale, foreign, or duplicate failure never blocks healthy work that
    has already moved on (issue #511)."""
    conn = ScriptedConnection()
    # Only the reads the settled path consumes strictly before the
    # publication call, so the moved-on rows are the first handlers the
    # disposition transaction's own reproof meets.
    _script_repeating_reads(conn)
    conn.on(_TASK_READ_LOCKED, _task_row())
    conn.on(_TASK_READ, _task_row())
    conn.on(_PR_READ, None)
    conn.on(_TASK_READ, _task_row())
    moved = _task_row(status="blocked", state_token=_ROTATED_TOKEN, gate_id=_STALE_GATE_ID)
    conn.on(_TASK_READ_LOCKED, moved)
    conn.on(_TASK_READ, moved)

    _run_settled_publication_failure(
        monkeypatch,
        conn,
        _publication_failure(
            error=ExternalOperationFailedError(
                "the publication failed as a known provider condition"
            ),
            evidence=PublicationEffectEvidence(
                creation_outcome=PublicationCreationOutcome.NOT_ATTEMPTED
            ),
        ),
    )

    assert _count(conn, _BLOCK_INSERT) == 0
    assert _count(conn, _TASK_GATE_WRITE) == 0


def test_an_evidence_less_boundary_conflict_installs_no_disposition(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The publication boundary's own evidence-less vocabulary — an
    already-satisfied replay conflict — propagates unchanged and never
    becomes a fresh disposition (issue #511)."""
    conn = ScriptedConnection()
    _script_settled_publication(conn, publication=TaskPullRequestPublicationOutcome.PUBLISHED)

    _run_settled_publication_failure(
        monkeypatch,
        conn,
        ConflictError(
            "the task already has a canonical pull request; publication is already satisfied"
        ),
    )

    assert _count(conn, _BLOCK_INSERT) == 0
