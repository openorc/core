"""Safe OpenOrc telemetry attribute vocabulary (issue #108).

Telemetry attributes are contextual diagnostics: never workflow authority and
never a second copy of canonical state. This module is the single stable
vocabulary for the safe OpenOrc identifiers and context that may appear on
spans and log records, plus the typed helper that applies it.

The redaction discipline is structural: the annotation helper accepts only
the explicit safe keyword arguments defined here, so raw secrets, bearer
tokens, authorization headers, Supabase secret/admin keys, GitHub
installation tokens, runtime credentials, Workspace guidance prose, prompt
bodies, agent transcripts, or arbitrary payload bodies have no supported
path into telemetry attributes. The bounded runtime-admission diagnostic
vocabulary (issue #564) carries only closed machine identifiers and the
safe committed-attempt identifiers; unfamiliar values degrade to ``unknown``
before they can reach a record.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from opentelemetry.trace import Span

REQUEST_ID = "openorc.request_id"
WORKSPACE_ID = "openorc.workspace_id"
TASK_ID = "openorc.task_id"
EXECUTION_ID = "openorc.execution_id"
CONNECTION_ID = "openorc.connection_id"
WORKFLOW_ROLE = "openorc.workflow_role"
OPERATION = "openorc.operation"
GITHUB_INSTALLATION_ID = "openorc.github_installation_id"
GITHUB_REPOSITORY = "openorc.github_repository"
GITHUB_ISSUE_NUMBER = "openorc.github_issue_number"
GITHUB_PULL_REQUEST_NUMBER = "openorc.github_pull_request_number"
GITHUB_HEAD_SHA = "openorc.github_head_sha"
RQ_JOB_ID = "openorc.rq_job_id"
SEND_CLAIM_ID = "openorc.send_claim_id"
DETACHED_TURN_RECEIPT_ID = "openorc.detached_turn_receipt_id"
ORIGINAL_ATTEMPT_KIND = "openorc.original_attempt_kind"
ORIGINAL_ATTEMPT_ID = "openorc.original_attempt_id"
EFFECT_ATTEMPT_ID = "openorc.effect_attempt_id"
RUNTIME_CONTEXT = "openorc.runtime_context"
RUNTIME_ADMISSION_STAGE = "openorc.runtime_admission_stage"
RUNTIME_ADMISSION_REASON = "openorc.runtime_admission_reason"
RUNTIME_ADMISSION_ELAPSED_MS = "openorc.runtime_admission_elapsed_ms"
RUNTIME_FAILURE_STAGE = "openorc.runtime_failure_stage"
RUNTIME_FAILURE_REASON = "openorc.runtime_failure_reason"
RUNTIME_FAILURE_ELAPSED_MS = "openorc.runtime_failure_elapsed_ms"


def annotate_span(
    span: Span,
    *,
    operation: str | None = None,
    workspace_id: str | None = None,
    task_id: str | None = None,
    execution_id: str | None = None,
    connection_id: str | None = None,
    workflow_role: str | None = None,
    github_installation_id: str | None = None,
    github_repository: str | None = None,
    github_issue_number: int | None = None,
    github_pull_request_number: int | None = None,
    github_head_sha: str | None = None,
    rq_job_id: str | None = None,
) -> None:
    """Attach only the provided safe vocabulary attributes to ``span``.

    ``None`` values are skipped. Callers pass stable identifiers as strings
    (``str(uuid)``). The helper has no free-form context parameter, so
    secret-bearing values cannot be attached through this boundary.
    """
    candidates: tuple[tuple[str, str | int | None], ...] = (
        (OPERATION, operation),
        (WORKSPACE_ID, workspace_id),
        (TASK_ID, task_id),
        (EXECUTION_ID, execution_id),
        (CONNECTION_ID, connection_id),
        (WORKFLOW_ROLE, workflow_role),
        (GITHUB_INSTALLATION_ID, github_installation_id),
        (GITHUB_REPOSITORY, github_repository),
        (GITHUB_ISSUE_NUMBER, github_issue_number),
        (GITHUB_PULL_REQUEST_NUMBER, github_pull_request_number),
        (GITHUB_HEAD_SHA, github_head_sha),
        (RQ_JOB_ID, rq_job_id),
    )
    for name, value in candidates:
        if value is not None:
            span.set_attribute(name, value)
