"""SDK4.55 native-workspace live qualification probe (core issue #455).

Bounded, sanitized, database-independent evidence for the intentional
Reviewer native-workspace selection through the PRODUCTION Python path —
``ClineBridgeProcessBackend`` over the built bridge and ``ClineAdapter`` with
the intentional paired construction-path omission (both ``cwd`` and
``workspace_root`` supplied as ``None``) — against the qualified 0.2.1
baseline (CLI 3.0.75 / core 0.2.1) through the operator's admitted Hub
endpoint. It is a one-off qualification tool, not a test and not part of CI;
ordinary suites stay offline. The implemented probe assertions below
(payload omission, exact-identity reconstruction, verbatim conversation
comparison) are implemented evidence; the neutral runtime-side context
verdict is the Owner-observed live result and is never inferred.

Required verdicts (a wrong or missing verdict fails the probe with a
non-zero exit):

- IMPLEMENTED: the fresh promptless interactive Reviewer construction
  carries BOTH path fields as ``None`` on the typed start request (the
  wire omits them) and lands the native PLAN mode;
- OBSERVED: the public session-record read after construction positively
  establishes a runtime-side working context that is present, not absent,
  and NOT the bridge/Core process-local working directory. Only presence
  and bridge-local-equality verdicts are emitted — never runtime-side path
  values. If the public record exposes no recognizable working-context
  field, the probe records ``not_established`` and exits 2: per issue #455,
  qualification failure must be reported blocked, never worked around with
  a guessed path, a fallback configuration, or a private interface;
- IMPLEMENTED: the legitimate same-ID native ``session.resume``
  reconstruction (issue #408) restores the EXACT external session identity
  with the omission bound context and the PLAN target mode;
- IMPLEMENTED: the saved conversation is retained verbatim across the
  reconstruction (private in-process comparison, verdict only);
- OBSERVED: any session-record mode field, when present, is recorded as a
  boolean (``plan`` or not) without values.

Inputs (environment, never logged):

- ``OPENORC_SDK455_TOKEN_FILE`` — path of a mode-600 file carrying the
  CURRENT Hub attach credential; the caller deletes the file afterwards.
- ``OPENORC_SDK455_ENDPOINT`` — the admitted Hub WebSocket endpoint.
- ``OPENORC_SDK455_ENTRYPOINT`` / ``OPENORC_SDK455_NODE`` — optional
  overrides for the bridge entrypoint and Node binary.

Output: one JSON line per phase with sanitized fields only. Credentials,
prompts, transcripts, runtime-side paths, and record bodies are never
printed. Inference: the SDK1/SDK2a/SDK2b-verified free pair (provider
``cline``, model ``cline-free/nemotron-3.5-super-vl``) carried verbatim;
native account auth; no provider secret injection and no paid fallback.
One disposable Reviewer session is created, exercised, and bounded-stopped
before disposal.
"""

from __future__ import annotations

import json
import os
import sys
import uuid
from pathlib import Path
from typing import Any

from openorc.adapters.agent_runtime.errors import (  # noqa: E402
    AgentRuntimeConfigurationRejectedError,
    AgentRuntimeUncertainOutcomeError,
)
from openorc.adapters.agent_runtime.results import AgentSessionCreationRequest  # noqa: E402
from openorc.adapters.cline import (  # noqa: E402
    ClineAdapter,
    ClineConstructionContext,
    ClineConstructionContextResolver,
    ClineConstructionMode,
    ClineRemoteConfig,
    ClineSessionIdentity,
)
from openorc.adapters.cline.bridge_process import ClineBridgeProcessBackend  # noqa: E402
from openorc.adapters.cline.runtime_config import ClineRuntimeConfiguration  # noqa: E402
from openorc.adapters.cline.values import ClineResumeRequest, ClineStartRequest  # noqa: E402
from openorc.domain.connections import WorkflowRole  # noqa: E402
from openorc.protocol.initialization_assets import compose_initialization  # noqa: E402

TOKEN_FILE = os.environ.get("OPENORC_SDK455_TOKEN_FILE", "")
ENDPOINT = os.environ.get("OPENORC_SDK455_ENDPOINT", "")
ENTRYPOINT = os.environ.get("OPENORC_SDK455_ENTRYPOINT", "")
NODE = os.environ.get("OPENORC_SDK455_NODE", "")

PROVIDER = "cline"
MODEL = "cline-free/nemotron-3.5-super-vl"
CLIENT_IDENTITY = "openorc-core/sdk455-live"

# Public session-record fields the probe consults for the runtime-side
# working context. Only presence and bridge-local-equality verdicts are
# emitted; values stay private.
_WORKING_CONTEXT_CANDIDATES = (
    "cwd",
    "workspaceRoot",
    "workspace_root",
    "workingDirectory",
    "rootPath",
    "workspace",
)
_MODE_CANDIDATES = ("mode", "agentMode")

# Exit codes.
PROBE_OK = 0
PROBE_BLOCKED = 2
PROBE_ERROR = 3


def emit(phase: str, data: dict[str, Any]) -> None:
    print(json.dumps({"phase": phase, **data}, sort_keys=True), flush=True)


def class_name(error: BaseException) -> str:
    return type(error).__name__


def _bridge_local_cwd() -> str:
    """The bridge/Core process-local working directory (inherited by the
    bridge child). A native workspace selection must NOT land here."""
    return os.getcwd()


def _first_str(value: Any) -> str | None:
    if isinstance(value, str) and value.strip():
        return value
    return None


def _working_context_verdict(record: Any) -> dict[str, Any]:
    """Sanitized neutral-context evidence from the public session record.

    Positive establishment requires at least one recognized working-context
    field carrying a non-empty string that is NOT the bridge/Core
    process-local directory. Absence records ``not_established`` honestly —
    never a fabricated neutral verdict.
    """
    local = _bridge_local_cwd()
    if not isinstance(record, dict):
        return {"established": False, "reason": "session_record_not_a_mapping"}
    observed: list[dict[str, Any]] = []
    for key in _WORKING_CONTEXT_CANDIDATES:
        if key not in record:
            continue
        value = _first_str(record[key])
        observed.append(
            {"field": key, "present": value is not None, "matches_bridge_local": value == local}
        )
    positive = [item for item in observed if item["present"] and not item["matches_bridge_local"]]
    return {
        "established": bool(positive),
        "bridge_local_field_present": any(
            item["present"] and item["matches_bridge_local"] for item in observed
        ),
        "observed_fields": observed,
        "reason": "positive" if positive else "no_recognized_nonlocal_field",
    }


def _mode_verdict(record: Any) -> dict[str, Any]:
    if not isinstance(record, dict):
        return {"mode_field_present": False, "plan": None}
    for key in _MODE_CANDIDATES:
        value = record.get(key)
        if isinstance(value, str) and value.strip():
            return {"mode_field_present": True, "plan": value.strip().lower() == "plan"}
    return {"mode_field_present": False, "plan": None}


class OmissionResolver(ClineConstructionContextResolver):
    """Explicit probe resolver carrying the intentional paired omission.

    Every construction context this probe supplies resolves BOTH ``cwd``
    and ``workspace_root`` as ``None`` (issue #455): the native payload
    omits both fields and Cline selects the Reviewer's neutral runtime-side
    chat working context. The probe never supplies a guessed path.
    """

    def __init__(self) -> None:
        self._workspace_id = uuid.uuid4()
        self._task_id = uuid.uuid4()
        self._connection_id = uuid.uuid4()
        self._bound: dict[str, ClineConstructionContext] = {}
        self._context = ClineConstructionContext(
            identity=ClineSessionIdentity(
                workspace_id=self._workspace_id,
                task_id=self._task_id,
                role=WorkflowRole.REVIEWER,
                connection_id=self._connection_id,
            ),
            runtime_config=ClineRuntimeConfiguration(provider=PROVIDER, model=MODEL),
            role_prompt_override=None,
            cwd=None,
            workspace_root=None,
        )

    @property
    def workspace_id(self) -> uuid.UUID:
        return self._workspace_id

    @property
    def task_id(self) -> uuid.UUID:
        return self._task_id

    def bind(self, session_id: str, context: ClineConstructionContext) -> None:
        self._bound[session_id] = context

    def resolve_construction_context(
        self, workspace_id: uuid.UUID, task_id: uuid.UUID, role: WorkflowRole
    ) -> ClineConstructionContext:
        context = self._context
        if context.identity.workspace_id != workspace_id or context.identity.task_id != task_id:
            raise ValueError("the probe resolver does not address that Task/role")
        return context

    def resolve_bound_session_context(self, session_id: str) -> ClineConstructionContext | None:
        return self._bound.get(session_id)


def main() -> int:
    if not TOKEN_FILE or not ENDPOINT:
        emit("probe_config", {"ok": False, "reason": "missing_token_or_endpoint"})
        return PROBE_ERROR
    emit(
        "probe_config",
        {
            "ok": True,
            "endpoint_present": True,
            "token_file_present": True,
            "entrypoint_override": bool(ENTRYPOINT),
            "node_override": bool(NODE),
            "baseline": "sdk-0.2.1 / cli-3.0.75",
            "issue": 455,
        },
    )
    with open(TOKEN_FILE, encoding="utf-8") as handle:
        token = handle.read().strip()
    if not token:
        emit("probe_config", {"ok": False, "reason": "empty_token"})
        return PROBE_ERROR

    entrypoint = ENTRYPOINT or str(Path(__file__).resolve().parents[2] / "dist" / "cli.js")
    if not Path(entrypoint).is_file():
        emit("probe_config", {"ok": False, "reason": "missing_bridge_dist_entrypoint"})
        return PROBE_ERROR

    backend = (
        ClineBridgeProcessBackend(command=[NODE, entrypoint])
        if NODE
        else ClineBridgeProcessBackend()
    )
    resolver = OmissionResolver()
    adapter = ClineAdapter(backend, resolver)
    session_id: str | None = None
    try:
        backend.connect(
            ClineRemoteConfig(endpoint=ENDPOINT, client_identity=CLIENT_IDENTITY, auth_token=token)
        )
        emit("attach", {"ok": True})

        # --- Implemented evidence: the fresh promptless interactive Reviewer
        # construction through the omission context. ---
        created = adapter.create_session(
            AgentSessionCreationRequest(
                workspace_id=resolver.workspace_id,
                task_id=resolver.task_id,
                role=WorkflowRole.REVIEWER,
                initialization=compose_initialization("reviewer", None),
            )
        )
        session_id = created.external_session_id
        resolver.bind(session_id, resolver._context)  # noqa: SLF001 - probe-internal registry
        start_call = [c for c in backend.calls() if c.operation == "start"][-1]
        request = start_call.request
        if not isinstance(request, ClineStartRequest):
            emit("fresh_reviewer_construction", {"ok": False, "reason": "unexpected_request_type"})
            return PROBE_ERROR
        implemented_omission = request.cwd is None and request.workspace_root is None
        implemented_plan = request.mode is ClineConstructionMode.PLAN
        emit(
            "fresh_reviewer_construction",
            {
                "ok": implemented_omission and implemented_plan,
                "paths_omitted": implemented_omission,
                "native_plan_mode": implemented_plan,
                "exact_identity_allocated": bool(session_id),
            },
        )
        if not (implemented_omission and implemented_plan):
            return PROBE_ERROR

        # --- One sanitized PLAN conversation turn so continuity has real
        # content to retain. ---
        try:
            adapter.send(session_id, "SDK455 probe: reply with the single word ok.")
        except (
            AgentRuntimeUncertainOutcomeError,
            AgentRuntimeConfigurationRejectedError,
        ) as error:
            emit("probe_turn", {"ok": False, "error_class": class_name(error)})
            return PROBE_ERROR
        emit("probe_turn", {"ok": True})

        history_before = backend.read_messages(session_id)
        if not history_before:
            emit("history_snapshot", {"ok": False, "reason": "empty_history_before_resume"})
            return PROBE_ERROR
        emit("history_snapshot", {"ok": True, "message_count": len(history_before)})

        # --- OBSERVED evidence: the neutral runtime-side working context
        # from the public session record. ---
        record = backend.get(session_id)
        context_verdict = _working_context_verdict(record)
        mode_verdict = _mode_verdict(record)
        emit(
            "neutral_context",
            {
                "established": context_verdict["established"],
                "reason": context_verdict["reason"],
                "bridge_local_field_present": context_verdict["bridge_local_field_present"],
                "observed_fields": context_verdict["observed_fields"],
                "record_mode": mode_verdict,
            },
        )

        # --- Implemented evidence: the legitimate same-ID native
        # reconstruction with the omission context. ---
        adapter.reconstruct_session(session_id, target_mode=ClineConstructionMode.PLAN)
        resume_call = [c for c in backend.calls() if c.operation == "resume"][-1]
        resume_request = resume_call.request
        if not isinstance(resume_request, ClineResumeRequest):
            emit("same_id_reconstruction", {"ok": False, "reason": "unexpected_request_type"})
            return PROBE_ERROR
        identity_exact = resume_request.session_id == session_id
        reconstruction_omission = (
            resume_request.cwd is None and resume_request.workspace_root is None
        )
        reconstruction_plan = resume_request.mode is ClineConstructionMode.PLAN
        emit(
            "same_id_reconstruction",
            {
                "ok": identity_exact and reconstruction_omission and reconstruction_plan,
                "exact_identity": identity_exact,
                "paths_omitted": reconstruction_omission,
                "target_mode_plan": reconstruction_plan,
            },
        )
        if not (identity_exact and reconstruction_omission and reconstruction_plan):
            return PROBE_ERROR

        # --- Implemented evidence: the conversation is retained verbatim. ---
        history_after = backend.read_messages(session_id)
        retained = history_after == history_before
        emit("conversation_retention", {"ok": retained, "verbatim": retained})
        if not retained:
            return PROBE_ERROR

        # --- Final verdict: the live neutral-context observation is the
        # qualification gate; implemented evidence alone never qualifies. ---
        if not context_verdict["established"]:
            emit(
                "qualification_verdict",
                {
                    "qualified": False,
                    "blocked": True,
                    "reason": "neutral_runtime_context_not_established",
                    "note": "record the concrete evidence and report issue #455 blocked",
                },
            )
            return PROBE_BLOCKED
        emit(
            "qualification_verdict",
            {"qualified": True, "blocked": False, "reason": "all_verdicts_positive"},
        )
        return PROBE_OK
    except Exception as error:  # noqa: BLE001 - the probe reports, never crashes silently
        emit("probe_error", {"error_class": class_name(error)})
        return PROBE_ERROR
    finally:
        if session_id is not None:
            try:
                backend.stop(session_id)
                emit("cleanup_stop", {"ok": True})
            except Exception as error:  # noqa: BLE001 - cleanup is best-effort
                emit("cleanup_stop", {"ok": False, "error_class": class_name(error)})
        try:
            backend.dispose()
            emit("cleanup_dispose", {"ok": True})
        except Exception as error:  # noqa: BLE001 - cleanup is best-effort
            emit("cleanup_dispose", {"ok": False, "error_class": class_name(error)})


if __name__ == "__main__":
    sys.exit(main())
