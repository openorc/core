"""Connection-backed Cline SDK attachment and runtime composition (issue #190, D8b).

The narrow production composition entry point a trusted FastAPI
application-service or RQ worker invocation uses to acquire one
``ClineAdapter`` already attached to the exact admitted Workspace/Task/role
Connection through its current authenticated public SDK endpoint, wired to
D8a's durable construction-context resolver
(``services/cline_construction.DurableClineConstructionContextResolver``).

Boundary and discipline:

- The invoking application service remains responsible for workflow
  authorization and currentness, for the earlier #68 admission that reserved
  the binding, and for the phase-selected runtime-side ``working_directory``
  and effective mode; this composition never guesses them. D8b performs no
  session effect: it never sends initialization, never creates or
  reconstructs sessions, never settles uncertain operations, never derives
  workflow modes, and never mutates Task/session state. Fresh establishment
  remains the caller's use of ``establish_task_agent_session`` with the
  selected configuration this composition returns.
- Routing authority is the durable admitted binding's ``connection_id`` for
  both fresh and bound invocations — never the mutable role-binding route. A
  later ``WorkflowRoleBinding.connection_id`` change applies to future
  admissions only.
- Validation precedes every secret access and every dial: the exact
  Task/role's durable admitted binding and its Workspace/Task/role/lifecycle
  consistency are verified first; missing, terminal, mismatched, disabled,
  cross-Workspace, or non-Cline bindings and a mismatched caller-supplied
  external session ID fail closed before any runtime effect, and no
  cross-Workspace credential read or probing ever happens.
- One selection: the non-secret ``safe_config`` of the admitted Connection is
  read and selected once — through the #55 trusted credential resolution's
  own current read, so the dialed endpoint and the authentication credential
  are mutually current — and supplied verbatim as the fresh establishment's
  ``effective_configuration`` and as the fresh Producer's
  ``bootstrap_repository_base``. On the fresh path the Workspace workflow-role
  route is likewise selected once and shared with the establishment service,
  so the configured provider/model pair the fresh construction is built with
  and the pair the durable READY snapshot records are one captured
  construction fact (#376). A between-reads Owner configuration edit is
  absorbed by the selection, never silently substituted.
- Attachment failures preserve the existing normalized taxonomy through the
  adapter's ``classify_backend_failure`` seam: an uncertain connect outcome
  is ``ExternalOperationUncertainError`` — never a reported known failure —
  while configuration rejection and runtime unavailability remain distinct
  typed causes of ``ExternalOperationFailedError``. Attachment-time failure
  never fabricates ``AGENT_SESSION_LOST``, never retries, and never replays.
- Bounded lifetimes: one ownership owns disposal from the moment the backend
  exists — exactly once on normal exit, known and unexpected attachment
  failures, and cancellation. Every explicit re-attachment is a new
  invocation with fresh Connection and credential reads — no in-memory secret
  survives rotation and the composition never switches Connections.
- Secrets and endpoint material never enter domain DTOs, snapshots, spans,
  messages, errors, or logs; ``ClineRemoteConfig`` is never stringified.
- No Cloud imports; no tunnel/VPN/provisioning; no application-level
  egress/SSRF policy or DNS/IP filtering (a deployment-operator obligation);
  no API routes or RQ jobs here.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterator, Mapping
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass
from enum import StrEnum
from typing import Final
from uuid import UUID

from openorc.adapters.agent_runtime.discovery import ProviderModelDiscovery
from openorc.adapters.agent_runtime.errors import AgentRuntimeUncertainOutcomeError
from openorc.adapters.cline.adapter import ClineAdapter
from openorc.adapters.cline.bridge_process import ClineBridgeProcessBackend
from openorc.adapters.cline.classification import classify_backend_failure
from openorc.adapters.cline.connection_endpoint import (
    ConnectionControlEndpointError,
    resolve_connection_control_endpoint,
)
from openorc.adapters.cline.contract import ClineSdkBackend
from openorc.adapters.cline.discovery import ClineProviderDiscovery
from openorc.adapters.cline.errors import ClineSdkBackendError
from openorc.adapters.cline.hub_observation import OPENORC_CLIENT_IDENTITY
from openorc.adapters.cline.values import ClineRemoteConfig
from openorc.domain.connections import AdapterType, Connection, WorkflowRole
from openorc.domain.intents import TaskInterruptIntent
from openorc.domain.sessions import TaskAgentSession, TaskSessionLifecycleStatus
from openorc.observability import annotate_span, application_span
from openorc.persistence.connections import get_connection, get_role_binding
from openorc.persistence.pool import DatabasePool
from openorc.persistence.sessions import get_task_agent_session
from openorc.services import task_abort
from openorc.services.cline_construction import DurableClineConstructionContextResolver
from openorc.services.cline_usage_observation import SessionUsageCostObserver
from openorc.services.connection_credentials import resolve_connection_runtime_credential
from openorc.services.connection_discovery import DISCOVERY_UNSUPPORTED_MESSAGE
from openorc.services.errors import (
    ConflictError,
    ExternalOperationFailedError,
    ExternalOperationUncertainError,
    InvalidCommandError,
    NotFoundError,
)
from openorc.services.transaction_composition import composed_transaction

__all__ = [
    "OPENORC_CLIENT_IDENTITY",
    "AttachedClineRuntime",
    "ClineAttachmentPhase",
    "OwnerAbortInterruptDispatcher",
    "attach_cline_runtime",
    "build_cline_discovery_factory",
    "dispatch_cost_limit_interrupt",
    "settle_observed_detached_interrupt",
]

_SERVICE_TRACER_SCOPE = "openorc.services.cline_attachment"
_ATTACH_SPAN_NAME = "cline_attachment.attach_cline_runtime"
_DISCOVERY_ATTACH_SPAN_NAME = "cline_attachment.attach_cline_discovery"

_CONNECT_OPERATION: Final = "connect"

# The fixed non-secret OpenOrc client identity presented at Hub registration:
# an attaching-client classification, never a credential and never per-tenant.
logger = logging.getLogger(__name__)


class ClineAttachmentPhase(StrEnum):
    """Which durable session lifecycle an attachment invocation addresses.

    ``FRESH`` is the establishment-side path: the exact admitted CONNECTING
    Task/role binding is about to be established. ``BOUND`` is the
    continuity-side path: the exact READY Task/role binding and its exact
    opaque external session identity already exist.
    """

    FRESH = "fresh"
    BOUND = "bound"


@dataclass(frozen=True)
class AttachedClineRuntime:
    """One acquired, already-attached Cline adapter lease result.

    ``adapter`` is the existing ``ClineAdapter`` consuming the durable
    construction-context resolver and the connected backend — ready for the
    caller's own session operations. ``selected_configuration`` is the one
    selected non-secret admitted-Connection ``safe_config`` copy on the fresh
    path: the invoking service passes it verbatim as
    ``establish_task_agent_session(..., effective_configuration=...)`` so the
    fresh construction and the durable READY snapshot agree by construction.
    ``selected_runtime_config`` is the #433 adapter-specific runtime
    configuration of the workflow-role route selected ONCE at this
    composition boundary and shared between the fresh construction and the
    establishment service for the exact same reason: the invoking service
    passes it verbatim as ``establish_task_agent_session(...,
    runtime_config=...)`` so the durable READY snapshot records exactly the
    configuration the constructed session was built with. Both selections
    are ``None`` on the bound path, where the durable READY snapshot is
    already authoritative.
    """

    adapter: ClineAdapter
    selected_configuration: Mapping[str, object] | None
    selected_runtime_config: Mapping[str, object] | None


def _require_uuid_command(value: object, name: str) -> UUID:
    """Reject a malformed command identifier before any read or effect."""
    if not isinstance(value, UUID):
        raise InvalidCommandError(f"the attachment command {name} must be a UUID")
    return value


def _require_workflow_role(role: object) -> WorkflowRole:
    if not isinstance(role, WorkflowRole):
        raise InvalidCommandError("the attachment command role must be a WorkflowRole")
    return role


def _require_command_shape(
    *,
    workspace_id: UUID,
    task_id: UUID,
    role: WorkflowRole,
    phase: ClineAttachmentPhase,
    external_session_id: str | None,
    working_directory: str | None,
) -> None:
    """Validate the complete command shape before any durable read.

    A bound invocation establishes its exact opaque external session ID; a
    fresh invocation has no external identity yet and must not supply one.
    The working directory is the caller-authorized phase-selected runtime
    path, passed through verbatim and never invented here. Error messages
    name only the failing field — caller-supplied values are never echoed.
    """
    if not isinstance(phase, ClineAttachmentPhase):
        raise InvalidCommandError("the attachment command phase must be a ClineAttachmentPhase")
    if external_session_id is not None and (
        not isinstance(external_session_id, str) or not external_session_id.strip()
    ):
        raise InvalidCommandError(
            "the attachment command external_session_id must be None or a non-empty string"
        )
    if phase is ClineAttachmentPhase.FRESH:
        if external_session_id is not None:
            raise InvalidCommandError(
                "a fresh attachment invocation must not supply an external session identity"
            )
    elif external_session_id is None:
        raise InvalidCommandError(
            "a bound attachment invocation requires the exact external session identity"
        )
    if working_directory is not None and (
        not isinstance(working_directory, str) or not working_directory.strip()
    ):
        raise InvalidCommandError(
            "the attachment command working_directory must be None or a non-empty string"
        )
    _require_uuid_command(workspace_id, "workspace_id")
    _require_uuid_command(task_id, "task_id")
    _require_workflow_role(role)


def _require_admitted_binding(
    binding: TaskAgentSession | None,
    *,
    workspace_id: UUID,
    phase: ClineAttachmentPhase,
    external_session_id: str | None,
) -> TaskAgentSession:
    """Classify the durable binding against the addressed lifecycle.

    Missing or cross-Workspace bindings are the uniform not-found outcome.
    Lifecycle mismatches and a mismatched caller-supplied external session
    identity are conflicts: none of them is ever session-loss evidence, and
    none may reach a secret read or a dial.
    """
    if binding is None or binding.workspace_id != workspace_id:
        raise NotFoundError(
            "the requested task/role session binding is not available in this workspace"
        )
    if phase is ClineAttachmentPhase.FRESH:
        if binding.lifecycle_status is TaskSessionLifecycleStatus.CONNECTING:
            return binding
        if binding.lifecycle_status in (
            TaskSessionLifecycleStatus.LOST,
            TaskSessionLifecycleStatus.ENDED,
        ):
            raise ConflictError(
                "the existing task/role session binding is a terminal historical session"
            )
        raise ConflictError(
            "the addressed task/role session binding is already established; "
            "fresh construction is not applicable"
        )
    if binding.lifecycle_status is not TaskSessionLifecycleStatus.READY:
        raise ConflictError(
            "the addressed task/role session binding is not an initialized READY session"
        )
    if binding.external_session_id != external_session_id:
        raise ConflictError(
            "the supplied external session identity does not match the durable "
            "task/role session binding"
        )
    return binding


def _require_attachable_connection(
    connection: Connection | None, *, workspace_id: UUID
) -> Connection:
    """Fail closed on a missing, mis-scoped, disabled, or non-Cline Connection."""
    if connection is None or connection.workspace_id != workspace_id:
        raise NotFoundError("the requested connection is not available in this workspace")
    if connection.adapter is not AdapterType.CLINE or not connection.enabled:
        raise ConflictError(
            "the connection routed for this task/role is not an enabled Cline connection"
        )
    return connection


def _resolve_selected_endpoint(selection: Mapping[str, object]) -> str:
    """Resolve the validated control endpoint of the selected configuration.

    A missing endpoint is a stored-but-unattachable Connection, never a
    fabricated default; a malformed endpoint reuses the #188 parser's safe
    aspect-naming message. Both fail closed before any dial.
    """
    try:
        endpoint = resolve_connection_control_endpoint(selection)
    except ConnectionControlEndpointError as error:
        raise ConflictError(str(error)) from error
    if endpoint is None:
        raise ConflictError(
            "the connection has no configured control endpoint; it is stored but "
            "not attachable until the Owner configures one"
        )
    return endpoint


def _selected_producer_base(selection: Mapping[str, object]) -> str:
    """Return the selected original absolute repository base for fresh Producer."""
    base = selection.get("repository_base")
    if not isinstance(base, str) or not base.strip() or not base.startswith("/"):
        raise ConflictError(
            "the selected connection configuration carries no usable absolute "
            "runtime-side repository base for fresh producer construction"
        )
    return base


@contextmanager
def attach_cline_runtime(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    role: WorkflowRole,
    phase: ClineAttachmentPhase,
    external_session_id: str | None = None,
    working_directory: str | None = None,
    backend_factory: Callable[[], ClineSdkBackend] = ClineBridgeProcessBackend,
    register_usage_observer: bool = True,
) -> Iterator[AttachedClineRuntime]:
    """Acquire one attached ``ClineAdapter`` for the exact admitted Connection.

    The trusted-caller composition boundary: resolve the durable admitted
    Task/role binding, validate its Workspace/Task/role/lifecycle
    consistency, resolve the admitted Connection's current control credential
    and validated control endpoint, establish the authenticated SDK bridge
    attachment, and yield the adapter wired to the durable construction-context
    resolver. Exit — normal, exceptional, or cancelled — disposes the backend
    exactly once.

    ``register_usage_observer`` is the narrowly scoped observational option
    (issue #424): the default ``True`` keeps the established F8f behavior —
    every BOUND attachment owns the established binding's live usage-cost
    observation, subscribed best-effort and checkpointed at the lease
    boundary. A pure observational read-and-discard consumer (the authorized
    Task telemetry snapshot read) passes ``False`` to acquire the same
    exact-session adapter lease with NO usage-observer registration and NO
    boundary cost checkpoint — no additional live subscription beside the
    operational observer and no durable cost-accounting side effect. The
    option changes nothing else: the same binding/connection/credential
    validation, the same adapter composition, and the same guaranteed
    single backend disposal apply.

    This composition performs no session effect and mutates no Task/session
    state: the caller owns workflow authorization, fresh establishment via
    ``establish_task_agent_session`` with the returned selection, and all
    D6b reconcile/settle/recover semantics after any uncertain operation.

    Raises the typed application vocabulary: ``InvalidCommandError`` for
    malformed command shape, uniform ``NotFoundError`` for missing or
    cross-Workspace subjects, ``ConflictError`` for lifecycle/routing/
    configuration refusals (all before any secret access or dial where the
    durable facts decide them), ``ExternalOperationFailedError`` with the
    normalized adapter-typed cause for known attachment failures, and
    ``ExternalOperationUncertainError`` when the attachment outcome itself is
    unknown. ``ExternalOperationUncertainError`` is deliberately not a known
    failure: it is never retried here and never classified as session loss.
    """
    with application_span(_SERVICE_TRACER_SCOPE, _ATTACH_SPAN_NAME) as span:
        # Command-shape validation runs INSIDE the use-case span and BEFORE
        # telemetry annotation (the #109 service-span contract): malformed
        # caller data is classified without exporting its values.
        _require_command_shape(
            workspace_id=workspace_id,
            task_id=task_id,
            role=role,
            phase=phase,
            external_session_id=external_session_id,
            working_directory=working_directory,
        )
        annotate_span(
            span,
            operation=_ATTACH_SPAN_NAME,
            workspace_id=str(workspace_id),
            task_id=str(task_id),
            workflow_role=role.value,
        )

        # --- Phase 1: exact durable subject validation (plain reads, no
        # transaction, no locks, no secret access, no external I/O). ---
        binding = _require_admitted_binding(
            get_task_agent_session(pool, task_id=task_id, role=role),
            workspace_id=workspace_id,
            phase=phase,
            external_session_id=external_session_id,
        )
        annotate_span(span, connection_id=str(binding.connection_id))
        # The mutable role-binding route never decides routing: the persisted
        # admitted Connection is the routing authority for both paths. The
        # fresh path reads it once — below — solely as the #376 configured
        # provider/model selection shared by the fresh construction and the
        # establishment service.
        _require_attachable_connection(
            get_connection(pool, binding.connection_id), workspace_id=workspace_id
        )

        # --- Phase 2: the #376 configured-pair selection, trusted credential
        # resolution (the #55 boundary's own current read), and the ONE
        # non-secret configuration selection. On the fresh path the
        # composition-selected workflow-role route is read once here and
        # shared with the establishment service; the endpoint and the
        # credential come from the same durable read, so the dialed
        # attachment is mutually current. All Postgres/Vault reads finish
        # before any bridge/SDK network I/O and no transaction is held
        # across attachment. ---
        selected_role_route = None
        if phase is ClineAttachmentPhase.FRESH:
            # The ONE #376 configured provider/model selection: read once and
            # shared with the establishment service, so the fresh construction
            # and the durable READY snapshot record one authoritative captured
            # pair — never a second, independently timed durable read. A
            # between-reads configuration change is absorbed by the selection;
            # a changed route applies to future admissions (issue #189).
            selected_role_route = get_role_binding(pool, workspace_id=workspace_id, role=role)
        credential_connection, secret = resolve_connection_runtime_credential(
            pool, workspace_id=workspace_id, connection_id=binding.connection_id
        )
        if credential_connection.adapter is not AdapterType.CLINE:
            # Defensive durable-state invariant: the pre-read validated a
            # Cline Connection; a divergence is never guessed around.
            raise ConflictError(
                "the connection routed for this task/role is not an enabled Cline connection"
            )
        selection: dict[str, object] = dict(credential_connection.safe_config)
        endpoint = _resolve_selected_endpoint(selection)
        bootstrap_repository_base: str | None = None
        if phase is ClineAttachmentPhase.FRESH and role is WorkflowRole.PRODUCER:
            bootstrap_repository_base = _selected_producer_base(selection)

        # --- Phase 3: the authenticated SDK attachment, composition, and
        # bounded lease under ONE outer ownership: from the moment the
        # backend exists, its disposal is guaranteed exactly once — covering
        # remote-configuration construction, the connect call (typed
        # taxonomy failures AND unexpected exceptions or interruption),
        # adapter composition, and the yielded lease. The backend's own
        # dispose is idempotent and local-only: it never issues
        # stop/abort/delete and never replaces a session. ---
        backend = backend_factory()
        try:
            try:
                backend.connect(
                    ClineRemoteConfig(
                        endpoint=endpoint,
                        client_identity=OPENORC_CLIENT_IDENTITY,
                        auth_token=secret.secret_value(),
                    )
                )
            except ClineSdkBackendError as error:
                # Known taxonomy failures translate through the normalized
                # seam; unexpected exceptions and cancellation propagate
                # unchanged — both through the guaranteed disposal below.
                failure = classify_backend_failure(error, operation=_CONNECT_OPERATION)
                if isinstance(failure, AgentRuntimeUncertainOutcomeError):
                    logger.warning(
                        "cline runtime attachment ended with an uncertain outcome; "
                        "local bridge resources are released"
                    )
                    raise ExternalOperationUncertainError(
                        "the outcome of the cline runtime attachment is unknown; "
                        "no workflow effect was dispatched and nothing is retried here"
                    ) from failure
                raise ExternalOperationFailedError(
                    "the cline runtime attachment failed before any workflow effect"
                ) from failure

            resolver = DurableClineConstructionContextResolver(
                pool,
                bootstrap_repository_base=bootstrap_repository_base,
                working_directory=working_directory,
                selected_role_route=selected_role_route,
            )
            adapter = ClineAdapter(backend, resolver)
            # The live cost-enforcement observation (issue #291, F8f): on the
            # BOUND phase the established binding's exact identity drives one
            # SessionUsageCostObserver over THIS attachment — subscribed
            # best-effort, checkpointed at the lease boundary, and disposed
            # idempotently on every exit path (normal, exceptional,
            # cancelled) inside the same single-disposal ownership as the
            # backend. A FRESH-phase attach has no established external
            # session to observe yet: later BOUND attachments own the
            # established binding's usage. Subscription failures and
            # boundary-checkpoint failures are contained best-effort and
            # never fail the attachment or the workflow interaction.
            usage_observer: SessionUsageCostObserver | None = None
            if phase is ClineAttachmentPhase.BOUND and register_usage_observer:
                # The BOUND validation guarantees a non-blank external
                # session identity for the established binding.
                assert binding.external_session_id is not None  # caller-checked
                assert binding.external_session_id.strip()  # caller-checked
                usage_observer = SessionUsageCostObserver(
                    pool,
                    adapter,
                    workspace_id=workspace_id,
                    task_id=task_id,
                    task_agent_session_id=binding.id,
                    connection_id=binding.connection_id,
                    external_session_id=binding.external_session_id,
                )
                try:
                    usage_observer.start()
                except Exception as error:  # noqa: BLE001 - best-effort subscription
                    logger.warning(
                        "cline usage observation subscription failed (%s) for task session %s",
                        type(error).__name__,
                        binding.id,
                    )
                    usage_observer = None
            try:
                yield AttachedClineRuntime(
                    adapter=adapter,
                    selected_configuration=(
                        selection if phase is ClineAttachmentPhase.FRESH else None
                    ),
                    selected_runtime_config=(
                        None if selected_role_route is None else selected_role_route.runtime_config
                    ),
                )
            finally:
                if usage_observer is not None:
                    try:
                        usage_observer.observe_now()
                    except Exception as error:  # noqa: BLE001 - best-effort boundary checkpoint
                        logger.warning(
                            "cline usage boundary checkpoint failed (%s) for task session %s",
                            type(error).__name__,
                            binding.id,
                        )
                    usage_observer.dispose()
        finally:
            backend.dispose()


def build_cline_discovery_factory(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    connection_id: UUID,
    backend_factory: Callable[[], ClineSdkBackend] = ClineBridgeProcessBackend,
) -> Callable[[Connection], AbstractContextManager[ProviderModelDiscovery]]:
    """Compose the production session-independent discovery attachment factory.

    The deferred-attachment seam the shared discovery service consumes: the
    service decides WHEN the capability is acquired (strictly after its
    authorization, for the exact resolved Connection), and this composition
    owns HOW — the Cline adapter selection with its adapter-specific
    eligibility classification, the exact addressed Workspace Connection's
    current authenticated public SDK endpoint and credential. Construction
    composes no attachment and touches no runtime.

    The composition performs no session effect and mutates no durable state:
    discovery is session-independent by contract (issue #409), so unlike
    :func:`attach_cline_runtime` there is no Task/role binding, no external
    session identity, no construction-context resolver, and no usage
    observer — only the adapter-specific eligibility classification, the
    trusted credential/endpoint selection, and the guaranteed single backend
    disposal. Raises the typed application vocabulary: the stable safe
    unsupported-discovery conflict for a non-Cline Connection, the
    established not-attachable conflict for a disabled one, uniform
    not-found for a missing or cross-Workspace Connection,
    ``ExternalOperationFailedError`` with the normalized adapter-typed cause
    for known attachment failures, and ``ExternalOperationUncertainError``
    when the attachment outcome itself is unknown.
    """

    def factory(connection: Connection) -> AbstractContextManager[ProviderModelDiscovery]:
        return _attach_cline_discovery(
            pool,
            connection,
            workspace_id=workspace_id,
            connection_id=connection_id,
            backend_factory=backend_factory,
        )

    return factory


@contextmanager
def _attach_cline_discovery(
    pool: DatabasePool,
    connection: Connection,
    *,
    workspace_id: UUID,
    connection_id: UUID,
    backend_factory: Callable[[], ClineSdkBackend],
) -> Iterator[ProviderModelDiscovery]:
    """Acquire one session-independent ``ClineProviderDiscovery`` lease."""
    with application_span(_SERVICE_TRACER_SCOPE, _DISCOVERY_ATTACH_SPAN_NAME) as span:
        annotate_span(
            span,
            operation=_DISCOVERY_ATTACH_SPAN_NAME,
            workspace_id=str(workspace_id),
            connection_id=str(connection_id),
        )

        # --- Phase 1: the adapter-specific eligibility classification of
        # the caller-resolved Connection (no secret access, no external
        # I/O). A non-Cline Connection is the stable unsupported-discovery
        # conflict — the durable configuration fact this composition owns —
        # and a disabled Connection is the established not-attachable
        # conflict. Both fail closed before any secret access or dial; the
        # Workspace scoping was the calling service's authorization and the
        # credential resolution below re-proves the Workspace-scoped read
        # fail-closed. ---
        if connection.adapter is not AdapterType.CLINE:
            raise ConflictError(DISCOVERY_UNSUPPORTED_MESSAGE)
        if not connection.enabled:
            raise ConflictError("the addressed connection is not an enabled cline connection")

        # --- Phase 2: trusted credential resolution (the #55 boundary's own
        # current read) and the ONE non-secret endpoint selection, so the
        # dialed attachment is mutually current. All Postgres/Vault reads
        # finish before any bridge/SDK network I/O and no transaction is
        # held across attachment. ---
        credential_connection, secret = resolve_connection_runtime_credential(
            pool, workspace_id=workspace_id, connection_id=connection_id
        )
        if credential_connection.adapter is not AdapterType.CLINE:
            # Defensive durable-state invariant: the pre-read validated a
            # Cline Connection; a divergence is never guessed around.
            raise ConflictError("the addressed connection is not an enabled cline connection")
        endpoint = _resolve_selected_endpoint(dict(credential_connection.safe_config))

        # --- Phase 3: the authenticated SDK attachment and the bounded
        # discovery lease under ONE outer ownership: from the moment the
        # backend exists, its disposal is guaranteed exactly once. The
        # backend's own dispose is idempotent and local-only. ---
        backend = backend_factory()
        try:
            try:
                backend.connect(
                    ClineRemoteConfig(
                        endpoint=endpoint,
                        client_identity=OPENORC_CLIENT_IDENTITY,
                        auth_token=secret.secret_value(),
                    )
                )
            except ClineSdkBackendError as error:
                failure = classify_backend_failure(error, operation=_CONNECT_OPERATION)
                if isinstance(failure, AgentRuntimeUncertainOutcomeError):
                    logger.warning(
                        "cline discovery attachment ended with an uncertain outcome; "
                        "local bridge resources are released"
                    )
                    raise ExternalOperationUncertainError(
                        "the outcome of the cline runtime attachment is unknown; "
                        "no discovery read was dispatched and nothing is retried here"
                    ) from failure
                raise ExternalOperationFailedError(
                    "the cline runtime attachment failed before any discovery read"
                ) from failure
            yield ClineProviderDiscovery(backend)
        finally:
            backend.dispose()


def dispatch_cost_limit_interrupt(
    pool: DatabasePool,
    *,
    intent: TaskInterruptIntent,
    external_session_id: str,
) -> None:
    """Dispatch one registered cost-limit Interrupt through a fresh BOUND lease.

    The composition-rooted post-commit Interrupt dispatcher the detached-turn
    observation host (issue #341) binds as its ``cost_limit_interrupt_dispatch``
    seam: strictly after the blocking composition committed, with no database
    transaction open, one short trusted attachment lease for the intent's
    exact admitted Task/role/Connection session acquires the adapter and the
    shared E10b dispatch machinery records the safe outcome on the durable
    intent — exactly like the interactive Owner Abort's post-commit dispatch.
    The adapter's classified outcomes are never interpreted here: a dispatch
    failure is recorded on the durable intent by that machinery.
    """
    with application_span(
        _SERVICE_TRACER_SCOPE, "cline_attachment.dispatch_cost_limit_interrupt"
    ) as span:
        annotate_span(
            span,
            operation="cline_attachment.dispatch_cost_limit_interrupt",
            workspace_id=str(intent.workspace_id),
            task_id=str(intent.task_id),
        )
        with attach_cline_runtime(
            pool,
            workspace_id=intent.workspace_id,
            task_id=intent.task_id,
            role=intent.workflow_role,
            phase=ClineAttachmentPhase.BOUND,
            external_session_id=external_session_id,
        ) as attached:
            task_abort.dispatch_registered_task_interrupt(
                pool,
                attached.adapter,
                intent=intent,
                external_session_id=external_session_id,
            )


def settle_observed_detached_interrupt(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    task_agent_session_id: UUID,
    external_session_id: str,
) -> task_abort.TaskInterruptOutcome | None:
    """Settle one observed detached interruption through a fresh BOUND lease.

    The composition-rooted post-commit Interrupt-settlement seam the
    detached-turn observation host (issue #342) binds as its
    ``interrupt_settlement`` member: strictly after the correlation seam's
    settlement composition committed the durable interrupted-turn
    observation, with no database transaction open across the adapter call.
    One short composed transaction re-derives the annotated unsettled intent
    from durable state — its identity supplies the exact admitted Task/role
    attachment — then the shared E10b settlement machinery releases the
    adapter's D6b guard discipline and records the outcome on the durable
    intent, exactly like the interactive Owner settlement branch. An intent
    that no longer correlates settles nothing and performs no attachment.
    """
    with application_span(
        _SERVICE_TRACER_SCOPE, "cline_attachment.settle_observed_detached_interrupt"
    ) as span:
        annotate_span(
            span,
            operation="cline_attachment.settle_observed_detached_interrupt",
            workspace_id=str(workspace_id),
            task_id=str(task_id),
        )
        with composed_transaction(pool) as transaction_pool:
            intent = task_abort.find_annotated_task_interrupt_observation(
                transaction_pool,
                task_id=task_id,
                task_agent_session_id=task_agent_session_id,
            )
        if intent is None:
            # Nothing durably outstanding for this session: the settlement
            # raced a concurrent completion or no interruption is
            # outstanding — no attachment, no adapter I/O, nothing to settle.
            return None
        with attach_cline_runtime(
            pool,
            workspace_id=workspace_id,
            task_id=task_id,
            role=intent.workflow_role,
            phase=ClineAttachmentPhase.BOUND,
            external_session_id=external_session_id,
        ) as attached:
            return task_abort.settle_annotated_task_interrupt(
                pool,
                attached.adapter,
                task_id=task_id,
                intent=intent,
                external_session_id=external_session_id,
            )


class OwnerAbortInterruptDispatcher:
    """The composition-rooted per-target Owner-Abort Interrupt dispatch seam (#380).

    The public Task-level Owner Abort command (issue #380) composes this
    callable: strictly after the blocking composition committed, with no
    database transaction open, each registered Interrupt intent's dispatch
    acquires one short trusted attachment lease for the intent's exact
    admitted Task/role/Connection session and records the shared E10b
    machinery's safe classified outcome on the durable intent — exactly like
    the cost-policy control's post-commit dispatch. The adapter's classified
    outcomes are never interpreted here: a dispatch failure is recorded on
    the durable intent by that machinery.

    Expected attachment-stage failures are handled within this per-target
    dispatch boundary, never allowed to escape past the committed blocking
    composition: a definitive attachment failure (configuration rejection,
    runtime unavailability, or a binding validation refusal — the Interrupt
    was provably never submitted through this dispatch) records the truthful
    durable non-delivery ``failed``, while an uncertain attachment outcome
    records ``unknown`` — preserving the truth that the runtime state is
    unconfirmable and must never be blindly replayed. Neither classification
    implies settlement, and every remaining registered target is still
    dispatched. Unexpected failures are not attachment-stage expectations and
    remain exceptional.
    """

    def __init__(self, pool: DatabasePool) -> None:
        self._pool = pool

    def __call__(
        self, *, intent: TaskInterruptIntent, external_session_id: str
    ) -> task_abort.TaskInterruptOutcome:
        try:
            with attach_cline_runtime(
                self._pool,
                workspace_id=intent.workspace_id,
                task_id=intent.task_id,
                role=intent.workflow_role,
                phase=ClineAttachmentPhase.BOUND,
                external_session_id=external_session_id,
            ) as attached:
                return task_abort.dispatch_registered_task_interrupt(
                    self._pool,
                    attached.adapter,
                    intent=intent,
                    external_session_id=external_session_id,
                )
        except ExternalOperationUncertainError:
            # An uncertain attachment outcome leaves the runtime state
            # unconfirmable — possibly submitted, provably unaccounted: the
            # truthful classification is ``unknown``, never a known failure
            # and never settlement.
            return task_abort.record_interrupt_dispatch_attachment_failure(
                self._pool, intent=intent, uncertain=True
            )
        except (ExternalOperationFailedError, ConflictError, NotFoundError):
            # A definitive attachment failure happened before any Interrupt
            # could be submitted through this dispatch: the truthful
            # classification is the durable non-delivery ``failed``.
            return task_abort.record_interrupt_dispatch_attachment_failure(
                self._pool, intent=intent, uncertain=False
            )
