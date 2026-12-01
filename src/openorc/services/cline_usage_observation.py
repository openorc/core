"""Best-effort per-session usage observation and cost evaluation (issue #240).

The small reusable per-session seam that wires a live usage signal into the
cost-accounting service. It is deliberately not a workflow authority and not
a scheduler: no timer, no parallel polling engine, no unbounded callback
threads, and no per-event database writes.

- One evaluation engine (:class:`SessionCostEvaluationDriver`) owns the
  per-session single-flight evaluation mechanics for one exact bound
  Task/role/Connection session identity, parameterized by three trusted
  caller seams: the cumulative aggregate usage reading, the eligible
  autonomous operation's durable detached-turn receipt identity sampled
  per evaluation, and the post-commit Interrupt dispatch. The lease-attached
  observer (:class:`SessionUsageCostObserver`) and the detached-turn
  observation host (issue #341) compose the same engine with their own
  seams — the evaluation order, coalescing, and best-effort containment
  are identical everywhere, and every cost/budget decision stays in
  ``task_cost_accounting`` and the shared E10b machinery. The synchronous
  attachment observer supplies no eligibility seam (issue #444): its
  evaluations checkpoint accounting coverage only, and enforcement waits
  for the consolidated seam (issue #446). The engine also owns the explicit
  checkpoint-only terminal evaluation mode (``run_terminal_checkpoint``,
  issue #445): the deliberate terminal-turn accounting boundary that
  bypasses the coalescing engine and never consults the operation
  eligibility seam at all.
- Live usage signals only REQUEST a cumulative re-read: the driver coalesces
  bursts through per-session single-flight evaluation — at most one
  evaluation runs at a time, arrivals during an evaluation collapse into one
  trailing re-run, the exit decision and the evaluator slot reset are one
  atomic critical section so a notification can never be dropped in the
  handoff interval, and coalesced callbacks never flood the database (the
  high-water checkpoint makes repeated equal readings no-op writes).
- The cumulative usage read is SDK I/O and happens with NO database
  transaction open; only its typed aggregate value is handed to
  ``openorc.services.task_cost_accounting.observe_session_usage``, which
  opens its own fresh short transaction. The eligible operation's durable
  receipt identity is sampled AFTER the reading and immediately before the
  service call. Only the runtime's session-wide ``aggregate_usage`` scope
  is a cost source: the root/lead-agent ``usage`` scope is never added to
  it and never substituted for a missing aggregate — a root-only reading is
  unknown, never the Task-session aggregate.
- Every evaluation is best-effort: an unavailable reading, a failed
  attestation, or a foreign/stale observation never fails the workflow
  interaction, never retries, and never fabricates a decision. A composed
  cost-limit block's interrupt dispatches are handled post-commit through
  the caller's dispatch seam (the shared E10b machinery), exactly like the
  interactive Owner Abort's.
- Evaluators are constructed only over a durably bound session identity
  resolved by trusted composition code; the identity tuple is re-proven by
  the exact-scope checkpoint on every evaluation.
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable
from decimal import Decimal
from uuid import UUID

from openorc.adapters.cline import (
    ClineActivityKind,
    ClineActivityObservation,
    ClineActivitySnapshot,
    ClineAdapter,
    Subscription,
    aggregate_usage_cost_usd,
)
from openorc.domain.intents import TaskInterruptIntent
from openorc.persistence.pool import DatabasePool
from openorc.services import task_abort, task_cost_accounting

__all__ = [
    "SessionCostEvaluationDriver",
    "SessionUsageCostObserver",
    "aggregate_snapshot_cost_usd",
]

logger = logging.getLogger(__name__)

#: The trusted post-commit Interrupt dispatch seam: one registered exact-session
#: Interrupt intent, dispatched strictly after the blocking composition committed
#: with no database transaction open. The lease-attached observer binds the
#: shared E10b dispatch machinery over its own adapter; the detached-turn
#: observation host binds the composition-rooted dispatcher its process
#: composed.
InterruptDispatch = Callable[[TaskInterruptIntent, str], None]


def aggregate_snapshot_cost_usd(snapshot: ClineActivitySnapshot) -> Decimal | None:
    """Extract the aggregate USD total from one typed activity snapshot.

    ONLY the runtime's session-wide ``aggregate_usage`` scope is a cost
    source: the root/lead-agent ``usage`` scope is never added to it and
    never substituted for a missing aggregate — an absent scope or reading
    is unknown (``None``), and a malformed, non-numeric, or non-finite
    value is unusable rather than invented. The returned value is an exact
    decimal, never a binary float. The conversion itself is the pinned
    integration's own interpretation
    (:func:`openorc.adapters.cline.aggregate_usage_cost_usd`).
    """
    return aggregate_usage_cost_usd(snapshot.aggregate_usage)


class SessionCostEvaluationDriver:
    """The best-effort cumulative cost-evaluation engine of one exact session.

    Extracted from the lease-attached usage observer so the detached-turn
    observation host (issue #341) drives the identical evaluation from the
    process-resident observation lifetime while the dispatch worker is gone.
    The driver owns ONLY the evaluation mechanics — the single-flight
    coalescing, the sampling order (cumulative reading, then the eligible
    observing operation's durable receipt identity immediately before the
    service call), and the best-effort containment. It decides nothing
    about workflow meaning: the cost rule lives in ``task_cost_accounting``
    and the block composition in the shared E10b machinery.

    ``read_cumulative_usage`` returns the sanitized cumulative aggregate
    value (``None`` is unknown truth) and may raise — the evaluation is
    contained best-effort. ``eligible_operation_receipt_id`` returns the
    observing session's exact current, admitted and positively
    start-correlated autonomous operation's durable detached-turn receipt
    identity (``None`` when no such operation is proven); any failure
    degrades to ``None`` — enforcement is never attempted on unavailable
    evidence (issue #444). ``dispatch_interrupt`` handles one composed
    block's post-commit Interrupt dispatches.
    """

    def __init__(
        self,
        pool: DatabasePool,
        *,
        workspace_id: UUID,
        task_id: UUID,
        task_agent_session_id: UUID,
        connection_id: UUID,
        read_cumulative_usage: Callable[[], Decimal | None],
        dispatch_interrupt: InterruptDispatch,
        eligible_operation_receipt_id: Callable[[], UUID | None] | None = None,
    ) -> None:
        if not isinstance(workspace_id, UUID):
            raise ValueError("workspace_id must be a UUID")
        if not isinstance(task_id, UUID):
            raise ValueError("task_id must be a UUID")
        if not isinstance(task_agent_session_id, UUID):
            raise ValueError("task_agent_session_id must be a UUID")
        if not isinstance(connection_id, UUID):
            raise ValueError("connection_id must be a UUID")
        if not callable(read_cumulative_usage):
            raise ValueError("read_cumulative_usage must be callable")
        if not callable(dispatch_interrupt):
            raise ValueError("dispatch_interrupt must be callable")
        if eligible_operation_receipt_id is not None and not callable(
            eligible_operation_receipt_id
        ):
            raise ValueError("eligible_operation_receipt_id must be callable or None")
        self._pool = pool
        self._workspace_id = workspace_id
        self._task_id = task_id
        self._task_agent_session_id = task_agent_session_id
        self._connection_id = connection_id
        self._read_cumulative_usage = read_cumulative_usage
        self._eligible_operation_receipt_id = eligible_operation_receipt_id
        self._dispatch_interrupt = dispatch_interrupt
        # Per-session single-flight coalescing state. The lock guards the
        # flags only — never a database transaction and never an SDK call.
        self._lock = threading.Lock()
        self._closed = False
        self._in_evaluation = False
        self._pending = False

    def request_evaluation(self) -> None:
        """Request one coalesced cumulative evaluation (best-effort, never raises)."""
        with self._lock:
            if self._closed or self._in_evaluation:
                self._pending = True
                return
            self._in_evaluation = True
        try:
            while True:
                self._run_evaluation()
                with self._lock:
                    # The exit decision and the in-evaluation reset are ONE
                    # atomic critical section: a notification that arrives
                    # while an evaluation is running is either consumed by
                    # this evaluator's trailing re-run or handled by a newly
                    # admitted evaluator that sees the reset flag — it can
                    # never be dropped in a handoff interval between the two.
                    if self._closed or not self._pending:
                        self._in_evaluation = False
                        return
                    self._pending = False
        except BaseException:
            # A truly unexpected escape must not leave this session's
            # observation permanently stalled: release the evaluator slot
            # and re-raise. Notifications that arrived during the dying
            # evaluation keep their pending flag and are consumed by the
            # next admitted evaluator. The normal exit path above already
            # reset the flag atomically, so this handler never races it.
            with self._lock:
                self._in_evaluation = False
            raise

    def dispose(self) -> None:
        """Stop further evaluations; idempotent. Disposal implies no workflow decision."""
        with self._lock:
            self._closed = True

    def run_terminal_checkpoint(self) -> None:
        """Run one explicit checkpoint-only terminal cost evaluation (issue #445).

        The deliberate terminal-turn accounting boundary, distinct from the
        live usage-triggered evaluation: one bounded cumulative usage read
        (SDK I/O with no database transaction open) and one
        ``observe_session_usage`` call that UNCONDITIONALLY supplies no
        observing-operation eligibility evidence. Terminal accounting is
        checkpoint-only and never a cost-limit enforcement trigger —
        independently of any successor operation's positively attributed
        start on a renewed observation, whose live eligibility this mode
        never consults.

        The evaluation deliberately bypasses the single-flight coalescing
        engine: it is an explicit accounting action that must never be
        collapsed into an in-flight usage evaluation and never be discarded
        by the ``_pending``/``_closed`` handoff before the observation is
        released. The disposal check under the lock guards only the
        liveness read — never a database transaction and never an SDK call
        — so a disposed observation skips the attempt honestly. A terminal
        checkpoint may overlap an in-flight usage evaluation: both are short
        composed transactions over the same checkpoint service with the
        same lock ordering, and the cumulative high-water semantics make
        either outcome idempotent.

        Best-effort containment throughout: an unavailable reading or a
        failed checkpoint is logged and contained — it never raises and
        never affects the caller's settlement, cleanup, or continuation. A
        checkpoint-only evaluation composes no block and therefore no
        interrupt dispatches; the shared dispatch handler is still invoked
        so no composed dispatch could ever be silently dropped.
        """
        with self._lock:
            if self._closed:
                return
        try:
            aggregate_total_cost = self._read_cumulative_usage()
        except Exception as error:  # noqa: BLE001 - best-effort reading
            logger.warning(
                "the terminal cumulative usage reading failed (%s) for task session %s",
                type(error).__name__,
                self._task_agent_session_id,
            )
            return
        try:
            observation = task_cost_accounting.observe_session_usage(
                self._pool,
                workspace_id=self._workspace_id,
                task_id=self._task_id,
                task_agent_session_id=self._task_agent_session_id,
                connection_id=self._connection_id,
                aggregate_total_cost=aggregate_total_cost,
                eligible_operation_receipt_id=None,
            )
        except Exception as error:  # noqa: BLE001 - best-effort boundary
            logger.warning(
                "the terminal usage cost checkpoint failed (%s) for task session %s",
                type(error).__name__,
                self._task_agent_session_id,
            )
            return
        self._handle_dispatches(observation)

    def _run_evaluation(self) -> None:
        # The cumulative usage read is SDK I/O with no database transaction
        # open; only its typed aggregate value crosses into the service's
        # own fresh short transaction.
        try:
            aggregate_total_cost = self._read_cumulative_usage()
        except Exception as error:  # noqa: BLE001 - best-effort reading
            logger.warning(
                "the cumulative usage reading failed (%s) for task session %s",
                type(error).__name__,
                self._task_agent_session_id,
            )
            return
        # The eligible observing operation's durable receipt identity
        # (issue #291, as amended by issue #444): sampled AFTER the usage
        # read and immediately before the service call, from the caller's
        # trusted eligibility seam. A turn that completed between the usage
        # signal and this moment reads ineligible — the crossing then
        # checkpoints without blocking, deferring enforcement to the next
        # active autonomous turn. A seam failure or an absent seam degrades
        # to None: enforcement is never attempted on unavailable or
        # unproven evidence.
        if self._eligible_operation_receipt_id is None:
            eligible_operation_receipt_id: UUID | None = None
        else:
            try:
                eligible_operation_receipt_id = self._eligible_operation_receipt_id()
            except Exception as error:  # noqa: BLE001 - best-effort eligibility
                logger.warning(
                    "the observing-operation eligibility read failed (%s) for task session %s",
                    type(error).__name__,
                    self._task_agent_session_id,
                )
                eligible_operation_receipt_id = None
        try:
            observation = task_cost_accounting.observe_session_usage(
                self._pool,
                workspace_id=self._workspace_id,
                task_id=self._task_id,
                task_agent_session_id=self._task_agent_session_id,
                connection_id=self._connection_id,
                aggregate_total_cost=aggregate_total_cost,
                eligible_operation_receipt_id=eligible_operation_receipt_id,
            )
        except Exception as error:  # noqa: BLE001 - best-effort boundary
            # A transient persistence failure, an account-operational
            # refusal, or any other service error is contained here: the
            # live observation stays best-effort and never disrupts the
            # workflow interaction through the caller's subscribed
            # listener. Only the safe exception type name is logged — never
            # arbitrary exception text. Direct application-service callers
            # keep their typed errors untouched; this boundary is the
            # driver's alone.
            logger.warning(
                "the usage cost observation failed (%s) for task session %s",
                type(error).__name__,
                self._task_agent_session_id,
            )
            return
        self._handle_dispatches(observation)

    def _handle_dispatches(self, observation: task_cost_accounting.SessionCostObservation) -> None:
        # Post-commit interrupt dispatch through the caller's trusted seam
        # (the shared E10b machinery), exactly like the interactive Owner
        # Abort. A dispatch failure is recorded on the durable intent by
        # that machinery; an unexpected error stays a best-effort
        # observation and never fails the workflow interaction — the
        # durable intent is the truth.
        for intent, external_session_id in observation.interrupt_dispatches:
            try:
                self._dispatch_interrupt(intent, external_session_id)
            except Exception as error:  # noqa: BLE001 - best-effort boundary
                logger.warning(
                    "cost-limit interrupt dispatch ended unexpectedly (%s) for task session %s",
                    type(error).__name__,
                    self._task_agent_session_id,
                )


class SessionUsageCostObserver:
    """Best-effort usage observation over one exact attached Task/role session.

    The caller resolves the durable binding identity (trusted composition
    or an established session workflow) and owns the observer's lifecycle:
    ``start`` subscribes, ``dispose`` unsubscribes. Every evaluation goes
    through the shared :class:`SessionCostEvaluationDriver` — composed here
    over this attachment's snapshot read and the shared E10b dispatch
    machinery — and the cost-accounting service; the observer itself decides
    nothing about workflow meaning. The observer supplies no
    observing-operation eligibility seam (issue #444): its evaluations
    checkpoint accounting coverage only and never attempt enforcement — the
    synchronous attachment seam has no durable observing-operation evidence
    of its own, and enforcement waits for the consolidated seam (issue
    #446).
    """

    def __init__(
        self,
        pool: DatabasePool,
        cline_adapter: ClineAdapter,
        *,
        workspace_id: UUID,
        task_id: UUID,
        task_agent_session_id: UUID,
        connection_id: UUID,
        external_session_id: str,
    ) -> None:
        if not isinstance(workspace_id, UUID):
            raise ValueError("workspace_id must be a UUID")
        if not isinstance(task_id, UUID):
            raise ValueError("task_id must be a UUID")
        if not isinstance(task_agent_session_id, UUID):
            raise ValueError("task_agent_session_id must be a UUID")
        if not isinstance(connection_id, UUID):
            raise ValueError("connection_id must be a UUID")
        if not isinstance(external_session_id, str) or not external_session_id.strip():
            raise ValueError("external_session_id must be a non-empty string")
        self._pool = pool
        self._cline_adapter = cline_adapter
        self._external_session_id = external_session_id
        # The shared evaluation engine over this attachment's trusted seams:
        # the snapshot read (SDK I/O, no transaction open) and the shared
        # E10b dispatch machinery bound to the same adapter. No
        # observing-operation eligibility seam: this synchronous attachment
        # evaluation is checkpoint-only (issue #444).
        self._driver = SessionCostEvaluationDriver(
            pool,
            workspace_id=workspace_id,
            task_id=task_id,
            task_agent_session_id=task_agent_session_id,
            connection_id=connection_id,
            read_cumulative_usage=self._read_snapshot_cost,
            dispatch_interrupt=self._dispatch_interrupt,
        )
        # The subscription guard. The lock guards the subscription handle
        # only — never a database transaction and never an SDK call.
        self._lock = threading.Lock()
        self._subscription: Subscription | None = None

    def _read_snapshot_cost(self) -> Decimal | None:
        return aggregate_snapshot_cost_usd(
            self._cline_adapter.read_activity_snapshot(self._external_session_id)
        )

    def _dispatch_interrupt(self, intent: TaskInterruptIntent, external_session_id: str) -> None:
        task_abort.dispatch_registered_task_interrupt(
            self._pool,
            self._cline_adapter,
            intent=intent,
            external_session_id=external_session_id,
        )

    def start(self) -> None:
        """Subscribe the live ``USAGE_OBSERVED`` listener (idempotent while active)."""
        with self._lock:
            if self._subscription is not None:
                return
            self._subscription = self._cline_adapter.subscribe_activity(
                self._external_session_id, self._on_observation
            )

    def dispose(self) -> None:
        """Unsubscribe idempotently; disposal never implies a workflow decision."""
        with self._lock:
            if self._subscription is not None:
                self._subscription.unsubscribe()
                self._subscription = None
        self._driver.dispose()

    def observe_now(self) -> None:
        """Run one cumulative checkpoint at a natural interaction/lease boundary.

        The same best-effort evaluation the live listener requests, invoked
        explicitly so workflow operations can checkpoint at session/lease
        boundaries without any timer or polling engine. Never raises to the
        workflow caller.
        """
        self._driver.request_evaluation()

    def _on_observation(self, observation: ClineActivityObservation) -> None:
        # Only usage observations request a cumulative re-read; every other
        # activity kind is projection material, not a cost signal.
        if observation.kind is not ClineActivityKind.USAGE_OBSERVED:
            return
        self._driver.request_evaluation()
