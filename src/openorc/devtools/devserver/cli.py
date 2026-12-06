"""Command-line configuration: RunConfig, usage text, and argument parsing."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from openorc.devtools.devserver.errors import HelpRequested, UsageError

# ---------------------------------------------------------------------------
# Command-line configuration
# ---------------------------------------------------------------------------


@dataclass
class RunConfig:
    """Selected surfaces and automation toggles for one devserver run."""

    include_app: bool = True
    include_api: bool = True
    include_worker: bool = True
    # True only when the operator explicitly requested the worker surface
    # (--worker-only); regular execution mode refuses it because a worker is
    # meaningless without queue mode.
    worker_only: bool = False
    auto_valkey: bool = True
    auto_ngrok: bool = True
    auto_supabase: bool = True
    # When set, --testdb mode: run this command against a freshly provisioned
    # disposable Postgres-only local Supabase environment instead of starting
    # the application stack.
    testdb_command: tuple[str, ...] | None = None

    @property
    def foreground_kind(self) -> str | None:
        """The single surface that runs in the foreground (app > api > worker)."""
        if self.include_app:
            return "app"
        if self.include_api:
            return "api"
        if self.include_worker:
            return "worker"
        return None


USAGE = """Usage: ./devserver.sh [options]

Default:
  Start the local OpenOrc manual E2E stack in the configured execution mode
  (OPENORC_EXECUTION_MODE from the environment or .env; default regular):
    - ephemeral native local Supabase environment (current-checkout
      migrations; no Docker daemon, no hosted Supabase account)
    - regular mode (default): local API + local Vue app (foreground); no RQ
      worker and no queue backend are started
    - queue mode: local API + RQ worker + local Redis-compatible queue
      backend using the exact VALKEY_URL you supply (no default is selected)

Options:
  --app-only
      Start only the Vue app.
      Supabase/API/worker/Valkey are not started automatically.

  --api-only
      Start only the API (foreground).
      Supabase is prepared unless --no-supabase is also supplied.

  --worker-only
      Start only the worker (foreground).
      Requires queue execution mode (OPENORC_EXECUTION_MODE=queue).

  --no-worker
      Do not start worker processes.

  --no-valkey
      Do not auto-start or reset the local queue backend.
      Only meaningful in queue mode.

  --no-ngrok
      Do not start ngrok.

  --no-supabase
      Do not provision the local native Supabase environment.
      Useful only when explicitly pointing the stack at another safe
      non-production environment.

  --testdb [-- <command> [args...]]
      Provision a disposable Postgres-only native local Supabase
      environment — the real Supabase database baseline including the Auth
      schema, roles/grants, Vault, and required extensions, with no Auth,
      REST, Studio, Storage, Realtime, pooler, or other application
      services — apply the current checkout's committed migrations (never
      seed data), run every persistence integration suite under
      tests/integration with OPENORC_TEST_DATABASE_URL pointing at the
      local database, and destroy the environment on exit (including
      failure or Ctrl-C).

      Bare --testdb runs the canonical suite:

        ./devserver.sh --testdb

      Supply a command after '--' to run something else instead (any pytest
      selection may be substituted, for example one integration module):

        ./devserver.sh --testdb -- \
          .venv/bin/python -m pytest -o addopts=--strict-markers \
          -m integration tests/integration/test_task_agent_session_persistence.py

      Nothing else starts in this mode: no app, API, worker, queue
      backend, or ngrok. Surface-selection flags (--app-only,
      --api-only, --worker-only, --no-worker, --no-valkey, --no-ngrok,
      --no-supabase) cannot be combined with --testdb. The database URL is
      injected into the child environment only; it is never logged or
      written to files.

  -h, --help
      Show this help.

Notes:
  - One disposable devserver Supabase environment is supported at a time.
    A claim file (.openorc-devserver-supabase.lock) at the repository root
    guards the whole lifecycle; a competing automatic-provisioning run is
    rejected before any provisioning. Runs that bypass automatic Supabase
    provisioning (--no-supabase, --app-only) never touch the claim.
  - If a run crashes or cleanup fails, the claim file (and possibly a
    residual stack) remain: destroy the named stack with
    `supabase stack destroy --stack <name> --yes`, remove the claim file,
    and run again. Residual data is never reused between runs.
  - Normal auto-provisioned runs require no Docker daemon, hosted Supabase
    login, project ref, management access token, linked project, or hosted
    DB credentials. The pinned Supabase CLI downloads its native service
    artifacts into its local cache on first use and reuses them.
  - Native runtime platforms: Apple Silicon macOS and Linux x64/arm64.
  - The production Supabase project must never be used as a development target.
  - In queue mode, a queue server already responding at VALKEY_URL is reused
    and left running on exit; the explicitly selected local DB is still
    flushed for a clean start. Non-local URLs are never flushed or managed,
    and no VALKEY_URL default is ever selected for you.
  - A devserver-started queue server runs redis-server directly with
    persistence disabled and is stopped on exit (never via brew services).
  - API/worker processes run from the repository .venv (uv sync); there is no
    PATH python3 fallback.
  - --testdb provisions only the local database: committed migrations are
    applied, seed data is not, and the integration suite (or the command
    supplied after '--') is the only process started; the built-in suite
    replaces the ordinary pytest marker defaults so integration tests are
    actually selected.
  - Cline is not expected to run this script during normal implementation.
"""


# The canonical persistence integration suite run when --testdb is given
# without an explicit command override (Owner workflow default).
#
# The target is the tests/integration DIRECTORY, not a hard-coded module
# list: the directory is the canonical persistence integration surface, so
# every integration module runs today and future integration modules are
# included automatically.
#
# The repository pytest default (pyproject addopts) excludes
# integration-marked tests so ordinary runs stay DB-free. This command
# replaces that default with strict-markers-only addopts and selects the
# integration marker explicitly, so the built-in suite can never silently
# report "0 selected" due to repository marker defaults.
DEFAULT_TESTDB_COMMAND: tuple[str, ...] = (
    ".venv/bin/python",
    "-m",
    "pytest",
    "-o",
    "addopts=--strict-markers",
    "-m",
    "integration",
    "tests/integration",
)

_TESTDB_INCOMPATIBLE_FLAGS = frozenset(
    {
        "--app-only",
        "--api-only",
        "--worker-only",
        "--no-worker",
        "--no-valkey",
        "--no-ngrok",
        "--no-supabase",
    }
)


def parse_args(argv: Sequence[str]) -> RunConfig:
    """Parse devserver arguments into a RunConfig.

    Raises HelpRequested for -h/--help and UsageError for unknown options.
    """
    config = RunConfig()
    arguments = list(argv)
    index = 0
    while index < len(arguments):
        arg = arguments[index]
        index += 1
        if arg == "--testdb":
            config.testdb_command = _parse_testdb_command(config, arguments[index:])
            return config
        elif arg == "--app-only":
            config.include_app = True
            config.include_api = False
            config.include_worker = False
            config.auto_valkey = False
            config.auto_ngrok = False
            config.auto_supabase = False
        elif arg == "--api-only":
            config.include_app = False
            config.include_api = True
            config.include_worker = False
            config.auto_valkey = False
        elif arg == "--worker-only":
            config.include_app = False
            config.include_api = False
            config.include_worker = True
            config.worker_only = True
            config.auto_ngrok = False
        elif arg == "--no-worker":
            config.include_worker = False
        elif arg == "--no-valkey":
            config.auto_valkey = False
        elif arg == "--no-ngrok":
            config.auto_ngrok = False
        elif arg == "--no-supabase":
            config.auto_supabase = False
        elif arg == "--keep-supabase":
            raise UsageError(
                "--keep-supabase is not supported: the local native Supabase "
                "environment is disposable and retention is rejected before "
                "provisioning (one disposable devserver environment is supported "
                "at a time)."
            )
        elif arg in {"-h", "--help"}:
            raise HelpRequested
        else:
            raise UsageError(f"Unknown parameter: {arg}")
    return config


def _parse_testdb_command(config: RunConfig, rest: Sequence[str]) -> tuple[str, ...]:
    """Parse everything after --testdb: options up to '--', then the command.

    '--' terminates option parsing; every argument after it belongs to the
    child command and is never interpreted by the devserver. A missing or
    empty override means the canonical integration suite runs.
    """
    remaining = list(rest)
    while remaining:
        arg = remaining.pop(0)
        if arg == "--":
            if not remaining:
                return DEFAULT_TESTDB_COMMAND
            return tuple(remaining)
        if arg in {"-h", "--help"}:
            raise HelpRequested
        if arg == "--keep-supabase":
            raise UsageError(
                "--keep-supabase is not supported with --testdb: the local native "
                "Supabase environment is disposable and retention is rejected before "
                "provisioning."
            )
        elif arg in _TESTDB_INCOMPATIBLE_FLAGS:
            raise UsageError(f"{arg} cannot be combined with --testdb.")
        elif arg.startswith("-"):
            raise UsageError(f"Unknown parameter: {arg}")
        else:
            raise UsageError(
                f"Expected '--' before the testdb command; got {arg!r}. "
                "Use: --testdb -- <command> [args...]"
            )
    return DEFAULT_TESTDB_COMMAND
