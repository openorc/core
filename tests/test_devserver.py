"""Focused deterministic coverage for the Python devserver orchestrator.

The orchestration (openorc.devtools.devserver) is exercised through injected
Python-level fakes — a fake process runner, fake child processes, a fake
queue client, and a recording logger — never through fake executable trees.

The wrapper contract (repo-root resolution, .venv requirement, argument
passthrough) is covered by direct invocations of scripts/devserver.sh, and
the real subprocess supervision primitives (session isolation, process-group
signals, reaping) by a small number of real-subprocess tests.

The real Owner-run manual E2E remains authoritative for live interaction
(native Supabase stacks, Ctrl-C against the real stack, Vite/API/worker startup).
"""

from __future__ import annotations

import json
import os
import shutil
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest

from openorc.devtools.devserver import (
    CLAIM_FILE_NAME,
    DEFAULT_TESTDB_COMMAND,
    NGROK_LOG_PATH,
    STACK_NAME_PREFIX,
    Devserver,
    DevserverError,
    HelpRequested,
    NativeSupabaseManager,
    ProcessSupervisor,
    RunConfig,
    RunResult,
    SubprocessRunner,
    UsageError,
    is_local_valkey_url,
    load_env_file,
    parse_args,
    parse_stack_start_output,
    redact_url,
    resolve_execution_mode,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
WRAPPER_PATH = REPO_ROOT / "scripts" / "devserver.sh"
MIGRATIONS_TOOL_PATH = REPO_ROOT / "scripts" / "supabase-apply-migrations.sh"
PIN_VERSION = (REPO_ROOT / "supabase" / "cli-version").read_text(encoding="utf-8").strip()

# The developer-supplied queue URL every queue-mode harness run uses (issue
# #86: the devserver selects no VALKEY_URL default, so tests supply one
# explicitly — a local /2 URL keeps working when a developer provides it).
QUEUE_MODE_VALKEY_URL = "redis://127.0.0.1:6379/2"

NATIVE_API_URL = "http://127.0.0.1:54321"
NATIVE_DB_URL = "postgresql://postgres:localdbsecret@127.0.0.1:54322/postgres"
FOREIGN_HOST_DB_URL = "postgresql://postgres:localdbsecret@10.1.2.3:54322/postgres"
PUBLISHABLE_KEY = "sb_publishable_test-key"
DEFAULT_SECRET_KEY = "sb_secret_test-key"

# The normal-mode service exclusions (everything except Postgres + Auth +
# the shared API gateway) and the Postgres-only --testdb exclusions, as
# joined by the manager into the single --exclude value.
NORMAL_EXCLUSIONS = "realtime,storage,functions,studio,mail,analytics,pooler"
TESTDB_EXCLUSIONS = NORMAL_EXCLUSIONS + ",rest,auth"


# ---------------------------------------------------------------------------
# Fakes
# ---------------------------------------------------------------------------

Event = tuple[str, str, Any]


@dataclass
class RecordingLogger:
    entries: list[tuple[str, str]] = field(default_factory=list)

    def log(self, message: str) -> None:
        self.entries.append(("log", message))

    def warn(self, message: str) -> None:
        self.entries.append(("warn", message))

    def error(self, message: str) -> None:
        self.entries.append(("error", message))

    def text(self) -> str:
        return "\n".join(message for _, message in self.entries)

    def messages_of(self, level: str) -> list[str]:
        return [message for level_, message in self.entries if level_ == level]


@dataclass
class FakeChild:
    label: str
    pid: int
    events: list[Event]
    exit_after_polls: int | None = None
    exit_code: int = 0
    die_on_signals: int = 1
    dead: bool = False
    fail_wait: bool = False
    signals: list[int] = field(default_factory=list)
    waited: bool = False
    wait_timeout: float | None = None
    poll_count: int = field(default=0, init=False)

    def poll(self) -> int | None:
        self.poll_count += 1
        if self.dead:
            return 1
        if len(self.signals) >= self.die_on_signals:
            return self.exit_code
        if self.exit_after_polls is not None and self.poll_count > self.exit_after_polls:
            return self.exit_code
        return None

    def wait(self, timeout: float | None = None) -> int:
        if self.fail_wait:
            raise RuntimeError(f"simulated reap failure for {self.label}")
        self.waited = True
        self.wait_timeout = timeout
        self.events.append(("wait", self.label, "wait"))
        return self.exit_code

    def signal(self, signum: int) -> None:
        self.signals.append(signum)
        self.events.append(("signal", self.label, signum))


@dataclass
class RunCall:
    argv: tuple[str, ...]
    env: dict[str, str] | None
    cwd: Path | None
    capture: bool


@dataclass
class SpawnCall:
    label: str
    argv: tuple[str, ...]
    env: dict[str, str] | None
    cwd: Path | None
    log_path: Path | None
    inherit_stdin: bool


class FakeRunner:
    """ProcessRunner double scripting run results by exact/prefix argv."""

    def __init__(self, events: list[Event]) -> None:
        self.events = events
        self.run_calls: list[RunCall] = []
        self.spawn_calls: list[SpawnCall] = []
        self.run_results: dict[tuple[str, ...], RunResult] = {}
        # Static prefix results; a callable entry receives the recorded
        # RunCall and returns the RunResult, scripting outcomes for argv
        # containing dynamic values (per-invocation stack names).
        self.run_prefix_results: list[
            tuple[tuple[str, ...], RunResult | Callable[[RunCall], RunResult]]
        ] = []
        # One-shot FIFO results consumed in call order before the static
        # results; lets tests script differing outcomes for identical argv.
        self.run_once_results: dict[tuple[str, ...], list[RunResult]] = {}
        # One-shot FIFO prefix results consumed in call order before the
        # static prefix results; lets tests script differing outcomes for
        # argv containing dynamic values (per-invocation stack names).
        self.run_once_prefix_results: list[
            tuple[tuple[str, ...], RunResult | Callable[[RunCall], RunResult]]
        ] = []
        self.default_result = RunResult(returncode=0, stdout="", stderr="")
        self.spawn_children: dict[str, FakeChild] = {}
        self.default_child_exit_after_polls: int | None = None
        self.default_child_exit_code: int = 0
        self._next_pid = 4000

    def calls_with_prefix(self, prefix: tuple[str, ...]) -> list[RunCall]:
        return [call for call in self.run_calls if call.argv[: len(prefix)] == prefix]

    @property
    def start_calls(self) -> list[RunCall]:
        return self.calls_with_prefix(("supabase", "stack", "start"))

    @property
    def destroy_calls(self) -> list[RunCall]:
        return self.calls_with_prefix(("supabase", "stack", "destroy"))

    @property
    def push_calls(self) -> list[RunCall]:
        return self.calls_with_prefix(("supabase", "db", "push"))

    def run(
        self,
        argv: Any,
        *,
        env: Any = None,
        cwd: Any = None,
        capture: bool = True,
    ) -> RunResult:
        call = RunCall(
            argv=tuple(argv),
            env=dict(env) if env is not None else None,
            cwd=cwd,
            capture=capture,
        )
        self.run_calls.append(call)
        self.events.append(("run", " ".join(str(part) for part in argv[:3]), "run"))
        key = tuple(argv)
        once = self.run_once_results.get(key)
        if once:
            return once.pop(0)
        for prefix, result in list(self.run_once_prefix_results):
            if key[: len(prefix)] == prefix:
                self.run_once_prefix_results.remove((prefix, result))
                return result(call) if callable(result) else result
        if key in self.run_results:
            return self.run_results[key]
        for prefix, result in self.run_prefix_results:
            if key[: len(prefix)] == prefix:
                return result(call) if callable(result) else result
        return self.default_result

    def spawn(
        self,
        label: str,
        argv: Any,
        *,
        env: Any = None,
        cwd: Any = None,
        log_path: Any = None,
        inherit_stdin: bool = False,
    ) -> FakeChild:
        self.spawn_calls.append(
            SpawnCall(
                label=label,
                argv=tuple(argv),
                env=dict(env) if env is not None else None,
                cwd=cwd,
                log_path=log_path,
                inherit_stdin=inherit_stdin,
            )
        )
        self.events.append(("spawn", label, "spawn"))
        child = self.spawn_children.pop(label, None)
        if child is None:
            # Only foreground children (spawned with inherit_stdin=True) exit
            # on their own; background/owned children stay alive so supervision
            # and the queue ownership guard observe healthy processes.
            child = FakeChild(
                label=label,
                pid=self._next_pid,
                events=self.events,
                exit_after_polls=self.default_child_exit_after_polls if inherit_stdin else None,
                exit_code=self.default_child_exit_code,
            )
            self._next_pid += 1
        return child


class FakeQueueClient:
    """QueueClient double with scripted readiness and flush recording."""

    def __init__(self, *, responding: bool = True, respond_after_pings: int | None = None) -> None:
        self.responding = responding
        self.respond_after_pings = respond_after_pings
        self.ping_count = 0
        self.flushes = 0
        self.urls: list[str] = []

    def ping(self) -> bool:
        self.ping_count += 1
        if not self.responding:
            if self.respond_after_pings is not None and self.ping_count >= self.respond_after_pings:
                self.responding = True
            else:
                raise RuntimeError("connection refused")
        return True

    def flushdb(self) -> None:
        self.flushes += 1


# ---------------------------------------------------------------------------
# Harness
# ---------------------------------------------------------------------------


def stack_start_output(
    *,
    api_url: str = NATIVE_API_URL,
    db_url: str | None = None,
    db_port: int = 54322,
    runtime: str = "native",
    address: str = "127.0.0.1",
    publishable: str | None = PUBLISHABLE_KEY,
    secret: str | None = DEFAULT_SECRET_KEY,
    postgres_only: bool = False,
) -> str:
    """Machine-readable `supabase stack start --output-format json` payload.

    The Postgres-only variant mirrors the pinned CLI contract: disabled
    application services publish no URLs or API keys, so only the database
    connection facts and endpoint appear.
    """
    if db_url is None:
        db_url = f"postgresql://postgres:localdbsecret@{address}:{db_port}/postgres"
    endpoints: dict[str, dict[str, object]] = {
        "database.sql": {
            "protocol": "tcp",
            "address": address,
            "port": db_port,
            "url": f"tcp://{address}:{db_port}",
        }
    }
    env_map: dict[str, str] = {"DB_URL": db_url}
    if not postgres_only:
        env_map["API_URL"] = api_url
        if publishable is not None:
            env_map["PUBLISHABLE_KEY"] = publishable
        if secret is not None:
            env_map["SECRET_KEY"] = secret
        endpoints["api.gateway"] = {
            "protocol": "http",
            "address": address,
            "port": 54321,
            "url": f"http://{address}:54321",
        }
    return json.dumps(
        {
            "id": "0123456789abcdef",
            "runtime": runtime,
            "endpoints": endpoints,
            "lazy_services": [],
            "env": env_map,
            "message": "",
        }
    )


@dataclass
class Harness:
    devserver: Devserver
    runner: FakeRunner
    queue: FakeQueueClient
    log: RecordingLogger
    events: list[Event]
    root: Path
    env: dict[str, str]
    queue_factory_urls: list[str]

    def spawn_labels(self) -> list[str]:
        return [call.label for call in self.runner.spawn_calls]

    def signal_labels(self) -> list[str]:
        return [event[1] for event in self.events if event[0] == "signal"]


def make_harness(
    tmp_path: Path,
    config: RunConfig | None = None,
    *,
    root: Path | None = None,
    env: dict[str, str | None] | None = None,
    seed_sql: bool = False,
    stack_list_output: str = "[]",
    stack_list_returncode: int = 0,
    start_output: str | None = None,
    start_returncode: int = 0,
    start_stderr: str = "",
    migration_probe_failures: int = 0,
    push_returncode: int = 0,
    destroy_returncode: int = 0,
    queue_responding: bool = False,
    queue_respond_after_pings: int | None = 2,
    foreground_exit_after_polls: int | None = 3,
    foreground_exit_code: int = 0,
    command_resolver: Callable[[str], str | None] | None = None,
) -> Harness:
    repo_root = root if root is not None else tmp_path / "repo"
    (repo_root / "supabase").mkdir(parents=True)
    (repo_root / "scripts").mkdir()
    (repo_root / "supabase" / "cli-version").write_text(PIN_VERSION + "\n", encoding="utf-8")
    (repo_root / ".venv" / "bin").mkdir(parents=True)
    (repo_root / ".venv" / "bin" / "python").write_text("#!/bin/sh\n", encoding="utf-8")
    (repo_root / ".venv" / "bin" / "python").chmod(0o755)
    if seed_sql:
        (repo_root / "supabase" / "seed.sql").write_text("select 1;\n", encoding="utf-8")

    events: list[Event] = []
    runner = FakeRunner(events)
    runner.default_child_exit_after_polls = foreground_exit_after_polls
    runner.default_child_exit_code = foreground_exit_code
    runner.run_results[("supabase", "--version")] = RunResult(0, PIN_VERSION + "\n", "")
    runner.run_prefix_results.extend(
        [
            (
                ("supabase", "stack", "list"),
                RunResult(stack_list_returncode, stack_list_output, "stub: stack list failed"),
            ),
            (
                ("supabase", "stack", "status"),
                RunResult(1, "", "stub: stack not registered"),
            ),
            (
                ("supabase", "stack", "start"),
                RunResult(
                    start_returncode,
                    start_output if start_output is not None else stack_start_output(),
                    start_stderr,
                ),
            ),
            # Bounded readiness probe: scripted failures first (they are
            # consumed in list order), then the default success.
            *[
                (("supabase", "migration", "list"), RunResult(1, "", "database not answering"))
                for _ in range(migration_probe_failures)
            ],
            (("supabase", "migration", "list"), RunResult(0, "", "")),
            (
                ("supabase", "db", "push"),
                RunResult(push_returncode, "", "stub: db push failed"),
            ),
            (
                ("supabase", "stack", "destroy"),
                RunResult(destroy_returncode, "", "stub: stack destroy failed"),
            ),
        ]
    )

    queue = FakeQueueClient(
        responding=queue_responding, respond_after_pings=queue_respond_after_pings
    )
    queue_factory_urls: list[str] = []
    log = RecordingLogger()

    run_config = config if config is not None else RunConfig()
    run_env = {
        # Queue-mode harness default: the existing lifecycle tests exercise
        # the RQ worker/queue-backend path with an explicitly supplied URL.
        "OPENORC_EXECUTION_MODE": "queue",
        "VALKEY_URL": QUEUE_MODE_VALKEY_URL,
    }
    if env:
        for key, value in env.items():
            if value is None:
                run_env.pop(key, None)
            else:
                run_env[key] = value

    def queue_factory(url: str) -> FakeQueueClient:
        queue_factory_urls.append(url)
        return queue

    def default_command_resolver(name: str) -> str | None:
        return f"/fake/bin/{name}"

    devserver = Devserver(
        config=run_config,
        root=repo_root,
        env=run_env,
        runner=runner,
        log=log,
        queue_client_factory=queue_factory,
        sleep=lambda seconds: None,
        tmp_root=tmp_path / "tmp",
        stop_term_timeout_seconds=0.3,
        command_resolver=(
            command_resolver if command_resolver is not None else default_command_resolver
        ),
    )
    return Harness(
        devserver=devserver,
        runner=runner,
        queue=queue,
        log=log,
        events=events,
        root=repo_root,
        env=run_env,
        queue_factory_urls=queue_factory_urls,
    )


# ---------------------------------------------------------------------------
# Wrapper contract
# ---------------------------------------------------------------------------


def _stripped_env() -> dict[str, str]:
    prefixes = ("OPENORC_", "SUPABASE_", "VALKEY_", "VITE_", "NGROK_", "LOCAL_")
    return {key: value for key, value in os.environ.items() if not key.startswith(prefixes)}


def test_bash_n_passes_for_devserver_wrapper_and_migrations_tool() -> None:
    for script in (WRAPPER_PATH, MIGRATIONS_TOOL_PATH):
        result = subprocess.run(
            ["bash", "-n", str(script)], capture_output=True, text=True, check=False
        )
        assert result.returncode == 0, result.stderr


def test_wrapper_fails_closed_without_venv_with_setup_hint(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    (repo / "scripts").mkdir(parents=True)
    shutil.copy(WRAPPER_PATH, repo / "scripts" / "devserver.sh")
    result = subprocess.run(
        ["bash", str(repo / "scripts" / "devserver.sh"), "--help"],
        capture_output=True,
        text=True,
        check=False,
        env=_stripped_env(),
    )
    assert result.returncode == 1
    assert ".venv/bin/python" in result.stderr
    assert "uv sync" in result.stderr


def test_wrapper_execs_repo_python_from_repo_root_with_all_arguments(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    (repo / "scripts").mkdir(parents=True)
    (repo / ".venv" / "bin").mkdir(parents=True)
    shutil.copy(WRAPPER_PATH, repo / "scripts" / "devserver.sh")
    probe = tmp_path / "wrapper-probe.txt"
    python_stub = repo / ".venv" / "bin" / "python"
    # The stub records cwd and argv without executing the entrypoint script.
    python_stub.write_text(
        '#!/bin/bash\nprintf \'%s\\n\' "$PWD" "$@" > "$WRAPPER_PROBE"\n',
        encoding="utf-8",
    )
    python_stub.chmod(0o755)

    result = subprocess.run(
        ["bash", str(repo / "scripts" / "devserver.sh"), "--api-only", "--no-supabase"],
        capture_output=True,
        text=True,
        check=False,
        env=_stripped_env() | {"WRAPPER_PROBE": str(probe)},
        cwd=str(tmp_path),
    )

    assert result.returncode == 0, result.stderr
    lines = probe.read_text(encoding="utf-8").splitlines()
    assert lines[0] == str(repo)
    assert lines[1:] == [str(repo / "scripts" / "devserver.py"), "--api-only", "--no-supabase"]


# ---------------------------------------------------------------------------
# Argument parsing
# ---------------------------------------------------------------------------


def test_default_config_is_full_stack() -> None:
    assert parse_args([]) == RunConfig()
    assert parse_args([]).foreground_kind == "app"


def test_app_only_disables_every_other_surface() -> None:
    config = parse_args(["--app-only"])
    assert (config.include_app, config.include_api, config.include_worker) == (True, False, False)
    assert not config.auto_valkey
    assert not config.auto_ngrok
    assert not config.auto_supabase


def test_api_only_keeps_supabase_and_ngrok() -> None:
    config = parse_args(["--api-only"])
    assert (config.include_app, config.include_api, config.include_worker) == (False, True, False)
    assert not config.auto_valkey
    assert config.auto_ngrok
    assert config.auto_supabase


def test_worker_only_keeps_valkey_and_supabase() -> None:
    config = parse_args(["--worker-only"])
    assert (config.include_app, config.include_api, config.include_worker) == (False, False, True)
    assert not config.auto_ngrok
    assert config.auto_valkey
    assert config.auto_supabase


def test_no_flags_disable_individual_automation() -> None:
    config = parse_args(["--no-worker", "--no-valkey", "--no-ngrok", "--no-supabase"])
    assert config.include_worker is False
    assert config.auto_valkey is False
    assert config.auto_ngrok is False
    assert config.auto_supabase is False


def test_keep_supabase_is_rejected() -> None:
    """Retention is rejected before any provisioning (issue #469 scope exception)."""
    with pytest.raises(UsageError, match="--keep-supabase is not supported"):
        parse_args(["--keep-supabase"])


def test_testdb_keep_supabase_is_rejected() -> None:
    with pytest.raises(UsageError, match="--keep-supabase is not supported"):
        parse_args(["--testdb", "--keep-supabase", "--", "true"])


@pytest.mark.parametrize("flag", ["-h", "--help"])
def test_help_requested(flag: str) -> None:
    with pytest.raises(HelpRequested):
        parse_args([flag])


def test_unknown_parameter_raises_usage_error() -> None:
    with pytest.raises(UsageError) as excinfo:
        parse_args(["--bogus"])
    assert "--bogus" in str(excinfo.value)


# ---------------------------------------------------------------------------
# Pure helpers
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("redis://127.0.0.1:6379/2", True),
        ("redis://localhost:6379/2", True),
        ("redis://127.0.0.1:6400/9", True),
        ("redis://0.0.0.0:6379/2", False),
        ("redis://example.com:6379/2", False),
        ("redis://127.0.0.1:6379", False),
        ("rediss://127.0.0.1:6379/2", False),
    ],
)
def test_is_local_valkey_url(url: str, expected: bool) -> None:
    assert is_local_valkey_url(url) is expected


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        (
            "postgresql://user:secret@aws-0-us-east-1.pooler.supabase.com:6543/postgres",
            "postgresql://aws-0-us-east-1.pooler.supabase.com",
        ),
        (
            "postgres://user:secret@db.ref.supabase.co:5432/postgres",
            "postgres://db.ref.supabase.co",
        ),
        ("https://ref.supabase.co", "https://ref.supabase.co"),
        ("redis://127.0.0.1:6379/2", "redis://127.0.0.1"),
        ("not-a-url", "<unrecognized-url>"),
        ("postgresql://", "<unrecognized-url>"),
    ],
)
def test_redact_url(url: str, expected: str) -> None:
    assert redact_url(url) == expected


def test_load_env_file_respects_exported_values_and_skips_comments(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text(
        '# comment\n\nFIRST_VALUE=alpha\nQUOTED="quoted value"\n1INVALID=x\nSECOND_VALUE=beta\n',
        encoding="utf-8",
    )
    env = {"SECOND_VALUE": "exported"}
    log = RecordingLogger()

    load_env_file(env_file, env, log)

    assert env["FIRST_VALUE"] == "alpha"
    assert env["QUOTED"] == "quoted value"
    assert env["SECOND_VALUE"] == "exported"
    assert "1INVALID" not in env
    assert any("1INVALID" in message for message in log.messages_of("warn"))


def test_load_env_file_missing_file_is_a_noop(tmp_path: Path) -> None:
    env: dict[str, str] = {}
    log = RecordingLogger()
    load_env_file(tmp_path / "missing.env", env, log)
    assert env == {}


# ---------------------------------------------------------------------------
# Native stack output parsing and loopback guard
# ---------------------------------------------------------------------------


def test_stack_start_output_parses_connection_facts() -> None:
    parsed = parse_stack_start_output(stack_start_output())
    assert parsed.api_url == NATIVE_API_URL
    assert parsed.database_url == NATIVE_DB_URL
    assert parsed.publishable_key == PUBLISHABLE_KEY
    assert parsed.secret_key == DEFAULT_SECRET_KEY
    assert parsed.listener_database_url == NATIVE_DB_URL
    assert parsed.runtime_overrides == {
        "SUPABASE_URL": NATIVE_API_URL,
        "DATABASE_URL": NATIVE_DB_URL,
        "SUPABASE_PUBLISHABLE_KEY": PUBLISHABLE_KEY,
        "SUPABASE_SECRET_KEY": DEFAULT_SECRET_KEY,
    }


def test_stack_start_output_non_native_runtime_fails_closed() -> None:
    with pytest.raises(DevserverError, match="non-native runtime"):
        parse_stack_start_output(stack_start_output(runtime="docker"))


def test_stack_start_output_non_loopback_endpoint_fails_closed() -> None:
    with pytest.raises(DevserverError, match="not loopback-only"):
        parse_stack_start_output(stack_start_output(db_url=FOREIGN_HOST_DB_URL, address="10.1.2.3"))


@pytest.mark.parametrize("missing", ["publishable", "secret"])
def test_stack_start_output_missing_key_fails_closed(missing: str) -> None:
    kwargs: dict[str, str | None] = {missing: None}
    with pytest.raises(DevserverError, match=missing.upper()):
        parse_stack_start_output(stack_start_output(**kwargs))  # type: ignore[arg-type]


def test_stack_start_output_missing_database_url_fails_closed() -> None:
    output = json.loads(stack_start_output())
    del output["env"]["DB_URL"]
    with pytest.raises(DevserverError, match="DB_URL"):
        parse_stack_start_output(json.dumps(output))


def test_stack_start_output_unparseable_fails_closed() -> None:
    with pytest.raises(DevserverError, match="machine-readable JSON"):
        parse_stack_start_output("not json at all")


def test_stack_start_output_postgres_only_parses_database_facts_only() -> None:
    """A Postgres-only stack publishes no application-service facts (pinned CLI
    omits values for disabled members); only the database facts are required."""
    parsed = parse_stack_start_output(stack_start_output(postgres_only=True), postgres_only=True)
    assert parsed.api_url == ""
    assert parsed.publishable_key == ""
    assert parsed.secret_key == ""
    assert parsed.database_url == NATIVE_DB_URL
    assert parsed.listener_database_url == NATIVE_DB_URL


def test_postgres_only_output_fails_normal_application_provisioning() -> None:
    with pytest.raises(DevserverError, match="API_URL"):
        parse_stack_start_output(stack_start_output(postgres_only=True))


def test_database_url_must_match_verified_endpoint() -> None:
    """The exported DB_URL is validated against the endpoint inventory, not
    merely accepted from the variable map."""
    with pytest.raises(DevserverError, match="does not match any verified local"):
        parse_stack_start_output(
            stack_start_output(db_url="postgresql://postgres:pw@127.0.0.1:59999/postgres")
        )
    with pytest.raises(DevserverError, match="does not match any verified local"):
        parse_stack_start_output(
            stack_start_output(
                db_url="postgresql://postgres:pw@127.0.0.1:59999/postgres",
                postgres_only=True,
            ),
            postgres_only=True,
        )


def test_database_url_foreign_host_fails_even_with_loopback_endpoints() -> None:
    with pytest.raises(DevserverError, match="does not target a verified loopback"):
        parse_stack_start_output(stack_start_output(db_url=FOREIGN_HOST_DB_URL))


def test_api_url_must_match_verified_endpoint() -> None:
    with pytest.raises(DevserverError, match="does not match any verified local"):
        parse_stack_start_output(stack_start_output(api_url="http://127.0.0.1:59999"))


# ---------------------------------------------------------------------------
# Supabase CLI pin enforcement
# ---------------------------------------------------------------------------


def make_supabase_manager(
    tmp_path: Path,
    runner: FakeRunner,
    *,
    env: dict[str, str] | None = None,
    with_pin_file: bool = True,
    pin_content: str | None = None,
    sleep_log: list[float] | None = None,
) -> tuple[NativeSupabaseManager, RecordingLogger]:
    root = tmp_path / "repo"
    (root / "supabase").mkdir(parents=True, exist_ok=True)
    if with_pin_file:
        (root / "supabase" / "cli-version").write_text(
            (pin_content if pin_content is not None else PIN_VERSION) + "\n",
            encoding="utf-8",
        )
    log = RecordingLogger()
    manager = NativeSupabaseManager(
        runner=runner,
        root=root,
        env=env if env is not None else {},
        log=log,
        sleep=(sleep_log.append if sleep_log is not None else (lambda seconds: None)),
    )
    return manager, log


def make_provisioned_manager(
    tmp_path: Path,
    runner: FakeRunner,
    *,
    env: dict[str, str] | None = None,
    sleep_log: list[float] | None = None,
    postgres_only: bool = False,
) -> tuple[NativeSupabaseManager, RecordingLogger]:
    """Manager driven through a full successful provision() (claim+scan+start+probe)."""
    runner.run_results[("supabase", "--version")] = RunResult(0, PIN_VERSION + "\n", "")
    runner.run_prefix_results.extend(
        [
            (("supabase", "stack", "list"), RunResult(0, "[]", "")),
            (("supabase", "stack", "status"), RunResult(1, "", "stub: not registered")),
            (("supabase", "stack", "start"), RunResult(0, stack_start_output(), "")),
            (("supabase", "migration", "list"), RunResult(0, "", "")),
        ]
    )
    merged_env = {"USER": "owner"}
    if env:
        merged_env.update(env)
    manager, log = make_supabase_manager(tmp_path, runner, env=merged_env, sleep_log=sleep_log)
    manager.provision(postgres_only=postgres_only)
    return manager, log


# ---------------------------------------------------------------------------
# Bounded readiness probe and manager lifecycle
# ---------------------------------------------------------------------------


def test_ready_probe_passes_after_start(tmp_path: Path) -> None:
    sleeps: list[float] = []
    runner = FakeRunner([])
    manager, log = make_provisioned_manager(tmp_path, runner, sleep_log=sleeps)

    environment = manager.stack_name
    assert environment is not None and environment.startswith(STACK_NAME_PREFIX + "-")
    probes = runner.calls_with_prefix(("supabase", "migration", "list"))
    assert len(probes) == 1
    assert probes[0].argv == ("supabase", "migration", "list", "--stack", environment)
    assert sleeps == []
    assert any("Native local stack is ready" in message for message in log.messages_of("log"))


def test_ready_probe_retries_then_succeeds(tmp_path: Path) -> None:
    """One failed probe is retried within the bounded budget, then passes."""
    sleeps: list[float] = []
    runner = FakeRunner([])
    runner.run_once_prefix_results.append(
        (("supabase", "migration", "list"), RunResult(1, "", "database not answering"))
    )
    runner.run_prefix_results.extend(
        [
            (("supabase", "stack", "list"), RunResult(0, "[]", "")),
            (("supabase", "stack", "status"), RunResult(1, "", "stub: not registered")),
            (("supabase", "stack", "start"), RunResult(0, stack_start_output(), "")),
            (("supabase", "migration", "list"), RunResult(0, "", "")),
        ]
    )
    runner.run_results[("supabase", "--version")] = RunResult(0, PIN_VERSION + "\n", "")
    manager, _ = make_supabase_manager(tmp_path, runner, env={"USER": "owner"}, sleep_log=sleeps)

    manager.provision(postgres_only=False)

    assert len(runner.calls_with_prefix(("supabase", "migration", "list"))) == 2
    assert sleeps == [2.0]


def test_ready_probe_repeated_failures_fail_closed(tmp_path: Path) -> None:
    sleeps: list[float] = []
    runner = FakeRunner([])
    runner.run_prefix_results.extend(
        [
            (("supabase", "migration", "list"), RunResult(1, "", "database not answering")),
            (("supabase", "migration", "list"), RunResult(1, "", "database not answering")),
            (("supabase", "migration", "list"), RunResult(1, "", "database not answering")),
            (("supabase", "stack", "list"), RunResult(0, "[]", "")),
            (("supabase", "stack", "status"), RunResult(1, "", "stub: not registered")),
            (("supabase", "stack", "start"), RunResult(0, stack_start_output(), "")),
        ]
    )
    runner.run_results[("supabase", "--version")] = RunResult(0, PIN_VERSION + "\n", "")
    manager, _ = make_supabase_manager(tmp_path, runner, env={"USER": "owner"}, sleep_log=sleeps)

    with pytest.raises(DevserverError, match="did not answer within"):
        manager.provision(postgres_only=False)

    assert len(runner.calls_with_prefix(("supabase", "migration", "list"))) == 3
    assert sleeps == [2.0, 2.0]


def test_provision_argv_selects_explicit_native_runtime_and_services(
    tmp_path: Path,
) -> None:
    runner = FakeRunner([])
    manager, _ = make_provisioned_manager(tmp_path, runner)

    start = runner.start_calls[0]
    assert start.argv[:3] == ("supabase", "stack", "start")
    name_index = start.argv.index("--stack")
    assert start.argv[name_index + 1] == manager.stack_name
    assert start.argv[name_index + 2 :] == (
        "--runtime",
        "native",
        "--exclude",
        NORMAL_EXCLUSIONS,
        "--output-format",
        "json",
    )
    # The experimental stack backend flag is scoped to the CLI subprocess.
    assert start.env is not None
    assert start.env["SUPABASE_EXPERIMENTAL_STACK"] == "1"


def test_testdb_provision_excludes_every_application_service(tmp_path: Path) -> None:
    runner = FakeRunner([])
    manager, _ = make_provisioned_manager(tmp_path, runner, postgres_only=True)

    start = runner.start_calls[0]
    exclude_index = start.argv.index("--exclude")
    assert start.argv[exclude_index + 1] == TESTDB_EXCLUSIONS


def test_provision_starts_before_consuming_output(tmp_path: Path) -> None:
    """A created stack is always recorded, so parse failures still destroy it."""
    runner = FakeRunner([])
    runner.run_prefix_results.extend(
        [
            (("supabase", "stack", "list"), RunResult(0, "[]", "")),
            (("supabase", "stack", "status"), RunResult(1, "", "stub: not registered")),
            (("supabase", "stack", "start"), RunResult(0, "garbage", "")),
        ]
    )
    runner.run_results[("supabase", "--version")] = RunResult(0, PIN_VERSION + "\n", "")
    manager, _ = make_supabase_manager(tmp_path, runner, env={"USER": "owner"})

    with pytest.raises(DevserverError, match="machine-readable JSON"):
        manager.provision(postgres_only=False)

    # The cleanup path destroys the created stack despite the parse failure.
    runner.run_prefix_results.append((("supabase", "stack", "destroy"), RunResult(0, "", "")))
    manager.destroy_if_created()
    assert len(runner.destroy_calls) == 1


def test_destroy_releases_claim(tmp_path: Path) -> None:
    runner = FakeRunner([])
    manager, log = make_provisioned_manager(tmp_path, runner)
    claim_file = (tmp_path / "repo") / CLAIM_FILE_NAME
    assert claim_file.is_file()

    manager.destroy_if_created()

    destroy = runner.destroy_calls[0]
    assert destroy.argv == (
        "supabase",
        "stack",
        "destroy",
        "--stack",
        manager.stack_name,
        "--yes",
    )
    assert not claim_file.exists()
    assert any(
        "Destroying ephemeral native local Supabase stack" in m for m in log.messages_of("log")
    )


def test_destroy_failure_retains_claim_and_warns(tmp_path: Path) -> None:
    runner = FakeRunner([])
    manager, log = make_provisioned_manager(tmp_path, runner)
    runner.run_prefix_results.append((("supabase", "stack", "destroy"), RunResult(1, "", "boom")))
    claim_file = (tmp_path / "repo") / CLAIM_FILE_NAME

    manager.destroy_if_created()

    warnings = log.messages_of("warn")
    assert any("Failed to destroy native local Supabase stack" in message for message in warnings)
    assert any("claim file is retained" in message for message in warnings)
    assert any("supabase stack destroy --stack" in message for message in warnings)
    assert claim_file.is_file()


# ---------------------------------------------------------------------------
# Manager-level exclusivity guard
# ---------------------------------------------------------------------------


def test_claim_conflict_fails_closed_before_provisioning(tmp_path: Path) -> None:
    runner = FakeRunner([])
    runner.run_results[("supabase", "--version")] = RunResult(0, PIN_VERSION + "\n", "")
    manager, _ = make_supabase_manager(tmp_path, runner, env={"USER": "owner"})
    claim_file = (tmp_path / "repo") / CLAIM_FILE_NAME
    claim_file.write_text("pid=999999\nstack=openorc-dev-existing\n", encoding="utf-8")

    with pytest.raises(DevserverError, match="One disposable devserver environment"):
        manager.provision(postgres_only=False)

    # No stack was started and the foreign claim was left untouched.
    assert runner.start_calls == []
    assert claim_file.read_text(encoding="utf-8").startswith("pid=999999")


def test_residual_devserver_stack_is_reported_not_adopted(tmp_path: Path) -> None:
    runner = FakeRunner([])
    runner.run_prefix_results.extend(
        [
            (("supabase", "stack", "list"), RunResult(0, '[{"name": "openorc-dev-stale-1"}]', "")),
        ]
    )
    runner.run_results[("supabase", "--version")] = RunResult(0, PIN_VERSION + "\n", "")
    manager, _ = make_supabase_manager(tmp_path, runner, env={"USER": "owner"})

    with pytest.raises(DevserverError, match="Residual devserver-owned local Supabase stack"):
        manager.provision(postgres_only=False)

    # Residual stacks are never adopted or destroyed automatically.
    assert runner.start_calls == []
    assert runner.destroy_calls == []


def test_foreign_local_stacks_do_not_block_provisioning(tmp_path: Path) -> None:
    runner = FakeRunner([])
    runner.run_prefix_results.extend(
        [
            (("supabase", "stack", "list"), RunResult(0, '[{"name": "my-own-stack"}]', "")),
            (("supabase", "stack", "status"), RunResult(1, "", "stub: not registered")),
            (("supabase", "stack", "start"), RunResult(0, stack_start_output(), "")),
            (("supabase", "migration", "list"), RunResult(0, "", "")),
        ]
    )
    runner.run_results[("supabase", "--version")] = RunResult(0, PIN_VERSION + "\n", "")
    manager, _ = make_supabase_manager(tmp_path, runner, env={"USER": "owner"})

    manager.provision(postgres_only=False)
    assert len(runner.start_calls) == 1


def test_existing_target_stack_is_never_attached(tmp_path: Path) -> None:
    runner = FakeRunner([])
    runner.run_prefix_results.extend(
        [
            (("supabase", "stack", "list"), RunResult(0, "[]", "")),
            # A stack with the exact target name already responds: refuse.
            (("supabase", "stack", "status"), RunResult(0, "", "")),
        ]
    )
    runner.run_results[("supabase", "--version")] = RunResult(0, PIN_VERSION + "\n", "")
    manager, _ = make_supabase_manager(tmp_path, runner, env={"USER": "owner"})

    with pytest.raises(DevserverError, match="already exists; refusing to attach"):
        manager.provision(postgres_only=False)

    assert runner.start_calls == []


def test_stack_list_failure_fails_closed(tmp_path: Path) -> None:
    runner = FakeRunner([])
    runner.run_prefix_results.extend(
        [
            (("supabase", "stack", "list"), RunResult(1, "", "registry unreadable")),
        ]
    )
    runner.run_results[("supabase", "--version")] = RunResult(0, PIN_VERSION + "\n", "")
    manager, _ = make_supabase_manager(tmp_path, runner, env={"USER": "owner"})

    with pytest.raises(DevserverError, match="Could not list local Supabase stacks"):
        manager.provision(postgres_only=False)

    assert runner.start_calls == []


# ---------------------------------------------------------------------------
# Supabase CLI pin enforcement
# ---------------------------------------------------------------------------


def version_runner(stdout: str, returncode: int = 0) -> FakeRunner:
    runner = FakeRunner([])
    runner.run_results[("supabase", "--version")] = RunResult(returncode, stdout, "")
    return runner


def test_cli_pin_accepts_pinned_version(tmp_path: Path) -> None:
    manager, log = make_supabase_manager(tmp_path, version_runner(PIN_VERSION + "\n"))
    manager.verify_cli_pin()
    assert any(PIN_VERSION in message for message in log.messages_of("log"))


def test_cli_pin_accepts_brand_and_v_prefixes(tmp_path: Path) -> None:
    manager, _ = make_supabase_manager(tmp_path, version_runner(f"Supabase v{PIN_VERSION}"))
    manager.verify_cli_pin()


def test_cli_pin_refuses_unparseable_brand_output(tmp_path: Path) -> None:
    manager, _ = make_supabase_manager(tmp_path, version_runner(f"Supabase CLI v{PIN_VERSION}"))
    with pytest.raises(DevserverError, match="unexpected --version output"):
        manager.verify_cli_pin()


def test_cli_pin_refuses_mismatch(tmp_path: Path) -> None:
    manager, _ = make_supabase_manager(tmp_path, version_runner("2.116.0"))
    with pytest.raises(DevserverError, match="version mismatch"):
        manager.verify_cli_pin()


def test_cli_pin_refuses_failed_version_probe(tmp_path: Path) -> None:
    manager, _ = make_supabase_manager(tmp_path, version_runner("", returncode=7))
    with pytest.raises(DevserverError, match="non-zero status"):
        manager.verify_cli_pin()


def test_cli_pin_requires_pin_file(tmp_path: Path) -> None:
    manager, _ = make_supabase_manager(tmp_path, FakeRunner([]), with_pin_file=False)
    with pytest.raises(DevserverError, match="pin file missing"):
        manager.verify_cli_pin()


def test_cli_pin_requires_non_empty_pin(tmp_path: Path) -> None:
    manager, _ = make_supabase_manager(tmp_path, FakeRunner([]), pin_content="   ")
    with pytest.raises(DevserverError, match="pin file is empty"):
        manager.verify_cli_pin()


# ---------------------------------------------------------------------------
# Supabase orchestration (through Devserver)
# ---------------------------------------------------------------------------


def test_devserver_level_pin_mismatch_fails_before_stack_start(tmp_path: Path) -> None:
    harness = make_harness(tmp_path)
    harness.runner.run_results[("supabase", "--version")] = RunResult(0, "9.9.9", "")
    assert harness.devserver.run() == 1
    assert not harness.runner.start_calls
    assert not (harness.root / CLAIM_FILE_NAME).exists()
    assert any("version mismatch" in message for message in harness.log.messages_of("error"))


def test_failed_start_without_stack_state_releases_claim(tmp_path: Path) -> None:
    """A failed start whose exact stack name is definitively absent from the
    registry created nothing; the claim is released after reconciliation."""
    harness = make_harness(tmp_path, start_returncode=1)
    assert harness.devserver.run() == 1
    assert harness.runner.destroy_calls == []
    assert any("stack start failed" in message for message in harness.log.messages_of("error"))
    assert any("left no stack" in message for message in harness.log.messages_of("log"))
    assert not (harness.root / CLAIM_FILE_NAME).exists()


def test_readiness_probe_failures_fail_and_destroy_created_stack(tmp_path: Path) -> None:
    harness = make_harness(tmp_path, migration_probe_failures=3)
    assert harness.devserver.run() == 1
    assert any("did not answer within" in message for message in harness.log.messages_of("error"))
    # The bounded probe performed exactly its full attempt budget.
    assert len(harness.runner.calls_with_prefix(("supabase", "migration", "list"))) == 3
    assert len(harness.runner.destroy_calls) == 1
    started_name = harness.runner.start_calls[0].argv[4]
    assert started_name.startswith("openorc-dev-")
    assert harness.runner.destroy_calls[0].argv == (
        "supabase",
        "stack",
        "destroy",
        "--stack",
        started_name,
        "--yes",
    )
    # The claim is released after the successful destroy.
    assert not (harness.root / CLAIM_FILE_NAME).exists()


def test_migration_failure_fails_hard_and_destroys_stack(tmp_path: Path) -> None:
    harness = make_harness(tmp_path, push_returncode=1)
    assert harness.devserver.run() == 1
    assert any(
        "Migration application failed" in message for message in harness.log.messages_of("error")
    )
    assert len(harness.runner.destroy_calls) == 1


def test_full_supabase_sequence_on_happy_path(tmp_path: Path) -> None:
    harness = make_harness(tmp_path, config=parse_args(["--api-only"]))
    assert harness.devserver.run() == 0

    start = harness.runner.start_calls[0]
    stack_name = start.argv[4]
    assert stack_name.startswith("openorc-dev-")
    assert start.argv[5:] == (
        "--runtime",
        "native",
        "--exclude",
        NORMAL_EXCLUSIONS,
        "--output-format",
        "json",
    )
    assert start.env is not None
    assert start.env["SUPABASE_EXPERIMENTAL_STACK"] == "1"

    # Bounded readiness probe targeted at this invocation's exact stack.
    probe = harness.runner.calls_with_prefix(("supabase", "migration", "list"))[0]
    assert probe.argv == ("supabase", "migration", "list", "--stack", stack_name)

    # Local migrations via the CLI's supported db push path (no seed).
    push = harness.runner.push_calls[0]
    assert push.argv == ("supabase", "db", "push", "--stack", stack_name, "--yes")
    assert "--include-seed" not in push.argv

    destroy = harness.runner.destroy_calls
    assert len(destroy) == 1
    assert destroy[0].argv == ("supabase", "stack", "destroy", "--stack", stack_name, "--yes")

    # Ordering: start -> probe/push -> destroy, exactly once, last of all.
    argvs = [call.argv for call in harness.runner.run_calls]
    assert argvs.index(start.argv) < argvs.index(push.argv) < argvs.index(destroy[0].argv)

    # The claim file is released after the successful destroy.
    assert not (harness.root / CLAIM_FILE_NAME).exists()


def test_seed_applied_when_seed_sql_present(tmp_path: Path) -> None:
    harness = make_harness(tmp_path, seed_sql=True, config=parse_args(["--api-only"]))
    assert harness.devserver.run() == 0
    pushes = harness.runner.push_calls
    assert len(pushes) == 2
    # First push applies migrations; the second is the migration no-op plus
    # the seed against this invocation's own local stack.
    assert "--include-seed" not in pushes[0].argv
    assert pushes[1].argv == (
        "supabase",
        "db",
        "push",
        "--stack",
        pushes[0].argv[4],
        "--yes",
        "--include-seed",
    )


def test_no_supabase_never_invokes_cli(tmp_path: Path) -> None:
    harness = make_harness(tmp_path, config=parse_args(["--api-only", "--no-supabase"]))
    assert harness.devserver.run() == 0
    assert not [call for call in harness.runner.run_calls if call.argv[:1] == ("supabase",)]
    # Bypassing runs never claim the single devserver environment.
    assert not (harness.root / CLAIM_FILE_NAME).exists()


def test_unresolvable_publishable_key_fails_closed(tmp_path: Path) -> None:
    harness = make_harness(tmp_path, start_output=stack_start_output(publishable=None))
    assert harness.devserver.run() == 1
    errors = harness.log.messages_of("error")
    assert any("PUBLISHABLE_KEY" in message for message in errors)
    assert len(harness.runner.destroy_calls) == 1


def test_unresolvable_secret_key_fails_closed(tmp_path: Path) -> None:
    harness = make_harness(tmp_path, start_output=stack_start_output(secret=None))
    assert harness.devserver.run() == 1
    errors = harness.log.messages_of("error")
    assert any("SECRET_KEY" in message for message in errors)
    assert len(harness.runner.destroy_calls) == 1


# ---------------------------------------------------------------------------
# Valkey / Redis-compatible queue backend rules
# ---------------------------------------------------------------------------


def test_exported_valkey_url_wins_over_default(tmp_path: Path) -> None:
    custom = "redis://127.0.0.1:6400/9"
    harness = make_harness(tmp_path, env={"VALKEY_URL": custom})
    assert harness.devserver.run() == 0
    backend = next(call for call in harness.runner.spawn_calls if call.label == "queue-backend")
    assert backend.argv[1:3] == ("--port", "6400")
    assert set(harness.queue_factory_urls) == {custom}
    worker = next(call for call in harness.runner.spawn_calls if call.label == "worker")
    assert worker.env is not None and worker.env["VALKEY_URL"] == custom


def test_devserver_owned_valkey_started_with_persistence_disabled_and_stopped(
    tmp_path: Path,
) -> None:
    harness = make_harness(tmp_path)
    tmp_dir = tmp_path / "tmp" / f"openorc-redis-{os.getpid()}"
    log_path = tmp_path / "tmp" / f"openorc-redis-{os.getpid()}.log"

    assert harness.devserver.run() == 0

    backend = next(call for call in harness.runner.spawn_calls if call.label == "queue-backend")
    assert backend.argv == (
        "redis-server",
        "--port",
        "6379",
        "--bind",
        "127.0.0.1",
        "--save",
        "",
        "--appendonly",
        "no",
        "--dir",
        str(tmp_dir),
    )
    assert backend.log_path == log_path
    assert harness.queue.flushes == 1
    assert set(harness.queue_factory_urls) == {QUEUE_MODE_VALKEY_URL}
    # The owned server is stopped (TERM) during cleanup and its invocation
    # temp directory is removed; the log file is intentionally left behind.
    assert ("signal", "queue-backend", signal.SIGTERM) in harness.events
    assert not tmp_dir.exists()


def test_preexisting_local_valkey_reused_flushed_never_stopped(tmp_path: Path) -> None:
    harness = make_harness(tmp_path, queue_responding=True)
    assert harness.devserver.run() == 0
    assert not [call for call in harness.runner.spawn_calls if call.label == "queue-backend"]
    assert harness.queue.flushes == 1
    assert "queue-backend" not in harness.signal_labels()
    assert any("externally owned" in message for message in harness.log.messages_of("log"))


def test_valkey_port_theft_guard_fails_closed(tmp_path: Path) -> None:
    harness = make_harness(tmp_path)
    harness.runner.spawn_children["queue-backend"] = FakeChild(
        label="queue-backend", pid=9999, events=harness.events, dead=True
    )
    assert harness.devserver.run() == 1
    errors = harness.log.messages_of("error")
    assert any("will not adopt" in message for message in errors)
    assert harness.queue.flushes == 0
    assert "queue-backend" not in harness.signal_labels()
    # The Supabase stack was created before the failure and is still destroyed.
    assert len(harness.runner.destroy_calls) == 1


def test_nonlocal_valkey_url_never_started_flushed_or_stopped(tmp_path: Path) -> None:
    remote = "redis://queue.example.internal:6379/5"
    harness = make_harness(tmp_path, env={"VALKEY_URL": remote})
    assert harness.devserver.run() == 0
    assert not [call for call in harness.runner.spawn_calls if call.label == "queue-backend"]
    assert harness.queue.flushes == 0
    assert harness.queue.ping_count == 0
    assert any("non-local" in message for message in harness.log.messages_of("log"))
    worker = next(call for call in harness.runner.spawn_calls if call.label == "worker")
    assert worker.env is not None and worker.env["VALKEY_URL"] == remote


def test_no_valkey_disables_start_and_flush(tmp_path: Path) -> None:
    harness = make_harness(tmp_path, config=parse_args(["--no-valkey"]))
    assert harness.devserver.run() == 0
    assert not [call for call in harness.runner.spawn_calls if call.label == "queue-backend"]
    assert harness.queue.flushes == 0
    assert any("Auto-Valkey disabled" in message for message in harness.log.messages_of("log"))


# ---------------------------------------------------------------------------
# Execution-mode selection (issue #86)
# ---------------------------------------------------------------------------


def test_resolve_execution_mode_defaults_to_regular() -> None:
    assert resolve_execution_mode({}) == "regular"
    assert resolve_execution_mode({"OPENORC_EXECUTION_MODE": ""}) == "regular"


def test_resolve_execution_mode_accepts_queue_and_normalizes_case() -> None:
    assert resolve_execution_mode({"OPENORC_EXECUTION_MODE": "queue"}) == "queue"
    assert resolve_execution_mode({"OPENORC_EXECUTION_MODE": "  Queue "}) == "queue"
    assert resolve_execution_mode({"OPENORC_EXECUTION_MODE": "REGULAR"}) == "regular"


def test_resolve_execution_mode_rejects_invalid_values() -> None:
    with pytest.raises(DevserverError, match="OPENORC_EXECUTION_MODE"):
        resolve_execution_mode({"OPENORC_EXECUTION_MODE": "turbo"})


def test_regular_mode_starts_no_worker_or_queue_backend(tmp_path: Path) -> None:
    harness = make_harness(
        tmp_path,
        env={"OPENORC_EXECUTION_MODE": "regular", "VALKEY_URL": None},
    )

    assert harness.devserver.run() == 0

    # No RQ worker and no queue backend start; the API still does.
    assert not [call for call in harness.runner.spawn_calls if call.label == "worker"]
    assert not [call for call in harness.runner.spawn_calls if call.label == "queue-backend"]
    assert [call for call in harness.runner.spawn_calls if call.label == "api"]
    assert harness.queue_factory_urls == []
    assert harness.queue.flushes == 0
    assert any("Regular execution mode" in message for message in harness.log.messages_of("log"))


def test_queue_mode_requires_an_explicitly_supplied_valkey_url(tmp_path: Path) -> None:
    harness = make_harness(tmp_path, env={"VALKEY_URL": None})

    assert harness.devserver.run() == 1
    errors = harness.log.messages_of("error")
    assert any("VALKEY_URL" in message for message in errors)
    assert not [call for call in harness.runner.spawn_calls if call.label == "worker"]


def test_worker_only_requires_queue_execution_mode(tmp_path: Path) -> None:
    harness = make_harness(
        tmp_path,
        config=parse_args(["--worker-only"]),
        env={"OPENORC_EXECUTION_MODE": "regular"},
    )

    assert harness.devserver.run() == 1
    errors = harness.log.messages_of("error")
    assert any("--worker-only requires queue execution mode" in message for message in errors)
    assert not [call for call in harness.runner.spawn_calls if call.label == "worker"]


def test_invalid_execution_mode_fails_closed(tmp_path: Path) -> None:
    harness = make_harness(tmp_path, env={"OPENORC_EXECUTION_MODE": "turbo"})

    assert harness.devserver.run() == 1
    errors = harness.log.messages_of("error")
    assert any("OPENORC_EXECUTION_MODE" in message for message in errors)
    assert not [call for call in harness.runner.spawn_calls if call.label == "worker"]


def test_worker_only_in_queue_mode_still_runs_the_worker_foreground(
    tmp_path: Path,
) -> None:
    harness = make_harness(tmp_path, config=parse_args(["--worker-only"]))
    assert harness.devserver.run() == 0
    worker = next(call for call in harness.runner.spawn_calls if call.label == "worker")
    assert worker.env is not None and worker.env["VALKEY_URL"] == QUEUE_MODE_VALKEY_URL


# ---------------------------------------------------------------------------
# Lifecycle, modes, and cleanup ordering
# ---------------------------------------------------------------------------


def test_full_lifecycle_stop_order_and_supabase_deletion_last(tmp_path: Path) -> None:
    harness = make_harness(tmp_path)
    assert harness.devserver.run() == 0

    # Children spawn in dependency order: owned queue backend, API, worker,
    # then the foreground app.
    assert harness.spawn_labels() == ["queue-backend", "api", "worker", "app"]

    app = next(call for call in harness.runner.spawn_calls if call.label == "app")
    assert app.cwd == harness.root / "apps" / "app"
    assert app.argv == ("npm", "run", "dev", "--", "--host", "0.0.0.0", "--port", "8081")
    api = next(call for call in harness.runner.spawn_calls if call.label == "api")
    assert api.env is not None and api.env["OPENORC_ENV"] == "development"
    assert api.env["OPENORC_API_PORT"] == "3000"
    worker = next(call for call in harness.runner.spawn_calls if call.label == "worker")
    assert worker.env is not None and worker.env["OPENORC_ENV"] == "development"
    assert worker.env["VALKEY_URL"] == QUEUE_MODE_VALKEY_URL

    # Teardown: the foreground app already exited naturally (no signal), then
    # worker, then API, then the owned queue backend last of the processes.
    assert harness.signal_labels() == ["worker", "api", "queue-backend"]
    assert all(event[2] == signal.SIGTERM for event in harness.events if event[0] == "signal")

    # The worker is fully reaped (RQ teardown) before the queue backend is
    # signaled: Redis is alive for the whole worker shutdown.
    worker_wait = harness.events.index(("wait", "worker", "wait"))
    backend_signal = harness.events.index(("signal", "queue-backend", signal.SIGTERM))
    assert worker_wait < backend_signal

    # The Supabase stack destroy is the very last action of the run.
    destroy_events = [event for event in harness.events if "stack destroy" in event[1]]
    assert len(destroy_events) == 1
    assert harness.events.index(destroy_events[0]) == len(harness.events) - 1


def test_foreground_exit_code_propagates(tmp_path: Path) -> None:
    harness = make_harness(tmp_path, foreground_exit_after_polls=2, foreground_exit_code=7)
    assert harness.devserver.run() == 7
    assert len(harness.runner.destroy_calls) == 1


def test_worker_only_runs_worker_foreground_without_app_or_api(tmp_path: Path) -> None:
    harness = make_harness(tmp_path, config=parse_args(["--worker-only"]))
    assert harness.devserver.run() == 0
    assert harness.spawn_labels() == ["queue-backend", "worker"]
    worker = harness.runner.spawn_calls[1]
    assert worker.inherit_stdin is True
    assert harness.queue.flushes == 1


def test_api_only_skips_valkey_and_runs_api_foreground(tmp_path: Path) -> None:
    harness = make_harness(tmp_path, config=parse_args(["--api-only"]))
    assert harness.devserver.run() == 0
    assert harness.spawn_labels() == ["api"]
    api = harness.runner.spawn_calls[0]
    assert api.inherit_stdin is True
    assert api.env is not None and api.env["OPENORC_API_PORT"] == "3000"
    assert harness.queue.flushes == 0


def test_app_only_runs_npm_in_app_directory_only(tmp_path: Path) -> None:
    harness = make_harness(tmp_path, config=parse_args(["--app-only"]))
    assert harness.devserver.run() == 0
    assert harness.spawn_labels() == ["app"]
    app = harness.runner.spawn_calls[0]
    assert app.cwd == harness.root / "apps" / "app"
    assert app.argv == ("npm", "run", "dev", "--", "--host", "0.0.0.0", "--port", "8081")
    assert not [call for call in harness.runner.run_calls if call.argv[:1] == ("supabase",)]
    assert harness.queue.flushes == 0


def test_ngrok_started_when_configured(tmp_path: Path) -> None:
    harness = make_harness(
        tmp_path,
        config=parse_args(["--api-only"]),
        env={"NGROK_RESERVED_URL": "https://openorc-test.ngrok.app"},
    )
    assert harness.devserver.run() == 0
    ngrok = next(call for call in harness.runner.spawn_calls if call.label == "ngrok")
    assert ngrok.argv == ("ngrok", "http", "--url=https://openorc-test.ngrok.app", "3000")
    assert ngrok.log_path == NGROK_LOG_PATH


def test_ngrok_skipped_when_not_configured(tmp_path: Path) -> None:
    harness = make_harness(tmp_path, config=parse_args(["--api-only"]))
    assert harness.devserver.run() == 0
    assert not [call for call in harness.runner.spawn_calls if call.label == "ngrok"]
    assert any(
        "NGROK_RESERVED_URL not set" in message for message in harness.log.messages_of("log")
    )


def test_vite_api_base_url_defaulted_only_when_absent(tmp_path: Path) -> None:
    harness = make_harness(tmp_path)
    assert harness.devserver.run() == 0
    app = next(call for call in harness.runner.spawn_calls if call.label == "app")
    assert app.env is not None
    assert app.env["VITE_API_BASE_URL"] == "http://127.0.0.1:3000"

    harness2 = make_harness(
        tmp_path,
        root=tmp_path / "case2",
        env={"VITE_API_BASE_URL": "https://api.example.test"},
    )
    assert harness2.devserver.run() == 0
    app2 = next(call for call in harness2.runner.spawn_calls if call.label == "app")
    assert app2.env is not None
    assert app2.env["VITE_API_BASE_URL"] == "https://api.example.test"


def test_missing_venv_python_fails_with_setup_hint(tmp_path: Path) -> None:
    harness = make_harness(tmp_path)
    (harness.root / ".venv" / "bin" / "python").unlink()
    assert harness.devserver.run() == 1
    assert any("uv sync" in message for message in harness.log.messages_of("error"))
    # Base tool checks precede any Supabase operation.
    assert harness.runner.start_calls == []


def test_nothing_selected_to_run_is_rejected(tmp_path: Path) -> None:
    config = RunConfig(
        include_app=False, include_api=False, include_worker=False, auto_supabase=False
    )
    harness = make_harness(tmp_path, config=config)
    assert harness.devserver.run() == 1
    assert any("Nothing selected to run" in message for message in harness.log.messages_of("error"))


def test_credentials_exported_to_children_never_env_file(tmp_path: Path) -> None:
    harness = make_harness(tmp_path)
    (harness.root / ".env").write_text("NOTE=untouched\n", encoding="utf-8")
    assert harness.devserver.run() == 0

    api = next(call for call in harness.runner.spawn_calls if call.label == "api")
    worker = next(call for call in harness.runner.spawn_calls if call.label == "worker")
    for call in (api, worker):
        env = call.env or {}
        assert env["SUPABASE_URL"] == NATIVE_API_URL
        assert env["SUPABASE_PUBLISHABLE_KEY"] == PUBLISHABLE_KEY
        assert env["SUPABASE_SECRET_KEY"] == DEFAULT_SECRET_KEY
        assert env["DATABASE_URL"] == NATIVE_DB_URL
        assert env["OPENORC_ENV"] == "development"
        # The scoped CLI flag never reaches the application child environment.
        assert "SUPABASE_EXPERIMENTAL_STACK" not in env
    assert api.env is not None and api.env["OPENORC_API_PORT"] == "3000"
    assert worker.env is not None and worker.env["VALKEY_URL"] == QUEUE_MODE_VALKEY_URL

    # Generated stack credentials never reach tracked/generated repo files.
    assert (harness.root / ".env").read_text(encoding="utf-8") == "NOTE=untouched\n"


def test_secrets_never_logged_and_urls_host_only(tmp_path: Path) -> None:
    harness = make_harness(tmp_path)
    assert harness.devserver.run() == 0
    text = harness.log.text()
    assert PUBLISHABLE_KEY not in text
    assert DEFAULT_SECRET_KEY not in text
    assert "localdbsecret" not in text
    assert NATIVE_DB_URL not in text
    assert "postgresql://127.0.0.1" in text


# ---------------------------------------------------------------------------
# Branch-scoped notification-listener DSN (issue #453)
# ---------------------------------------------------------------------------

STALE_LISTENER_DB_URL = "postgresql://stale:stale@other-host:5432/other"


@pytest.mark.parametrize("config_argv", [[], ["--api-only"]])
def test_api_serving_run_exports_local_stack_listener_dsn(
    tmp_path: Path, config_argv: list[str]
) -> None:
    """The API-serving environment receives the local stack's listener DSN.

    The native stack's direct loopback database connection is inherently
    session-capable (no pooler exists), so the listener DSN is the same
    direct connection as DATABASE_URL and always targets this invocation's
    own local stack.
    """
    harness = make_harness(tmp_path, config=parse_args(config_argv))
    assert harness.devserver.run() == 0

    api = next(call for call in harness.runner.spawn_calls if call.label == "api")
    assert api.env is not None
    assert api.env["OPENORC_DB_LISTENER_URL"] == NATIVE_DB_URL
    assert api.env["DATABASE_URL"] == NATIVE_DB_URL


def test_preexisting_listener_dsn_cannot_escape_local_stack_scope(tmp_path: Path) -> None:
    """A supplied listener DSN never redirects the API listener off the local stack."""
    harness = make_harness(
        tmp_path,
        config=parse_args(["--api-only"]),
        env={"OPENORC_DB_LISTENER_URL": STALE_LISTENER_DB_URL},
    )
    assert harness.devserver.run() == 0

    api = harness.runner.spawn_calls[0]
    assert api.env is not None
    assert api.env["OPENORC_DB_LISTENER_URL"] == NATIVE_DB_URL


def test_missing_database_url_fails_closed_without_starting_the_api(
    tmp_path: Path,
) -> None:
    """An incomplete stack report fails closed before the API starts; cleanup runs."""
    output = json.loads(stack_start_output())
    del output["env"]["DB_URL"]
    harness = make_harness(
        tmp_path,
        config=parse_args(["--api-only"]),
        start_output=json.dumps(output),
    )
    assert harness.devserver.run() == 1
    assert harness.spawn_labels() == []
    assert "DB_URL" in harness.log.text()
    # Migrations were never applied against a target the API could not use.
    assert harness.runner.push_calls == []
    # The invocation-owned stack is still destroyed through the single cleanup path.
    assert len(harness.runner.destroy_calls) == 1


def test_no_supabase_never_touches_listener_configuration(tmp_path: Path) -> None:
    """--no-supabase leaves operator-provided listener configuration alone."""
    harness = make_harness(
        tmp_path,
        config=parse_args(["--api-only", "--no-supabase"]),
        env={"OPENORC_DB_LISTENER_URL": STALE_LISTENER_DB_URL},
    )
    assert harness.devserver.run() == 0

    api = harness.runner.spawn_calls[0]
    assert api.env is not None
    assert api.env["OPENORC_DB_LISTENER_URL"] == STALE_LISTENER_DB_URL


def test_worker_only_never_requires_listener_derivation(tmp_path: Path) -> None:
    """Worker-only runs export credentials but never require the listener DSN.

    Worker-only invocations provision Supabase and start no API notification
    listener, so listener derivation is not imposed on them.
    """
    harness = make_harness(tmp_path, config=parse_args(["--worker-only"]))
    assert harness.devserver.run() == 0

    worker = next(call for call in harness.runner.spawn_calls if call.label == "worker")
    assert worker.env is not None
    assert worker.env["DATABASE_URL"] == NATIVE_DB_URL
    assert "OPENORC_DB_LISTENER_URL" not in worker.env


# ---------------------------------------------------------------------------
# Signals: shutdown requests only; one idempotent cleanup path
# ---------------------------------------------------------------------------


def wait_for_app_spawn(harness: Harness) -> None:
    deadline = time.monotonic() + 10.0
    while time.monotonic() < deadline:
        if any(call.label == "app" for call in harness.runner.spawn_calls):
            return
        time.sleep(0.01)
    pytest.fail("devserver did not reach the app foreground")


def test_sigint_requests_shutdown_returns_130_and_cleans_up_once(tmp_path: Path) -> None:
    harness = make_harness(tmp_path, foreground_exit_after_polls=None)
    results: list[int] = []
    thread = threading.Thread(target=lambda: results.append(harness.devserver.run()))
    thread.start()
    try:
        wait_for_app_spawn(harness)
        # A second request must not duplicate or override the first.
        harness.devserver.request_shutdown(signal.SIGINT)
        harness.devserver.request_shutdown(signal.SIGTERM)
    finally:
        thread.join(timeout=15)

    assert not thread.is_alive()
    assert results == [130]

    # The single cleanup path stopped the still-running foreground app first,
    # then worker and API, then the owned queue backend, and destroyed the
    # stack exactly once as the final action.
    assert harness.signal_labels() == ["app", "worker", "api", "queue-backend"]
    assert len(harness.runner.destroy_calls) == 1
    destroy_events = [event for event in harness.events if "stack destroy" in event[1]]
    assert harness.events.index(destroy_events[0]) == len(harness.events) - 1


def test_sigterm_requests_shutdown_returns_143(tmp_path: Path) -> None:
    harness = make_harness(tmp_path, foreground_exit_after_polls=None)
    results: list[int] = []
    thread = threading.Thread(target=lambda: results.append(harness.devserver.run()))
    thread.start()
    try:
        wait_for_app_spawn(harness)
        harness.devserver.request_shutdown(signal.SIGTERM)
    finally:
        thread.join(timeout=15)

    assert not thread.is_alive()
    assert results == [143]
    assert harness.signal_labels() == ["app", "worker", "api", "queue-backend"]


# ---------------------------------------------------------------------------
# Real subprocess supervision primitives
#
# These use real child processes to prove the dangerous contracts: children
# run in their own session, process-group signals reach the child tree, TERM
# escalation to KILL works, and every child is reaped (no zombies).
# ---------------------------------------------------------------------------


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX process-group supervision")
def test_real_child_is_terminated_and_reaped() -> None:
    log = RecordingLogger()
    supervisor = ProcessSupervisor(log, sleep=time.sleep, stop_term_timeout_seconds=2.0)
    child = supervisor.start(
        "sleeper",
        [sys.executable, "-c", "import time; time.sleep(30)"],
        runner=SubprocessRunner(),
    )
    assert child.poll() is None

    started = time.monotonic()
    supervisor.stop_all_reverse()
    elapsed = time.monotonic() - started

    assert child.poll() is not None
    assert elapsed < 10
    assert any("Stopping sleeper" in message for message in log.messages_of("log"))


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX process-group supervision")
def test_real_child_ignoring_sigterm_is_killed(tmp_path: Path) -> None:
    log = RecordingLogger()
    supervisor = ProcessSupervisor(log, sleep=time.sleep, stop_term_timeout_seconds=0.5)
    ready_marker = tmp_path / "stubborn-ready"
    child = supervisor.start(
        "stubborn",
        [
            sys.executable,
            "-c",
            "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); "
            f"open({str(ready_marker)!r}, 'w').close(); time.sleep(30)",
        ],
        runner=SubprocessRunner(),
        log_path=tmp_path / "stubborn.log",
    )
    deadline = time.monotonic() + 10.0
    while not ready_marker.exists() and time.monotonic() < deadline:
        time.sleep(0.05)
    assert ready_marker.exists(), "stubborn child never installed its SIGTERM handler"
    assert child.poll() is None

    supervisor.stop_all_reverse()

    # The child ignored TERM, so only the KILL escalation could end it.
    assert child.poll() is not None
    assert any("forcing" in message for message in log.messages_of("warn"))


# ---------------------------------------------------------------------------
# Regression: owned queue backend is recorded immediately after spawn
#
# Startup failure after stack creation must still invoke cleanup: if the
# ownership guard or readiness probe fails while the spawned child is alive,
# the canonical cleanup path must stop/reap it, remove its temp dir, and
# still destroy the invocation-created native Supabase stack.
# ---------------------------------------------------------------------------


def test_readiness_failure_stops_owned_redis_removes_temp_dir_and_destroys_stack(
    tmp_path: Path,
) -> None:
    # The queue backend never becomes ready; the spawned child stays alive.
    harness = make_harness(tmp_path, queue_responding=False, queue_respond_after_pings=None)
    tmp_dir = tmp_path / "tmp" / f"openorc-redis-{os.getpid()}"

    assert harness.devserver.run() == 1

    errors = harness.log.messages_of("error")
    assert any("did not become ready" in message for message in errors)
    assert any(call.label == "queue-backend" for call in harness.runner.spawn_calls)

    # The owned child was recorded before readiness failed, so cleanup
    # stopped and reaped it (safe even though it never became ready).
    assert ("signal", "queue-backend", signal.SIGTERM) in harness.events
    assert ("wait", "queue-backend", "wait") in harness.events
    assert not tmp_dir.exists()

    # The stack created before the failure is still destroyed.
    assert len(harness.runner.destroy_calls) == 1


# ---------------------------------------------------------------------------
# Regression: cleanup stages are best-effort and destroy is always last
# ---------------------------------------------------------------------------


def test_cleanup_stage_failure_does_not_block_stack_destroy(tmp_path: Path) -> None:
    harness = make_harness(tmp_path)
    # Poison one application child (per-child resilience inside stage 1) and
    # the owned queue-backend child (stage-level guard around stage 2).
    harness.runner.spawn_children["worker"] = FakeChild(
        label="worker", pid=4242, events=harness.events, fail_wait=True
    )
    harness.runner.spawn_children["queue-backend"] = FakeChild(
        label="queue-backend", pid=4243, events=harness.events, fail_wait=True
    )
    tmp_dir = tmp_path / "tmp" / f"openorc-redis-{os.getpid()}"

    assert harness.devserver.run() == 0

    warnings = harness.log.messages_of("warn")
    assert any("Failed to stop worker" in message for message in warnings)
    assert any(
        "Cleanup stage 'owned queue-backend shutdown' failed" in message for message in warnings
    )

    # Later cleanup stages still ran where safe.
    assert ("signal", "api", signal.SIGTERM) in harness.events
    assert ("signal", "queue-backend", signal.SIGTERM) in harness.events
    assert not tmp_dir.exists()

    # Supabase destroy was attempted exactly once and remains the last
    # action; the cleanup failure did not mask the run result.
    assert len(harness.runner.destroy_calls) == 1
    destroy_events = [event for event in harness.events if "stack destroy" in event[1]]
    assert harness.events.index(destroy_events[0]) == len(harness.events) - 1


# ---------------------------------------------------------------------------
# Regression: command resolution is injected (no host-tool dependencies)
# ---------------------------------------------------------------------------


def test_missing_supabase_cli_fails_closed(tmp_path: Path) -> None:
    harness = make_harness(
        tmp_path,
        command_resolver=lambda name: None if name == "supabase" else f"/fake/bin/{name}",
    )
    assert harness.devserver.run() == 1
    assert any(
        "Required command not found on PATH: supabase" in message
        for message in harness.log.messages_of("error")
    )
    assert harness.runner.start_calls == []


def test_missing_npm_fails_closed_when_app_included(tmp_path: Path) -> None:
    harness = make_harness(
        tmp_path,
        command_resolver=lambda name: None if name == "npm" else f"/fake/bin/{name}",
    )
    assert harness.devserver.run() == 1
    assert any(
        "Required command not found on PATH: npm" in message
        for message in harness.log.messages_of("error")
    )
    assert harness.runner.start_calls == []


def test_missing_redis_server_fails_closed(tmp_path: Path) -> None:
    harness = make_harness(
        tmp_path,
        command_resolver=(lambda name: None if name == "redis-server" else f"/fake/bin/{name}"),
    )
    assert harness.devserver.run() == 1
    errors = harness.log.messages_of("error")
    assert any("redis-server is not on PATH" in message for message in errors)
    # The binary check precedes any spawn attempt.
    assert not [call for call in harness.runner.spawn_calls if call.label == "queue-backend"]
    # The stack created before the failure is still destroyed.
    assert len(harness.runner.destroy_calls) == 1


def test_ngrok_binary_missing_warns_and_skips(tmp_path: Path) -> None:
    harness = make_harness(
        tmp_path,
        config=parse_args(["--api-only"]),
        env={"NGROK_RESERVED_URL": "https://openorc-test.ngrok.app"},
        command_resolver=lambda name: None if name == "ngrok" else f"/fake/bin/{name}",
    )
    assert harness.devserver.run() == 0
    assert not [call for call in harness.runner.spawn_calls if call.label == "ngrok"]
    assert any("ngrok not found on PATH" in message for message in harness.log.messages_of("warn"))


# ---------------------------------------------------------------------------
# --testdb: Owner-only command-against-ephemeral-branch mode
# ---------------------------------------------------------------------------


def test_testdb_parses_command_after_separator() -> None:
    config = parse_args(["--testdb", "--", ".venv/bin/python", "-m", "pytest"])
    assert config.testdb_command == (".venv/bin/python", "-m", "pytest")


def test_testdb_flags_after_separator_belong_to_the_command() -> None:
    config = parse_args(["--testdb", "--", "pytest", "--keep-supabase", "-x"])
    assert config.testdb_command == ("pytest", "--keep-supabase", "-x")


@pytest.mark.parametrize(
    "flag",
    [
        "--app-only",
        "--api-only",
        "--worker-only",
        "--no-worker",
        "--no-valkey",
        "--no-ngrok",
        "--no-supabase",
    ],
)
def test_testdb_rejects_surface_selection_flags(flag: str) -> None:
    with pytest.raises(UsageError, match="cannot be combined with --testdb"):
        parse_args(["--testdb", flag, "--", "true"])


@pytest.mark.parametrize("argv", [["--testdb"], ["--testdb", "--"]])
def test_testdb_without_command_runs_canonical_suite(argv: list[str]) -> None:
    config = parse_args(argv)
    assert config.testdb_command == DEFAULT_TESTDB_COMMAND


def test_testdb_command_without_separator_is_a_usage_error() -> None:
    with pytest.raises(UsageError, match="Expected '--'"):
        parse_args(["--testdb", "pytest", "-m", "integration"])


def test_testdb_unknown_option_is_a_usage_error() -> None:
    with pytest.raises(UsageError, match="Unknown parameter"):
        parse_args(["--testdb", "--bogus", "--", "true"])


def test_testdb_provisions_local_stack_runs_command_and_destroys_it(tmp_path: Path) -> None:
    harness = make_harness(
        tmp_path,
        config=parse_args(
            ["--testdb", "--", ".venv/bin/python", "-m", "pytest", "-m", "integration"]
        ),
    )
    assert harness.devserver.run() == 0

    # Only the testdb command runs: no app, API, worker, queue backend, or
    # ngrok; the queue client is never consulted.
    assert harness.spawn_labels() == ["testdb-command"]
    assert harness.queue.ping_count == 0
    assert harness.queue.flushes == 0
    assert harness.queue_factory_urls == []

    start = harness.runner.start_calls[0]
    stack_name = start.argv[4]
    assert stack_name.startswith("openorc-dev-")
    # Postgres-only: every application service is excluded, migrations are
    # applied locally, and no seed data is ever applied.
    exclude_index = start.argv.index("--exclude")
    assert start.argv[exclude_index + 1] == TESTDB_EXCLUSIONS
    push = harness.runner.push_calls[0]
    assert push.argv == ("supabase", "db", "push", "--stack", stack_name, "--yes")
    assert "--include-seed" not in push.argv

    child = harness.runner.spawn_calls[0]
    assert child.argv == (".venv/bin/python", "-m", "pytest", "-m", "integration")
    assert child.inherit_stdin is True
    assert child.env is not None
    # The test connection targets the local stack's direct loopback database.
    assert child.env["OPENORC_TEST_DATABASE_URL"] == NATIVE_DB_URL
    # Only the testdb contract variable is injected: the local URL is never
    # mapped onto application DATABASE_URL or the stack service environment.
    assert "DATABASE_URL" not in child.env
    assert "SUPABASE_URL" not in child.env
    assert "OPENORC_ENV" not in child.env
    assert "VITE_API_BASE_URL" not in child.env

    # Ordering: provisioning+migrations -> child command -> stack destroy,
    # exactly once, last of all.
    kinds = [(event[0], event[1]) for event in harness.events]
    push_index = next(
        index for index, (kind, name) in enumerate(kinds) if kind == "run" and "db push" in name
    )
    spawn_index = next(
        index
        for index, (kind, name) in enumerate(kinds)
        if kind == "spawn" and name == "testdb-command"
    )
    destroy_index = next(
        index
        for index, (kind, name) in enumerate(kinds)
        if kind == "run" and "stack destroy" in name
    )
    assert push_index < spawn_index < destroy_index
    assert len(harness.runner.destroy_calls) == 1
    assert harness.runner.destroy_calls[0].argv == (
        "supabase",
        "stack",
        "destroy",
        "--stack",
        stack_name,
        "--yes",
    )
    # The claim file is released after the successful destroy.
    assert not (harness.root / CLAIM_FILE_NAME).exists()


def test_testdb_provisions_with_postgres_only_stack_output(tmp_path: Path) -> None:
    """Representative Postgres-only response: no application-service URLs or
    keys are published, and the run still succeeds on database facts alone."""
    harness = make_harness(
        tmp_path,
        config=parse_args(["--testdb", "--", "true"]),
        start_output=stack_start_output(postgres_only=True),
    )
    assert harness.devserver.run() == 0
    child = harness.runner.spawn_calls[0]
    assert child.env is not None
    assert child.env["OPENORC_TEST_DATABASE_URL"] == NATIVE_DB_URL
    assert len(harness.runner.destroy_calls) == 1


def test_testdb_bare_form_runs_canonical_suite(tmp_path: Path) -> None:
    harness = make_harness(tmp_path, config=parse_args(["--testdb"]))
    assert harness.devserver.run() == 0
    # The default child command is the canonical persistence suite, run
    # against the local database; the stack is destroyed exactly once.
    assert harness.spawn_labels() == ["testdb-command"]
    child = harness.runner.spawn_calls[0]
    assert child.argv == DEFAULT_TESTDB_COMMAND
    assert child.env is not None
    assert child.env["OPENORC_TEST_DATABASE_URL"] == NATIVE_DB_URL
    assert len(harness.runner.destroy_calls) == 1


def test_testdb_default_command_overrides_marker_exclusion() -> None:
    argv = list(DEFAULT_TESTDB_COMMAND)
    # The repository pytest default (pyproject addopts "-m 'not integration'")
    # excludes integration-marked tests from ordinary runs. The built-in
    # command must replace that default while keeping strict marker checking,
    # then select integration explicitly.
    override_index = argv.index("-o")
    assert argv[override_index + 1] == "addopts=--strict-markers"
    selection_index = argv.index("-m", override_index + 1)
    assert argv[selection_index + 1] == "integration"


def _collect_integration_tests(pytest_args: list[str]) -> tuple[int, list[str]]:
    """Collect the integration tests pytest selects for these args.

    Collection only imports the test modules: no fixture runs, no database is
    contacted, and the suites still skip themselves when
    OPENORC_TEST_DATABASE_URL is absent.
    """
    result = subprocess.run(
        [sys.executable, "-m", "pytest", *pytest_args, "--collect-only", "-q"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    node_lines = [line for line in result.stdout.splitlines() if "tests/integration/" in line]
    return result.returncode, node_lines


def test_testdb_default_command_selects_integration_tests() -> None:
    # Regression guards for Owner runs: the built-in suite must actually
    # select the integration tests against the real repository pytest
    # configuration (the first Owner run saw "0 selected" under the marker
    # default), and the directory target must cover every integration module
    # so future modules run without amending this command.
    returncode, node_lines = _collect_integration_tests(list(DEFAULT_TESTDB_COMMAND)[3:])
    assert returncode == 0
    assert len(node_lines) >= 1
    integration_modules = sorted(
        path.name for path in (REPO_ROOT / "tests" / "integration").glob("test_*.py")
    )
    assert integration_modules, "expected at least one integration module"
    for module in integration_modules:
        assert any(f"tests/integration/{module}" in line for line in node_lines), (
            f"the canonical --testdb suite must select {module}"
        )


def test_ordinary_pytest_defaults_still_exclude_integration_tests() -> None:
    # Pins the DB-free property of ordinary runs: without the --testdb addopts
    # override, the repository default deselects the whole integration
    # directory.
    returncode, node_lines = _collect_integration_tests(["tests/integration"])
    assert node_lines == []
    assert returncode != 0  # nothing selected under the repository default


def test_testdb_database_url_overrides_existing_export(tmp_path: Path) -> None:
    harness = make_harness(
        tmp_path,
        config=parse_args(["--testdb", "--", "env"]),
        env={"OPENORC_TEST_DATABASE_URL": "postgresql://stale:stale@old-host:5432/stale"},
    )
    assert harness.devserver.run() == 0
    child = harness.runner.spawn_calls[0]
    assert child.env is not None
    # The generated local stack URL always wins for the child process.
    assert child.env["OPENORC_TEST_DATABASE_URL"] == NATIVE_DB_URL


def test_testdb_logs_never_contain_credentials_or_full_database_url(tmp_path: Path) -> None:
    harness = make_harness(tmp_path, config=parse_args(["--testdb", "--", "true"]))
    assert harness.devserver.run() == 0
    text = harness.log.text()
    assert "localdbsecret" not in text
    assert NATIVE_DB_URL not in text
    assert PUBLISHABLE_KEY not in text
    assert DEFAULT_SECRET_KEY not in text
    # Host-oriented redaction is the only database reference logged.
    assert "postgresql://127.0.0.1" in text


def test_testdb_child_exit_status_propagates(tmp_path: Path) -> None:
    harness = make_harness(
        tmp_path, config=parse_args(["--testdb", "--", "false"]), foreground_exit_code=7
    )
    assert harness.devserver.run() == 7
    # Child failure still destroys the created stack exactly once.
    assert len(harness.runner.destroy_calls) == 1


def test_testdb_migration_failure_fails_closed_and_cleans_up(tmp_path: Path) -> None:
    harness = make_harness(
        tmp_path, config=parse_args(["--testdb", "--", "true"]), push_returncode=1
    )
    assert harness.devserver.run() == 1
    # Ownership was acquired (stack started) before the failure, so the
    # single cleanup path still destroys exactly that stack; the child
    # command never runs.
    assert len(harness.runner.start_calls) == 1
    assert len(harness.runner.destroy_calls) == 1
    assert harness.spawn_labels() == []
    assert any(
        "Migration application failed" in message for message in harness.log.messages_of("error")
    )


def test_testdb_start_failure_without_stack_state_releases_claim(tmp_path: Path) -> None:
    harness = make_harness(
        tmp_path, config=parse_args(["--testdb", "--", "true"]), start_returncode=1
    )
    assert harness.devserver.run() == 1
    # Reconciliation proved no stack was created by this invocation, so
    # cleanup destroys nothing and releases the claim.
    assert harness.runner.destroy_calls == []
    assert harness.spawn_labels() == []
    assert not (harness.root / CLAIM_FILE_NAME).exists()


def _registered_stack_list_factory(harness: Harness) -> Callable[[RunCall], RunResult]:
    """Dynamic `stack list` result: reports the invocation's own failed-start
    stack as registered once a start call was attempted (the pre-start
    residual scan still sees an empty registry)."""

    def factory(call: RunCall) -> RunResult:
        if not harness.runner.start_calls:
            return RunResult(0, "[]", "")
        name = harness.runner.start_calls[0].argv[4]
        return RunResult(0, json.dumps([{"name": name}]), "")

    return factory


def test_failed_start_reconciles_and_destroys_created_stack(tmp_path: Path) -> None:
    """A failed start that left the invocation-owned stack registered is
    reconciled by exact name and destroyed through the cleanup path."""
    harness = make_harness(tmp_path, start_returncode=1)
    # Registered ahead of the static defaults so both the pre-start residual
    # scan (empty registry) and the post-failure reconciliation (registered)
    # observe the stateful registry through the same factory.
    harness.runner.run_prefix_results.insert(
        0, (("supabase", "stack", "list"), _registered_stack_list_factory(harness))
    )
    assert harness.devserver.run() == 1

    warnings = harness.log.messages_of("warn")
    assert any("Failed stack start left stack" in message for message in warnings)
    assert len(harness.runner.destroy_calls) == 1
    started_name = harness.runner.start_calls[0].argv[4]
    assert harness.runner.destroy_calls[0].argv == (
        "supabase",
        "stack",
        "destroy",
        "--stack",
        started_name,
        "--yes",
    )
    # Ownership was established and the destroy succeeded: claim released.
    assert not (harness.root / CLAIM_FILE_NAME).exists()


def test_failed_start_with_unresolvable_registry_retains_claim(tmp_path: Path) -> None:
    """When the registry cannot resolve ownership after a failed start, the
    claim is retained and manual recovery is reported instead of guessing."""
    harness = make_harness(tmp_path, start_returncode=1)
    # Call 1 (pre-start residual scan) succeeds; call 2 (reconciliation) fails.
    harness.runner.run_once_prefix_results.extend(
        [
            (("supabase", "stack", "list"), RunResult(0, "[]", "")),
            (("supabase", "stack", "list"), RunResult(1, "", "registry unreadable")),
        ]
    )
    assert harness.devserver.run() == 1

    assert harness.runner.destroy_calls == []
    warnings = harness.log.messages_of("warn")
    assert any("stack registry could not be read" in message for message in warnings)
    assert any("claim file is retained" in message for message in warnings)
    assert any("supabase stack destroy --stack" in message for message in warnings)
    assert (harness.root / CLAIM_FILE_NAME).is_file()


def test_testdb_seed_is_never_applied(tmp_path: Path) -> None:
    harness = make_harness(tmp_path, config=parse_args(["--testdb", "--", "true"]), seed_sql=True)
    assert harness.devserver.run() == 0
    # --testdb applies migrations only; seeding stays an ordinary-mode step.
    assert all("--include-seed" not in call.argv for call in harness.runner.push_calls)


def test_testdb_competing_claim_is_rejected_before_provisioning(tmp_path: Path) -> None:
    harness = make_harness(tmp_path, config=parse_args(["--testdb", "--", "true"]))
    (harness.root / CLAIM_FILE_NAME).write_text(
        "pid=999999\nstack=openorc-dev-existing\n", encoding="utf-8"
    )
    assert harness.devserver.run() == 1
    assert harness.runner.start_calls == []
    assert harness.spawn_labels() == []
    assert any(
        "One disposable devserver environment" in message
        for message in harness.log.messages_of("error")
    )


def test_testdb_requires_supabase_binary_but_not_stack_tools(tmp_path: Path) -> None:
    harness = make_harness(
        tmp_path,
        config=parse_args(["--testdb", "--", "true"]),
        command_resolver=(lambda name: None if name == "supabase" else f"/fake/bin/{name}"),
    )
    assert harness.devserver.run() == 1
    assert any(
        "Required command not found on PATH: supabase" in message
        for message in harness.log.messages_of("error")
    )
    # The binary check precedes any Supabase operation.
    assert harness.runner.start_calls == []


def wait_for_testdb_spawn(harness: Harness) -> None:
    deadline = time.monotonic() + 10.0
    while time.monotonic() < deadline:
        if any(call.label == "testdb-command" for call in harness.runner.spawn_calls):
            return
        time.sleep(0.01)
    pytest.fail("devserver did not reach the testdb command")


def test_testdb_child_stopped_and_branch_deleted_on_sigint(tmp_path: Path) -> None:
    harness = make_harness(
        tmp_path,
        config=parse_args(["--testdb", "--", ".venv/bin/python", "-m", "pytest"]),
        foreground_exit_after_polls=None,
    )
    results: list[int] = []
    thread = threading.Thread(target=lambda: results.append(harness.devserver.run()))
    thread.start()
    try:
        wait_for_testdb_spawn(harness)
        harness.devserver.request_shutdown(signal.SIGINT)
    finally:
        thread.join(timeout=15)

    assert not thread.is_alive()
    assert results == [130]
    # The single cleanup path stops the child first, then destroys the stack
    # created by this invocation exactly once, last of all.
    assert harness.signal_labels() == ["testdb-command"]
    assert len(harness.runner.destroy_calls) == 1
    destroy_events = [event for event in harness.events if "stack destroy" in event[1]]
    assert harness.events.index(destroy_events[0]) == len(harness.events) - 1
