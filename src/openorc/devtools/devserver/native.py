"""Ephemeral native local Supabase stack lifecycle for one invocation.

The Docker-free native stack created by THIS invocation is the only stack
this module is allowed to destroy automatically. Credential values are
resolved into child-process environments and are never logged or written
to files.

One disposable devserver environment is supported at a time (issue #469):
a claim file at the repository root guards the whole provisioning,
execution, and cleanup lifecycle. A competing automatic-provisioning run
is rejected before any CLI call, and residual devserver-owned stacks are
reported for manual cleanup instead of being adopted or destroyed.
"""

from __future__ import annotations

import json
import os
import re
import time
from collections.abc import Callable, Mapping, MutableMapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlsplit

from openorc.devtools.devserver.errors import DevserverError
from openorc.devtools.devserver.logging import Logger, redact_url, sanitize_cli_error
from openorc.devtools.devserver.processes import ProcessRunner, RunResult

STACK_NAME_PREFIX = "openorc-dev"
CLAIM_FILE_NAME = ".openorc-devserver-supabase.lock"

# The experimental stack backend is selected per invocation, never through
# the project configuration: committing `experimental.stack = true` to
# supabase/config.toml would reroute the top-level `supabase
# start/stop/status` commands for every developer. This mapping is applied
# only to the CLI subprocesses this manager starts; it never reaches the
# exported application child-process environment.
CLI_ENVIRONMENT_OVERRIDE = "SUPABASE_EXPERIMENTAL_STACK"
CLI_ENVIRONMENT: Mapping[str, str] = {CLI_ENVIRONMENT_OVERRIDE: "1"}

# Normal runs keep exactly the services the selected application surfaces
# need: Postgres plus Auth behind the shared API gateway (SUPABASE_URL for
# the Auth issuer/JWKS source and the publishable/secret key contract).
# Everything else stays disabled; the database itself is mandatory and
# cannot be excluded.
NORMAL_EXCLUDED_SERVICES: tuple[str, ...] = (
    "realtime",
    "storage",
    "functions",
    "studio",
    "mail",
    "analytics",
    "pooler",
)
# --testdb is Postgres-only: every non-database capability stays disabled.
# The database baseline (Auth schema, roles/grants, Vault, extensions) is
# database-level content and is present without the Auth service.
TESTDB_EXCLUDED_SERVICES: tuple[str, ...] = (*NORMAL_EXCLUDED_SERVICES, "rest", "auth")

READY_PROBE_MAX_ATTEMPTS = 3
READY_PROBE_SLEEP_SECONDS = 2.0

_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "::1", "localhost"})
_POSTGRES_SCHEMES = frozenset({"postgres", "postgresql"})
_HTTP_SCHEMES = frozenset({"http", "https"})


def _make_stack_name(env: Mapping[str, str]) -> str:
    """Unique per invocation so two devserver runs never share a stack."""
    user_part = re.sub(r"[^a-z0-9-]+", "-", env.get("USER", "owner").lower()) or "owner"
    timestamp = time.strftime("%Y%m%d%H%M%S")
    return f"{STACK_NAME_PREFIX}-{user_part}-{timestamp}-{os.getpid()}"


def _collect_strings(value: object) -> set[str]:
    """Every string reachable in a decoded JSON document (schema-agnostic)."""
    if isinstance(value, str):
        return {value}
    found: set[str] = set()
    if isinstance(value, dict):
        for key, item in value.items():
            found |= _collect_strings(key)
            found |= _collect_strings(item)
    elif isinstance(value, list):
        for item in value:
            found |= _collect_strings(item)
    return found


def _validate_url_against_endpoints(
    url: str,
    endpoint_pairs: set[tuple[str, int | None]],
    schemes: frozenset[str],
    kind: str,
) -> None:
    """Require an exported connection URL to target a verified endpoint.

    The endpoint inventory is the CLI-verified set of loopback listeners; an
    exported URL is only trusted when it actually points at one of them
    (explicit port must match an endpoint's address+port, a portless URL
    must at least target a verified address). The URL value itself is never
    included in diagnostics.
    """
    try:
        parts = urlsplit(url)
        port = parts.port
    except ValueError as error:
        raise DevserverError(
            f"{kind} is not a parseable URL; refusing an unverified connection target ({error})."
        ) from error
    host = parts.hostname or ""
    if parts.scheme not in schemes or host not in _LOOPBACK_HOSTS:
        raise DevserverError(
            f"{kind} ({redact_url(url)}) does not target a verified loopback "
            "endpoint; refusing an unverified connection target."
        )
    if port is not None:
        if (host, port) not in endpoint_pairs:
            raise DevserverError(
                f"{kind} ({redact_url(url)}) does not match any verified local "
                "stack endpoint; refusing an unverified connection target."
            )
    elif not any(address == host for address, _ in endpoint_pairs):
        raise DevserverError(
            f"{kind} ({redact_url(url)}) does not match any verified local "
            "stack endpoint; refusing an unverified connection target."
        )


@dataclass(frozen=True)
class StackEnvironment:
    """Parsed connection facts of one started native local stack."""

    api_url: str = ""
    database_url: str = ""
    publishable_key: str = ""
    secret_key: str = ""

    @property
    def listener_database_url(self) -> str:
        """Direct loopback database URL for the API notification listener.

        The native stack publishes a direct PostgreSQL endpoint (no pooler),
        which is inherently session-capable, so the listener DSN is the same
        direct connection as DATABASE_URL.
        """
        return self.database_url

    @property
    def runtime_overrides(self) -> dict[str, str]:
        return {
            "SUPABASE_URL": self.api_url,
            "DATABASE_URL": self.database_url,
            "SUPABASE_PUBLISHABLE_KEY": self.publishable_key,
            "SUPABASE_SECRET_KEY": self.secret_key,
        }


def parse_stack_start_output(raw: str, *, postgres_only: bool = False) -> StackEnvironment:
    """Parse `supabase stack start --output-format json` output.

    Fails closed on unexpected output, a non-native runtime report, any
    non-loopback endpoint, or missing connection facts. The native stack is
    a loopback-only development target; anything else is refused rather
    than guessed at.

    Postgres-only stacks (the --testdb path) publish no application-service
    URLs or API keys — the pinned CLI omits values for disabled members — so
    only the database connection facts are required there. Normal
    application provisioning additionally requires the API URL and the
    publishable/secret key contract. Every exported connection URL is
    validated against the verified endpoint inventory, not merely accepted
    from the variable map.
    """
    try:
        payload = json.loads(raw)
    except json.JSONDecodeError as error:
        raise DevserverError(
            "Supabase stack start did not return machine-readable JSON; refusing "
            f"to use an unverified local stack target ({error})."
        ) from error
    if not isinstance(payload, dict):
        raise DevserverError(
            "Supabase stack start returned unexpected JSON (not an object); "
            "refusing to use an unverified local stack target."
        )

    runtime = payload.get("runtime")
    if runtime != "native":
        raise DevserverError(
            "Supabase stack start reported a non-native runtime "
            f"({runtime!r}); the devserver requires an explicitly native, "
            "Docker-free local stack."
        )

    endpoints = payload.get("endpoints")
    if not isinstance(endpoints, dict) or not endpoints:
        raise DevserverError(
            "Supabase stack start reported no service endpoints; refusing to "
            "use an unverified local stack target."
        )
    endpoint_pairs: set[tuple[str, int | None]] = set()
    for endpoint_name, endpoint in sorted(endpoints.items()):
        address = endpoint.get("address") if isinstance(endpoint, dict) else None
        if address not in _LOOPBACK_HOSTS:
            raise DevserverError(
                f"Supabase stack endpoint {endpoint_name!r} is not loopback-only "
                f"(address: {address!r}); refusing to use a non-loopback local stack."
            )
        port = endpoint.get("port") if isinstance(endpoint, dict) else None
        endpoint_pairs.add((address, port if isinstance(port, int) else None))

    values = payload.get("env")
    if not isinstance(values, dict):
        raise DevserverError(
            "Supabase stack start returned no connection variable map; refusing "
            "to use an unverified local stack target."
        )

    def required(name: str) -> str:
        value = values.get(name)
        if not isinstance(value, str) or not value:
            raise DevserverError(
                f"Supabase stack start did not report {name}; refusing to start "
                "the stack against an unresolved local target."
            )
        return value

    database_url = required("DB_URL")
    _validate_url_against_endpoints(database_url, endpoint_pairs, _POSTGRES_SCHEMES, "DB_URL")
    if postgres_only:
        return StackEnvironment(database_url=database_url)

    api_url = required("API_URL")
    _validate_url_against_endpoints(api_url, endpoint_pairs, _HTTP_SCHEMES, "API_URL")
    return StackEnvironment(
        api_url=api_url,
        database_url=database_url,
        publishable_key=required("PUBLISHABLE_KEY"),
        secret_key=required("SECRET_KEY"),
    )


class NativeSupabaseManager:
    """Ephemeral native local stack lifecycle for one devserver invocation."""

    def __init__(
        self,
        *,
        runner: ProcessRunner,
        root: Path,
        env: Mapping[str, str],
        log: Logger,
        sleep: Callable[[float], None],
    ) -> None:
        self._runner = runner
        self._root = root
        self._env = env
        self._log = log
        self._sleep = sleep
        self._stack_name: str | None = None
        self._claimed = False
        self._created = False
        self._start_failed = False
        self._environment: StackEnvironment | None = None

    # -- CLI plumbing -------------------------------------------------------

    def _run_cli(self, argv: list[str], *, capture: bool = True) -> RunResult:
        """Run one Supabase CLI command with the scoped stack-backend flag.

        The override is applied to this subprocess only and never merges
        into the exported application child-process environment.
        """
        merged = dict(self._env)
        merged.update(CLI_ENVIRONMENT)
        return self._runner.run(["supabase", *argv], env=merged, capture=capture)

    def _claim_file(self) -> Path:
        return self._root / CLAIM_FILE_NAME

    # -- CLI pin ------------------------------------------------------------

    def verify_cli_pin(self) -> None:
        """Enforce strict equality with the supabase/cli-version repository pin."""
        pin_path = self._root / "supabase" / "cli-version"
        if not pin_path.is_file():
            raise DevserverError("CLI version pin file missing: supabase/cli-version")
        pinned = "".join(pin_path.read_text(encoding="utf-8").split())
        if not pinned:
            raise DevserverError("CLI version pin file is empty: supabase/cli-version")

        result = self._runner.run(["supabase", "--version"])
        if result.returncode != 0:
            raise DevserverError(
                "supabase --version exited with a non-zero status; cannot verify the "
                "installed CLI version."
            )

        normalized = result.stdout.strip()
        if normalized.lower().startswith("supabase "):
            normalized = normalized[len("supabase ") :].strip()
        normalized = normalized.removeprefix("v")

        semver_re = r"^[0-9]+(\.[0-9]+)+(-[0-9A-Za-z.-]+)?(\+[0-9A-Za-z.-]+)?$"
        if not normalized or re.match(semver_re, normalized) is None:
            raise DevserverError(
                "Could not determine the installed Supabase CLI version from unexpected "
                f"--version output: {result.stdout.strip() or '<empty>'}."
            )
        if normalized != pinned:
            raise DevserverError(
                f"Supabase CLI version mismatch: installed {normalized}, repository pin {pinned}. "
                "Align your Supabase CLI with the repository pin (see docs/supabase-migrations.md)."
            )
        self._log.log(f"Supabase CLI version OK: {normalized}")

    # -- exclusivity guard --------------------------------------------------

    def _acquire_exclusivity(self, stack_name: str) -> None:
        """Claim the single devserver Supabase environment, or fail closed.

        The claim file is created atomically before any provisioning and is
        released only by the cleanup path after the invocation-owned stack
        was destroyed (or when nothing was created). A crashed or
        failed-cleanup run leaves it behind on purpose: the next run is
        rejected with manual recovery instructions instead of silently
        adopting the residual environment.
        """
        path = self._claim_file()
        payload = (
            f"pid={os.getpid()}\n"
            f"stack={stack_name}\n"
            f"started={datetime.now(UTC).isoformat(timespec='seconds')}\n"
        )
        try:
            descriptor = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        except FileExistsError:
            try:
                existing = path.read_text(encoding="utf-8").strip()
            except OSError:
                existing = "<unreadable>"
            raise DevserverError(
                "Another devserver Supabase environment is active or was not cleaned "
                f"up: {path} already exists ({existing or 'no details'}). "
                "One disposable devserver environment is supported at a time. "
                "Recover manually: verify the recorded process is no longer running, "
                "destroy the residual stack with `supabase stack destroy --stack "
                "<name> --yes`, remove the claim file, and run again."
            ) from None
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            handle.write(payload)
        self._claimed = True

    def _release_exclusivity(self) -> None:
        if not self._claimed:
            return
        try:
            self._claim_file().unlink()
        except OSError as error:
            self._log.warn(
                f"Failed to remove the devserver claim file {self._claim_file()}: {error}. "
                "Remove it manually before the next devserver run."
            )
            return
        self._claimed = False

    def _reject_residual_devserver_stacks(self) -> None:
        """Fail closed when devserver-owned stacks already exist locally.

        The stack registry is scanned schema-agnostically: every string in
        the decoded JSON is compared against the devserver-owned name
        prefix, so residual stacks are found regardless of the exact output
        shape. They are never adopted, reset, or destroyed here; the run is
        rejected with manual cleanup instructions.
        """
        result = self._run_cli(["stack", "list", "--output-format", "json"])
        if result.returncode != 0:
            raise DevserverError(
                "Could not list local Supabase stacks to verify that no devserver "
                "environment is already present; refusing to provision. "
                f"CLI diagnostic: {sanitize_cli_error(result.stderr, self._env) or '<none>'}"
            )
        try:
            payload = json.loads(result.stdout)
        except json.JSONDecodeError as error:
            raise DevserverError(
                f"Supabase stack list returned unexpected output; refusing to provision ({error})."
            ) from error
        residual = sorted(
            name for name in _collect_strings(payload) if name.startswith(STACK_NAME_PREFIX + "-")
        )
        if residual:
            raise DevserverError(
                "Residual devserver-owned local Supabase stack(s) exist: "
                + ", ".join(residual)
                + ". One disposable devserver environment is supported at a time; "
                "destroy each with `supabase stack destroy --stack <name> --yes` "
                "and remove the devserver claim file before running again. "
                "Residual stacks are never adopted or destroyed automatically."
            )

    def _reject_existing_stack(self, stack_name: str) -> None:
        """Refuse to attach to an existing stack with the target name."""
        result = self._run_cli(["stack", "status", "--stack", stack_name])
        if result.returncode == 0:
            raise DevserverError(
                f"Local Supabase stack '{stack_name}' already exists; refusing to "
                "attach to, reset, or stop it. Existing or foreign stacks are never "
                "adopted by the devserver."
            )

    # -- provisioning -------------------------------------------------------

    @property
    def stack_name(self) -> str | None:
        return self._stack_name

    def provision(self, *, postgres_only: bool) -> StackEnvironment:
        """Provision this invocation's disposable native local stack.

        Order: CLI pin, exclusivity claim, residual-stack scan, own-name
        existence guard, explicit native start, bounded readiness probe.
        Every failure before a successful start leaves no stack behind; the
        single cleanup path releases the claim.
        """
        self.verify_cli_pin()
        stack_name = _make_stack_name(self._env)
        self._acquire_exclusivity(stack_name)
        self._stack_name = stack_name
        self._log.log(f"Provisioning ephemeral native local Supabase stack: {stack_name}")

        self._reject_residual_devserver_stacks()
        self._reject_existing_stack(stack_name)

        excluded = TESTDB_EXCLUDED_SERVICES if postgres_only else NORMAL_EXCLUDED_SERVICES
        purpose = "Postgres-only (--testdb)" if postgres_only else "application"
        self._log.log(
            f"Starting native local stack ({purpose}; disabled: {', '.join(excluded)})..."
        )
        result = self._run_cli(
            [
                "stack",
                "start",
                "--stack",
                stack_name,
                "--runtime",
                "native",
                "--exclude",
                ",".join(excluded),
                "--output-format",
                "json",
            ]
        )
        if result.returncode != 0:
            # Ownership is uncertain: the CLI may have created persistent stack
            # state under this invocation's exact name before failing. The
            # cleanup path reconciles that exact name (see
            # _reconcile_failed_start); it is never assumed destroyed here.
            self._start_failed = True
            raise DevserverError(
                "Supabase native stack start failed; refusing to continue without a "
                "verified local environment. CLI diagnostic: "
                f"{sanitize_cli_error(result.stderr, self._env) or '<none>'}"
            )
        # The stack now exists, so the single cleanup path must destroy it even
        # when the output parsing below fails closed.
        self._created = True
        environment = parse_stack_start_output(result.stdout, postgres_only=postgres_only)
        self._environment = environment
        self._log.log(
            f"Native local stack is up (database: {redact_url(environment.database_url)})."
        )

        self._wait_until_ready(stack_name)
        return environment

    def _wait_until_ready(self, stack_name: str) -> None:
        """Bounded readiness probe before handing connections to consumers.

        `stack start` returns only when the stack is ready; this probe
        confirms the database actually answers SQL through the CLI's own
        local stack tooling before migrations run.
        """
        for attempt in range(1, READY_PROBE_MAX_ATTEMPTS + 1):
            probe = self._run_cli(["migration", "list", "--stack", stack_name])
            if probe.returncode == 0:
                self._log.log("Native local stack is ready.")
                return
            if attempt < READY_PROBE_MAX_ATTEMPTS:
                self._log.log(
                    f"Native local stack not answering yet (attempt {attempt}/"
                    f"{READY_PROBE_MAX_ATTEMPTS}); waiting "
                    f"{READY_PROBE_SLEEP_SECONDS:g}s..."
                )
                self._sleep(READY_PROBE_SLEEP_SECONDS)
        raise DevserverError(
            f"Native local stack '{stack_name}' did not answer within "
            f"{READY_PROBE_MAX_ATTEMPTS} readiness attempts; refusing to apply "
            "migrations or start consumers against an unready database."
        )

    # -- credentials --------------------------------------------------------

    def export_runtime_credentials(self, env: MutableMapping[str, str]) -> None:
        """Export resolved local-stack credentials into the child environment.

        Values are never written to .env or any tracked/generated file.
        """
        environment = self._environment
        if environment is None:
            raise DevserverError(
                "Native local stack credentials were not resolved for this invocation."
            )
        if not environment.api_url:
            raise DevserverError(
                "Native local stack did not report an API URL; refusing to start the "
                "stack against an unresolved target."
            )
        if not environment.database_url:
            raise DevserverError(
                "Native local stack did not report a database URL; refusing to start the stack."
            )
        if not environment.publishable_key:
            raise DevserverError(
                "Native local stack API keys could not be resolved: PUBLISHABLE_KEY "
                "was absent from the stack output."
            )
        if not environment.secret_key:
            raise DevserverError(
                "Native local stack API keys could not be resolved: SECRET_KEY was "
                "absent from the stack output."
            )
        env.update(environment.runtime_overrides)
        self._log.log(
            "Local stack credentials exported for this process tree "
            f"(API URL: {environment.api_url}, database: "
            f"{redact_url(environment.database_url)})."
        )

    # -- migrations and seed ------------------------------------------------

    def apply_migrations(self) -> None:
        """Apply current-checkout committed migrations to the local stack.

        The CLI's supported local `db push` path targets this invocation's
        own stack; the hosted migration helper is deliberately bypassed for
        local provisioning.
        """
        stack_name = self._require_stack()
        self._log.log(f"Applying current repository migrations to local stack '{stack_name}'...")
        result = self._run_cli(["db", "push", "--stack", stack_name, "--yes"], capture=False)
        if result.returncode != 0:
            raise DevserverError(
                f"Migration application failed for local stack '{stack_name}'; refusing "
                "to start the stack against a partially migrated target."
            )

    def apply_seed_if_present(self) -> None:
        """Apply representative non-production seed data when seed.sql exists."""
        if not (self._root / "supabase" / "seed.sql").is_file():
            self._log.log("No supabase/seed.sql present; skipping seed.")
            return
        stack_name = self._require_stack()
        self._log.log("Applying Supabase development seed data...")
        # Migrations were already applied, so this push is a migration no-op
        # plus the seed. The target is this invocation's own disposable
        # local stack, selected explicitly with --stack. Fails hard on error
        # (migration-first policy).
        result = self._run_cli(
            ["db", "push", "--stack", stack_name, "--yes", "--include-seed"],
            capture=False,
        )
        if result.returncode != 0:
            raise DevserverError(
                "Seed data did not apply cleanly; failing hard (migration-first policy)."
            )

    def _require_stack(self) -> str:
        if self._stack_name is None:
            raise DevserverError("No native local stack was provisioned by this invocation.")
        return self._stack_name

    # -- cleanup ------------------------------------------------------------

    def _reconcile_failed_start(self) -> bool:
        """Reconcile stack state after a failed start; False when uncertain.

        The exact attempted stack name is looked up in the registry: a
        registered stack is this invocation's own (the name is unique per
        invocation and was claimed by this run), so it is marked created and
        destroyed by the caller; a definitively absent stack means nothing
        was created and the claim can be released. A registry that cannot be
        resolved keeps the outcome uncertain: the claim is retained and
        manual recovery is reported rather than guessed.
        """
        stack_name = self._stack_name or ""
        result = self._run_cli(["stack", "list", "--output-format", "json"])
        if result.returncode != 0:
            self._log.warn(
                f"Native stack start failed and the stack registry could not be read "
                f"to reconcile stack '{stack_name}'. The devserver claim file is "
                "retained so no other run can start against a possibly residual "
                "environment. Recover manually: check `supabase stack list`, destroy "
                "the stack if present with `supabase stack destroy --stack "
                f"{stack_name} --yes`, then remove {self._claim_file()} and run again."
            )
            return False
        try:
            payload = json.loads(result.stdout)
        except json.JSONDecodeError as error:
            self._log.warn(
                f"Native stack start failed and the stack registry returned unexpected "
                f"output ({error}); ownership of stack '{stack_name}' could not be "
                "reconciled. The devserver claim file is retained so no other run can "
                "start against a possibly residual environment. Recover manually: "
                "check `supabase stack list`, destroy the stack if present with "
                f"`supabase stack destroy --stack {stack_name} --yes`, then remove "
                f"{self._claim_file()} and run again."
            )
            return False
        if stack_name not in _collect_strings(payload):
            self._log.log(
                f"Failed stack start left no stack '{stack_name}' behind; releasing the claim."
            )
            return True
        self._log.warn(
            f"Failed stack start left stack '{stack_name}' behind; destroying "
            "this invocation-owned stack."
        )
        self._created = True
        return True

    def destroy_if_created(self) -> None:
        """Destroy only this invocation's stack; then release the claim.

        The claim file is released only after the invocation-owned stack was
        successfully destroyed (or nothing was created). When the destroy
        fails, the claim is deliberately retained so no competing run can
        start against the residual environment; the warning names the exact
        stack and the manual recovery steps.

        A failed `stack start` is ownership-uncertain: the CLI may have left
        persistent stack state under this invocation's exact name. The exact
        name is reconciled through the stack registry before the claim is
        released (see _reconcile_failed_start); an unresolvable outcome
        retains the claim and reports manual recovery.
        """
        destroyed = True
        if (
            not self._created
            and self._start_failed
            and self._stack_name is not None
            and not self._reconcile_failed_start()
        ):
            return  # uncertain ownership: claim retained, recovery reported
        if self._created and self._stack_name is not None:
            self._log.log(f"Destroying ephemeral native local Supabase stack: {self._stack_name}")
            result = self._run_cli(
                ["stack", "destroy", "--stack", self._stack_name, "--yes"],
                capture=False,
            )
            if result.returncode != 0:
                destroyed = False
                self._log.warn(
                    f"Failed to destroy native local Supabase stack: {self._stack_name}. "
                    "The devserver claim file is retained so no other run can start "
                    "against the residual environment. Recover manually: destroy the "
                    f"stack with `supabase stack destroy --stack {self._stack_name} "
                    f"--yes`, then remove {self._claim_file()} and run again."
                )
            else:
                self._created = False
        if self._claimed and destroyed:
            self._release_exclusivity()
