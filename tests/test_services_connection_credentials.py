"""Deterministic tests for the Connection control-credential service (issue #55).

The ordinary suite cannot execute Postgres: canned rows and a scripted fake
connection seam prove the validation-before-mutation rule, the Owner
authorization composition, the atomic configure/rotate flows at the SQL
level, the fail-closed resolution states, the secret-bearing redaction, and
that application errors never contain credential material. Durable Vault
behavior is proven against a real Supabase branch by the integration-marked
suite.
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any, cast

import pytest
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from openorc.observability import (
    CONNECTION_ID,
    OPERATION,
    WORKSPACE_ID,
    injected_tracer_source,
)
from openorc.persistence import runtime_control_secrets
from openorc.persistence.pool import DatabasePool
from openorc.services import connection_credentials, connection_provisioning
from openorc.services.connection_authority import TRUSTED_CONFIGURATION_AUTHORITY
from openorc.services.connection_credentials import ControlEndpointSecret
from openorc.services.errors import (
    AuthorizationError,
    ConflictError,
    InvalidCommandError,
    NotFoundError,
)

_OBSERVED = datetime(2026, 9, 21, 12, 0, 0, tzinfo=UTC)

_CREDENTIAL = "s3cr3t-credential-value"
_ROTATED_CREDENTIAL = "n3w-creden7i4l-v4lu3"

# The account-deletion Owner-mutation barrier (issue #97) composes as the
# FIRST database read of every configure/rotate flow; the scripted result
# row for an operational account carries the all-NULL attempt-state tuple.
_GUARD_OPERATIONAL_ROW = (None, None, None)


class FakeCursor:
    """Returns one canned row, like a psycopg cursor."""

    def __init__(self, row: tuple[Any, ...] | None) -> None:
        self._row = row

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._row


class ScriptedConnection:
    """Plays back canned statement results in order, recording executed SQL."""

    def __init__(self, results: list[tuple[Any, ...] | None]) -> None:
        self.results = list(results)
        self.executed: list[tuple[str, tuple[Any, ...] | None]] = []

    def execute(self, sql: str, params: tuple[Any, ...] | None = None) -> FakeCursor:
        self.executed.append((sql, params))
        return FakeCursor(self.results.pop(0))

    @contextmanager
    def transaction(self) -> Iterator[None]:
        # Supports composed_transaction's outer transaction entry and the
        # nested repository scopes under it.
        yield


class FakePool:
    """Emulates psycopg_pool ConnectionPool.connection() semantics."""

    def __init__(self, conn: ScriptedConnection) -> None:
        self._conn = conn

    def connection(self) -> Any:
        @contextmanager
        def managed() -> Iterator[ScriptedConnection]:
            yield self._conn

        return managed()

    def close(self) -> None:
        raise AssertionError("credential service tests never close pools")


def _pool(conn: ScriptedConnection) -> DatabasePool:
    return cast(DatabasePool, FakePool(conn))


def _ws_row(owner_profile_id: Any) -> tuple[Any, ...]:
    return (uuid.uuid4(), owner_profile_id, "platform", _OBSERVED, _OBSERVED, 5, "", None)


def _connection_row(
    workspace_id: Any,
    *,
    connection_id: Any = None,
    auth_reference: str | None = None,
    enabled: bool = True,
    owner_editable: bool = True,
    retired: bool = False,
) -> tuple[Any, ...]:
    return (
        uuid.uuid4() if connection_id is None else connection_id,
        workspace_id,
        "cline",
        "primary cline hub",
        {},
        1,
        enabled,
        owner_editable,
        auth_reference,
        _OBSERVED,
        _OBSERVED,
        retired,
    )


def test_configure_rejects_invalid_credentials_before_any_mutation() -> None:
    profile_id = uuid.uuid4()

    for bad in (None, 123, b"s3cr3t", ""):
        conn = ScriptedConnection([])
        with pytest.raises(InvalidCommandError):
            connection_credentials.configure_connection_credential(
                _pool(conn),
                profile_id=profile_id,
                workspace_id=uuid.uuid4(),
                connection_id=uuid.uuid4(),
                credential=bad,  # type: ignore[arg-type]
            )
        # Validation precedes every mutation: no ownership read, no row lock,
        # no Vault call, and no Connection write happened at all.
        assert conn.executed == []


def test_rotate_rejects_invalid_credentials_before_any_mutation() -> None:
    profile_id = uuid.uuid4()

    for bad in (None, 123, b"s3cr3t", ""):
        conn = ScriptedConnection([])
        with pytest.raises(InvalidCommandError):
            connection_credentials.rotate_connection_credential(
                _pool(conn),
                profile_id=profile_id,
                workspace_id=uuid.uuid4(),
                connection_id=uuid.uuid4(),
                credential=bad,  # type: ignore[arg-type]
            )
        assert conn.executed == []


def test_configure_preserves_non_empty_values_verbatim() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    secret_id = uuid.uuid4()
    locked = _connection_row(workspace_id)
    reference = runtime_control_secrets.encode_connection_auth_reference(secret_id)
    updated = _connection_row(workspace_id, auth_reference=reference)
    conn = ScriptedConnection(
        [
            _GUARD_OPERATIONAL_ROW,
            _ws_row(profile_id),
            locked,
            (secret_id,),
            updated,
        ]
    )

    connection_credentials.configure_connection_credential(
        _pool(conn),
        profile_id=profile_id,
        workspace_id=workspace_id,
        connection_id=locked[0],
        credential="  spaced value  ",
    )

    create_sql, create_params = conn.executed[3]
    assert create_sql == "select vault.create_secret(%s, null, %s)"
    assert create_params is not None
    # No stripping or normalization: credential bytes are meaningful.
    assert create_params[0] == "  spaced value  "


def test_configure_creates_the_secret_and_installs_the_reference_atomically() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    secret_id = uuid.uuid4()
    locked = _connection_row(workspace_id)
    reference = runtime_control_secrets.encode_connection_auth_reference(secret_id)
    updated = _connection_row(workspace_id, auth_reference=reference)
    conn = ScriptedConnection(
        [
            _GUARD_OPERATIONAL_ROW,
            _ws_row(profile_id),
            locked,
            (secret_id,),
            updated,
        ]
    )

    result = connection_credentials.configure_connection_credential(
        _pool(conn),
        profile_id=profile_id,
        workspace_id=workspace_id,
        connection_id=locked[0],
        credential=_CREDENTIAL,
    )

    assert result.auth_reference == reference
    # One composed transaction: ownership gate, row-locked read, Vault secret
    # creation, then the opaque reference install.
    ownership_sql, _ = conn.executed[1]
    assert "from openorc.workspaces where id = %s" in ownership_sql
    lock_sql, _ = conn.executed[2]
    assert "for update" in lock_sql
    create_sql, create_params = conn.executed[3]
    assert create_sql == "select vault.create_secret(%s, null, %s)"
    assert create_params is not None
    assert create_params[0] == _CREDENTIAL
    install_sql, install_params = conn.executed[4]
    assert "update openorc.connections" in install_sql
    assert "set auth_reference = %s" in install_sql
    assert install_params == (reference, locked[0])


def test_configure_conflicts_when_a_credential_is_already_configured() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    locked = _connection_row(
        workspace_id,
        auth_reference=runtime_control_secrets.encode_connection_auth_reference(uuid.uuid4()),
    )
    conn = ScriptedConnection([_GUARD_OPERATIONAL_ROW, _ws_row(profile_id), locked])

    with pytest.raises(ConflictError):
        connection_credentials.configure_connection_credential(
            _pool(conn),
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=locked[0],
            credential=_CREDENTIAL,
        )

    # Barrier read, ownership gate, and locked read ran; no Vault secret was created.
    assert len(conn.executed) == 3
    assert all("vault.create_secret" not in sql for sql, _ in conn.executed)


def test_configure_fails_closed_for_missing_and_cross_workspace_connections() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    other_workspace = uuid.uuid4()

    missing = ScriptedConnection([_GUARD_OPERATIONAL_ROW, _ws_row(profile_id), None])
    with pytest.raises(NotFoundError):
        connection_credentials.configure_connection_credential(
            _pool(missing),
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=uuid.uuid4(),
            credential=_CREDENTIAL,
        )
    assert len(missing.executed) == 3
    assert all("vault" not in sql for sql, _ in missing.executed)

    other_row = _connection_row(other_workspace)
    cross = ScriptedConnection([_GUARD_OPERATIONAL_ROW, _ws_row(profile_id), other_row])
    with pytest.raises(NotFoundError):
        connection_credentials.configure_connection_credential(
            _pool(cross),
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=other_row[0],
            credential=_CREDENTIAL,
        )
    assert len(cross.executed) == 3
    assert all("vault" not in sql for sql, _ in cross.executed)


def test_configure_fails_closed_for_non_owners() -> None:
    conn = ScriptedConnection([_GUARD_OPERATIONAL_ROW, _ws_row(uuid.uuid4())])

    with pytest.raises(NotFoundError):
        connection_credentials.configure_connection_credential(
            _pool(conn),
            profile_id=uuid.uuid4(),
            workspace_id=uuid.uuid4(),
            connection_id=uuid.uuid4(),
            credential=_CREDENTIAL,
        )

    # The barrier and ownership-gate reads ran; nothing else was attempted.
    assert len(conn.executed) == 2


def test_rotate_updates_the_secret_in_place_and_keeps_the_reference() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    secret_id = uuid.uuid4()
    reference = runtime_control_secrets.encode_connection_auth_reference(secret_id)
    locked = _connection_row(workspace_id, auth_reference=reference)
    conn = ScriptedConnection([_GUARD_OPERATIONAL_ROW, _ws_row(profile_id), locked, (1,), (None,)])

    result = connection_credentials.rotate_connection_credential(
        _pool(conn),
        profile_id=profile_id,
        workspace_id=workspace_id,
        connection_id=locked[0],
        credential=_ROTATED_CREDENTIAL,
    )

    assert result.auth_reference == reference
    # In-place update: the Vault function is called with the exact secret id
    # and the new value; the Connection row is never rewritten.
    assert len(conn.executed) == 5
    existence_sql, _ = conn.executed[3]
    assert existence_sql == "select 1 from vault.secrets where id = %s"
    update_sql, update_params = conn.executed[4]
    assert update_sql == "select vault.update_secret(%s, %s)"
    assert update_params == (secret_id, _ROTATED_CREDENTIAL)
    assert all("update openorc.connections" not in sql for sql, _ in conn.executed)


def test_rotate_conflicts_without_a_configured_credential() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    locked = _connection_row(workspace_id, auth_reference=None)
    conn = ScriptedConnection([_GUARD_OPERATIONAL_ROW, _ws_row(profile_id), locked])

    with pytest.raises(ConflictError):
        connection_credentials.rotate_connection_credential(
            _pool(conn),
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=locked[0],
            credential=_ROTATED_CREDENTIAL,
        )

    assert len(conn.executed) == 3
    assert all("vault.update_secret" not in sql for sql, _ in conn.executed)


def test_rotate_conflicts_on_a_malformed_reference() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    locked = _connection_row(workspace_id, auth_reference="vault://openorc/connection-auth/abc")
    conn = ScriptedConnection([_GUARD_OPERATIONAL_ROW, _ws_row(profile_id), locked])

    with pytest.raises(ConflictError):
        connection_credentials.rotate_connection_credential(
            _pool(conn),
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=locked[0],
            credential=_ROTATED_CREDENTIAL,
        )

    assert len(conn.executed) == 3
    assert all("vault.update_secret" not in sql for sql, _ in conn.executed)


def test_rotate_conflicts_on_a_dangling_secret() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    locked = _connection_row(
        workspace_id,
        auth_reference=runtime_control_secrets.encode_connection_auth_reference(uuid.uuid4()),
    )
    conn = ScriptedConnection([_GUARD_OPERATIONAL_ROW, _ws_row(profile_id), locked, None])

    with pytest.raises(ConflictError):
        connection_credentials.rotate_connection_credential(
            _pool(conn),
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=locked[0],
            credential=_ROTATED_CREDENTIAL,
        )

    # Barrier read, existence check ran; the in-place update did not.
    assert len(conn.executed) == 4
    assert all("vault.update_secret" not in sql for sql, _ in conn.executed)


def test_rotate_failure_messages_never_contain_the_credential() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    locked = _connection_row(
        workspace_id,
        auth_reference=runtime_control_secrets.encode_connection_auth_reference(uuid.uuid4()),
    )
    conn = ScriptedConnection([_GUARD_OPERATIONAL_ROW, _ws_row(profile_id), locked, None])

    with pytest.raises(ConflictError) as error:
        connection_credentials.rotate_connection_credential(
            _pool(conn),
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=locked[0],
            credential=_ROTATED_CREDENTIAL,
        )

    assert _ROTATED_CREDENTIAL not in str(error.value)


def test_resolution_wraps_the_exact_secret_in_the_secret_boundary() -> None:
    workspace_id = uuid.uuid4()
    secret_id = uuid.uuid4()
    reference = runtime_control_secrets.encode_connection_auth_reference(secret_id)
    row = _connection_row(workspace_id, auth_reference=reference)
    conn = ScriptedConnection([row, (_CREDENTIAL,)])

    connection, secret = connection_credentials.resolve_connection_runtime_credential(
        _pool(conn), workspace_id=workspace_id, connection_id=row[0]
    )

    assert connection.id == row[0]
    # The Connection object carries the opaque reference only — the secret
    # value lives solely inside the secret-bearing boundary.
    assert connection.auth_reference == reference
    assert secret.secret_value() == _CREDENTIAL
    sql, params = conn.executed[1]
    assert sql == "select decrypted_secret from vault.decrypted_secrets where id = %s"
    assert params == (secret_id,)


def test_control_endpoint_secret_never_exposes_the_value_ordinarily() -> None:
    secret = ControlEndpointSecret(_CREDENTIAL)

    assert secret.secret_value() == _CREDENTIAL
    # Ordinary representation is redacted: the value cannot leak through
    # repr/str into logs, debugging output, or exception formatting.
    assert _CREDENTIAL not in repr(secret)
    assert _CREDENTIAL not in str(secret)
    assert repr(secret) == "ControlEndpointSecret(<redacted>)"
    assert str(secret) == "ControlEndpointSecret(<redacted>)"
    assert f"{secret} {secret!r}" == (
        "ControlEndpointSecret(<redacted>) ControlEndpointSecret(<redacted>)"
    )
    # No dataclass/attribute surface: the value stays behind the explicit
    # accessor, and the type is not an ordinary DTO-like object.
    assert not hasattr(secret, "__dict__")
    assert not hasattr(secret, "__dataclass_fields__")


def test_resolution_fails_closed_on_a_disabled_connection() -> None:
    workspace_id = uuid.uuid4()
    row = _connection_row(
        workspace_id,
        enabled=False,
        auth_reference=runtime_control_secrets.encode_connection_auth_reference(uuid.uuid4()),
    )
    conn = ScriptedConnection([row])

    with pytest.raises(ConflictError):
        connection_credentials.resolve_connection_runtime_credential(
            _pool(conn), workspace_id=workspace_id, connection_id=row[0]
        )

    assert len(conn.executed) == 1


def test_resolution_fails_closed_without_a_configured_credential() -> None:
    workspace_id = uuid.uuid4()
    row = _connection_row(workspace_id, auth_reference=None)
    conn = ScriptedConnection([row])

    with pytest.raises(ConflictError):
        connection_credentials.resolve_connection_runtime_credential(
            _pool(conn), workspace_id=workspace_id, connection_id=row[0]
        )

    assert len(conn.executed) == 1


def test_resolution_fails_closed_on_a_malformed_reference() -> None:
    workspace_id = uuid.uuid4()
    row = _connection_row(workspace_id, auth_reference="openorc:connection-auth:v1:notvault:x")
    conn = ScriptedConnection([row])

    with pytest.raises(ConflictError):
        connection_credentials.resolve_connection_runtime_credential(
            _pool(conn), workspace_id=workspace_id, connection_id=row[0]
        )

    assert len(conn.executed) == 1


def test_resolution_fails_closed_on_a_dangling_secret() -> None:
    workspace_id = uuid.uuid4()
    row = _connection_row(
        workspace_id,
        auth_reference=runtime_control_secrets.encode_connection_auth_reference(uuid.uuid4()),
    )
    conn = ScriptedConnection([row, None])

    with pytest.raises(ConflictError):
        connection_credentials.resolve_connection_runtime_credential(
            _pool(conn), workspace_id=workspace_id, connection_id=row[0]
        )

    assert len(conn.executed) == 2


def test_resolution_fails_closed_for_missing_and_cross_workspace_connections() -> None:
    workspace_id = uuid.uuid4()

    missing = ScriptedConnection([None])
    with pytest.raises(NotFoundError):
        connection_credentials.resolve_connection_runtime_credential(
            _pool(missing), workspace_id=workspace_id, connection_id=uuid.uuid4()
        )
    assert len(missing.executed) == 1

    other_row = _connection_row(uuid.uuid4())
    cross = ScriptedConnection([other_row])
    with pytest.raises(NotFoundError):
        connection_credentials.resolve_connection_runtime_credential(
            _pool(cross), workspace_id=workspace_id, connection_id=other_row[0]
        )
    assert len(cross.executed) == 1


def test_resolution_failure_messages_never_contain_the_secret() -> None:
    workspace_id = uuid.uuid4()
    row = _connection_row(
        workspace_id,
        auth_reference=runtime_control_secrets.encode_connection_auth_reference(uuid.uuid4()),
    )
    conn = ScriptedConnection([row, None])

    with pytest.raises(ConflictError) as error:
        connection_credentials.resolve_connection_runtime_credential(
            _pool(conn), workspace_id=workspace_id, connection_id=row[0]
        )

    assert _CREDENTIAL not in str(error.value)


def _local_provider_with_exporter() -> tuple[TracerProvider, InMemorySpanExporter]:
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    return provider, exporter


def test_configure_opens_its_service_span_without_credential_material() -> None:
    provider, exporter = _local_provider_with_exporter()
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    secret_id = uuid.uuid4()
    locked = _connection_row(workspace_id)
    reference = runtime_control_secrets.encode_connection_auth_reference(secret_id)
    updated = _connection_row(workspace_id, auth_reference=reference)
    conn = ScriptedConnection(
        [
            _GUARD_OPERATIONAL_ROW,
            _ws_row(profile_id),
            locked,
            (secret_id,),
            updated,
        ]
    )

    with injected_tracer_source(lambda name: provider.get_tracer(name)):
        connection_credentials.configure_connection_credential(
            _pool(conn),
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=locked[0],
            credential=_CREDENTIAL,
        )

    (exported,) = exporter.get_finished_spans()
    assert exported.name == "connection_credentials.configure_connection_credential"
    attributes = exported.attributes
    assert attributes is not None
    assert attributes[OPERATION] == "connection_credentials.configure_connection_credential"
    assert attributes[WORKSPACE_ID] == str(workspace_id)
    assert attributes[CONNECTION_ID] == str(locked[0])
    # The credential value and the opaque reference have no supported path
    # into telemetry attributes.
    exported_blob = str(attributes)
    assert _CREDENTIAL not in exported_blob
    assert reference not in exported_blob


def test_rotate_opens_its_service_span_without_credential_material() -> None:
    provider, exporter = _local_provider_with_exporter()
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    reference = runtime_control_secrets.encode_connection_auth_reference(uuid.uuid4())
    locked = _connection_row(workspace_id, auth_reference=reference)
    conn = ScriptedConnection([_GUARD_OPERATIONAL_ROW, _ws_row(profile_id), locked, (1,), (None,)])

    with injected_tracer_source(lambda name: provider.get_tracer(name)):
        connection_credentials.rotate_connection_credential(
            _pool(conn),
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=locked[0],
            credential=_ROTATED_CREDENTIAL,
        )

    (exported,) = exporter.get_finished_spans()
    assert exported.name == "connection_credentials.rotate_connection_credential"
    attributes = exported.attributes
    assert attributes is not None
    assert attributes[WORKSPACE_ID] == str(workspace_id)
    assert attributes[CONNECTION_ID] == str(locked[0])
    exported_blob = str(attributes)
    assert _ROTATED_CREDENTIAL not in exported_blob
    assert reference not in exported_blob


def test_resolution_opens_its_service_span_without_credential_material() -> None:
    provider, exporter = _local_provider_with_exporter()
    workspace_id = uuid.uuid4()
    row = _connection_row(
        workspace_id,
        auth_reference=runtime_control_secrets.encode_connection_auth_reference(uuid.uuid4()),
    )
    conn = ScriptedConnection([row, (_CREDENTIAL,)])

    with injected_tracer_source(lambda name: provider.get_tracer(name)):
        _, secret = connection_credentials.resolve_connection_runtime_credential(
            _pool(conn), workspace_id=workspace_id, connection_id=row[0]
        )

    assert secret.secret_value() == _CREDENTIAL
    (exported,) = exporter.get_finished_spans()
    assert exported.name == "connection_credentials.resolve_connection_runtime_credential"
    attributes = exported.attributes
    assert attributes is not None
    assert attributes[WORKSPACE_ID] == str(workspace_id)
    assert attributes[CONNECTION_ID] == str(row[0])
    assert _CREDENTIAL not in str(attributes)


def test_resolution_dangling_reference_logs_a_safe_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    workspace_id = uuid.uuid4()
    secret_id = uuid.uuid4()
    reference = runtime_control_secrets.encode_connection_auth_reference(secret_id)
    row = _connection_row(workspace_id, auth_reference=reference)
    conn = ScriptedConnection([row, None])

    with (
        caplog.at_level(logging.WARNING, logger="openorc.services.connection_credentials"),
        pytest.raises(ConflictError),
    ):
        connection_credentials.resolve_connection_runtime_credential(
            _pool(conn), workspace_id=workspace_id, connection_id=row[0]
        )

    warnings = [
        record
        for record in caplog.records
        if record.name == "openorc.services.connection_credentials"
    ]
    assert len(warnings) == 1
    assert warnings[0].levelno == logging.WARNING
    # Fixed safe message only: never the reference value or credential material.
    message = warnings[0].getMessage()
    assert "dangling auth reference" in message
    assert _CREDENTIAL not in message
    assert reference not in message
    assert str(secret_id) not in message


def test_resolution_unrecognized_reference_logs_a_safe_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    workspace_id = uuid.uuid4()
    row = _connection_row(workspace_id, auth_reference="openorc:connection-auth:v1:notvault:x")
    conn = ScriptedConnection([row])

    with (
        caplog.at_level(logging.WARNING, logger="openorc.services.connection_credentials"),
        pytest.raises(ConflictError),
    ):
        connection_credentials.resolve_connection_runtime_credential(
            _pool(conn), workspace_id=workspace_id, connection_id=row[0]
        )

    warnings = [
        record
        for record in caplog.records
        if record.name == "openorc.services.connection_credentials"
    ]
    assert len(warnings) == 1
    assert "unrecognized auth reference" in warnings[0].getMessage()


def test_rotation_dangling_reference_logs_a_safe_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    secret_id = uuid.uuid4()
    reference = runtime_control_secrets.encode_connection_auth_reference(secret_id)
    row = _connection_row(workspace_id, auth_reference=reference)
    conn = ScriptedConnection([_GUARD_OPERATIONAL_ROW, _ws_row(profile_id), row, None])

    with (
        caplog.at_level(logging.WARNING, logger="openorc.services.connection_credentials"),
        pytest.raises(ConflictError),
    ):
        connection_credentials.rotate_connection_credential(
            _pool(conn),
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=row[0],
            credential=_ROTATED_CREDENTIAL,
        )

    warnings = [
        record
        for record in caplog.records
        if record.name == "openorc.services.connection_credentials"
    ]
    assert len(warnings) == 1
    message = warnings[0].getMessage()
    assert "dangling auth reference" in message
    assert _ROTATED_CREDENTIAL not in message
    assert reference not in message
    assert str(secret_id) not in message


def test_rotation_unrecognized_reference_logs_a_safe_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    row = _connection_row(workspace_id, auth_reference="vault://openorc/connection-auth/abc")
    conn = ScriptedConnection([_GUARD_OPERATIONAL_ROW, _ws_row(profile_id), row])

    with (
        caplog.at_level(logging.WARNING, logger="openorc.services.connection_credentials"),
        pytest.raises(ConflictError, match="recognized v1 reference"),
    ):
        connection_credentials.rotate_connection_credential(
            _pool(conn),
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=row[0],
            credential=_ROTATED_CREDENTIAL,
        )

    warnings = [
        record
        for record in caplog.records
        if record.name == "openorc.services.connection_credentials"
    ]
    assert len(warnings) == 1
    message = warnings[0].getMessage()
    assert "unrecognized auth reference" in message
    assert _ROTATED_CREDENTIAL not in message


def test_configure_is_rejected_for_a_disabled_connection() -> None:
    # The revocation barrier (issue #97): disconnect is the durable revoke —
    # a disabled Connection can never acquire a new Vault secret, so a
    # successful Auth deletion can no longer orphan a secret installed behind
    # a cascaded-away Connection.
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    disabled = _connection_row(workspace_id, enabled=False)
    conn = ScriptedConnection([_GUARD_OPERATIONAL_ROW, _ws_row(profile_id), disabled])

    with pytest.raises(ConflictError, match="disabled connection"):
        connection_credentials.configure_connection_credential(
            _pool(conn),
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=disabled[0],
            credential=_CREDENTIAL,
        )

    # The barrier read, ownership gate, and row-locked read ran; no Vault
    # secret was created and no reference installed.
    assert len(conn.executed) == 3
    assert all("vault" not in sql for sql, _ in conn.executed)


def test_rotation_is_rejected_for_a_disabled_connection() -> None:
    # Rotation is not the create path (it cannot create secrets), so the
    # revocation-barrier rule targets configuration; a disconnected
    # Connection has no credential reference to rotate and fails closed
    # through the no-configured-credential conflict instead. This test
    # documents the coherent boundary: configuration is the only path that
    # can create Vault secrets, and it is the one guarded.
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    disconnected = _connection_row(workspace_id, auth_reference=None, enabled=False)
    conn = ScriptedConnection([_GUARD_OPERATIONAL_ROW, _ws_row(profile_id), disconnected])

    with pytest.raises(ConflictError, match="no configured credential"):
        connection_credentials.rotate_connection_credential(
            _pool(conn),
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=disconnected[0],
            credential=_CREDENTIAL,
        )

    assert all("vault" not in sql for sql, _ in conn.executed)


def test_owner_credential_flows_fail_closed_while_a_deletion_attempt_exists() -> None:
    # The account-wide barrier (issue #97): any existing attempt state
    # ('active' or 'uncertain') rejects the mutation before any subject lock.
    # Rotation is guarded identically: it cannot create secrets, but it is an
    # Owner mutation and takes the barrier read first.
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    for state in ("active", "uncertain"):
        attempt = uuid.uuid4()
        blocked = ScriptedConnection([(state, attempt, _OBSERVED)])
        with pytest.raises(ConflictError, match="account is being deleted"):
            connection_credentials.configure_connection_credential(
                _pool(blocked),
                profile_id=profile_id,
                workspace_id=workspace_id,
                connection_id=uuid.uuid4(),
                credential=_CREDENTIAL,
            )
        # Only the barrier read ran — the Connection was never locked.
        assert len(blocked.executed) == 1
        assert "for key share" in blocked.executed[0][0]

        blocked_rotation = ScriptedConnection([(state, attempt, _OBSERVED)])
        with pytest.raises(ConflictError, match="account is being deleted"):
            connection_credentials.rotate_connection_credential(
                _pool(blocked_rotation),
                profile_id=profile_id,
                workspace_id=workspace_id,
                connection_id=uuid.uuid4(),
                credential=_CREDENTIAL,
            )
        assert len(blocked_rotation.executed) == 1


def test_owner_credential_flows_take_the_barrier_read_before_any_subject_lock() -> None:
    # The Profile FOR KEY SHARE read is the FIRST lock acquisition of every
    # guarded mutation, before the Workspace read and before the Connection
    # row lock (issue #97 ordering rule).
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    locked = _connection_row(workspace_id)
    secret_id = uuid.uuid4()
    conn = ScriptedConnection(
        [
            _GUARD_OPERATIONAL_ROW,
            _ws_row(profile_id),
            locked,
            (secret_id,),
            _connection_row(
                workspace_id,
                auth_reference=runtime_control_secrets.encode_connection_auth_reference(secret_id),
            ),
        ]
    )

    connection_credentials.configure_connection_credential(
        _pool(conn),
        profile_id=profile_id,
        workspace_id=workspace_id,
        connection_id=locked[0],
        credential=_CREDENTIAL,
    )

    sqls = [sql for sql, _ in conn.executed]
    assert "for key share" in sqls[0]
    assert "openorc.profiles" in sqls[0]
    assert "for update" in sqls[2]  # the Connection lock comes after the barrier


# --- configuration authority (issue #483) --------------------------------------


_PROTECTED_MESSAGE = (
    "the connection is operator-configured and protected from workspace-owner modification"
)


def test_configure_and_rotate_reject_a_protected_connection_before_any_vault_effect() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    reference = runtime_control_secrets.encode_connection_auth_reference(uuid.uuid4())

    # Configure: the protected subject is rejected under the row lock, before
    # any Vault secret is created.
    configure_conn = ScriptedConnection(
        [
            _GUARD_OPERATIONAL_ROW,
            _ws_row(profile_id),
            _connection_row(workspace_id, owner_editable=False),
        ]
    )
    with pytest.raises(AuthorizationError) as configure_error:
        connection_credentials.configure_connection_credential(
            _pool(configure_conn),
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=uuid.uuid4(),
            credential=_CREDENTIAL,
        )
    assert str(configure_error.value) == _PROTECTED_MESSAGE
    assert len(configure_conn.executed) == 3
    assert all("vault.create_secret" not in sql for sql, _ in configure_conn.executed)

    # Rotate: the same protection, before any Vault secret is updated.
    locked = _connection_row(workspace_id, owner_editable=False, auth_reference=reference)
    rotate_conn = ScriptedConnection([_GUARD_OPERATIONAL_ROW, _ws_row(profile_id), locked])
    with pytest.raises(AuthorizationError) as rotate_error:
        connection_credentials.rotate_connection_credential(
            _pool(rotate_conn),
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=locked[0],
            credential=_ROTATED_CREDENTIAL,
        )
    assert str(rotate_error.value) == _PROTECTED_MESSAGE
    assert len(rotate_conn.executed) == 3
    assert all("vault.update_secret" not in sql for sql, _ in rotate_conn.executed)


def test_trusted_authority_configures_and_rotates_a_protected_connection() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    secret_id = uuid.uuid4()
    reference = runtime_control_secrets.encode_connection_auth_reference(secret_id)
    protected = _connection_row(workspace_id, owner_editable=False)

    configure_conn = ScriptedConnection(
        [
            _GUARD_OPERATIONAL_ROW,
            _ws_row(profile_id),
            protected,
            (secret_id,),
            _connection_row(workspace_id, owner_editable=False, auth_reference=reference),
        ]
    )
    configured = connection_credentials.configure_connection_credential(
        _pool(configure_conn),
        profile_id=profile_id,
        workspace_id=workspace_id,
        connection_id=protected[0],
        credential=_CREDENTIAL,
        authority=TRUSTED_CONFIGURATION_AUTHORITY,
    )
    assert configured.auth_reference == reference
    # The shared configure composition is unchanged: same statements, same
    # atomic Vault/reference install — only the authority differs.
    assert len(configure_conn.executed) == 5
    assert configure_conn.executed[3][0] == "select vault.create_secret(%s, null, %s)"

    locked = _connection_row(workspace_id, owner_editable=False, auth_reference=reference)
    rotate_conn = ScriptedConnection(
        [_GUARD_OPERATIONAL_ROW, _ws_row(profile_id), locked, (1,), (None,)]
    )
    rotated = connection_credentials.rotate_connection_credential(
        _pool(rotate_conn),
        profile_id=profile_id,
        workspace_id=workspace_id,
        connection_id=locked[0],
        credential=_ROTATED_CREDENTIAL,
        authority=TRUSTED_CONFIGURATION_AUTHORITY,
    )
    assert rotated.auth_reference == reference
    assert len(rotate_conn.executed) == 5
    _existence_sql, update_params = rotate_conn.executed[4]
    assert update_params == (secret_id, _ROTATED_CREDENTIAL)


# --- trusted provisioning on a disabled protected Connection (v0.3.1) -----------
#
# First-time managed provisioning orders protection + disabled → credential
# preparation → enablement, so the shared configure service carries one
# narrow exception to the disabled-Connection conflict (issue #97 defense in
# depth): the trusted-authority + protected-Connection conjunction only.


def _event_row(*, actor_type: str = "owner", actor_id: str | None) -> tuple[Any, ...]:
    """A canned ``record_workflow_event`` INSERT ... RETURNING row."""
    return (
        uuid.uuid4(),
        uuid.uuid4(),
        None,
        "workspace_configuration_changed",
        actor_type,
        actor_id,
        "workspace",
        uuid.uuid4(),
        {},
        _OBSERVED,
    )


def test_trusted_setup_prepares_a_credential_on_a_disabled_protected_connection() -> None:
    # The trusted setup composition succeeds on a disabled protected
    # Connection: the Vault secret and opaque reference install atomically,
    # and credential preparation changes no eligibility fact — the
    # Connection stays disabled.
    profile_id = uuid.uuid4()
    ws = _ws_row(profile_id)
    workspace_id = ws[0]
    secret_id = uuid.uuid4()
    reference = runtime_control_secrets.encode_connection_auth_reference(secret_id)
    disabled_protected = _connection_row(workspace_id, enabled=False, owner_editable=False)
    prepared = _connection_row(
        workspace_id,
        enabled=False,
        owner_editable=False,
        auth_reference=reference,
    )
    conn = ScriptedConnection(
        [
            ws,  # the provisioning composition's Workspace read
            _GUARD_OPERATIONAL_ROW,  # the account-deletion barrier
            ws,  # the ownership gate
            disabled_protected,  # the row-locked read
            (secret_id,),  # vault.create_secret
            prepared,  # set_connection_auth_reference
        ]
    )

    configured = connection_provisioning.setup_protected_connection_credential(
        _pool(conn),
        workspace_id=workspace_id,
        connection_id=disabled_protected[0],
        credential=_CREDENTIAL,
    )

    assert configured.enabled is False
    assert configured.owner_editable is False
    assert configured.auth_reference == reference
    # Credential preparation installed the opaque reference only: no
    # statement ever writes the eligibility (enabled) column.
    connection_updates = [sql for sql, _ in conn.executed if "update openorc.connections" in sql]
    assert len(connection_updates) == 1
    assert "set auth_reference = %s" in connection_updates[0]
    assert "enabled = %s" not in connection_updates[0]
    assert all("enabled = %s" not in sql for sql, _ in conn.executed)


def test_trusted_setup_does_not_extend_to_a_disabled_owner_editable_connection() -> None:
    # The waiver is the trusted+protected conjunction only: a disabled
    # Owner-editable Connection still cannot acquire a new credential, even
    # through the trusted authority.
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    disabled = _connection_row(workspace_id, enabled=False)
    conn = ScriptedConnection([_GUARD_OPERATIONAL_ROW, _ws_row(profile_id), disabled])

    with pytest.raises(ConflictError, match="disabled connection"):
        connection_credentials.configure_connection_credential(
            _pool(conn),
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=disabled[0],
            credential=_CREDENTIAL,
            authority=TRUSTED_CONFIGURATION_AUTHORITY,
        )

    assert len(conn.executed) == 3
    assert all("vault" not in sql for sql, _ in conn.executed)


def test_owner_setup_of_a_disabled_protected_connection_still_fails_closed() -> None:
    # The protected-subject denial precedes the disabled guard: an ordinary
    # Owner can never configure a protected Connection, disabled or not.
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    disabled_protected = _connection_row(workspace_id, enabled=False, owner_editable=False)
    conn = ScriptedConnection([_GUARD_OPERATIONAL_ROW, _ws_row(profile_id), disabled_protected])

    with pytest.raises(AuthorizationError, match="protected from workspace-owner modification"):
        connection_credentials.configure_connection_credential(
            _pool(conn),
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=disabled_protected[0],
            credential=_CREDENTIAL,
        )

    assert len(conn.executed) == 3
    assert all("vault" not in sql for sql, _ in conn.executed)


def test_trusted_enablement_after_preparation_allows_ordinary_resolution() -> None:
    # The full first-time provisioning sequence through the actual shared
    # composition: trusted setup prepares the credential while disabled,
    # ordinary resolution stays closed until enablement, the existing
    # trusted replacement service enables the same Connection, and ordinary
    # resolution then consumes the prepared credential.
    profile_id = uuid.uuid4()
    ws = _ws_row(profile_id)
    workspace_id = ws[0]
    connection_id = uuid.uuid4()
    secret_id = uuid.uuid4()
    reference = runtime_control_secrets.encode_connection_auth_reference(secret_id)

    disabled_protected = _connection_row(
        workspace_id, connection_id=connection_id, enabled=False, owner_editable=False
    )
    prepared = _connection_row(
        workspace_id,
        connection_id=connection_id,
        enabled=False,
        owner_editable=False,
        auth_reference=reference,
    )
    setup_conn = ScriptedConnection(
        [ws, _GUARD_OPERATIONAL_ROW, ws, disabled_protected, (secret_id,), prepared]
    )
    configured = connection_provisioning.setup_protected_connection_credential(
        _pool(setup_conn),
        workspace_id=workspace_id,
        connection_id=connection_id,
        credential=_CREDENTIAL,
    )
    assert configured.enabled is False
    assert configured.auth_reference == reference

    # While still disabled, ordinary resolution fails closed even with the
    # credential now configured (the pre-enablement ineligibility).
    pre_enable = ScriptedConnection([prepared])
    with pytest.raises(ConflictError, match="disabled"):
        connection_credentials.resolve_connection_runtime_credential(
            _pool(pre_enable), workspace_id=workspace_id, connection_id=connection_id
        )
    assert len(pre_enable.executed) == 1

    # The existing trusted replacement service enables the same Connection.
    enabled = _connection_row(
        workspace_id,
        connection_id=connection_id,
        enabled=True,
        owner_editable=False,
        auth_reference=reference,
    )
    replace_conn = ScriptedConnection(
        [
            ws,  # the provisioning composition's Workspace read
            _GUARD_OPERATIONAL_ROW,  # the account-deletion barrier
            ws,  # the ownership gate
            prepared,  # the row-locked read
            enabled,  # the full-record replacement
            _event_row(actor_type="openorc", actor_id=None),
        ]
    )
    replaced = connection_provisioning.replace_protected_connection(
        _pool(replace_conn),
        workspace_id=workspace_id,
        connection_id=connection_id,
        name="primary cline hub",
        repository_base=None,
        control_endpoint=None,
        session_capacity=1,
        enabled=True,
    )
    assert replaced.enabled is True
    assert replaced.owner_editable is False
    assert replaced.auth_reference == reference

    # Ordinary credential resolution can now consume the prepared credential.
    resolution = ScriptedConnection([enabled, (_CREDENTIAL,)])
    connection, secret = connection_credentials.resolve_connection_runtime_credential(
        _pool(resolution), workspace_id=workspace_id, connection_id=connection_id
    )
    assert connection.enabled is True
    assert connection.auth_reference == reference
    assert secret.secret_value() == _CREDENTIAL


@pytest.mark.parametrize("state", ["active", "uncertain"])
def test_trusted_setup_of_a_disabled_protected_connection_respects_the_deletion_barrier(
    state: str,
) -> None:
    # The newly permitted trusted+disabled+protected configuration still
    # composes the account-wide barrier first (issue #97): the Workspace's
    # own Owner Profile identity gates it, and an unresolved deletion
    # attempt fails closed before the Connection is ever locked.
    profile_id = uuid.uuid4()
    ws = _ws_row(profile_id)
    attempt = uuid.uuid4()
    conn = ScriptedConnection([ws, (state, attempt, _OBSERVED)])

    with pytest.raises(ConflictError, match="account is being deleted"):
        connection_provisioning.setup_protected_connection_credential(
            _pool(conn),
            workspace_id=ws[0],
            connection_id=uuid.uuid4(),
            credential=_CREDENTIAL,
        )

    # The provisioning Workspace read and the barrier ran; the Connection was
    # never locked and no Vault effect occurred.
    assert len(conn.executed) == 2
    assert "for key share" in conn.executed[1][0]
    assert all("vault" not in sql for sql, _ in conn.executed)


# --- connection retirement (issue #486) -----------------------------------------


_RETIRED_MESSAGE = "the connection is permanently retired and cannot be modified or reused"


def test_configure_and_rotate_refuse_a_retired_connection_before_any_vault_effect() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    retired = _connection_row(
        workspace_id,
        connection_id=connection_id,
        auth_reference=None,
        enabled=False,
        owner_editable=False,
        retired=True,
    )

    # Configure through the trusted authority: the established
    # protected-connection authority guard has already answered every
    # unauthorized Owner attempt, so a trusted caller reaches the retirement
    # refusal — the retired row can never acquire a credential again.
    conn = ScriptedConnection([_GUARD_OPERATIONAL_ROW, _ws_row(profile_id), retired])
    with pytest.raises(ConflictError) as configure_error:
        connection_credentials.configure_connection_credential(
            _pool(conn),
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=connection_id,
            credential=_CREDENTIAL,
            authority=TRUSTED_CONFIGURATION_AUTHORITY,
        )
    assert str(configure_error.value) == _RETIRED_MESSAGE
    assert len(conn.executed) == 3
    assert all("vault.secrets" not in sql for sql, _ in conn.executed)

    # Rotate through the trusted authority: the same refusal, before any
    # Vault effect.
    conn = ScriptedConnection([_GUARD_OPERATIONAL_ROW, _ws_row(profile_id), retired])
    with pytest.raises(ConflictError) as rotate_error:
        connection_credentials.rotate_connection_credential(
            _pool(conn),
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=connection_id,
            credential=_CREDENTIAL,
            authority=TRUSTED_CONFIGURATION_AUTHORITY,
        )
    assert str(rotate_error.value) == _RETIRED_MESSAGE
    assert len(conn.executed) == 3
    assert all("vault.secrets" not in sql for sql, _ in conn.executed)


def test_owner_credential_mutations_of_a_retired_protected_connection_stay_forbidden() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    retired = _connection_row(
        workspace_id,
        connection_id=connection_id,
        auth_reference=None,
        enabled=False,
        owner_editable=False,
        retired=True,
    )

    conn = ScriptedConnection([_GUARD_OPERATIONAL_ROW, _ws_row(profile_id), retired])
    with pytest.raises(AuthorizationError) as configure_error:
        connection_credentials.configure_connection_credential(
            _pool(conn),
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=connection_id,
            credential=_CREDENTIAL,
        )
    # The established protected-connection authority guard answers first
    # (issue #483 ordering preserved), before the retirement-specific guard.
    assert str(configure_error.value) == _PROTECTED_MESSAGE
    assert all("vault.secrets" not in sql for sql, _ in conn.executed)

    conn = ScriptedConnection([_GUARD_OPERATIONAL_ROW, _ws_row(profile_id), retired])
    with pytest.raises(AuthorizationError) as rotate_error:
        connection_credentials.rotate_connection_credential(
            _pool(conn),
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=connection_id,
            credential=_CREDENTIAL,
        )
    assert str(rotate_error.value) == _PROTECTED_MESSAGE
    assert all("vault.secrets" not in sql for sql, _ in conn.executed)
