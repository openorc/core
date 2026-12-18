"""Tests for the environment-boundary configuration."""

from __future__ import annotations

import logging
from uuid import uuid4

import pytest

from openorc.config import (
    API_HOST_VAR,
    API_MAX_REQUEST_BODY_BYTES_VAR,
    API_MAX_SSE_SUBSCRIPTIONS_PER_PROCESS_VAR,
    API_MAX_SSE_SUBSCRIPTIONS_PER_PROFILE_VAR,
    API_PORT_VAR,
    API_RATE_LIMIT_PER_MINUTE_VAR,
    API_RELOAD_VAR,
    CORS_ALLOWED_ORIGINS_VAR,
    DATABASE_URL_VAR,
    DB_LISTENER_URL_VAR,
    DB_POOL_MAX_VAR,
    DB_POOL_MIN_VAR,
    DB_POOL_TIMEOUT_VAR,
    DEFAULT_API_HOST,
    DEFAULT_API_PORT,
    DEFAULT_DATABASE_URL,
    DEFAULT_DB_POOL_MAX,
    DEFAULT_DB_POOL_MIN,
    DEFAULT_DB_POOL_TIMEOUT,
    DEFAULT_ENVIRONMENT,
    DEFAULT_LOCAL_EXECUTOR_PENDING,
    DEFAULT_LOCAL_EXECUTOR_WORKERS,
    ENVIRONMENT_VAR,
    EXECUTION_MODE_VAR,
    GITHUB_APP_USER_FLOW_CLIENT_ID_VAR,
    GITHUB_APP_USER_FLOW_CLIENT_SECRET_VAR,
    GITHUB_WEBHOOK_SECRET_VAR,
    LOCAL_EXECUTOR_PENDING_VAR,
    LOCAL_EXECUTOR_WORKERS_VAR,
    LOG_LEVEL_VAR,
    MCP_RESOURCE_URL_VAR,
    MCP_SUPABASE_COMPAT_PROFILE_ID_VAR,
    OTLP_ENDPOINT_VAR,
    QUEUE_OBSERVER_REGISTRATION_SECRET_VAR,
    QUEUE_OBSERVER_REGISTRATION_URL_VAR,
    RESTRICT_OWNER_CONNECTION_CREATION_VAR,
    RESTRICT_OWNER_ROLE_REROUTING_VAR,
    VALKEY_URL_VAR,
    ConfigurationError,
    ExecutionMode,
    Settings,
)
from openorc.notifications.listener import resolve_db_listener_conninfo


def test_defaults_when_environment_is_empty() -> None:
    settings = Settings.from_env({})

    assert settings.environment == "development"
    assert settings.api_host == "127.0.0.1"
    assert settings.api_port == 3000
    assert settings.api_reload is False
    assert settings.execution_mode is ExecutionMode.REGULAR
    assert settings.valkey_url is None
    assert settings.api_rate_limit_requests_per_minute == 300
    assert settings.api_max_request_body_bytes == 1024 * 1024
    assert settings.api_max_sse_subscriptions_per_profile == 10
    assert settings.api_max_sse_subscriptions_per_process == 100


def test_environment_values_override_defaults() -> None:
    settings = Settings.from_env(
        {
            "OPENORC_ENV": "test",
            "OPENORC_API_HOST": "0.0.0.0",
            "OPENORC_API_PORT": "3100",
            "OPENORC_API_RELOAD": "true",
            "VALKEY_URL": "redis://localhost:6380/2",
        }
    )

    assert settings.environment == "test"
    assert settings.api_host == "0.0.0.0"
    assert settings.api_port == 3100
    assert settings.api_reload is True
    assert settings.valkey_url == "redis://localhost:6380/2"


def test_blank_values_fall_back_to_defaults() -> None:
    settings = Settings.from_env({"OPENORC_ENV": "", "OPENORC_API_PORT": "", "VALKEY_URL": ""})

    assert settings.environment == "development"
    assert settings.api_port == 3000
    assert settings.valkey_url is None


@pytest.mark.parametrize("raw", ["not-a-port", "0", "70000"])
def test_invalid_port_values_are_rejected(raw: str) -> None:
    with pytest.raises(ConfigurationError, match="OPENORC_API_PORT"):
        Settings.from_env({"OPENORC_API_PORT": raw})


def test_otlp_endpoint_defaults_to_unconfigured() -> None:
    settings = Settings.from_env({})

    assert settings.otlp_endpoint is None


def test_blank_otlp_endpoint_falls_back_to_unconfigured() -> None:
    settings = Settings.from_env({OTLP_ENDPOINT_VAR: ""})

    assert settings.otlp_endpoint is None


def test_otlp_endpoint_is_read_from_the_environment() -> None:
    settings = Settings.from_env({OTLP_ENDPOINT_VAR: "https://collector.example:4318"})

    assert settings.otlp_endpoint == "https://collector.example:4318"


@pytest.mark.parametrize("raw", ["ftp://collector.example", "https://", "not a url"])
def test_malformed_otlp_endpoint_values_are_rejected(raw: str) -> None:
    with pytest.raises(ConfigurationError, match="OPENORC_OTLP_ENDPOINT"):
        Settings.from_env({OTLP_ENDPOINT_VAR: raw})


def test_log_level_defaults_to_info() -> None:
    settings = Settings.from_env({})

    assert settings.log_level == logging.INFO


def test_blank_log_level_falls_back_to_the_default() -> None:
    settings = Settings.from_env({LOG_LEVEL_VAR: ""})

    assert settings.log_level == logging.INFO


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("debug", logging.DEBUG),
        ("INFO", logging.INFO),
        (" warning ", logging.WARNING),
        ("error", logging.ERROR),
        ("CRITICAL", logging.CRITICAL),
    ],
)
def test_log_level_accepts_the_standard_level_vocabulary(raw: str, expected: int) -> None:
    settings = Settings.from_env({LOG_LEVEL_VAR: raw})

    assert settings.log_level == expected


@pytest.mark.parametrize("raw", ["verbose", "10", "info,debug"])
def test_malformed_log_level_values_are_rejected(raw: str) -> None:
    with pytest.raises(ConfigurationError, match="OPENORC_LOG_LEVEL"):
        Settings.from_env({LOG_LEVEL_VAR: raw})


@pytest.mark.parametrize("raw", ["maybe", "2"])
def test_invalid_reload_values_are_rejected(raw: str) -> None:
    with pytest.raises(ConfigurationError, match="OPENORC_API_RELOAD"):
        Settings.from_env({"OPENORC_API_RELOAD": raw})


def test_from_env_defaults_to_process_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Hermetic by construction: ambient OPENORC_*/VALKEY_URL values must not
    # affect this test even though from_env() reads the real environment.
    for name in (
        ENVIRONMENT_VAR,
        API_HOST_VAR,
        API_PORT_VAR,
        API_RELOAD_VAR,
        VALKEY_URL_VAR,
        DATABASE_URL_VAR,
        DB_POOL_MIN_VAR,
        DB_POOL_MAX_VAR,
        DB_POOL_TIMEOUT_VAR,
    ):
        monkeypatch.delenv(name, raising=False)

    settings = Settings.from_env()

    assert settings.environment == DEFAULT_ENVIRONMENT
    assert settings.api_host == DEFAULT_API_HOST
    assert settings.api_port == DEFAULT_API_PORT
    assert settings.api_reload is False
    assert settings.valkey_url is None
    assert settings.database_url == DEFAULT_DATABASE_URL
    assert settings.db_pool_min == DEFAULT_DB_POOL_MIN
    assert settings.db_pool_max == DEFAULT_DB_POOL_MAX
    assert settings.db_pool_timeout == DEFAULT_DB_POOL_TIMEOUT


def test_execution_mode_defaults_to_regular() -> None:
    settings = Settings.from_env({})

    assert settings.execution_mode is ExecutionMode.REGULAR


def test_execution_mode_queue_is_accepted() -> None:
    settings = Settings.from_env(
        {
            EXECUTION_MODE_VAR: "queue",
            VALKEY_URL_VAR: "redis://queue.example:6379/3",
            QUEUE_OBSERVER_REGISTRATION_URL_VAR: "http://control-plane.internal:3000",
            QUEUE_OBSERVER_REGISTRATION_SECRET_VAR: "deployment-registration-secret",
        }
    )

    assert settings.execution_mode is ExecutionMode.QUEUE
    assert settings.valkey_url == "redis://queue.example:6379/3"


def test_execution_mode_is_case_and_whitespace_tolerant() -> None:
    settings = Settings.from_env(
        {
            EXECUTION_MODE_VAR: "  Queue ",
            VALKEY_URL_VAR: "redis://queue.example:6379/3",
            QUEUE_OBSERVER_REGISTRATION_URL_VAR: "http://control-plane.internal:3000",
            QUEUE_OBSERVER_REGISTRATION_SECRET_VAR: "deployment-registration-secret",
        }
    )

    assert settings.execution_mode is ExecutionMode.QUEUE


@pytest.mark.parametrize("raw", ["async", "QUEUE-MODE", "1"])
def test_invalid_execution_mode_values_are_rejected(raw: str) -> None:
    with pytest.raises(ConfigurationError, match="OPENORC_EXECUTION_MODE"):
        Settings.from_env({EXECUTION_MODE_VAR: raw})


def test_blank_execution_mode_falls_back_to_the_regular_default() -> None:
    settings = Settings.from_env({EXECUTION_MODE_VAR: ""})

    assert settings.execution_mode is ExecutionMode.REGULAR


def test_queue_mode_requires_an_explicitly_supplied_valkey_url() -> None:
    with pytest.raises(ConfigurationError, match="VALKEY_URL"):
        Settings.from_env({EXECUTION_MODE_VAR: "queue"})


def test_queue_mode_rejects_a_blank_valkey_url() -> None:
    with pytest.raises(ConfigurationError, match="VALKEY_URL"):
        Settings.from_env({EXECUTION_MODE_VAR: "queue", VALKEY_URL_VAR: "   "})


def test_regular_mode_requires_no_valkey_url() -> None:
    settings = Settings.from_env({EXECUTION_MODE_VAR: "regular"})

    assert settings.execution_mode is ExecutionMode.REGULAR
    assert settings.valkey_url is None


def test_local_executor_capacity_defaults_are_bounded() -> None:
    settings = Settings.from_env({})

    assert settings.local_executor_workers == DEFAULT_LOCAL_EXECUTOR_WORKERS == 2
    assert settings.local_executor_pending == DEFAULT_LOCAL_EXECUTOR_PENDING == 8


def test_local_executor_capacity_overrides_from_the_environment() -> None:
    settings = Settings.from_env(
        {LOCAL_EXECUTOR_WORKERS_VAR: "4", LOCAL_EXECUTOR_PENDING_VAR: "16"}
    )

    assert settings.local_executor_workers == 4
    assert settings.local_executor_pending == 16


def test_admission_protection_values_override_defaults() -> None:
    settings = Settings.from_env(
        {
            API_RATE_LIMIT_PER_MINUTE_VAR: "120",
            API_MAX_REQUEST_BODY_BYTES_VAR: "262144",
            API_MAX_SSE_SUBSCRIPTIONS_PER_PROFILE_VAR: "3",
            API_MAX_SSE_SUBSCRIPTIONS_PER_PROCESS_VAR: "40",
        }
    )

    assert settings.api_rate_limit_requests_per_minute == 120
    assert settings.api_max_request_body_bytes == 262144
    assert settings.api_max_sse_subscriptions_per_profile == 3
    assert settings.api_max_sse_subscriptions_per_process == 40


@pytest.mark.parametrize(
    ("var", "raw"),
    [
        (API_RATE_LIMIT_PER_MINUTE_VAR, "0"),
        (API_RATE_LIMIT_PER_MINUTE_VAR, "-1"),
        (API_RATE_LIMIT_PER_MINUTE_VAR, "abc"),
        (API_MAX_REQUEST_BODY_BYTES_VAR, "0"),
        (API_MAX_REQUEST_BODY_BYTES_VAR, "1.5"),
        (API_MAX_SSE_SUBSCRIPTIONS_PER_PROFILE_VAR, "0"),
        (API_MAX_SSE_SUBSCRIPTIONS_PER_PROCESS_VAR, "-10"),
        (API_MAX_SSE_SUBSCRIPTIONS_PER_PROCESS_VAR, "many"),
    ],
)
def test_malformed_admission_protection_values_are_rejected(var: str, raw: str) -> None:
    with pytest.raises(ConfigurationError):
        Settings.from_env({var: raw})


@pytest.mark.parametrize(
    ("var", "raw"),
    [
        (LOCAL_EXECUTOR_WORKERS_VAR, "0"),
        (LOCAL_EXECUTOR_WORKERS_VAR, "-2"),
        (LOCAL_EXECUTOR_WORKERS_VAR, "abc"),
        (LOCAL_EXECUTOR_PENDING_VAR, "0"),
        (LOCAL_EXECUTOR_PENDING_VAR, "-8"),
        (LOCAL_EXECUTOR_PENDING_VAR, "1.5"),
    ],
)
def test_malformed_local_executor_capacity_is_rejected(var: str, raw: str) -> None:
    with pytest.raises(ConfigurationError, match=var):
        Settings.from_env({var: raw})


@pytest.mark.parametrize("raw", ["http://127.0.0.1:1/0", "not-a-url"])
def test_malformed_valkey_url_is_rejected(raw: str) -> None:
    with pytest.raises(ConfigurationError, match="VALKEY_URL"):
        Settings.from_env({"VALKEY_URL": raw})


def test_database_defaults_when_environment_is_empty() -> None:
    settings = Settings.from_env({})

    assert settings.database_url == DEFAULT_DATABASE_URL
    assert settings.db_pool_min == DEFAULT_DB_POOL_MIN
    assert settings.db_pool_max == DEFAULT_DB_POOL_MAX
    assert settings.db_pool_timeout == DEFAULT_DB_POOL_TIMEOUT


def test_database_values_override_defaults() -> None:
    url = "postgresql://postgres:pw@db.example.supabase.co:5432/postgres"
    settings = Settings.from_env(
        {
            "DATABASE_URL": url,
            "OPENORC_DB_POOL_MIN": "2",
            "OPENORC_DB_POOL_MAX": "8",
            "OPENORC_DB_POOL_TIMEOUT": "12.5",
        }
    )

    assert settings.database_url == url
    assert settings.db_pool_min == 2
    assert settings.db_pool_max == 8
    assert settings.db_pool_timeout == 12.5


def test_postgres_scheme_is_accepted() -> None:
    settings = Settings.from_env({"DATABASE_URL": "postgres://u:p@h.example:5432/db"})

    assert settings.database_url == "postgres://u:p@h.example:5432/db"


@pytest.mark.parametrize(
    "raw",
    ["mysql://u:p@h.example/db", "postgresql+psycopg://u:p@h.example/db", "not-a-url"],
)
def test_malformed_database_url_is_rejected(raw: str) -> None:
    with pytest.raises(ConfigurationError, match="DATABASE_URL"):
        Settings.from_env({"DATABASE_URL": raw})


@pytest.mark.parametrize("raw", ["0", "-1", "two"])
def test_pool_min_below_one_is_rejected(raw: str) -> None:
    with pytest.raises(ConfigurationError, match="OPENORC_DB_POOL_MIN"):
        Settings.from_env({"OPENORC_DB_POOL_MIN": raw})


@pytest.mark.parametrize("raw", ["0", "-1", "two"])
def test_pool_max_below_one_is_rejected(raw: str) -> None:
    with pytest.raises(ConfigurationError, match="OPENORC_DB_POOL_MAX"):
        Settings.from_env({"OPENORC_DB_POOL_MAX": raw})


def test_pool_max_below_pool_min_is_rejected() -> None:
    with pytest.raises(ConfigurationError, match="OPENORC_DB_POOL_MAX"):
        Settings.from_env({"OPENORC_DB_POOL_MIN": "4", "OPENORC_DB_POOL_MAX": "2"})


@pytest.mark.parametrize("raw", ["0", "-5", "later"])
def test_invalid_pool_timeout_is_rejected(raw: str) -> None:
    with pytest.raises(ConfigurationError, match="OPENORC_DB_POOL_TIMEOUT"):
        Settings.from_env({"OPENORC_DB_POOL_TIMEOUT": raw})


def test_supabase_auth_settings_default_to_optional_url_and_authenticated_audience() -> None:
    settings = Settings.from_env({})

    assert settings.supabase_url is None
    assert settings.supabase_jwt_audience == "authenticated"


def test_supabase_url_and_audience_are_read_when_supplied() -> None:
    settings = Settings.from_env(
        {
            "SUPABASE_URL": "https://example.supabase.co",
            "OPENORC_SUPABASE_JWT_AUDIENCE": "custom-audience",
        }
    )

    assert settings.supabase_url == "https://example.supabase.co"
    assert settings.supabase_jwt_audience == "custom-audience"


def test_blank_supabase_values_fall_back_to_defaults() -> None:
    settings = Settings.from_env({"SUPABASE_URL": "", "OPENORC_SUPABASE_JWT_AUDIENCE": ""})

    assert settings.supabase_url is None
    assert settings.supabase_jwt_audience == "authenticated"


@pytest.mark.parametrize("raw", ["ftp://example.supabase.co", "not-a-url", "https://"])
def test_malformed_supabase_url_is_rejected(raw: str) -> None:
    with pytest.raises(ConfigurationError, match="SUPABASE_URL"):
        Settings.from_env({"SUPABASE_URL": raw})


def test_missing_supabase_url_fails_production_startup() -> None:
    with pytest.raises(ConfigurationError, match="SUPABASE_URL"):
        Settings.from_env({"OPENORC_ENV": "production"})


def test_missing_supabase_url_is_allowed_outside_production() -> None:
    for environment in ("development", "test", "staging"):
        settings = Settings.from_env({"OPENORC_ENV": environment})
        assert settings.supabase_url is None


def test_supplied_supabase_url_satisfies_the_production_requirement() -> None:
    settings = Settings.from_env(
        {
            "OPENORC_ENV": "production",
            "SUPABASE_URL": "https://prod.supabase.co",
        }
    )

    assert settings.supabase_url == "https://prod.supabase.co"


def test_supabase_secret_key_defaults_to_unset() -> None:
    settings = Settings.from_env({})

    assert settings.supabase_secret_key is None


def test_supabase_secret_key_is_read_when_supplied() -> None:
    settings = Settings.from_env({"SUPABASE_SECRET_KEY": "sb_secret_example"})

    assert settings.supabase_secret_key == "sb_secret_example"


def test_blank_supabase_secret_key_is_rejected() -> None:
    # Unlike ordinary optional settings, a supplied-but-blank secret fails
    # closed (without echoing the value): secrets are never silently unset.
    with pytest.raises(ConfigurationError, match="SUPABASE_SECRET_KEY") as error:
        Settings.from_env({"SUPABASE_SECRET_KEY": ""})

    assert "was supplied blank" in str(error.value)


def test_whitespace_only_supabase_secret_key_is_rejected() -> None:
    with pytest.raises(ConfigurationError, match="was supplied blank"):
        Settings.from_env({"SUPABASE_SECRET_KEY": "   "})


def test_supplied_secret_value_is_preserved_verbatim() -> None:
    settings = Settings.from_env({"SUPABASE_SECRET_KEY": "  sb_secret padded  "})

    # Credential bytes are meaningful: supplied values are never stripped.
    assert settings.supabase_secret_key == "  sb_secret padded  "


def test_the_secret_key_never_appears_in_settings_representation() -> None:
    raw_key = "sb_secret_repr-leak-probe"
    settings = Settings.from_env(
        {
            "SUPABASE_URL": "https://example.supabase.co",
            "SUPABASE_SECRET_KEY": raw_key,
        }
    )

    # The generated dataclass repr/str must never carry the raw credential.
    assert raw_key not in repr(settings)
    assert raw_key not in str(settings)
    # The representation stays useful for non-secret fields.
    assert "https://example.supabase.co" in repr(settings)


def test_supabase_secret_key_is_optional_in_production() -> None:
    # Authentication ownership follows direct consumption: the shared
    # Settings surface boots both API and worker processes, so the
    # administrative credential is never globally required — the component
    # constructing the Auth Admin client enforces its own requirement.
    settings = Settings.from_env(
        {
            "OPENORC_ENV": "production",
            "SUPABASE_URL": "https://prod.supabase.co",
        }
    )

    assert settings.supabase_secret_key is None


# --- GitHub App identity (issue #58) -----------------------------------------


def test_github_app_identity_defaults_to_unconfigured() -> None:
    settings = Settings.from_env({})

    assert settings.github_app_id is None
    assert settings.github_app_private_key is None


def test_github_app_identity_is_read_from_the_environment() -> None:
    settings = Settings.from_env(
        {
            "OPENORC_GITHUB_APP_ID": "12345",
            "OPENORC_GITHUB_APP_PRIVATE_KEY": (
                "-----BEGIN PRIVATE KEY-----\nabc\n-----END PRIVATE KEY-----\n"
            ),
        }
    )

    assert settings.github_app_id == 12345
    assert settings.github_app_private_key == (
        "-----BEGIN PRIVATE KEY-----\nabc\n-----END PRIVATE KEY-----\n"
    )


@pytest.mark.parametrize("raw", ["0", "-5", "1.5", "not-a-number"])
def test_invalid_github_app_id_values_are_rejected(raw: str) -> None:
    with pytest.raises(ConfigurationError):
        Settings.from_env({"OPENORC_GITHUB_APP_ID": raw})


def test_github_app_id_must_be_a_positive_integer() -> None:
    settings = Settings.from_env({"OPENORC_GITHUB_APP_ID": "1"})

    assert settings.github_app_id == 1


def test_blank_github_app_private_key_fails_closed_without_echo() -> None:
    with pytest.raises(ConfigurationError, match="was supplied blank"):
        Settings.from_env({"OPENORC_GITHUB_APP_PRIVATE_KEY": "   "})


def test_github_app_private_key_is_preserved_verbatim() -> None:
    pem = "  -----BEGIN PRIVATE KEY-----  \n"
    settings = Settings.from_env({"OPENORC_GITHUB_APP_PRIVATE_KEY": pem})

    # Key bytes are meaningful: supplied values are never stripped.
    assert settings.github_app_private_key == pem


def test_the_github_app_private_key_never_appears_in_settings_representation() -> None:
    pem = "-----BEGIN PRIVATE KEY-----repr-leak-probe-----END PRIVATE KEY-----"
    settings = Settings.from_env(
        {
            "OPENORC_GITHUB_APP_ID": "12345",
            "OPENORC_GITHUB_APP_PRIVATE_KEY": pem,
        }
    )

    # The generated dataclass repr/str must never carry the raw key material.
    assert pem not in repr(settings)
    assert pem not in str(settings)
    # The representation stays useful for non-secret fields.
    assert "12345" in repr(settings)


def test_github_app_identity_is_optional_in_production() -> None:
    # Authentication ownership follows direct consumption: the shared
    # Settings surface boots both API and worker processes, so the GitHub App
    # identity is never globally required — the component constructing the
    # GitHub App client enforces its own requirement.
    settings = Settings.from_env(
        {
            "OPENORC_ENV": "production",
            "SUPABASE_URL": "https://prod.supabase.co",
        }
    )

    assert settings.github_app_id is None
    assert settings.github_app_private_key is None


# --- GitHub App webhook secret (issue #61) ------------------------------------


def test_github_webhook_secret_defaults_to_unconfigured() -> None:
    settings = Settings.from_env({})

    assert settings.github_webhook_secret is None


def test_github_webhook_secret_is_read_from_the_environment() -> None:
    settings = Settings.from_env({GITHUB_WEBHOOK_SECRET_VAR: "whsec_test_value"})

    assert settings.github_webhook_secret == "whsec_test_value"


def test_blank_github_webhook_secret_fails_closed_without_echo() -> None:
    with pytest.raises(ConfigurationError, match="was supplied blank"):
        Settings.from_env({GITHUB_WEBHOOK_SECRET_VAR: "   "})


def test_github_webhook_secret_is_optional_in_production() -> None:
    # The webhook secret is consumed only where the verification boundary is
    # constructed; the shared surface never requires it.
    settings = Settings.from_env(
        {
            "OPENORC_ENV": "production",
            "SUPABASE_URL": "https://prod.supabase.co",
        }
    )

    assert settings.github_webhook_secret is None


def test_the_github_webhook_secret_never_appears_in_settings_representation() -> None:
    secret = "whsec-repr-leak-probe"
    settings = Settings.from_env({GITHUB_WEBHOOK_SECRET_VAR: secret})

    # The generated dataclass repr/str must never carry the raw secret.
    assert secret not in repr(settings)
    assert secret not in str(settings)


# --- GitHub App user-flow credentials (issue #141) ----------------------------


def test_github_app_user_flow_credentials_default_to_unconfigured() -> None:
    settings = Settings.from_env({})

    assert settings.github_app_user_flow_client_id is None
    assert settings.github_app_user_flow_client_secret is None


def test_github_app_user_flow_credentials_are_read_from_the_environment() -> None:
    settings = Settings.from_env(
        {
            GITHUB_APP_USER_FLOW_CLIENT_ID_VAR: "Iv1.8a61f9b3a7bbb3fc",
            GITHUB_APP_USER_FLOW_CLIENT_SECRET_VAR: "user-flow-secret-value",
        }
    )

    assert settings.github_app_user_flow_client_id == "Iv1.8a61f9b3a7bbb3fc"
    assert settings.github_app_user_flow_client_secret == "user-flow-secret-value"


def test_github_app_user_flow_values_are_preserved_verbatim() -> None:
    # Identity and credential bytes are meaningful: supplied values are
    # never stripped or normalized.
    settings = Settings.from_env(
        {
            GITHUB_APP_USER_FLOW_CLIENT_ID_VAR: " Iv1.test ",
            GITHUB_APP_USER_FLOW_CLIENT_SECRET_VAR: " secret ",
        }
    )

    assert settings.github_app_user_flow_client_id == " Iv1.test "
    assert settings.github_app_user_flow_client_secret == " secret "


def test_blank_github_app_user_flow_client_id_fails_closed_without_echo() -> None:
    with pytest.raises(ConfigurationError, match="was supplied blank"):
        Settings.from_env({GITHUB_APP_USER_FLOW_CLIENT_ID_VAR: "   "})


def test_blank_github_app_user_flow_client_secret_fails_closed_without_echo() -> None:
    with pytest.raises(ConfigurationError, match="was supplied blank"):
        Settings.from_env({GITHUB_APP_USER_FLOW_CLIENT_SECRET_VAR: "   "})


def test_the_user_flow_client_secret_never_appears_in_settings_representation() -> None:
    secret = "user-flow-repr-leak-probe"
    settings = Settings.from_env(
        {
            GITHUB_APP_USER_FLOW_CLIENT_ID_VAR: "Iv1.repr-probe",
            GITHUB_APP_USER_FLOW_CLIENT_SECRET_VAR: secret,
        }
    )

    # The generated dataclass repr/str must never carry the raw secret.
    assert secret not in repr(settings)
    assert secret not in str(settings)
    # The client ID is identity material, not secret: the representation
    # stays useful for it.
    assert "Iv1.repr-probe" in repr(settings)


def test_github_app_user_flow_credentials_are_optional_in_production() -> None:
    # Authentication ownership follows direct consumption: the shared
    # Settings surface boots both API and worker processes, so the
    # user-flow credentials are never globally required — the later
    # user-to-server authorization component enforces its own requirement.
    settings = Settings.from_env(
        {
            "OPENORC_ENV": "production",
            "SUPABASE_URL": "https://prod.supabase.co",
        }
    )

    assert settings.github_app_user_flow_client_id is None
    assert settings.github_app_user_flow_client_secret is None


_QUEUE_REGISTRATION_ENV = {
    QUEUE_OBSERVER_REGISTRATION_URL_VAR: "http://control-plane.internal:3000",
    QUEUE_OBSERVER_REGISTRATION_SECRET_VAR: "deployment-registration-secret",
}


def test_queue_mode_requires_the_observer_registration_url() -> None:
    with pytest.raises(ConfigurationError, match=QUEUE_OBSERVER_REGISTRATION_URL_VAR):
        Settings.from_env({EXECUTION_MODE_VAR: "queue", VALKEY_URL_VAR: "redis://127.0.0.1:6379/9"})


def test_queue_mode_requires_the_observer_registration_secret() -> None:
    with pytest.raises(ConfigurationError, match=QUEUE_OBSERVER_REGISTRATION_SECRET_VAR):
        Settings.from_env(
            {
                EXECUTION_MODE_VAR: "queue",
                VALKEY_URL_VAR: "redis://127.0.0.1:6379/9",
                QUEUE_OBSERVER_REGISTRATION_URL_VAR: "http://control-plane.internal:3000",
            }
        )


def test_queue_mode_rejects_a_blank_observer_registration_secret() -> None:
    with pytest.raises(ConfigurationError, match=QUEUE_OBSERVER_REGISTRATION_SECRET_VAR):
        Settings.from_env(
            {
                EXECUTION_MODE_VAR: "queue",
                VALKEY_URL_VAR: "redis://127.0.0.1:6379/9",
                **_QUEUE_REGISTRATION_ENV,
                QUEUE_OBSERVER_REGISTRATION_SECRET_VAR: "   ",
            }
        )


@pytest.mark.parametrize("raw", ["ftp://control-plane.internal", "not-a-url", "http://"])
def test_queue_mode_rejects_a_malformed_observer_registration_url(raw: str) -> None:
    with pytest.raises(ConfigurationError, match=QUEUE_OBSERVER_REGISTRATION_URL_VAR):
        Settings.from_env(
            {
                EXECUTION_MODE_VAR: "queue",
                VALKEY_URL_VAR: "redis://127.0.0.1:6379/9",
                QUEUE_OBSERVER_REGISTRATION_SECRET_VAR: "deployment-registration-secret",
                QUEUE_OBSERVER_REGISTRATION_URL_VAR: raw,
            }
        )


def test_queue_mode_accepts_the_complete_observer_registration_configuration() -> None:
    settings = Settings.from_env(
        {
            EXECUTION_MODE_VAR: "queue",
            VALKEY_URL_VAR: "redis://127.0.0.1:6379/9",
            **_QUEUE_REGISTRATION_ENV,
        }
    )

    assert settings.execution_mode is ExecutionMode.QUEUE
    assert settings.queue_observer_registration_url == "http://control-plane.internal:3000"
    assert settings.queue_observer_registration_secret == "deployment-registration-secret"


def test_regular_mode_requires_no_observer_registration_configuration() -> None:
    settings = Settings.from_env({EXECUTION_MODE_VAR: "regular"})

    assert settings.execution_mode is ExecutionMode.REGULAR
    assert settings.queue_observer_registration_url is None
    assert settings.queue_observer_registration_secret is None


def test_the_observer_registration_secret_never_appears_in_settings_representation() -> None:
    raw_secret = "deployment-registration-repr-leak-probe"
    settings = Settings.from_env(
        {
            EXECUTION_MODE_VAR: "queue",
            VALKEY_URL_VAR: "redis://127.0.0.1:6379/9",
            QUEUE_OBSERVER_REGISTRATION_URL_VAR: "http://control-plane.internal:3000",
            QUEUE_OBSERVER_REGISTRATION_SECRET_VAR: raw_secret,
        }
    )

    # The generated dataclass repr/str must never carry the raw credential.
    assert raw_secret not in repr(settings)
    assert raw_secret not in str(settings)
    # The representation stays useful for the non-secret transport field.
    assert "http://control-plane.internal:3000" in repr(settings)


# --- optional browser-CORS origin allow-list (issue #369) ------------------------


def test_cors_origins_default_to_disabled() -> None:
    settings = Settings.from_env({})

    assert settings.cors_allowed_origins == ()


def test_blank_cors_origins_fall_back_to_disabled() -> None:
    settings = Settings.from_env({CORS_ALLOWED_ORIGINS_VAR: ""})

    assert settings.cors_allowed_origins == ()


def test_cors_origins_are_parsed_trimmed_normalized_and_deduplicated() -> None:
    settings = Settings.from_env(
        {
            CORS_ALLOWED_ORIGINS_VAR: (
                " https://app.example.com , https://app.example.com/ ,"
                " HTTPS://Admin.Example.ORG:8443,"
            )
        }
    )

    assert settings.cors_allowed_origins == (
        "https://app.example.com",
        "https://admin.example.org:8443",
    )


@pytest.mark.parametrize(
    "raw",
    [
        "*",
        "ftp://app.example.com",
        "https://",
        "https://app.example.com/console",
        "https://app.example.com/?next=/x",
        "https://user@app.example.com",
        "not-an-origin",
    ],
)
def test_malformed_cors_origin_values_are_rejected(raw: str) -> None:
    with pytest.raises(ConfigurationError, match="OPENORC_CORS_ALLOWED_ORIGINS"):
        Settings.from_env({CORS_ALLOWED_ORIGINS_VAR: raw})


def test_db_listener_url_defaults_to_unset() -> None:
    settings = Settings.from_env({})

    assert settings.db_listener_url is None


def test_db_listener_url_is_read_from_the_environment() -> None:
    settings = Settings.from_env({DB_LISTENER_URL_VAR: "postgresql://listener:5432/postgres"})

    assert settings.db_listener_url == "postgresql://listener:5432/postgres"


def test_blank_db_listener_url_fails_closed_without_echo() -> None:
    with pytest.raises(ConfigurationError) as raised:
        Settings.from_env({DB_LISTENER_URL_VAR: "   "})

    assert "supplied blank" in str(raised.value)


def test_listener_endpoint_falls_back_to_database_url() -> None:
    settings = Settings.from_env(
        {DATABASE_URL_VAR: "postgresql://postgres:postgres@127.0.0.1:54322/postgres"}
    )

    assert resolve_db_listener_conninfo(settings) == settings.database_url


def test_listener_endpoint_uses_the_explicit_dsn_when_supplied() -> None:
    settings = Settings.from_env(
        {
            DATABASE_URL_VAR: "postgresql://openorc:pw@transaction-host:6543/postgres",
            DB_LISTENER_URL_VAR: "postgresql://openorc:pw@session-host:5432/postgres",
        }
    )

    assert (
        resolve_db_listener_conninfo(settings)
        == "postgresql://openorc:pw@session-host:5432/postgres"
    )


def test_listener_endpoint_refuses_the_transaction_pooler_fallback() -> None:
    settings = Settings.from_env(
        {DATABASE_URL_VAR: "postgresql://openorc:pw@pooler-host:6543/postgres"}
    )

    with pytest.raises(ConfigurationError, match="transaction-pooler"):
        resolve_db_listener_conninfo(settings)


def test_listener_endpoint_refuses_an_explicit_transaction_pooler_port() -> None:
    settings = Settings.from_env(
        {
            DATABASE_URL_VAR: "postgresql://openorc:pw@direct-host:5432/postgres",
            DB_LISTENER_URL_VAR: "postgresql://openorc:pw@pooler-host:6543/postgres",
        }
    )

    with pytest.raises(ConfigurationError, match="transaction-pooler"):
        resolve_db_listener_conninfo(settings)


def test_listener_endpoint_rejects_a_database_name_mismatch() -> None:
    settings = Settings.from_env(
        {
            DATABASE_URL_VAR: "postgresql://openorc:pw@direct-host:5432/postgres",
            DB_LISTENER_URL_VAR: "postgresql://openorc:pw@session-host:5432/other",
        }
    )

    with pytest.raises(ConfigurationError, match="does not agree"):
        resolve_db_listener_conninfo(settings)


def test_listener_endpoint_requires_explicit_database_names() -> None:
    settings = Settings.from_env(
        {
            DATABASE_URL_VAR: "postgresql://openorc:pw@direct-host:5432/postgres",
            DB_LISTENER_URL_VAR: "postgresql://openorc:pw@session-host:5432",
        }
    )

    with pytest.raises(ConfigurationError, match="explicit database name"):
        resolve_db_listener_conninfo(settings)


def test_listener_endpoint_rejects_an_unaccepted_scheme() -> None:
    settings = Settings.from_env(
        {
            DATABASE_URL_VAR: "postgresql://openorc:pw@direct-host:5432/postgres",
            DB_LISTENER_URL_VAR: "mysql://openorc:pw@session-host:5432/postgres",
        }
    )

    with pytest.raises(ConfigurationError, match="schemes"):
        resolve_db_listener_conninfo(settings)


def test_listener_endpoint_errors_never_echo_the_dsn() -> None:
    settings = Settings.from_env(
        {
            DATABASE_URL_VAR: "postgresql://openorc:secret-password@direct-host:5432/postgres",
            DB_LISTENER_URL_VAR: ("postgresql://openorc:secret-password@pooler-host:6543/postgres"),
        }
    )

    with pytest.raises(ConfigurationError) as raised:
        resolve_db_listener_conninfo(settings)

    assert "secret-password" not in str(raised.value)


# --- configuration-authority restrictions (issue #483) ------------------------


def test_configuration_authority_restrictions_default_to_the_self_hosted_behavior() -> None:
    settings = Settings.from_env({})

    assert settings.restrict_owner_connection_creation is False
    assert settings.restrict_owner_role_rerouting is False


@pytest.mark.parametrize(
    ("var", "attr"),
    [
        (RESTRICT_OWNER_CONNECTION_CREATION_VAR, "restrict_owner_connection_creation"),
        (RESTRICT_OWNER_ROLE_REROUTING_VAR, "restrict_owner_role_rerouting"),
    ],
)
@pytest.mark.parametrize("raw", ["1", "true", "yes", "on"])
def test_configuration_authority_restrictions_accept_boolean_like_values(
    var: str, attr: str, raw: str
) -> None:
    settings = Settings.from_env({var: raw})

    assert getattr(settings, attr) is True


@pytest.mark.parametrize(
    ("var", "attr"),
    [
        (RESTRICT_OWNER_CONNECTION_CREATION_VAR, "restrict_owner_connection_creation"),
        (RESTRICT_OWNER_ROLE_REROUTING_VAR, "restrict_owner_role_rerouting"),
    ],
)
def test_configuration_authority_restrictions_accept_explicit_false(var: str, attr: str) -> None:
    settings = Settings.from_env({var: "false"})

    assert getattr(settings, attr) is False


@pytest.mark.parametrize(
    "var",
    [
        RESTRICT_OWNER_CONNECTION_CREATION_VAR,
        RESTRICT_OWNER_ROLE_REROUTING_VAR,
    ],
)
@pytest.mark.parametrize("raw", ["maybe", "2", "enabled=1"])
def test_malformed_configuration_authority_restrictions_are_rejected(var: str, raw: str) -> None:
    with pytest.raises(ConfigurationError, match=var):
        Settings.from_env({var: raw})


# --- MCP transport configuration (issue #525) --------------------------------


def test_mcp_is_disabled_by_default() -> None:
    settings = Settings.from_env({})

    assert settings.mcp_resource_url is None
    assert settings.mcp_supabase_compat_profile_id is None


def test_mcp_resource_url_accepts_a_canonical_https_resource() -> None:
    settings = Settings.from_env({MCP_RESOURCE_URL_VAR: "https://mcp.example.com/mcp"})

    assert settings.mcp_resource_url == "https://mcp.example.com/mcp"


@pytest.mark.parametrize(
    "url",
    ["http://127.0.0.1:3000/mcp", "http://localhost/mcp", "http://[::1]/mcp"],
)
def test_mcp_resource_url_accepts_explicit_loopback_http(url: str) -> None:
    settings = Settings.from_env({MCP_RESOURCE_URL_VAR: url})

    assert settings.mcp_resource_url == url


@pytest.mark.parametrize(
    "raw",
    [
        "https://mcp.example.com/api/mcp",  # not the exact /mcp path
        "https://mcp.example.com/mcp/",  # trailing slash
        "https://mcp.example.com/mcp?x=1",  # query
        "https://mcp.example.com/mcp#frag",  # fragment
        "ftp://mcp.example.com/mcp",  # non-http scheme
        "https://user:pw@mcp.example.com/mcp",  # userinfo
        "https://mcp.example.com",  # no path
        "/mcp",  # relative
        "not-a-url",  # malformed
    ],
)
def test_mcp_resource_url_rejects_ambiguous_or_malformed_values(raw: str) -> None:
    with pytest.raises(ConfigurationError, match=MCP_RESOURCE_URL_VAR):
        Settings.from_env({MCP_RESOURCE_URL_VAR: raw})


def test_mcp_resource_url_requires_https_off_loopback() -> None:
    with pytest.raises(ConfigurationError, match="HTTPS"):
        Settings.from_env({MCP_RESOURCE_URL_VAR: "http://mcp.example.com/mcp"})


def test_mcp_compatibility_profile_requires_a_well_formed_uuid() -> None:
    with pytest.raises(ConfigurationError, match="UUID"):
        Settings.from_env(
            {
                MCP_RESOURCE_URL_VAR: "https://mcp.example.com/mcp",
                MCP_SUPABASE_COMPAT_PROFILE_ID_VAR: "not-a-uuid",
            }
        )


def test_mcp_compatibility_profile_is_valid_only_with_mcp_enabled() -> None:
    with pytest.raises(ConfigurationError, match="valid only when"):
        Settings.from_env({MCP_SUPABASE_COMPAT_PROFILE_ID_VAR: str(uuid4())})


def test_mcp_compatibility_profile_is_parsed_with_mcp_enabled() -> None:
    profile_id = uuid4()
    settings = Settings.from_env(
        {
            MCP_RESOURCE_URL_VAR: "https://mcp.example.com/mcp",
            MCP_SUPABASE_COMPAT_PROFILE_ID_VAR: str(profile_id),
        }
    )

    assert settings.mcp_supabase_compat_profile_id == profile_id
