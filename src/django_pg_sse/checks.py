"""System checks for the database, the PG_SSE setting and the middleware."""

from collections.abc import Sequence
from typing import Any

from django.apps import AppConfig, apps
from django.conf import settings
from django.core.checks import CheckMessage, Error, Warning  # noqa: A004
from django.db import DEFAULT_DB_ALIAS, connections
from django.utils.module_loading import import_string

from django_pg_sse import conf


def is_positive_int(value: Any) -> bool:
    """Whether `value` is an int of at least 1, excluding bool."""

    # bool is an int subclass, and True would mean one by accident.
    return isinstance(value, int) and not isinstance(value, bool) and value >= 1


def is_positive_number(value: Any) -> bool:
    """Whether `value` is an int or float above 0, excluding bool."""

    return is_non_negative_number(value) and value > 0


def is_non_negative_number(value: Any) -> bool:
    """Whether `value` is an int or float of 0 or more, excluding bool."""

    return isinstance(value, int | float) and not isinstance(value, bool) and value >= 0


# Django passes both arguments by keyword, so they keep their names although the checks ignore them.
def check_postgresql(app_configs: Sequence[AppConfig] | None, **kwargs: Any) -> list[CheckMessage]:  # noqa: ARG001
    """pg_sse.E001: default, the hub's database and the immediate database must be PostgreSQL."""

    # LISTEN/NOTIFY and advisory locks exist only in PostgreSQL.
    return [
        Error(
            f"django-pg-sse needs PostgreSQL, but the database {alias!r} is {connections[alias].vendor}.",
            id="pg_sse.E001",
        )
        for alias in sorted(conf.aliases())
        if connections[alias].vendor != "postgresql"
    ]


def check_hub_database(app_configs: Sequence[AppConfig] | None, **kwargs: Any) -> list[CheckMessage]:  # noqa: ARG001
    """pg_sse.E005: PG_SSE["DATABASE"] must name an alias in DATABASES."""

    alias = conf.get("DATABASE")
    if conf.defined(alias):
        return []
    return [Error(f'PG_SSE["DATABASE"] names {alias!r}, which DATABASES does not define.', id="pg_sse.E005")]


def check_immediate_database(app_configs: Sequence[AppConfig] | None, **kwargs: Any) -> list[CheckMessage]:  # noqa: ARG001
    """pg_sse.E008: PG_SSE["IMMEDIATE_DATABASE"] must be None or a second alias in autocommit."""

    alias = conf.get("IMMEDIATE_DATABASE")
    if alias is None:
        return []

    if not conf.defined(alias):
        problem = "which DATABASES does not define"
    elif alias == DEFAULT_DB_ALIAS:
        # An immediate send must leave the caller's transaction, which runs on default.
        problem = "whose transaction is the caller's"
    elif connections[alias].settings_dict["ATOMIC_REQUESTS"]:
        # Each view would then run inside a transaction on this alias too.
        problem = "which sets ATOMIC_REQUESTS"
    elif not connections[alias].settings_dict["AUTOCOMMIT"]:
        problem = "which turns AUTOCOMMIT off"
    else:
        return []

    return [
        Error(
            f'PG_SSE["IMMEDIATE_DATABASE"] names {alias!r}, {problem}.',
            hint="Name a second alias of the same database, without ATOMIC_REQUESTS, or the hub's alias.",
            id="pg_sse.E008",
        )
    ]


def check_stream_connections(app_configs: Sequence[AppConfig] | None, **kwargs: Any) -> list[CheckMessage]:  # noqa: ARG001
    """pg_sse.E002: PG_SSE["STREAM_CONNECTIONS"] must be a positive integer."""

    return _positive_int_setting("STREAM_CONNECTIONS", "pg_sse.E002")


def check_retention_hours(app_configs: Sequence[AppConfig] | None, **kwargs: Any) -> list[CheckMessage]:  # noqa: ARG001
    """pg_sse.E003: PG_SSE["RETENTION_HOURS"] must be a positive integer."""

    # Zero or a negative value puts the cutoff at or after now, and pruning deletes current events.
    return _positive_int_setting("RETENTION_HOURS", "pg_sse.E003")


def check_query_timeout(app_configs: Sequence[AppConfig] | None, **kwargs: Any) -> list[CheckMessage]:  # noqa: ARG001
    """pg_sse.E004: PG_SSE["QUERY_TIMEOUT"] must be a positive number of seconds."""

    value = conf.get("QUERY_TIMEOUT")
    if is_positive_number(value):
        return []
    return [Error(f'PG_SSE["QUERY_TIMEOUT"] must be a positive number of seconds, not {value!r}.', id="pg_sse.E004")]


def check_middleware(app_configs: Sequence[AppConfig] | None, **kwargs: Any) -> list[CheckMessage]:  # noqa: ARG001
    """pg_sse.W001: MIDDLEWARE should contain AuthenticationMiddleware or a subclass of it."""

    # The stream view and the default CAN_SUBSCRIBE read request.user.
    if apps.is_installed("django.contrib.auth"):
        # Imported here: the middleware imports auth's models, which need the auth app.
        from django.contrib.auth.middleware import AuthenticationMiddleware

        for path in settings.MIDDLEWARE:
            try:
                middleware = import_string(path)
            except ImportError:
                # Django's own checks report a middleware that cannot be imported.
                continue

            if isinstance(middleware, type) and issubclass(middleware, AuthenticationMiddleware):
                return []

    return [
        Warning(
            "django-pg-sse reads request.user, but MIDDLEWARE has no AuthenticationMiddleware.",
            hint="Add django.contrib.auth.middleware.AuthenticationMiddleware, or silence this check "
            "if another middleware sets request.user.",
            id="pg_sse.W001",
        )
    ]


def check_connection_pool(app_configs: Sequence[AppConfig] | None, **kwargs: Any) -> list[CheckMessage]:  # noqa: ARG001
    """pg_sse.W002, W003 and W004, with check --deploy: use Django's pool.

    W002 is for default, W003 for PG_SSE["DATABASE"], W004 for PG_SSE["IMMEDIATE_DATABASE"].
    An alias that is also the hub's gets W003 alone.
    Under ASGI each request's sync code runs in a thread of its own, and Django advises a pool.
    django-pg-sse closes the signal receivers' connections after each signal.
    Without a pool, both open a new PostgreSQL connection each time.
    Separate ids let a project behind PgBouncer silence default alone.
    """

    return [
        Warning(
            f"The database {alias!r} has no connection pool; under ASGI its connections are not reused.",
            hint=f'Set DATABASES[{alias!r}]["OPTIONS"]["pool"] to True; it needs psycopg[pool] '
            "and CONN_MAX_AGE 0. Silence this check if a PgBouncer in transaction mode pools this alias.",
            id=check_id,
        )
        for alias, check_id in _pool_check_ids().items()
        # check_postgresql() reports another database; only PostgreSQL has the pool option.
        if connections[alias].vendor == "postgresql" and not _has_pool(alias)
    ]


def _has_pool(alias: str) -> bool:
    # OPTIONS may be None in a settings file built from the environment.
    options: dict[str, Any] = connections[alias].settings_dict.get("OPTIONS") or {}
    return bool(options.get("pool"))


def _pool_check_ids() -> dict[str, str]:
    """The pool warning's id for each defined alias; the first setting naming an alias wins."""

    ids: dict[str, str] = {}
    for alias, check_id in (
        (DEFAULT_DB_ALIAS, "pg_sse.W002"),
        (conf.get("DATABASE"), "pg_sse.W003"),
        (conf.get("IMMEDIATE_DATABASE"), "pg_sse.W004"),
    ):
        if conf.defined(alias):
            ids.setdefault(alias, check_id)

    return ids


def _positive_int_setting(name: str, check_id: str) -> list[CheckMessage]:
    value = conf.get(name)
    if is_positive_int(value):
        return []
    return [Error(f"PG_SSE[{name!r}] must be a positive integer, not {value!r}.", id=check_id)]
