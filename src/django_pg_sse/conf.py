"""The PG_SSE setting, a dict whose keys override these defaults."""

from collections.abc import Callable
from typing import Any

from django.conf import settings
from django.db import DEFAULT_DB_ALIAS, connections
from django.http import HttpRequest
from django.utils.module_loading import import_string

DEFAULTS: dict[str, Any] = {
    # Dotted path to a function (request, topic) -> bool that decides who may read a topic.
    "CAN_SUBSCRIBE": "django_pg_sse.permissions.can_subscribe",
    # How long prune_stream_events keeps events, which is how far back Last-Event-ID reaches.
    "RETENTION_HOURS": 24,
    # Connections per ASGI worker for the replay and revocation queries of opening streams.
    "STREAM_CONNECTIONS": 4,
    # The DATABASES alias of the hub's connections; it must reach the same database as default.
    "DATABASE": "default",
    # Seconds after which a query of the hub gives up; a half-open connection would wait minutes.
    # An immediate send waits as long for the publish lock.
    "QUERY_TIMEOUT": 30,
    # The DATABASES alias that broadcast(..., immediate=True) writes through; None refuses such sends.
    "IMMEDIATE_DATABASE": None,
    # Topic prefixes whose readers django_pg_sse.presence tracks; other topics write nothing.
    "PRESENCE_TOPICS": [],
    # Dotted path to a function (request) -> (identity, meta) | None that names a stream's reader.
    "PRESENCE_IDENTITY": "django_pg_sse.presence.user_identity",
    # Seconds abroadcast_present() waits before it sends; calls for the topic meanwhile join that send.
    "PRESENCE_LIST_DELAY": 0.5,
}


def get(name: str) -> Any:
    """The value of `name` in PG_SSE, or its default."""

    return {**DEFAULTS, **getattr(settings, "PG_SSE", {})}[name]


def defined(alias: Any) -> bool:
    """Whether `alias` names an alias in DATABASES."""

    # A dict in place of the alias name would make `in connections` raise TypeError.
    return isinstance(alias, str) and alias in connections


def aliases() -> set[str]:
    """The aliases the package uses that DATABASES defines: default, DATABASE and IMMEDIATE_DATABASE.

    The system checks E005 and E008 report a setting that names an undefined alias.
    """

    return {alias for alias in (DEFAULT_DB_ALIAS, get("DATABASE"), get("IMMEDIATE_DATABASE")) if defined(alias)}


def can_subscribe() -> Callable[[HttpRequest, str], bool]:
    """The policy function that PG_SSE["CAN_SUBSCRIBE"] names."""

    return import_string(get("CAN_SUBSCRIBE"))
