"""Server-sent events for Django over PostgreSQL LISTEN/NOTIFY."""

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from django_pg_sse.notifications import anotify, notification_topic, notify
    from django_pg_sse.publish import (
        abroadcast,
        abroadcast_json,
        aclose_streams,
        astream_position,
        broadcast,
        broadcast_json,
        close_streams,
        stream_position,
    )

__all__ = [
    "abroadcast",
    "abroadcast_json",
    "aclose_streams",
    "anotify",
    "astream_position",
    "broadcast",
    "broadcast_json",
    "close_streams",
    "notification_topic",
    "notify",
    "stream_position",
]


def __getattr__(name: str) -> Any:
    # Both modules import the model, which Django cannot load while it imports INSTALLED_APPS.
    if name in __all__:
        from django_pg_sse import notifications, publish

        return getattr(publish if hasattr(publish, name) else notifications, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
