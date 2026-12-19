"""Sending events: broadcast(), broadcast_json(), close_streams() and their async variants."""

import contextlib
import functools
import json
import sys
import warnings
from pathlib import Path
from typing import TYPE_CHECKING, Any

import django.utils.asyncio
from asgiref.sync import sync_to_async
from django.contrib.auth.base_user import AbstractBaseUser
from django.contrib.sessions.backends.base import SessionBase
from django.core.exceptions import ImproperlyConfigured
from django.core.serializers.json import DjangoJSONEncoder
from django.db import connection, connections, transaction
from django.db.models import Max
from django.db.transaction import TransactionManagementError
from django.http import HttpRequest

from django_pg_sse import conf
from django_pg_sse.checks import is_positive_int
from django_pg_sse.messages import (
    CHANNEL,
    LINE_BREAK,
    RESERVED_EVENT_PREFIX,
    RESERVED_EVENTS,
    RESERVED_PREFIX,
    Owner,
)
from django_pg_sse.models import EVENT_MAX_LENGTH, LATEST_MAX_LENGTH, TOPIC_MAX_LENGTH, StreamEvent

if TYPE_CHECKING:
    from collections.abc import Callable

    # django-types declares async_unsafe as (Any) -> Any. A type checker reads this module with
    # the stubs of the project that installs it, so the decorated functions would lose their
    # signatures there. Django's decorator keeps the signature at runtime.
    def async_unsafe[**P, R](message: Callable[P, R]) -> Callable[P, R]: ...
else:
    from django.utils.asyncio import async_unsafe

# A warning points past these files to the caller: the package, and the async_unsafe wrapper
# between broadcast_json(), notify() and broadcast().
_PACKAGE_FRAMES = (str(Path(__file__).parent), django.utils.asyncio.__file__)


def _caller_level() -> int:
    """The stacklevel, for a warnings.warn() in the calling function, of the first frame outside the package.

    warnings.warn(skip_file_prefixes=...) does not skip the frame right above its caller,
    which is the async_unsafe wrapper here.
    """
    frame, level = sys._getframe(1), 1
    while frame.f_back is not None and frame.f_code.co_filename.startswith(_PACKAGE_FRAMES):
        frame, level = frame.f_back, level + 1
    return level


# Serialises event writers, so ids become visible in the order they are assigned.
# Replay after Last-Event-ID would skip an event whose smaller id committed late.
PUBLISH_LOCK_KEY = int.from_bytes(b"sse-emit", signed=True)
# The INSERT casts max_age to integer, whose overflow would fail after the commit.
MAX_AGE_LIMIT = 2**31 - 1


# async_unsafe: from a running event loop, the robust on_commit callback could only log the
# failure, and the event would be lost; the a* variants below serve async code.
@async_unsafe
def broadcast(
    topic: str, data: str, event: str = "", latest: str = "", max_age: int | None = None, *, immediate: bool = False
) -> None:
    """Send `data` to every stream subscribed to `topic`, once the current transaction commits.

    A rollback sends nothing. With `immediate`, the event is stored and sent now, through the
    alias PG_SSE["IMMEDIATE_DATABASE"], whatever becomes of the current transaction.

    htmx swaps `data` as HTML. With a name in `event`, htmx dispatches
    a DOM event of that name instead, and `data` may be any text.

    `latest` marks a snapshot, such as an online list that replaces the previous one.
    A replay, including the hub's catch-up, skips a snapshot when a newer one has the same topic and key.

    `max_age` gives the seconds after which a replay skips the event. The database clock sets the
    expiry, so the clocks of browsers and workers do not matter. Delivery by NOTIFY sends every
    event. The hub's catch-up after a lost LISTEN connection is a replay and skips expired events.

    Raises ValueError for a topic starting with `_`, a topic over 200 characters, an event name or
    latest key over 100 characters, either with a line break, a `max_age` that is not a positive
    integer up to 2**31 - 1, and the event names `closed`, `hx:release`, `pg-sse:position` and
    `pg-sse:notification`. Other names starting with `pg-sse:` emit a DeprecationWarning;
    0.8.0 refuses them. Raises SynchronousOnlyOperation in a running event loop;
    use abroadcast() there.

    With `immediate`, raises ImproperlyConfigured without PG_SSE["IMMEDIATE_DATABASE"],
    TransactionManagementError while that alias is inside atomic(), and DatabaseError when the
    write fails, such as after waiting PG_SSE["QUERY_TIMEOUT"] seconds for the publish lock.
    """
    _check_arguments(topic, event, latest, max_age)
    if event.startswith(RESERVED_EVENT_PREFIX):
        message = f"The event name {event!r} starts with the reserved {RESERVED_EVENT_PREFIX!r}; 0.8.0 refuses it."
        warnings.warn(message, DeprecationWarning, stacklevel=_caller_level())
    (_publish_immediately if immediate else _broadcast)(topic, data, event, latest, max_age)


@async_unsafe
def broadcast_json(
    topic: str, value: Any, *, event: str, latest: str = "", max_age: int | None = None, immediate: bool = False
) -> None:
    """Send `value` as JSON in an event named `event`, like broadcast().

    DjangoJSONEncoder encodes it, so dates, decimals and UUIDs work.

    Raises ValueError without an event name and for NaN or Infinity, which JSON.parse() rejects,
    besides the cases of broadcast(). Raises SynchronousOnlyOperation in a running event loop.
    """
    # htmx would swap a message without an event name into the page as HTML.
    if not event:
        raise ValueError("broadcast_json() needs an event name.")
    # allow_nan=False: JSON.parse() in the browser rejects NaN and Infinity.
    data = json.dumps(value, cls=DjangoJSONEncoder, separators=(",", ":"), allow_nan=False)
    broadcast(topic, data, event, latest, max_age, immediate=immediate)


def _check_arguments(topic: str, event: str, latest: str, max_age: int | None) -> None:
    """Raise the ValueError that broadcast() raises for these arguments."""
    if topic.startswith(RESERVED_PREFIX):
        raise ValueError(f"Topics starting with {RESERVED_PREFIX!r} are reserved.")
    # The database would refuse a longer value after the commit, where it is only logged.
    _check_length("An SSE topic", topic, TOPIC_MAX_LENGTH)
    _check_name("An SSE event name", event, EVENT_MAX_LENGTH)
    _check_name("A latest key", latest, LATEST_MAX_LENGTH)
    if event in RESERVED_EVENTS:
        raise ValueError(f"The event name {event!r} is reserved.")
    if max_age is not None and not (is_positive_int(max_age) and max_age <= MAX_AGE_LIMIT):
        raise ValueError(f"max_age must be a positive integer up to {MAX_AGE_LIMIT}, not {max_age!r}.")


def _check_length(label: str, value: str, limit: int) -> None:
    if len(value) > limit:
        raise ValueError(f"{label} has at most {limit} characters, not {len(value)}.")


def _check_name(label: str, value: str, limit: int) -> None:
    _check_length(label, value, limit)
    # A line break would end the SSE field early.
    if LINE_BREAK.search(value):
        raise ValueError(f"{label} cannot contain a line break.")


def _broadcast(topic: str, data: str, event: str = "", latest: str = "", max_age: int | None = None) -> None:
    # A function, not functools.partial: Django before 6.1 logs a robust callback's failure
    # through its __qualname__, which partial objects lack.
    def publish() -> None:
        _publish(topic, data, event, latest, max_age)

    # robust: the caller's transaction has committed, so a failure here is logged, not raised.
    transaction.on_commit(publish, robust=True)


def _publish(topic: str, data: str, event: str, latest: str, max_age: int | None) -> None:
    # on_commit runs this in autocommit. Inside an outer transaction, a savepoint keeps a
    # failed statement from aborting that transaction.
    savepoint = transaction.atomic() if connection.in_atomic_block else contextlib.nullcontext()
    with savepoint, connection.cursor() as cursor:
        cursor.execute(_publish_sql(), _publish_params(topic, data, event, latest, max_age))


def _publish_immediately(topic: str, data: str, event: str, latest: str, max_age: int | None) -> None:
    # pg_notify and the row reach others only when the session's transaction commits,
    # so an event outside the caller's transaction needs a session of its own.
    alias = conf.get("IMMEDIATE_DATABASE")
    if alias is None:
        raise ImproperlyConfigured('immediate=True needs PG_SSE["IMMEDIATE_DATABASE"], a second alias of the database.')
    database = connections[alias]
    if database.in_atomic_block:
        raise TransactionManagementError(f"immediate=True writes through {alias!r}, which is inside atomic().")
    # The caller's transaction may hold the publish lock, as a TestCase with captureOnCommitCallbacks
    # does. Waiting for it from the same thread would never end.
    lock_timeout = f"{max(1, round(conf.get('QUERY_TIMEOUT') * 1000))}ms"
    # E008 keeps the alias in autocommit, so the statement is its own transaction.
    with database.cursor() as cursor:
        cursor.execute(
            _publish_sql(lock_timeout=True), [lock_timeout, *_publish_params(topic, data, event, latest, max_age)]
        )


def _publish_params(topic: str, data: str, event: str, latest: str, max_age: int | None) -> list[Any]:
    return [PUBLISH_LOCK_KEY, topic, event, data, latest, max_age, CHANNEL]


@functools.cache
def _publish_sql(*, lock_timeout: bool = False) -> str:
    """One statement: lock, store and notify.

    With `lock_timeout`, a first parameter sets lock_timeout for the statement's transaction.
    `locked` reads from `timeout`, so the setting applies before the lock is requested.
    The INSERT reads from `locked`, so the event takes its id under the lock.
    The statement's transaction holds the lock until it commits.
    clock_timestamp() runs under the lock, unlike now(), which is read when the transaction starts.
    A null max_age makes the interval, and with it `expires`, null.
    The payload matches notify_payload().
    """
    table = connection.ops.quote_name(StreamEvent._meta.db_table)
    timeout = "timeout AS (SELECT set_config('lock_timeout', %s, true))," if lock_timeout else ""
    source = "FROM timeout" if lock_timeout else ""
    return f"""
        WITH {timeout}
        locked AS (SELECT pg_advisory_xact_lock(%s) {source}),
        stored AS (
            INSERT INTO {table} (topic, event, data, latest, created, expires)
            SELECT %s, %s, %s, %s, clock_timestamp(),
                clock_timestamp() + make_interval(secs => %s::integer) FROM locked
            RETURNING id, topic
        )
        SELECT pg_notify(%s, id || ':' || topic) FROM stored
    """


@async_unsafe
def close_streams(*, user: AbstractBaseUser | None = None, session: SessionBase | None = None) -> None:
    """End the open streams of `user` or of one session, once the current transaction commits.

    Each stream receives an event named "closed" and ends. htmx reconnects, and the subscription
    check runs again, so call this after taking away a user's access to a topic.

    Raises ValueError without a user and a session, and for an anonymous user.
    Raises SynchronousOnlyOperation in a running event loop; use aclose_streams() there.
    """
    if user is None and session is None:
        raise ValueError("close_streams() needs a user or a session.")
    # An anonymous user has no pk, so its close topic would name no stream.
    if user is not None and user.pk is None:
        raise ValueError("close_streams() needs a saved user, not an anonymous one.")
    # A session without a key was never saved, so no stream was opened with it.
    owner = Owner.of(
        user=str(user.pk) if user is not None else None,
        session=session.session_key if session is not None else None,
    )
    for topic in owner.close_topics:
        _broadcast(topic, "")


# The sync functions use the database connection, so they run in Django's sync thread.
async def abroadcast(
    topic: str, data: str, event: str = "", latest: str = "", max_age: int | None = None, *, immediate: bool = False
) -> None:
    """broadcast() for async code. It runs in Django's sync thread and raises what broadcast() raises."""
    await sync_to_async(broadcast)(topic, data, event, latest, max_age, immediate=immediate)


async def abroadcast_json(
    topic: str, value: Any, *, event: str, latest: str = "", max_age: int | None = None, immediate: bool = False
) -> None:
    """broadcast_json() for async code. It raises what broadcast_json() raises."""
    await sync_to_async(broadcast_json)(topic, value, event=event, latest=latest, max_age=max_age, immediate=immediate)


async def aclose_streams(*, user: AbstractBaseUser | None = None, session: SessionBase | None = None) -> None:
    """close_streams() for async code. It raises what close_streams() raises."""
    await sync_to_async(close_streams)(user=user, session=session)


def stream_position() -> int:
    """The newest event id, the position a page renders at.

    Call it before the queries of a page's state, and pass it to `sse_attrs` as `since`.
    An event between the two then arrives twice rather than not at all.
    """
    return StreamEvent.objects.aggregate(newest=Max("id"))["newest"] or 0


async def astream_position() -> int:
    """stream_position() for async code."""
    return await sync_to_async(stream_position)()


# Signals pass sender by keyword, so it keeps its name although the receiver ignores it.
def close_session_streams(sender: Any, request: HttpRequest | None, **kwargs: Any) -> None:  # noqa: ARG001
    """A user_logged_out receiver: other tabs of the session lose the user's topics."""
    if request is not None:
        close_streams(session=request.session)
