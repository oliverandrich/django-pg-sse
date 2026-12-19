"""SSE message format, NOTIFY payloads and the values streams exchange with the hub."""

import hashlib
import json
import re
from dataclasses import dataclass
from enum import Enum
from functools import cached_property, lru_cache
from typing import Any

from django.core import signing

# The PostgreSQL channel that carries "<id>:<topic>" for every stored event.
CHANNEL = "pg_sse"
# Topics with this prefix belong to the package. The view refuses them before CAN_SUBSCRIBE runs.
RESERVED_PREFIX = "_"
# close_streams() stores an event on each close topic of the owner, so it replays like any event.
CLOSE_PREFIX = RESERVED_PREFIX + "close:"

# SSE ends a line at CRLF, CR or LF, so each of them must start a new data field.
LINE_BREAK = re.compile(r"\r\n|\r|\n")

CONNECTED = ": connected\n\n"
KEEPALIVE = ": keepalive\n\n"
CLOSED_EVENT = "closed"
CLOSED = f"event: {CLOSED_EVENT}\ndata: \n\n"
# The package names its own events with this prefix. broadcast() warns about other names with it
# and refuses them from 0.8.0.
RESERVED_EVENT_PREFIX = "pg-sse:"
# Carries a stream's position before its first event. A data line is needed: htmx 4 parsers
# before 4.0.2 drop a message without one, and its id with it.
POSITION_EVENT = RESERVED_EVENT_PREFIX + "position"
# notifications.js dispatches it as a DOM event, the way htmx dispatches an SSE event.
NOTIFICATION_EVENT = RESERVED_EVENT_PREFIX + "notification"
# broadcast() refuses these names. hx-sse:close="closed" ends a stream, and htmx 4 releases its
# connection on hx:release.
RESERVED_EVENTS = frozenset({CLOSED_EVENT, "hx:release", POSITION_EVENT, NOTIFICATION_EVENT})


@dataclass(frozen=True)
class Message:
    """A stored event as the hub delivers it to streams."""

    id: int
    topic: str
    event: str
    data: str

    @cached_property
    def body(self) -> str:
        """The SSE message without its id line, formatted once for every stream."""
        lines = [f"event: {self.event}"] if self.event else []
        lines += [f"data: {line}" for line in LINE_BREAK.split(self.data)]
        return "\n".join(lines) + "\n\n"


class Signal(Enum):
    """The last item a stream's queue receives when the hub ends the stream."""

    # The client fell too far behind. The stream ends, and htmx reconnects with Last-Event-ID,
    # so the replay delivers what the queue dropped.
    OVERFLOW = "overflow"
    # close_streams() named the stream. It sends CLOSED and ends.
    REVOKED = "revoked"


@dataclass(frozen=True)
class Owner:
    """The topics on which close_streams() ends a stream of this user or session, sorted."""

    close_topics: tuple[str, ...]

    @classmethod
    def of(cls, *, user: str | None, session: str | None) -> "Owner":
        keys = {kind: key for kind, key in (("user", user), ("session", session)) if key is not None}
        # A digest keeps the session key out of the table and fits any primary key into the column.
        topics = (f"{CLOSE_PREFIX}{kind}:{digest(key)}" for kind, key in keys.items())
        return cls(tuple(sorted(topics)))

    @classmethod
    def of_request(cls, request: Any) -> "Owner":
        """The owner of `request`'s streams: none for an anonymous request, which close_streams() cannot reach."""
        user = getattr(request, "user", None)
        if user is None or not user.is_authenticated:
            return cls(())
        return cls.of(user=str(user.pk), session=session_key_of(request))


def session_key_of(request: Any) -> str | None:
    """The session key of `request`; None without a session, as under token authentication."""
    session = getattr(request, "session", None)
    return session.session_key if session is not None else None


def digest(value: str) -> str:
    """The SHA-256 hex digest of `value`, which keeps session keys and primary keys out of topics."""
    return hashlib.sha256(value.encode()).hexdigest()


# Seconds a page's render position resumes a stream; a cached page would otherwise replay hours.
POSITION_MAX_AGE = 600


class EventIds:
    """Signs the event ids of one stream for its owner and topics.

    A Last-Event-ID then resumes only an id that a stream of the same user, session and topics
    received. An unsigned or foreign id resumes nothing.
    A render position is signed apart, with a timestamp, so neither passes for the other.
    """

    def __init__(self, owner: Owner, topics: list[str]) -> None:
        self.salt = "django_pg_sse.ids:" + json.dumps([owner.close_topics, sorted(set(topics))])
        self.signer = signing.Signer(salt=self.salt)
        self.positions = signing.TimestampSigner(salt=self.salt + ":position")

    def sign_position(self, event_id: int) -> str:
        """`event_id` as the position a page rendered at, valid for POSITION_MAX_AGE seconds."""
        return self.positions.sign(str(event_id))

    def unsign_position(self, value: str) -> int | None:
        """The event id of a render position; None if foreign, unsigned or expired."""
        try:
            return parse_last_event_id(self.positions.unsign(value, max_age=POSITION_MAX_AGE))
        except signing.BadSignature:
            return None

    def sign(self, event_id: int) -> str:
        return _sign(self.salt, event_id)

    def unsign(self, value: str) -> int | None:
        try:
            return parse_last_event_id(self.signer.unsign(value))
        except signing.BadSignature:
            return None


# Streams with the same owner and topics, such as anonymous readers of a public topic, share one
# signature per event. The derived key depends on SECRET_KEY, which a running process keeps.
@lru_cache(maxsize=4096)
def _sign(salt: str, event_id: int) -> str:
    return signing.Signer(salt=salt).sign(str(event_id))


def format_event(event: Message, event_id: str) -> str:
    """The event as an SSE message: the id line, then the formatted body."""
    return f"id: {event_id}\n{event.body}"


def format_position(event_id: str) -> str:
    """The POSITION_EVENT message with `event_id` and empty data; the browser stores the id."""
    return f"id: {event_id}\nevent: {POSITION_EVENT}\ndata: \n\n"


def notify_payload(event_id: int, topic: str) -> str:
    """The NOTIFY payload for an event: its id and topic, as `<id>:<topic>`."""
    # NOTIFY payloads are limited to 8000 bytes, so the data stays in the table.
    # The topic lets a process without subscribers skip loading the event.
    # publish._publish_sql() builds the same payload in SQL.
    return f"{event_id}:{topic}"


def parse_payload(payload: str) -> tuple[int, str] | None:
    """The id and topic of a NOTIFY from notify_payload(), or None for any other payload."""
    head, _, topic = payload.partition(":")
    event_id = parse_last_event_id(head)
    return None if event_id is None else (event_id, topic)


def parse_last_event_id(value: str) -> int | None:
    """`value` as an event id if it is a plain decimal number, otherwise None."""
    # isdigit() alone accepts characters such as "²", which int() rejects.
    return int(value) if value.isascii() and value.isdigit() else None
