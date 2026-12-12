"""Browser notifications: notify(), anotify() and the topic they send to."""

import uuid
from datetime import UTC, datetime
from typing import Any

from asgiref.sync import sync_to_async
from django.contrib.auth.base_user import AbstractBaseUser
from django.utils.asyncio import async_unsafe

from django_pg_sse.checks import is_positive_int
from django_pg_sse.models import LATEST_MAX_LENGTH
from django_pg_sse.publish import _check_name, broadcast_json

EVENT = "notification"


def notification_topic(user: AbstractBaseUser) -> str:
    """The topic `notify:<pk>` that notify() sends to. The default policy opens it to that user alone.

    Raises ValueError for an anonymous or unsaved user, whose topic no stream could read.
    """
    if user.pk is None:
        raise ValueError("A notification needs a saved user, not an anonymous one.")
    return f"notify:{user.pk}"


@async_unsafe
def notify(
    user: AbstractBaseUser,
    title: str,
    *,
    body: str = "",
    url: str = "",
    icon: str = "",
    tag: str = "",
    max_age: int | None = None,
    data: dict[str, Any] | None = None,
) -> None:
    """Send a notification to the streams of `user`, once the current transaction commits.

    The event is named "notification" and goes to notification_topic(user). Its JSON holds `id`,
    `title`, `tag` and `sent`, plus each optional argument that is set. `tag` defaults to `id`,
    so tabs that each receive the event show one notification. An explicit `tag` is also the
    latest key, so a replay skips a notification that a newer one with the same tag replaced.
    Reuse a tag only for a notification that replaces the earlier one.
    `sent` is the time of the call in UTC. A long transaction delays the event but not `sent`.
    `max_age` gives the seconds after which the browser should drop a replayed notification.
    `data` carries further JSON for the page's script.

    Raises ValueError for an anonymous or unsaved user, an empty title, a tag over 100 characters
    or with a line break, and a `max_age` that is not a positive integer, besides the cases of
    broadcast_json().
    Raises SynchronousOnlyOperation in a running event loop; use anotify() there.
    """
    topic = notification_topic(user)
    if not title:
        raise ValueError("A notification needs a title.")
    # An explicit tag is also the latest key, so the check names the tag.
    _check_name("A notification tag", tag, LATEST_MAX_LENGTH)
    if max_age is not None and not is_positive_int(max_age):
        raise ValueError(f"max_age must be a positive integer, not {max_age!r}.")
    notification_id = uuid.uuid4().hex
    optional = {"body": body, "url": url, "icon": icon, "max_age": max_age, "data": data}
    payload = {
        "id": notification_id,
        "title": title,
        "tag": tag or notification_id,
        # UTC also without USE_TZ: Date.parse() reads a time without offset as local time.
        "sent": datetime.now(UTC),
        **{key: value for key, value in optional.items() if value},
    }
    broadcast_json(topic, payload, event=EVENT, latest=tag)


async def anotify(
    user: AbstractBaseUser,
    title: str,
    *,
    body: str = "",
    url: str = "",
    icon: str = "",
    tag: str = "",
    max_age: int | None = None,
    data: dict[str, Any] | None = None,
) -> None:
    """notify() for async code. It runs in Django's sync thread and raises what notify() raises."""
    await sync_to_async(notify)(user, title, body=body, url=url, icon=icon, tag=tag, max_age=max_age, data=data)
