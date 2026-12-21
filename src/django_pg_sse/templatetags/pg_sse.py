"""{% sse_attrs %} for an htmx stream element, {% sse_scripts %} for the package's scripts."""

import asyncio
import contextlib
import json
import warnings
from typing import Any
from urllib.parse import urlencode

from django import template
from django.db import connection
from django.templatetags.static import static
from django.urls import reverse
from django.utils.html import format_html
from django.utils.safestring import SafeString

from django_pg_sse.messages import EventIds, Owner
from django_pg_sse.notifications import notification_topic
from django_pg_sse.publish import page_read, stream_position

register = template.Library()

MODES = ("system", "page")


@register.simple_tag(takes_context=True)
def sse_attrs(
    context: template.Context,
    *topics: str,
    user: bool = False,
    notifications: bool = False,
    persistent: bool = False,
    config: dict[str, Any] | None = None,
    since: int | None = None,
) -> SafeString:
    """The `hx-sse:connect` attribute for `topics`, and `hx-config` when needed.

    The URL carries the position the page rendered at, which a first connect replays from.
    `since` passes one from stream_position(). Without it, the tag takes the one StreamPositionMiddleware read.
    Without both, the tag reads it, except in an async context.
    A missing variable passes "", so a misspelled `since=` also makes the tag read it.

    `user` adds `user:<pk>` of a logged-in user, `notifications` its notification_topic().
    Both need a rendering with a request.
    A CAN_SUBSCRIBE of your own must allow these topics, or the view refuses the whole stream.
    `persistent` keeps the stream of a hidden tab open, so notifications arrive there.
    `config` holds further options of htmx's `sse` config, such as `reconnectDelay`.
    It leaves out empty topics. Without a topic it renders nothing, since the view refuses that.
    An answer to the first connect that is no stream leaves the element unchanged.
    sse_scripts loads stream.js, which retries a first connect that failed for a while.
    """
    # A missing template variable renders as "", a topic the view would refuse.
    names = [topic for topic in topics if topic]
    # A RequestContext has the request as an attribute, also without the request context processor.
    request = getattr(context, "request", None) or context.get("request")
    viewer = getattr(request, "user", None)
    if viewer is not None and viewer.is_authenticated:
        if user:
            names.append(f"user:{viewer.pk}")
        if notifications:
            names.append(notification_topic(viewer))
    if not names:
        return SafeString("")
    query = [("topic", name) for name in names]
    if request is not None and (position := _position(since)) is not None:
        query.append(("since", EventIds(Owner.of_request(request), names).sign_position(position)))
    url = f"{reverse('pg_sse:stream')}?{urlencode(query)}"
    # htmx swaps any answer to the first connect that is no stream into the element,
    # such as a proxy's error page or a login page. data-pg-sse marks the element for stream.js.
    attrs = format_html(
        'hx-sse:connect="{}" data-pg-sse hx-status:2xx="swap:none" hx-status:4xx="swap:none" hx-status:5xx="swap:none"',
        url,
    )
    sse = {**(config or {}), **({"pauseOnBackground": False} if persistent else {})}
    if sse:
        attrs += format_html(' hx-config="{}"', json.dumps({"sse": sse}))
    return attrs


def _position(since: object) -> int | None:
    # A missing template variable resolves to "", which would sign an empty position.
    if isinstance(since, int):
        return since
    # StreamPositionMiddleware read it before the view's queries.
    if (read := page_read.get()) is not None:
        return read
    # An async view renders in the event loop, where a query would block it.
    with contextlib.suppress(RuntimeError):
        asyncio.get_running_loop()
        return None
    # A broken transaction refuses every query; the page must still render, with a live stream.
    if connection.needs_rollback:
        return None
    return stream_position()


@register.simple_tag
def sse_scripts(notifications: str = "") -> SafeString:
    """The scripts of the package, deferred.

    `stream.js` retries a stream's first connect after a network error or a 5xx answer,
    such as a proxy's 502 during a deploy. htmx 4 reconnects only a stream that was open.
    It aborts open streams on `beforeunload`, so Firefox and Safari log no `htmx:sse:error`.
    It acts on elements with `data-pg-sse`, which sse_attrs renders.

    `notifications` adds `notifications.js` in its mode, "system" or "page";
    see sse_notifications_script() for what each mode does.
    Raises ValueError for another mode.
    """
    html = _script("stream.js")
    if notifications:
        html += _notifications_script(notifications)
    return html


@register.simple_tag
def sse_notifications_script(mode: str = "system") -> SafeString:
    """The script that shows `notification` events.

    It works with htmx, which dispatches named SSE events as DOM events.
    `mode="system"` shows every notification with the browser's Notification API.
    `mode="page"` dispatches the cancelable DOM event `pg-sse:notification` in a visible tab.
    A notification no listener claims with preventDefault() goes to the Notification API.
    A hidden tab with permission uses the Notification API.
    An element with `data-pg-sse-enable-notifications`, such as a hidden button, asks for permission.
    The tabs of a site show each notification once, also after a replay.
    Where the browser refuses `new Notification()`, such as Chrome on Android, it uses a
    registered service worker, if the page has one.
    Raises ValueError for another mode.
    """
    warnings.warn(
        "sse_notifications_script is deprecated; use {% sse_scripts notifications=... %}. 0.10.0 removes it.",
        DeprecationWarning,
        stacklevel=2,
    )
    return _notifications_script(mode)


def _notifications_script(mode: str) -> SafeString:
    if mode not in MODES:
        raise ValueError(f"The notifications mode is one of {MODES}, not {mode!r}.")
    # System mode is the script's default, so its tag carries no data-mode.
    return _script("notifications.js", mode if mode != "system" else None)


def _script(name: str, mode: str | None = None) -> SafeString:
    src = static(f"django_pg_sse/{name}")
    if mode is None:
        return format_html('<script src="{}" defer></script>', src)
    return format_html('<script src="{}" data-mode="{}" defer></script>', src, mode)
