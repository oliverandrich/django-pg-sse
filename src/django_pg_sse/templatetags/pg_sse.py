"""{% sse_attrs %} for an htmx stream element, {% sse_notifications_script %} for notifications."""

import json
from typing import Any
from urllib.parse import urlencode

from django import template
from django.templatetags.static import static
from django.urls import reverse
from django.utils.html import format_html
from django.utils.safestring import SafeString

from django_pg_sse.notifications import notification_topic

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
) -> SafeString:
    """The `hx-sse:connect` attribute for `topics`, and `hx-config` when needed.

    `user` adds `user:<pk>` of a logged-in user, `notifications` its notification_topic().
    Both need a rendering with a request.
    A CAN_SUBSCRIBE of your own must allow these topics, or the view refuses the whole stream.
    `persistent` keeps the stream of a hidden tab open, so notifications arrive there.
    `config` holds further options of htmx's `sse` config, such as `reconnectDelay`.
    It leaves out empty topics. Without a topic it renders nothing, since the view refuses that.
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
    url = f"{reverse('pg_sse:stream')}?{urlencode([('topic', name) for name in names])}"
    attrs = format_html('hx-sse:connect="{}"', url)
    sse = {**(config or {}), **({"pauseOnBackground": False} if persistent else {})}
    if sse:
        attrs += format_html(' hx-config="{}"', json.dumps({"sse": sse}))
    return attrs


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
    if mode not in MODES:
        raise ValueError(f"sse_notifications_script takes a mode of {MODES}, not {mode!r}.")
    src = static("django_pg_sse/notifications.js")
    if mode == "system":
        return format_html('<script src="{}" defer></script>', src)
    return format_html('<script src="{}" data-mode="{}" defer></script>', src, mode)
