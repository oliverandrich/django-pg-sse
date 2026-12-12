# Who may read a topic

`PG_SSE["CAN_SUBSCRIBE"]` names a function `(request, topic) -> bool`. The default opens
`public:` topics to everyone, and `user:<pk>` and `notify:<pk>` to that user. It closes every other kind.
Topics starting with `_` are reserved for the package, such as the topics `close_streams()` writes to.
The view answers a request for them with a 403, before it calls `CAN_SUBSCRIBE`.
`broadcast()` raises `ValueError` for them.

```python
PG_SSE = {"CAN_SUBSCRIBE": "myproject.events.can_subscribe"}
```

```python
from django_pg_sse.permissions import can_subscribe as default


def can_subscribe(request, topic):
    kind, _, key = topic.partition(":")
    if kind == "room":
        return request.user.is_authenticated and Membership.objects.filter(room=key, user=request.user).exists()
    return default(request, topic)
```

A refused topic gets a 403 without a body. htmx does not retry it.
htmx 4 swaps error responses into the target, by default the element with `hx-sse:connect`.
The empty body clears that element, so keep it empty, as in [Getting started](getting-started.md#a-first-stream).
With `DEBUG` on, django-htmx replaces the whole page with the body of a 400, 403, 404 or 500.
A refused stream then leaves a blank page, and only the browser console shows the 403.

The check runs when a stream opens. After taking access away, call `close_streams()`:

```python
from django_pg_sse import close_streams

close_streams(user=user)  # every stream of the user
close_streams(session=request.session)  # the streams of one session
```

Each stream receives an event named `closed` and ends. htmx reconnects, and the check runs again.
Add `hx-sse:close="closed"` to a stream element that should stop instead. Logging out closes the
streams of that session, so other tabs lose the user's topics.
