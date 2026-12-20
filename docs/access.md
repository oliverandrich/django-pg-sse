# Who may read a topic

`PG_SSE["CAN_SUBSCRIBE"]` names a function `(request, topic) -> bool`. The default opens
`public:` topics to everyone, and `user:<pk>` and `notify:<pk>` to that user. It closes every other kind.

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

A refused topic gets a 403. With `sse_attrs` or its `hx-status` attributes, the element keeps its content.
Neither htmx nor `sse_scripts` retries a 4xx.

## Taking access away

The check runs when a stream opens. After taking access away, call `close_streams()`:

```python
from django_pg_sse import close_streams

close_streams(user=user)  # every stream of the user
close_streams(session=request.session)  # the streams of one session
```

Each stream receives an event named `closed` and ends. htmx reconnects, and the check runs again.
Add `hx-sse:close="closed"` to a stream element that should stop instead. Logging out closes the
streams of that session, so other tabs lose the user's topics.

## Reserved topics

The view refuses topics starting with `_` with a 403, before it calls `CAN_SUBSCRIBE`.
[Reserved names](sending.md#reserved-names) lists every name the package reserves.

## With django-htmx

With `DEBUG` on, django-htmx's script replaces the whole page with the body of a 400, 403, 404 or 500.
A refused stream then leaves a blank page, and only the browser console shows the 403.
