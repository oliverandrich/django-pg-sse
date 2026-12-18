# Sending events

Send HTML to a topic. The event goes out when the current transaction commits; a rollback sends
nothing. An error or a progress report can go out at once; see [Sending now](sending-now.md). The data goes out unchanged, so escape user input, as templates do by default. A topic
has at most 200 characters and an event name at most 100; `broadcast()` raises `ValueError` for
longer ones.

```python
from django_pg_sse import broadcast

html = '<ul id="news" hx-swap-oob="beforeend"><li id="news-7">Hi</li></ul>'
broadcast("public:news", html)
```

## Duplicates

A stream sends no event twice; a reconnect resumes after the browser's `Last-Event-ID`.
A page can still show an element before its stream delivers the same event.
The hub's catch-up after a lost `LISTEN` connection is one such case.
htmx 4 appends with `beforeend` without comparing ids.
A target that skips an existing element prevents the second copy:

```html
<ul hx-swap-oob='beforeend target:"#news:not(:has(> #news-7))"'><li id="news-7">Hi</li></ul>
```

## From async code

`broadcast()`, `broadcast_json()` and `close_streams()` register with `transaction.on_commit()`.
Django allows that only in sync code; async code gets `SynchronousOnlyOperation`.
Async code awaits `abroadcast()`, `abroadcast_json()` and `aclose_streams()` instead.

```python
from django_pg_sse import abroadcast


async def post_message(request, room_pk):
    message = await Message.objects.acreate(room_id=room_pk, text=request.POST["text"])
    await abroadcast(f"room:{room_pk}", render_to_string("chat.html#message", {"message": message}))
```

## JSON for client code

`broadcast_json()` sends a value as JSON, encoded with `DjangoJSONEncoder`. It needs an event name.

```python
from django_pg_sse import broadcast_json

broadcast_json(f"room:{room.pk}", {"online": 12}, event="presence")
```

htmx dispatches a named event as a DOM event on the element with `hx-sse:connect`. The event
bubbles, and `event.detail.data` holds the text. `broadcast()` refuses the event names `closed`
and `hx:release`, which end or release the stream.
It also refuses `pg-sse:position`, which carries a stream's position, and `pg-sse:notification`,
the DOM event of [page mode](notifications.md#page-mode).
The package names its own events with the prefix `pg-sse:`.
Another name with that prefix emits a `DeprecationWarning`; 0.8.0 refuses it.

```js
document.body.addEventListener("presence", (event) => {
  const { online } = JSON.parse(event.detail.data);
});
```

Without htmx, `EventSource.addEventListener("presence", ...)` receives the same event.
