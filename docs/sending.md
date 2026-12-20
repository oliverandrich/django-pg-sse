# Sending events

Send HTML to a topic. The event goes out when the current transaction commits; a rollback sends nothing.
An error or a progress report can go out at once; see [Sending now](sending-now.md).

The data goes out unchanged, so escape user input, as templates do by default.

```python
from django_pg_sse import broadcast

html = '<ul id="news" hx-swap-oob="beforeend"><li id="news-7">Hi</li></ul>'
broadcast("public:news", html)
```

## Sync and async views

Each sending function has an async variant with the prefix `a`:
`abroadcast()`, `abroadcast_json()`, `aclose_streams()` and `anotify()`.
A sync view calls the plain function; an async view awaits the variant.

```python
from django_pg_sse import abroadcast, broadcast


def post_message(request, room_pk):
    message = Message.objects.create(room_id=room_pk, text=request.POST["text"])
    broadcast(f"room:{room_pk}", render_to_string("chat.html#message", {"message": message}))


async def apost_message(request, room_pk):
    message = await Message.objects.acreate(room_id=room_pk, text=request.POST["text"])
    await abroadcast(f"room:{room_pk}", render_to_string("chat.html#message", {"message": message}))
```

Both wait for the commit of the current transaction. Without one, as in most async views, the event goes out at once.
The plain functions use `transaction.on_commit()`, which raises `SynchronousOnlyOperation` in async code.

## JSON for client code

`broadcast_json()` sends a value as JSON, encoded with `DjangoJSONEncoder`. It needs an event name.

```python
from django_pg_sse import broadcast_json

broadcast_json(f"room:{room.pk}", {"online": 12}, event="presence")
```

htmx dispatches a named event as a DOM event on the element with `hx-sse:connect`. The event
bubbles, and `event.detail.data` holds the text. Some names are reserved; see [Reserved names](#reserved-names).

```js
document.body.addEventListener("presence", (event) => {
  const { online } = JSON.parse(event.detail.data);
});
```

Without htmx, `EventSource.addEventListener("presence", ...)` receives the same event.

## Reserved names

The package reserves some topics and event names. `broadcast()` raises `ValueError` for them.

- Topics starting with `_`, such as the topics `close_streams()` writes to.
  The stream view refuses them with a 403.
- The event names `closed` and `hx:release`, which end or release the stream.
- Event names starting with `pg-sse:`, the prefix of the package's own events.
  These include `pg-sse:position` and `pg-sse:notification`, the DOM event of [page mode](notifications.md#page-mode).

## Duplicates

A stream sends no event twice; a reconnect resumes after the browser's `Last-Event-ID`.
A page can still show an item that its stream then delivers again.
That happens when the item commits between the page's render position and the view's query.
The package accepts this rare duplicate over a lost event.
An event that replaces an element by its id, with `hx-swap-oob="true"`, shows no duplicate.
