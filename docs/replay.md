# Replay

Every event is stored. A reconnecting browser sends `Last-Event-ID` and receives what it missed.
A stream that has received no event yet resumes too.
Run `manage.py prune_stream_events` regularly, for example hourly; it deletes events older than
`PG_SSE["RETENTION_HOURS"]` (default 24).

## From the render

A page renders its state, such as a chat history, and htmx opens the stream afterwards.
An event sent in between would be lost.
`{% sse_attrs %}` therefore puts the position the page rendered at into the stream URL as `since`.
The first connect replays the events after it.
A reconnect sends `Last-Event-ID`, which takes precedence over `since`.

`StreamPositionMiddleware` reads that position before the view runs its queries:

```python
MIDDLEWARE = [
    # ...
    "django_pg_sse.middleware.StreamPositionMiddleware",
]
```

Without it, the tag reads the position when it renders, after the view's queries.
An event that commits between the two then shows neither on the page nor in the replay.
In an async context, the tag reads no position at all; the middleware gives async views one.

The middleware reads for every request that accepts `text/html`, except a stream's connect.
That costs one index query per such request, also for a page without a stream.
A view without queries of its own then opens a database connection.

Without the middleware, read the position in the view before the page's queries:

```python
from django_pg_sse import stream_position


def room(request, pk):
    position = stream_position()
    messages = list(Message.objects.filter(room=pk))
    return render(request, "room.html", {"messages": messages, "position": position})
```

```html+django
<div {% sse_attrs "room:1" since=position %}></div>
```

An async view uses `await astream_position()`. `since` takes precedence over the middleware's position.
A page's queries can show an event that the replay then sends again; see [Duplicates](sending.md#duplicates).

## Snapshots

Some events are snapshots that replace the previous one, such as an online list.
`latest` gives them a key, and a replay skips a snapshot when a newer one has the same topic and key:

```python
broadcast("room:1", online_html, latest="online")
```

An open stream receives every snapshot as it is sent.
Events without `latest` are replayed in full.

## Expiry

Some events are news only for a while, such as a notification.
`max_age` gives the seconds after which a replay skips the event:

```python
broadcast("public:news", banner_html, max_age=300)
```

An open stream receives the event as it is sent.
The database clock sets the expiry, so the clocks of browsers and workers do not matter.
An expired snapshot still replaces older ones with its key, so a replay then sends none of them.

## Hidden tabs

htmx's `hx-sse` closes the stream of a hidden tab and reconnects when the tab is visible again.
The replay then delivers what the tab missed, in order.
More than 500 missed events end the stream after one batch, and the next reconnect fetches the next batch.
`{% sse_attrs ... persistent=True %}` keeps a hidden tab's stream open.
It renders `hx-config='{"sse": {"pauseOnBackground": false}}'` on the stream element.

## When a replay is skipped

The stream then starts with live events only.

- The id or position is unsigned, or signed for another user, session or set of topics.
  Ids and positions are signed with `SECRET_KEY`.
- A `close_streams()` for the owner came after the id or position.
  The events from the time without access stay unread.
  A view that calls `close_streams()` therefore reads its position after the close.
  With the middleware, the tag does that by itself.
- The position from the render is older than 10 minutes, as on a cached or long-hidden page.

A replay cannot send events that `prune_stream_events` already deleted.
