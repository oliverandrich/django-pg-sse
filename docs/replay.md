# Replay

Every event is stored. A reconnecting browser sends `Last-Event-ID` and receives what it missed.
Before it waits for events, a stream sends its position as an event named `pg-sse:position`.
A stream that has received no event then resumes too.
Event ids are signed with `SECRET_KEY` for the user, the session and the topics of the stream.
An unsigned id, or one signed for another stream, replays nothing; the stream starts with live events.
A `close_streams()` for the owner after the id also skips the replay.
The events from the time without access then stay unread.
Run `manage.py prune_stream_events` regularly, for example hourly; it deletes events older than
`PG_SSE["RETENTION_HOURS"]` (default 24).

## From the render

A page renders its state, such as a chat history, and htmx opens the stream afterwards.
`{% sse_attrs %}` puts the position the page rendered at into the stream URL as `since`.
The first connect replays the events after it, so an event sent while the page loads still arrives.
The position is signed like an event id, for the owner and the topics, and holds for 10 minutes.
A cached or long-hidden page therefore connects with live events only.
A reconnect sends `Last-Event-ID`, which takes precedence over `since`.

The tag reads the position when it renders.
A query that runs before the tag can miss an event that commits between the two.
A query after the tag can show an event that the replay then sends again.
For an exact position, read it in the view before the page's queries:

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

An async view uses `await astream_position()`; the tag cannot query in an async context.
An event that arrives twice appends twice with `hx-swap-oob="beforeend:..."`.
Give each rendered item a stable id, such as `id="message-42"`, and swap that id instead.

## Snapshots

Some events are snapshots that replace the previous one, such as an online list.
`latest` gives them a key, and a replay skips a snapshot when a newer one has the same topic and key:

```python
broadcast("room:1", online_html, latest="online")
```

An open stream receives every snapshot as it is sent.
The hub's catch-up after a lost `LISTEN` connection is a replay and skips replaced snapshots too.
Events without `latest` are replayed in full.

## Expiry

Some events are news only for a while, such as a notification.
`max_age` gives the seconds after which a replay skips the event:

```python
broadcast("public:news", banner_html, max_age=300)
```

The database clock sets the expiry, so the clocks of browsers and workers do not matter.
An open stream receives the event as it is sent, and the catch-up skips it once expired.
An expired snapshot still replaces older ones with its key, so a replay then sends none of them.

## Hidden tabs

htmx's `hx-sse` closes the stream of a hidden tab and reconnects when the tab is visible again.
The replay then delivers what the tab missed, in order.
A tab hidden for longer than the retention misses the events pruned meanwhile.
More than 500 missed events end the stream after one batch, and the next reconnect fetches the next batch.
`{% sse_attrs ... persistent=True %}` keeps a hidden tab's stream open.
It renders `hx-config='{"sse": {"pauseOnBackground": false}}'` on the stream element.
