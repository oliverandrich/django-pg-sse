# Design

## How it works

- `broadcast()` writes the event after the commit, in a short transaction that holds an advisory
  lock. Event ids therefore become visible in order, which keeps the replay exact.
- `NOTIFY` carries only the id and the topic, so the 8000-byte payload limit does not apply.
- The number of connections per ASGI worker does not grow with the number of open streams.
  Open streams hold no connection from Django's pool.
- A listener that loses its connection reconnects and loads the events it missed from the table.
- After 30 seconds without a NOTIFY, the listener sends `SELECT 1` and waits up to 10 seconds.
  Without an answer, it reconnects; psycopg can add up to 10 seconds while it cancels the query.
  This replaces a half-open LISTEN connection, such as after a failover, within about a minute.
- A query on the other connections gives up after `PG_SSE["QUERY_TIMEOUT"]` (default 30) seconds.
  psycopg can add up to 10 seconds while it cancels the query.
  If the server does not answer, the query runs once more on a new connection, with the same limits.
- A query on a connection that a database restart ended runs once more on a new connection.
- The view opts out of `ATOMIC_REQUESTS`, which Django does not allow for async views.
- `close_streams()` stores an event on a close topic of the user or the session.
  Only a process with a stream of that owner acts on it.
- Each listener checks every `NOTIFY` against the table, so only stored events count.
  Each worker runs one query per batch of `NOTIFY`s, also for topics no stream of it reads.
- A close topic holds a SHA-256 digest of the user's primary key or the session key.

## Compared to django-eventstream

[django-eventstream](https://github.com/fanout/django-eventstream) also serves server-sent events
from Django. It shares no code or API with this package. This comparison refers to its release 5.3.4.

django-pg-sse supports PostgreSQL only and ASGI only. In return it needs no other service.

| | django-pg-sse | django-eventstream |
|---|---|---|
| Delivery across processes | PostgreSQL `LISTEN`/`NOTIFY` | Redis pub/sub or a GRIP proxy such as Pushpin; otherwise the sending process only |
| Sending | After the transaction commits; a rollback sends nothing. `immediate=True` sends at once | At once, without `on_commit` |
| Storage | Every event | Optional, per channel |
| Event ids | One sequence, in commit order across all topics | One counter per channel |
| `Last-Event-ID` | Signed for the user, the session and the topics | Chosen by the client |
| Stream lifecycle | `stream_opened` and `stream_closed` signals | None |
| Revoking access | `close_streams()` for a user or a session, in every process | `channel_permission_changed()` for a user and a channel, in the calling process and at a GRIP proxy |
| Payload | HTML for htmx, JSON for client code, or any text | JSON by default, or any text |
| Servers | ASGI | ASGI, or WSGI behind a GRIP proxy |

django-eventstream with Pushpin or Fanout holds the open connections outside Django.
That scales to more concurrent connections than an ASGI worker holds.
Without such a proxy, both packages hold each open stream in an ASGI worker.

django-pg-sse serialises `broadcast()` through an advisory lock, so the events per second have a
lower ceiling than with Redis.

## Compatibility

The public API is every name in the
[API reference](api.md), the `PG_SSE` settings,
the stream URL and the events a stream sends.
Before 1.0, a minor release may break it, but never without notice.
The minor release before announces each breaking change in the changelog.
Where the code can detect the old use, that release also emits a `DeprecationWarning`.
A patch release breaks nothing.
Dropping a Python, Django or PostgreSQL version after its upstream end of life is not a breaking change.
