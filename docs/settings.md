# Settings

## `PG_SSE`

`PG_SSE` in your settings is a dict.
Each key you set overrides its default; the others keep theirs.

```python
PG_SSE = {
    "CAN_SUBSCRIBE": "myproject.events.can_subscribe",
    "RETENTION_HOURS": 48,
}
```

### `CAN_SUBSCRIBE`

Default: `"django_pg_sse.permissions.can_subscribe"`

The dotted path to a function `(request, topic) -> bool`.
It decides whether the request may read a topic, when a stream opens.
The default opens `public:` topics to everyone, and `user:<pk>` and `notify:<pk>` to that user.
See [Who may read a topic](access.md).

### `RETENTION_HOURS`

Default: `24`

How many hours `prune_stream_events` keeps an event.
`prune_stream_events --hours N` overrides it for one run.
A reconnecting browser replays missed events from this window.
It must be a positive integer; the system check `pg_sse.E003` reports any other value.

### `STREAM_CONNECTIONS`

Default: `4`

The size of each worker's pool for the replay and revocation queries of opening streams.
A worker holds up to 2 + `STREAM_CONNECTIONS` connections; see [Deployment](deployment.md#connections).
The hub compares its alias with `default` and `IMMEDIATE_DATABASE` when they differ from it.
For that it opens up to three more connections at once, for a moment.
It must be a positive integer; the system check `pg_sse.E002` reports any other value.

### `QUERY_TIMEOUT`

Default: `30`

The seconds after which a query on the hub's live connection or stream pool gives up.
psycopg can add up to 10 seconds while it cancels the query.
The same limit bounds the pool's check of its connections and the comparison of `DATABASE` with the other aliases.
An immediate send waits as long for the publish lock, then raises `OperationalError`.
It must be a positive number; the system check `pg_sse.E004` reports any other value.
See [Failures](deployment.md#failures).

### `DATABASE`

Default: `"default"`

The `DATABASES` alias of the hub's own connections.
It must reach the same database as `default`, which `broadcast()` writes to.
Use it to bypass a PgBouncer in transaction mode; see [PgBouncer](deployment.md#pgbouncer).
The system check `pg_sse.E005` reports an alias that `DATABASES` does not define.
`pg_sse.E001` reports an alias that is not PostgreSQL.

### `IMMEDIATE_DATABASE`

Default: `None`

The `DATABASES` alias that `broadcast(..., immediate=True)` and `notify(..., immediate=True)` write through.
It must reach the same database as `default`, outside the caller's transaction.
It may name the hub's `DATABASE` alias. Without it, an immediate send raises `ImproperlyConfigured`.
The system check `pg_sse.E008` reports an undefined alias, `default`, `ATOMIC_REQUESTS` and `AUTOCOMMIT` off.
`pg_sse.E001` reports an alias that is not PostgreSQL.
See [Sending now](sending-now.md).

### `PRESENCE_TOPICS`

Default: `[]`

Topic prefixes whose readers `django_pg_sse.presence` tracks, such as `["room:"]`.
Streams on other topics write no presence rows.
It must be a list of strings; the system check `pg_sse.E006` reports any other value.
See [Presence](presence.md).

### `PRESENCE_IDENTITY`

Default: `"django_pg_sse.presence.user_identity"`

The dotted path to a function `(request) -> (identity, meta) | None`.
It names the reader of a stream that opens on a presence topic; None leaves the stream untracked.
The default returns `("user:<pk>", {"name": username})` for a logged-in user and None otherwise.
The system check `pg_sse.E007` reports a value that names no function.
See [Presence](presence.md#identity).

### `PRESENCE_LIST_DELAY`

Default: `0.5`

Seconds `abroadcast_present()` waits before it reads and sends a topic's list.
Calls for the topic in that time join one send.
A longer delay sends fewer lists in a wave of joins and shows each change later.
The system check `pg_sse.E009` reports a value that is not a number of 0 or more.
See [Presence](presence.md#how-the-list-is-sent).

## Other settings that apply

### `DATABASES`

The hub's connections take host, port, user, password and the libpq `OPTIONS` of their alias.
They also apply `OPTIONS["assume_role"]`.
`pool`, `isolation_level` and `server_side_binding` do not apply; the hub runs in autocommit.
They add these libpq defaults, which a key in `OPTIONS` replaces:

| Option | Default |
|---|---|
| `connect_timeout` | `10`, unless `PGCONNECT_TIMEOUT`, `PGSERVICE` or `OPTIONS["service"]` is set |
| `keepalives` | `1` |
| `keepalives_idle` | `30` |
| `keepalives_interval` | `10` |
| `keepalives_count` | `3` |
| `tcp_user_timeout` | `30000` (milliseconds; Linux only) |

Django's own connections to `default`, the hub's alias and `IMMEDIATE_DATABASE` should use Django's pool, `OPTIONS["pool"]`.
`manage.py check --deploy` warns without it: `pg_sse.W002` for `default`, `pg_sse.W003` for the hub's alias.
`pg_sse.W004` covers `IMMEDIATE_DATABASE`, unless it is the hub's alias, which W003 covers.
[Deployment](deployment.md#djangos-connection-pool) explains why.

### `SECRET_KEY` and `SECRET_KEY_FALLBACKS`

`Last-Event-ID` values are signed with `SECRET_KEY`.
A key in `SECRET_KEY_FALLBACKS` keeps the ids signed with it valid; see [Security](deployment.md#security).

### `MIDDLEWARE`

The stream view and the default `CAN_SUBSCRIBE` read `request.user`.
The system check `pg_sse.W001` warns without `AuthenticationMiddleware` or a subclass of it.
It also warns when `django.contrib.auth` is not installed, whatever sets `request.user`.
A session is optional; without one, `close_streams(session=...)` reaches no stream.

## Fixed values

These values are part of the package's behaviour and cannot be set.

| Value | Meaning |
|---|---|
| 15 seconds | A stream sends a keepalive comment after this long without output. |
| 60 seconds | A new stream whose hub has not listened for this long ends. |
| 30 + 10 seconds | A quiet `LISTEN` connection gets a `SELECT 1` after 30 seconds and must answer within 10. |
| 0.5, 1, 2, 5 seconds | The delays between the listener's reconnect attempts; after these, it retries every 5 seconds without limit. |
| 1000 events | A stream's queue; a client that falls further behind is disconnected and replays. |
| 500 events | One replay batch; a longer replay ends the stream, and the reconnect fetches the next batch. |
| 15 seconds | Presence: each worker refreshes the rows of its open streams and sweeps. |
| 45 seconds | Presence: a row without a heartbeat for this long belongs to a stopped worker and is swept. |
| 5 seconds | Presence: a closed stream's row stays this long, so a reconnect sends no leave. |
