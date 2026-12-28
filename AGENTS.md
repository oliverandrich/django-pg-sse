# AGENTS.md

Guidance for coding agents and contributors. Development setup and commit conventions are in
[CONTRIBUTING.md](CONTRIBUTING.md).

## What this project is

`django-pg-sse` pushes server-sent events from Django to browsers over PostgreSQL
`LISTEN`/`NOTIFY`. It stores every event, so a reconnecting client replays what it missed.

## Package layout

```
src/django_pg_sse/
├── messages.py      # SSE format, NOTIFY payloads, Message, Owner, Signal, EventIds; Django only for signing
├── publish.py       # broadcast(), broadcast_json(), close_streams(), stream_position(), async variants, logout receiver
├── notifications.py # notify(), anotify(), notification_topic(); JSON events named "notification" on notify:<pk>
├── hub.py           # one listener per event loop; fans events out to the loop's streams
├── views.py         # the SSE endpoint and its authorisation
├── middleware.py    # StreamPositionMiddleware: the render position, read before the view
├── signals.py       # stream_opened, stream_closed, StreamInfo; asend() and close_connection()
├── permissions.py   # the default can_subscribe() policy
├── conf.py          # the PG_SSE setting and its defaults
├── checks.py        # system checks E001 to E005, E008 immediate alias, W001 middleware, W002 to W004 pool (--deploy)
├── models.py        # StreamEvent, the stored events
├── templatetags/pg_sse.py  # sse_attrs and sse_notifications_script
├── static/django_pg_sse/notifications.js  # system and page mode; tests/test_browser.py runs it in Chromium
├── static/django_pg_sse/stream.js  # retries a failed first connect; aborts open streams on beforeunload
│                                    # tests/test_browser.py and tests/test_browser_unload.py run it
├── management/commands/prune_stream_events.py
└── presence/        # optional app django_pg_sse.presence, label django_pg_sse_presence
    ├── __init__.py  # Presence, presence_changed, user_identity; present() and apresent() lazily
    ├── tracker.py   # one Tracker per hub: join, leave, heartbeat, sweeps; present()
    ├── models.py    # PresenceEntry in the UNLOGGED table django_pg_sse_presence
    ├── checks.py    # E006 PRESENCE_TOPICS, E007 PRESENCE_IDENTITY, E009 PRESENCE_LIST_DELAY
    └── apps.py      # registers the checks and the stream signal receivers
```

## Invariants

- `Hub._listen()` reads the newest id before `LISTEN` on first start, so no commit falls between.
  `_catch_up()` replays up to the newest id and then sets `last_id` to it, read topics or not.
  A stream subscribing meanwhile then sees `last_id` past `authorized_at` and checks for closes.
- A LISTEN connection quiet for `HEALTH_SECONDS` must answer `SELECT 1` within `HEALTH_TIMEOUT`.
  Otherwise `_listen()` treats it as lost and reconnects.
  psycopg then waits up to 10 seconds more for the cancelled query before the connection closes.
- `_within()` turns a timeout into `OperationalError`, so callers treat it like a lost connection.
  `_fetch()` and `pool.check()` run within `PG_SSE["QUERY_TIMEOUT"]`; `_check()` within `HEALTH_TIMEOUT`.
  psycopg closes a connection whose server does not answer the cancel, so the retry below applies.
- The hub's connections use `PG_SSE["DATABASE"]` through `hub_database()`.
  `broadcast()`, the stream view and `prune_stream_events` use `default`.
  `_verify_database()` runs as a task after `ready.set()`, within `QUERY_TIMEOUT`.
  It also compares `IMMEDIATE_DATABASE`, connecting through every alias at once under one timeout.
  It logs an error if an alias reaches another database than the hub.
  It runs again after a reconnect if it could not compare.
- `connect_params()` sets keepalives and `tcp_user_timeout` unless `OPTIONS` sets them.
  It sets `connect_timeout` only without `PGCONNECT_TIMEOUT`, `PGSERVICE` and `OPTIONS["service"]`.
- `_Connection.fetch()` and `StreamPool.fetch()` retry once when an `OperationalError` closed the connection.
  `StreamPool.fetch()` first runs `check()`, which drops every closed idle connection of the pool.
  A failed connect and other errors, such as SQL errors, are not retried.
  `StreamPool.transaction()` does not retry; each of its queries runs within `QUERY_TIMEOUT`.
- `broadcast()` writes after the commit, in a short transaction holding an advisory lock.
  Event ids therefore become visible in order. Replay after `Last-Event-ID` depends on it.
- `_replay()` skips an event with a `latest` key when a newer event has the same topic and key.
  It also skips an event whose `expires` lies before `now()`. An expired snapshot still replaces older ones.
  `broadcast()` sets `expires` from `clock_timestamp()`, so both read the database clock.
  The column is nullable, so an older release's INSERT without it writes an event that never expires.
  The stream's replay and the hub's catch-up both use `_replay()`, so both skip replaced snapshots.
  Delivery by NOTIFY sends every event.
  The column has a database default, so an older release's INSERT without it keeps working during a deploy.
- `broadcast(..., immediate=True)` writes through `PG_SSE["IMMEDIATE_DATABASE"]`, never through `default`.
  NOTIFY and the row become visible only at commit, so leaving the caller's transaction needs a second session.
  `_publish_immediately()` refuses that alias inside `atomic()` and waits `QUERY_TIMEOUT` at most for the lock.
  The lock timeout is a CTE of the publish statement, so the send is one statement in autocommit.
  A TestCase that executed an on_commit publish holds the lock; waiting for it from the same thread never ends.
  `_verify_database()`, `close_connection()` and E001 take the alias from `conf.aliases()`.
- `_publish()` runs one statement: it takes the lock, stores the event and sends the NOTIFY.
  The INSERT reads from the lock's CTE, so the event takes its id under the lock.
- Topics starting with `_` are reserved. The view refuses them before `CAN_SUBSCRIBE` runs,
  and `broadcast()` raises `ValueError`. Package code writes them through `_broadcast()`.
- `close_streams()` stores an event on each close topic of the owner, `_close:<kind>:<sha256>`.
  The hub indexes close topics like any topic, so a listener that reconnects still applies them.
- The digest keeps the session key out of the table and fits any primary key into the column.
- `Hub._listen()` passes every NOTIFY already received to `_receive()` at once.
  `_receive()` looks up every payload id with one `id = ANY` query.
  It loads data only for topics it reads, again for streams that subscribed meanwhile.
  It delivers without an await in between and advances `last_id` only afterwards.
- Any role that can connect to the database can NOTIFY the channel, so a payload proves nothing.
  `_receive()` takes topics from the table, and `last_id` counts only stored ids.
  A close therefore needs a stored row, and a forged id neither halts delivery nor raises `authorized_at`.
- `stream()` raises `ImproperlyConfigured` for a request other than `ASGIRequest`, before `get_hub()`.
  Under WSGI, the hub would live in a loop that ends with the request, and `Hub.stop()` would never run.
- An open stream holds no connection from Django's pool. The hub uses connections of its own.
  `Hub.live` runs the queries of live delivery and of the catch-up.
  `Hub.streams` pools up to `STREAM_CONNECTIONS` for the view's replay and revocation queries.
  `views._messages()` closes the request thread's connection after the response middleware.
- The hub's connections bypass Django's connection setup, so `_connect()` applies `assume_role`.
  `connect_params()` uses `get_connection_params()`, which drops `pool`, `isolation_level` and
  `server_side_binding`. It also drops Django's `cursor_factory` and `context`.
- A stream sends event ids signed by `EventIds` for its owner's close topics and its topics.
  Before its first wait on the queue, `_messages()` sends the hub's `last_id` as `POSITION_EVENT`.
  It has a data line, because htmx 4 parsers before 4.0.2 drop a message without one.
  With the queue empty, every event up to that id was sent or is not for the stream.
  Replay needs a validly signed id and no close for the owner after that id.
- `sse_attrs` adds `since`, the render position signed by `EventIds.sign_position()` with a timestamp.
  A connect without a `Last-Event-ID` header replays from it, with the same close check as for `Last-Event-ID`.
  Its salt differs from the event ids', so neither passes for the other. It expires after `POSITION_MAX_AGE`.
- `StreamPositionMiddleware` reads the position before the view for requests accepting `text/html`.
  It skips a stream's connect, whose `Accept` names `text/event-stream`, and runs outside `ATOMIC_REQUESTS`.
  It keeps the position in the ContextVar `publish.page_read` for the request.
  `sse_attrs` takes `since` first, then that position, then reads the position itself.
  `close_streams()` clears it: a position before the owner's close would make the stream skip its replay.
- `views._with_keepalives()` wraps `_messages()` and sends a keepalive after `KEEPALIVE_SECONDS` without output.
  `_messages()` therefore has no keepalive logic of its own; it may wait on anything.
- `stream_opened` and `stream_closed` come in pairs: `_messages()` sends closed once opened began.
  The closed send runs under `asyncio.shield`, so a second cancellation cannot cut it short.
  `signals.asend()` runs receivers through `asend_robust()`, so a failing receiver is logged and the stream goes on.
  It then closes the request thread's connection again, which a sync receiver may have opened.
- `StreamInfo.request` is the request that opened the stream. Its session and user load lazily,
  so receivers read them in sync code.
- `Hub.stop()` awaits each callback in `Hub.on_stop`, then closes its connections even if one raised.
  A stopped pool refuses to reopen. `get_hub()` would start a new hub with a pool nothing closes,
  so code that runs after a stream ended calls `get_hub(create=False)`.
- `Hub.extensions` holds state of optional apps for the hub's lifetime, keyed by app name.
- Presence: a `Tracker` lives in `hub.extensions["django_pg_sse.presence"]` and registers its `stop()` in `Hub.on_stop`.
  `stream_closed` looks it up through `get_hub(create=False)`, so a late close starts no hub.
- `Tracker.stop()` marks every stream it tracks closed, so other workers report the leaves after `GRACE_SECONDS`.
  A join that resumes after the stop finds `stopped` set and writes nothing.
- Presence changes for one topic and identity hold an advisory lock, taken in one statement in key order.
  So two workers never both report a join or a leave, and a hash collision cannot deadlock.
- `abroadcast_present()` coalesces calls per topic in `Tracker.send_list()` and reads `present()` after `PRESENCE_LIST_DELAY`.
  Without a running hub it sends at once, through `get_hub(create=False)`. `Tracker.stop()` cancels pending sends.
- `Tracker.join()` registers the stream before it writes, so a cancellation after the commit still leaves.
- The heartbeat refreshes existing rows with a plain `UPDATE`.
  Only rows it did not find go through the locked `_write()`, which reports their readers as joined.
- `stream_closed` only marks rows closed, batched per loop turn. One pending sweep reports the leaves
  after `GRACE_SECONDS`, so a reconnect in that time changes nothing.
- A sweep deletes rows closed past `GRACE_SECONDS` or without a heartbeat for `EXPIRE_SECONDS`.
  `present()` skips the same rows through `GONE`, even before a sweep runs.
  `_write()` ignores them too, so a reader back after a stopped worker's grace period joins again.
- `present()` reads through `hub_database()` and bypasses routers: a standby refuses UNLOGGED tables.
- An identity is visible to every reader of the topic, so it must never contain a session key.
- htmx 4 swaps an answer to the first connect that is no stream into the element and never retries it.
  `sse_attrs` therefore renders `hx-status:2xx`, `4xx` and `5xx` with `swap:none`.
  htmx reads `hx-status` only for such answers; an open stream's messages still swap.
  Under `implicitInheritance` elements inside inherit them.
  `stream.js` retries elements with `data-pg-sse` after a network error or a 5xx, without an open stream.
  It retries a 4xx never, since a refused topic or a login page lasts.
  It skips a retry while a connect is in flight: the extension would open a second stream.
- Firefox and WebKit cancel an open stream's fetch when a navigation starts, before `pagehide`.
  hx-sse logs that as `htmx:sse:error`, so `stream.js` aborts a stream it reads on `beforeunload`.
  It skips a stream whose reconnect is pending: hx-sse ends a stream whose reconnect fetch was aborted.
  It sets `reconnectDelay` to 3 s first, so no reconnect fails during unload.
  `htmx:sse:before:connection` follows the delay's computation and restores it for later attempts.
  A page that stays reconnects with `Last-Event-ID`.
  This reads `reader`, `config` and `abortController` of hx-sse 4.0.2's connection object.
  Since Firefox 104 a `beforeunload` listener no longer keeps a page out of the bfcache.
- `notifications.js` checks and records a shown id under the Web Lock `pg-sse:notifications`.
  `settled()` in `tests/test_browser.py` requests the same lock to wait for those decisions.
  Web Locks need a secure context, so the browser tests serve `https://pg-sse.test`.
- `__init__.py` must not import the model at module level. Django imports the package while it
  loads `INSTALLED_APPS`, before models can load.

## Checks

Run ruff and ty through `uv run` or `mise run check`, never bare.
A bare `ruff` or `ty` resolves through `PATH` and can be another version than `uv.lock` pins.
pre-commit and CI run the locked one, and editor extensions find it in `.venv`.

## Docs

`docs/` builds with [Zensical](https://zensical.org) on Read the Docs.
`nav` in `zensical.toml` groups the pages into Guides, Reference and Project; add a new page there.
`docs/index.md` includes the README.
The README stays a short entry: features, quickstart, links. Details belong in a guide.
Its links point to Read the Docs, so they work on GitHub and PyPI.
`docs/changelog.md` includes CHANGELOG.md.
`docs/api.md` lists the public API for mkdocstrings; add a new public name there.
mkdocstrings reads the source without importing it.
Document an attribute with a string below it, since mkdocstrings ignores `#:` comments.
`docs/settings.md` lists every `PG_SSE` key; `tests/test_docs.py` fails when one is missing.
`mise run build-docs` builds with `--strict`, as the CI job does.
`mise run serve-docs` rebuilds on change.
`tests/test_docs.py` fails when a module or an exported name lacks a docstring.

A guide in `docs/` follows these rules:

- A section shows the use first; limits and errors follow.
- Common cases come first; edge cases close the guide. A rare edge case gets no complex recipe.
- Attributes, limits, wire formats and the hub's internals belong in the API reference or `deployment.md`.
- Each sentence answers a question the reader has at that point.
- A promise names its condition in the same sentence, and every term is unambiguous.

## Tests

The suite needs a PostgreSQL server; `tests/settings.py` reads `POSTGRES_*` variables and
defaults to the local Unix socket. Hub tests run in the test's own event loop: decorate them with
`stops_the_hub`, because Django's test cases run no `asyncTearDown`. `Hub.stop()` also stops the
presence tracker.
Browser tests carry the marker `browser`; pytest deselects them, `mise run test-browser` runs them.
`tests/test_browser_unload.py` runs in Chromium, Firefox and WebKit against a local server.
`Page.route()` answers with a complete body, so only a real server holds a stream open.
Server tests carry the marker `server`; `mise run test-server` installs the dependency group `server` and runs them.
`tests/test_servers.py` starts granian, uvicorn and daphne on `tests/asgi.py` and the test database.
`tests/asgi.py` shortens `KEEPALIVE_SECONDS` and logs `stream_closed` to a file through environment variables.
`tests/js/htmx-4.0.2/` is htmx from npm, unchanged; pre-commit excludes it.
Keep a reference to every stream a test opens: the garbage collector finalises a dropped stream at a
random moment, which closes it and sends `stream_closed`.
