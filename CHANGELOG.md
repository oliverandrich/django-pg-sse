# Changelog

## 0.9.1 (2026-12-22)

### 🐛 Bug Fixes
- **Leaving a page with an open stream no longer logs `htmx:sse:error` in Firefox and Safari.**
  The browsers cancel the stream's fetch when a navigation starts, and hx-sse logged that as an error.
  `stream.js`, loaded by `{% sse_scripts %}`, now aborts the stream on `beforeunload`.
  A page that stays, such as after a download link, reconnects after 3 seconds and replays missed events.

## 0.9.0 (2026-12-20)

### 🚀 Features
- **The opt-in `StreamPositionMiddleware` reads the render position before the view.**
  With it, an event that commits between the view's queries and the render replays on the first connect.
  It also gives async views a position.
- **The new tag `{% sse_scripts %}` retries a stream's failed first connect, such as during a deploy.**
  Its `stream.js` retries after a network error or a 5xx, with htmx's reconnect options; a 4xx gets none.
  `notifications="system"` or `"page"` also loads `notifications.js`.
  It retries elements with `data-pg-sse`, which `sse_attrs` renders; add it where you build the element yourself.

### ⚠️ Deprecations
- **`sse_notifications_script` is deprecated; 0.10.0 removes it.**
  Use `{% sse_scripts notifications="system" %}` or `"page"`. It emits a `DeprecationWarning`.

### 🐛 Bug Fixes
- **An answer to a stream's first connect that is no stream no longer replaces the element's content.**
  htmx swapped any such answer into the element with `hx-sse:connect`.
  That put a refused topic's 403, a login page, a proxy's 502 page or Django's debug page into the page.
  `sse_attrs` now renders `hx-status:2xx`, `hx-status:4xx` and `hx-status:5xx` with `swap:none`.
  Write these attributes yourself where you build `hx-sse:connect` without the tag.
- **A reader back after the grace period is reported as joined again.**
  A worker that stopped left its readers' rows closed, and only a sweep deletes them.
  A reconnect before that sweep counted the old row as present, so no `presence_changed` was sent.
  Other tabs then never listed the reader. The same held for a row expired after a crash.

### 📚 Documentation
- **The guides show the use first and move limits and internals to the end or the reference.**
  `sending.md` gains "Sync and async views" and "Reserved names".
  `replay.md` collects the cases without replay under "When a replay is skipped".
- **The deployment guide quotes the load test of the new demo chat,** with rooms, direct messages and presence.

## 0.8.0 (2026-12-19)

### 💥 Breaking Changes
- **`broadcast()` refuses every event name starting with `pg-sse:`.**
  The package names its own events with this prefix. 0.7.0 announced the change with a `DeprecationWarning`.
  Such a name now raises `ValueError`, like the other reserved names.
- **`sse_attrs` without `since=` queries the database once per render.**
  A `SimpleTestCase` that renders it fails, since `SimpleTestCase` forbids queries.
  Use `TestCase`, or pass `since=` from `stream_position()`.

### 🚀 Features
- **A page receives the events sent between its render and its first connect.**
  `sse_attrs` adds the position the page rendered at to the stream URL, signed for the owner and topics.
  The first connect replays from it; the position expires after 10 minutes.
  `stream_position()` and `astream_position()` read it in a view before the page's queries, for `since=`.
- **`abroadcast_present(topic, render, ...)` broadcasts a topic's rendered presence list.**
  In a receiver it sends after the new setting `PRESENCE_LIST_DELAY`, 0.5 seconds by default.
  Calls for the topic meanwhile join that send, so a wave of joins sends one list per worker.
  The system check `pg_sse.E009` reports an invalid delay.

### 🐛 Bug Fixes
- **An outdated online list no longer stays on the tabs.**
  With the guide's `apresent()` and `abroadcast()`, two workers could send their lists in reverse order.
  The guide now uses `abroadcast_present()`.
- **The stream view raises `ImproperlyConfigured` under a WSGI server.**
  Under WSGI, Django reads an async response whole before it sends, so a stream sent nothing.
  The view also started a hub in the request's event loop, and that hub kept its connections open.
  The view now refuses the request before it starts a hub.
  A test that calls `stream()` directly needs a request from `AsyncRequestFactory`; one from `RequestFactory` now raises.

### 📚 Documentation
- **A Home entry at the top of the sidebar leads back to the start page.**
- **The sidebar group Background is now called Project,** as in django-tailwind-cli.

## 0.7.0 (2026-12-18)

### 🚀 Features
- **`broadcast(..., immediate=True)` sends an event now, whatever becomes of the transaction.**
  Before, every event waited for the commit, and a rollback dropped it.
  An error under `ATOMIC_REQUESTS` or progress inside a long transaction never reached the browser in time.
  The event is written through the new setting `PG_SSE["IMMEDIATE_DATABASE"]`, a second alias of the database.
  `broadcast_json()`, `notify()` and the async variants take the flag too. The default stays on commit.
  The system check `pg_sse.E008` reports an unusable alias. See the new guide "Sending now".
  `check --deploy` warns with `pg_sse.W004` when that alias has no connection pool.
- **`{% sse_notifications_script mode="page" %}` shows notifications in the page.**
  Before, every notification went to the Notification API, and nothing showed without permission.
  In page mode a visible tab dispatches the cancelable DOM event `pg-sse:notification`.
  The page renders a toast and claims it with `preventDefault()`.
  A hidden tab with permission uses the Notification API. The default mode `"system"` is unchanged.
  `broadcast()` refuses the event name `pg-sse:notification`, so a stream cannot dispatch a forged one.

### ⚠️ Deprecations
- **0.8.0 refuses every event name starting with `pg-sse:`.**
  The package names its own events with this prefix.
  In 0.7.0 `broadcast()` emits a `DeprecationWarning` for such a name and sends the event.

### 🐛 Bug Fixes
- **Two tabs no longer both show one notification.**
  Two tabs that received a notification at the same moment both passed the check for shown ids.
  `notifications.js` now records ids in IndexedDB under a Web Lock.
  An id stays until the notification's `max_age` ends, instead of among the last 100.
  A burst therefore no longer pushes out an id that a replay can still deliver.
  `notify()` adds `max_age` to the JSON for this.
- **`broadcast()`, `broadcast_json()`, `close_streams()` and `notify()` keep their signatures under django-types.**
  django-types declares Django's `async_unsafe` as `(Any) -> Any`.
  A project with django-types therefore saw these functions as `Any`, and its type checker accepted any call.
  `publish.py` now declares the decorator for type checkers with a `ParamSpec`.
- **The package declares the classifier `Typing :: Typed`.** It ships `py.typed` since 0.1.0.

### 📚 Documentation
- The new guide "Sending now" covers `immediate=True`: when to use it, configuration with and without PgBouncer, errors and the order of events.
- The guide "Browser notifications" describes system mode, page mode with a toast example, and how tabs show each notification once.
- The deployment guide notes that the tests run streams through granian, uvicorn and daphne, and that daphne ends open streams when it stops.

## 0.6.0 (2026-12-12)

### 🐛 Bug Fixes
- **A stream sends an event id before it waits for events.**
  Before, a stream that had received no event had no id.
  htmx then reconnected without `Last-Event-ID`, and a tab hidden early missed its events.
  `views._messages()` now sends the hub's last id, signed, in an event named `pg-sse:position`.
  `broadcast()` refuses that event name.

### 🚀 Features
- **`notify()` and `anotify()` send browser notifications** as JSON events named `notification`.
  They go to the topic `notify:<pk>`, which `notification_topic()` returns.
  An explicit `tag` is also the `latest` key, so a replay skips replaced notifications.
  A replay skips a notification after five minutes, or after `max_age` seconds.
  The template tags below show them with the Notification API.
  A policy that falls back to the default now opens `notify:<pk>` to the user with that pk.
  Check `notify:` topics of your own before upgrading.
- **`broadcast(..., max_age=...)` lets an event expire for replay.**
  The database clock sets the new column `StreamEvent.expires`.
  The stream's replay and the hub's catch-up skip expired events. Live delivery sends every event.
  An expired snapshot still hides older ones with its `latest` key.
  The async and JSON variants take `max_age` too.
  Run `migrate` before the new release starts: its publish and replay queries need the column.
  The release before ignores the column, so it runs on the migrated table.
- **Template tags `sse_attrs` and `sse_notifications_script`**, loaded with `{% load pg_sse %}`.
  `sse_attrs` renders the stream attributes. On request it adds `user:<pk>`, `notify:<pk>` and `pauseOnBackground`.
  `sse_notifications_script` loads `notifications.js`, which shows `notification` events.

### 📚 Documentation
- The README holds the features, a quickstart and links. Guides on Read the Docs hold the details.
- New guides cover getting started, sending events, access, replay, notifications, signals and the design.

## 0.5.0 (2026-11-28)

### 🔒 Security
- **The hub verifies each `NOTIFY` against the stored events.**
  Any role that can connect to the database can send `NOTIFY` on the channel.
  Before, a forged payload could close a user's streams on a worker.
  A forged id could also halt live delivery and closes on that worker until its listener reconnected.
  `Hub._receive()` now looks up every payload id in one query and counts only stored events.
  The deployment guide recommends revoking `CONNECT` from `PUBLIC`.

### 📦 Packaging
- The development status is Beta.

### 📚 Documentation
- The README states the supported PostgreSQL versions, 15 to 19. CI tests 15, 18 and 19.
- The README states the compatibility policy: a breaking change is announced one minor release ahead.

## 0.4.0 (2026-11-18)

### 🐛 Bug Fixes
- **Receivers run their sync code outside the stream's thread**: this applies to `stream_opened`, `stream_closed` and `presence_changed`.
  Before, a task a receiver started ran its sync code in the stream's thread.
  That thread kept a connection until the browser left.
  Enough open streams emptied Django's pool, and other requests failed with `PoolTimeout`.
  Under an ASGI server, receivers and their tasks now use asgiref's shared sync thread.
  They keep the request's language and script prefix.
- **`signals.close_connection()` also closes `PG_SSE["DATABASE"]`**, which `present()` reads through.
  It leaves a connection in an atomic block open.

### 🚀 Features
- **System checks `pg_sse.W002` and `pg_sse.W003`** warn under `check --deploy` when `default` or the hub's alias has no connection pool.

### 📚 Documentation
- The deployment guide and the README recommend Django's connection pool under ASGI and explain the cost without it.
- The deployment guide explains granian's backpressure, which limits the open streams per worker.
- The deployment guide shows load test results with 1000 and 2000 streams on one worker.

## 0.3.0 (2026-11-17)

### 🚀 Features
- **`presence_changed` reports `updated`**: a reader whose new stream carries a changed meta, such as a new name.
  `present()` shows that newest meta in the reader's first place.
- **`latest` for snapshot events**: `broadcast()`, `broadcast_json()` and their async variants take a key.
  A replay skips a snapshot when a newer one has the same topic and key.
  A returning tab therefore shows no outdated states.
  The migration adds the column `latest` with a database default and builds its index concurrently.
  Workers of 0.2 keep writing events during the deploy.

### 📚 Documentation
- The README and the presence page explain how htmx's pause of hidden tabs affects streams and presence.

## 0.2.0 (2026-11-17)

### 🚀 Features
- **Presence**: the optional app `django_pg_sse.presence` tracks who has a topic open.
  `present()` and `apresent()` list the readers; the `presence_changed` signal reports joins and leaves.
  `PG_SSE["PRESENCE_TOPICS"]` selects the tracked topics, and `PG_SSE["PRESENCE_IDENTITY"]` names each reader.
- **`StreamInfo.request`** gives receivers of `stream_opened` and `stream_closed` the request that opened the stream.

### 📚 Documentation
- **Presence** has its own page, and the settings page lists `PRESENCE_TOPICS` and `PRESENCE_IDENTITY`.
- The README guards `beforeend` appends against an element the page already shows, instead of relying on stable ids.

## 0.1.0 (2026-11-16)

### 🚀 Features
- **`broadcast(topic, data, event="")`** sends HTML, or any text in a named event, to the open server-sent event streams of a topic after the transaction commits.
- **`broadcast_json(topic, value, event=...)`** sends JSON in a named event for client code.
- **`abroadcast()`, `abroadcast_json()` and `aclose_streams()`** do the same from async code.
- **One stream per page** for several topics, with `Last-Event-ID` replay from stored events.
  Event ids are signed for the stream's user, session and topics, so a client cannot pick its own replay start.
- **`close_streams(user=..., session=...)`** ends streams after access is taken away; logging out closes the streams of that session.
- **`stream_opened` and `stream_closed` signals** report the lifecycle of each stream, such as for presence or metrics.
- **System checks** for PostgreSQL, the `PG_SSE` values and the authentication middleware.
- **`PG_SSE["DATABASE"]`** gives the hub its own alias, such as one that bypasses a PgBouncer in transaction mode.
- **Timeouts** for the hub's queries (`QUERY_TIMEOUT`, 30 s) and connects (10 s), and `tcp_user_timeout` on Linux, so a failover holds a worker for a bounded time.
- **Keepalives** after 15 quiet seconds, also while a stream opens, and the `X-Accel-Buffering: no` header for nginx.
- **Reserved topics**: the stream view and `broadcast()` refuse topics starting with `_`.
- **`prune_stream_events`** deletes events older than the retention.
- **Documentation** on Read the Docs, with settings, a deployment guide and an API reference.
