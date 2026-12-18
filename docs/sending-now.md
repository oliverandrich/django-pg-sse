# Sending now

`broadcast()` and `notify()` wait for the current transaction to commit.
`immediate=True` sends the event at once instead, whatever becomes of the transaction.
It needs a second database alias, which this page sets up.

## When to send now

An event either reports state or reports progress.

| The event says | Example | Send |
|---|---|---|
| Data changed | "Order saved", a new list of orders, `close_streams()` | after the commit, the default |
| Something failed | "Import failed" | now |
| Something is under way | "Imported batch 3 of 10" | now |

State waits for the commit.
Otherwise a browser could fetch the page before the change is visible and see the old data.
A rollback must also not announce a change that never happened.

Errors and progress describe the request itself.
An error usually comes with a rollback, which would drop a deferred event.
Progress inside a long transaction would otherwise arrive only after the last step.

`close_streams()` always waits for the commit.
The browser reconnects at once, and `CAN_SUBSCRIBE` must see the revoked access.

## Scenario

An import view runs under `ATOMIC_REQUESTS`.
It reports each batch while it works.
A failed batch rolls the whole import back and reports the error.
The list of orders changes only when the import commits.

```python
from django.db import transaction
from django.shortcuts import redirect, render
from django.template.loader import render_to_string

from django_pg_sse import broadcast, notify


def import_orders(request):
    try:
        for number, batch in enumerate(read_batches(request.FILES["file"]), 1):
            Order.objects.bulk_create(batch)
            # Progress: the user sees it while the transaction is still open.
            notify(request.user, f"Imported batch {number}", tag="import", immediate=True)
    except InvalidRow as error:
        # ATOMIC_REQUESTS rolls the import back; the deferred events of this request are dropped.
        transaction.set_rollback(True)
        # The same tag replaces the last progress notification with the error.
        notify(request.user, "Import failed", body=str(error), tag="import", immediate=True)
        return render(request, "orders/import_failed.html", status=422)
    # State: sent only if the import commits.
    orders = Order.objects.order_by("-created")[:50]
    broadcast("orders:list", render_to_string("orders/list.html", {"orders": orders}))
    return redirect("orders")
```

`broadcast_json()`, `abroadcast()`, `abroadcast_json()` and `anotify()` take `immediate=True` as well.

## Configuration

PostgreSQL delivers a `NOTIFY` and the stored row only when their transaction commits.
A session has one transaction at a time.
An event that leaves the caller's transaction therefore needs a second session.

That session is a second alias in `DATABASES` for the same database.
Django gives each thread one connection per alias, each with its own transaction.
`PG_SSE["IMMEDIATE_DATABASE"]` names the alias.
Django opens its connection on the first immediate send in a thread.

### Without PgBouncer

```python
_db = {
    "ENGINE": "django.db.backends.postgresql",
    "NAME": "app",
    "USER": "app",
    "PASSWORD": env("DB_PASSWORD"),
    "HOST": "db.internal",
    "PORT": "5432",
}

DATABASES = {
    "default": {
        **_db,
        "ATOMIC_REQUESTS": True,
        "CONN_MAX_AGE": 0,
        "OPTIONS": {"pool": {"min_size": 2, "max_size": 10}},
    },
    "pg_sse_immediate": {
        **_db,
        "ATOMIC_REQUESTS": False,
        "CONN_MAX_AGE": 0,
        "OPTIONS": {"pool": {"min_size": 0, "max_size": 4}, "application_name": "pg_sse_immediate"},
        "TEST": {"MIRROR": "default"},
    },
}

PG_SSE = {
    "IMMEDIATE_DATABASE": "pg_sse_immediate",
}
```

Build both aliases from shared settings, not from a copy of `default`.
A copy carries `ATOMIC_REQUESTS`, and Django would wrap each view in a transaction on that alias too.
The pool of the second alias stays small, because each send runs one short statement.

### With PgBouncer

Behind a PgBouncer in transaction mode, the hub already needs an alias that reaches PostgreSQL directly.
The immediate sends can use the same alias.
The hub takes only the settings from it and opens connections of its own.

```python
_db = {
    "ENGINE": "django.db.backends.postgresql",
    "NAME": "app",
    "USER": "app",
    "PASSWORD": env("DB_PASSWORD"),
}

DATABASES = {
    "default": {
        **_db,
        "HOST": "pgbouncer.internal",
        "PORT": "6432",
        "ATOMIC_REQUESTS": True,
        "DISABLE_SERVER_SIDE_CURSORS": True,
    },
    "direct": {
        **_db,
        "HOST": "db.internal",
        "PORT": "5432",
        "CONN_MAX_AGE": 0,
        "OPTIONS": {"pool": {"min_size": 0, "max_size": 4}, "application_name": "pg_sse_direct"},
        "TEST": {"MIRROR": "default"},
    },
}

PG_SSE = {
    "DATABASE": "direct",
    "IMMEDIATE_DATABASE": "direct",
}
```

See [PgBouncer](deployment.md#pgbouncer) for the hub's side.

### Checks

The system check `pg_sse.E008` reports an `IMMEDIATE_DATABASE` that:

- `DATABASES` does not define,
- is `default`, whose transaction is the caller's,
- sets `ATOMIC_REQUESTS`,
- turns `AUTOCOMMIT` off.

`pg_sse.E001` reports an alias that is not PostgreSQL.
`manage.py check --deploy` warns with `pg_sse.W004` when the alias has no pool.
The hub's alias gets `pg_sse.W003` instead.
The hub logs an error when the alias reaches another database than the hub.

## Errors

A deferred send logs a failed write after the commit.
An immediate send raises it to the caller instead:

| Exception | Cause |
|---|---|
| `ImproperlyConfigured` | `PG_SSE["IMMEDIATE_DATABASE"]` is not set. |
| `TransactionManagementError` | The code runs inside `transaction.atomic(using=<the alias>)`. |
| `DatabaseError` | The write failed. |
| `OperationalError` | The publish lock stayed taken for `QUERY_TIMEOUT` seconds. |

Validation errors, such as a reserved topic, raise `ValueError` as before.

## Order of events

Event ids follow the order of the writes.
A deferred event is written at the commit, so it gets a larger id than an immediate event sent after it.
Replay and live delivery both follow the ids.

This matters for `latest` keys and notification tags.
A replay keeps only the event with the largest id per topic and key.
Suppose a request sends a deferred notification with tag `import`, then an immediate one with the same tag.
If the request commits, a replay shows the deferred notification, not the newer immediate one.
Use one timing per tag.

## Tests

Tests of immediate sends need `TransactionTestCase` and the second alias in `databases`:

```python
from django.contrib.auth.models import User
from django.test import TransactionTestCase

from django_pg_sse.models import StreamEvent


class ImportTest(TransactionTestCase):
    databases = {"default", "pg_sse_immediate"}

    def test_a_failed_import_reports_the_error(self):
        self.client.force_login(User.objects.create_user("ada"))
        self.client.post("/orders/import/", {"file": broken_file()})
        self.assertTrue(StreamEvent.objects.filter(data__contains="Import failed").exists())
```

Django refuses queries to an alias that a test does not list.

A `TestCase` runs each test inside a transaction.
An immediate event commits on its own connection, so the test's rollback does not remove it.
`captureOnCommitCallbacks(execute=True)` also writes deferred events inside that transaction.
The transaction then holds the publish lock until the test ends.
An immediate send in the same test waits for `QUERY_TIMEOUT` seconds and raises `OperationalError`.

## Connections

The second alias adds at most one connection per thread that sends immediately.
Without a pool and with `CONN_MAX_AGE = 0`, Django closes it when the request ends.
With a pool, it returns to the alias's own pool.
The hub's connections stay as described in [Deployment](deployment.md#connections).
