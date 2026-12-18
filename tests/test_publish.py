import threading
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any
from unittest import mock

import psycopg
from asgiref.sync import async_to_sync
from django.contrib.sessions.backends.db import SessionStore
from django.core.exceptions import ImproperlyConfigured
from django.db import DatabaseError, OperationalError, connection, connections, transaction
from django.db.models import CharField
from django.db.transaction import TransactionManagementError
from django.test import SimpleTestCase, TestCase, TransactionTestCase, override_settings
from django.test.utils import CaptureQueriesContext
from psycopg import sql

from django_pg_sse import hub as hub_module
from django_pg_sse import messages, publish
from django_pg_sse.models import StreamEvent


def listener() -> psycopg.Connection[tuple[Any, ...]]:
    """A connection of its own that receives the NOTIFY broadcast() sends."""
    conn = psycopg.connect(**hub_module.connect_params(), autocommit=True)
    conn.execute(sql.SQL("LISTEN {}").format(sql.Identifier(messages.CHANNEL)))
    return conn


def lock_holder() -> psycopg.Connection[tuple[Any, ...]]:
    """A connection of its own that holds the publish lock until it closes."""
    conn = psycopg.connect(**hub_module.connect_params(), autocommit=True)
    conn.execute("SELECT pg_advisory_lock(%s)", [publish.PUBLISH_LOCK_KEY])
    return conn


def wait_for_a_lock_waiter(conn: psycopg.Connection[tuple[Any, ...]]) -> None:
    # An advisory lock on a bigint key splits it into classid (high half) and objid (low half).
    key = publish.PUBLISH_LOCK_KEY & 0xFFFFFFFFFFFFFFFF
    query = """
        SELECT 1 FROM pg_locks JOIN pg_database ON pg_database.oid = pg_locks.database
        WHERE locktype = 'advisory' AND NOT granted AND datname = current_database()
        AND classid::bigint = %s AND objid::bigint = %s
    """
    for _ in range(100):
        if conn.execute(query, [key >> 32, key & 0xFFFFFFFF]).fetchone():
            return
        threading.Event().wait(0.05)
    raise AssertionError("The publish did not wait for the advisory lock.")


def notified_ids(conn: psycopg.Connection[tuple[Any, ...]], count: int) -> list[int]:
    notifies = conn.notifies(timeout=5, stop_after=count)
    received = [parsed[0] for n in notifies if (parsed := messages.parse_payload(n.payload))]
    return received


class FormatTest(SimpleTestCase):
    def test_single_line(self):
        event = messages.Message(7, "public:news", "", "<p>hi</p>")
        self.assertEqual(messages.format_event(event, "7"), "id: 7\ndata: <p>hi</p>\n\n")

    def test_each_line_gets_a_data_field(self):
        event = messages.Message(8, "public:news", "", "<ul>\n<li>a</li>\n</ul>")
        self.assertEqual(messages.format_event(event, "8"), "id: 8\ndata: <ul>\ndata: <li>a</li>\ndata: </ul>\n\n")

    def test_named_event(self):
        event = messages.Message(9, "user:1", "progress", "50")
        self.assertEqual(messages.format_event(event, "9"), "id: 9\nevent: progress\ndata: 50\n\n")

    def test_a_carriage_return_cannot_start_a_field(self):
        # SSE ends a line at CR, LF or CRLF; user text with a lone CR must stay data.
        event = messages.Message(10, "public:news", "", "a\rid: 999\r\nb")
        expected = "id: 10\ndata: a\ndata: id: 999\ndata: b\n\n"
        self.assertEqual(messages.format_event(event, "10"), expected)

    def test_event_names_reject_line_breaks(self):
        with self.assertRaises(ValueError):
            publish.broadcast("public:news", "x", event="a\ndata: b")

    def test_reserved_topics_reject_a_broadcast(self):
        with self.assertRaises(ValueError):
            publish.broadcast("_close:user:7", "")

    def test_close_topics_fit_the_topic_column(self):
        owner = messages.Owner.of(user="x" * 300, session="s" * 300)
        field = StreamEvent._meta.get_field("topic")
        assert isinstance(field, CharField)
        limit = field.max_length
        assert limit is not None
        for topic in owner.close_topics:
            self.assertLessEqual(len(topic), limit)

    def test_payload_carries_id_and_topic(self):
        self.assertEqual(messages.parse_payload("12:room:3"), (12, "room:3"))
        self.assertIsNone(messages.parse_payload("ping"))

    def test_a_signed_id_resumes_only_its_own_scope(self):
        owner = messages.Owner.of(user="7", session="abc")
        topics = ["public:news", "user:7"]
        signed = messages.EventIds(owner, topics).sign(42)
        self.assertEqual(messages.EventIds(owner, topics).unsign(signed), 42)
        # The topic order of the query string does not matter.
        self.assertEqual(messages.EventIds(owner, ["user:7", "public:news"]).unsign(signed), 42)
        for other_owner, other_topics in [
            (messages.Owner.of(user="8", session="abc"), topics),
            (messages.Owner.of(user="7", session="new"), topics),
            (messages.Owner(()), topics),
            (owner, ["public:news"]),
        ]:
            self.assertIsNone(messages.EventIds(other_owner, other_topics).unsign(signed))

    def test_an_unsigned_or_forged_id_resumes_nothing(self):
        ids = messages.EventIds(messages.Owner(()), ["public:news"])
        for value in ("", "42", "42:forged", ids.sign(42) + "0"):
            self.assertIsNone(ids.unsign(value), value)

    def test_last_event_id_must_be_a_plain_number(self):
        self.assertEqual(messages.parse_last_event_id("42"), 42)
        for value in ("", "abc", "²", "-1"):
            self.assertIsNone(messages.parse_last_event_id(value), value)


class CloseEventTest(TestCase):
    def test_a_close_event_holds_no_session_key(self):
        # Close events are stored and replayed; a raw session key would allow a session takeover.
        session = SessionStore()
        session.create()
        assert session.session_key is not None
        with self.captureOnCommitCallbacks(execute=True):
            publish.close_streams(session=session)
        close = StreamEvent.objects.get()
        self.assertNotIn(session.session_key, close.topic + close.data)


class BroadcastTest(TestCase):
    def test_writes_the_event_when_the_transaction_commits(self):
        with self.captureOnCommitCallbacks(execute=True) as callbacks:
            publish.broadcast("public:news", "<p>hi</p>")
            self.assertFalse(StreamEvent.objects.exists())
        self.assertEqual(len(callbacks), 1)
        event = StreamEvent.objects.get()
        self.assertEqual((event.topic, event.data, event.event), ("public:news", "<p>hi</p>", ""))

    def test_broadcast_json_sends_compact_json(self):
        value = {"at": datetime(2026, 11, 16, 12, tzinfo=UTC), "price": Decimal("1.50"), "online": 12}
        with self.captureOnCommitCallbacks(execute=True):
            publish.broadcast_json("public:news", value, event="presence")
        event = StreamEvent.objects.get()
        expected = '{"at":"2026-11-16T12:00:00Z","price":"1.50","online":12}'
        self.assertEqual((event.event, event.data), ("presence", expected))

    def test_a_latest_key_is_stored_with_the_event(self):
        with self.captureOnCommitCallbacks(execute=True):
            publish.broadcast("public:news", "<ul></ul>", latest="online")
            publish.broadcast_json("public:news", {"online": 2}, event="count", latest="count")
        self.assertEqual(list(StreamEvent.objects.order_by("id").values_list("latest", flat=True)), ["online", "count"])

    def test_max_age_sets_the_expiry_from_the_database_clock(self):
        with self.captureOnCommitCallbacks(execute=True):
            publish.broadcast("public:news", "<p>soon gone</p>", max_age=60)
            publish.broadcast_json("public:news", {"online": 2}, event="count", max_age=60)
            publish.broadcast("public:news", "<p>kept</p>")
        with connection.cursor() as cursor:
            cursor.execute("SELECT now()")
            (now,) = cursor.fetchone()
        expires = list(StreamEvent.objects.order_by("id").values_list("expires", flat=True))
        self.assertIsNone(expires[2])
        for value in expires[:2]:
            assert value is not None
            self.assertLess(abs(value - now - timedelta(seconds=60)), timedelta(seconds=5))

    def test_max_age_must_be_a_positive_integer(self):
        # 2**31 overflows the integer cast in the INSERT, after the commit, where it is only logged.
        for max_age in (0, -1, True, 1.5, 2**31):
            with self.assertRaises(ValueError, msg=max_age):
                publish.broadcast("public:news", "x", max_age=max_age)  # ty: ignore[invalid-argument-type]
        with self.captureOnCommitCallbacks(execute=True):
            publish.broadcast("public:news", "x", max_age=2**31 - 1)
        self.assertTrue(StreamEvent.objects.exists())

    def test_a_latest_key_follows_the_rules_of_event_names(self):
        for latest in ("k" * 101, "on\nline"):
            with self.assertRaises(ValueError, msg=latest):
                publish.broadcast("public:news", "<ul></ul>", latest=latest)
        self.assertFalse(StreamEvent.objects.exists())

    def test_a_too_long_topic_or_event_name_is_refused_before_commit(self):
        with self.assertRaises(ValueError):
            publish.broadcast("public:" + "x" * 200, "<p>hi</p>")
        with self.assertRaises(ValueError):
            publish.broadcast("public:news", "<p>hi</p>", event="e" * 101)
        with self.captureOnCommitCallbacks(execute=True):
            publish.broadcast("p:" + "x" * 198, "<p>hi</p>", event="e" * 100)
        self.assertTrue(StreamEvent.objects.exists())

    def test_broadcast_json_needs_an_event_name(self):
        # htmx swaps a message without an event name as HTML.
        with self.assertRaises(ValueError):
            publish.broadcast_json("public:news", {"online": 12}, event="")

    def test_broadcast_json_refuses_nan(self):
        # JSON.parse() in the browser rejects NaN.
        with self.assertRaises(ValueError):
            publish.broadcast_json("public:news", {"ratio": float("nan")}, event="stats")

    def test_event_names_that_control_the_stream_are_refused(self):
        # hx-sse:close="closed" ends a stream; htmx releases its connection on hx:release.
        # pg-sse:position carries a stream's position before its first event.
        # htmx would dispatch pg-sse:notification as the DOM event that notifications.js sends.
        for name in ("closed", "hx:release", "pg-sse:position", "pg-sse:notification"):
            with self.assertRaises(ValueError, msg=name):
                publish.broadcast("public:news", "x", event=name)

    def test_other_names_with_the_package_prefix_are_deprecated(self):
        # 0.7.0 announces that 0.8.0 refuses the whole prefix pg-sse:.
        with self.captureOnCommitCallbacks(execute=True):
            with self.assertWarnsRegex(DeprecationWarning, "'pg-sse:next'.*0.8.0") as caught:
                publish.broadcast("public:news", "x", event="pg-sse:next")
        # The warning points at the caller, not at the package.
        self.assertEqual(caught.filename, __file__)
        self.assertEqual(StreamEvent.objects.get().event, "pg-sse:next")

    def test_the_deprecation_points_at_the_caller_of_broadcast_json(self):
        with self.captureOnCommitCallbacks(execute=True):
            with self.assertWarns(DeprecationWarning) as caught:
                publish.broadcast_json("public:news", {}, event="pg-sse:next")
        self.assertEqual(caught.filename, __file__)

    def test_a_failed_publish_is_logged_not_raised(self):
        # The caller's transaction has committed; a 500 would invite a duplicate retry.
        # Production logs to django.db.backends.base; captureOnCommitCallbacks to django.test.
        # The statement fails on the server, which aborts the transaction it runs in.
        failing = mock.patch.object(publish, "_publish_sql", return_value="SELECT %s, %s, %s, %s, %s, %s, %s, 1/0")
        with failing, self.assertLogs("django", "ERROR"), self.captureOnCommitCallbacks(execute=True):
            publish.broadcast("public:news", "<p>hi</p>")
        # A savepoint keeps the failure from aborting the surrounding transaction.
        self.assertFalse(StreamEvent.objects.exists())

    def test_a_rollback_sends_nothing(self):
        with self.captureOnCommitCallbacks(execute=True):
            with self.assertRaises(RuntimeError), transaction.atomic():
                publish.broadcast("public:news", "<p>hi</p>")
                raise RuntimeError
        self.assertFalse(StreamEvent.objects.exists())


class NotifyTest(TransactionTestCase):
    def test_notifies_listeners_with_the_event_id(self):
        conn = self.enterContext(listener())
        publish.broadcast("public:news", "<p>hi</p>")
        (notify,) = conn.notifies(timeout=5, stop_after=1)
        # The statement builds the payload in SQL; the hub parses the format of notify_payload().
        self.assertEqual(notify.payload, messages.notify_payload(StreamEvent.objects.get().id, "public:news"))

    def test_publishes_with_one_statement(self):
        # on_commit callbacks run in autocommit, where no savepoint is needed.
        with CaptureQueriesContext(connection) as queries:
            publish.broadcast("public:news", "<p>hi</p>")
        self.assertEqual(len(queries), 1, [query["sql"] for query in queries])

    def test_an_event_takes_its_id_under_the_lock(self):
        # Replay after Last-Event-ID is exact only if no smaller id commits after a larger one.
        holder = self.enterContext(lock_holder())

        def send() -> None:
            publish.broadcast("public:news", "published")
            connection.close()

        sender = threading.Thread(target=send)
        sender.start()
        wait_for_a_lock_waiter(holder)
        table = sql.Identifier(StreamEvent._meta.db_table)
        insert = sql.SQL("INSERT INTO {} (topic, event, data, created) VALUES ('public:news', '', 'direct', now())")
        holder.execute(insert.format(table))
        holder.execute("SELECT pg_advisory_unlock(%s)", [publish.PUBLISH_LOCK_KEY])
        sender.join(5)
        self.assertFalse(sender.is_alive())
        ids = dict(StreamEvent.objects.values_list("data", "id"))
        self.assertLess(ids["direct"], ids["published"])


# The test settings point the alias direct at the test database, as a project's second alias would.
@override_settings(PG_SSE={"IMMEDIATE_DATABASE": "direct"})
class ImmediateTest(TransactionTestCase):
    databases = {"default", "direct"}

    def test_an_immediate_event_survives_a_rollback(self):
        conn = self.enterContext(listener())
        with self.assertRaises(RuntimeError), transaction.atomic():
            publish.broadcast("public:news", "<p>failed</p>", immediate=True)
            publish.broadcast("public:news", "<p>dropped</p>")
            raise RuntimeError
        event = StreamEvent.objects.get()
        self.assertEqual(event.data, "<p>failed</p>")
        self.assertEqual(notified_ids(conn, 1), [event.id])

    def test_an_immediate_event_is_visible_before_the_transaction_ends(self):
        conn = self.enterContext(listener())
        with transaction.atomic():
            publish.broadcast("public:news", "<p>now</p>", immediate=True)
            # The listener's own session sees the NOTIFY and the row while default is still open.
            (event_id,) = notified_ids(conn, 1)
            (row,) = conn.execute("SELECT data FROM django_pg_sse_streamevent WHERE id = %s", [event_id]).fetchall()
            self.assertEqual(row, ("<p>now</p>",))

    def test_an_immediate_event_survives_a_rolled_back_savepoint(self):
        with transaction.atomic():
            with self.assertRaises(RuntimeError), transaction.atomic():
                publish.broadcast("public:news", "<p>failed step</p>", immediate=True)
                raise RuntimeError
        self.assertEqual(list(StreamEvent.objects.values_list("data", flat=True)), ["<p>failed step</p>"])

    def test_an_immediate_event_survives_a_view_that_sets_rollback(self):
        # ATOMIC_REQUESTS wraps the view in atomic(); set_rollback() drops its on_commit callbacks.
        with mock.patch.dict(connection.settings_dict, ATOMIC_REQUESTS=True):
            response = self.client.post("/fail/")
        self.assertEqual(response.status_code, 422)
        self.assertEqual(list(StreamEvent.objects.values_list("data", flat=True)), ["<p>failed</p>"])

    def test_an_immediate_event_takes_its_id_before_an_earlier_deferred_one(self):
        # Ids follow the order of the writes, not of the calls; the docs say so.
        with transaction.atomic():
            publish.broadcast("public:news", "deferred")
            publish.broadcast("public:news", "immediate", immediate=True)
        ids = dict(StreamEvent.objects.values_list("data", "id"))
        self.assertLess(ids["immediate"], ids["deferred"])

    def test_an_immediate_event_takes_its_id_under_the_lock(self):
        holder = self.enterContext(lock_holder())

        def send() -> None:
            publish.broadcast("public:news", "published", immediate=True)
            connections.close_all()

        sender = threading.Thread(target=send)
        sender.start()
        wait_for_a_lock_waiter(holder)
        table = sql.Identifier(StreamEvent._meta.db_table)
        insert = sql.SQL("INSERT INTO {} (topic, event, data, created) VALUES ('public:news', '', 'direct', now())")
        holder.execute(insert.format(table))
        holder.execute("SELECT pg_advisory_unlock(%s)", [publish.PUBLISH_LOCK_KEY])
        sender.join(5)
        self.assertFalse(sender.is_alive())
        ids = dict(StreamEvent.objects.values_list("data", "id"))
        self.assertLess(ids["direct"], ids["published"])

    @override_settings(PG_SSE={"IMMEDIATE_DATABASE": "direct", "QUERY_TIMEOUT": 0.2})
    def test_a_held_lock_raises_instead_of_waiting_forever(self):
        # A TestCase transaction that executed an on_commit publish holds the lock until the test ends.
        self.enterContext(lock_holder())
        with self.assertRaises(OperationalError):
            publish.broadcast("public:news", "x", immediate=True)
        self.assertFalse(StreamEvent.objects.exists())

    def test_a_failed_immediate_publish_raises(self):
        # Unlike after a commit, the caller can still react. The first placeholder is the lock timeout.
        failing = mock.patch.object(publish, "_publish_sql", return_value="SELECT %s, %s, %s, %s, %s, %s, %s, %s, 1/0")
        with failing, self.assertRaises(DatabaseError):
            publish.broadcast("public:news", "<p>hi</p>", immediate=True)

    def test_an_immediate_send_is_one_statement(self):
        # One round trip on the request thread, and no multi-statement query, which server-side binding refuses.
        with CaptureQueriesContext(connections["direct"]) as queries:
            publish.broadcast("public:news", "<p>hi</p>", immediate=True)
        self.assertEqual(len(queries), 1, [query["sql"] for query in queries])
        self.assertTrue(StreamEvent.objects.exists())

    def test_the_lock_timeout_ends_with_the_statement(self):
        publish.broadcast("public:news", "<p>hi</p>", immediate=True)
        with connections["direct"].cursor() as cursor:
            cursor.execute("SHOW lock_timeout")
            self.assertEqual(cursor.fetchone(), ("0",))

    def test_validation_applies_before_an_immediate_write(self):
        with self.assertRaises(ValueError):
            publish.broadcast("_close:user:7", "", immediate=True)
        self.assertFalse(StreamEvent.objects.exists())

    def test_broadcast_json_and_the_async_variants_send_immediately(self):
        with self.assertRaises(RuntimeError), transaction.atomic():
            publish.broadcast_json("public:news", {"n": 1}, event="count", immediate=True)
            async_to_sync(publish.abroadcast)("public:news", "a", immediate=True)
            async_to_sync(publish.abroadcast_json)("public:news", {"n": 2}, event="count", immediate=True)
            raise RuntimeError
        self.assertEqual(StreamEvent.objects.count(), 3)

    def test_an_alias_inside_atomic_is_refused(self):
        # Its transaction would hold the event back, as default's does.
        with transaction.atomic(using="direct"), self.assertRaises(TransactionManagementError):
            publish.broadcast("public:news", "x", immediate=True)

    @override_settings(PG_SSE={})
    def test_immediate_needs_the_setting(self):
        with self.assertRaises(ImproperlyConfigured):
            publish.broadcast("public:news", "x", immediate=True)
