import json
from typing import Any

from asgiref.sync import async_to_sync
from django.contrib.auth.models import AnonymousUser, User
from django.db import transaction
from django.test import SimpleTestCase, TestCase, TransactionTestCase, override_settings

from django_pg_sse import notifications
from django_pg_sse.models import StreamEvent


class NotificationTopicTest(SimpleTestCase):
    def test_names_the_users_notify_topic(self):
        self.assertEqual(notifications.notification_topic(User(pk=7)), "notify:7")

    def test_an_unsaved_user_has_no_topic(self):
        with self.assertRaises(ValueError):
            notifications.notification_topic(User())


class NotifyTest(TestCase):
    user = User(pk=7)

    def sent_payload(self) -> dict[str, Any]:
        event = StreamEvent.objects.get()
        self.assertEqual((event.topic, event.event), ("notify:7", "notification"))
        return json.loads(event.data)

    def test_sends_a_notification_event_when_the_transaction_commits(self):
        with self.captureOnCommitCallbacks(execute=True):
            notifications.notify(self.user, "New message")
            self.assertFalse(StreamEvent.objects.exists())

        payload = self.sent_payload()
        # Empty optional fields stay out of the payload.
        self.assertEqual(set(payload), {"id", "title", "tag", "max_age"})
        self.assertEqual(payload["title"], "New message")
        self.assertRegex(payload["id"], r"^[0-9a-f]{32}$")
        # Every tab receives the event; one tag lets the browser show one notification.
        self.assertEqual(payload["tag"], payload["id"])

    def test_a_notification_expires_after_five_minutes_unless_max_age_says_otherwise(self):
        # A replay skips an expired notification; it is no longer news.
        with self.captureOnCommitCallbacks(execute=True):
            notifications.notify(self.user, "Default")
            notifications.notify(self.user, "Short", max_age=60)

        first, second = StreamEvent.objects.order_by("id")
        assert first.expires is not None and second.expires is not None

        self.assertAlmostEqual((first.expires - second.expires).total_seconds(), 240, delta=5)
        # The page keeps the id of a shown notification as long as a replay can deliver it.
        self.assertEqual([json.loads(event.data)["max_age"] for event in (first, second)], [300, 60])

    def test_each_notification_has_its_own_id(self):
        with self.captureOnCommitCallbacks(execute=True):
            notifications.notify(self.user, "One")
            notifications.notify(self.user, "Two")
        ids = {json.loads(data)["id"] for data in StreamEvent.objects.values_list("data", flat=True)}
        self.assertEqual(len(ids), 2)

    def test_passes_the_optional_fields_on(self):
        with self.captureOnCommitCallbacks(execute=True):
            notifications.notify(
                self.user,
                "New message",
                body="Ada wrote",
                url="/chat/1/",
                icon="/static/icon.png",
                tag="chat:1",
                data={"room": 1},
            )

        payload = self.sent_payload()
        expected = {
            "title": "New message",
            "body": "Ada wrote",
            "url": "/chat/1/",
            "icon": "/static/icon.png",
            "tag": "chat:1",
            "data": {"room": 1},
        }

        self.assertEqual({key: payload[key] for key in expected}, expected)

    def test_refuses_an_anonymous_user_and_an_empty_title(self):
        with self.assertRaises(ValueError):
            notifications.notify(AnonymousUser(), "Hi")  # ty: ignore[invalid-argument-type]
        with self.assertRaises(ValueError):
            notifications.notify(self.user, "")

    def test_max_age_must_be_a_positive_integer(self):
        for max_age in (0, -1, True, 1.5):
            with self.assertRaises(ValueError, msg=max_age):
                notifications.notify(self.user, "Hi", max_age=max_age)  # ty: ignore[invalid-argument-type]

    def test_an_explicit_tag_is_the_latest_key(self):
        # A replay then skips a notification that a newer one with the same tag replaced.
        with self.captureOnCommitCallbacks(execute=True):
            notifications.notify(self.user, "3 new", tag="chat:1")
            notifications.notify(self.user, "No tag")
        latest = dict(StreamEvent.objects.values_list("data", "latest"))
        self.assertEqual(sorted(latest.values()), ["", "chat:1"])

    def test_a_tag_follows_the_rules_of_latest_keys(self):
        for tag in ("t" * 101, "chat\n1"):
            with self.assertRaisesRegex(ValueError, "notification tag", msg=tag):
                notifications.notify(self.user, "Hi", tag=tag)


@override_settings(PG_SSE={"IMMEDIATE_DATABASE": "direct"})
class ImmediateNotifyTest(TransactionTestCase):
    databases = {"default", "direct"}
    user = User(pk=7)

    def test_an_immediate_notification_survives_a_rollback(self):
        with self.assertRaises(RuntimeError), transaction.atomic():
            notifications.notify(self.user, "Import failed", immediate=True)
            async_to_sync(notifications.anotify)(self.user, "Also failed", immediate=True)
            notifications.notify(self.user, "Imported")
            raise RuntimeError

        sent = StreamEvent.objects.order_by("id").values_list("data", flat=True)
        titles = [json.loads(data)["title"] for data in sent]
        self.assertEqual(titles, ["Import failed", "Also failed"])
