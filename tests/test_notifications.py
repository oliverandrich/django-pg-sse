import json
from datetime import datetime, timedelta
from typing import Any

from django.contrib.auth.models import AnonymousUser, User
from django.test import SimpleTestCase, TestCase, override_settings
from django.utils import timezone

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
        self.assertEqual(set(payload), {"id", "title", "tag", "sent"})
        self.assertEqual(payload["title"], "New message")
        self.assertRegex(payload["id"], r"^[0-9a-f]{32}$")
        # Every tab receives the event; one tag lets the browser show one notification.
        self.assertEqual(payload["tag"], payload["id"])
        sent = datetime.fromisoformat(payload["sent"])
        self.assertLess(abs(timezone.now() - sent), timedelta(seconds=5))

    @override_settings(USE_TZ=False)
    def test_sent_is_utc_without_use_tz(self):
        # Date.parse() reads a time without offset as local time, which would skew the age.
        with self.captureOnCommitCallbacks(execute=True):
            notifications.notify(self.user, "New message")
        self.assertTrue(self.sent_payload()["sent"].endswith("Z"))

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
                max_age=60,
                data={"room": 1},
            )
        payload = self.sent_payload()
        expected = {
            "title": "New message",
            "body": "Ada wrote",
            "url": "/chat/1/",
            "icon": "/static/icon.png",
            "tag": "chat:1",
            "max_age": 60,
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
