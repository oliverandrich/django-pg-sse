import asyncio
import re
from html import unescape
from unittest import mock
from urllib.parse import parse_qs, urlsplit

from django.contrib.auth.models import AnonymousUser, User
from django.db import transaction
from django.template import Context, Template, engines
from django.test import RequestFactory, SimpleTestCase, TestCase

from django_pg_sse.messages import EventIds, Owner
from django_pg_sse.publish import page_read
from django_pg_sse.templatetags import pg_sse


def render(source: str, user: User | AnonymousUser | None = None, **context: object) -> str:
    request = RequestFactory().get("/")
    request.user = user or AnonymousUser()
    return Template("{% load pg_sse %}" + source).render(Context({"request": request, **context}))


# The attributes that keep htmx from swapping an error answer to the first connect into the element.
# data-pg-sse marks the element for stream.js; hx-status keeps htmx from swapping an answer that is no stream.
STATUS = ' data-pg-sse hx-status:2xx="swap:none" hx-status:4xx="swap:none" hx-status:5xx="swap:none"'


def connect_url(html: str) -> str:
    """The stream URL of the `hx-sse:connect` attribute in `html`."""

    match = re.search(r'hx-sse:connect="([^"]*)"', html)
    assert match is not None, html
    return unescape(match.group(1))


def rendered_position(html: str, *topics: str) -> int | None:
    """The render position in `html`'s stream URL, unsigned for an anonymous reader of `topics`."""

    since = parse_qs(urlsplit(connect_url(html)).query)["since"][0]
    return EventIds(Owner(()), list(topics)).unsign_position(since)


class SseAttrsTest(SimpleTestCase):
    def setUp(self) -> None:
        # The render position has a test class of its own.
        self.enterContext(mock.patch.object(pg_sse, "_position", return_value=None))

    def test_renders_the_stream_url_with_every_topic(self):
        html = render('{% sse_attrs "public:news" room %}', room="room:1 & 2")
        self.assertEqual(html, 'hx-sse:connect="/events/?topic=public%3Anews&amp;topic=room%3A1+%26+2"' + STATUS)

    def test_notifications_add_the_users_notify_topic(self):
        html = render('{% sse_attrs "public:news" notifications=True %}', user=User(pk=7))
        self.assertEqual(html, 'hx-sse:connect="/events/?topic=public%3Anews&amp;topic=notify%3A7"' + STATUS)

    def test_user_adds_the_users_own_topic(self):
        html = render('{% sse_attrs "public:news" user=True notifications=True %}', user=User(pk=7))
        self.assertEqual(
            html, 'hx-sse:connect="/events/?topic=public%3Anews&amp;topic=user%3A7&amp;topic=notify%3A7"' + STATUS
        )

    def test_an_anonymous_user_gets_no_user_topic(self):
        self.assertEqual(
            render('{% sse_attrs "public:news" user=True %}'), 'hx-sse:connect="/events/?topic=public%3Anews"' + STATUS
        )

    def test_notifications_need_no_request_context_processor(self):
        # A RequestContext carries the request as an attribute, also without the processor.
        request = RequestFactory().get("/")
        request.user = User(pk=7)
        template = engines["django"].from_string('{% load pg_sse %}{% sse_attrs "public:news" notifications=True %}')
        self.assertIn("topic=notify%3A7", template.render({}, request))

    def test_an_anonymous_user_gets_no_notify_topic(self):
        html = render('{% sse_attrs "public:news" notifications=True %}')
        self.assertEqual(html, 'hx-sse:connect="/events/?topic=public%3Anews"' + STATUS)

    def test_without_a_topic_it_renders_nothing(self):
        # The view refuses a stream without topics, so no element should connect.
        self.assertEqual(render("{% sse_attrs notifications=True %}"), "")

    def test_an_empty_topic_is_left_out(self):
        # A missing template variable renders as "", which the view would refuse.
        html = render('{% sse_attrs "public:news" missing %}')
        self.assertEqual(html, 'hx-sse:connect="/events/?topic=public%3Anews"' + STATUS)
        self.assertEqual(render("{% sse_attrs missing %}"), "")

    def test_persistent_keeps_a_hidden_tabs_stream_open(self):
        html = render('{% sse_attrs "public:news" persistent=True %}')
        self.assertIn(' hx-config="{&quot;sse&quot;: {&quot;pauseOnBackground&quot;: false}}"', html)

    def test_config_is_merged_with_persistent(self):
        html = render('{% sse_attrs "public:news" persistent=True config=config %}', config={"reconnectDelay": 1000})
        expected = "{&quot;sse&quot;: {&quot;reconnectDelay&quot;: 1000, &quot;pauseOnBackground&quot;: false}}"
        self.assertIn(f' hx-config="{expected}"', html)

    def test_config_values_are_escaped(self):
        html = render('{% sse_attrs "public:news" config=config %}', config={"x": '"><script>'})
        self.assertNotIn("<script>", html)


class RenderPositionTest(SimpleTestCase):
    def setUp(self) -> None:
        # The newest event id, which the tag would read from the database.
        self.enterContext(mock.patch.object(pg_sse, "stream_position", return_value=42))

    def test_the_middleware_position_comes_before_the_tags_own_and_since_before_both(self):
        token = page_read.set(9)
        self.addCleanup(page_read.reset, token)
        for source, expected in (('{% sse_attrs "public:news" %}', 9), ('{% sse_attrs "public:news" since=7 %}', 7)):
            with self.subTest(source=source):
                self.assertEqual(rendered_position(render(source), "public:news"), expected)

    def test_the_url_carries_the_position_signed_for_the_owner_and_topics(self):
        html = render('{% sse_attrs "public:news" %}')
        self.assertEqual(rendered_position(html, "public:news"), 42)
        self.assertIsNone(rendered_position(html, "public:other"))

    def test_since_is_the_position_a_view_read_before_its_queries(self):
        self.assertEqual(rendered_position(render('{% sse_attrs "public:news" since=7 %}'), "public:news"), 7)

    def test_a_missing_since_variable_reads_the_position_itself(self):
        # A misspelled variable resolves to "", which must not sign an empty position.
        html = render('{% sse_attrs "public:news" since=misspelled %}')
        self.assertEqual(rendered_position(html, "public:news"), 42)

    def test_without_a_request_the_url_carries_no_position(self):
        html = Template('{% load pg_sse %}{% sse_attrs "public:news" %}').render(Context())
        self.assertEqual(html, 'hx-sse:connect="/events/?topic=public%3Anews"' + STATUS)

    def test_in_an_async_context_only_since_adds_a_position(self):
        async def in_the_event_loop() -> tuple[str, str]:
            return render('{% sse_attrs "public:news" %}'), render('{% sse_attrs "public:news" since=7 %}')

        without, given = asyncio.run(in_the_event_loop())

        self.assertNotIn("since=", without)
        self.assertEqual(rendered_position(given, "public:news"), 7)


class BrokenTransactionTest(TestCase):
    def test_a_broken_transaction_renders_the_url_without_a_position(self):
        # Such as a view that caught an IntegrityError under ATOMIC_REQUESTS and renders its form again.
        with transaction.atomic():
            transaction.set_rollback(True)
            html = render('{% sse_attrs "public:news" %}')
        self.assertEqual(html, 'hx-sse:connect="/events/?topic=public%3Anews"' + STATUS)


STREAM_SCRIPT = '<script src="/static/django_pg_sse/stream.js" defer></script>'
NOTIFICATIONS_SCRIPT = '<script src="/static/django_pg_sse/notifications.js"{} defer></script>'


class SseScriptsTest(SimpleTestCase):
    def test_renders_the_stream_script(self):
        self.assertEqual(render("{% sse_scripts %}"), STREAM_SCRIPT)

    def test_notifications_adds_the_notifications_script_in_its_mode(self):
        self.assertEqual(
            render('{% sse_scripts notifications="system" %}'), STREAM_SCRIPT + NOTIFICATIONS_SCRIPT.format("")
        )
        self.assertEqual(
            render('{% sse_scripts notifications="page" %}'),
            STREAM_SCRIPT + NOTIFICATIONS_SCRIPT.format(' data-mode="page"'),
        )

    def test_refuses_an_unknown_mode(self):
        with self.assertRaisesMessage(ValueError, "'toast'"):
            render('{% sse_scripts notifications="toast" %}')

    def test_the_scripts_ship_with_the_package(self):
        from django.contrib.staticfiles import finders

        with self.settings(INSTALLED_APPS=["django.contrib.staticfiles", "django_pg_sse"]):
            self.assertIsNotNone(finders.find("django_pg_sse/stream.js"))
            self.assertIsNotNone(finders.find("django_pg_sse/notifications.js"))


class SseNotificationsScriptTest(SimpleTestCase):
    def test_is_deprecated_and_still_renders_the_script(self):
        # 0.9.0 deprecates it for sse_scripts; 0.10.0 removes it.
        with self.assertWarnsRegex(DeprecationWarning, "sse_scripts.*0.10.0"):
            html = render('{% sse_notifications_script mode="page" %}')
        self.assertEqual(html, NOTIFICATIONS_SCRIPT.format(' data-mode="page"'))
