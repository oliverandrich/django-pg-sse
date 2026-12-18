from django.contrib.auth.models import AnonymousUser, User
from django.template import Context, Template, engines
from django.test import RequestFactory, SimpleTestCase


def render(source: str, user: User | AnonymousUser | None = None, **context: object) -> str:
    request = RequestFactory().get("/")
    request.user = user or AnonymousUser()
    return Template("{% load pg_sse %}" + source).render(Context({"request": request, **context}))


class SseAttrsTest(SimpleTestCase):
    def test_renders_the_stream_url_with_every_topic(self):
        html = render('{% sse_attrs "public:news" room %}', room="room:1 & 2")
        self.assertEqual(html, 'hx-sse:connect="/events/?topic=public%3Anews&amp;topic=room%3A1+%26+2"')

    def test_notifications_add_the_users_notify_topic(self):
        html = render('{% sse_attrs "public:news" notifications=True %}', user=User(pk=7))
        self.assertEqual(html, 'hx-sse:connect="/events/?topic=public%3Anews&amp;topic=notify%3A7"')

    def test_user_adds_the_users_own_topic(self):
        html = render('{% sse_attrs "public:news" user=True notifications=True %}', user=User(pk=7))
        self.assertEqual(html, 'hx-sse:connect="/events/?topic=public%3Anews&amp;topic=user%3A7&amp;topic=notify%3A7"')

    def test_an_anonymous_user_gets_no_user_topic(self):
        self.assertEqual(
            render('{% sse_attrs "public:news" user=True %}'), 'hx-sse:connect="/events/?topic=public%3Anews"'
        )

    def test_notifications_need_no_request_context_processor(self):
        # A RequestContext carries the request as an attribute, also without the processor.
        request = RequestFactory().get("/")
        request.user = User(pk=7)
        template = engines["django"].from_string('{% load pg_sse %}{% sse_attrs "public:news" notifications=True %}')
        self.assertIn("topic=notify%3A7", template.render({}, request))

    def test_an_anonymous_user_gets_no_notify_topic(self):
        html = render('{% sse_attrs "public:news" notifications=True %}')
        self.assertEqual(html, 'hx-sse:connect="/events/?topic=public%3Anews"')

    def test_without_a_topic_it_renders_nothing(self):
        # The view refuses a stream without topics, so no element should connect.
        self.assertEqual(render("{% sse_attrs notifications=True %}"), "")

    def test_an_empty_topic_is_left_out(self):
        # A missing template variable renders as "", which the view would refuse.
        html = render('{% sse_attrs "public:news" missing %}')
        self.assertEqual(html, 'hx-sse:connect="/events/?topic=public%3Anews"')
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


class SseNotificationsScriptTest(SimpleTestCase):
    def test_renders_the_deferred_script(self):
        html = render("{% sse_notifications_script %}")
        self.assertEqual(html, '<script src="/static/django_pg_sse/notifications.js" defer></script>')

    def test_page_mode_is_a_data_attribute(self):
        html = render('{% sse_notifications_script mode="page" %}')
        expected = '<script src="/static/django_pg_sse/notifications.js" data-mode="page" defer></script>'
        self.assertEqual(html, expected)

    def test_system_mode_renders_the_default_script(self):
        html = render('{% sse_notifications_script mode="system" %}')
        self.assertEqual(html, '<script src="/static/django_pg_sse/notifications.js" defer></script>')

    def test_refuses_an_unknown_mode(self):
        with self.assertRaisesMessage(ValueError, "'toast'"):
            render('{% sse_notifications_script mode="toast" %}')

    def test_the_script_ships_with_the_package(self):
        from django.contrib.staticfiles import finders

        with self.settings(INSTALLED_APPS=["django.contrib.staticfiles", "django_pg_sse"]):
            self.assertIsNotNone(finders.find("django_pg_sse/notifications.js"))
