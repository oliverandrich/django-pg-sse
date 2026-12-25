"""notifications.js in Chromium, with a stubbed Notification API and no server.

Page.route() serves the pages, the scripts and an SSE response for vendored htmx.
"""

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

import pytest
from django.contrib.auth.models import AnonymousUser
from django.template import Context, Template
from django.test import RequestFactory
from playwright.sync_api import Browser, Page, Route, sync_playwright

from django_pg_sse import messages
from django_pg_sse.templatetags.pg_sse import sse_scripts

pytestmark = pytest.mark.browser

ORIGIN = "https://pg-sse.test"
STATIC = Path(__file__).parents[1] / "src/django_pg_sse/static/django_pg_sse"
# htmx 4.0.2 from npm, BSD-0-Clause; see tests/js/htmx-4.0.2/LICENSE.
HTMX = Path(__file__).parent / "js/htmx-4.0.2"
PAGE = """<!doctype html><title>page</title>{script}
<button data-pg-sse-enable-notifications hidden>Enable notifications</button>"""
HTMX_PAGE = f"""<!doctype html><title>htmx</title>
<script src="{ORIGIN}/htmx.js"></script><script src="{ORIGIN}/hx-sse.js"></script>
{{script}}
<div id="stream" hx-sse:connect="{ORIGIN}/events/?topic=notify%3A7"></div>"""
NOTIFICATION = json.dumps({"id": "abc", "title": "From htmx", "tag": "abc", "url": "/chat/1/"})
# The stream as the view sends it: the opening comment, the position, then a notification.
EVENTS = (
    messages.CONNECTED
    + messages.format_position("1:signed")
    + messages.format_event(messages.Message(2, "notify:7", "notification", NOTIFICATION), "2:signed")
)

# Records what the script asks of the Notification API instead of showing anything.
# The page's listener records each pg-sse:notification event and claims it unless told not to.
# setVisibility() stands in for switching tabs, which a headless browser does not report.
STUB = """
window.shown = [];
window.serviceWorkerShown = [];
window.toasts = [];
const params = new URLSearchParams(location.search);
const permission = params.get("permission") ?? "granted";
const throwing = params.has("throwing");
const withoutWorker = params.has("without-worker");
let visibility = params.get("visibility") ?? "visible";
let focused = params.has("focused");
Object.defineProperty(document, "visibilityState", { get: () => visibility });
document.hasFocus = () => focused;
window.setVisibility = (state, focus = false) => {
  visibility = state;
  focused = focus;
  document.dispatchEvent(new Event("visibilitychange"));
};
document.addEventListener("pg-sse:notification", (event) => {
  window.toasts.push(event.detail);
  if (!params.has("no-claim")) event.preventDefault();
});
class Notification {
  static permission = permission;
  static async requestPermission() { Notification.permission = "granted"; return "granted"; }
  constructor(title, options) {
    if (throwing) throw new TypeError("Illegal constructor");
    this.listeners = {};
    window.shown.push({ title, options, notification: this });
  }
  addEventListener(type, listener) { this.listeners[type] = listener; }
}
window.Notification = Notification;
if (throwing) {
  const registration = { showNotification: (title, options) => window.serviceWorkerShown.push({ title, options }) };
  const getRegistration = async () => (withoutWorker ? undefined : registration);
  Object.defineProperty(navigator, "serviceWorker", { value: { getRegistration } });
}
if (params.has("no-api")) delete window.Notification;
// A request that never succeeds or fails, as some Safari versions and a blocked upgrade leave it.
if (params.has("stalled-storage")) indexedDB.open = () => ({});
"""


@pytest.fixture(scope="module")
def browser() -> Iterator[Browser]:
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        yield browser
        browser.close()


@pytest.fixture
def context(browser: Browser) -> Iterator[Any]:
    context = browser.new_context()

    # The package's scripts at their static URLs, as the template tags render them.
    scripts = {f"static/django_pg_sse/{path.name}": path for path in STATIC.glob("*.js")}
    scripts |= {"htmx.js": HTMX / "htmx.js", "hx-sse.js": HTMX / "hx-sse.js"}

    def serve(route: Route) -> None:
        url = urlsplit(route.request.url)
        path, query = url.path.removeprefix("/"), parse_qs(url.query, keep_blank_values=True)
        if path in scripts:
            route.fulfill(body=scripts[path].read_text(), content_type="text/javascript")
        elif path == "events/":
            # The response ends here, so htmx reconnects; the shown ids keep it to one notification.
            route.fulfill(body=EVENTS, content_type="text/event-stream")
        elif path == "stream":
            attempts = int(query["max"][0]) if "max" in query else None
            route.fulfill(body=stream_page(scripts="scripts" in query, max_attempts=attempts), content_type="text/html")
        else:
            # The query flag page-mode renders the script tag with mode="page".
            script = sse_scripts(notifications="page" if "page-mode" in query else "system")
            body = (HTMX_PAGE if path == "htmx" else PAGE).format(script=script)
            route.fulfill(body=body, content_type="text/html")

    context.route(f"{ORIGIN}/**", serve)
    context.add_init_script(STUB)
    yield context
    context.close()


PAGE_SCRIPT = """
window.finished = new Promise((resolve) => document.addEventListener("htmx:finally:request", resolve));
window.received = [];
// slowNext() holds the next fetch back, so a connect stays in flight while a retry is due.
const fetchNow = window.fetch;
let slow = 0;
window.slowNext = (ms) => { slow = ms; };
window.fetch = async (...args) => {
  const wait = slow;
  slow = 0;
  if (wait) await new Promise((resolve) => setTimeout(resolve, wait));
  return fetchNow(...args);
};
document.addEventListener("notification", (event) => window.received.push(event.detail.data));
"""


def stream_page(*, scripts: bool = False, max_attempts: int | None = None) -> str:
    """A page with htmx and an element that sse_attrs connects, holding content of its own.

    With `scripts`, sse_scripts loads stream.js. A short reconnectDelay keeps retries quick.
    """

    request = RequestFactory().get("/stream")
    request.user = AnonymousUser()
    source = "{% load pg_sse %}" + ("{% sse_scripts %}" if scripts else "")
    source += '<div id="stream" {% sse_attrs "public:news" since=1 config=config %}><p>kept</p></div>'

    config: dict[str, Any] = {"reconnectDelay": 50}
    if max_attempts is not None:
        config["reconnectMaxAttempts"] = max_attempts

    html = Template(source).render(Context({"request": request, "config": config}))
    return f"""<!doctype html><title>stream</title>
<script>{PAGE_SCRIPT}</script>
<script src="{ORIGIN}/htmx.js"></script><script src="{ORIGIN}/hx-sse.js"></script>
{html}"""


class Events:
    """Answers the stream URL with `answers` in turn, then with EVENTS; counts the first connects.

    htmx's own reconnects send Last-Event-ID, a first connect and its retries do not.
    """

    def __init__(self, context: Any, *answers: dict[str, Any] | None) -> None:
        self.answers = list(answers)
        self.first_connects = 0
        context.route(f"{ORIGIN}/events/**", self.serve)

    def serve(self, route: Route) -> None:
        if "last-event-id" not in route.request.headers:
            self.first_connects += 1
        if not self.answers:
            route.fulfill(body=EVENTS, content_type="text/event-stream")
        elif (answer := self.answers.pop(0)) is None:
            route.abort("connectionrefused")
        else:
            route.fulfill(**answer)


BAD_GATEWAY = {"status": 502, "body": "Bad Gateway", "content_type": "text/html"}


def connected(page: Page) -> None:
    page.wait_for_function("document.querySelector('#stream')._htmx?.sse && window.received.length > 0")


def open_page(context: Any, query: str = "", errors: list[str] | None = None, *, clock: bool = False) -> Page:
    """A page of ORIGIN with the script loaded; uncaught errors go to `errors`.

    `clock` installs Playwright's clock, so a test can move time forward.
    """

    page = context.new_page()
    if errors is not None:
        page.on("pageerror", lambda error: errors.append(str(error)))
    if clock:
        page.clock.install()

    page.goto(f"{ORIGIN}/{query}")
    page.wait_for_load_state()
    return page


def dispatch(page: Page, *, settle: bool = True, **notification: Any) -> None:
    """The DOM event htmx dispatches for an SSE event named "notification".

    With `settle`, it returns once the tab has decided, which in system mode happens at once.
    """

    page.evaluate(
        "data => document.body.dispatchEvent(new CustomEvent('notification', {bubbles: true, detail: {data}}))",
        json.dumps({"max_age": 300, **notification}),
    )

    if settle:
        settled(page)


def settled(page: Page, wait: int = 0) -> None:
    """Returns after `wait` milliseconds and the decisions that were due then.

    The script decides under a Web Lock, which grants requests in order.
    """

    page.evaluate(
        """wait => new Promise((resolve) => setTimeout(resolve, wait))
          .then(() => navigator.locks.request("pg-sse:notifications", () => {}))""",
        wait,
    )


def toasts(page: Page) -> list[str]:
    """The titles of the pg-sse:notification events the page received."""

    return page.evaluate("window.toasts.map((n) => n.title)")


def shown(page: Page) -> list[dict[str, Any]]:
    return page.evaluate("window.shown.map(({title, options}) => ({title, options}))")


def test_shows_a_notification_with_its_options(context: Any) -> None:
    errors: list[str] = []
    page = open_page(context, errors=errors)
    dispatch(page, id="1", title="New message", body="Ada wrote", icon="/i.png", tag="chat:1", url="/chat/1/")

    expected = {"body": "Ada wrote", "icon": "/i.png", "tag": "chat:1", "data": {"url": "/chat/1/"}}
    assert shown(page) == [{"title": "New message", "options": expected}]
    assert errors == []


def test_shows_nothing_without_permission(context: Any) -> None:
    page = open_page(context, "?permission=default")
    dispatch(page, id="1", title="Hi", tag="1")
    assert shown(page) == []


def test_the_button_asks_for_permission_and_hides(context: Any) -> None:
    page = open_page(context, "?permission=default")
    button = page.locator("[data-pg-sse-enable-notifications]")
    assert button.is_visible()

    button.click()
    page.wait_for_function("Notification.permission === 'granted'")
    assert not button.is_visible()

    dispatch(page, id="1", title="Hi", tag="1")
    assert [n["title"] for n in shown(page)] == ["Hi"]


def test_the_button_stays_hidden_once_decided(context: Any) -> None:
    for permission in ("granted", "denied"):
        page = open_page(context, f"?permission={permission}")
        assert not page.locator("[data-pg-sse-enable-notifications]").is_visible(), permission


def test_a_notification_another_tab_showed_is_not_shown_again(context: Any) -> None:
    # A paused tab replays what an open tab already showed.
    first, second = open_page(context), open_page(context)
    dispatch(first, id="1", title="Once", tag="1")
    dispatch(second, id="1", title="Once", tag="1")

    assert len(shown(first)) == 1
    assert shown(second) == []


def test_a_click_opens_a_url_of_the_site(context: Any) -> None:
    page = open_page(context)
    dispatch(page, id="1", title="Hi", tag="1", url="/chat/1/")
    with page.expect_navigation():
        page.evaluate("window.shown[0].notification.listeners.click()")
    assert page.url == f"{ORIGIN}/chat/1/"


def test_a_click_ignores_other_origins_and_javascript_urls(context: Any) -> None:
    page = open_page(context)
    for index, url in enumerate(["javascript:document.title='pwned'", "https://example.com/"]):
        dispatch(page, id=str(index), title="Hi", tag=str(index), url=url)
        page.evaluate(f"window.shown[{index}].notification.listeners.click()")

    page.wait_for_timeout(200)
    assert (page.url, page.title()) == (f"{ORIGIN}/", "page")


def test_falls_back_to_a_service_worker_where_the_constructor_throws(context: Any) -> None:
    # Chrome on Android refuses new Notification().
    errors: list[str] = []
    page = open_page(context, "?throwing", errors=errors)
    dispatch(page, id="1", title="Hi", tag="1", url="/chat/1/")
    page.wait_for_function("window.serviceWorkerShown.length === 1")

    ((title, options),) = page.evaluate("window.serviceWorkerShown.map(({title, options}) => [title, options])")
    assert (title, options["tag"], options["data"]) == ("Hi", "1", {"url": "/chat/1/"})
    assert errors == []


def test_a_notification_no_tab_could_show_stays_open_for_the_others(context: Any) -> None:
    # Without a service worker, the throwing constructor shows nothing.
    errors: list[str] = []
    failing = open_page(context, "?throwing&without-worker", errors=errors)
    dispatch(failing, id="1", title="Hi", tag="1")
    failing.wait_for_timeout(200)

    other = open_page(context)
    dispatch(other, id="1", title="Hi", tag="1")
    assert [n["title"] for n in shown(other)] == ["Hi"]
    assert errors == []


def test_htmx_delivers_a_notification_event_to_the_script(context: Any) -> None:
    # htmx dispatches a named SSE event as a DOM event with the data in detail.data.
    errors: list[str] = []
    page = open_page(context, "htmx", errors=errors)
    page.wait_for_function("window.shown.length > 0")
    page.wait_for_timeout(1500)

    assert [n["title"] for n in shown(page)] == ["From htmx"]
    # The position event carries an id and swaps nothing into the element.
    assert page.inner_html("#stream") == ""
    assert errors == []


# Page mode: data-mode="page" on the script tag.
# A hidden tab waits before it decides, so the tests wait past that with settled(page, WAIT).
WAIT = 800


def test_page_mode_dispatches_an_event_in_a_visible_tab(context: Any) -> None:
    errors: list[str] = []
    page = open_page(context, "?page-mode&focused", errors=errors)
    dispatch(page, id="1", title="Hi", body="Ada wrote", tag="chat:1", url="/chat/1/", data={"room": 1})

    detail = page.evaluate("window.toasts[0]")
    expected = {"id": "1", "title": "Hi", "body": "Ada wrote", "tag": "chat:1", "url": "/chat/1/", "data": {"room": 1}}
    assert {key: detail[key] for key in expected} == expected
    # The page claimed it, so no system notification shows it twice.
    assert shown(page) == []
    assert errors == []


def test_page_mode_falls_back_to_the_notification_api_without_a_claim(context: Any) -> None:
    page = open_page(context, "?page-mode&focused&no-claim")
    dispatch(page, id="1", title="Hi", tag="1")
    assert toasts(page) == ["Hi"]
    assert [n["title"] for n in shown(page)] == ["Hi"]


def test_page_mode_works_without_the_notification_api(context: Any) -> None:
    errors: list[str] = []
    page = open_page(context, "?page-mode&focused&no-api", errors=errors)
    dispatch(page, id="1", title="Hi", tag="1")
    assert toasts(page) == ["Hi"]
    assert errors == []


def test_page_mode_shows_a_notification_once_per_tab(context: Any) -> None:
    # A reconnect replays what the tab already received.
    page = open_page(context, "?page-mode&focused")
    dispatch(page, id="1", title="Hi", tag="1")
    dispatch(page, id="1", title="Hi", tag="1")
    assert toasts(page) == ["Hi"]


def test_only_the_visible_tab_shows_a_notification(context: Any) -> None:
    hidden = open_page(context, "?page-mode&visibility=hidden")
    visible = open_page(context, "?page-mode&focused")

    # The hidden tab receives it first and still leaves it to the visible one.
    dispatch(hidden, settle=False, id="1", title="Hi", tag="1")
    dispatch(visible, settle=False, id="1", title="Hi", tag="1")
    settled(hidden, WAIT)
    settled(visible)

    assert toasts(visible) == ["Hi"]
    assert (toasts(hidden), shown(hidden)) == ([], [])


def test_a_focused_tab_wins_over_a_visible_one(context: Any) -> None:
    visible = open_page(context, "?page-mode")
    focused = open_page(context, "?page-mode&focused")

    dispatch(visible, settle=False, id="1", title="Hi", tag="1")
    dispatch(focused, settle=False, id="1", title="Hi", tag="1")
    settled(visible, WAIT)

    assert (toasts(focused), toasts(visible)) == (["Hi"], [])


def test_two_hidden_tabs_show_one_system_notification(context: Any) -> None:
    first = open_page(context, "?page-mode&visibility=hidden")
    second = open_page(context, "?page-mode&visibility=hidden")

    dispatch(first, settle=False, id="1", title="Hi", tag="1")
    dispatch(second, settle=False, id="1", title="Hi", tag="1")
    settled(first, WAIT)
    settled(second, WAIT)

    assert len(shown(first)) + len(shown(second)) == 1
    assert toasts(first) + toasts(second) == []


def test_without_permission_the_first_tab_made_visible_shows_it(context: Any) -> None:
    first = open_page(context, "?page-mode&visibility=hidden&permission=default")
    second = open_page(context, "?page-mode&visibility=hidden&permission=default")
    for page in (first, second):
        dispatch(page, settle=False, id="1", title="Hi", tag="1")

    settled(first, WAIT)
    settled(second, WAIT)
    assert toasts(first) + toasts(second) == []

    second.evaluate("setVisibility('visible', true)")
    settled(second, 100)
    assert toasts(second) == ["Hi"]

    first.evaluate("setVisibility('visible', true)")
    settled(first, 100)
    assert toasts(first) == []


def test_a_kept_notification_expires_with_its_max_age(context: Any) -> None:
    page = open_page(context, "?page-mode&visibility=hidden&permission=default", clock=True)
    dispatch(page, settle=False, id="1", title="Hi", tag="1", max_age=60)
    page.clock.run_for(61_000)
    page.evaluate("setVisibility('visible', true)")
    settled(page, 100)

    assert toasts(page) == []


def test_a_newer_notification_with_the_same_tag_is_shown_again(context: Any) -> None:
    page = open_page(context, "?page-mode&focused")
    dispatch(page, id="1", title="First", tag="chat:1")
    dispatch(page, id="2", title="Second", tag="chat:1")
    assert page.evaluate("window.toasts.map((n) => [n.title, n.tag])") == [["First", "chat:1"], ["Second", "chat:1"]]


def test_a_burst_keeps_the_ids_a_replay_can_deliver(context: Any) -> None:
    # 0.6.0 kept the last 100 ids, so a burst pushed out ids that a replay still delivered.
    first, second = open_page(context), open_page(context)
    first.evaluate("""() => {
      for (let index = 0; index < 150; index++) {
        const data = JSON.stringify({ id: `${index}`, title: `N${index}`, tag: `${index}`, max_age: 300 });
        document.body.dispatchEvent(new CustomEvent("notification", { bubbles: true, detail: { data } }));
      }
    }""")

    settled(first)
    assert len(shown(first)) == 150

    dispatch(second, id="0", title="N0", tag="0")
    assert shown(second) == []


def test_another_tab_does_not_show_a_notification_the_page_showed(context: Any) -> None:
    first = open_page(context, "?page-mode&focused")
    dispatch(first, id="1", title="Hi", tag="1")
    second = open_page(context, "?page-mode&focused")
    dispatch(second, id="1", title="Hi", tag="1")
    assert (toasts(first), toasts(second)) == (["Hi"], [])


def test_removes_the_ids_of_the_previous_release(context: Any) -> None:
    page = open_page(context)
    page.evaluate("localStorage.setItem('pg-sse:shown-notifications', '[\"1\"]')")
    page.reload()
    page.wait_for_load_state()
    assert page.evaluate("localStorage.getItem('pg-sse:shown-notifications')") is None


def test_htmx_delivers_a_notification_event_to_the_page(context: Any) -> None:
    errors: list[str] = []
    page = open_page(context, "htmx?page-mode&focused", errors=errors)
    page.wait_for_function("window.toasts.length > 0")

    # htmx reconnects and receives the event again; the tab shows it once.
    page.wait_for_timeout(1500)

    assert (toasts(page), shown(page)) == (["From htmx"], [])
    assert errors == []


def test_a_database_that_never_opens_does_not_stop_notifications(context: Any) -> None:
    page = open_page(context, "?page-mode&focused&stalled-storage")
    dispatch(page, settle=False, id="1", title="First", tag="1")
    dispatch(page, settle=False, id="2", title="Second", tag="2")
    page.wait_for_function("window.toasts.length === 2", timeout=5000)
    assert toasts(page) == ["First", "Second"]


@pytest.mark.parametrize(("status", "body"), [(403, "Forbidden"), (500, "<h1>Server Error</h1>"), (502, "Bad Gateway")])
def test_an_error_response_to_the_first_connect_leaves_the_element_alone(context: Any, status: int, body: str) -> None:
    # htmx swaps a 4xx or 5xx into the element: a refused topic, runserver's debug page, a proxy's error page.
    Events(context, {"status": status, "body": body, "content_type": "text/html"})
    page = open_page(context, "stream")
    page.evaluate("window.finished")
    page.wait_for_timeout(100)
    assert page.inner_html("#stream") == "<p>kept</p>"


def test_a_first_connect_after_two_bad_gateways_connects(context: Any) -> None:
    # A deploy restarts the server while a page loads.
    events = Events(context, BAD_GATEWAY, BAD_GATEWAY)
    page = open_page(context, "stream?scripts")
    connected(page)
    assert events.first_connects == 3
    assert page.inner_html("#stream") == "<p>kept</p>"


def test_a_first_connect_after_a_network_error_connects(context: Any) -> None:
    Events(context, None)
    connected(open_page(context, "stream?scripts"))


@pytest.mark.parametrize(
    "answer",
    [
        {"status": 403, "body": "Forbidden", "content_type": "text/html"},
        {"status": 429, "body": "Too Many Requests", "content_type": "text/html"},
        # A login page after a redirect.
        {"status": 200, "body": "<form>login</form>", "content_type": "text/html"},
    ],
)
def test_a_lasting_refusal_is_not_retried_and_not_swapped(context: Any, answer: dict[str, Any]) -> None:
    events = Events(context, answer)
    page = open_page(context, "stream?scripts")
    page.evaluate("window.finished")
    page.wait_for_timeout(250)

    assert events.first_connects == 1
    assert page.inner_html("#stream") == "<p>kept</p>"


def test_a_retry_pending_when_htmx_processes_the_element_again_connects_once(context: Any) -> None:
    events = Events(context, BAD_GATEWAY)
    page = open_page(context, "stream?scripts")
    page.evaluate("window.finished")
    page.evaluate("htmx.process(document.querySelector('#stream'))")
    connected(page)
    page.wait_for_timeout(200)

    assert events.first_connects == 2


def test_without_sse_scripts_a_failed_first_connect_stays_failed(context: Any) -> None:
    events = Events(context, BAD_GATEWAY)
    page = open_page(context, "stream")
    page.evaluate("window.finished")
    page.wait_for_timeout(250)
    assert events.first_connects == 1


def test_a_message_without_an_event_name_still_swaps(context: Any) -> None:
    # hx-status:2xx="swap:none" must not reach the messages of an open stream.
    message = messages.format_event(messages.Message(2, "public:news", "", "<p>live</p>"), "2:signed")
    Events(context, {"body": messages.CONNECTED + message, "content_type": "text/event-stream"})
    page = open_page(context, "stream?scripts")
    page.wait_for_function("document.querySelector('#stream').innerHTML.includes('live')")


def test_a_retry_due_while_another_connect_is_in_flight_opens_no_second_stream(context: Any) -> None:
    # Two streams on one element would swap every message twice.
    events = Events(context, BAD_GATEWAY)
    page = open_page(context, "stream?scripts")
    page.evaluate("window.finished")
    page.evaluate(
        """() => {
          const element = document.querySelector('#stream');
          window.slowNext(400);
          htmx.ajax('GET', element.getAttribute('hx-sse:connect'), {source: element});
        }"""
    )

    connected(page)
    page.wait_for_timeout(200)

    assert events.first_connects == 2


def test_retries_stop_after_reconnect_max_attempts(context: Any) -> None:
    events = Events(context, BAD_GATEWAY, BAD_GATEWAY, BAD_GATEWAY)
    page = open_page(context, "stream?scripts&max=1")
    page.evaluate("window.finished")
    page.wait_for_timeout(400)
    assert events.first_connects == 2
