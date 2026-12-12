"""notifications.js in Chromium, with a stubbed Notification API and no server.

Page.route() serves the pages, the scripts and an SSE response for vendored htmx.
"""

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from playwright.sync_api import Browser, Page, Route, sync_playwright

from django_pg_sse import messages

pytestmark = pytest.mark.browser

ORIGIN = "http://pg-sse.test"
SCRIPT = Path(__file__).parents[1] / "src/django_pg_sse/static/django_pg_sse/notifications.js"
# htmx 4.0.2 from npm, BSD-0-Clause; see tests/js/htmx-4.0.2/LICENSE.
HTMX = Path(__file__).parent / "js/htmx-4.0.2"
PAGE = f"""<!doctype html><title>page</title><script src="{ORIGIN}/notifications.js" defer></script>
<button data-pg-sse-enable-notifications hidden>Enable notifications</button>"""
HTMX_PAGE = f"""<!doctype html><title>htmx</title>
<script src="{ORIGIN}/htmx.js"></script><script src="{ORIGIN}/hx-sse.js"></script>
<script src="{ORIGIN}/notifications.js" defer></script>
<div id="stream" hx-sse:connect="{ORIGIN}/events/?topic=notify%3A7"></div>"""
NOTIFICATION = json.dumps({"id": "abc", "title": "From htmx", "tag": "abc", "url": "/chat/1/"})
# The stream as the view sends it: the opening comment, the position, then a notification.
EVENTS = (
    messages.CONNECTED
    + messages.format_position("1:signed")
    + messages.format_event(messages.Message(2, "notify:7", "notification", NOTIFICATION), "2:signed")
)

# Records what the script asks of the Notification API instead of showing anything.
STUB = """
window.shown = [];
window.serviceWorkerShown = [];
const permission = new URLSearchParams(location.search).get("permission") ?? "granted";
const throwing = new URLSearchParams(location.search).has("throwing");
const withoutWorker = new URLSearchParams(location.search).has("without-worker");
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

    scripts = {"notifications.js": SCRIPT, "htmx.js": HTMX / "htmx.js", "hx-sse.js": HTMX / "hx-sse.js"}

    def serve(route: Route) -> None:
        path = route.request.url.removeprefix(f"{ORIGIN}/").split("?")[0]
        if path in scripts:
            route.fulfill(body=scripts[path].read_text(), content_type="text/javascript")
        elif path == "events/":
            # The response ends here, so htmx reconnects; the shown ids keep it to one notification.
            route.fulfill(body=EVENTS, content_type="text/event-stream")
        elif path == "htmx":
            route.fulfill(body=HTMX_PAGE, content_type="text/html")
        else:
            route.fulfill(body=PAGE, content_type="text/html")

    context.route(f"{ORIGIN}/**", serve)
    context.add_init_script(STUB)
    yield context
    context.close()


def open_page(context: Any, query: str = "", errors: list[str] | None = None) -> Page:
    """A page of ORIGIN with the script loaded; uncaught errors go to `errors`."""
    page = context.new_page()
    if errors is not None:
        page.on("pageerror", lambda error: errors.append(str(error)))
    page.goto(f"{ORIGIN}/{query}")
    page.wait_for_load_state()
    return page


def dispatch(page: Page, **notification: Any) -> None:
    """The DOM event htmx dispatches for an SSE event named "notification"."""
    page.evaluate(
        "data => document.body.dispatchEvent(new CustomEvent('notification', {bubbles: true, detail: {data}}))",
        json.dumps(notification),
    )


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
