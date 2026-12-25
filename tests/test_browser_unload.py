"""stream.js when a page with an open stream unloads, in Chromium, Firefox and WebKit.

Page.route() answers a request with a complete body, so its stream ends at once.
A local server holds the stream open instead, as the view does.
"""

import threading
import time
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import pytest
from django.contrib.auth.models import AnonymousUser
from django.template import Context, Template
from django.test import RequestFactory
from playwright.sync_api import Browser, ConsoleMessage, Page, sync_playwright

from django_pg_sse import messages
from tests.test_browser import HTMX, STATIC

pytestmark = pytest.mark.browser

EVENT_ID = "2:signed"
EVENTS = (
    messages.CONNECTED
    + messages.format_position("1:signed")
    + messages.format_event(messages.Message(2, "public:news", "", "<p>live</p>"), EVENT_ID)
)


def stream_page() -> str:
    """A page with htmx, stream.js and an element that sse_attrs connects, with htmx's default delays."""

    request = RequestFactory().get("/")
    request.user = AnonymousUser()
    source = '{% load pg_sse %}{% sse_scripts %}<div id="stream" {% sse_attrs "public:news" since=1 %}></div>'
    html = Template(source).render(Context({"request": request}))
    return f"""<!doctype html><title>stream</title>
<script src="/htmx.js"></script><script src="/hx-sse.js"></script>
{html}<a id="away" href="/other">away</a>"""


class StreamServer:
    """Serves the page, the scripts and a stream that stays open until end_streams().

    `failures` connects get a 502. A connect waits for `answer` before its response starts.
    """

    def __init__(self) -> None:
        self.connects: list[tuple[float, str | None]] = []
        self.end = threading.Event()
        self.failures = 0
        self.answer = threading.Event()

        paths = {"/htmx.js": HTMX / "htmx.js", "/hx-sse.js": HTMX / "hx-sse.js"}
        paths |= {f"/static/django_pg_sse/{path.name}": path for path in STATIC.glob("*.js")}
        files = {url: path.read_bytes() for url, path in paths.items()}
        pages = {"/": stream_page(), "/other": "<!doctype html><title>other</title>"}
        server = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                pass

            def do_GET(self) -> None:
                path = self.path.split("?")[0]
                if path == "/events/":
                    server.connects.append((time.monotonic(), self.headers.get("Last-Event-ID")))
                    server.answer.wait(10)
                    if server.failures:
                        server.failures -= 1
                        self.reply(b"Bad Gateway", "text/html", status=502)
                    else:
                        self.stream()
                elif path in files:
                    self.reply(files[path], "text/javascript")
                else:
                    self.reply(pages.get(path, "").encode(), "text/html")

            def reply(self, body: bytes, content_type: str, status: int = 200) -> None:
                self.send_response(status)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def stream(self) -> None:
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Connection", "close")
                self.end_headers()
                try:
                    self.wfile.write(EVENTS.encode())
                    self.wfile.flush()

                    # The keepalive comments notice a client that went away.
                    while not server.end.wait(0.1):
                        self.wfile.write(b": keepalive\n\n")
                        self.wfile.flush()
                except OSError:
                    pass

        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.httpd.daemon_threads = True
        self.url = f"http://127.0.0.1:{self.httpd.server_port}/"

    def reset(self) -> None:
        self.connects.clear()
        self.failures = 0
        self.answer.set()

    def end_streams(self) -> None:
        """Ends the open streams; the next connect stays open again."""

        self.end.set()
        time.sleep(0.2)
        self.end.clear()


@pytest.fixture(scope="module")
def stream_server() -> Iterator[StreamServer]:
    server = StreamServer()
    thread = threading.Thread(target=server.httpd.serve_forever, daemon=True)
    thread.start()
    yield server
    server.httpd.shutdown()
    server.httpd.server_close()


@pytest.fixture(scope="module", params=["chromium", "firefox", "webkit"])
def browser(request: pytest.FixtureRequest) -> Iterator[Browser]:
    with sync_playwright() as playwright:
        browser = getattr(playwright, request.param).launch()
        yield browser
        browser.close()


@pytest.fixture
def sse_errors() -> list[str]:
    """The htmx:sse:error lines the page logs, also while it unloads."""

    return []


@pytest.fixture
def page(browser: Browser, stream_server: StreamServer, sse_errors: list[str]) -> Iterator[Page]:
    stream_server.reset()
    context = browser.new_context()
    page = context.new_page()
    page.on("console", lambda message: record(sse_errors, message))
    page.goto(stream_server.url)
    swapped(page)
    yield page
    context.close()


def record(sse_errors: list[str], message: ConsoleMessage) -> None:
    if message.type == "error" and "htmx:sse:error" in message.text:
        sse_errors.append(message.text)


def swapped(page: Page) -> None:
    """Waits until the stream's first message is in the element."""

    page.wait_for_function("document.querySelector('#stream')?.innerHTML.includes('live')")


def streaming(page: Page) -> None:
    """Waits until the element's stream has a 200 response."""

    page.wait_for_function("document.querySelector('#stream')._htmx?.sse?.status === 200")


def fire_beforeunload(page: Page) -> None:
    """The event a download link fires; the page stays."""

    page.evaluate("dispatchEvent(new Event('beforeunload'))")


def wait_for_connects(server: StreamServer, count: int, timeout: float = 10) -> None:
    deadline = time.monotonic() + timeout
    while len(server.connects) < count:
        assert time.monotonic() < deadline, f"{len(server.connects)} connects, expected {count}"
        time.sleep(0.05)


def test_a_reload_logs_no_sse_error(page: Page, sse_errors: list[str]) -> None:
    page.reload()
    swapped(page)
    page.wait_for_timeout(500)
    assert sse_errors == []


def test_leaving_by_a_link_logs_no_sse_error(page: Page, sse_errors: list[str]) -> None:
    page.click("#away")
    page.wait_for_url("**/other")
    page.wait_for_timeout(500)
    assert sse_errors == []


def test_a_page_that_stays_after_beforeunload_resumes_and_keeps_the_normal_delay(
    page: Page, stream_server: StreamServer, sse_errors: list[str]
) -> None:
    fire_beforeunload(page)
    wait_for_connects(stream_server, 2)
    assert stream_server.connects[1][1] == EVENT_ID
    streaming(page)
    assert sse_errors == []

    ended = time.monotonic()
    stream_server.end_streams()
    wait_for_connects(stream_server, 3)

    # htmx's reconnectDelay of 500 ms with 30 % jitter.
    assert stream_server.connects[2][0] - ended < 1.5


def test_beforeunload_during_a_reconnect_keeps_the_stream(page: Page, stream_server: StreamServer) -> None:
    # hx-sse ends the stream for good when the fetch of its reconnect is aborted.
    stream_server.answer.clear()
    stream_server.end_streams()
    wait_for_connects(stream_server, 2)
    fire_beforeunload(page)
    stream_server.answer.set()
    streaming(page)
    page.wait_for_timeout(500)

    assert page.evaluate("Boolean(document.querySelector('#stream')._htmx?.sse)")


def test_a_failed_reconnect_after_beforeunload_retries_with_the_normal_delay(
    page: Page, stream_server: StreamServer, sse_errors: list[str]
) -> None:
    stream_server.failures = 1
    fire_beforeunload(page)
    wait_for_connects(stream_server, 2)
    failed = time.monotonic()
    wait_for_connects(stream_server, 3)

    # htmx's second attempt waits 1 s with 30 % jitter, not 6 s.
    assert stream_server.connects[2][0] - failed < 2
    streaming(page)

    # The next navigation aborts the stream again.
    page.reload()
    swapped(page)
    page.wait_for_timeout(500)
    assert [message for message in sse_errors if "502" not in message] == []
