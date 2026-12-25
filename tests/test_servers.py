"""The stream through real ASGI servers: granian, uvicorn and daphne.

Each test starts a server as a subprocess on the test database and reads the stream with httpx.
The suite runs Django's test client otherwise, which shares nothing with a server's
handling of a streaming response, a client that goes away, or a shutdown.
"""

import os
import queue
import signal
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
import pytest
from django.contrib.auth.models import User
from django.db import connection
from django.test import Client

from django_pg_sse import messages, publish
from tests.test_templatetags import connect_url, render

pytestmark = pytest.mark.server

ROOT = Path(__file__).parents[1]
BIN = Path(sys.executable).parent
HOST = "127.0.0.1"
# Seconds a server waits for open streams when it stops; docs/deployment.md recommends a limit.
GRACE = 2
COMMANDS = {
    "granian": ["granian", "--interface", "asginl", "--host", HOST, "--port", "{port}",
                "--workers-kill-timeout", str(GRACE), "tests.asgi:application"],
    "uvicorn": ["uvicorn", "--host", HOST, "--port", "{port}",
                "--timeout-graceful-shutdown", str(GRACE), "tests.asgi:application"],
    "daphne": ["daphne", "-b", HOST, "-p", "{port}", "tests.asgi:application"],
}  # fmt: skip
TOPIC = "public:smoke"


@dataclass
class Server:
    name: str
    url: str
    process: subprocess.Popen[bytes]
    closed_log: Path
    output: Path

    def closed_streams(self) -> list[str]:
        return self.closed_log.read_text().split()


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind((HOST, 0))
        return probe.getsockname()[1]


def wait_until(condition: Callable[[], Any], timeout: float, message: str) -> Any:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if result := condition():
            return result
        time.sleep(0.05)
    raise AssertionError(message)


@pytest.fixture(params=sorted(COMMANDS))
def server(request: pytest.FixtureRequest, transactional_db: None, tmp_path: Path) -> Iterator[Server]:  # noqa: ARG001
    name = request.param
    port = free_port()
    closed_log, output = tmp_path / "closed.log", tmp_path / "server.log"
    closed_log.touch()
    env = {
        **os.environ,
        # The server reads the database that pytest-django created for the tests.
        "POSTGRES_DB": connection.settings_dict["NAME"],
        "PG_SSE_KEEPALIVE_SECONDS": "1",
        "PG_SSE_CLOSED_LOG": str(closed_log),
    }

    program = BIN / COMMANDS[name][0]
    if not program.exists():
        pytest.fail(f"{name} is missing; mise run test-server installs the servers.")

    command = [str(program), *(part.format(port=port) for part in COMMANDS[name][1:])]
    with output.open("wb") as log:
        process = subprocess.Popen(command, env=env, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)

    running = Server(name, f"http://{HOST}:{port}", process, closed_log, output)

    def listening() -> bool:
        if process.poll() is not None:
            raise AssertionError(f"{name} exited:\n{output.read_text()}")
        with socket.socket() as probe:
            return probe.connect_ex((HOST, port)) == 0

    wait_until(listening, 20, f"{name} did not listen on {port}")
    yield running

    if process.poll() is None:
        process.terminate()
        try:
            process.wait(10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


class Stream:
    """An open stream whose lines a thread reads into a queue; None marks its end."""

    def __init__(self, server: Server, cookies: dict[str, str] | None = None, url: str = "") -> None:
        self.client = httpx.Client(base_url=server.url, cookies=cookies, timeout=httpx.Timeout(10, read=None))
        request = self.client.build_request("GET", url or "/events/", params=None if url else {"topic": TOPIC})
        self.response = self.client.send(request, stream=True)
        assert self.response.status_code == 200, self.response.read()

        self.lines: queue.Queue[str | None] = queue.Queue()
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self) -> None:
        try:
            for line in self.response.iter_lines():
                self.lines.put(line)
        except httpx.HTTPError:
            pass
        finally:
            self.lines.put(None)

    def expect(self, wanted: str | None, timeout: float = 5) -> None:
        """Read lines until one equals `wanted`; None waits for the end of the stream."""

        deadline = time.monotonic() + timeout
        seen: list[str | None] = []
        while (left := deadline - time.monotonic()) > 0:
            try:
                line = self.lines.get(timeout=left)
            except queue.Empty:
                break

            if line == wanted:
                return

            seen.append(line)
            if line is None:
                break

        raise AssertionError(f"{wanted!r} not within {timeout} seconds; read {seen}")

    def close(self) -> None:
        self.response.close()
        self.client.close()


@pytest.fixture
def open_stream(server: Server) -> Iterator[Callable[..., Stream]]:
    streams: list[Stream] = []

    def opened(**kwargs: Any) -> Stream:
        stream = Stream(server, **kwargs)
        streams.append(stream)
        # The stream sends its position before it waits for events.
        stream.expect(f"event: {messages.POSITION_EVENT}")
        return stream

    yield opened
    for stream in streams:
        stream.close()


def test_delivers_a_broadcast(open_stream: Callable[..., Stream]) -> None:
    stream = open_stream()
    publish.broadcast(TOPIC, "<p>hi</p>", event="smoke")
    stream.expect("event: smoke")
    stream.expect("data: <p>hi</p>")


def test_a_page_receives_an_event_sent_before_its_first_connect(server: Server) -> None:
    # The page renders, then an event commits, then htmx connects with the rendered URL.
    url = connect_url(render(f'{{% sse_attrs "{TOPIC}" %}}'))
    publish.broadcast(TOPIC, "<p>meanwhile</p>", event="smoke")
    stream = Stream(server, url=url)
    try:
        stream.expect("data: <p>meanwhile</p>")
    finally:
        stream.close()


def test_sends_a_keepalive_without_events(open_stream: Callable[..., Stream]) -> None:
    stream = open_stream()
    stream.expect(messages.KEEPALIVE.strip(), timeout=3)


def test_a_client_that_goes_away_closes_the_stream(server: Server, open_stream: Callable[..., Stream]) -> None:
    stream = open_stream()
    stream.close()
    wait_until(server.closed_streams, 5, f"{server.name} sent no stream_closed:\n{server.output.read_text()}")


def test_close_streams_ends_the_stream(open_stream: Callable[..., Stream]) -> None:
    user = User.objects.create_user("ada")
    client = Client()
    client.force_login(user)
    stream = open_stream(cookies={"sessionid": client.cookies["sessionid"].value})

    publish.close_streams(user=user)
    stream.expect(f"event: {messages.CLOSED_EVENT}")
    stream.expect(None)


def test_a_stopping_server_ends_the_stream_within_its_grace_period(
    server: Server, open_stream: Callable[..., Stream]
) -> None:
    stream = open_stream()
    server.process.send_signal(signal.SIGTERM)
    stream.expect(None, timeout=GRACE + 3)
