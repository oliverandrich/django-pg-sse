"""StreamPositionMiddleware, which reads the render position before the view."""

import contextlib
from collections.abc import Awaitable, Callable, Generator
from inspect import iscoroutinefunction, markcoroutinefunction
from typing import cast

from django.http import HttpRequest, HttpResponseBase

from django_pg_sse import publish


class StreamPositionMiddleware:
    """Reads stream_position() before the view, for sse_attrs to render.

    Read at render, the position includes an event that committed after the view's queries,
    so the page would show neither the event nor replay it. Read here, such an event replays.
    """

    async_capable = True

    def __init__(self, get_response: Callable[[HttpRequest], HttpResponseBase | Awaitable[HttpResponseBase]]) -> None:
        self.get_response = get_response
        # Under ASGI with async middleware only, Django then awaits the middleware without a thread.
        self.async_mode = iscoroutinefunction(get_response)
        if self.async_mode:
            markcoroutinefunction(self)

    def __call__(self, request: HttpRequest) -> HttpResponseBase | Awaitable[HttpResponseBase]:
        if self.async_mode:
            return self.__acall__(request)
        if not _renders_html(request):
            return self.get_response(request)
        with _page_read(publish.stream_position()):
            return self.get_response(request)

    async def __acall__(self, request: HttpRequest) -> HttpResponseBase:
        response = cast(Callable[[HttpRequest], Awaitable[HttpResponseBase]], self.get_response)
        if not _renders_html(request):
            return await response(request)
        with _page_read(await publish.astream_position()):
            return await response(request)


@contextlib.contextmanager
def _page_read(position: int) -> Generator[None]:
    token = publish.page_read.set(position)
    try:
        yield
    finally:
        publish.page_read.reset(token)


def _renders_html(request: HttpRequest) -> bool:
    accept = request.headers.get("Accept", "")
    # htmx's connect accepts "text/html, text/event-stream"; the stream view needs no position.
    # request.accepts("text/html") would also hold for */*, which an API client sends.
    return "text/html" in accept and "text/event-stream" not in accept
