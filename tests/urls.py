from django.contrib.auth.base_user import AbstractBaseUser
from django.db import transaction
from django.http import HttpRequest, HttpResponse
from django.template import Context, Template
from django.urls import include, path

from django_pg_sse import publish


def fail(request: HttpRequest) -> HttpResponse:  # noqa: ARG001
    """A view that reports a failure and rolls back, as under ATOMIC_REQUESTS."""

    transaction.set_rollback(True)
    publish.broadcast("public:news", "<p>failed</p>", immediate=True)
    publish.broadcast("public:news", "<p>dropped</p>")
    return HttpResponse(status=422)


# A page that connects a stream; the event commits after the view's queries and before the render.
PAGE = Template('{% load pg_sse %}<div {% sse_attrs "public:news" %}></div>')


def render_page(request: HttpRequest) -> HttpResponse:
    return HttpResponse(PAGE.render(Context({"request": request})))


def page(request: HttpRequest) -> HttpResponse:
    publish.broadcast("public:news", "<p>during the view</p>")
    return render_page(request)


async def apage(request: HttpRequest) -> HttpResponse:
    await publish.abroadcast("public:news", "<p>during the view</p>")
    # The template renders in the event loop, where the tag cannot query.
    return render_page(request)


def closing_page(request: HttpRequest) -> HttpResponse:
    """A page that closes its user's other streams, as after a password change, then renders."""

    assert isinstance(request.user, AbstractBaseUser)
    publish.close_streams(user=request.user)
    return render_page(request)


urlpatterns = [
    path("events/", include("django_pg_sse.urls")),
    path("fail/", fail),
    path("page/", page),
    path("apage/", apage),
    path("closing-page/", closing_page),
]
