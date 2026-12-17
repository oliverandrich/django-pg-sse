from django.db import transaction
from django.http import HttpRequest, HttpResponse
from django.urls import include, path

from django_pg_sse import publish


def fail(request: HttpRequest) -> HttpResponse:  # noqa: ARG001
    """A view that reports a failure and rolls back, as under ATOMIC_REQUESTS."""
    transaction.set_rollback(True)
    publish.broadcast("public:news", "<p>failed</p>", immediate=True)
    publish.broadcast("public:news", "<p>dropped</p>")
    return HttpResponse(status=422)


urlpatterns = [
    path("events/", include("django_pg_sse.urls")),
    path("fail/", fail),
]
