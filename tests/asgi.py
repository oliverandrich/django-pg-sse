"""The test project as an ASGI application, which tests/test_servers.py serves through real servers.

PG_SSE_KEEPALIVE_SECONDS shortens the keepalive interval, so a test need not wait 15 seconds.
PG_SSE_CLOSED_LOG names a file that receives the id of each stream that sends stream_closed.
"""

import os
from typing import Any

from django.core.asgi import get_asgi_application

os.environ.setdefault("DJANGO_SETTINGS_MODULE", "tests.settings")
application = get_asgi_application()

# Django must be set up before the package's modules load.
from django_pg_sse import signals, views  # noqa: E402

if seconds := os.environ.get("PG_SSE_KEEPALIVE_SECONDS"):
    views.KEEPALIVE_SECONDS = float(seconds)


def log_closed(sender: Any, stream: signals.StreamInfo, **kwargs: Any) -> None:  # noqa: ARG001
    """Append the stream's id to PG_SSE_CLOSED_LOG; the test process reads it."""

    with open(os.environ["PG_SSE_CLOSED_LOG"], "a") as log:
        log.write(f"{stream.id}\n")


if "PG_SSE_CLOSED_LOG" in os.environ:
    signals.stream_closed.connect(log_closed)
