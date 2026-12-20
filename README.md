# django-pg-sse

[![Tests](https://img.shields.io/github/actions/workflow/status/oliverandrich/django-pg-sse/test.yml?branch=main)](https://github.com/oliverandrich/django-pg-sse/actions/workflows/test.yml)
[![PyPI](https://img.shields.io/pypi/v/django-pg-sse.svg)](https://pypi.org/project/django-pg-sse/)
[![Docs](https://readthedocs.org/projects/django-pg-sse/badge/?version=latest)](https://django-pg-sse.readthedocs.io/)
[![Ruff](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json)](https://github.com/astral-sh/ruff)
[![uv](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/uv/main/assets/badge/v0.json)](https://github.com/astral-sh/uv)
[![License](https://img.shields.io/pypi/l/django-pg-sse)](https://github.com/oliverandrich/django-pg-sse/blob/main/LICENSE)
[![Django versions](https://img.shields.io/pypi/frameworkversions/django/django-pg-sse)](https://pypi.org/project/django-pg-sse/)
[![Python versions](https://img.shields.io/pypi/pyversions/django-pg-sse)](https://pypi.org/project/django-pg-sse/)
[![Downloads](https://static.pepy.tech/badge/django-pg-sse)](https://pepy.tech/project/django-pg-sse)
[![Downloads/month](https://static.pepy.tech/badge/django-pg-sse/month)](https://pepy.tech/project/django-pg-sse)

Server-sent events for Django over PostgreSQL `LISTEN`/`NOTIFY`. Push HTML from any process to the
open browsers of a topic, with replay after a reconnect. No Redis, no message broker.

Built for [htmx 4](https://four.htmx.org) and its `hx-sse` extension, but any SSE client works.

## Features

- Events go out after the transaction commits; a rollback sends nothing. See [Sending events](https://django-pg-sse.readthedocs.io/en/latest/sending.html).
- `immediate=True` sends an event at once, such as an error or a progress report. See [Sending now](https://django-pg-sse.readthedocs.io/en/latest/sending-now.html).
- Every event is stored, so a reconnecting browser receives what it missed. See [Replay](https://django-pg-sse.readthedocs.io/en/latest/replay.html).
- A policy per topic decides who may read it, and `close_streams()` revokes access. See [Who may read a topic](https://django-pg-sse.readthedocs.io/en/latest/access.html).
- `notify()` shows browser notifications through the stream. See [Browser notifications](https://django-pg-sse.readthedocs.io/en/latest/notifications.html).
- The optional presence app tracks who has a topic open. See [Presence](https://django-pg-sse.readthedocs.io/en/latest/presence.html).
- The signals `stream_opened` and `stream_closed` report each stream. See [Signals](https://django-pg-sse.readthedocs.io/en/latest/signals.html).
- The hub in each ASGI worker holds a fixed number of database connections, however many streams are open. See [Deployment](https://django-pg-sse.readthedocs.io/en/latest/deployment.html).

## Quickstart

It needs Python 3.12+, Django 5.2+, PostgreSQL 15+ and an ASGI server.

```shell
uv add django-pg-sse
```

Add `"django_pg_sse"` to `INSTALLED_APPS`, include its URLs and run `manage.py migrate`:

```python
urlpatterns = [path("events/", include("django_pg_sse.urls"))]
```

Send HTML to a topic. htmx swaps it into every open page of that topic:

```python
from django_pg_sse import broadcast

broadcast("public:news", '<ul id="news" hx-swap-oob="beforeend"><li>Hi</li></ul>')
```

```html+django
{% load pg_sse %}
{% sse_scripts %}
<ul id="news"></ul>
<div {% sse_attrs "public:news" user=True %}></div>
```

[Getting started](https://django-pg-sse.readthedocs.io/en/latest/getting-started.html) explains each step.

## Links

- Documentation: <https://django-pg-sse.readthedocs.io/>
- Source code and issues: <https://github.com/oliverandrich/django-pg-sse>
- Demo: [django-pg-sse-demo](https://github.com/oliverandrich/django-pg-sse-demo), a chat with rooms, direct messages and presence, built on django-pg-sse, htmx 4 and daisyUI
- [Changelog](https://django-pg-sse.readthedocs.io/en/latest/changelog.html)

## License

MIT
