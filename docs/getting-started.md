# Getting started

## Requirements

- Python 3.12 or newer, Django 5.2 or newer
- PostgreSQL 15 to 19 and psycopg 3.3.9 or newer.
  Django 6.1 needs PostgreSQL 15, and PostgreSQL 14 reached its end of life in November 2026.
- Middleware that sets `request.user`, such as `AuthenticationMiddleware`; the check `pg_sse.W001` warns without it.
  A session is optional: without one, `close_streams(session=...)` reaches no stream.
- An ASGI server such as granian, uvicorn or daphne. `runserver` speaks WSGI and cannot stream an
  async response.

## Installation

```shell
uv add django-pg-sse
```

```python
INSTALLED_APPS = [
    # ...
    "django_pg_sse",
]
```

```python
# urls.py
urlpatterns = [
    # ...
    path("events/", include("django_pg_sse.urls")),
]
```

Run `manage.py migrate` to create the event table.

## A first stream

Send HTML to a topic:

```python
from django_pg_sse import broadcast

html = '<ul id="news" hx-swap-oob="beforeend"><li id="news-7">Hi</li></ul>'
broadcast("public:news", html)
```

A page opens one stream for all its topics:

```html+django
{% load pg_sse %}
<head>
  {% sse_scripts %}
</head>
<ul id="news"></ul>
<div {% sse_attrs "public:news" user=True %}></div>
```

The page needs htmx 4 and its `hx-sse` extension.
htmx swaps each message. Elements with `hx-swap-oob` or `<hx-partial>` update the page anywhere.
The default policy opens `public:` topics to everyone, and `user:<pk>` and `notify:<pk>` to that user.
Other kinds, such as `room:`, need a policy of their own; see [Who may read a topic](access.md).

## The template tag

`sse_attrs` renders `hx-sse:connect` with the stream URL and the encoded topics.
Add any other attribute to the element yourself. Without a topic it renders nothing.
It also renders `data-pg-sse` and `hx-status:2xx`, `hx-status:4xx` and `hx-status:5xx` with `swap:none`.
htmx would otherwise swap an answer to the first connect that is no stream into the element.
Such answers include a refused topic, a login page, a proxy's 502 page and Django's debug page under `runserver`.
With `htmx.config.implicitInheritance = true`, elements inside inherit these attributes.
Their successful answers then no longer swap, so keep htmx elements out of the stream element.

`sse_scripts` loads `django_pg_sse/stream.js`. It retries a first connect that failed with a network error or a 5xx.
htmx reconnects a stream that was open, but not one whose first connect failed, such as during a deploy.
The retries use the reconnect options of `htmx.config.sse` and of the element's `hx-config` JSON.
A 4xx or a page that is no stream gets no retry.

- `user=True` adds `user:<pk>` for a logged-in user.
- `notifications=True` adds `notify:<pk>` for a logged-in user; see [Browser notifications](notifications.md).
- `persistent=True` keeps the stream of a hidden tab open; see [Replay](replay.md#hidden-tabs).
- `config` passes further options of htmx's `sse` config, such as `{"reconnectDelay": 1000}`.

`user=True` and `notifications=True` need a template rendered with a request.
Without the tag, for example in Jinja, build the attribute from the stream URL:

```html
<div hx-sse:connect="/events/?topic=public%3Anews&amp;topic=user%3A7" data-pg-sse
     hx-status:2xx="swap:none" hx-status:4xx="swap:none" hx-status:5xx="swap:none"></div>
```

## Next steps

- [Sending events](sending.md): escaping, duplicates, async code and JSON
- [Who may read a topic](access.md): the policy and `close_streams()`
- [Replay](replay.md): what a reconnecting browser receives
- [Deployment](deployment.md): ASGI server, connections, proxies and pruning
