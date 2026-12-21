# Getting started

## Requirements

- Python 3.12 or newer, Django 5.2 or newer
- PostgreSQL 15 to 19 and psycopg 3.3.9 or newer.
- Middleware that sets `request.user`, such as `AuthenticationMiddleware`; the check `pg_sse.W001` warns without it.
  A session is optional: without one, `close_streams(session=...)` reaches no stream.
- An ASGI server such as granian, uvicorn or daphne, also during development.
  Django's `runserver` serves WSGI, where the stream view answers with a 500.
  With `daphne` in `INSTALLED_APPS` and `ASGI_APPLICATION` set, `runserver` serves ASGI instead.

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

## The template tags

### sse_attrs

`sse_attrs` renders `hx-sse:connect` with the stream URL and the encoded topics.
Add any other attribute to the element yourself. Without a topic it renders nothing.

- `user=True` adds `user:<pk>` for a logged-in user.
- `notifications=True` adds `notify:<pk>` for a logged-in user; see [Browser notifications](notifications.md).
- `persistent=True` keeps the stream of a hidden tab open; see [Replay](replay.md#hidden-tabs).
- `config` passes further options of htmx's `sse` config, such as `{"reconnectDelay": 1000}`.

`user=True` and `notifications=True` need a template rendered with a request.

The first connect can get an answer that is no stream, such as a login page or a proxy's 502 page.
The tag keeps htmx from swapping such an answer into the element.
[The first connect](deployment.md#the-first-connect) describes the attributes.

### sse_scripts

`sse_scripts` loads `django_pg_sse/stream.js`, deferred.
htmx retries a stream that was open, but not a first connect that failed, such as during a deploy.
`stream.js` retries that connect after a network error or a 5xx.
It also closes open streams when the page unloads, so Firefox and Safari log no `htmx:sse:error`.
`notifications="system"` or `"page"` also loads `notifications.js`; see [Browser notifications](notifications.md).

### Without the tags

In Jinja, for example, build the attributes from the stream URL and load the scripts yourself.
`data-mode="page"` on the script of `notifications.js` selects page mode; without it, system mode applies.

```html
<script src="/static/django_pg_sse/stream.js" defer></script>
<script src="/static/django_pg_sse/notifications.js" data-mode="page" defer></script>
<div hx-sse:connect="/events/?topic=public%3Anews&amp;topic=user%3A7" data-pg-sse
     hx-status:2xx="swap:none" hx-status:4xx="swap:none" hx-status:5xx="swap:none"></div>
```

## Next steps

- [Sending events](sending.md): escaping, sync and async views, JSON, reserved names and duplicates
- [Who may read a topic](access.md): the policy and `close_streams()`
- [Replay](replay.md): what a reconnecting browser receives
- [Deployment](deployment.md): ASGI server, connections, proxies and pruning
