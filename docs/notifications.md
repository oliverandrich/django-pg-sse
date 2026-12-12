# Browser notifications

`notify()` sends a notification to the streams of a user.
The page shows it with the browser's Notification API.
Async code awaits `anotify()`.

```python
from django_pg_sse import notify

notify(user, "New message", body="Ada wrote", url="/chat/1/")
```

The event is named `notification` and carries JSON on the topic `notify:<pk>`.
`notification_topic(user)` returns that topic. The default policy opens it to that user alone.
The JSON holds `id`, `title` and `tag`, plus `body`, `url`, `icon` and `data` when set.
`tag` defaults to `id`. A notification replaces an earlier one with the same tag.
An explicit tag is also the `latest` key, so a replay skips the replaced notifications.
Reuse a tag only for a notification that replaces the earlier one; a replay drops the earlier one's content.
A replay skips a notification after `max_age` seconds, five minutes by default.
`data` carries further JSON for a script of your own; `notifications.js` ignores it.

The template tags add the topic to the page's stream and load the script that shows notifications:

```html+django
{% load pg_sse %}
<head>
  {% sse_notifications_script %}
</head>
<body>
  <button data-pg-sse-enable-notifications hidden>Enable notifications</button>
  <div {% sse_attrs "public:news" notifications=True persistent=True %}></div>
</body>
```

`notifications=True` adds `notify:<pk>` for a logged-in user. A `CAN_SUBSCRIBE` of your own must allow it,
or the view refuses the whole stream.
`persistent=True` sets `pauseOnBackground: false`, so a hidden tab keeps its stream open.
[The template tag](getting-started.md#the-template-tag) lists the other options.
Without the tag, the element above reads:

```html
<div hx-sse:connect="/events/?topic=public%3Anews&amp;topic=notify%3A7"
     hx-config="{&quot;sse&quot;: {&quot;pauseOnBackground&quot;: false}}"></div>
```

`sse_notifications_script` loads `django_pg_sse/notifications.js`. The script listens for the DOM
event that htmx dispatches for each `notification` event.
An element with `data-pg-sse-enable-notifications` asks for permission on click and hides once decided.
A click on a notification opens its `url`, if the URL belongs to the site.
The tabs of a site share the ids of shown notifications in `localStorage`, so a replay shows none twice.

With `persistent=True`, a hidden tab receives every event of the stream, not only notifications.
A page whose other topics should pause can open a second stream for `notify:<pk>` alone.
Over HTTP/1.1 that costs one of about six connections per origin, so serve it over HTTP/2.
Every open tab receives the event. The shared tag makes the browser show one notification.
The Notification API needs HTTPS or `localhost`.

A notification arrives only while a tab of the site is open.
A closed tab needs Web Push with a service worker, which this package does not provide.
Chrome on Android refuses `new Notification()`. The script then uses a service worker the page registered.
Its `notificationclick` handler finds the URL in `event.notification.data.url`.
Stored events are pruned after `PG_SSE["RETENTION_HOURS"]`, so they are no inbox.
Keep notifications a user must not miss in a model of your own.
