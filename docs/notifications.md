# Browser notifications

`notify()` sends a notification to the streams of a user.
The page shows it with the browser's Notification API or in the page itself.
Async code awaits `anotify()`.

```python
from django_pg_sse import notify

notify(user, "New message", body="Ada wrote", url="/chat/1/")
```

The event is named `notification` and carries JSON on the topic `notify:<pk>`.
`notification_topic(user)` returns that topic. The default policy opens it to that user alone.
The JSON holds `id`, `title`, `tag` and `max_age`, plus `body`, `url`, `icon` and `data` when set.
`tag` defaults to `id`. A notification replaces an earlier one with the same tag.
An explicit tag is also the `latest` key, so a replay skips the replaced notifications.
Reuse a tag only for a notification that replaces the earlier one; a replay drops the earlier one's content.
A replay skips a notification after `max_age` seconds, five minutes by default.
`data` carries further JSON for a script of your own; `notifications.js` ignores it.

The template tags add the topic to the page's stream and load the script that shows notifications:

```html+django
{% load pg_sse %}
<head>
  {% sse_scripts notifications="system" %}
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
<div hx-sse:connect="/events/?topic=public%3Anews&amp;topic=notify%3A7" data-pg-sse
     hx-status:2xx="swap:none" hx-status:4xx="swap:none" hx-status:5xx="swap:none"
     hx-config="{&quot;sse&quot;: {&quot;pauseOnBackground&quot;: false}}"></div>
```

`sse_scripts notifications="system"` loads `django_pg_sse/notifications.js` besides `stream.js`.
`sse_notifications_script`, which loads only `notifications.js`, is deprecated and goes in 0.10.0.
The script listens for the DOM event that htmx dispatches for each `notification` event.
An element with `data-pg-sse-enable-notifications` asks for permission on click and hides once decided.
The script shows a notification in one of two modes.

## System mode

System mode is the default. Every notification goes to the Notification API.
The operating system shows it, also while the user looks at the page.
Without permission, nothing is shown.
A click on a notification opens its `url`, if the URL belongs to the site.

System mode suits notifications about work in the background, such as a message from another user.

## Page mode

Page mode shows a notification in the page while the user looks at it:

```html+django
{% sse_scripts notifications="page" %}
```

A visible tab dispatches the DOM event `pg-sse:notification` on the document.
The page renders its own toast and claims the notification with `event.preventDefault()`.
A hidden tab shows the notification with the Notification API, if the user granted permission.
Without permission, the tabs keep it until one becomes visible or its `max_age` ends.

The package renders no markup. `event.detail` holds the notification's JSON, with `tag` and `data`.
A listener of the page could read:

```html
<div id="toasts" aria-live="polite"></div>
<script>
  document.addEventListener("pg-sse:notification", (event) => {
    const n = event.detail;
    // A newer notification with the same tag replaces the earlier toast.
    document.getElementById(`toast-${n.tag}`)?.remove();
    const toast = document.createElement("div");
    toast.id = `toast-${n.tag}`;
    toast.textContent = n.body ? `${n.title}: ${n.body}` : n.title;
    document.getElementById("toasts").append(toast);
    event.preventDefault();
  });
</script>
```

The fields are text. Set them with `textContent`, not `innerHTML`, so a title cannot inject markup.
A link from `url` should check that the URL belongs to the site, as the script does for a click.
The listener must call `preventDefault()` before it returns.
A notification that no listener claims goes to the Notification API, if the user granted permission.
Otherwise nobody shows it, and the tab tries again when it becomes visible again.
Page mode also works in a browser without the Notification API.

Page mode suits feedback on the user's own action, such as "Import finished" after a click.
It also reaches users who never grant permission.
`broadcast()` refuses the event name `pg-sse:notification`, so a stream cannot dispatch a forged one.

## One notification per browser

With IndexedDB and Web Locks, each notification is shown once per browser profile and site.
That holds whatever the number of open tabs. Without them, two tabs can both show one notification.
Shown means rendered as a toast or as a system notification. Dismissing does not matter.

In page mode, the tab with focus shows it at once.
A visible tab without focus waits 100 milliseconds, a hidden tab 500 milliseconds.
So a focused tab wins over a visible one, and a visible one over a hidden one.
The order rests on these delays. A visible tab that receives the event over 500 milliseconds
after a hidden one comes second, and the hidden tab shows a system notification.
In system mode, any tab shows it at once.

The tabs record the ids of shown notifications in IndexedDB under a Web Lock.
So two tabs never both show one notification, even when both receive it at the same moment.
Each id stays until the notification's `max_age` ends, as long as a replay can deliver it.
A replay after a reconnect therefore never shows a notification a second time.
The key is the id, not the tag. A newer notification with the same tag is shown and replaces the earlier one.

Without IndexedDB, each tab keeps its own ids. The tag still merges system notifications.
Without Web Locks, two tabs that receive a notification at the same moment can both show it.
Releases before 0.7.0 kept the last 100 ids in `localStorage`; the script removes that key.

## Hidden tabs and closed tabs

With `persistent=True`, a hidden tab receives every event of the stream, not only notifications.
A page whose other topics should pause can open a second stream for `notify:<pk>` alone.
Over HTTP/1.1 that costs one of about six connections per origin, so serve it over HTTP/2.
Without `persistent=True`, a hidden tab receives a notification by replay once it becomes visible.

The Notification API and Web Locks need HTTPS or `localhost`.
A notification arrives only while a tab of the site is open.
A closed tab needs Web Push with a service worker, which this package does not provide.
Chrome on Android refuses `new Notification()`. The script then uses a service worker the page registered.
Its `notificationclick` handler finds the URL in `event.notification.data.url`.
Stored events are pruned after `PG_SSE["RETENTION_HOURS"]`, so they are no inbox.
Keep notifications a user must not miss in a model of your own.
