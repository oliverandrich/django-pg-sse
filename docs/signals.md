# Signals

The signals report each stream as it opens and ends, for metrics, logs or state of your own.
The [presence](presence.md) app builds on them.

`django_pg_sse.signals` sends `stream_opened` when a stream's subscription is in place.
It sends `stream_closed` when that stream ends, also after a disconnect during `stream_opened`.
A process that is killed sends no `stream_closed`.
Both signals pass `sender=StreamInfo` and a `stream` argument, a `StreamInfo` with these fields:

- `id`: a new random id for each connection
- `user_pk`: the user's primary key as a string, or `None` for an anonymous stream
- `session`: the SHA-256 digest of the session key, or `None` for an anonymous stream
- `topics`: the topics of the stream
- `request`: the request that opened the stream; read its session and user in sync code

```python
from django.dispatch import receiver
from django_pg_sse.signals import stream_opened


@receiver(stream_opened)
def count_stream(sender, stream, **kwargs):
    metrics.increment("sse.streams", tags={"user": stream.user_pk is not None})
```

The stream waits for its receivers, so keep them short.
A receiver that raises is logged to `django.dispatch`, and the stream goes on.
