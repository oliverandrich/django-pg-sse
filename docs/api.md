# API reference

## Sending events

::: django_pg_sse.broadcast

::: django_pg_sse.broadcast_json

::: django_pg_sse.close_streams

::: django_pg_sse.abroadcast

::: django_pg_sse.abroadcast_json

::: django_pg_sse.aclose_streams

## Render position

::: django_pg_sse.stream_position

::: django_pg_sse.astream_position

::: django_pg_sse.middleware.StreamPositionMiddleware

## Browser notifications

::: django_pg_sse.notify

::: django_pg_sse.anotify

::: django_pg_sse.notification_topic

## Template tags

Load them with `{% load pg_sse %}`.

::: django_pg_sse.templatetags.pg_sse.sse_attrs

::: django_pg_sse.templatetags.pg_sse.sse_scripts

::: django_pg_sse.templatetags.pg_sse.sse_notifications_script

## Who may read a topic

::: django_pg_sse.permissions.can_subscribe

## Signals

::: django_pg_sse.signals.stream_opened

::: django_pg_sse.signals.stream_closed

::: django_pg_sse.signals.StreamInfo

## Presence

::: django_pg_sse.presence.Presence

::: django_pg_sse.presence.tracker.present

::: django_pg_sse.presence.tracker.apresent

::: django_pg_sse.presence.tracker.abroadcast_present

::: django_pg_sse.presence.presence_changed

::: django_pg_sse.presence.user_identity

## Settings

[Settings](settings.md) lists every `PG_SSE` key with its default, and the fixed values.

## System checks

::: django_pg_sse.checks.check_postgresql

::: django_pg_sse.checks.check_stream_connections

::: django_pg_sse.checks.check_retention_hours

::: django_pg_sse.checks.check_query_timeout

::: django_pg_sse.checks.check_hub_database

::: django_pg_sse.checks.check_middleware

::: django_pg_sse.checks.check_connection_pool

::: django_pg_sse.presence.checks.check_presence_topics

::: django_pg_sse.presence.checks.check_presence_identity

## Management command

`manage.py prune_stream_events [--hours N]` deletes events older than the retention.
`--hours` overrides `PG_SSE["RETENTION_HOURS"]` and must be a positive integer.
