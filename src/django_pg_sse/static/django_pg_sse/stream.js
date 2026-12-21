// Retries the first connect of a stream that sse_attrs renders.
// htmx's sse extension reconnects a stream once it is open. A first connect that fails, such as
// during a deploy's restart, gets no retry, and the page receives nothing until it reloads.
(() => {
  // A second copy of the script would schedule a second retry.
  if (window.pgSseStream) return;
  window.pgSseStream = true;

  // The defaults of htmx 4.0.2's sse extension; htmx.config.sse and the element's hx-config JSON override them.
  const DEFAULTS = {
    reconnect: true,
    reconnectDelay: 500,
    reconnectMaxDelay: 60000,
    reconnectMaxAttempts: Infinity,
    reconnectJitter: 0.3,
  };
  const attempts = new WeakMap();
  const pending = new WeakSet();
  // The extension replaces an element's stream with each connect, so two connects open two streams.
  const inFlight = new WeakSet();

  const marked = (element) => element?.hasAttribute?.("data-pg-sse") && element.hasAttribute("hx-sse:connect");

  document.addEventListener("htmx:before:request", (event) => {
    const element = event.detail?.ctx?.sourceElement;
    if (marked(element)) inFlight.add(element);
  });

  const config = (element) => {
    let own = {};
    try {
      own = JSON.parse(element.getAttribute("hx-config") || "{}").sse || {};
    } catch {}
    return { ...DEFAULTS, connectTimeout: htmx.config.defaultTimeout, ...htmx.config.sse, ...own };
  };

  const interval = (value) => htmx.parseInterval(value) ?? value;

  // A network error or a timeout leaves no response. A 4xx or a page that is no stream lasts.
  const passing = (ctx) => ctx.response === undefined || ctx.response.status >= 500;

  const delay = (settings, attempt) => {
    const base = Math.min(interval(settings.reconnectDelay) * 2 ** attempt, interval(settings.reconnectMaxDelay));
    const jitter = base * settings.reconnectJitter;
    return Math.max(0, base + (Math.random() * 2 - 1) * jitter);
  };

  // Firefox and WebKit cancel an open stream's fetch when a navigation starts, before pagehide.
  // The extension reports that as htmx:sse:error and logs it; an aborted stream it ends silently.
  // The longer delay keeps its reconnect from failing during unload.
  // A page that stays, such as after a download link, reconnects with Last-Event-ID.
  // This relies on the extension's connection object of htmx 4.0.2: reader, config, abortController.
  const UNLOAD_RECONNECT_DELAY = 3000;
  const saved = new WeakMap();

  window.addEventListener("beforeunload", () => {
    for (const element of document.querySelectorAll("[data-pg-sse]")) {
      const connection = element._htmx?.sse;
      // Without a reader the extension waits or fetches; aborting that fetch ends the stream for good.
      if (!connection?.reader || !connection.abortController || saved.has(connection)) continue;
      const { reconnectDelay, reconnectJitter } = connection.config;
      saved.set(connection, { reconnectDelay, reconnectJitter });
      Object.assign(connection.config, { reconnectDelay: UNLOAD_RECONNECT_DELAY, reconnectJitter: 0 });
      connection.abortController.abort();
    }
  });

  // The extension computes the delay before this event, so only one reconnect waits longer.
  document.addEventListener("htmx:sse:before:connection", (event) => {
    const connection = event.detail?.connection;
    const original = saved.get(connection);
    if (!original) return;
    Object.assign(connection.config, original);
    saved.delete(connection);
  });

  document.addEventListener("htmx:finally:request", (event) => {
    const ctx = event.detail?.ctx;
    const element = ctx?.sourceElement;
    if (!marked(element)) return;
    inFlight.delete(element);
    // The extension keeps an open stream here and reconnects it itself.
    if (element._htmx?.sse) {
      attempts.delete(element);
      return;
    }
    if (!passing(ctx) || pending.has(element)) return;
    const settings = config(element);
    const attempt = attempts.get(element) ?? 0;
    if (!settings.reconnect || attempt >= settings.reconnectMaxAttempts) return;
    attempts.set(element, attempt + 1);
    pending.add(element);
    setTimeout(() => {
      pending.delete(element);
      // A connect in flight retries itself if it fails.
      if (!element.isConnected || element._htmx?.sse || inFlight.has(element)) return;
      htmx.ajax("GET", element.getAttribute("hx-sse:connect"), { source: element, timeout: settings.connectTimeout });
    }, delay(settings, attempt));
  });
})();
