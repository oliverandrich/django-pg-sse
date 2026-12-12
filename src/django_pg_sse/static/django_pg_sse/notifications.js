// Shows the "notification" events of django-pg-sse with the browser's Notification API.
// htmx dispatches each named SSE event as a DOM event that bubbles up to the document.
(() => {
  if (!("Notification" in window)) return;

  // Browsers ask for permission only after a click, so a button of the page asks.
  const showButtons = () => {
    for (const button of document.querySelectorAll("[data-pg-sse-enable-notifications]")) {
      button.hidden = Notification.permission !== "default";
    }
  };
  document.addEventListener("click", async (event) => {
    if (!event.target.closest("[data-pg-sse-enable-notifications]")) return;
    await Notification.requestPermission();
    showButtons();
  });
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", showButtons);
  else showButtons();

  // The tabs of a site share localStorage. A paused tab replays what another tab already showed.
  // Without storage, such as in some private windows, the tag still merges open duplicates.
  const SHOWN = "pg-sse:shown-notifications";
  const shownIds = () => {
    try {
      return JSON.parse(localStorage.getItem(SHOWN) ?? "[]");
    } catch {
      return [];
    }
  };
  const remember = (id) => {
    try {
      localStorage.setItem(SHOWN, JSON.stringify([...shownIds(), id].slice(-100)));
    } catch {}
  };

  const open = (url) => {
    window.focus();
    // Only a URL of this site: a javascript: URL would run script on click.
    const target = url && new URL(url, location.href);
    if (target && target.origin === location.origin) location.assign(target);
  };

  document.addEventListener("notification", (event) => {
    if (Notification.permission !== "granted") return;
    const n = JSON.parse(event.detail.data);
    if (shownIds().includes(n.id)) return;
    const options = { body: n.body, icon: n.icon, tag: n.tag, data: { url: n.url } };
    try {
      new Notification(n.title, options).addEventListener("click", () => open(n.url));
      remember(n.id);
    } catch {
      // Chrome on Android shows notifications only through a service worker of the page.
      // Its notificationclick handler finds the URL in event.notification.data.url.
      navigator.serviceWorker
        ?.getRegistration()
        .then(async (registration) => {
          if (!registration) return;
          await registration.showNotification(n.title, options);
          remember(n.id);
        })
        .catch(() => {});
    }
  });
})();
