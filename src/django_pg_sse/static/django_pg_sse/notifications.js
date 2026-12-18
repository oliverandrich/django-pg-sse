// Shows the "notification" events of django-pg-sse.
// htmx dispatches each named SSE event as a DOM event that bubbles up to the document.
// System mode shows each notification with the browser's Notification API.
// Page mode, data-mode="page" on the script tag, lets a visible tab show it in the page.
(() => {
  const PAGE = document.currentScript?.dataset.mode === "page";
  const supported = "Notification" in window;
  if (!PAGE && !supported) return;

  // A hidden tab waits, so a focused or visible tab that received the same event wins.
  const VISIBLE_DELAY = 100;
  const HIDDEN_DELAY = 500;
  // An event of a release before 0.7.0 carries no max_age; this is notify()'s default.
  const MAX_AGE = 300;
  const LOCK = "pg-sse:notifications";

  // Browsers ask for permission only after a click, so a button of the page asks.
  if (supported) {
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
  }

  // Releases before 0.7.0 kept the last 100 shown ids here.
  try {
    localStorage.removeItem("pg-sse:shown-notifications");
  } catch {}

  // The tabs of a site share the ids of shown notifications in IndexedDB, which a service worker
  // can also read. Each id stays until its max_age ends, as long as a replay can deliver it.
  // Without IndexedDB each tab keeps its own ids in memory, and the tag still merges system notifications.
  const memory = new Map();
  // decide() waits for the database under the shared lock. An open that never settles, as in
  // some Safari versions or a blocked upgrade, would otherwise stop every tab of the site.
  const OPEN_TIMEOUT = 1000;
  const database = new Promise((resolve) => {
    setTimeout(() => resolve(null), OPEN_TIMEOUT);
    try {
      const request = indexedDB.open("pg-sse", 1);
      request.onupgradeneeded = () => request.result.createObjectStore("shown");
      request.onsuccess = () => {
        // A later release that upgrades the database must not wait for this tab.
        request.result.onversionchange = () => request.result.close();
        resolve(request.result);
      };
      request.onerror = request.onblocked = () => resolve(null);
    } catch {
      resolve(null);
    }
  });
  const inStore = async (mode, operation) => {
    const db = await database;
    if (!db) return undefined;
    return new Promise((resolve) => {
      try {
        const transaction = db.transaction("shown", mode);
        const request = operation(transaction.objectStore("shown"));
        transaction.oncomplete = () => resolve(request.result);
        transaction.onerror = transaction.onabort = () => resolve(undefined);
      } catch {
        resolve(undefined);
      }
    });
  };
  const wasShown = async (id) => ((await inStore("readonly", (store) => store.get(id))) ?? memory.get(id)) > Date.now();
  const remember = async (id, expires) => {
    // put() yields the key; undefined means the store failed.
    if ((await inStore("readwrite", (store) => store.put(expires, id))) === undefined) memory.set(id, expires);
  };
  inStore("readwrite", (store) => {
    const cursor = store.openCursor();
    cursor.onsuccess = () => {
      if (!cursor.result) return;
      if (cursor.result.value <= Date.now()) cursor.result.delete();
      cursor.result.continue();
    };
    return cursor;
  });

  // One tab at a time checks and records an id, so two tabs never both show it.
  // Without Web Locks two tabs can both pass the check.
  const exclusively = (task) => (navigator.locks ? navigator.locks.request(LOCK, task) : task());

  const open = (url) => {
    window.focus();
    // Only a URL of this site: a javascript: URL would run script on click.
    const target = url && new URL(url, location.href);
    if (target && target.origin === location.origin) location.assign(target);
  };

  const showSystem = async (n) => {
    if (!supported || Notification.permission !== "granted") return false;
    const options = { body: n.body, icon: n.icon, tag: n.tag, data: { url: n.url } };
    try {
      new Notification(n.title, options).addEventListener("click", () => open(n.url));
      return true;
    } catch {
      // Chrome on Android shows notifications only through a service worker of the page.
      // Its notificationclick handler finds the URL in event.notification.data.url.
      try {
        const registration = await navigator.serviceWorker?.getRegistration();
        if (!registration) return false;
        await registration.showNotification(n.title, options);
        return true;
      } catch {
        return false;
      }
    }
  };

  // The page claims a notification with preventDefault(); dispatchEvent() then returns false.
  const showInPage = (n) => !document.dispatchEvent(new CustomEvent("pg-sse:notification", { cancelable: true, detail: n }));

  const visible = () => document.visibilityState === "visible";
  // Notifications this tab received and nobody showed yet, by id.
  const pending = new Map();

  const decide = (id) =>
    exclusively(async () => {
      const entry = pending.get(id);
      if (!entry) return;
      if (entry.expires <= Date.now() || (await wasShown(id))) {
        pending.delete(id);
        return;
      }
      const done = (PAGE && visible() && showInPage(entry.n)) || (await showSystem(entry.n));
      if (done) await remember(id, entry.expires);
      // System mode keeps nothing for later, as before 0.7.0.
      if (done || !PAGE) pending.delete(id);
    });

  const schedule = (id) => {
    const delay = !PAGE || document.hasFocus() ? 0 : visible() ? VISIBLE_DELAY : HIDDEN_DELAY;
    setTimeout(() => decide(id), delay);
  };

  document.addEventListener("notification", (event) => {
    // System mode shows nothing without permission, as before 0.7.0.
    if (!PAGE && Notification.permission !== "granted") return;
    const n = JSON.parse(event.detail.data);
    if (pending.has(n.id)) return;
    pending.set(n.id, { n, expires: Date.now() + (n.max_age ?? MAX_AGE) * 1000 });
    schedule(n.id);
  });

  // A tab that becomes visible shows what no tab could show while all were hidden.
  document.addEventListener("visibilitychange", () => {
    if (visible()) for (const id of pending.keys()) schedule(id);
  });
})();
