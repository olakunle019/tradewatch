const SWV = 'sw4';
self.addEventListener('install', () => self.skipWaiting());
self.addEventListener('activate', e => e.waitUntil(self.clients.claim()));
self.addEventListener('message', e => {
  if (e.data && e.data.type === 'ver' && e.source) e.source.postMessage({ type: 'ver', v: SWV });
});

self.addEventListener('push', e => {
  let d = {};
  try { d = e.data ? e.data.json() : {}; } catch (x) { d = { body: e.data ? e.data.text() : '' }; }
  e.waitUntil((async () => {
    const shown = self.registration.showNotification(d.title || 'Tradewatch', {
      body: d.body || 'Price alert',
      tag: (d.tag || 'tw-alert') + '|' + Date.now(),
      data: { url: d.url || './', sym: d.sym || '' }
    });
    try {
      const c = await caches.open('tw-nav');
      await c.put('/tradewatch/tw-push', new Response(JSON.stringify({ tag: d.tag || '', t: Date.now() })));
    } catch (x) {}
    await shown;
  })());
});

self.addEventListener('notificationclick', e => {
  e.notification.close();
  const data = e.notification.data || {};
  const tag = String(e.notification.tag || '');
  const sym = data.sym || tag.split('|')[0];
  const url = new URL('./' + (sym ? '?pair=' + encodeURIComponent(sym) : ''), self.registration.scope).href;
  e.waitUntil((async () => {
    try {
      const c = await caches.open('tw-nav');
      await c.put('/tradewatch/tw-log', new Response(JSON.stringify({ tag: tag, sym: sym, t: Date.now() })));
      if (sym) await c.put('/tradewatch/tw-pair', new Response(JSON.stringify({ sym: sym, t: Date.now() })));
    } catch (x) {}
    const cs = await self.clients.matchAll({ type: 'window', includeUncontrolled: true });
    const w = cs[0];
    if (!w) return self.clients.openWindow(url);
    if (sym) w.postMessage({ type: 'open-pair', sym: sym });
    try { return await w.focus(); } catch (x) { return self.clients.openWindow(url); }
  })());
});
