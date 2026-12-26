const $ = id => document.getElementById(id);
const WS_URL = 'wss://api.derivws.com/trading/v1/options/ws/public';
const FALLBACK = [
  'R_10','R_25','R_50','R_75','R_100','1HZ10V','1HZ25V','1HZ50V','1HZ75V','1HZ100V',
  'BOOM300N','BOOM500','BOOM1000','CRASH300N','CRASH500','CRASH1000',
  'JD10','JD25','JD50','JD75','JD100','stpRNG',
  'frxEURUSD','frxGBPUSD','frxUSDJPY','frxAUDUSD','frxUSDCAD','frxUSDCHF','frxNZDUSD','frxEURGBP','frxEURJPY','frxGBPJPY',
  'frxXAUUSD','frxXAGUSD','cryBTCUSD','cryETHUSD'
];
const GROUPS = ['Synthetic', 'Forex', 'Metals', 'Crypto'];
const METALS = { XAU: 'Gold', XAG: 'Silver', XPD: 'Palladium', XPT: 'Platinum' };
const TFS = { '1m': 60, '5m': 300, '15m': 900, '1h': 3600, '4h': 14400, '1d': 86400 };

function groupOf(sym, market) {
  if (/^frx(XAU|XAG|XPD|XPT)/.test(sym) || market === 'commodities') return 'Metals';
  if (/^frx/.test(sym) || market === 'forex') return 'Forex';
  if (/^cry/.test(sym) || market === 'cryptocurrency') return 'Crypto';
  if (market === 'synthetic_index' || /^(R_|1HZ|BOOM|CRASH|JD|stpRNG)/.test(sym)) return 'Synthetic';
  return null;
}
function nice(s) {
  let m;
  if ((m = s.match(/^R_(\d+)$/))) return 'Volatility ' + m[1] + ' Index';
  if ((m = s.match(/^1HZ(\d+)V$/))) return 'Volatility ' + m[1] + ' (1s) Index';
  if ((m = s.match(/^(BOOM|CRASH)(\d+)N?$/))) return (m[1] === 'BOOM' ? 'Boom ' : 'Crash ') + m[2] + ' Index';
  if ((m = s.match(/^JD(\d+)$/))) return 'Jump ' + m[1] + ' Index';
  if (/^stpRNG/.test(s)) return 'Step Index';
  if ((m = s.match(/^frx([A-Z]{3})([A-Z]{3})$/))) return METALS[m[1]] ? METALS[m[1]] + ' (' + m[1] + '/' + m[2] + ')' : m[1] + '/' + m[2];
  if ((m = s.match(/^cry([A-Z]{3,5})([A-Z]{3})$/))) return m[1] + '/' + m[2];
  return s;
}
const store = {
  get(k, d) { try { return localStorage.getItem(k) || d; } catch (e) { return d; } },
  set(k, v) { try { localStorage.setItem(k, v); } catch (e) {} }
};

let ws, all = [], cur = store.get('sym', 'R_100'), gran = +store.get('gran', 60), prec = 2;
let subId = null, retries = 0, attempt = 0, lastMsg = Date.now(), connStart = Date.now();
let reqTimer, reconTimer, gotCandles = false, count = 0, lastTime = 0;

const chart = LightweightCharts.createChart($('chart'), {
  layout: { background: { color: '#0E1420' }, textColor: '#8593AB' },
  grid: { vertLines: { color: '#1A2336' }, horzLines: { color: '#1A2336' } },
  timeScale: { timeVisible: true, secondsVisible: false, borderColor: '#26324A' },
  rightPriceScale: { borderColor: '#26324A' }
});
const series = chart.addCandlestickSeries({
  upColor: '#2EC4A0', downColor: '#F2644F', borderVisible: false,
  wickUpColor: '#2EC4A0', wickDownColor: '#F2644F'
});
new ResizeObserver(() => {
  const r = $('chart').getBoundingClientRect();
  chart.applyOptions({ width: r.width, height: r.height });
}).observe($('chart'));

function decimals(v) {
  const s = String(v), i = s.indexOf('.');
  return i < 0 ? 0 : s.length - i - 1;
}
function setPrec(p) {
  prec = p;
  series.applyOptions({ priceFormat: { type: 'price', precision: p, minMove: Number(Math.pow(10, -p).toFixed(p)) } });
}
function fitView() {
  if (!count) return;
  const w = $('chart').clientWidth || 360;
  const bars = Math.min(count, Math.max(40, Math.min(150, Math.round(w / 7))));
  chart.priceScale('right').applyOptions({ autoScale: true });
  chart.timeScale().setVisibleLogicalRange({ from: count - bars, to: count + 4 });
}
function setStatus(t, bad) {
  $('status').textContent = t;
  $('status').className = bad ? 'bad' : '';
}
function send(o) {
  if (ws && ws.readyState === 1) ws.send(JSON.stringify(o));
}

function connect() {
  clearTimeout(reconTimer);
  if (ws) {
    ws.onopen = ws.onclose = ws.onmessage = ws.onerror = null;
    try { ws.close(); } catch (e) {}
  }
  setStatus(attempt ? 'Reconnecting (try ' + attempt + ')…' : 'Connecting…', attempt > 0);
  connStart = Date.now();
  const sock = new WebSocket(WS_URL);
  ws = sock;
  sock.onopen = () => {
    attempt = 0; lastMsg = Date.now(); subId = null;
    setStatus('Live');
    if (all.length) subscribe();
    else {
      send({ active_symbols: 'brief' });
      setTimeout(() => { if (!all.length) loadSymbols([]); }, 4000);
    }
  };
  sock.onclose = () => { if (sock === ws) scheduleReconnect(); };
  sock.onerror = () => { try { sock.close(); } catch (e) {} };
  sock.onmessage = e => {
    lastMsg = Date.now();
    let d;
    try { d = JSON.parse(e.data); } catch (err) { return; }
    if (d.error) {
      const q = d.echo_req || {};
      if (q.active_symbols && !all.length) loadSymbols([]);
      else if (q.ticks_history) {
        if (q.ticks_history !== cur || q.granularity !== gran) return;
        clearTimeout(reqTimer);
        setStatus(nice(cur) + ': ' + d.error.message + (retries < 3 ? ' - retrying…' : ''), true);
        if (retries++ < 3) setTimeout(subscribe, 1500);
      }
      return;
    }
    if (d.msg_type === 'active_symbols') loadSymbols(d.active_symbols);
    if (d.msg_type === 'candles') {
      const q = d.echo_req || {};
      if (q.ticks_history !== cur || q.granularity !== gran) return;
      if (d.subscription) subId = d.subscription.id;
      gotCandles = true; retries = 0; clearTimeout(reqTimer);
      setPrec(Math.min(6, Math.max(2, ...d.candles.map(c => decimals(c.close)))));
      const data = d.candles.map(c => ({ time: c.epoch, open: +c.open, high: +c.high, low: +c.low, close: +c.close }));
      series.setData(data);
      count = data.length;
      lastTime = count ? data[count - 1].time : 0;
      setStatus('Live');
      fitView();
      if (count) $('price').textContent = data[count - 1].close.toFixed(prec);
    }
    if (d.msg_type === 'ohlc') {
      const o = d.ohlc;
      if (o.symbol !== cur || +o.granularity !== gran) return;
      if (d.subscription) subId = d.subscription.id;
      const t = +o.open_time;
      if (t > lastTime) { count++; lastTime = t; }
      series.update({ time: t, open: +o.open, high: +o.high, low: +o.low, close: +o.close });
      $('price').textContent = (+o.close).toFixed(prec);
    }
  };
}

function scheduleReconnect() {
  clearTimeout(reconTimer); clearTimeout(reqTimer);
  attempt++;
  const wait = Math.min(1000 * Math.pow(2, attempt - 1), 15000);
  setStatus('Reconnecting (try ' + attempt + ')…', true);
  reconTimer = setTimeout(connect, wait);
}

function loadSymbols(list) {
  const id = x => x.underlying_symbol || x.symbol;
  let s = [];
  (list || []).forEach(x => {
    const sym = id(x), g = sym && groupOf(sym, x.market);
    if (g) s.push({ symbol: sym, group: g, display_name: x.underlying_symbol_name || x.display_name || nice(sym) });
  });
  if (!s.length) s = FALLBACK.map(k => ({ symbol: k, group: groupOf(k, ''), display_name: nice(k) }));
  all = s.sort((a, b) => GROUPS.indexOf(a.group) - GROUPS.indexOf(b.group) ||
    a.display_name.localeCompare(b.display_name, undefined, { numeric: true }));
  if (!all.some(x => x.symbol === cur) && all.length) cur = all[0].symbol;
  renderList();
  subscribe();
}

function renderList() {
  const sel = $('sym');
  sel.textContent = '';
  GROUPS.forEach(g => {
    const list = all.filter(x => x.group === g);
    if (!list.length) return;
    const og = document.createElement('optgroup');
    og.label = g;
    list.forEach(x => {
      const o = document.createElement('option');
      o.value = x.symbol;
      o.textContent = x.display_name;
      if (x.symbol === cur) o.selected = true;
      og.appendChild(o);
    });
    sel.appendChild(og);
  });
}

function subscribe() {
  clearTimeout(reqTimer);
  if (subId) { send({ forget: subId }); subId = null; }
  series.setData([]);
  count = 0; lastTime = 0; gotCandles = false;
  send({ ticks_history: cur, adjust_start_time: 1, count: 500, end: 'latest', style: 'candles', granularity: gran, subscribe: 1 });
  reqTimer = setTimeout(() => {
    if (gotCandles) return;
    setStatus('Slow connection or market closed…', true);
    if (retries++ < 2) subscribe();
    else { retries = 0; attempt = 0; connect(); }
  }, 8000);
}

function wake() {
  if (!ws || ws.readyState !== 1) { attempt = 0; connect(); }
  else subscribe();
}
document.addEventListener('visibilitychange', () => { if (!document.hidden) wake(); });
addEventListener('online', wake);
addEventListener('pageshow', e => { if (e.persisted) wake(); });

setInterval(() => {
  if (!ws) return;
  if (ws.readyState === 1) {
    send({ ping: 1 });
    if (Date.now() - lastMsg > 40000) { attempt = 0; connect(); }
  } else if (ws.readyState === 0 && Date.now() - connStart > 10000) {
    attempt = 0; connect();
  }
}, 15000);

const q = $('q');
q.setAttribute('autocomplete', 'off');
q.setAttribute('autocapitalize', 'off');
q.setAttribute('autocorrect', 'off');

let sw = $('sw');
if (!sw) {
  sw = document.createElement('div');
  sw.id = 'sw';
  q.parentNode.insertBefore(sw, q);
  sw.appendChild(q);
}
let sug = $('sug');
if (!sug) {
  sug = document.createElement('div');
  sug.id = 'sug';
  sw.appendChild(sug);
}
sug.hidden = true;

const css = document.createElement('style');
css.textContent =
  '#sw{position:relative;flex:1 1 140px;min-width:0}' +
  '#sw input{width:100%}' +
  '#sug{position:absolute;top:calc(100% + 4px);left:0;width:max(100%,240px);max-width:92vw;max-height:50vh;overflow-y:auto;background:var(--panel);border:1px solid var(--line);border-radius:8px;z-index:50;box-shadow:0 8px 24px rgba(0,0,0,.45)}' +
  '#sug[hidden]{display:none}' +
  '#sug .item{display:flex;justify-content:space-between;align-items:center;gap:12px;width:100%;padding:11px 12px;background:transparent;color:var(--text);border:0;border-bottom:1px solid var(--line);font:inherit;font-size:15px;text-align:left;cursor:pointer}' +
  '#sug .item:last-child{border-bottom:0}' +
  '#sug .item:active{background:var(--bg)}' +
  '#sug small{color:var(--mute);font-size:12px}' +
  '#sug .none{padding:12px;color:var(--mute);font-size:14px}';
document.head.appendChild(css);

let sugItems = [];
function norm(s) { return s.toLowerCase().replace(/[^a-z0-9]/g, ''); }
function findMatches(text) {
  const t = norm(text);
  const score = x => {
    const n = norm(x.display_name), s = norm(x.symbol), s2 = s.replace(/^(frx|cry)/, '');
    if (n.startsWith(t) || s.startsWith(t) || s2.startsWith(t)) return 0;
    if (n.includes(t) || s.includes(t)) return 1;
    return 2;
  };
  return all.filter(x => score(x) < 2).sort((a, b) => score(a) - score(b)).slice(0, 10);
}
function pick(sym) {
  cur = sym; store.set('sym', cur); retries = 0;
  q.value = '';
  sug.hidden = true;
  q.blur();
  renderList();
  subscribe();
}
function showSug() {
  sug.textContent = '';
  if (!norm(q.value)) { sug.hidden = true; return; }
  sugItems = findMatches(q.value);
  if (!sugItems.length) {
    const n = document.createElement('div');
    n.className = 'none';
    n.textContent = 'No match';
    sug.appendChild(n);
    sug.hidden = false;
    return;
  }
  sugItems.forEach(x => {
    const b = document.createElement('button');
    b.type = 'button';
    b.className = 'item';
    const name = document.createElement('span');
    name.textContent = x.display_name;
    const grp = document.createElement('small');
    grp.textContent = x.group;
    b.appendChild(name);
    b.appendChild(grp);
    b.onclick = () => pick(x.symbol);
    sug.appendChild(b);
  });
  sug.hidden = false;
}
q.oninput = showSug;
q.onfocus = showSug;
q.onkeydown = e => {
  if (e.key === 'Enter' && sugItems.length && !sug.hidden) { e.preventDefault(); pick(sugItems[0].symbol); }
  if (e.key === 'Escape') sug.hidden = true;
};
document.addEventListener('pointerdown', e => { if (!sw.contains(e.target)) sug.hidden = true; });

$('sym').onchange = e => { cur = e.target.value; store.set('sym', cur); retries = 0; subscribe(); };
$('fit').onclick = fitView;

Object.entries(TFS).forEach(([label, g]) => {
  const b = document.createElement('button');
  b.textContent = label;
  if (g === gran) b.className = 'on';
  b.onclick = () => {
    gran = g; store.set('gran', g); retries = 0;
    document.querySelectorAll('#tf button').forEach(x => x.classList.toggle('on', x === b));
    subscribe();
  };
  $('tf').appendChild(b);
});

connect();
(function () {
  const chartEl = $('chart');
  const ts = chart.timeScale();
  const FIB = [0, 0.236, 0.382, 0.5, 0.618, 0.786, 1];
  const COLORS = ['#E8B04A', '#2EC4A0', '#F2644F', '#6FA8FF', '#FFFFFF'];
  const TOOLS = [['cursor', 'Cursor'], ['trend', 'Trend'], ['ray', 'Ray'], ['hline', 'H-Line'], ['vline', 'V-Line'], ['rect', 'Box'], ['fib', 'Fib']];
  const ONE = { hline: 1, vline: 1 };
  let times = [], list = [], loaded = null;
  let tool = 'cursor', color = COLORS[0], sel = -1, pending = null, anchor = null;
  let phase = '', moved = false, down = null, dirty = true, lastSig = '';

  const _set = series.setData.bind(series);
  series.setData = d => { times = d.map(c => c.time); _set(d); dirty = true; };
  const _upd = series.update.bind(series);
  series.update = c => {
    if (!times.length || c.time > times[times.length - 1]) times.push(c.time);
    _upd(c);
  };

  const st = document.createElement('style');
  st.textContent =
    '#tools{display:flex;gap:6px;align-items:center;overflow-x:auto;padding:6px 12px;background:var(--panel);border-bottom:1px solid var(--line);white-space:nowrap}' +
    '#tools button{flex:none;background:transparent;color:var(--mute);border:1px solid var(--line);border-radius:6px;padding:7px 10px;font-size:14px;cursor:pointer}' +
    '#tools button.on{color:var(--bg);background:var(--accent);border-color:var(--accent);font-weight:600}' +
    '#tools button:disabled{opacity:.4}' +
    '#tools .sw{width:26px;height:26px;padding:0;border-radius:50%}' +
    '#tools .sw.on{outline:2px solid var(--text);outline-offset:2px}' +
    '#tools .gap{flex:none;width:1px;height:22px;background:var(--line)}';
  document.head.appendChild(st);

  chartEl.style.position = 'relative';
  const cv = document.createElement('canvas');
  cv.style.cssText = 'position:absolute;left:0;top:0;z-index:5;pointer-events:none;touch-action:none';
  chartEl.appendChild(cv);

  const bar = document.createElement('div');
  bar.id = 'tools';
  document.querySelector('header').after(bar);
  const btns = {};
  function mk(label, fn, cls) {
    const b = document.createElement('button');
    b.type = 'button';
    b.textContent = label;
    b.onclick = fn;
    if (cls) b.className = cls;
    bar.appendChild(b);
    return b;
  }
  function sep() {
    const s = document.createElement('span');
    s.className = 'gap';
    bar.appendChild(s);
  }
  TOOLS.forEach(t => { btns[t[0]] = mk(t[1], () => setTool(t[0])); });
  sep();
  const bUndo = mk('Undo', () => { list.pop(); sel = -1; changed(); });
  const bDel = mk('Delete', () => { if (sel >= 0) { list.splice(sel, 1); sel = -1; changed(); } });
  mk('Clear', () => {
    if (list.length && confirm('Delete all drawings on this pair?')) { list = []; sel = -1; changed(); }
  });
  sep();
  const sws = COLORS.map(c => {
    const b = mk('', () => {
      color = c;
      if (sel >= 0) { list[sel].color = c; save(); }
      dirty = true;
      refreshBar();
    }, 'sw');
    b.style.background = c;
    return b;
  });

  
  function refreshBar() {
    TOOLS.forEach(t => btns[t[0]].classList.toggle('on', t[0] === tool));
    bDel.disabled = sel < 0;
    bUndo.disabled = !list.length;
    sws.forEach((b, i) => b.classList.toggle('on', COLORS[i] === color));
  }
  function save() { if (loaded) store.set('draw_' + loaded, JSON.stringify(list)); }
  function changed() { save(); dirty = true; refreshBar(); }
  function setTool(t) {
    tool = t; pending = null; anchor = null;
    if (t !== 'cursor') sel = -1;
    cv.style.pointerEvents = t === 'cursor' ? 'none' : 'auto';
    dirty = true;
    refreshBar();
  }

  function t2l(t) {
    const n = times.length;
    if (!n) return null;
    if (t <= times[0]) return (t - times[0]) / gran;
    if (t >= times[n - 1]) return (n - 1) + (t - times[n - 1]) / gran;
    let lo = 0, hi = n - 1;
    while (hi - lo > 1) { const m = (lo + hi) >> 1; if (times[m] <= t) lo = m; else hi = m; }
    return lo + (t - times[lo]) / (times[hi] - times[lo]);
  }
  function l2t(l) {
    const n = times.length;
    if (!n) return null;
    if (l <= 0) return times[0] + l * gran;
    if (l >= n - 1) return times[n - 1] + (l - (n - 1)) * gran;
    const i = Math.floor(l);
    return times[i] + (l - i) * (times[i + 1] - times[i]);
  }
  function X(t) { const l = t2l(t); return l === null ? null : ts.logicalToCoordinate(l); }
  function Y(p) { return series.priceToCoordinate(p); }

  function area() {
    const ps = chart.priceScale('right'), W = chartEl.clientWidth, H = chartEl.clientHeight;
    return { W: W, H: H, pw: W - ((ps.width && ps.width()) || 56), ph: H - ((ts.height && ts.height()) || 28) };
  }
  function geo(d, pw, ph) {
    const P = d.pts.map(q => [X(q.t), Y(q.p)]);
    if (P.some(q => q[0] === null || q[1] === null)) return null;
    const a = P[0], b = P[1];
    switch (d.type) {
      case 'hline': return [[0, a[1], pw, a[1]]];
      case 'vline': return [[a[0], 0, a[0], ph]];
      case 'trend': return [[a[0], a[1], b[0], b[1]]];
      case 'ray': {
        const dx = b[0] - a[0], dy = b[1] - a[1], k = 6000 / (Math.hypot(dx, dy) || 1);
        return [[a[0], a[1], a[0] + dx * k, a[1] + dy * k]];
      }
      case 'rect': return [
        [a[0], a[1], b[0], a[1]], [b[0], a[1], b[0], b[1]],
        [b[0], b[1], a[0], b[1]], [a[0], b[1], a[0], a[1]]
      ];
      case 'fib': {
        const x1 = Math.min(a[0], b[0]), x2 = Math.max(a[0], b[0]), out = [];
        for (let i = 0; i < FIB.length; i++) {
          const y = Y(d.pts[1].p + (d.pts[0].p - d.pts[1].p) * FIB[i]);
          if (y === null) return null;
          out.push([x1, y, x2, y]);
        }
        return out;
      }
    }
    return null;
  }
  function dist(px, py, ax, ay, bx, by) {
    const dx = bx - ax, dy = by - ay, l2 = dx * dx + dy * dy;
    let t = l2 ? ((px - ax) * dx + (py - ay) * dy) / l2 : 0;
    t = Math.max(0, Math.min(1, t));
    return Math.hypot(px - (ax + t * dx), py - (ay + t * dy));
  }
  function hit(x, y) {
    const a = area();
    let best = -1, bd = 14;
    list.forEach((d, i) => {
      const s = geo(d, a.pw, a.ph);
      if (!s) return;
      s.forEach(q => { const k = dist(x, y, q[0], q[1], q[2], q[3]); if (k < bd) { bd = k; best = i; } });
    });
    return best;
  }

  function paint(g, d, on, pw, ph) {
    const s = geo(d, pw, ph);
    if (!s) return;
    g.strokeStyle = d.color;
    g.fillStyle = d.color;
    g.lineWidth = on ? 3 : 2;
    g.font = '11px system-ui, sans-serif';
    g.beginPath();
    s.forEach(q => { g.moveTo(q[0], q[1]); g.lineTo(q[2], q[3]); });
    g.stroke();
    if (d.type === 'rect') {
      g.globalAlpha = 0.14;
      g.fillRect(Math.min(s[0][0], s[0][2]), Math.min(s[0][1], s[2][1]), Math.abs(s[0][2] - s[0][0]), Math.abs(s[2][1] - s[0][1]));
      g.globalAlpha = 1;
    }
    if (d.type === 'hline') g.fillText(d.pts[0].p.toFixed(prec), 6, s[0][1] - 4);
    if (d.type === 'fib') {
      FIB.forEach((l, i) => {
        g.fillText(l + '  ' + (d.pts[1].p + (d.pts[0].p - d.pts[1].p) * l).toFixed(prec), s[i][0] + 4, s[i][1] - 4);
      });
    }
    if (on) {
      d.pts.forEach(q => {
        const x = X(q.t), y = Y(q.p);
        if (x !== null && y !== null) { g.beginPath(); g.arc(x, y, 5, 0, 7); g.fill(); }
      });
    }
  }
  function render() {
    const a = area(), dpr = window.devicePixelRatio || 1;
    const cw = Math.round(a.W * dpr), chh = Math.round(a.H * dpr);
    if (cv.width !== cw || cv.height !== chh) {
      cv.width = cw; cv.height = chh;
      cv.style.width = a.W + 'px'; cv.style.height = a.H + 'px';
    }
    const g = cv.getContext('2d');
    g.setTransform(dpr, 0, 0, dpr, 0, 0);
    g.clearRect(0, 0, a.W, a.H);
    g.save();
    g.beginPath();
    g.rect(0, 0, a.pw, a.ph);
    g.clip();
    list.forEach((d, i) => paint(g, d, i === sel, a.pw, a.ph));
    if (pending) paint(g, pending, false, a.pw, a.ph);
    g.restore();
  }

  function toPt(e) {
    const r = cv.getBoundingClientRect();
    const l = ts.coordinateToLogical(e.clientX - r.left);
    const p = series.coordinateToPrice(e.clientY - r.top);
    const t = l === null ? null : l2t(l);
    return (t === null || p === null) ? null : { t: t, p: p };
  }
  function commit() {
    const d = pending;
    pending = null; anchor = null;
    if (d.pts.length === 2) {
      const a = d.pts.map(q => [X(q.t), Y(q.p)]);
      if (a.some(q => q[0] === null || q[1] === null) || Math.hypot(a[0][0] - a[1][0], a[0][1] - a[1][1]) < 6) {
        dirty = true;
        return;
      }
    }
    list.push(d);
    sel = list.length - 1;
    tool = 'cursor';
    cv.style.pointerEvents = 'none';
    changed();
  }
  cv.addEventListener('pointerdown', e => {
    if (tool === 'cursor') return;
    const pt = toPt(e);
    if (!pt) return;
    e.preventDefault();
    try { cv.setPointerCapture(e.pointerId); } catch (x) {}
    down = [e.clientX, e.clientY];
    moved = false;
    if (ONE[tool]) { pending = { type: tool, color: color, pts: [pt] }; phase = 'one'; }
    else if (!anchor) { anchor = pt; pending = { type: tool, color: color, pts: [pt, pt] }; phase = 'first'; }
    else { pending.pts[1] = pt; phase = 'second'; }
    dirty = true;
  });
  cv.addEventListener('pointermove', e => {
    if (!pending || !down) return;
    const pt = toPt(e);
    if (!pt) return;
    if (Math.hypot(e.clientX - down[0], e.clientY - down[1]) > 10) moved = true;
    pending.pts[pending.pts.length - 1] = pt;
    dirty = true;
  });
  cv.addEventListener('pointerup', () => {
    if (!pending || !down) return;
    down = null;
    if (phase === 'first' && !moved) return;
    commit();
  });
  cv.addEventListener('pointercancel', () => { down = null; pending = null; anchor = null; dirty = true; });

  chart.subscribeClick(p => {
    if (tool !== 'cursor' || !p.point) return;
    sel = hit(p.point.x, p.point.y);
    dirty = true;
    refreshBar();
  });

  function loop() {
    if (cur !== loaded) {
      loaded = cur;
      try { list = JSON.parse(store.get('draw_' + cur, '[]')); } catch (e) { list = []; }
      if (!Array.isArray(list)) list = [];
      sel = -1; pending = null; anchor = null; dirty = true;
      refreshBar();
    }
    const lr = ts.getVisibleLogicalRange(), a = area();
    const sig = [lr ? lr.from : 0, lr ? lr.to : 0, Y(1), Y(1000), times.length, a.W, a.H, gran].join('|');
    if (dirty || sig !== lastSig) { render(); lastSig = sig; dirty = false; }
    requestAnimationFrame(loop);
  }
  setTool('cursor');
  loop();
    // ---- v2: black colour + editable drawings ----
  let edit = null;

  COLORS.push('#000000');
  const bk = mk('', () => {
    color = '#000000';
    if (sel >= 0) { list[sel].color = color; save(); }
    dirty = true;
    refreshBar();
  }, 'sw');
  bk.style.background = '#000000';
  bk.style.borderColor = '#8593AB';
  sws.push(bk);

  const rb = refreshBar;
  refreshBar = function () {
    rb();
    cv.style.pointerEvents = (tool !== 'cursor' || sel >= 0) ? 'auto' : 'none';
  };

  paint = function (g, d, on, pw, ph) {
    const s = geo(d, pw, ph);
    if (!s) return;
    const lw = on ? 3 : 2, black = d.color === '#000000';
    g.strokeStyle = d.color;
    g.fillStyle = d.color;
    g.lineWidth = lw;
    g.font = '11px system-ui, sans-serif';
    g.beginPath();
    s.forEach(q => { g.moveTo(q[0], q[1]); g.lineTo(q[2], q[3]); });
    if (black) {
      g.save();
      g.strokeStyle = 'rgba(255,255,255,0.8)';
      g.lineWidth = lw + 3;
      g.stroke();
      g.restore();
    }
    g.stroke();
    if (d.type === 'rect') {
      g.globalAlpha = 0.14;
      g.fillStyle = black ? '#FFFFFF' : d.color;
      g.fillRect(Math.min(s[0][0], s[0][2]), Math.min(s[0][1], s[2][1]), Math.abs(s[0][2] - s[0][0]), Math.abs(s[2][1] - s[0][1]));
      g.globalAlpha = 1;
    }
    g.fillStyle = black ? '#FFFFFF' : d.color;
    if (d.type === 'hline') g.fillText(d.pts[0].p.toFixed(prec), 6, s[0][1] - 4);
    if (d.type === 'fib') {
      FIB.forEach((l, i) => {
        g.fillText(l + '  ' + (d.pts[1].p + (d.pts[0].p - d.pts[1].p) * l).toFixed(prec), s[i][0] + 4, s[i][1] - 4);
      });
    }
    if (on) {
      d.pts.forEach(q => {
        const x = X(q.t), y = Y(q.p);
        if (x === null || y === null) return;
        g.beginPath();
        g.arc(x, y, 9, 0, 7);
        g.fillStyle = '#FFFFFF';
        g.fill();
        g.beginPath();
        g.arc(x, y, 6, 0, 7);
        g.fillStyle = d.color;
        g.fill();
      });
    }
  };

  cv.addEventListener('pointerdown', e => {
    if (tool !== 'cursor') return;
    const r = cv.getBoundingClientRect(), x = e.clientX - r.left, y = e.clientY - r.top;
    const pt = toPt(e);
    if (!pt) return;
    let mode = null, pi = -1;
    if (sel >= 0 && list[sel]) {
      const d = list[sel];
      if (d.pts.length === 2) {
        for (let i = 0; i < 2; i++) {
          const qx = X(d.pts[i].t), qy = Y(d.pts[i].p);
          if (qx !== null && qy !== null && Math.hypot(x - qx, y - qy) < 24) { mode = 'pt'; pi = i; break; }
        }
      }
      if (!mode && hit(x, y) === sel) mode = 'move';
    }
    if (!mode) {
      const h = hit(x, y);
      if (h >= 0) { sel = h; mode = 'move'; refreshBar(); dirty = true; }
      else { sel = -1; refreshBar(); dirty = true; return; }
    }
    e.preventDefault();
    try { cv.setPointerCapture(e.pointerId); } catch (z) {}
    edit = { mode: mode, pi: pi, last: pt, moved: false, sx: e.clientX, sy: e.clientY };
  });

  cv.addEventListener('pointermove', e => {
    if (!edit) return;
    const pt = toPt(e), d = list[sel];
    if (!pt || !d) return;
    if (Math.hypot(e.clientX - edit.sx, e.clientY - edit.sy) > 3) edit.moved = true;
    if (edit.mode === 'pt') {
      d.pts[edit.pi] = { t: pt.t, p: pt.p };
    } else {
      const dt = pt.t - edit.last.t, dp = pt.p - edit.last.p;
      d.pts.forEach(q => {
        if (d.type !== 'hline') q.t += dt;
        if (d.type !== 'vline') q.p += dp;
      });
    }
    edit.last = pt;
    dirty = true;
  });

  const endEdit = () => {
    if (edit && edit.moved) save();
    edit = null;
    dirty = true;
  };
  cv.addEventListener('pointerup', endEdit);
  cv.addEventListener('pointercancel', endEdit);
  refreshBar();
    // ---- v3: TradingView-style themes ----
  const THEMES = {
    dark:  { bg: '#131722', panel: '#1E222D', line: '#2A2E39', text: '#D1D4DC', mute: '#787B86', grid: '#1E222D', axis: '#B2B5BE' },
    light: { bg: '#FFFFFF', panel: '#FFFFFF', line: '#E0E3EB', text: '#131722', mute: '#787B86', grid: '#F0F3FA', axis: '#131722' }
  };
  let theme = store.get('theme', 'dark');
  const tcss = document.createElement('style');
  document.head.appendChild(tcss);
  const tb = document.createElement('button');
  tb.id = 'theme';
  tb.type = 'button';
  $('fit').after(tb);

  function applyTheme(name) {
    theme = name === 'light' ? 'light' : 'dark';
    store.set('theme', theme);
    const t = THEMES[theme];
    tcss.textContent =
      ':root{--bg:' + t.bg + ';--panel:' + t.panel + ';--line:' + t.line + ';--text:' + t.text + ';--mute:' + t.mute +
      ';--up:#26A69A;--down:#EF5350;--accent:#2962FF;color-scheme:' + theme + '}' +
      '#tf button.on,#tools button.on{color:#fff}' +
      '#theme{background:transparent;color:var(--mute);border:1px solid var(--line);border-radius:6px;padding:7px 10px;font-size:14px;cursor:pointer}';
    chart.applyOptions({
      layout: { background: { type: 'solid', color: t.bg }, textColor: t.axis },
      grid: { vertLines: { color: t.grid }, horzLines: { color: t.grid } },
      timeScale: { borderColor: t.line },
      rightPriceScale: { borderColor: t.line }
    });
    series.applyOptions({ upColor: '#26A69A', downColor: '#EF5350', wickUpColor: '#26A69A', wickDownColor: '#EF5350' });
    tb.textContent = theme === 'dark' ? 'Light mode' : 'Dark mode';
    dirty = true;
  }
  tb.onclick = () => applyTheme(theme === 'dark' ? 'light' : 'dark');

  const pBase = paint;
  paint = function (g, d, on, pw, ph) {
    if (theme === 'light' && (d.color === '#000000' || d.color === '#FFFFFF')) {
      d = Object.assign({}, d, { color: d.color === '#000000' ? '#131722' : '#9598A1' });
    }
    pBase(g, d, on, pw, ph);
  };

  applyTheme(theme);


    // ---- v4A: legend, countdown, light default ----
  const c4 = document.createElement('style');
  c4.textContent = `
    header{display:none!important}
    #chart{overflow:hidden}
    #lg{position:absolute;left:12px;top:8px;z-index:6;pointer-events:none;max-width:calc(100% - 80px)}
    #lgn{font-size:16px;font-weight:700;color:var(--text);white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
    #lgp{font-size:15px;font-weight:600;margin-top:2px;font-variant-numeric:tabular-nums}
    #lgo{font-size:12px;color:var(--mute);margin-top:2px;white-space:nowrap;font-variant-numeric:tabular-nums}
    #cd{position:absolute;right:0;z-index:6;display:none;color:#fff;font-size:11px;font-weight:600;text-align:center;padding:2px 0;pointer-events:none;font-variant-numeric:tabular-nums}
    #tools{display:none;position:fixed;top:120px;left:50%;transform:translateX(-50%);max-width:94vw;z-index:30;background:#1E222D;border:1px solid #363A45;border-radius:12px;box-shadow:0 8px 24px rgba(0,0,0,.35);--mute:#B2B5BE;--line:#363A45;--text:#D1D4DC;padding:8px 10px}
    #tools.open{display:flex}
    #hd{flex:none;color:#787B86;padding:0 4px;touch-action:none;cursor:grab;font-size:18px;user-select:none}
    #ud{position:fixed;left:14px;bottom:96px;z-index:30;width:44px;height:44px;border-radius:50%;border:0;background:rgba(80,84,96,.85);color:#fff;font-size:20px;display:none}
    #ud.open{display:block}`;
  document.head.appendChild(c4);

  let last = null, prevClose = null;
  const sd = series.setData, su = series.update;
  series.setData = d => { last = d.length ? d[d.length - 1] : null; prevClose = d.length > 1 ? d[d.length - 2].close : null; sd(d); };
  series.update = c => { if (last && c.time > last.time) prevClose = last.close; last = c; su(c); };
  series.applyOptions({ priceLineStyle: 1 });

  const ap = applyTheme;
  applyTheme = function (n) { ap(n); store.set('theme2', theme); };
  applyTheme(store.get('theme2', 'light'));

  const lg = document.createElement('div');
  lg.id = 'lg';
  ['lgn', 'lgp', 'lgo'].forEach(id => { const d = document.createElement('div'); d.id = id; lg.appendChild(d); });
  chartEl.appendChild(lg);
  const cd = document.createElement('div');
  cd.id = 'cd';
  chartEl.appendChild(cd);

  function fmt(v) { return v.toFixed(prec); }
  function tick() {
    requestAnimationFrame(tick);
    $('lgn').textContent = nice(cur);
    if (!last) { $('lgp').textContent = ''; $('lgo').textContent = ''; cd.style.display = 'none'; return; }
    const ch = prevClose === null ? 0 : last.close - prevClose;
    const pc = prevClose ? ch / prevClose * 100 : 0, sg = ch >= 0 ? '+' : '';
    $('lgp').style.color = ch >= 0 ? '#26A69A' : '#EF5350';
    $('lgp').textContent = fmt(last.close) + '  ' + sg + fmt(ch) + ' (' + sg + pc.toFixed(2) + '%)';
    $('lgo').textContent = 'O ' + fmt(last.open) + '  H ' + fmt(last.high) + '  L ' + fmt(last.low) + '  C ' + fmt(last.close);
    const y = Y(last.close);
    if (y === null) { cd.style.display = 'none'; return; }
    const s = Math.max(0, last.time + gran - Math.floor(Date.now() / 1000));
    const h = Math.floor(s / 3600), m = Math.floor(s % 3600 / 60), sec = s % 60;
    cd.textContent = (h ? h + ':' : '') + String(m).padStart(2, '0') + ':' + String(sec).padStart(2, '0');
    cd.style.background = last.close >= last.open ? '#26A69A' : '#EF5350';
    cd.style.top = (y + 11) + 'px';
    cd.style.width = (chart.priceScale('right').width() || 56) + 'px';
    cd.style.display = 'block';
  }
  tick();
    // ---- v4B: bottom bar, picker sheet, menu, floating tools ----
  const c5 = document.createElement('style');
  c5.textContent = `
    #bb{display:flex;align-items:center;justify-content:space-between;gap:10px;padding:8px 12px;background:var(--bg)}
    #pill{flex:1 1 auto;min-width:0;display:flex;align-items:center;gap:8px;padding:10px 14px;border-radius:24px;border:1px solid var(--line);background:var(--panel);color:var(--text);font-size:15px;font-weight:600;text-align:left}
    #pill span{overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
    #pill b{color:var(--accent);flex:none}
    #rp{display:flex;gap:4px;padding:4px;border-radius:24px;border:1px solid var(--line);background:var(--panel)}
    #rp button{width:42px;height:38px;border:0;border-radius:20px;background:transparent;color:var(--text);font-size:17px;font-weight:600}
    #rp button.on{background:var(--accent);color:#fff}
    #sh{position:fixed;inset:0;z-index:60;background:rgba(0,0,0,.45);display:flex;align-items:flex-end}
    #sh[hidden]{display:none}
    #card{width:100%;max-height:78vh;display:flex;flex-direction:column;background:var(--panel);color:var(--text);border-radius:16px 16px 0 0;padding:14px 14px calc(14px + env(safe-area-inset-bottom,0px))}
    #chips{display:flex;gap:6px;overflow-x:auto;padding-bottom:10px}
    #chips button{flex:none;padding:8px 14px;border-radius:18px;border:1px solid var(--line);background:transparent;color:var(--text);font-size:14px}
    #chips button.on{background:var(--accent);border-color:var(--accent);color:#fff}
    #sq{width:100%;padding:12px;border-radius:10px;border:1px solid var(--line);background:var(--bg);color:var(--text);font-size:16px;margin-bottom:8px}
    #sl{overflow-y:auto}
    .gh{padding:10px 4px 4px;font-size:12px;color:var(--mute);text-transform:uppercase;letter-spacing:.04em}
    .it{display:block;width:100%;text-align:left;padding:12px 6px;border:0;border-bottom:1px solid var(--line);background:transparent;color:var(--text);font-size:16px}
    .it.on{color:var(--accent);font-weight:600}
    #mn{position:fixed;right:12px;bottom:80px;z-index:50;min-width:210px;background:var(--panel);border:1px solid var(--line);border-radius:12px;box-shadow:0 8px 24px rgba(0,0,0,.3);overflow:hidden}
    #mn[hidden]{display:none}
    #mn button{display:block;width:100%;text-align:left;padding:13px 14px;border:0;border-bottom:1px solid var(--line);background:transparent;color:var(--text);font-size:15px}
    #mn button:last-child{border-bottom:0}`;
  document.head.appendChild(c5);

  function el(tag, id, parent, text) {
    const e = document.createElement(tag);
    if (id) e.id = id;
    if (text) e.textContent = text;
    if (tag === 'button') e.type = 'button';
    if (parent) parent.appendChild(e);
    return e;
  }
  const bb = el('div', 'bb');
  $('chart').after(bb);
  const pill = el('button', 'pill', bb);
  const sn = el('span', '', pill), stf = el('b', '', pill);
  const rp = el('div', 'rp', bb);
  const bPen = el('button', '', rp, '✎'), bFx = el('button', '', rp, 'fx'), bMn = el('button', '', rp, '⋯');

  const sh = el('div', 'sh', document.body);
  sh.hidden = true;
  const card = el('div', 'card', sh), chips = el('div', 'chips', card);
  const sq = el('input', 'sq', card), sl = el('div', 'sl', card);
  sq.placeholder = 'Search (gold, EUR, boom)';
  sq.setAttribute('autocomplete', 'off');
  Object.keys(TFS).forEach(k => {
    const b = el('button', '', chips, k.toUpperCase());
    b.onclick = () => { [...document.querySelectorAll('#tf button')].find(x => x.textContent === k).click(); sh.hidden = true; };
  });
  function fillList() {
    const t = norm(sq.value);
    let g = '';
    sl.textContent = '';
    [...chips.children].forEach(b => b.classList.toggle('on', TFS[b.textContent.toLowerCase()] === gran));
    all.filter(x => !t || norm(x.display_name + x.symbol).includes(t)).slice(0, 500).forEach(x => {
      if (x.group !== g) { g = x.group; el('div', '', sl, g).className = 'gh'; }
      const b = el('button', '', sl, x.display_name);
      b.className = 'it' + (x.symbol === cur ? ' on' : '');
      b.onclick = () => { pick(x.symbol); sh.hidden = true; };
    });
  }
  pill.onclick = () => { sq.value = ''; fillList(); sh.hidden = false; };
  sq.oninput = fillList;
  sh.onclick = e => { if (e.target === sh) sh.hidden = true; };

  const mn = el('div', 'mn', document.body);
  mn.hidden = true;
  const mTheme = el('button', '', mn);
  mTheme.onclick = () => { mn.hidden = true; tb.click(); };
  el('button', '', mn, 'Fit chart').onclick = () => { mn.hidden = true; fitView(); };
  bMn.onclick = () => { mTheme.textContent = theme === 'dark' ? 'Switch to light theme' : 'Switch to dark theme'; mn.hidden = !mn.hidden; };
  document.addEventListener('pointerdown', e => { if (!mn.contains(e.target) && e.target !== bMn) mn.hidden = true; });
  bFx.onclick = () => { setStatus('Indicators arrive in the next update'); setTimeout(() => setStatus('Live'), 2500); };

  const ud = el('button', 'ud', document.body, '↶');
  ud.onclick = () => bUndo.click();
  bPen.onclick = () => {
    const open = !bar.classList.contains('open');
    bar.classList.toggle('open', open);
    ud.classList.toggle('open', open);
    bPen.classList.toggle('on', open);
  };
  const hd = el('span', 'hd', null, '⋮⋮');
  bar.insertBefore(hd, bar.firstChild);
  hd.addEventListener('pointerdown', e => {
    e.preventDefault();
    hd.setPointerCapture(e.pointerId);
    const r = bar.getBoundingClientRect(), dx = e.clientX - r.left, dy = e.clientY - r.top;
    bar.style.transform = 'none';
    const mv = ev => { bar.style.left = (ev.clientX - dx) + 'px'; bar.style.top = (ev.clientY - dy) + 'px'; };
    const up = () => { hd.removeEventListener('pointermove', mv); hd.removeEventListener('pointerup', up); };
    hd.addEventListener('pointermove', mv);
    hd.addEventListener('pointerup', up);
  });
  setInterval(() => {
    sn.textContent = nice(cur);
    stf.textContent = (Object.keys(TFS).find(k => TFS[k] === gran) || '').toUpperCase();
  }, 300);
    // ---- v5: separate pair and timeframe pills ----
  const c6 = document.createElement('style');
  c6.textContent = `
    #pill{flex:1 1 0}
    #tfp{flex:none;display:flex;align-items:center;justify-content:center;min-width:58px;padding:10px 14px;border-radius:24px;border:1px solid var(--line);background:var(--panel);color:var(--accent);font-size:15px;font-weight:700}
    #tfp b{color:inherit}
    #rp button{width:38px}
    #chips.big{flex-wrap:wrap;overflow:visible;gap:10px;padding:4px 0 6px}
    #chips.big button{min-width:72px;padding:12px 18px;font-size:16px}`;
  document.head.appendChild(c6);

  const tfp = el('button', 'tfp', null);
  tfp.appendChild(stf);
  pill.after(tfp);

  function openSheet(mode) {
    sq.value = '';
    fillList();
    const tfMode = mode === 'tf';
    chips.style.display = tfMode ? 'flex' : 'none';
    chips.classList.toggle('big', tfMode);
    sq.style.display = tfMode ? 'none' : '';
    sl.style.display = tfMode ? 'none' : '';
    sh.hidden = false;
  }
  pill.onclick = () => openSheet('sym');
  tfp.onclick = () => openSheet('tf');
    // ---- v6: icon toolbar ----
  const ics = {
    cursor: '<path d="M6 3l12 7-5.5 1.5L10 17z"/>',
    trend: '<line x1="6" y1="18" x2="18" y2="6"/><circle cx="5" cy="19" r="2"/><circle cx="19" cy="5" r="2"/>',
    ray: '<circle cx="5" cy="19" r="2"/><line x1="7" y1="17" x2="20" y2="4"/><polyline points="14 3.5 20.5 3.5 20.5 10"/>',
    hline: '<line x1="3" y1="12" x2="21" y2="12"/><circle cx="12" cy="12" r="2.2"/>',
    vline: '<line x1="12" y1="3" x2="12" y2="21"/><circle cx="12" cy="12" r="2.2"/>',
    rect: '<rect x="4.5" y="6.5" width="15" height="11" rx="1.2"/>',
    fib: '<line x1="4" y1="5" x2="20" y2="5"/><line x1="4" y1="10" x2="20" y2="10"/><line x1="4" y1="15" x2="20" y2="15"/><line x1="4" y1="20" x2="20" y2="20"/><line x1="6" y1="20" x2="18" y2="5" stroke-dasharray="2 2.5"/>',
    undo: '<polyline points="9 4 4 9 9 14"/><path d="M4 9h10a5.5 5.5 0 010 11h-3"/>',
    del: '<path d="M4 7h16"/><path d="M9 7V4h6v3"/><path d="M6 7l1 13h10l1-13"/><line x1="10" y1="11" x2="10" y2="17"/><line x1="14" y1="11" x2="14" y2="17"/>',
    clear: '<circle cx="12" cy="12" r="9"/><line x1="8.5" y1="8.5" x2="15.5" y2="15.5"/><line x1="15.5" y1="8.5" x2="8.5" y2="15.5"/>'
  };
  const icMap = { 'Cursor': 'cursor', 'Trend': 'trend', 'Ray': 'ray', 'H-Line': 'hline', 'V-Line': 'vline', 'Box': 'rect', 'Fib': 'fib', 'Undo': 'undo', 'Delete': 'del', 'Clear': 'clear' };

  const c7 = document.createElement('style');
  c7.textContent = `
    #tools.open{flex-wrap:wrap;justify-content:center;gap:6px;overflow:visible;max-width:min(94vw,340px)}
    #tools button.ib{width:42px;height:42px;padding:0;display:flex;align-items:center;justify-content:center;border-radius:10px}
    #tools button.ib svg{pointer-events:none}`;
  document.head.appendChild(c7);

  bar.querySelectorAll('button').forEach(b => {
    const name = b.textContent.trim(), key = icMap[name];
    if (!key) return;
    b.innerHTML = '<svg viewBox="0 0 24 24" width="22" height="22" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round">' + ics[key] + '</svg>';
    b.title = name;
    b.setAttribute('aria-label', name);
    b.classList.add('ib');
  });
  // ---- v7: compact drawing bar ----
  const c8 = document.createElement('style');
  c8.textContent = `
    #tools.open{flex-wrap:nowrap;align-items:center;gap:2px;padding:5px 7px;max-width:96vw;top:130px;border-radius:10px;overflow:visible}
    #tools button.ib{width:32px;height:32px;border:0;border-radius:7px;background:transparent;color:#D1D4DC}
    #tools button.ib.on{background:var(--accent);color:#fff}
    #tools button.ib svg{width:19px;height:19px}
    #tools button.ib:disabled{opacity:.35}
    #tools button.ib[aria-label="Undo"],#tools button.ib[aria-label="Clear"],#tools .gap{display:none}
    #hd{font-size:15px;padding:0 3px 0 0;color:#787B86}
    #cb{flex:none;width:32px;height:32px;padding:0;border:0;background:transparent;display:flex;align-items:center;justify-content:center}
    #cb i{display:block;width:18px;height:18px;border-radius:50%;border:2px solid #D1D4DC}
    #cp{display:none;position:absolute;top:calc(100% + 8px);right:0;gap:10px;padding:9px 12px;background:#1E222D;border:1px solid #363A45;border-radius:12px;box-shadow:0 8px 24px rgba(0,0,0,.35)}
    #cp.open{display:flex}
    #cp .sw{flex:none;width:26px;height:26px;border-radius:50%;padding:0;border:1px solid #787B86}
    @media (max-width:370px){#tools button.ib,#cb{width:28px}}`;
  document.head.appendChild(c8);

  const cb = el('button', 'cb', bar), dot = el('i', '', cb), cp = el('div', 'cp', bar);
  cb.setAttribute('aria-label', 'Colour');
  sws.forEach(s => cp.appendChild(s));
  cb.onclick = () => cp.classList.toggle('open');
  cp.addEventListener('click', e => { if (e.target.closest('.sw')) cp.classList.remove('open'); });
  const rb3 = refreshBar;
  refreshBar = function () { rb3(); dot.style.background = color; };
  refreshBar();
  el('button', '', mn, 'Clear all drawings').onclick = () => {
    mn.hidden = true;
    bar.querySelector('[aria-label="Clear"]').click();
  };
  
  // ---- v11: free crosshair, tap to place ----
  {
    subscribe = function () {
      clearTimeout(reqTimer);
      if (subId) { send({ forget: subId }); subId = null; }
      series.setData([]);
      count = 0; lastTime = 0; gotCandles = false;
      send({ ticks_history: cur, adjust_start_time: 1, count: 10000, end: 'latest', style: 'candles', granularity: gran, subscribe: 1 });
      reqTimer = setTimeout(() => {
        if (gotCandles) return;
        setStatus('Slow connection or market closed…', true);
        if (retries++ < 2) subscribe();
        else { retries = 0; attempt = 0; connect(); }
      }, 8000);
    };

    const fit0 = fitView;
    fitView = function () {
      fit0();
      if (!count || !list.length) return;
      let lo = Infinity, hi = -Infinity;
      list.forEach(d => {
        if (d.type === 'hline') return;
        d.pts.forEach(q => {
          const l = t2l(q.t);
          if (l !== null && l >= 0) { lo = Math.min(lo, l); hi = Math.max(hi, l); }
        });
      });
      const r = ts.getVisibleLogicalRange();
      if (!r || lo === Infinity) return;
      const from = Math.min(r.from, lo - 6), to = Math.max(r.to, hi + 6);
      if (to - from <= 400) ts.setVisibleLogicalRange({ from: from, to: to });
    };

    const cs = document.createElement('style');
    cs.textContent = `
      #xv,#xhz{position:absolute;z-index:7;pointer-events:none;background:#2962FF;display:none}
      #xv{width:1px;top:0}
      #xhz{height:1px;left:0}
      #xd{position:absolute;z-index:8;pointer-events:none;width:12px;height:12px;margin:-6px 0 0 -6px;border-radius:50%;background:#2962FF;border:2px solid #fff;display:none}`;
    document.head.appendChild(cs);

    const xv = el('div', 'xv', chartEl), xz = el('div', 'xhz', chartEl), xdot = el('div', 'xd', chartEl);
    let cx = 0, cy = 0, gs = null;

    function resetX() { const a = area(); cx = a.pw / 2; cy = a.ph / 2; }
    function toTP(x, y) {
      const l = ts.coordinateToLogical(x), p = series.coordinateToPrice(y);
      const t = l === null ? null : l2t(l);
      return (t === null || p === null) ? null : { t: t, p: p };
    }
    function place() {
      const pt = toTP(cx, cy);
      if (!pt || tool === 'cursor') return;
      if (ONE[tool]) { pending = { type: tool, color: color, pts: [pt] }; commit(); return; }
      if (!anchor) {
        anchor = pt;
        pending = { type: tool, color: color, pts: [pt, pt] };
        dirty = true;
        setStatus('Drag to aim the next point, then tap');
        setTimeout(() => setStatus('Live'), 3000);
      } else {
        pending.pts[1] = pt;
        commit();
      }
    }

    const isT = e => tool !== 'cursor' && e.target === cv;
    chartEl.addEventListener('pointerdown', e => {
      if (!isT(e)) return;
      e.stopPropagation();
      e.preventDefault();
      try { cv.setPointerCapture(e.pointerId); } catch (z) {}
      gs = { sx: e.clientX, sy: e.clientY, lx: e.clientX, ly: e.clientY, t: Date.now(), moved: false };
    }, true);
    chartEl.addEventListener('pointermove', e => {
      if (!isT(e) || !gs) return;
      e.stopPropagation();
      if (!gs.moved) {
        if (Math.hypot(e.clientX - gs.sx, e.clientY - gs.sy) < 6) return;
        gs.moved = true; gs.lx = e.clientX; gs.ly = e.clientY;
        return;
      }
      const a = area();
      cx = Math.max(0, Math.min(a.pw, cx + e.clientX - gs.lx));
      cy = Math.max(0, Math.min(a.ph, cy + e.clientY - gs.ly));
      gs.lx = e.clientX; gs.ly = e.clientY;
      if (pending && anchor) { const pt = toTP(cx, cy); if (pt) pending.pts[1] = pt; }
      dirty = true;
    }, true);
    chartEl.addEventListener('pointerup', e => {
      if (!isT(e)) return;
      e.stopPropagation();
      if (gs && !gs.moved && Date.now() - gs.t < 600) place();
      gs = null;
    }, true);
    chartEl.addEventListener('pointercancel', e => { if (isT(e)) { e.stopPropagation(); gs = null; } }, true);

    function xloop() {
      requestAnimationFrame(xloop);
      const show = tool !== 'cursor', disp = show ? 'block' : 'none';
      xv.style.display = disp; xz.style.display = disp; xdot.style.display = disp;
      if (!show) return;
      const a = area();
      xv.style.left = cx + 'px'; xv.style.height = a.ph + 'px';
      xz.style.top = cy + 'px'; xz.style.width = a.pw + 'px';
      xdot.style.left = cx + 'px'; xdot.style.top = cy + 'px';
    }
    xloop();

    const st1 = setTool;
    setTool = function (t) { st1(t); if (t !== 'cursor') resetX(); dirty = true; };
    const bp1 = bPen.onclick;
    bPen.onclick = () => { bp1(); if (!bar.classList.contains('open')) setTool('cursor'); };
  }


  // ---- v13: load 5000 first, then older candles on scroll ----
  {
    const FIRST = 5000, CHUNK = 5000;
    let cdata = [], loading = false, noMore = false, olderReq = 0, olderSym = '', olderGran = 0;
    let olderTimer = null, reqSeq = 9000, lastLoad = 0;

    subscribe = function () {
      clearTimeout(reqTimer);
      if (subId) { send({ forget: subId }); subId = null; }
      series.setData([]);
      count = 0; lastTime = 0; gotCandles = false;
      send({ ticks_history: cur, adjust_start_time: 1, count: FIRST, end: 'latest', style: 'candles', granularity: gran, subscribe: 1 });
      reqTimer = setTimeout(() => {
        if (gotCandles) return;
        setStatus('Slow connection or market closed…', true);
        if (retries++ < 2) subscribe();
        else { retries = 0; attempt = 0; connect(); }
      }, 8000);
    };

    const sdBase = series.setData, suBase = series.update;
    series.setData = d => {
      cdata = d;
      if (!d.length) { loading = false; noMore = false; olderReq = 0; clearTimeout(olderTimer); }
      sdBase(d);
    };
    series.update = c => {
      const n = cdata.length;
      if (n && c.time === cdata[n - 1].time) cdata[n - 1] = c;
      else if (!n || c.time > cdata[n - 1].time) cdata.push(c);
      suBase(c);
    };

    const loadOlder = () => {
      if (loading || noMore || !cdata.length || !ws || ws.readyState !== 1) return;
      if (Date.now() < lastLoad) return;
      lastLoad = Date.now() + 800;
      loading = true;
      olderSym = cur; olderGran = gran;
      olderReq = ++reqSeq;
      setStatus('Loading older candles…');
      send({ ticks_history: cur, adjust_start_time: 1, count: CHUNK, end: String(cdata[0].time - 1), style: 'candles', granularity: gran, req_id: olderReq });
      clearTimeout(olderTimer);
      olderTimer = setTimeout(() => { loading = false; olderReq = 0; setStatus('Live'); }, 12000);
    };

    const onOlder = d => {
      if (d.req_id !== olderReq) return;
      clearTimeout(olderTimer);
      olderReq = 0;
      loading = false;
      if (d.error) { setStatus('Live'); lastLoad = Date.now() + 3000; return; }
      if (olderSym !== cur || olderGran !== gran) { setStatus('Live'); return; }
      const first = cdata.length ? cdata[0].time : 0;
      const fresh = (d.candles || []).filter(c => c.epoch < first)
        .map(c => ({ time: c.epoch, open: +c.open, high: +c.high, low: +c.low, close: +c.close }));
      if (!fresh.length) {
        noMore = true;
        setStatus('Reached the start of available history');
        setTimeout(() => setStatus('Live'), 2500);
        return;
      }
      const r = ts.getVisibleLogicalRange(), n = fresh.length;
      const merged = fresh.concat(cdata);
      cdata = merged;
      sdBase(merged);
      count = merged.length;
      const r2 = ts.getVisibleLogicalRange();
      if (r && r2 && Math.abs(r2.from - r.from) < Math.abs(r2.from - (r.from + n))) {
        ts.setVisibleLogicalRange({ from: r.from + n, to: r.to + n });
      }
      setStatus('Live');
    };

    const hook = sock => {
      const h = sock && sock.onmessage;
      if (!h || sock.__old) return;
      sock.__old = true;
      sock.onmessage = e => {
        if (typeof e.data === 'string' && e.data.indexOf('req_id') !== -1) {
          let d = null;
          try { d = JSON.parse(e.data); } catch (x) {}
          if (d && typeof d.req_id === 'number' && d.req_id >= 9000) { onOlder(d); return; }
        }
        h(e);
      };
    };
    hook(ws);
    const connect1 = connect;
    connect = function () { connect1(); hook(ws); };

    ts.subscribeVisibleLogicalRangeChange(r => {
      if (r && r.from < 100 && cdata.length) loadOlder();
    });
  }
  // ---- v14: new timeframes, weekly, swipe pills, fit once ----
  {
    const WK = 604800;

    const fitNow = fitView;
    let fitOnce = true;
    const subPrev = subscribe;
    subscribe = function () { fitOnce = true; subPrev(); };
    fitView = function () { if (fitOnce) { fitOnce = false; fitNow(); } };
    [...mn.children].forEach(b => {
      if (b.textContent === 'Fit chart') b.onclick = () => { mn.hidden = true; fitNow(); };
    });

    Object.keys(TFS).forEach(k => delete TFS[k]);
    Object.assign(TFS, { '1m': 60, '2m': 120, '3m': 180, '5m': 300, '15m': 900, '30m': 1800, '1h': 3600, '2h': 7200, '4h': 14400, '1d': 86400, '1w': WK });
    chips.textContent = '';
    Object.keys(TFS).forEach(k => {
      const b = el('button', '', chips, k.toUpperCase());
      b.onclick = () => {
        gran = TFS[k]; store.set('gran', gran); retries = 0;
        subscribe();
        sh.hidden = true;
      };
    });

    const wkStart = t => { const d = Math.floor(t / 86400); return (d - (d + 3) % 7) * 86400; };
    let dly = [], wLast = 0, wLen = 0;
    function aggregate(a) {
      const out = [];
      a.forEach(c => {
        const w = wkStart(c.time), l = out[out.length - 1];
        if (l && l.time === w) { l.high = Math.max(l.high, c.high); l.low = Math.min(l.low, c.low); l.close = c.close; }
        else out.push({ time: w, open: c.open, high: c.high, low: c.low, close: c.close });
      });
      return out;
    }
    const sdW = series.setData;
    series.setData = d => {
      if (gran === WK && d.length) {
        dly = d.slice();
        d = aggregate(dly);
        wLen = d.length; wLast = d[wLen - 1].time;
        sdW(d);
        setTimeout(() => { count = wLen; lastTime = wLast; fitNow(); }, 0);
        return;
      }
      if (!d.length) dly = [];
      sdW(d);
    };
    const suW = series.update;
    series.update = c => {
      if (gran !== WK) { suW(c); return; }
      const n = dly.length;
      if (n && dly[n - 1].time === c.time) dly[n - 1] = c;
      else if (!n || c.time > dly[n - 1].time) dly.push(c);
      const w = wkStart(c.time), wk = aggregate(dly.filter(x => x.time >= w));
      if (!wk.length) return;
      const cur1 = wk[wk.length - 1];
      if (cur1.time > wLast) { wLen++; wLast = cur1.time; }
      count = wLen; lastTime = wLast;
      suW(cur1);
    };

    const send0 = send;
    send = function (o) {
      if (o && o.granularity === WK) {
        if (o.req_id >= 9000) {
          const f = ws && ws.onmessage;
          if (f) setTimeout(() => f({ data: JSON.stringify({ req_id: o.req_id, msg_type: 'candles', candles: [] }) }), 0);
          return;
        }
        o = Object.assign({}, o, { granularity: 86400 });
      }
      send0(o);
    };
    const hook2 = sock => {
      const h = sock && sock.onmessage;
      if (!h || sock.__wk) return;
      sock.__wk = true;
      sock.onmessage = e => {
        if (gran === WK && typeof e.data === 'string' && e.data.indexOf('86400') !== -1) {
          h({ data: e.data.replace(/"granularity":\s*86400/g, '"granularity":' + WK) });
        } else h(e);
      };
    };
    hook2(ws);
    const conn2 = connect;
    connect = function () { conn2(); hook2(ws); };

    let swT = null;
    const later = () => { clearTimeout(swT); swT = setTimeout(() => { retries = 0; subscribe(); }, 350); };
    function swipeable(btn, step) {
      let sy = null, acc = 0, moved = false;
      btn.style.touchAction = 'none';
      const oc = btn.onclick;
      btn.onclick = e => { if (moved) { moved = false; return; } if (oc) oc(e); };
      btn.addEventListener('pointerdown', e => {
        sy = e.clientY; acc = 0; moved = false;
        try { btn.setPointerCapture(e.pointerId); } catch (x) {}
      });
      btn.addEventListener('pointermove', e => {
        if (sy === null) return;
        const dy = e.clientY - sy;
        if (Math.abs(dy) > 8) moved = true;
        while (dy - acc >= 28) { acc += 28; step(-1); }
        while (dy - acc <= -28) { acc -= 28; step(1); }
      });
      const end = () => { sy = null; setTimeout(() => { moved = false; }, 350); };
      btn.addEventListener('pointerup', end);
      btn.addEventListener('pointercancel', end);
    }
    swipeable(tfp, dir => {
      const ks = Object.keys(TFS), i = ks.findIndex(k => TFS[k] === gran);
      const n = Math.max(0, Math.min(ks.length - 1, (i < 0 ? 0 : i) + dir));
      if (TFS[ks[n]] === gran) return;
      gran = TFS[ks[n]]; store.set('gran', gran);
      stf.textContent = ks[n].toUpperCase();
      later();
    });
    swipeable(pill, dir => {
      const i = all.findIndex(x => x.symbol === cur), n = i + dir;
      if (i < 0 || n < 0 || n >= all.length) return;
      cur = all[n].symbol; store.set('sym', cur);
      sn.textContent = nice(cur);
      later();
    });
  }


  
  // ---- v15: lock chart while drawing, black default, thinner lines ----
  {
    function lockChart(on) {
      chart.applyOptions({
        handleScroll: !on,
        handleScale: !on,
        timeScale: { shiftVisibleRangeOnNewBar: !on }
      });
    }
    const st2 = setTool;
    setTool = function (t) { st2(t); lockChart(t !== 'cursor'); };

    color = '#000000';
    refreshBar();

    const pThin = paint;
    paint = function (g, d, on, pw, ph) {
      const p = new Proxy(g, {
        get(t, k) { const v = t[k]; return typeof v === 'function' ? v.bind(t) : v; },
        set(t, k, v) { t[k] = k === 'lineWidth' ? v * 0.75 : v; return true; }
      });
      pThin(p, d, on, pw, ph);
    };
  }
  // ---- v16: freeze price axis while drawing ----
  {
    let frozen = null;
    const provider = orig => {
      if (!frozen) return orig();
      return { priceRange: { minValue: frozen.min, maxValue: frozen.max }, margins: { above: 0, below: 0 } };
    };
    series.applyOptions({ autoscaleInfoProvider: provider });
    const st3 = setTool;
    setTool = function (t) {
      if (t === 'cursor') frozen = null;
      else if (!frozen) {
        let m = { top: 0.2, bottom: 0.1 };
        try { m = chart.priceScale('right').options().scaleMargins || m; } catch (e) {}
        const ph = area().ph;
        const hi = series.coordinateToPrice(ph * m.top), lo = series.coordinateToPrice(ph * (1 - m.bottom));
        if (hi !== null && lo !== null && hi > lo) frozen = { min: lo, max: hi };
      }
      st3(t);
      series.applyOptions({ autoscaleInfoProvider: provider });
    };
  }
    // ---- v19: finishing a drawing behaves exactly like tapping the cursor ----
  {
    const commit1 = commit;
    commit = function () {
      const n = list.length;
      commit1();
      if (list.length > n) { sel = -1; setTool('cursor'); }
    };
  }
  // ---- v20: horizontal ray tool ----
  {
    ONE.hray = 1;

    const geo20 = geo;
    geo = function (d, pw, ph) {
      if (d.type === 'hray') {
        const x = X(d.pts[0].t), y = Y(d.pts[0].p);
        if (x === null || y === null) return null;
        return [[x, y, pw, y]];
      }
      return geo20(d, pw, ph);
    };

    const hb = document.createElement('button');
    hb.type = 'button';
    hb.className = 'ib';
    hb.title = 'H-Ray';
    hb.setAttribute('aria-label', 'H-Ray');
    hb.innerHTML = '<svg viewBox="0 0 24 24" width="22" height="22" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><circle cx="5" cy="12" r="2.2"/><line x1="7.2" y1="12" x2="21" y2="12"/><polyline points="17.5 8.5 21 12 17.5 15.5"/></svg>';
    hb.onclick = () => setTool('hray');
    btns.hline.after(hb);
    btns.hray = hb;
    TOOLS.push(['hray', 'H-Ray']);
    refreshBar();
  }
    // ---- v21: proximity alerts (in-app) ----
  {
    ONE.alert = 1;
    const AMBER = '#F59E0B', DISTS = ['0.05', '0.1', '0.25', '0.5', '1'];
    const distPct = () => +store.get('adist', '0.1');
    const subs = new Map(), armed = new Map(), lastP = new Map();
    let ac = null, rq = 0, cache = [], cacheT = 0;

    const cs = document.createElement('style');
    cs.textContent = `
      #toasts{position:fixed;left:10px;right:10px;top:calc(env(safe-area-inset-top,0px) + 10px);z-index:90;display:flex;flex-direction:column;gap:8px;pointer-events:none}
      .toast{pointer-events:auto;background:#1E222D;color:#fff;border-left:5px solid #F59E0B;border-radius:10px;padding:12px 14px;font-size:15px;box-shadow:0 8px 24px rgba(0,0,0,.4)}
      .toast b{display:block;margin-bottom:2px}
      #als{position:fixed;inset:0;z-index:80;background:rgba(0,0,0,.45);display:flex;align-items:flex-end}
      #als[hidden]{display:none}
      #alc{width:100%;max-height:70vh;overflow-y:auto;background:var(--panel);color:var(--text);border-radius:16px 16px 0 0;padding:14px 14px calc(14px + env(safe-area-inset-bottom,0px))}
      #alc h3{margin:0 0 8px;font-size:16px}
      .ar{display:flex;align-items:center;justify-content:space-between;gap:10px;padding:12px 4px;border-bottom:1px solid var(--line);font-size:15px}
      .ar button,#alc .tb{background:transparent;border:1px solid var(--line);color:var(--text);border-radius:8px;padding:8px 12px;font-size:14px}`;
    document.head.appendChild(cs);

    function allAlerts(force) {
      if (!force && Date.now() - cacheT < 1000) return cache;
      const out = [];
      try {
        for (let i = 0; i < localStorage.length; i++) {
          const k = localStorage.key(i);
          if (!k || k.indexOf('draw_') !== 0) continue;
          const s = k.slice(5);
          let arr = [];
          if (s === cur) arr = list;
          else { try { arr = JSON.parse(localStorage.getItem(k) || '[]'); } catch (e) {} }
          (Array.isArray(arr) ? arr : []).forEach(d => {
            if (d && d.type === 'alert' && d.pts && d.pts[0]) out.push({ sym: s, d: d });
          });
        }
      } catch (e) {}
      cache = out; cacheT = Date.now();
      return out;
    }

    function unlock() {
      try {
        ac = ac || new (window.AudioContext || window.webkitAudioContext)();
        if (ac.state === 'suspended') ac.resume();
      } catch (e) {}
    }
    document.addEventListener('pointerdown', unlock, { passive: true });
    function beep() {
      if (!ac) return;
      try {
        [0, 0.25, 0.5].forEach(d => {
          const o = ac.createOscillator(), g = ac.createGain();
          o.frequency.value = 880; g.gain.value = 0.15;
          o.connect(g); g.connect(ac.destination);
          o.start(ac.currentTime + d); o.stop(ac.currentTime + d + 0.15);
        });
      } catch (e) {}
    }

    const tw = el('div', 'toasts', document.body);
    function toast(title, body) {
      const t = document.createElement('div');
      t.className = 'toast';
      const b = document.createElement('b'); b.textContent = title;
      const s = document.createElement('span'); s.textContent = body;
      t.appendChild(b); t.appendChild(s);
      t.onclick = () => t.remove();
      tw.appendChild(t);
      setTimeout(() => t.remove(), 12000);
    }
    function notify(title, body) {
      toast(title, body);
      beep();
      try { if (navigator.vibrate) navigator.vibrate([200, 100, 200]); } catch (e) {}
      try { if (typeof Notification !== 'undefined' && Notification.permission === 'granted') new Notification(title, { body: body }); } catch (e) {}
    }
    function askPerm() {
      try { if (typeof Notification !== 'undefined' && Notification.permission === 'default') Notification.requestPermission(); } catch (e) {}
    }

    function check(sym, price) {
      if (!isFinite(price)) return;
      const now = Date.now(), lp = lastP.get(sym);
      allAlerts().forEach(a => {
        if (a.sym !== sym) return;
        const p = a.d.pts[0].p, band = p * distPct() / 100, key = sym + '|' + p;
        if (!armed.has(key)) armed.set(key, true);
        const crossed = lp && now - lp.t < 60000 && (lp.p - p) * (price - p) < 0;
        const near = Math.abs(price - p) <= band || crossed;
        if (armed.get(key) && near) {
          armed.set(key, false);
          const dp = Math.max(2, decimals(p));
          notify(nice(sym), 'Price ' + price.toFixed(dp) + ' is near your level ' + p.toFixed(dp));
        } else if (!armed.get(key) && Math.abs(price - p) > band * 2) {
          armed.set(key, true);
        }
      });
      lastP.set(sym, { p: price, t: now });
    }

    const suA = series.update;
    series.update = c => { suA(c); check(cur, c.close); };

    const hookA = sock => {
      const h = sock && sock.onmessage;
      if (!h || sock.__al) return;
      sock.__al = true;
      sock.onmessage = e => {
        if (typeof e.data === 'string' && e.data.indexOf('"tick"') !== -1) {
          let d = null;
          try { d = JSON.parse(e.data); } catch (x) {}
          if (d && d.msg_type === 'tick' && d.tick) {
            if (d.subscription && subs.has(d.tick.symbol)) subs.set(d.tick.symbol, d.subscription.id);
            check(d.tick.symbol, +d.tick.quote);
            return;
          }
        }
        h(e);
      };
    };
    hookA(ws);
    const connA = connect;
    connect = function () {
      connA();
      hookA(ws);
      ws.addEventListener('open', () => subs.clear());
    };
    setInterval(() => {
      const want = new Set();
      allAlerts().forEach(a => { if (a.sym !== cur) want.add(a.sym); });
      want.forEach(s => {
        if (!subs.has(s) && ws && ws.readyState === 1) {
          subs.set(s, null);
          send({ ticks: s, subscribe: 1, req_id: 8000 + (++rq % 900) });
        }
      });
      subs.forEach((id, s) => {
        if (!want.has(s) && id) { send({ forget: id }); subs.delete(s); }
      });
    }, 2000);

    const geoA = geo;
    geo = function (d, pw, ph) {
      if (d.type === 'alert') {
        const y = Y(d.pts[0].p);
        return y === null ? null : [[0, y, pw, y]];
      }
      return geoA(d, pw, ph);
    };
    const pAl = paint;
    paint = function (g, d, on, pw, ph) {
      if (d.type !== 'alert') { pAl(g, d, on, pw, ph); return; }
      const p = d.pts[0].p, y = Y(p);
      if (y === null) return;
      const band = p * distPct() / 100, y1 = Y(p + band), y2 = Y(p - band);
      g.save();
      if (y1 !== null && y2 !== null) {
        g.globalAlpha = 0.12; g.fillStyle = d.color;
        g.fillRect(0, Math.min(y1, y2), pw, Math.abs(y2 - y1));
        g.globalAlpha = 1;
      }
      g.strokeStyle = d.color; g.lineWidth = on ? 2.25 : 1.5; g.setLineDash([6, 4]);
      g.beginPath(); g.moveTo(0, y); g.lineTo(pw, y); g.stroke();
      g.setLineDash([]);
      g.fillStyle = d.color; g.font = '11px system-ui, sans-serif';
      g.fillText('🔔 ' + p.toFixed(prec), 6, y - 5);
      g.restore();
    };
    const commitA = commit;
    commit = function () {
      if (pending && pending.type === 'alert') { pending.color = AMBER; askPerm(); unlock(); }
      commitA();
    };

    const ab = document.createElement('button');
    ab.type = 'button'; ab.className = 'ib'; ab.title = 'Alert';
    ab.setAttribute('aria-label', 'Alert');
    ab.innerHTML = '<svg viewBox="0 0 24 24" width="22" height="22" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><path d="M6 16v-5a6 6 0 0112 0v5l2 2H4z"/><path d="M10 20a2 2 0 004 0"/></svg>';
    ab.onclick = () => setTool('alert');
    (btns.hray || btns.hline).after(ab);
    btns.alert = ab;
    TOOLS.push(['alert', 'Alert']);
    refreshBar();

    function removeAlert(a) {
      if (a.sym === cur) {
        const i = list.indexOf(a.d);
        if (i >= 0) { list.splice(i, 1); sel = -1; changed(); }
      } else {
        try {
          const arr = JSON.parse(store.get('draw_' + a.sym, '[]'));
          const j = arr.findIndex(x => x && x.type === 'alert' && x.pts[0].p === a.d.pts[0].p);
          if (j >= 0) { arr.splice(j, 1); store.set('draw_' + a.sym, JSON.stringify(arr)); }
        } catch (e) {}
      }
      cacheT = 0;
    }

    const als = el('div', 'als', document.body);
    als.hidden = true;
    const alc = el('div', 'alc', als);
    als.onclick = e => { if (e.target === als) als.hidden = true; };
    function openAl() {
      alc.textContent = '';
      el('h3', '', alc, 'Alerts: notify within ' + distPct() + '% of the level');
      const items = allAlerts(true);
      if (!items.length) el('div', '', alc, 'No alerts yet. Open the pencil, pick the bell, aim the cross and tap.').className = 'ar';
      items.forEach(a => {
        const row = el('div', '', alc);
        row.className = 'ar';
        const p = a.d.pts[0].p;
        el('div', '', row, nice(a.sym) + ' · ' + p.toFixed(Math.max(2, decimals(p))));
        el('button', '', row, 'Delete').onclick = () => { removeAlert(a); openAl(); };
      });
      const t = el('button', '', alc, 'Send a test alert');
      t.className = 'tb';
      t.style.marginTop = '10px';
      t.onclick = () => { unlock(); askPerm(); notify('Tradewatch test', 'Alerts are working on this device.'); };
      als.hidden = false;
    }

    const mAl = el('button', '', mn), mDi = el('button', '', mn);
    const labels = () => {
      mAl.textContent = 'Alerts (' + allAlerts(true).length + ')';
      mDi.textContent = 'Alert distance: ' + distPct() + '%';
    };
    labels();
    bMn.addEventListener('click', labels);
    mDi.onclick = () => {
      const i = DISTS.indexOf(String(distPct()));
      store.set('adist', DISTS[(i + 1) % DISTS.length]);
      labels(); dirty = true;
    };
    mAl.onclick = () => { mn.hidden = true; openAl(); };
  }
  
  // ---- v22: installable app ----
  {
    if ('serviceWorker' in navigator) navigator.serviceWorker.register('sw.js').catch(() => {});

    try {
      const c = document.createElement('canvas');
      c.width = c.height = 180;
      const g = c.getContext('2d');
      g.fillStyle = '#131722';
      g.fillRect(0, 0, 180, 180);
      g.lineWidth = 6;
      g.lineCap = 'round';
      [[56, 42, 138, 62, 54, '#26A69A'], [90, 32, 116, 46, 54, '#EF5350'], [124, 52, 148, 74, 54, '#26A69A']].forEach(k => {
        g.strokeStyle = k[5]; g.fillStyle = k[5];
        g.beginPath(); g.moveTo(k[0], k[1]); g.lineTo(k[0], k[2]); g.stroke();
        g.fillRect(k[0] - 11, k[3], 22, k[4]);
      });
      const l = document.createElement('link');
      l.rel = 'apple-touch-icon';
      l.href = c.toDataURL('image/png');
      document.head.appendChild(l);
    } catch (e) {}

    const standalone = () => window.navigator.standalone === true || (window.matchMedia && matchMedia('(display-mode: standalone)').matches);
    let ip = null;
    addEventListener('beforeinstallprompt', e => { e.preventDefault(); ip = e; });
    const mi = el('button', '', mn, 'Install app');
    if (standalone()) mi.style.display = 'none';
    mi.onclick = () => {
      mn.hidden = true;
      if (ip) { ip.prompt(); ip = null; }
      else alert('To install: tap the Share button in Safari, choose "Add to Home Screen", then open Tradewatch from your home screen.');
    };
  }
    // ---- v23: push notifications (alerts when the app is closed) ----
  {
    const WORKER = 'https://tradewatch-alerts.tukurrasheed19.workers.dev';
    const VAPID_PUB = 'BBWaUMPs43GO5c8U7aqAxYG3Y9WZzGlFUYVzfDT8UhSVdru1HTjnp516OwyDOOoQbEjgWYsqBnL0kdQ9grewgTA';
    const b64 = s => {
      s = s.replace(/-/g, '+').replace(/_/g, '/');
      while (s.length % 4) s += '=';
      const r = atob(s), a = new Uint8Array(r.length);
      for (let i = 0; i < r.length; i++) a[i] = r.charCodeAt(i);
      return a;
    };
    const standalone = () => window.navigator.standalone === true || (window.matchMedia && matchMedia('(display-mode: standalone)').matches);
    const isApple = () => /iPhone|iPad|iPod/.test(navigator.userAgent) || (navigator.platform === 'MacIntel' && navigator.maxTouchPoints > 1);
    const supported = () => 'serviceWorker' in navigator && 'PushManager' in window && 'Notification' in window;
    let lastSig = '';

    function say(t, bad) { setStatus(t, bad); setTimeout(() => setStatus('Live'), 4000); }
    async function getSub() {
      const reg = await navigator.serviceWorker.ready;
      return reg.pushManager.getSubscription();
    }
    async function post(path, body) {
      const r = await fetch(WORKER + path, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) });
      return r.json();
    }
    function collect() {
      const out = [];
      try {
        for (let i = 0; i < localStorage.length; i++) {
          const k = localStorage.key(i);
          if (!k || k.indexOf('draw_') !== 0) continue;
          const s = k.slice(5);
          let arr = [];
          if (s === cur) arr = list;
          else { try { arr = JSON.parse(localStorage.getItem(k) || '[]'); } catch (e) {} }
          (Array.isArray(arr) ? arr : []).forEach(d => {
            if (d && d.type === 'alert' && d.pts && d.pts[0]) out.push({ sym: s, p: d.pts[0].p });
          });
        }
      } catch (e) {}
      return out.sort((a, b) => a.sym.localeCompare(b.sym) || a.p - b.p);
    }
    async function sync(force) {
      if (store.get('push', '0') !== '1') return;
      const sub = await getSub();
      if (!sub) return;
      const payload = { sub: sub.toJSON(), alerts: collect(), pct: +store.get('adist', '0.1') };
      const sig = JSON.stringify([payload.alerts, payload.pct, sub.endpoint]);
      if (!force && sig === lastSig) return;
      try { const r = await post('/sync', payload); if (r.ok) lastSig = sig; } catch (e) {}
    }
    async function enable() {
      if (!supported()) { alert('This browser does not support notifications.'); return; }
      if (isApple() && !standalone()) {
        alert('On iPhone, open Tradewatch from its Home Screen icon first (Share, then Add to Home Screen), then turn notifications on there.');
        return;
      }
      if (VAPID_PUB.indexOf('PASTE') === 0) { alert('The public key is not set in script.js yet.'); return; }
      const perm = await Notification.requestPermission();
      if (perm !== 'granted') { say('Notifications are blocked. Allow them in Settings.', true); return; }
      const reg = await navigator.serviceWorker.ready;
      let sub = await reg.pushManager.getSubscription();
      if (!sub) sub = await reg.pushManager.subscribe({ userVisibleOnly: true, applicationServerKey: b64(VAPID_PUB) });
      store.set('push', '1');
      lastSig = '';
      await sync(true);
      say('Notifications are on');
    }
    async function disable() {
      try {
        const sub = await getSub();
        if (sub) { await post('/unsub', { sub: sub.toJSON() }); await sub.unsubscribe(); }
      } catch (e) {}
      store.set('push', '0');
      lastSig = '';
      say('Notifications are off');
    }
    async function testPush() {
      try {
        const sub = await getSub();
        if (!sub || store.get('push', '0') !== '1') { say('Turn notifications on first', true); return; }
        const r = await post('/test', { sub: sub.toJSON() });
        say(r.ok ? 'Test sent. Check your notifications' : 'Test failed: ' + (r.status || r.error), !r.ok);
      } catch (e) { say('Could not reach the alert server', true); }
    }

    const mP = el('button', '', mn), mT = el('button', '', mn, 'Send test notification');
    const lab = () => { mP.textContent = 'Notifications: ' + (store.get('push', '0') === '1' ? 'On' : 'Off'); };
    lab();
    bMn.addEventListener('click', lab);
    mP.onclick = async () => {
      mn.hidden = true;
      try { if (store.get('push', '0') === '1') await disable(); else await enable(); }
      catch (e) { say('Could not change notifications: ' + (e && e.message || e), true); }
      lab();
    };
    mT.onclick = () => { mn.hidden = true; testPush(); };
    setInterval(() => { sync(false).catch(() => {}); }, 5000);
    sync(true).catch(() => {});
  }
    // ---- v24: free crosshair, steadier history loading ----
  {
    chart.applyOptions({ crosshair: { mode: LightweightCharts.CrosshairMode.Normal } });

    let touchAt = 0, switchAt = 0;
    const mark = () => { touchAt = Date.now(); };
    ['pointerdown', 'pointermove', 'touchstart', 'touchmove', 'wheel'].forEach(ev => chartEl.addEventListener(ev, mark, { passive: true }));
    const sub0 = subscribe;
    subscribe = function () { switchAt = Date.now(); sub0(); };

    const send1 = send;
    send = function (o) {
      const older = o && o.req_id >= 9000 && o.ticks_history && o.end !== 'latest';
      if (older && (Date.now() - touchAt > 1500 || Date.now() - switchAt < 3000)) {
        const id = o.req_id;
        setTimeout(() => {
          if (ws && ws.onmessage) ws.onmessage({ data: JSON.stringify({ req_id: id, error: { message: 'skip' } }) });
        }, 0);
        return;
      }
      send1(o);
    };
  }
    // ---- v25: discover metals and crypto straight from Deriv ----
  {
    const CAND = ['frxXAUUSD', 'frxXAGUSD', 'frxXPDUSD', 'frxXPTUSD', 'cryBTCUSD', 'cryETHUSD', 'cryBNBUSD', 'cryXRPUSD', 'crySOLUSD', 'cryLTCUSD', 'cryBCHUSD', 'cryDOGUSD', 'cryADAUSD'];
    let found = [];
    try { found = JSON.parse(store.get('extra_syms', '[]')); } catch (e) { found = []; }
    const wanted = new Map();

    function addSym(s) {
      if (all.some(x => x.symbol === s)) return false;
      const g = groupOf(s, '');
      if (!g) return false;
      all.push({ symbol: s, group: g, display_name: nice(s) });
      all.sort((a, b) => GROUPS.indexOf(a.group) - GROUPS.indexOf(b.group) ||
        a.display_name.localeCompare(b.display_name, undefined, { numeric: true }));
      return true;
    }
    function probe() {
      if (!ws || ws.readyState !== 1) return;
      let added = false;
      found.forEach(s => { if (addSym(s)) added = true; });
      if (added) renderList();
      CAND.forEach((s, i) => {
        if (all.some(x => x.symbol === s)) return;
        const id = 7000 + i;
        wanted.set(id, s);
        send({ ticks_history: s, end: 'latest', count: 1, style: 'candles', granularity: 3600, adjust_start_time: 1, req_id: id });
      });
      setTimeout(() => {
        const n = all.filter(x => x.group === 'Metals' || x.group === 'Crypto').length;
        setStatus('Metals and crypto available: ' + n);
        setTimeout(() => setStatus('Live'), 4000);
      }, 5000);
    }

    const hookD = sock => {
      const h = sock && sock.onmessage;
      if (!h || sock.__dv) return;
      sock.__dv = true;
      sock.onmessage = e => {
        if (typeof e.data === 'string' && e.data.indexOf('req_id') !== -1) {
          let d = null;
          try { d = JSON.parse(e.data); } catch (x) {}
          if (d && wanted.has(d.req_id)) {
            const s = wanted.get(d.req_id);
            wanted.delete(d.req_id);
            if (!d.error && d.candles && d.candles.length && addSym(s)) {
              if (found.indexOf(s) < 0) { found.push(s); store.set('extra_syms', JSON.stringify(found)); }
              renderList();
            }
            return;
          }
        }
        h(e);
      };
    };
    hookD(ws);
    const connD = connect;
    connect = function () { connD(); hookD(ws); };
    const lsD = loadSymbols;
    loadSymbols = function (list) { lsD(list); setTimeout(probe, 600); };
  }
    // ---- v27a: drawings stay locked to the right timeframe ----
  {
    let tg = gran;
    const sdG = series.setData;
    series.setData = d => { tg = gran; sdG(d); };

    t2l = function (t) {
      const n = times.length;
      if (!n) return null;
      if (t <= times[0]) return (t - times[0]) / tg;
      if (t >= times[n - 1]) return (n - 1) + (t - times[n - 1]) / tg;
      let lo = 0, hi = n - 1;
      while (hi - lo > 1) { const m = (lo + hi) >> 1; if (times[m] <= t) lo = m; else hi = m; }
      return lo + (t - times[lo]) / (times[hi] - times[lo]);
    };
    l2t = function (l) {
      const n = times.length;
      if (!n) return null;
      if (l <= 0) return times[0] + l * tg;
      if (l >= n - 1) return times[n - 1] + (l - (n - 1)) * tg;
      const i = Math.floor(l);
      return times[i] + (l - i) * (times[i + 1] - times[i]);
    };
    X = function (t) {
      if (gran !== tg) return null;
      const l = t2l(t);
      return l === null ? null : ts.logicalToCoordinate(l);
    };
    const r0 = render;
    render = function () {
      try { r0(); } catch (e) {}
    };
    dirty = true;
  }

  // ---- v27b: drawing toolbar visible at launch ----
  {
    const bp2 = bPen.onclick;
    bPen.onclick = () => { bp2(); store.set('tools', bar.classList.contains('open') ? '1' : '0'); };
    if (store.get('tools', '1') !== '0') {
      bar.classList.add('open');
      ud.classList.add('open');
      bPen.classList.add('on');
      refreshBar();
    }
  }

  // ---- v27c: price and time tags on the drawing crosshair ----
  {
    const cs27 = document.createElement('style');
    cs27.textContent = '#xpl,#xtl{position:absolute;z-index:9;pointer-events:none;display:none;background:#2962FF;color:#fff;font:600 11px system-ui,sans-serif;text-align:center;padding:3px 4px;border-radius:3px;white-space:nowrap;font-variant-numeric:tabular-nums}';
    document.head.appendChild(cs27);
    const pl2 = el('div', 'xpl', chartEl), tl2 = el('div', 'xtl', chartEl);
    const dot = document.getElementById('xd');
    const fmtT = t => {
      const d = new Date(t * 1000);
      return gran >= 86400
        ? d.toLocaleDateString([], { year: 'numeric', month: 'short', day: 'numeric' })
        : d.toLocaleString([], { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit' });
    };
    function lab() {
      requestAnimationFrame(lab);
      if (!dot || dot.style.display === 'none') { pl2.style.display = 'none'; tl2.style.display = 'none'; return; }
      const x = parseFloat(dot.style.left), y = parseFloat(dot.style.top);
      if (isNaN(x) || isNaN(y)) return;
      const a = area(), p = series.coordinateToPrice(y), l = ts.coordinateToLogical(x), t = l === null ? null : l2t(l);
      if (p !== null) {
        pl2.textContent = p.toFixed(prec);
        pl2.style.display = 'block';
        pl2.style.left = a.pw + 'px';
        pl2.style.width = (a.W - a.pw) + 'px';
        pl2.style.top = (y - 10) + 'px';
      }
      if (t !== null) {
        tl2.textContent = fmtT(t);
        tl2.style.display = 'block';
        tl2.style.top = (a.ph + 3) + 'px';
        tl2.style.left = Math.max(0, Math.min(a.W - 120, x - 55)) + 'px';
      }
    }
    lab();
  }
    
    // ---- v29: steady drawing positions near the newest candle ----
  {
    const edgeX = l => {
      const n = times.length;
      if (!n) return null;
      if (l >= 0 && l <= n - 1) return ts.logicalToCoordinate(l);
      const k = Math.min(10, n - 1);
      if (k < 1) return ts.logicalToCoordinate(l);
      if (l > n - 1) {
        const a = ts.logicalToCoordinate(n - 1), b = ts.logicalToCoordinate(n - 1 - k);
        if (a === null || b === null) return null;
        return a + (l - (n - 1)) * (a - b) / k;
      }
      const a = ts.logicalToCoordinate(0), b = ts.logicalToCoordinate(k);
      if (a === null || b === null) return null;
      return a + l * (b - a) / k;
    };
    const Xp = X;
    X = function (t) {
      if (Xp(t) === null) return null;
      const l = t2l(t);
      return l === null ? null : edgeX(l);
    };
    dirty = true;

    const d2 = document.createElement('div');
    d2.style.cssText = 'position:absolute;left:8px;top:170px;z-index:20;background:rgba(0,0,0,.72);color:#ff9;font:10px/1.3 monospace;padding:4px 6px;pointer-events:none;white-space:pre';
    chartEl.appendChild(d2);
    let c29 = 0;
    (function loop29() {
      requestAnimationFrame(loop29);
      if (++c29 % 30) return;
      try {
        const n = times.length;
        const f = i => { const v = ts.logicalToCoordinate(i); return v === null ? 'null' : Math.round(v); };
        let s = 'raw x at ' + [n - 2, n - 1, n, n + 1, n + 4].map(i => i + ':' + f(i)).join('  ') + '\n';
        const last = list.length ? list[list.length - 1] : null;
        if (last) s += last.type + ' corners x: ' + last.pts.map(q => { const x = X(q.t); return x === null ? 'null' : Math.round(x); }).join(', ');
        d2.textContent = s;
      } catch (e) { d2.textContent = 'readout2 error: ' + e.message; }
    })();
  }
    // ---- v30: exact positions for points between candles ----
  {
    let tg2 = gran;
    const sdF = series.setData;
    series.setData = d => { tg2 = gran; sdF(d); };

    const coordOf = l => {
      const n = times.length;
      if (!n) return null;
      const c = i => ts.logicalToCoordinate(i);
      if (n < 2) return c(l);
      const k = Math.min(10, n - 1);
      if (l >= n - 1) {
        const a = c(n - 1 - k), b = c(n - 1);
        if (a === null || b === null) return null;
        return b + (l - (n - 1)) * (b - a) / k;
      }
      if (l <= 0) {
        const a = c(0), b = c(k);
        if (a === null || b === null) return null;
        return a + l * (b - a) / k;
      }
      const i = Math.floor(l), a = c(i), b = c(i + 1);
      if (a === null || b === null) return null;
      return a + (l - i) * (b - a);
    };
    X = function (t) {
      if (gran !== tg2) return null;
      const l = t2l(t);
      return l === null ? null : coordOf(l);
    };
    dirty = true;
  }
      // ---- v31: tapping a notification opens that pair ----
  {
    const openPair = sym => {
      if (typeof sym !== 'string' || !/^[A-Za-z0-9_]{2,20}$/.test(sym)) return false;
      if (all.length && !all.some(x => x.symbol === sym)) return false;
      if (sym !== cur) {
        cur = sym;
        store.set('sym', cur);
        retries = 0;
        sh.hidden = true;
        mn.hidden = true;
        if (all.length) { renderList(); subscribe(); }
      }
      setStatus('Opened ' + nice(sym) + ' from alert');
      setTimeout(() => setStatus('Live'), 3000);
      return true;
    };
    const pending = () => {
      if (!window.caches) return;
      caches.open('tw-nav').then(c => c.match('/tradewatch/tw-pair').then(r => {
        if (!r) return;
        return r.json().then(d => {
          c.delete('/tradewatch/tw-pair');
          if (d && Date.now() - d.t < 180000) openPair(d.sym);
        });
      })).catch(() => {});
    };
    try {
      const p = new URLSearchParams(location.search).get('pair');
      if (p) { openPair(p); history.replaceState(null, '', location.pathname); }
    } catch (e) {}
    pending();
    document.addEventListener('visibilitychange', () => { if (!document.hidden) pending(); });
    addEventListener('focus', pending);
    addEventListener('pageshow', pending);
    if ('serviceWorker' in navigator) {
      navigator.serviceWorker.addEventListener('message', e => {
        if (e.data && e.data.type === 'open-pair') openPair(e.data.sym);
      });
    }
  }
    // ---- v32: make sure the chart really shows the selected pair ----
  {
    let shownSym = '', lastSub = 0, tries = 0, lastCur = cur;
    const sdS = series.setData;
    series.setData = d => { if (d.length) { shownSym = cur; tries = 0; } sdS(d); };
    const subS = subscribe;
    subscribe = function () { lastSub = Date.now(); subS(); };
    setInterval(() => {
      if (cur !== lastCur) { lastCur = cur; tries = 0; }
      if (!all.length || cur === shownSym || Date.now() - lastSub < 3500 || tries >= 3) return;
      tries++;
      setStatus('Loading ' + nice(cur) + '…');
      lastSub = Date.now();
      attempt = 0;
      connect();
    }, 1500);
  }
      // ---- v33: alert diagnostics box ----
  {
    if ('serviceWorker' in navigator) {
      let ver = '';
      navigator.serviceWorker.getRegistration().then(r => { if (r) r.update(); }).catch(() => {});
      navigator.serviceWorker.addEventListener('message', e => { if (e.data && e.data.type === 'ver') ver = e.data.v; });
      setTimeout(() => {
        if (navigator.serviceWorker.controller) navigator.serviceWorker.controller.postMessage({ type: 'ver' });
      }, 1500);
      const box = document.createElement('div');
      box.style.cssText = 'position:fixed;left:50%;top:28%;transform:translateX(-50%);z-index:99;background:rgba(0,0,0,.85);color:#fff;font:12px/1.5 monospace;padding:8px 10px;border-radius:8px;white-space:pre;display:none;max-width:94vw';
      box.onclick = () => { box.style.display = 'none'; };
      document.body.appendChild(box);
      const hm = t => new Date(t).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' });
      const rd = (c, k) => c.match('/tradewatch/' + k).then(r => (r ? r.json() : null));
      setTimeout(() => {
        if (!window.caches) return;
        caches.open('tw-nav').then(c => Promise.all([rd(c, 'tw-push'), rd(c, 'tw-log')])).then(a => {
          const p = a[0], t = a[1];
          box.textContent = 'Alert helper: ' + (ver || 'old or off') +
            '\nlast push arrived: ' + (p ? hm(p.t) + '  ' + p.tag : 'none') +
            '\nlast tap: ' + (t ? hm(t.t) + '  ' + t.tag : 'none') +
            '\nnow: ' + hm(Date.now()) + '   (tap to hide)';
          box.style.display = 'block';
          setTimeout(() => { box.style.display = 'none'; }, 25000);
        }).catch(() => {});
      }, 3500);
    }
  }
    // ---- v34: remove test boxes, lock page zoom ----
  try {
    [...chartEl.children, ...document.body.children].forEach(n => {
      const s = n && n.style;
      if (s && /monospace/.test(s.fontFamily) && (s.zIndex === '20' || s.zIndex === '99')) n.remove();
    });
    const vp = document.querySelector('meta[name="viewport"]');
    if (vp) vp.setAttribute('content', 'width=device-width, initial-scale=1, maximum-scale=1, user-scalable=no, viewport-fit=cover');
    ['gesturestart', 'gesturechange', 'gestureend'].forEach(t => document.addEventListener(t, e => e.preventDefault(), { passive: false }));
    const zs = document.createElement('style');
    zs.textContent = 'html,body{touch-action:manipulation;-webkit-text-size-adjust:100%;overscroll-behavior:none}input,select,textarea{font-size:16px!important}';
    document.head.appendChild(zs);
  } catch (e) {}

  // ---- v35: favourite star in the pair list ----
  try {
    const getF = () => { try { const a = JSON.parse(store.get('favs', '[]')); return Array.isArray(a) ? a : []; } catch (e) { return []; } };
    const fcss = document.createElement('style');
    fcss.textContent = '.fr{display:flex;align-items:center;border-bottom:1px solid var(--line)}.fr .it{flex:1;border-bottom:0}.fs{flex:none;width:48px;height:46px;border:0;background:transparent;color:var(--mute);font-size:22px;line-height:1}.fs.on{color:#F5A623}';
    document.head.appendChild(fcss);
    function renderFav() {
      const keep = sl.scrollTop, t = norm(sq.value), fv = new Set(getF());
      const rows = all.filter(x => !t || norm(x.display_name + x.symbol).includes(t));
      sl.textContent = '';
      const section = (title, items) => {
        if (!items.length) return;
        const h = document.createElement('div');
        h.className = 'gh';
        h.textContent = title;
        sl.appendChild(h);
        items.forEach(x => {
          const row = document.createElement('div');
          row.className = 'fr';
          const b = document.createElement('button');
          b.type = 'button';
          b.className = 'it' + (x.symbol === cur ? ' on' : '');
          b.textContent = x.display_name;
          b.onclick = () => { pick(x.symbol); sh.hidden = true; };
          const s = document.createElement('button');
          s.type = 'button';
          s.className = 'fs' + (fv.has(x.symbol) ? ' on' : '');
          s.textContent = fv.has(x.symbol) ? '★' : '☆';
          s.setAttribute('aria-label', 'Favourite');
          s.onclick = e => {
            e.stopPropagation();
            const a = getF(), i = a.indexOf(x.symbol);
            if (i < 0) a.push(x.symbol); else a.splice(i, 1);
            store.set('favs', JSON.stringify(a));
            renderFav();
          };
          row.appendChild(b);
          row.appendChild(s);
          sl.appendChild(row);
        });
      };
      section('Favourites', rows.filter(x => fv.has(x.symbol)));
      GROUPS.forEach(g => section(g, rows.filter(x => x.group === g)));
      sl.scrollTop = keep;
    }
    const po = pill.onclick;
    pill.onclick = e => { if (po) po(e); renderFav(); };
    const so = sq.oninput;
    sq.oninput = e => { if (so) so(e); renderFav(); };
  } catch (e) {}
    // ---- v36: indicators (SMA, EMA, Bollinger, RSI) ----
  try {
    const WKS = 604800;
    let on = {};
    try { on = JSON.parse(store.get('inds', '{}')) || {}; } catch (e) { on = {}; }
    let bars = [], timer = null, wantFull = false;
    const S = {};
    const sma = (c, n) => { const o = new Array(c.length).fill(null); let s = 0; for (let i = 0; i < c.length; i++) { s += c[i]; if (i >= n) s -= c[i - n]; if (i >= n - 1) o[i] = s / n; } return o; };
    const ema = (c, n) => {
      const o = new Array(c.length).fill(null);
      if (c.length < n) return o;
      let e = 0;
      for (let i = 0; i < n; i++) e += c[i];
      e /= n; o[n - 1] = e;
      const k = 2 / (n + 1);
      for (let i = n; i < c.length; i++) { e = c[i] * k + e * (1 - k); o[i] = e; }
      return o;
    };
    const boll = (c, n, m) => {
      const mid = sma(c, n), up = new Array(c.length).fill(null), lo = new Array(c.length).fill(null);
      for (let i = n - 1; i < c.length; i++) {
        let v = 0;
        for (let j = i - n + 1; j <= i; j++) v += (c[j] - mid[i]) * (c[j] - mid[i]);
        const sd = Math.sqrt(v / n);
        up[i] = mid[i] + m * sd; lo[i] = mid[i] - m * sd;
      }
      return { mid: mid, up: up, lo: lo };
    };
    const rsi = (c, n) => {
      const o = new Array(c.length).fill(null);
      if (c.length <= n) return o;
      let g = 0, l = 0;
      for (let i = 1; i <= n; i++) { const d = c[i] - c[i - 1]; if (d >= 0) g += d; else l -= d; }
      g /= n; l /= n;
      o[n] = l === 0 ? 100 : 100 - 100 / (1 + g / l);
      for (let i = n + 1; i < c.length; i++) {
        const d = c[i] - c[i - 1];
        g = (g * (n - 1) + (d > 0 ? d : 0)) / n;
        l = (l * (n - 1) + (d < 0 ? -d : 0)) / n;
        o[i] = l === 0 ? 100 : 100 - 100 / (1 + g / l);
      }
      return o;
    };
    const pts = (t, v) => { const o = []; for (let i = 0; i < v.length; i++) if (v[i] !== null) o.push({ time: t[i], value: v[i] }); return o; };

    const base = { lineWidth: 1, lastValueVisible: false, priceLineVisible: false, crosshairMarkerVisible: false };
    const defs = {
      sma: { color: '#2962FF', lineWidth: 2 },
      ema: { color: '#FF9800', lineWidth: 2 },
      bbu: { color: '#9C27B0' },
      bbl: { color: '#9C27B0' },
      bbm: { color: '#9C27B0', lineStyle: 2 },
      rsi: { color: '#7E57C2', lineWidth: 2, priceScaleId: 'rsi', autoscaleInfoProvider: () => ({ priceRange: { minValue: 0, maxValue: 100 } }) }
    };
    function ensure(k) {
      if (S[k]) return S[k];
      S[k] = chart.addLineSeries(Object.assign({}, base, defs[k]));
      if (k === 'rsi') {
        chart.priceScale('rsi').applyOptions({ scaleMargins: { top: 0.74, bottom: 0.04 }, visible: false });
        [30, 70].forEach(p => S.rsi.createPriceLine({ price: p, color: '#787B86', lineWidth: 1, lineStyle: 2, axisLabelVisible: false, title: '' }));
      }
      return S[k];
    }
    const lg = document.createElement('div');
    lg.style.cssText = 'position:absolute;left:12px;top:78px;z-index:6;pointer-events:none;font-size:11px;font-weight:600;white-space:nowrap;font-variant-numeric:tabular-nums';
    chartEl.appendChild(lg);

    function layout() {
      try { chart.priceScale('right').applyOptions({ scaleMargins: on.rsi ? { top: 0.08, bottom: 0.32 } : { top: 0.2, bottom: 0.1 } }); } catch (e) {}
    }
    function apply(full) {
      const live = gran === WKS ? [] : bars;
      const t = live.map(b => b.time), c = live.map(b => b.close), items = [];
      const put = (k, v) => {
        try {
          const sr = ensure(k);
          if (full) sr.setData(pts(t, v));
          else { const i = v.length - 1; if (i >= 0 && v[i] !== null) sr.update({ time: t[i], value: v[i] }); }
        } catch (e) {}
      };
      const clear = ks => ks.forEach(k => { if (S[k]) { try { S[k].setData([]); } catch (e) {} } });
      const last = v => (v.length && v[v.length - 1] !== null ? v[v.length - 1] : null);
      const f = v => (v === null ? '-' : v.toFixed(prec));
      if (on.sma) { const v = sma(c, 20); put('sma', v); items.push(['SMA 20', f(last(v)), defs.sma.color]); } else clear(['sma']);
      if (on.ema) { const v = ema(c, 50); put('ema', v); items.push(['EMA 50', f(last(v)), defs.ema.color]); } else clear(['ema']);
      if (on.bb) { const b = boll(c, 20, 2); put('bbu', b.up); put('bbl', b.lo); put('bbm', b.mid); items.push(['BB 20,2', f(last(b.mid)), defs.bbu.color]); } else clear(['bbu', 'bbl', 'bbm']);
      if (on.rsi) { const v = rsi(c, 14); put('rsi', v); const x = last(v); items.push(['RSI 14', x === null ? '-' : x.toFixed(1), defs.rsi.color]); } else clear(['rsi']);
      lg.innerHTML = gran === WKS && Object.keys(on).some(k => on[k]) ? '<span style="color:#787B86">Indicators are not available on 1W</span>' :
        items.map(i => '<span style="color:' + i[2] + '">' + i[0] + ' ' + i[1] + '</span>').join('&nbsp;&nbsp;');
    }
    function schedule(full) {
      wantFull = wantFull || full;
      if (timer) return;
      timer = setTimeout(() => { timer = null; const fl = wantFull; wantFull = false; apply(fl); }, 300);
    }
    function feed(raw) {
      if (typeof raw !== 'string' || (raw.indexOf('"candles"') < 0 && raw.indexOf('"ohlc"') < 0)) return;
      const d = JSON.parse(raw);
      if (d.msg_type === 'candles') {
        const q = d.echo_req || {};
        if (q.ticks_history !== cur || q.granularity !== gran || !d.candles) return;
        const arr = d.candles.map(x => ({ time: x.epoch, open: +x.open, high: +x.high, low: +x.low, close: +x.close }));
        if (d.req_id >= 9000) {
          if (!bars.length) return;
          const first = bars[0].time, fresh = arr.filter(b => b.time < first);
          if (fresh.length) { bars = fresh.concat(bars); schedule(true); }
        } else { bars = arr; schedule(true); }
      } else if (d.msg_type === 'ohlc') {
        const o = d.ohlc;
        if (!o || o.symbol !== cur || +o.granularity !== gran) return;
        const b = { time: +o.open_time, open: +o.open, high: +o.high, low: +o.low, close: +o.close }, n = bars.length;
        if (n && bars[n - 1].time === b.time) bars[n - 1] = b;
        else if (!n || b.time > bars[n - 1].time) bars.push(b);
        schedule(false);
      }
    }
    const hookX = sock => {
      const h = sock && sock.onmessage;
      if (!h || sock.__ix) return;
      sock.__ix = true;
      sock.onmessage = e => { try { feed(e.data); } catch (x) {} h(e); };
    };
    hookX(ws);
    const connX = connect;
    connect = function () { connX(); hookX(ws); };
    const subX = subscribe;
    subscribe = function () { bars = []; schedule(true); subX(); };

    const icss = document.createElement('style');
    icss.textContent = '#indp{position:fixed;inset:0;z-index:70;background:rgba(0,0,0,.45);display:flex;align-items:flex-end}#indp[hidden]{display:none}#indc{width:100%;background:var(--panel);color:var(--text);border-radius:16px 16px 0 0;padding:14px 14px calc(14px + env(safe-area-inset-bottom,0px))}#indc h3{margin:0 0 6px;font-size:16px}.ir{display:flex;align-items:center;justify-content:space-between;padding:14px 4px;border-bottom:1px solid var(--line);font-size:16px}.ir button{min-width:64px;padding:8px 14px;border-radius:18px;border:1px solid var(--line);background:transparent;color:var(--text);font-size:14px}.ir button.on{background:var(--accent);border-color:var(--accent);color:#fff}';
    document.head.appendChild(icss);
    const ip = el('div', 'indp', document.body), ic = el('div', 'indc', ip);
    ip.hidden = true;
    ip.onclick = e => { if (e.target === ip) ip.hidden = true; };
    const names = { sma: 'Moving average (SMA 20)', ema: 'Moving average (EMA 50)', bb: 'Bollinger Bands (20, 2)', rsi: 'RSI (14)' };
    function openInd() {
      ic.textContent = '';
      el('h3', '', ic, 'Indicators');
      Object.keys(names).forEach(k => {
        const row = el('div', '', ic);
        row.className = 'ir';
        el('span', '', row, names[k]);
        const b = el('button', '', row, on[k] ? 'On' : 'Off');
        b.className = on[k] ? 'on' : '';
        b.onclick = () => {
          on[k] = !on[k];
          store.set('inds', JSON.stringify(on));
          b.textContent = on[k] ? 'On' : 'Off';
          b.className = on[k] ? 'on' : '';
          layout();
          schedule(true);
        };
      });
      ip.hidden = false;
    }
    bFx.onclick = openInd;
    layout();
    schedule(true);
  } catch (e) {}
   // ---- v37: group order ----
  try {
    const order = ['Metals', 'Crypto', 'Forex', 'Indices', 'Synthetic'];
    GROUPS.length = 0;
    order.forEach(g => GROUPS.push(g));
    all.sort((a, b) => GROUPS.indexOf(a.group) - GROUPS.indexOf(b.group) ||
      a.display_name.localeCompare(b.display_name, undefined, { numeric: true }));
  } catch (e) {} 
    // ---- v38: collapsible categories in the pair list ----
  try {
    const getF2 = () => { try { const a = JSON.parse(store.get('favs', '[]')); return Array.isArray(a) ? a : []; } catch (e) { return []; } };
    const ccss = document.createElement('style');
    ccss.textContent = '.fr{display:flex;align-items:center;border-bottom:1px solid var(--line)}.fr .it{flex:1;border-bottom:0}.fs{flex:none;width:48px;height:46px;border:0;background:transparent;color:var(--mute);font-size:22px;line-height:1}.fs.on{color:#F5A623}.ch{display:flex;justify-content:space-between;align-items:center;width:100%;padding:15px 6px;border:0;border-bottom:1px solid var(--line);background:transparent;color:var(--text);font-size:16px;text-align:left}.ch span{color:var(--mute);font-size:14px}.nm{padding:16px 6px;color:var(--mute)}';
    document.head.appendChild(ccss);
    const ORDER = ['Metals', 'Crypto', 'Forex', 'Indices', 'Synthetic'];
    let open = new Set(['Favourites']);
    function renderCat() {
      const keep = sl.scrollTop, t = norm(sq.value), fv = new Set(getF2());
      const rows = all.filter(x => !t || norm(x.display_name + x.symbol).includes(t));
      const names = ORDER.concat([...new Set(all.map(x => x.group))].filter(g => ORDER.indexOf(g) < 0));
      sl.textContent = '';
      const cats = [['Favourites', rows.filter(x => fv.has(x.symbol))]].concat(names.map(g => [g, rows.filter(x => x.group === g)]));
      let shown = 0;
      cats.forEach(cat => {
        const title = cat[0], items = cat[1];
        if (!items.length) return;
        shown++;
        const isOpen = !!t || open.has(title);
        const h = document.createElement('button');
        h.type = 'button';
        h.className = 'ch';
        const lab = document.createElement('b');
        lab.textContent = (title === 'Favourites' ? '★ ' : '') + title;
        const meta = document.createElement('span');
        meta.textContent = items.length + '   ' + (isOpen ? '▾' : '▸');
        h.appendChild(lab);
        h.appendChild(meta);
        h.onclick = () => { if (t) return; if (open.has(title)) open.delete(title); else open.add(title); renderCat(); };
        sl.appendChild(h);
        if (!isOpen) return;
        items.forEach(x => {
          const row = document.createElement('div');
          row.className = 'fr';
          const b = document.createElement('button');
          b.type = 'button';
          b.className = 'it' + (x.symbol === cur ? ' on' : '');
          b.textContent = x.display_name;
          b.onclick = () => { pick(x.symbol); sh.hidden = true; };
          const s = document.createElement('button');
          s.type = 'button';
          s.className = 'fs' + (fv.has(x.symbol) ? ' on' : '');
          s.textContent = fv.has(x.symbol) ? '★' : '☆';
          s.setAttribute('aria-label', 'Favourite');
          s.onclick = e => {
            e.stopPropagation();
            const a = getF2(), i = a.indexOf(x.symbol);
            if (i < 0) a.push(x.symbol); else a.splice(i, 1);
            store.set('favs', JSON.stringify(a));
            renderCat();
          };
          row.appendChild(b);
          row.appendChild(s);
          sl.appendChild(row);
        });
      });
      if (!shown) { const n = document.createElement('div'); n.className = 'nm'; n.textContent = 'No match'; sl.appendChild(n); }
      sl.scrollTop = keep;
    }
    const po2 = pill.onclick;
    pill.onclick = e => {
      if (po2) po2(e);
      const me = all.find(x => x.symbol === cur);
      open = new Set(['Favourites', me ? me.group : '']);
      renderCat();
    };
    const so2 = sq.oninput;
    sq.oninput = e => { if (so2) so2(e); renderCat(); };
  } catch (e) {}
})();
