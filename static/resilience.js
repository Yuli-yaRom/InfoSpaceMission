// Вкладка «Відмовостійкість»: стан вузлів, буфер генератора, знімок і перевірка, журнал подій.
(function () {
  const $ = (id) => document.getElementById(id);
  const fmt = (n) => (n == null ? '–' : Math.round(n).toLocaleString('uk'));
  const el = (tag, attrs = {}, text) => {
    const e = document.createElement(tag);
    for (const [k, v] of Object.entries(attrs)) e.setAttribute(k, v);
    if (text !== undefined) e.textContent = text;
    return e;
  };
  const time = (iso) => (iso ? new Date(iso).toLocaleTimeString('uk') : '–');
  const tabActive = () => $('tab-resilience').classList.contains('active');

  async function loadNodes() {
    try {
      const nodes = await (await fetch('/api/cluster/health')).json();
      const tb = $('nodes-rows'); tb.replaceChildren();
      if (!nodes.length) { const tr = el('tr'); tr.appendChild(el('td', { colspan: 7, class: 'placeholder' }, 'Без Citus стан вузлів недоступний')); tb.appendChild(tr); }
      for (const n of nodes) {
        const tr = el('tr');
        const st = el('td'); st.appendChild(el('span', { class: 'state ' + (n.up ? 'up' : 'down') }, n.up ? 'працює' : 'недоступний'));
        tr.append(el('td', {}, n.node), el('td', {}, n.role === 'coordinator' ? 'координатор' : 'воркер'), st,
          el('td', { class: 'num' }, n.latency_ms == null ? '–' : n.latency_ms + ' мс'),
          el('td', { class: 'num' }, n.shards), el('td', {}, time(n.since)),
          el('td', { style: 'white-space:normal;color:var(--muted);font-size:12px' }, n.error || ''));
        tb.appendChild(tr);
      }
    } catch (_) {}
  }

  async function loadGen() {
    try {
      const st = await (await fetch('/api/generator')).json();
      const kv = $('res-gen'); kv.replaceChildren();
      const add = (v, label) => { const d = el('div'); d.append(el('b', {}, v), el('span', {}, label)); kv.appendChild(d); };
      const box = el('div');
      box.append(el('span', { class: 'state ' + st.state }, { running: 'пише', partial: 'пише частково', paused: 'пауза', retrying: 'повторює запис' }[st.state]),
                 el('span', { style: 'display:block' }, st.retrying_since ? 'з ' + time(st.retrying_since) : 'генератор'));
      kv.appendChild(box);
      add(fmt(st.generated), 'згенеровано');
      add(fmt(st.inserted), 'записано в БД');
      add(fmt(st.pending), 'у буфері (чекає запису)');
      for (const [node, n] of Object.entries(st.parked || {})) add(fmt(n), `чекають вузла ${node} (у пам'яті)`);
      for (const [node, n] of Object.entries(st.spilled || {})) add(fmt(n), `вивантажено на диск для ${node}`);
      for (const [node, n] of Object.entries(st.staged || {})) add(fmt(n), `у missions_overflow для ${node}`);
      if (st.discarded) add(fmt(st.discarded), 'відкинуто адміністратором');
      if (st.journal_ok != null) {
        const j = el('div');
        j.append(el('span', { class: 'state ' + (st.journal_ok ? 'up' : 'down') },
                        st.journal_ok ? 'пишеться' : 'недоступна'),
                 el('span', { style: 'display:block' }, st.journal_ok ? 'копія буфера на диску' : 'копія буфера на диску недоступна'));
        kv.appendChild(j);
      }
      const pol = $('overflow-policy');
      if (document.activeElement !== pol) pol.value = st.settings.overflow_policy || 'alert';
      add(fmt(st.failed_attempts), 'невдалих спроб');
      const sync = await (await fetch('/api/search/sync')).json();
      add(sync.full ? (sync.rebuilding ? 'перебудова' : 'чекає') : fmt(sync.pending), 'доіндексація пошуку');
    } catch (_) {}
  }

  const BREAKER_UA = { closed: 'працює', open: 'відкрито', half_open: 'пробний запит' };
  async function loadBreakers() {
    try {
      const list = await (await fetch('/api/cluster/breakers')).json();
      const tb = $('breaker-rows'); tb.replaceChildren();
      for (const b of list) {
        const tr = el('tr');
        const st = el('td');
        st.appendChild(el('span', { class: 'state ' + (b.state === 'closed' ? 'up' : b.state === 'open' ? 'down' : 'retrying') },
                          BREAKER_UA[b.state] || b.state));
        tr.append(el('td', {}, b.name), st,
          el('td', { class: 'num' }, `${b.failures} / ${b.failure_threshold}`),
          el('td', { class: 'num' }, fmt(b.trips)), el('td', { class: 'num' }, fmt(b.rejected)),
          el('td', {}, b.state === 'open' ? `через ${Math.ceil(b.retry_in_s)} с` : b.state === 'half_open' ? 'зараз' : '–'),
          el('td', { style: 'white-space:normal;color:var(--muted);font-size:12px' }, b.last_error || ''));
        tb.appendChild(tr);
      }
    } catch (_) {}
  }

  // Журнал: справжні рядки логу застосунку (GET /api/logs) — формат як у logs/app.log
  async function loadEvents() {
    if ($('log-pause').checked) return;
    try {
      const qs = new URLSearchParams({ level: $('log-level').value, limit: 300, q: $('log-q').value.trim() });
      const d = await (await fetch('/api/logs?' + qs)).json();
      const box = $('logs'); box.replaceChildren();
      if (!d.items.length) box.appendChild(el('div', { class: 'n' }, 'Записів немає (змініть рівень або пошук)'));
      for (const r of d.items) {
        const at = new Date(r.at);
        const ts = at.toLocaleDateString('sv') + ' ' + at.toLocaleTimeString('uk', { hour12: false }) + ',' +
          String(at.getMilliseconds()).padStart(3, '0');
        const line = el('div');
        line.append(el('span', { class: 't' }, ts + ' '), el('span', { class: r.level }, r.level.padEnd(7) + ' '),
          el('span', { class: 'n' }, r.logger + ': '), document.createTextNode(r.message));
        box.appendChild(line);
      }
    } catch (_) {}
  }
  $('log-level').addEventListener('change', loadEvents);
  $('log-q').addEventListener('input', () => { clearTimeout(loadEvents.t); loadEvents.t = setTimeout(loadEvents, 300); });

  function perNodeTable(before, after) {
    const nodes = [...new Set([...Object.keys(before || {}), ...Object.keys(after || {})])].sort();
    if (!nodes.length) return null;
    const t = el('table', { class: 'static' }), head = el('tr');
    ['Вузол', 'Рядків у знімку', 'Рядків зараз'].forEach((h, i) => head.appendChild(el('th', i ? { class: 'num' } : {}, h)));
    const th = el('thead'); th.appendChild(head);
    const tb = el('tbody');
    for (const n of nodes) {
      const tr = el('tr');
      tr.append(el('td', {}, n), el('td', { class: 'num' }, fmt(before?.[n])), el('td', { class: 'num' }, fmt(after?.[n])));
      tb.appendChild(tr);
    }
    t.append(th, tb);
    const w = el('div', { class: 'table-wrap', style: 'margin-top:8px' }); w.appendChild(t);
    return w;
  }

  async function post(url) {
    const res = await fetch(url, { method: 'POST' });
    const body = await res.json();
    if (!res.ok) throw new Error(body.detail || res.status);
    return body;
  }

  $('snap').addEventListener('click', async () => {
    const out = $('res-out'); out.textContent = 'Фіксую стан: count(*) (генератор на мить призупиняє запис)…';
    try {
      const s = await post('/api/resilience/snapshot');
      out.replaceChildren(el('div', {}, `Знімок ${time(s.at)}: ${fmt(s.rows)} рядків у БД. Тепер вимкніть вузол (крок 2).`));
      const t = perNodeTable(s.per_node, null); if (t) out.appendChild(t);
    } catch (err) { out.textContent = err.message; }
    loadEvents();
  });

  $('check').addEventListener('click', async () => {
    const out = $('res-out'); out.textContent = 'Перевіряю: count(*)…';
    try {
      const c = await post('/api/resilience/check');
      out.replaceChildren();
      out.appendChild(el('div', { class: 'big-check ' + (c.ok ? 'ok' : 'bad') },
        c.ok ? '✓ Жоден рядок не загубився' : `✗ Розбіжність: ${fmt(c.lost_rows)} рядків`));
      const kv = el('div', { class: 'kv' });
      const add = (v, label) => { const d = el('div'); d.append(el('b', {}, v), el('span', {}, label)); kv.appendChild(d); };
      add(fmt(c.snapshot.rows), 'рядків у знімку');
      add('+' + fmt(c.inserted_since), 'записано після знімка');
      add('−' + fmt(c.deleted_since), 'видалено після знімка');
      add(fmt(c.expected_rows), 'очікувано');
      add(fmt(c.actual_rows), 'фактично (count)');
      add(fmt(c.lost_rows), 'втрачено');
      add(fmt(c.generated_since), 'згенеровано після знімка');
      add(fmt(c.pending), 'ще в буфері');
      out.appendChild(kv);
      if (c.pending) out.appendChild(el('p', { class: 'hint' }, 'У буфері ще є рядки — вони вже не загублені, але ще не записані. Повторіть перевірку, коли буфер спорожніє.'));
      const t = perNodeTable(c.snapshot.per_node, c.per_node_after); if (t) out.appendChild(t);
    } catch (err) { out.textContent = err.message; }
    loadEvents();
  });

  // ---- Запис по вузлах: ті самі точки, що й графіки «Навантаження» (/api/metrics), останні 10 хв ----
  let nodeSamples = [], nodeBusy = false;
  const NODE_WINDOW_S = 600;
  async function loadNodeRates() {
    if (nodeBusy) return;
    nodeBusy = true;
    try {
      const since = nodeSamples.length ? nodeSamples[nodeSamples.length - 1].t : undefined;
      const fresh = await (await fetch('/api/metrics' + (since !== undefined ? '?since=' + since : ''))).json();
      nodeSamples = nodeSamples.concat(fresh);
      const last = nodeSamples.length ? nodeSamples[nodeSamples.length - 1].t : 0;
      nodeSamples = nodeSamples.filter(s => s.t >= last - NODE_WINDOW_S);
    } catch (_) {
    } finally { nodeBusy = false; }
    drawNodeRates();
  }
  function drawNodeRates() {
    if (typeof Charts === 'undefined') return;
    const last = nodeSamples.length ? nodeSamples[nodeSamples.length - 1] : null;
    const clock = (t) => last ? new Date(new Date(last.at).getTime() - (last.t - t) * 1000)
      .toLocaleTimeString('uk', { hour: '2-digit', minute: '2-digit', second: '2-digit' }) : '';
    const nodes = [...new Set(nodeSamples.flatMap(s => Object.keys(s.node_rates || {})))].sort();
    const color = (i) => `var(--series-${(i % 4) + 1})`;
    const rate = nodes.map((n, i) => ({ name: n, color: color(i),
      points: nodeSamples.map(s => [s.t, (s.node_rates || {})[n] ?? null]) }));
    const queue = nodes.map((n, i) => ({ name: n, color: color(i),
      points: nodeSamples.map(s => [s.t, (s.node_queued || {})[n] ?? 0]) }));
    const num = (v) => Math.round(v).toLocaleString('uk');
    Charts.lineChart($('chart-node-rate'), { series: rate, xFmt: clock, yFmt: num, height: 200, label: 'Запис по вузлах',
      empty: 'Немає запису по вузлах (генератор на паузі або без Citus)' });
    Charts.lineChart($('chart-node-queue'), { series: queue, xFmt: clock, yFmt: num, height: 160, label: 'Черги вузлів' });
  }

  // ---- Переповнення черги: сповіщення в шапці (на всіх вкладках) і дії тут ----
  const ACTION_UA = { clear: 'Очистити чергу вузла', disk: 'Вивантажити на диск', redistribute: 'Перерозподілити на інші вузли' };
  let overflow = null;
  function overflowText(o) {
    const pct = Math.floor(o.used * 100 / o.limit);
    const where = o.node ? `вузол ${o.node} не приймає запис, у його черзі ${fmt(o.node_rows)} рядків`
                         : 'координатор недоступний або БД не встигає за джерелом';
    return [el('b', {}, o.level === 'full' ? `Черга повна (${fmt(o.used)} з ${fmt(o.limit)})` : `Черга заповнена на ${pct} %`),
            document.createTextNode(` — ${where}, з ${time(o.since)}.` +
              (o.level === 'full' ? ' Джерело пригальмовано (backpressure).' : ''))];
  }
  async function loadOverflow() {
    try {
      const st = await (await fetch('/api/generator')).json();
      overflow = st.overflow;
      $('journal-header').hidden = st.journal_ok !== false;
      for (const id of ['overflow-header', 'overflow-res']) {
        const box = $(id);
        box.hidden = !overflow;
        if (!overflow) continue;
        box.classList.toggle('full', overflow.level === 'full');
        $(id + '-text').replaceChildren(...overflowText(overflow));
      }
      document.querySelectorAll('[data-overflow]').forEach((b) => {
        b.hidden = !overflow || !overflow.actions.includes(b.dataset.overflow);
      });
    } catch (_) {}
  }
  document.querySelectorAll('[data-overflow]').forEach((b) => b.addEventListener('click', async () => {
    if (!overflow || !overflow.node) return;
    const action = b.dataset.overflow, node = overflow.node;
    let confirm = false;
    if (action === 'clear') {
      if (!window.confirm(`Відкинути назавжди всі рядки, що чекають вузла ${node} (у пам'яті й на диску)? ` +
                          'Їх не буде записано в БД.')) return;
      confirm = true;
    }
    b.disabled = true;
    try {
      const r = await fetch('/api/generator/overflow', { method: 'POST', headers: { 'Content-Type': 'application/json' },
                                                         body: JSON.stringify({ action, node, confirm }) });
      const body = await r.json();
      alert(r.ok ? body.message : `${ACTION_UA[action]}: ${body.detail}`);
    } catch (e) { alert(`${ACTION_UA[action]}: ${e}`); }
    finally { b.disabled = false; loadOverflow(); if (tabActive()) refresh(); }
  }));
  $('overflow-goto').addEventListener('click', () => document.querySelector('#tabs button[data-tab="resilience"]').click());
  $('overflow-policy').addEventListener('change', async (ev) => {
    const r = await fetch('/api/generator', { method: 'PUT', headers: { 'Content-Type': 'application/json' },
                                              body: JSON.stringify({ overflow_policy: ev.target.value }) });
    if (!r.ok) alert((await r.json()).detail);
    loadGen();
  });

  const refresh = () => { loadNodes(); loadGen(); loadBreakers(); loadEvents(); loadNodeRates(); };
  document.querySelector('#tabs button[data-tab="resilience"]').addEventListener('click', refresh);
  setInterval(() => { if (tabActive()) refresh(); }, 2000);
  setInterval(loadOverflow, 2000);

  // Банер на всіх вкладках: що зараз недоступно і що через це не працює
  const BREAKER_EFFECT = {
    Elasticsearch: 'Elasticsearch недоступний — пошук спрощений (у БД, без морфології й опечаток), схожі місії не працюють; список і картки — з БД',
    Redis: 'Redis недоступний — пошук працює без кешу',
  };
  async function loadOutages() {
    try {
      // «Останні запити» читаються з Redis: цей легкий запит дає запобіжнику Redis помітити відмову
      // й одужання, навіть коли ніхто не шукає (помилку сервер ковтає й повертає порожній список)
      await fetch('/api/search/recent?limit=1').catch(() => null);
      const [nodes, breakers] = await Promise.all([
        fetch('/api/cluster/health').then((r) => r.json()),
        fetch('/api/cluster/breakers').then((r) => r.json()),
      ]);
      const parts = [];
      for (const n of nodes) {
        if (n.up) continue;
        const name = n.node.replace(/:\d+$/, '');
        parts.push(n.role === 'coordinator'
          ? `${name} недоступний — запис чекає в буфері, список і пошук — з Elasticsearch`
          : `${name} недоступний — його місії показуємо з Elasticsearch, запис для нього чекає в черзі`);
      }
      for (const b of breakers) {
        if (b.state === 'closed') continue;
        parts.push((BREAKER_EFFECT[b.name] || `${b.name} недоступний`) +
          (b.state === 'open' ? ` (запобіжник відкрито, перевірка через ${Math.ceil(b.retry_in_s)} с)` : ' (пробний запит)'));
      }
      const box = $('outage-header');
      box.hidden = !parts.length;
      if (parts.length) {
        const text = $('outage-header-text'); text.replaceChildren();
        parts.forEach((p, i) => { if (i) text.appendChild(el('br')); text.appendChild(el('b', {}, '⚠ ')); text.append(p); });
      }
    } catch (_) {
      const box = $('outage-header'); box.hidden = false;
      $('outage-header-text').textContent = '⚠ Застосунок не відповідає';
    }
  }
  $('outage-goto').addEventListener('click', () => document.querySelector('#tabs button[data-tab="resilience"]').click());
  loadOutages();
  setInterval(loadOutages, 2000);
  loadOverflow();
})();
