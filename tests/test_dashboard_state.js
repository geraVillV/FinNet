// Prueba del comportamiento del script de la interfaz, sin servicios externos.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');

const html = fs.readFileSync('finnet/templates/dashboard.html', 'utf8');
const script = html.match(/<script>([\s\S]*?)<\/script>/)[1];

async function run(history, series = async () => ({ ok: true, json: async () => ({ markets: [], points: [], error: null }) })) {
  const elements = new Map();
  const document = {
    getElementById(id) {
      if (!elements.has(id)) elements.set(id, {
        innerHTML: '', textContent: '', value: '',
        classList: { toggle() {}, add() {}, remove() {} },
        addEventListener(type, handler) { this[type] = handler; }, querySelectorAll() { return []; },
      });
      return elements.get(id);
    },
    querySelectorAll() { return []; },
  };
  const fetch = async url => url.startsWith('/api/series') ? series(url) : ({ ok: true, json: async () => url.startsWith('/api/history')
    ? history : { health_status: 'LIVE', markets: [], opportunities_count: 0, error: null } });
  document.getElementById('episodes-tbody');
  document.getElementById('cost-chart-box').innerHTML = 'Cargando serie histórica...';
  const context = vm.createContext({ document, fetch, setInterval() {}, setTimeout() {}, console });
  vm.runInContext(script, context);
  await new Promise(resolve => setImmediate(resolve));
  elements.context = context;
  return elements;
}

(async () => {
  const failed = await run({ error: 'base no disponible' });
  assert.match(failed.get('episodes-tbody').innerHTML, /base no disponible/);
  const empty = await run({ error: null, stats: { total_episodes: 0, positive_evaluations: 0, valid_evaluations: 0, total_evaluations: 0 }, latest_summary: null, recent_evaluations: [], reason_breakdown: [], summaries: [], episodes: [] });
  assert.equal(empty.get('hist-coverage').textContent, 'Desconocida');
  assert.match(empty.get('episodes-tbody').innerHTML, /Aún no se han registrado/);
  const apiError = await run({ error: null }, async () => ({ ok: true, json: async () => ({ error: 'base no disponible', markets: [], points: [] }) }));
  assert.match(apiError.get('cost-chart-box').innerHTML, /no disponible/i);
  const networkError = await run({ error: null }, async () => { throw new Error('offline'); });
  assert.match(networkError.get('cost-chart-box').innerHTML, /no disponible/i);
  const httpError = await run({ error: null }, async () => ({ ok: false, status: 503, json: async () => ({ markets: [], points: [], error: null }) }));
  assert.match(httpError.get('cost-chart-box').innerHTML, /no disponible/i);
  assert.match(empty.get('cost-chart-box').innerHTML, /muestras válidas/i);
  let resolveSeries;
  const loading = await run({ error: null }, () => new Promise(resolve => { resolveSeries = resolve; }));
  assert.match(loading.get('cost-chart-box').innerHTML, /cargando/i);
  resolveSeries({ ok: true, json: async () => ({ markets: [], points: [], error: null }) });
  await new Promise(resolve => setImmediate(resolve));
  assert.match(loading.get('cost-chart-box').innerHTML, /muestras válidas/i);
  let attempts = 0;
  const retry = await run({ error: null }, async () => ++attempts === 1
    ? { ok: false, status: 503 }
    : { ok: true, json: async () => ({ markets: [], points: [], error: null }) });
  assert.match(retry.get('cost-chart-box').innerHTML, /no disponible/i);
  retry.get('manual-refresh-btn').click();
  await new Promise(resolve => setImmediate(resolve));
  assert.match(retry.get('cost-chart-box').innerHTML, /muestras válidas/i);
  const points = [
    { combined_cost: '1.01', best_ask_sum: '1.00', evaluated_at: '2026-12-15T12:00:00Z' },
    { combined_cost: '1.02', best_ask_sum: '1.01', evaluated_at: '2026-12-15T12:00:05Z' },
  ];
  const good = { ok: true, json: async () => ({ markets: [], points, error: null }) };
  let calls = 0;
  const stale = await run({ error: null }, async () => ++calls === 1 ? good : { ok: false, status: 503 });
  assert.match(stale.get('cost-chart-box').innerHTML, /<svg/);
  stale.get('manual-refresh-btn').click();
  await new Promise(resolve => setImmediate(resolve));
  assert.match(stale.get('cost-chart-box').innerHTML, /no disponible/i);
  stale.get('zoom-toggle-btn').click();
  assert.match(stale.get('cost-chart-box').innerHTML, /no disponible/i);
  let oldResponse;
  let sequence = 0;
  const race = await run({ error: null }, () => ++sequence === 1
    ? new Promise(resolve => { oldResponse = resolve; })
    : Promise.resolve(good));
  race.get('manual-refresh-btn').click();
  await new Promise(resolve => setImmediate(resolve));
  assert.match(race.get('cost-chart-box').innerHTML, /<svg/);
  oldResponse({ ok: false, status: 503 });
  await new Promise(resolve => setImmediate(resolve));
  assert.match(race.get('cost-chart-box').innerHTML, /<svg/);
  console.log('Series: carga, vacío, errores de API, HTTP y red, y reintento verificados');
  console.log('Estados de historial: error, vacío y cobertura desconocida verificados');
})().catch(error => { console.error(error); process.exitCode = 1; });
