'use strict';
const pages = [
  ['overview', 'Overview', '◫'], ['workspace', 'Research Workspace', '◇'],
  ['orchestrator', 'Research Orchestrator', '◉'], ['strategy-lab', 'Strategy Research Lab', '◩'], ['backtesting', 'Backtesting Terminal', '↗'], ['council', 'AI Research Council', '◎'],
  ['macro', 'Macro Intelligence', '◈'], ['economic-events', 'Economic Calendar & Event Research', '◷'], ['forecasting', 'Forecasting Lab', '∿'], ['data-engine', 'Data Engine Lab', '▤'], ['market-data', 'Market Data', '◫'],
  ['history', 'Experiment History', '◷'], ['providers', 'Provider Settings', '⚙'],
  ['security', 'Security & Admission', '⬡'],
];
const descriptions = {
  overview: 'Local readiness and recent synthetic research.',
  workspace: 'Inspect the approved fixture and choose an offline research workflow.',
  orchestrator: 'Run bounded research cycles on the verified synthetic Strategy Lab fixture.',
  'strategy-lab': 'Run bounded synthetic strategy comparisons with chronological validation.',
  backtesting: 'Compare sealed development simulations and inspect simulated fills.',
  council: 'Inspect verified opinions from the seven research roles.',
  'economic-events': 'Inspect official release timing and synthetic event research.',
  'market-data': 'Review verified hourly BTC/USDT candle captures.',
  macro: 'Inspect release timing, revisions, and macro evidence available at a research timestamp.',
  forecasting: 'Compare matched development outcomes and forecast errors.',
  'data-engine': 'Compare the verified reference, Polars, and DuckDB benchmarks.',
  history: 'Search job state, configurations, and verified experiment records.',
  providers: 'Inspect server-side profiles, routing, budgets, and credential readiness.',
  security: 'Inspect independent historical gates and local execution restrictions.',
};
const main = document.querySelector('#content');
const navigation = document.querySelector('#navigation');
let current = 'overview', generation = 0, chartHandles = [], selectedJob = null;
let refreshTimer;
const byId = id => pages.find(p => p[0] === id);
const jobViews = {backtest: 'backtesting', council: 'council', forecast: 'forecasting', 'strategy-lab': 'strategy-lab', orchestrator: 'orchestrator'};
const fmt = value => value == null || value === '' ? '—' :
  (typeof value === 'number' ? value.toLocaleString('en', {maximumFractionDigits: 4}) : String(value));
const short = id => id ? id.slice(0, 12) : '—';
function el(name, value, className) {
  const node = document.createElement(name);
  if (value != null) node.textContent = String(value);
  if (className) node.className = className;
  return node;
}
function button(label, handler, style = '') {
  const node = el('button', label, style);
  node.type = 'button';
  node.addEventListener('click', handler);
  return node;
}
function notice(parent, value, failed = false) {
  const node = el('p', value, 'message' + (failed ? ' error' : ''));
  node.setAttribute('role', failed ? 'alert' : 'status');
  parent.append(node);
  return node;
}
function panel(parent, title) {
  const node = el('section', null, 'panel');
  node.append(el('h2', title));
  parent.append(node);
  return node;
}
function table(parent, headers, rows) {
  const wrap = el('div', null, 'table-wrap');
  const t = el('table');
  const head = t.createTHead().insertRow();
  for (const header of headers) {
    const th = el('th', header);
    th.scope = 'col';
    head.append(th);
  }
  const body = t.createTBody();
  for (const row of rows) {
    const tr = body.insertRow();
    for (const value of row) {
      const td = tr.insertCell();
      if (value instanceof Node) td.append(value);
      else td.textContent = fmt(value);
      if (value instanceof Node && value.classList.contains('summary')) td.classList.add('summary');
    }
  }
  wrap.append(t);
  parent.append(wrap);
  return t;
}
function options(label, values) {
  const wrapper = el('label', label);
  const select = el('select');
  for (const v of values) select.add(new Option(v[1], v[0], false, !!v[2]));
  wrapper.append(select);
  return {wrapper, select};
}
function stateLabel(state) { return el('span', state, `state ${state.toLowerCase()}`); }
function chart(parent, series, labels = null) {
  const active = series.filter(s => s.points.length);
  if (!window.LightweightCharts || !active.length) {
    notice(parent, !window.LightweightCharts ? 'Verified chart assets are unavailable.' : 'No chartable results yet.');
    return;
  }
  const area = el('div', null, 'chart');
  area.setAttribute('aria-label', 'Research chart');
  parent.append(area);
  const view = LightweightCharts.createChart(area, {
    height: 228, autoSize: true,
    layout: {background: {color: '#111b2b'}, textColor: '#9aacc5'},
    grid: {vertLines: {color: '#243249'}, horzLines: {color: '#243249'}},
    timeScale: labels ? {tickMarkFormatter: time => labels[time - 1] || ''} : {timeVisible: true},
    localization: labels ? {timeFormatter: time => labels[time - 1] || ''} : {},
    rightPriceScale: {borderColor: '#243249'},
  });
  chartHandles.push(view);
  for (const s of active) {
    const deduplicated = new Map();
    for (const p of s.points) {
      const stamp = typeof p.x === 'number' ? p.x : Math.floor(Date.parse(p.x) / 1000);
      if (Number.isFinite(stamp) && p.y != null && Number.isFinite(Number(p.y))) {
        deduplicated.set(stamp, Number(p.y));
      }
    }
    const points = [...deduplicated.entries()].sort((a, b) => a[0] - b[0]).map(([time, value]) => ({time, value}));
    view.addSeries(LightweightCharts.LineSeries, {title: s.label, color: s.color, lineWidth: 2}).setData(points);
  }
  view.timeScale().fitContent();
}
const errors = {
  authentication_required: 'Open the one-time URL from the terminal launcher.',
  invalid_launch_token: 'This launch token is invalid or already used.',
  engine_unavailable: 'Blocked · The requested engine is unavailable.',
  unsupported_engine_strategy: 'Blocked · S2 is available only with the reference engine.',
  unsupported_council_strategy: 'Blocked · The council workflow uses an S1 development observation.',
  unsupported_forecast_configuration: 'Blocked · The offline benchmark uses the reference configuration.',
  artifact_integrity_failed: 'Blocked · The selected artifact failed verification.',
  job_result_unavailable: 'Blocked · This job has no completed result.',
  provider_configuration_invalid: 'Blocked · The configured provider file failed local validation.',
  invalid_research_configuration: 'Choose at most three parameter combinations within the run budget.',
  queue_full: 'Blocked · The local job queue is full.',
  worker_failed: 'The offline worker failed. Review the selected engine and workspace.',
  worker_timeout: 'The offline worker reached its elapsed-time limit.',
};
async function api(path, body) {
  const headers = body === undefined ? {} : {'Content-Type': 'application/json', 'X-AQ-Local': '1'};
  const response = await fetch('/api/v1' + path, {
    method: body === undefined ? 'GET' : 'POST', credentials: 'same-origin', headers,
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  const value = await response.json();
  if (!response.ok) {
    const error = new Error(value.error || 'operation_failed');
    error.detail = value.message;
    throw error;
  }
  return value;
}
const message = err => errors[err.message] || 'The terminal could not complete this operation.';
async function evidence(section, parent, job) {
  try {
    return (await api('/evidence/' + section + (job ? '?job_id=' + encodeURIComponent(job) : ''))).data;
  } catch (err) {
    notice(parent, message(err), true);
    return null;
  }
}
async function withNotice(parent, action) {
  try { return await action(); }
  catch (err) { notice(parent, message(err), true); return null; }
}
function header(parent, page) {
  const node = el('div', null, 'heading');
  node.append(el('h1', byId(page)[1]), el('p', descriptions[page]));
  parent.append(node);
}
function cards(parent, items) {
  const grid = el('div', null, 'grid');
  for (const [key, value] of items) {
    const card = el('section', null, 'card');
    card.append(el('h2', key), el('strong', value));
    grid.append(card);
  }
  parent.append(grid);
}
function linkJob(job, target = 'backtesting') {
  return button(short(job.id), () => { selectedJob = job.id; go(target, true); }, 'link');
}
function jobTable(parent, jobs) {
  if (!jobs.length) { notice(parent, 'No jobs yet. Start a synthetic workflow in Research Workspace.'); return; }
  table(parent, ['Job', 'Created UTC', 'Workflow', 'Strategy', 'Engine', 'State', 'Progress', 'Seconds', 'Result'], jobs.map(j => [
    linkJob(j, jobViews[j.spec.kind]),
    j.created, j.spec.kind, j.spec.strategy, j.spec.engine, stateLabel(j.state), j.stage, j.duration,
    j.state === 'failed' ? (errors[j.error] || j.error) : j.state === 'completed' ? 'Verified on load' : '—',
  ]));
}
function jobForm(parent, defaultKind, defaultEngine) {
  const node = panel(parent, 'Run synthetic research');
  const form = el('form', null, 'controls');
  const dataset = options('Dataset', [['xauusd-fixture', 'XAU/USD · synthetic fixture']]);
  const workflow = options('Workflow', [['backtest', 'Backtest', defaultKind === 'backtest'],
    ['council', 'Offline council', defaultKind === 'council'], ['forecast', 'Baseline forecast', defaultKind === 'forecast']]);
  const strategy = options('Strategy', [['S0','S0'], ['S1','S1', true], ['S2','S2 · research-only']]);
  const engine = options('Engine', [['stdlib-reference', 'Reference', defaultEngine !== 'nautilus'],
    ['nautilus', 'NautilusTrader 1.231.0', defaultEngine === 'nautilus']]);
  const launch = el('button', 'Start synthetic job', 'primary');
  launch.type = 'submit';
  const status = el('div');
  status.setAttribute('aria-live', 'polite');
  form.append(dataset.wrapper, workflow.wrapper, strategy.wrapper, engine.wrapper, launch);
  form.addEventListener('submit', async event => {
    event.preventDefault();
    launch.disabled = true;
    status.replaceChildren();
    // Log the selected configuration and use the fixed synthetic dataset.
    try {
      const {job, reused} = await api('/jobs', {kind: workflow.select.value, dataset: dataset.select.value,
        strategy: strategy.select.value, engine: engine.select.value});
      selectedJob = job.id;
      notice(status, reused ? 'Existing job reused.' : 'Job queued.');
      track(job.id, status);
    } catch (err) { notice(status, message(err), true); }
    finally { launch.disabled = false; }
  });
  node.append(form, status);
}
function track(id, parent) {
  const status = el('p', '', 'muted');
  status.setAttribute('role', 'status');
  parent.append(status);
  const cancel = button('Cancel job', async () => {
    cancel.disabled = true;
    await withNotice(parent, () => api('/jobs/' + id + '/cancel', {}));
  });
  parent.append(cancel);
  async function tick() {
    if (!parent.isConnected) return;
    try {
      const j = await api('/jobs/' + id);
      status.textContent = `${j.state} · ${j.stage}${j.error ? ' · ' + (errors[j.error] || j.error) : ''}`;
      if (['completed', 'cancelled', 'failed'].includes(j.state)) {
        cancel.remove();
        if (j.state === 'completed') {
          const target = jobViews[j.spec.kind];
          parent.append(button('Load verified result', () => { selectedJob = id; go(target, true); }));
        }
      } else refreshTimer = setTimeout(tick, 300);
    } catch (err) { status.textContent = message(err); cancel.remove(); }
  }
  tick();
}
const views = {
  async overview(parent) {
    const [health, jobs, sec] = await Promise.all([api('/health'), api('/jobs'), api('/security')]);
    cards(parent, [['Application', health.status], ['Research engines', health.engines.nautilus ? '2 available' : '1 available'],
      ['Completed jobs', jobs.filter(j => j.state === 'completed').length],
      ['Historical access', sec.data.historical_execution ? 'Enabled' : 'Closed']]);
    const readiness = panel(parent, 'System readiness');
    table(readiness, ['Dependency', 'Installed version'], Object.entries(health.dependencies));
    jobTable(panel(parent, 'Recent jobs'), jobs.slice(0, 6));
    const gate = panel(parent, 'Historical admission');
    table(gate, ['Gate', 'State'], sec.data.gates.map(g => [g.gate, stateLabel(g.status)]));
  },
  async workspace(parent) {
    const datasets = (await api('/datasets')).data;
    const provenance = panel(parent, 'Verified dataset');
    table(provenance, ['Dataset', 'Rows', 'Visible partition', 'SHA-256'],
      datasets.map(d => [d.symbol + ' · ' + d.scope, d.rows, d.visible_partition, el('code', d.sha256, 'mono')]));
    notice(provenance, 'The terminal displays synthetic development results. Holdout remains separate.');
    jobForm(parent, 'backtest');
  },
  async backtesting(parent) {
    jobForm(parent, 'backtest');
    const results = await evidence('simulations', parent, selectedJob);
    if (!results?.length) { if (results) notice(parent, 'No verified development simulations yet.'); return; }
    const compare = panel(parent, 'Development strategy comparison');
    table(compare, ['Strategy', 'Split', 'Engine', 'Mode', 'Net P&L USD', 'Drawdown USD', 'Closed trades', 'Denials'],
      results.map(r => [r.strategy, r.split, r.engine, r.execution_mode, r.metrics.net_pnl_usd,
        r.metrics.drawdown_usd, r.metrics.closed_trades, r.metrics.rejections]));
    const view = panel(parent, 'Equity and drawdown');
    const picker = options('Simulation', results.map(r => [r.id, r.strategy + ' · ' + r.split + ' · ' + short(r.id)]));
    view.append(picker.wrapper);
    const detail = el('div');
    view.append(detail);
    let localChart = [];
    function draw() {
      for (const handle of localChart) { handle.remove(); chartHandles = chartHandles.filter(h => h !== handle); }
      detail.replaceChildren();
      const before = chartHandles.length;
      const r = results.find(row => row.id === picker.select.value);
      chart(detail, [{label: 'Equity', color: '#6ce2ca', points: r.equity.map(p => ({x: p.utc,y: p.equity}))},
        {label: 'Drawdown', color: '#6c9cff', points: r.equity.map(p => ({x: p.utc,y: p.drawdown}))}]);
      localChart = chartHandles.slice(before);
      table(detail, ['Fill UTC', 'Side', 'Price'], r.fills.map(f => [f.utc, f.side, f.price]));
      if (!r.fills.length) detail.append(el('p', 'No fills in this development run.', 'muted'));
      if (r.denials.length) table(detail, ['Denied UTC', 'Reason'], r.denials.map(d => [d.utc, d.reason]));
    }
    picker.select.addEventListener('change', draw);
    draw();
  },
  async council(parent) {
    jobForm(parent, 'council');
    const data = await evidence('council', parent, selectedJob);
    if (!data?.length) { if (data) notice(parent, 'No verified council runs for synthetic development yet.'); return; }
    for (const run of data) {
      const view = panel(parent, 'Council run ' + short(run.id));
      view.append(el('p', run.created_utc + ' · experiment ' + short(run.experiment_id), 'muted'));
      table(view, ['Role', 'Mode', 'Latency ms', 'Tokens', 'Model', 'Observation / status'],
        run.opinions.map(o => [o.role, o.mode, o.latency_ms, o.tokens, o.model,
          el('span', o.summary || o.error || '—', 'summary')]));
    }
  },
  async forecasting(parent) {
    jobForm(parent, 'forecast');
    const aligned = await withNotice(parent, () => api('/forecasts/aligned-comparison'));
    if (!parent.isConnected) return;
    if (aligned) {
      const view = panel(parent, 'Matched-origin CPU forecast comparison');
      notice(view, `Synthetic aligned development · ${aligned.matched_origins} origins · ${aligned.horizon_minutes} minute horizon`);
      table(view, ['Model', 'Status', 'MAE', 'RMSE', 'Direction', 'Forecast coverage', 'Interval coverage', 'Mean latency (ms)'],
        aligned.models.map(m => [m.model, m.status, m.scores?.mae, m.scores?.rmse,
          m.scores?.direction_accuracy, m.coverage, m.interval_coverage, m.mean_latency_ms]));
      const available = aligned.models.filter(m => m.rows.length);
      const target = available[0]?.rows || [];
      chart(view, [{label: 'Actual', color: '#d6e4f5', points: target.map(r => ({x: r.resolved_at, y: r.actual}))},
        ...available.map((m, i) => ({label: m.model, color: ['#55d4c4', '#f5b971', '#a5a9ff'][i],
          points: m.rows.map(r => ({x: r.resolved_at, y: r.prediction}))}))]);
    }
    const data = await evidence('forecasts', parent, selectedJob);
    if (!data?.length) { if (data) notice(parent, 'No verified forecast benchmark yet.'); return; }
    for (const record of data.slice(0, 5)) {
      const view = panel(parent, 'Benchmark ' + short(record.id));
      view.append(el('p', `${record.matched}/${record.eligible} matched origins · ${record.horizon}m · ${record.statistic}`, 'muted'));
      table(view, ['Model', 'Mode', 'Matched', 'MAE', 'RMSE', 'Direction', 'Interval coverage', 'Latency ms'],
        record.models.map(m => [m.model, m.unavailable ? 'Unavailable' : m.mode, m.matched,
          m.metrics.mae,m.metrics.rmse,m.metrics.direction_accuracy,m.coverage,m.latency_ms]));
      const grouped = new Map();
      for (const point of record.points) {
        const key = point.model + ' · ' + point.scenario;
        if (!grouped.has(key)) grouped.set(key, []);
        grouped.get(key).push(point);
      }
      const selector = options('Forecast series', [...grouped.keys()].map(k => [k, k]));
      view.append(selector.wrapper);
      const target = el('div');
      view.append(target);
      let localChart = [];
      function draw() {
        for (const handle of localChart) { handle.remove(); chartHandles = chartHandles.filter(h => h !== handle); }
        target.replaceChildren();
        const before = chartHandles.length;
        const points = grouped.get(selector.select.value) || [];
        chart(target, [{label: 'Forecast', color: '#6c9cff', points: points.map(p => ({x:p.target,y:p.point}))},
          {label: 'Outcome', color: '#6ce2ca', points: points.map(p => ({x:p.target,y:p.actual}))}]);
        localChart = chartHandles.slice(before);
      }
      selector.select.addEventListener('change', draw);
      draw();
    }
  },
  async 'data-engine'(parent) {
    const data = await evidence('analytics', parent);
    if (!data?.length) { if (data) notice(parent, 'Data Engine Lab is unavailable. Supply an approved benchmark directory and checksum at launch.'); return; }
    const view = panel(parent, 'Verified benchmark comparisons');
    table(view, ['Rows', 'Backend', 'Aggregation s', 'Count query s', 'Rows/sec', 'Peak RSS MiB', 'Compression', 'Parity'],
      data.flatMap(d => d.backends.map(b => [d.rows, b.backend, b.aggregation_s,b.query_s,b.throughput,
        b.rss_bytes == null ? null : b.rss_bytes / 1048576, d.compression,d.parity ? 'Verified' : 'Failed'])));
    const throughput = panel(parent, 'Warm aggregation throughput');
    chart(throughput, ['reference','polars','duckdb'].map((name, index) => ({
      label: name, color: ['#9aacc5','#6c9cff','#6ce2ca'][index],
      points: [...data].sort((a,b) => a.rows - b.rows).map((d, i) => ({
        x: i + 1, y: d.backends.find(b => b.backend === name)?.throughput
      })),
    })), [...data].sort((a,b) => a.rows - b.rows).map(d => fmt(d.rows)));
    const integrity = panel(parent, 'Dataset manifests');
    table(integrity, ['Rows', 'Manifest', 'Duplicates', 'Missing minutes', 'Parquet bytes'],
      data.map(d => [d.rows, el('code', d.manifest,'mono'), d.quality.exact_duplicates,d.quality.missing_minutes,d.bytes]));
  },
  async history(parent) {
    const results = await api('/jobs');
    const jobs = panel(parent, 'Job history');
    const label = el('label', 'Search jobs');
    const field = el('input');
    field.type = 'search';
    label.append(field);
    jobs.append(label);
    const listing = el('div');
    jobs.append(listing);
    function filter() {
      listing.replaceChildren();
      jobTable(listing, results.filter(j => [j.id,j.spec.kind,j.spec.strategy,j.spec.engine,j.state,j.created]
        .join(' ').toLowerCase().includes(field.value.trim().toLowerCase())));
    }
    field.addEventListener('input', filter);
    filter();
    const runs = await evidence('experiments', parent);
    const records = panel(parent, 'Verified research experiments');
    if (!runs?.length) { if (runs) notice(records, 'No verified experiment records yet.'); return; }
    const experimentLabel = el('label', 'Search experiments');
    const experimentQuery = el('input');
    experimentQuery.type = 'search';
    experimentLabel.append(experimentQuery);
    const matches = el('div');
    records.append(experimentLabel, matches);
    function filterExperiments() {
      matches.replaceChildren();
      const visible = runs.filter(r => [r.id,r.observation_id,r.strategy,r.status,r.created_utc]
        .join(' ').toLowerCase().includes(experimentQuery.value.trim().toLowerCase()));
      if (!visible.length) { notice(matches, 'No matching experiments.'); return; }
      table(matches, ['Run', 'Created UTC', 'Development observation', 'Strategy', 'Status', 'Structures', 'Resolved forecasts'],
        visible.map(r => [short(r.id), r.created_utc, short(r.observation_id), r.strategy,
          r.status,r.structures,r.resolved_forecasts]));
    }
    experimentQuery.addEventListener('input', filterExperiments);
    filterExperiments();
  },
  async providers(parent) {
    const gatewayPanel = panel(parent, 'Gateway Connection (Automatic Routing)');
    const form = el('div', null, 'controls');
    const urlWrap = el('label', 'API Base URL');
    const urlInput = el('input');
    urlInput.type = 'url';
    urlInput.value = 'http://127.0.0.1:20128/v1';
    urlInput.placeholder = 'http://127.0.0.1:20128/v1';
    urlInput.required = true;
    urlWrap.append(urlInput);

    const keyWrap = el('label', 'API Key (session-only)');
    const keyInput = el('input');
    keyInput.type = 'password';
    keyInput.placeholder = 'Enter gateway API key';
    keyInput.autocomplete = 'off';
    keyWrap.append(keyInput);

    const routingNote = el('p', 'Routing: Automatic gateway-managed routing (9Router or OpenAI-compatible gateway).', 'muted');
    const adv = el('details');
    adv.append(el('summary', 'Advanced Settings'));
    const tierSelect = options('Billing tier', [['free', 'Free'], ['subscription', 'Subscription'], ['paid', 'Paid (budget-controlled)']]);
    const budgetWrap = el('label', 'Spending budget (nano-USD)');
    const budgetInput = el('input');
    budgetInput.type = 'number';
    budgetInput.min = '0';
    budgetInput.value = '0';
    budgetWrap.append(budgetInput);
    const modelWrap = el('label', 'Route / Model override (optional)');
    const modelInput = el('input');
    modelInput.type = 'text';
    modelInput.placeholder = 'Leave blank for gateway-managed routing';
    modelWrap.append(modelInput);
    const aliasesWrap = el('label', 'Allowed response model IDs for local combos (optional)');
    const aliasesInput = el('input');
    aliasesInput.type = 'text';
    aliasesInput.placeholder = 'Comma-separated upstream model IDs';
    aliasesWrap.append(aliasesInput);
    const headroomWrap = el('label', 'Additional token capacity per request');
    const headroomInput = el('input');
    headroomInput.type = 'number';
    headroomInput.min = '0'; headroomInput.max = '16384'; headroomInput.value = '512';
    headroomWrap.append(headroomInput);
    const timeoutWrap = el('label', 'Gateway timeout (seconds)');
    const timeoutInput = el('input');
    timeoutInput.type = 'number';
    timeoutInput.min = '1'; timeoutInput.max = '60';
    timeoutInput.placeholder = '60 local / 10 remote';
    timeoutWrap.append(timeoutInput);
    const outputField = (label, defaultValue) => {
      const wrapper = el('label', label);
      const input = el('input');
      input.type = 'number';
      input.min = '1'; input.max = '16384'; input.value = defaultValue;
      wrapper.append(input);
      return {wrapper, input};
    };
    const councilOutput = outputField('Council output tokens', '1024');
    const proposalOutput = outputField('Proposal output tokens', '2048');
    const outputParameter = options('Gateway output limit parameter', [
      ['max_tokens', 'max_tokens'], ['max_completion_tokens', 'max_completion_tokens'],
    ]);
    adv.append(tierSelect.wrapper, budgetWrap, modelWrap, aliasesWrap, headroomWrap, timeoutWrap,
      councilOutput.wrapper, proposalOutput.wrapper, outputParameter.wrapper);

    const statusBox = el('div');
    const btnRow = el('div', null, 'controls');

    const runAction = async (path, payload, onOk) => {
      statusBox.replaceChildren();
      try {
        const result = await api(path, payload);
        onOk(result);
      } catch (err) {
        notice(statusBox, err.detail || err.message || 'Gateway request failed.', true);
      }
    };

    const testBtn = button('Test Connection', () => runAction('/providers/test', {
      base_url: urlInput.value.trim(),
      secret: keyInput.value,
      model: modelInput.value.trim(),
    }, (result) => {
      const d = result.data;
      const routeInfo = d.resolved_model ? `route: ${d.resolved_model}` : `${d.model_count} model(s) available`;
      notice(statusBox, `Connection OK (${routeInfo}) · Model discovery only`);
    }));

    const saveBtn = button('Save & Connect', () => runAction('/providers/connect', {
      base_url: urlInput.value.trim(),
      secret: keyInput.value,
      tier: tierSelect.select.value,
      cost_nano_usd: Number(budgetInput.value || 0),
      reservation_headroom_tokens: Number(headroomInput.value || 0),
      timeout_seconds: timeoutInput.value ? Number(timeoutInput.value) : null,
      max_output_tokens: Number(councilOutput.input.value),
      proposal_max_output_tokens: Number(proposalOutput.input.value),
      output_token_parameter: outputParameter.select.value,
      model: modelInput.value.trim(),
      response_models: aliasesInput.value.split(',').map(value => value.trim()).filter(Boolean),
    }, (result) => {
      keyInput.value = '';
      show(result.data);
      notice(statusBox, 'Gateway connected and active for AI research features (session-only).');
    }));

    btnRow.append(testBtn, saveBtn);
    form.append(urlWrap, keyWrap);
    gatewayPanel.append(routingNote, form, adv, btnRow, statusBox);

    const target = panel(parent, 'Server-side profiles');
    const controls = el('div', null, 'controls');
    const output = el('div');
    target.append(controls, output);
    function show(data) {
      output.replaceChildren();
      output.append(el('p', `Configured mode: ${data.mode} · terminal execution: ${data.terminal_inference}`, 'muted'));
      table(output, ['Profile', 'Protocol', 'Endpoint', 'Credential', 'Limits R/T/nano-USD', 'Models', 'Aliases', 'Fallback'],
        data.profiles.map(p => [p.id,p.protocol,p.endpoint,p.credential_configured ? 'Configured' : 'Unavailable',
          [p.limits.requests,p.limits.tokens,p.limits.spend_nano_usd].join(' / '),
          p.models.join(', '), Object.entries(p.aliases).map(v => v.join(' → ')).join(', '),p.fallback]));
      const routes = panel(output, 'Role routing');
      table(routes, ['Role', 'Ordered candidates'], Object.entries(data.routes).map(([role, chain]) => [
        role, chain.map(r => r.provider + '/' + r.model).join(' → '),
      ]));
    }
    controls.append(button('Validate saved configuration', async () => {
      const result = await withNotice(output, () => api('/providers/validate', {}));
      if (result) { show(result.data); notice(output, 'Configuration verified locally.'); }
    }));
    const result = await withNotice(output, () => api('/providers'));
    if (result) {
      show(result.data);
      const saved = result.data.saved_gateway;
      if (saved) {
        urlInput.value = saved.base_url;
        modelInput.value = saved.model;
        const profile = result.data.profiles.find(profile => profile.id === 'gateway');
        aliasesInput.value = [profile.aliases[saved.model] || []].flat().join(', ');
        headroomInput.value = String(profile.reservation_headroom_tokens);
        timeoutInput.value = String(profile.timeout_seconds);
        councilOutput.input.value = String(profile.max_output_tokens);
        proposalOutput.input.value = String(profile.proposal_max_output_tokens);
        outputParameter.select.value = profile.output_token_parameter;
      }
    }
  },
  async orchestrator(parent) {
    const setup = panel(parent, 'Start a research session');
    const form = el('form', null, 'controls');
    const input = (label, value, type, min, max) => {
      const wrapper = el('label', label);
      const field = el('input');
      field.type = type; field.value = value; field.required = true;
      if (type === 'number') { field.min = min; field.max = max; }
      else field.maxLength = 160;
      wrapper.append(field); form.append(wrapper);
      return field;
    };
    const objective = input('Research objective', 'Compare causal S3 parameters with matched synthetic baselines', 'text');
    const dataset = options('Evidence dataset', [['strategy-lab-v1', 'Mission 21 fixture'],
      ['strategy-lab-aligned-v2', 'Aligned market, macro and forecasts']]);
    const mode = options('Council mode', [['deterministic', 'Deterministic'], ['mock', 'Two mock providers'],
      ['configured-mock', 'Configured Gateway mock'], ['configured-external', 'Authorized external AI']]);
    const prior = options('Reuse verified source session', [['', 'None']]);
    const required = options('Required evidence', [['core', 'Market and structure'], ['macro', 'Include macro'],
      ['forecast', 'Include same-session forecasts'], ['chronos', 'Require Chronos-Bolt']]);
    function updateAligned() {
      const aligned = dataset.select.value === 'strategy-lab-aligned-v2';
      prior.select.disabled = !aligned;
      mode.select.options[2].disabled = !aligned;
      mode.select.options[3].disabled = !aligned;
      required.select.options[3].disabled = !aligned;
      if (!aligned) {
        if (mode.select.value === 'configured-mock' || mode.select.value === 'configured-external') mode.select.value = 'deterministic';
        if (required.select.value === 'chronos') required.select.value = 'core';
        prior.select.value = '';
      }
    }
    dataset.select.addEventListener('change', updateAligned);
    updateAligned();
    form.append(dataset.wrapper, mode.wrapper, required.wrapper, prior.wrapper);
    const cycles = input('Maximum cycles', 3, 'number', 1, 9);
    const experiments = input('Experiment budget', 3, 'number', 0, 9);
    const requests = input('Request budget', 21, 'number', 0, 63);
    const tokens = input('Token budget', 16384, 'number', 0, 100000);
    const costBudget = input('Cost budget (nano-USD)', 0, 'number', 0, 1000000000);
    const runtime = input('Runtime limit (seconds)', 25, 'number', 1, 30);
    function updateRuntimeLimit() {
      const maximum = mode.select.value === 'configured-external' ? 120 : 30;
      runtime.max = maximum;
      if (Number(runtime.value) > maximum) runtime.value = maximum;
    }
    dataset.select.addEventListener('change', updateRuntimeLimit);
    mode.select.addEventListener('change', updateRuntimeLimit);
    const memory = input('Memory limit (MiB)', 256, 'number', 128, 512);
    const launch = el('button', 'Start synthetic session', 'primary');
    launch.disabled = true;
    launch.type = 'submit'; form.append(launch);
    setup.append(form);
    notice(setup, 'Fixed risk policy · One worker · Zero spending · Synthetic observations');
    const status = panel(parent, 'Session progress');
    status.classList.add('session-progress');
    const output = el('div');
    const history = panel(parent, 'Research session history');
    parent.append(output);
    const id = selectedJob;
    const admission = panel(parent, 'Historical admission');
    const security = await api('/security');
    table(admission, ['Gate', 'Status'], security.data.gates.map(gate => [gate.gate, stateLabel(gate.status)]));

    async function list() {
      const jobs = (await api('/jobs')).filter(j => j.spec.kind === 'orchestrator');
      history.replaceChildren(el('h2', 'Research session history'));
      jobTable(history, jobs);
      const previous = prior.select.value;
      prior.select.replaceChildren(new Option('None', ''));
      for (const job of jobs.filter(j => j.state === 'completed' && j.spec.dataset === 'strategy-lab-aligned-v2')) {
        prior.select.add(new Option(short(job.id), job.id));
      }
      if ([...prior.select.options].some(option => option.value === previous)) prior.select.value = previous;
      return jobs;
    }
    async function follow(jobId) {
      if (!parent.isConnected) return;
      const data = await withNotice(status, () => api('/orchestrator/' + jobId));
      if (!data || !parent.isConnected || selectedJob !== jobId) return;
      const {job, trace} = data;
      const terminal = trace.find(r => r.stage === 'terminal')?.output;
      const active = ['running', 'queued'].includes(job.state);
      status.replaceChildren(el('h2', 'Session progress'));
      cards(status, [['Session', short(jobId)], ['Workflow stage', job.stage],
        ['Cycles completed', terminal?.completed_cycles ?? trace.filter(r => r.stage === 'reflection' && r.status === 'completed').length],
        ['Stop reason', terminal?.stop || job.error || (job.state === 'cancelled' ? 'operator_cancelled' : '—')]]);
      if (active) status.append(button('Cancel session', async () => {
        await withNotice(status, () => api('/jobs/' + jobId + '/cancel', {}));
      }));
      if (['interrupted_by_restart', 'terminal_stopped'].includes(job.error)) {
        status.append(button('Resume session', async () => {
          if (await withNotice(status, () => api('/orchestrator/' + jobId + '/resume', {}))) await follow(jobId);
        }));
      }
      drawOrchestration(output, trace, !active);
      if (data.broker_accounting?.length) {
        const diagnostics = panel(output, 'Gateway accounting');
        const rows = data.broker_accounting;
        const charged = rows.reduce((sum, row) => sum + (row.charged_tokens ?? row.reserved_tokens), 0);
        notice(diagnostics, `${rows.length} broker reservations · ${Math.max(0, job.spec.session.token_budget - charged)} session tokens remaining`);
        const details = el('details');
        details.append(el('summary', 'Advanced request diagnostics'));
        table(details, ['Provider', 'Requested route', 'Returned model', 'Estimated', 'Reserved', 'Reported',
          'Reasoning', 'Reconciled charge', 'Reported cost (nano-USD)', 'Latency (ms)', 'Usage status'],
          rows.map(row => [row.provider, row.requested_model, row.returned_model, row.estimated_tokens,
            row.reserved_tokens, row.reported_tokens, row.reasoning_tokens, row.charged_tokens ?? row.reserved_tokens,
            row.reported_cost_nano_usd ?? 'Unavailable', row.latency_ms, row.usage_state || 'legacy']));
        diagnostics.append(details);
      }
      if (active) refreshTimer = setTimeout(() => follow(jobId), 450);
      else await list();
    }
    form.addEventListener('submit', async event => {
      event.preventDefault();
      launch.disabled = true;
      try {
        const sources = ['market', 'structure'];
        if (required.select.value !== 'core') sources.push(required.select.value);
        const external = mode.select.value === 'configured-external';
        const costNano = Number(costBudget.value || 0);
        const job = await withNotice(status, () => api('/orchestrator', {
          dataset: dataset.select.value, objective: objective.value, mode: mode.select.value, required_evidence: sources,
          external_authorized: external,
          paid_authorized: external && costNano > 0,
          enabled_evidence: ['market', 'structure', 'macro', 'forecast', 'memory',
            ...(dataset.select.value === 'strategy-lab-aligned-v2' ? ['chronos'] : [])],
          memory_sessions: prior.select.value ? [prior.select.value] : [],
          max_cycles: Number(cycles.value), experiment_budget: Number(experiments.value),
          request_budget: Number(requests.value), token_budget: Number(tokens.value),
          cost_budget: costNano,
          wall_seconds: Number(runtime.value), memory_mib: Number(memory.value),
        }));
        if (job) { selectedJob = job.id; clearTimeout(refreshTimer); await list(); await follow(job.id); }
      } finally { launch.disabled = false; }
    });
    const jobs = await list();
    selectedJob = jobs.some(j => j.id === id) ? id : jobs[0]?.id;
    launch.disabled = false;
    if (selectedJob) await follow(selectedJob);
  },
  async 'strategy-lab'(parent) {
    const registry = await api('/strategy-lab');
    const setup = panel(parent, 'Synthetic XAU/USD experiment');
    notice(setup, 'Research-only · Reference simulation · Reserved holdout excluded');
    const form = el('form', null, 'controls');
    function group(title, values, defaults) {
      const fields = el('fieldset');
      fields.className = 'research-options';
      fields.append(el('legend', title));
      const boxes = values.map(value => {
        const label = el('label');
        const box = el('input');
        box.type = 'checkbox';
        box.checked = defaults.includes(value);
        label.append(box, document.createTextNode(' ' + value));
        fields.append(label);
        return {box, value};
      });
      form.append(fields);
      return () => boxes.filter(item => item.box.checked).map(item => item.value);
    }
    const candidate = registry.strategies.find(item => item.id === 'S3');
    const lookbacks = group('Lookback bars', candidate.parameters.lookback, registry.defaults.lookbacks);
    const dips = group('Entry dip (cents)', candidate.parameters.dip_cents, registry.defaults.dip_cents);
    const features = group('Optional features', registry.optional_features, registry.defaults.features);
    const gridSize = el('p', '', 'muted');
    gridSize.setAttribute('aria-live', 'polite');
    function gridSummary() {
      const combinations = lookbacks().length * dips().length;
      gridSize.textContent = combinations + ' of 3 parameter combinations selected.';
      launch.disabled = combinations < 1 || combinations > 3;
    }
    const launch = el('button', 'Run synthetic batch', 'primary');
    launch.type = 'submit';
    form.append(launch);
    setup.append(form, gridSize);
    form.addEventListener('change', gridSummary);
    gridSummary();
    const progress = el('div');
    setup.append(progress);
    form.addEventListener('submit', async event => {
      event.preventDefault();
      launch.disabled = true;
      progress.replaceChildren();
      try {
        const {job, reused} = await api('/strategy-lab/jobs', {...registry.defaults,
          lookbacks: lookbacks(), dip_cents: dips(), features: features()});
        notice(progress, reused ? 'Existing batch reused.' : 'Batch queued.');
        track(job.id, progress);
      } catch (err) { notice(progress, message(err), true); }
      finally { gridSummary(); }
    });

    const jobs = (await api('/jobs')).filter(j => j.spec.kind === 'strategy-lab');
    const picked = selectedJob || jobs.find(j => j.state === 'completed')?.id;
    if (picked) {
      const data = await withNotice(parent, () => api('/strategy-lab/jobs/' + picked));
      if (data) drawStrategyBatch(parent, data);
    }
    const history = panel(parent, 'Strategy lab history');
    jobTable(history, jobs);
    const catalog = panel(parent, 'Strategy and feature registry');
    table(catalog, ['ID', 'Name', 'Required features', 'Status'], registry.strategies.map(s =>
      [s.id, s.name, s.features.join(', '), stateLabel(s.status)]));
    table(catalog, ['Feature', 'Inputs', 'Window', 'Warm-up', 'Missing', 'Units'],
      registry.features.map(f => [f.id, f.inputs, f.window, f.warmup, f.missing, f.unit]));
  },
  async 'market-data'(parent) {
    const control = panel(parent, 'Capture controls');
    const source = options('Market data source', [['synthetic', 'Synthetic fixture'],
      ['binance_vision', 'Binance Vision BTC/USDT spot archive']]);
    const month = options('Fixture month', [['2025-01', 'January 2025'], ['2025-02', 'February 2025', true],
      ['2025-03', 'March 2025']]);
    const display = panel(parent, 'BTC/USDT hourly candles');
    let chartHandle;
    let request = 0;
    const refresh = async () => {
      const current = ++request;
      const data = await api('/market/captures?source=' + source.select.value);
      if (!parent.isConnected || current !== request) return;
      if (chartHandle) {
        chartHandle.remove();
        chartHandles = chartHandles.filter(view => view !== chartHandle);
        chartHandle = undefined;
      }
      display.replaceChildren(el('h2', 'BTC/USDT hourly candles'));
      notice(display, data.kind === 'synthetic' ? 'Synthetic fixture · Read-only' :
        'Binance Spot archive · Historical candles · Manual capture');
      if (!data.latest) {
        notice(display, data.kind === 'synthetic' ? 'No fixture captured.' : 'No authorized external capture in this workspace.');
        return;
      }
      const candle = data.latest;
      const local = at => new Intl.DateTimeFormat('en-GB', {
        dateStyle: 'short', timeStyle: 'short', timeZone: 'Asia/Jakarta',
      }).format(new Date(at));
      table(display, ['Venue', 'Latest closed price', 'Volume (BTC)', 'Close UTC', 'Close Asia/Jakarta',
        'Acquired UTC', 'Bid/ask spread', 'Quality'], [[data.venue, candle.close, candle.volume, candle.close_time,
        local(candle.close_time), data.acquired, 'Unavailable', data.quality]]);
      const area = el('div', null, 'chart');
      if (window.LightweightCharts) {
        display.append(area);
        chartHandle = LightweightCharts.createChart(area, {height: 240, autoSize: true,
          layout: {background: {color: '#111b2b'}, textColor: '#9aacc5'},
          grid: {vertLines: {color: '#243249'}, horzLines: {color: '#243249'}},
          timeScale: {timeVisible: true}});
        chartHandles.push(chartHandle);
        chartHandle.addSeries(LightweightCharts.CandlestickSeries).setData(data.candles.map(c => ({
          time: Date.parse(c.open_time) / 1000, open: Number(c.open), high: Number(c.high),
          low: Number(c.low), close: Number(c.close),
        })));
        chartHandle.timeScale().fitContent();
      }
      table(display, ['Capture month', 'Received UTC', 'Receipt'], data.history.map(row =>
        [row.month, row.acquired, short(row.receipt)]));
      notice(display, 'Raw archive SHA-256: ' + short(data.payload_sha256));
    };
    const capture = button('Capture synthetic month', () => withNotice(control, async () => {
      capture.disabled = true;
      try {
        await api('/market/fixture-capture', {month: month.select.value});
        source.select.value = 'synthetic';
        await refresh();
      } finally {
        capture.disabled = false;
      }
    }), 'primary');
    control.append(source.wrapper, month.wrapper, capture, button('Refresh captures', () => withNotice(control, refresh)));
    notice(control, 'External capture requires existing access approval. Streaming, latest tick quotes and spread are unavailable.');
    source.select.addEventListener('change', () => withNotice(control, refresh));
    await refresh();
  },
  async 'economic-events'(parent) {
    const data = await api('/macro/events');
    if (!parent.isConnected) return;
    const zone = Intl.DateTimeFormat().resolvedOptions().timeZone;
    const zones = [...new Set(['UTC', 'Asia/Jakarta', zone])];
    const display = (at, tz) => new Intl.DateTimeFormat('en-GB', {
      dateStyle: 'medium', timeStyle: 'short', timeZone: tz,
    }).format(new Date(at));
    const upcoming = panel(parent, 'Upcoming releases');
    if (data.next) {
      const event = data.next;
      const countdown = el('p');
      upcoming.append(countdown);
      const refresh = () => {
        if (!parent.isConnected) return;
        const minutes = Math.ceil((Date.parse(event.scheduled) - Date.now()) / 60000);
        countdown.textContent = minutes <= 0 ? 'Scheduled time reached. Refresh the calendar for updated evidence.' :
          'Scheduled in ' + Math.floor(minutes / 60) + ' h ' + minutes % 60 + ' min';
        if (minutes > 0) setTimeout(refresh, 30000);
      };
      refresh();
      table(upcoming, ['CPI reference month', ...zones, 'Acquired UTC', 'Source hash'],
        [[event.period, ...zones.map(tz => display(event.scheduled, tz)), display(event.acquired, 'UTC'), short(event.source_sha256)]]);
    } else notice(upcoming, 'No upcoming release in the local BLS capture.');
    const timeline = panel(parent, 'Economic event timeline');
    notice(timeline, 'Observed CPI freshness: ' + data.freshness);
    const filter = options('Filter by state', [['all', 'All states'], ...[
      'scheduled', 'published', 'revised', 'delayed', 'cancelled', 'unavailable'].map(s => [s, s])]);
    const scope = options('Filter by evidence', [['all', 'All evidence'], ['observed', 'Observed CPI'],
      ['schedule', 'Official schedule']]);
    const timelineRows = el('div');
    timeline.append(filter.wrapper, scope.wrapper, timelineRows);
    const renderTimeline = () => {
      timelineRows.replaceChildren();
      const matches = data.events.filter(row => (filter.select.value === 'all' || row.state === filter.select.value)
        && (scope.select.value === 'all' || row.type === scope.select.value));
      if (!matches.length) notice(timelineRows, 'No events match the selected filters.');
      else table(timelineRows, ['Type', 'Period', 'State', ...zones, 'Actual', 'Previous month', 'Prior vintage', 'Official revised vintage', 'Source hash', 'Historical eligibility'],
        matches.map(row => [row.type, row.period, stateLabel(row.state), ...zones.map(tz => display(row.at, tz)),
          row.actual, row.previous, row.previous_vintage, row.revision_match?.publication_date, short(row.sha256), 'Ineligible']));
    };
    filter.select.addEventListener('change', renderTimeline);
    scope.select.addEventListener('change', renderTimeline);
    renderTimeline();
    const lab = panel(parent, 'Synthetic event research');
    notice(lab, 'Real historical market-event analysis is unavailable. Surprise unavailable without independent consensus.');
    const windows = [-5, 0, 5, 15, 30, 60];
    const selection = options('Research windows', [['all', 'All windows'], ...windows.map(w => [String(w), w + ' minutes'])]);
    const research = el('div');
    lab.append(selection.wrapper, research);
    let active = 0;
    let eventPlot;
    const renderResearch = async () => {
      const id = ++active;
      const value = selection.select.value;
      const report = await api('/macro/event-research' + (value === 'all' ? '' : '?windows=' + value));
      if (!parent.isConnected || id !== active) return;
      if (eventPlot) {
        eventPlot.remove();
        chartHandles = chartHandles.filter(handle => handle !== eventPlot);
      }
      research.replaceChildren();
      notice(research, report.indicator + ' · ' + report.classification + ' · ' + report.event +
        ' · Vintage history: ' + (report.vintages || []).join(', '));
      const metrics = report.windows;
      table(research, ['Window (min)', 'Status', 'Coverage', 'Return (%)', 'Volatility (%)',
        'Positive excursion (USD)', 'Negative excursion (USD)', 'Spread change (USD)'],
        metrics.map(r => [r.minutes, r.status, r.samples + '/' + r.expected, r.return_pct, r.volatility_pct,
          r.favorable_usd, r.adverse_usd, r.spread_change_usd]));
      chart(research, [{label: 'Synthetic midpoint return (%)', color: '#55d4c4',
        points: metrics.flatMap((r, i) => r.return_pct == null ? [] : [{x: i + 1, y: r.return_pct}])}],
        metrics.map(r => r.minutes + ' min'));
      eventPlot = research.querySelector('.chart') ? chartHandles.at(-1) : undefined;
    };
    selection.select.addEventListener('change', () => withNotice(lab, renderResearch));
    await renderResearch();
  },
  async macro(parent) {
    const [cap, registry] = await Promise.all([api('/macro/capabilities'), api('/macro/indicators')]);
    const metadata = new Map(registry.map(item => [item.id, item]));
    const localTime = stamp => stamp ? new Date(stamp).toLocaleString() : null;
    const zone = Intl.DateTimeFormat().resolvedOptions().timeZone;
    const overview = panel(parent, 'Macroeconomic overview');
    notice(overview, 'Synthetic development evidence · Offline · Live acquisition unavailable');
    const form = el('form', null, 'controls');
    const label = el('label', 'Research timestamp (ISO 8601 with offset)');
    const input = el('input');
    input.value = cap.demo_as_of;
    input.required = true;
    label.append(input);
    const apply = el('button', 'Apply as-of timestamp', 'primary');
    apply.type = 'submit';
    form.append(label, apply);
    overview.append(form);
    const publicView = panel(parent, 'Official U.S. Bureau of Labor Statistics CPI');
    const observed = await withNotice(publicView, () => api('/macro/public'));
    if (observed) {
      const zoned = (stamp, timeZone) => stamp ? new Intl.DateTimeFormat('en-GB', {
        dateStyle: 'medium', timeStyle: 'short', timeZone,
      }).format(new Date(stamp)) : 'Unavailable';
      notice(publicView, 'Observed public data · Descriptive only · Exact release vintage unverified');
      const latest = observed.latest;
      if (!latest) notice(publicView, 'No local BLS capture is available.');
      table(publicView, ['Series', 'Period', 'Latest', 'Previous', 'Change', 'Unit', 'Freshness'],
        [[observed.series, latest?.period, latest?.actual, observed.previous?.actual,
          observed.change, observed.unit, observed.freshness]]);
      table(publicView, ['Event', 'UTC', 'Asia/Jakarta', ...(zone !== 'Asia/Jakarta' ? [zone] : [])],
        [['Documented publication for this value', latest?.published], ['Scheduled release for period', latest?.scheduled],
          ['Acquisition', latest?.acquired],
          ['Next scheduled release', observed.next_scheduled?.scheduled]].map(([label, stamp]) =>
          [label, zoned(stamp, 'UTC'), zoned(stamp, 'Asia/Jakarta'),
            ...(zone !== 'Asia/Jakarta' ? [zoned(stamp, zone)] : [])]));
      if (latest) {
        const details = el('details');
        details.append(el('summary', 'BLS observation and revision history'));
        table(details, ['Period', 'Value', 'Previous vintage', 'Status', 'Acquired UTC', 'Source hash'],
          [...observed.history].reverse().map(row =>
            [row.period, row.actual, row.previous_vintage_value, row.status, zoned(row.acquired, 'UTC'),
              short(row.source_sha256)]));
        publicView.append(details);
      }
      const source = el('a', 'BLS series catalog and provenance');
      source.href = observed.catalog;
      source.rel = 'noopener noreferrer';
      publicView.append(source);
    }
    const result = el('div');
    parent.append(result);
    let active = 0;
    async function load() {
      const request = ++active;
      const data = await api('/macro/summary?as_of=' + encodeURIComponent(input.value));
      if (!parent.isConnected || request !== active) return;
      for (const handle of chartHandles) handle.remove();
      chartHandles = [];
      result.replaceChildren();
      cards(result, [['Evidence', data.status], ['Eligible indicators',
        data.completeness.eligible + '/' + data.completeness.registered], ['Stale indicators', data.stale.length]]);
      const indicators = panel(result, 'Indicator categories and freshness');
      table(indicators, ['Indicator', 'Category', 'Latest', 'Unit', 'Published (' + zone + ')', 'Evidence'],
        registry.map(i => {
          const row = data.observations[i.id];
          return [i.title, i.category, row?.actual, i.unit, localTime(row?.published),
            stateLabel(row ? row.kind + (row.stale ? ' · stale' : '') : 'unavailable')];
        }));
      const policy = panel(result, 'Monetary-policy context');
      table(policy, ['Measure', 'Synthetic rate (%)', 'Period'], ['DFEDTARL', 'DFEDTARU', 'EFFR'].map(id =>
        [metadata.get(id).title, data.observations[id]?.actual, data.observations[id]?.period]));
      const curves = [
        ['Synthetic inflation history · index 1982–84=100', ['CPIAUCSL', 'CPILFESL']],
        ['Synthetic nominal and real yields · %', ['DGS2', 'DGS10', 'DFII10']],
      ];
      for (const [title, ids] of curves) {
        const plot = panel(result, title);
        chart(plot, ids.map((id, n) => ({
          label: id, color: ['#55d4c4', '#f5b971', '#a5a9ff'][n],
          points: data.history.filter(row => row.indicator === id && row.point_in_time)
            .map(row => ({x: row.period, y: row.actual})),
        })));
      }
      const releases = panel(result, 'Economic release calendar');
      table(releases, ['Indicator', 'Period', 'Scheduled (' + zone + ')', 'Published (' + zone + ')', 'State', 'Type'],
        [...data.calendar].reverse().map(r => [r.indicator, r.period, localTime(r.scheduled), localTime(r.published),
          stateLabel(r.status + (r.delayed ? ' · delayed' : '')), stateLabel(r.kind)]));
      const analyst = panel(result, 'MacroAnalyst evidence preview');
      notice(analyst, data.analyst_summary);
      if (data.mock_interpretation) notice(analyst, data.mock_interpretation);
      table(analyst, ['Derived feature', 'Value', 'Unit', 'Formula', 'Input vintages'],
        data.features.map(f => [f.indicator + ' · ' + f.name, f.value, f.unit, f.formula, f.inputs.join(', ')]));
      const history = panel(result, 'Observation and revision history');
      table(history, ['Indicator', 'Reference period', 'Vintage', 'Actual', 'Previous', 'Revised previous',
        'Acquired (' + zone + ')', 'Source', 'Type'],
        [...data.history].reverse().map(r => [r.indicator, r.period, r.vintage, r.actual, r.previous,
          r.revised_previous, localTime(r.acquired), r.source, stateLabel(r.kind)]));
      const sources = panel(result, 'Source and provenance');
      notice(sources, 'Fixture SHA-256 · ' + cap.fixture_sha256);
      table(sources, ['Series', 'Candidate source', 'Frequency', 'Adjustment', 'Publication', 'Revisions', 'Rights'],
        registry.map(i => [i.id, i.source, i.frequency, i.adjustment, i.publication, i.revisions, i.access]));
      const providers = panel(result, 'Macro provider availability');
      table(providers, ['Provider', 'Availability', 'Network budget', 'Credentials'], cap.providers.map(p =>
        [p.id, stateLabel(p.availability), p.request_budget, p.credential_reference_configured ? 'Server reference configured' : '—']));
    }
    form.addEventListener('submit', async event => {
      event.preventDefault();
      await withNotice(overview, load);
    });
    await load();
  },
  async security(parent) {
    const {data} = await api('/security');
    const gate = panel(parent, 'Independent admission gates');
    table(gate, ['Gate', 'Status', 'Evidence'], data.gates.map(g => [g.gate,stateLabel(g.status),g.detail]));
    notice(gate, 'Historical execution is blocked. The publication deadline does not grant admission.');
    const controls = panel(parent, 'Local controls');
    table(controls, ['Control', 'Status'], [['Network binding',data.network_mode], ['Inference',data.provider_inference],
      ['Evidence scope',data.partitions], ['Dependency review',data.dependency_review], ['Publication deadline',data.admission_deadline]]);
  },
};
function drawOrchestration(output, trace, finished) {
  for (const handle of chartHandles) handle.remove();
  chartHandles = [];
  output.replaceChildren();
  if (!trace.length) return;
  const stage = panel(output, 'Workflow timeline');
  table(stage, ['Cycle', 'Stage', 'Status', 'Mode', 'Seconds', 'Evidence', 'Error'], trace.map(r =>
    [r.cycle, r.stage, stateLabel(r.status), r.mode, r.seconds, short(r.output_sha256), r.error]));
  const evidence = panel(output, 'Evidence availability');
  table(evidence, ['Source', 'Status', 'Detail'], trace.filter(r =>
    ['observations', 'features', 'macro', 'forecast'].includes(r.stage)).map(r => {
      const data = r.output.payload || r.output;
      return [r.stage, data.available === false ? 'Unavailable' : data.status || r.status,
        data.reason || data.as_of || data.available_at];
    }));
  const macro = trace.find(r => r.stage === 'macro')?.output.payload;
  if (macro?.observations) {
    table(evidence, ['Macro series', 'Reading', 'Vintage', 'Available UTC', 'Status'],
      Object.entries(macro.observations).map(([name, row]) =>
        [name, row.actual, row.vintage, row.availability, row.stale ? 'Stale' : 'Available']));
  }
  const forecast = trace.find(r => r.stage === 'forecast')?.output.payload;
  if (forecast?.scores) {
    const models = Object.entries(forecast.scores).map(([name, score]) => [name, 'Resolved', score.mae]);
    models.push(['Chronos-Bolt Tiny', forecast.chronos.available ? 'Verified CPU artifact' : 'Unavailable',
      forecast.chronos.scores?.mae]);
    table(evidence, ['Forecast model', 'Status', 'MAE (USD)'], models);
  }
  const opinions = trace.filter(r => r.stage === 'council' && r.output.opinions);
  if (opinions.length) {
    const view = panel(output, 'Council opinions');
    table(view, ['Cycle', 'Role', 'Provider', 'Mode', 'Opinion'], opinions.flatMap(r =>
      r.output.opinions.map(o => [r.cycle, o.role, o.provider, o.mode, o.summary || o.error])));
    table(view, ['Cycle', 'Requests used', 'Tokens charged', 'Cost (nano USD)', 'Latency (ms)'], opinions.map(r =>
      [r.cycle, r.output.usage.attempts, r.output.usage.charged_tokens, r.output.usage.charged_nano_usd,
        r.output.usage.latency_ms]));
    const rejected = opinions.flatMap(r => (r.output.attempts || [])
      .filter(attempt => attempt.proposal_validation)
      .map(attempt => [r.cycle, attempt.role, attempt.proposal_validation.field, attempt.proposal_validation.issue]));
    if (rejected.length) table(panel(output, 'Proposal validation diagnostics'),
      ['Cycle', 'Role', 'Field', 'Issue'], rejected);
    const reused = opinions.flatMap(r => (r.output.reused_memory || []).map(memory => [r.cycle,
      short(memory.source_session), short(memory.episode), short(memory.experiment), short(memory.development.trial)]));
    if (reused.length) table(panel(output, 'Reused development memory'),
      ['Cycle', 'Source session', 'Episode', 'Experiment', 'Development trial'], reused);
  }
  const proposals = trace.filter(r => r.stage === 'proposal' && r.status === 'completed');
  if (proposals.length) {
    const view = panel(output, 'Hypotheses and validation');
    table(view, ['Cycle', 'Source', 'Research rationale', 'Lookback', 'Dip (cents)', 'Validation'], proposals.map(r =>
      [r.cycle, r.output.proposal_source || 'deterministic', r.output.advisory?.reasoning || r.output.advisory?.hypothesis || r.output.hypothesis,
        r.output.parameters.lookback, r.output.parameters.dip_cents,
        trace.find(v => v.cycle === r.cycle && v.stage === 'validation')?.status]));
  }
  const results = trace.filter(r => r.stage === 'evaluation' && r.status === 'completed');
  if (results.length) {
    const view = panel(output, 'Verified strategy comparisons');
    const base = results.flatMap(r => r.output.comparison.filter(c => c.scenario === 'base').map(c => ({...c, cycle: r.cycle})));
    table(view, ['Cycle', 'Strategy', 'Net PnL (USD)', 'Max fold drawdown (USD)', 'Closed trades'], base.map(r =>
      [r.cycle, r.strategy, r.net_pnl_usd, r.drawdown_usd, r.closed_trades]));
    if (finished) chart(view, ['S0', 'S1', 'S2', 'S3'].map((label, index) => ({
      label, color: ['#a5a9ff', '#55d4c4', '#f5b971', '#ff7991'][index],
      points: base.filter(r => r.strategy === label).map(r => ({x: r.cycle, y: r.net_pnl_usd})),
    })), results.map(r => 'Cycle ' + r.cycle));
  }
  const episodes = trace.filter(r => r.stage === 'reflection' && r.status === 'completed');
  if (episodes.length) {
    table(panel(output, 'Research memory'), ['Cycle', 'Episode', 'Graph links', 'Museum of Failures'],
      episodes.map(r => [r.cycle, short(r.output.episode_id), r.output.graph_links, r.output.failure ? 'Recorded' : '—']));
  }
}
function drawStrategyBatch(parent, data) {
  const {id, evidence, telemetry, review} = data;
  const comparison = panel(parent, 'Verified baseline comparison');
  cards(comparison, [['Batch', short(id)], ['Trials', evidence.rows.length],
    ['Validation folds', evidence.folds.length], ['Holdout trials', evidence.holdout_runs]]);
  const benchmark = data.quantitative;
  if (benchmark) {
    const ranking = panel(parent, 'Walk-forward strategy rankings');
    const control = options('Ranking metric', [['net_pnl_usd', 'Net simulated PnL'],
      ['drawdown_usd', 'Worst fold drawdown'], ['closed_trades', 'Trade frequency']]);
    const results = el('div');
    ranking.append(control.wrapper, results);
    const renderRanking = () => {
      results.replaceChildren();
      table(results, ['Rank', 'Strategy', 'Net PnL (USD)', 'Drawdown (USD)', 'Trades', 'Quote exposure',
        'Turnover (USD)', 'Inactive folds'], benchmark.rankings[control.select.value].map(r =>
        [r.rank, r.strategy, r.net_pnl_usd, r.drawdown_usd, r.closed_trades,
          (Number(r.quote_exposure_fraction) * 100).toFixed(2) + '%', r.turnover_usd, r.inactive_folds]));
    };
    renderRanking();
    control.select.addEventListener('change', renderRanking);
    notice(ranking, 'Synthetic exploratory folds. Inactive strategies can rank highly on drawdown.');
    const stability = panel(parent, 'Frozen parameter stability');
    table(stability, ['Lookback', 'Dip (cents)', 'Selected folds'],
      benchmark.stability.map(r => [r.lookback, r.dip_cents, r.frozen_folds]));
    notice(stability, 'Changes between folds: ' + benchmark.frozen_parameter_changes);
    const slippage = panel(parent, 'Fixed-fill slippage sensitivity');
    notice(slippage, 'Accounting sensitivity at an additional $' + benchmark.fixed_fill_slippage_per_side_usd +
      ' per side. Assumes the same fills and position path.');
    table(slippage, ['Strategy', 'Base PnL (USD)', 'Adjusted PnL (USD)'],
      benchmark.rankings.net_pnl_usd.map(r => [r.strategy, r.net_pnl_usd, r.extra_slippage_fixed_fills_usd]));
  }
  const validation = evidence.rows.filter(r => r.spec.partition === 'validation');
  const base = validation.filter(r => r.spec.scenario === 'base');
  table(comparison, ['Fold', 'Strategy', 'Net PnL (USD)', 'Gross closed PnL (USD)', 'Drawdown (USD)',
    'Closed trades', 'Fees (USD)'], base.map(r => [r.spec.fold, r.spec.strategy,
    r.outcome.metrics.net_pnl_usd, r.outcome.metrics.gross_closed_pnl_usd,
    r.outcome.metrics.drawdown_usd, r.outcome.metrics.closed_trades, r.outcome.metrics.fees_usd]));
  const charts = panel(parent, 'Simulated equity and drawdown');
  const foldControl = options('Chart fold', evidence.folds.map(f => [String(f.fold), 'Fold ' + f.fold, f.fold === 2]));
  charts.append(foldControl.wrapper);
  const plot = el('div');
  charts.append(plot);
  function draw() {
    for (const handle of chartHandles) handle.remove();
    chartHandles = [];
    plot.replaceChildren();
    const subset = base.filter(r => String(r.spec.fold) === foldControl.select.value);
    const colors = ['#a5a9ff', '#55d4c4', '#f5b971', '#ff7991'];
    for (const [key, title] of [['equity', 'Equity (USD)'], ['drawdown', 'Drawdown (USD)']]) {
      plot.append(el('h3', title));
      chart(plot, subset.map((r, index) => ({label: r.spec.strategy, color: colors[index],
        points: r.outcome.equity.map(p => ({x: p.utc, y: p[key]}))})));
    }
  }
  foldControl.select.addEventListener('change', draw);
  draw();
  const inputs = panel(parent, 'Causal feature observations');
  table(inputs, ['Validation fold', 'Feature', 'Latest value', 'Available UTC', 'Missing count'],
    base.filter(r => r.spec.strategy === 'S3' && r.outcome.latest_features).flatMap(({spec, outcome}) =>
      Object.entries(outcome.latest_features.values).map(([key, value]) =>
        [spec.fold, key, value, outcome.latest_features.available_at, outcome.missing_features[key] || 0])));
  const folds = panel(parent, 'Chronological folds and parameter sensitivity');
  table(folds, ['Fold', 'Training through (UTC)', 'Validation from (UTC)', 'Lookback', 'Dip (cents)', 'Selection score (USD)'],
    evidence.folds.flatMap(f => f.selection_scores.map(s => [f.fold, f.training_end, f.validation_start,
      s.parameters.lookback, s.parameters.dip_cents, s.score_usd +
      (s.parameters.lookback === f.frozen_parameters.lookback && s.parameters.dip_cents === f.frozen_parameters.dip_cents
        ? ' · frozen' : '')])));
  const costs = panel(parent, 'Execution-cost and latency sensitivity');
  const scenarioFold = options('Sensitivity fold', evidence.folds.map(f => [String(f.fold), 'Fold ' + f.fold, f.fold === 2]));
  costs.append(scenarioFold.wrapper);
  const stress = el('div');
  costs.append(stress);
  function drawStress() {
    stress.replaceChildren();
    table(stress, ['Scenario', 'Strategy', 'PnL (USD)', 'Fees (USD)', 'Half-spread cost (USD)',
      'Requested latency (ms)', 'Later fills', 'Risk denials'], validation
      .filter(r => String(r.spec.fold) === scenarioFold.select.value).map(({spec, outcome}) =>
        [spec.scenario, spec.strategy, outcome.metrics.net_pnl_usd, outcome.metrics.fees_usd,
          outcome.metrics.spread_half_cost_usd, outcome.assumptions.latency_ms, outcome.metrics.delayed_fills,
          Object.entries(outcome.metrics.risk_denials).map(([k, v]) => k + ' ' + v).join(', ')]));
  }
  scenarioFold.select.addEventListener('change', drawStress);
  drawStress();
  const critique = panel(parent, 'Research Council critique and failure analysis');
  notice(critique, 'Deterministic review · Development evidence only · Unvalidated');
  notice(critique, review.proposal.hypothesis);
  table(critique, ['Role', 'Evidence-linked critique'], review.opinions.map(op => [op.role, op.summary]));
  table(critique, ['Failure classification', 'Development losses', 'Inactive', 'Graph links', 'Batch seconds'],
    [[review.development.failure_class, review.development.losses, review.development.inactive,
      review.graph_links, telemetry.elapsed_seconds]]);
  notice(critique, review.proposal.uncertainty);
}
async function go(page, keepJob = false) {
  if (!byId(page)) page = 'overview';
  if (!keepJob) selectedJob = null;
  current = page;
  const version = ++generation;
  clearTimeout(refreshTimer);
  for (const handle of chartHandles) handle.remove();
  chartHandles = [];
  for (const a of navigation.children) {
    if (a.dataset.page === page) a.setAttribute('aria-current', 'page');
    else a.removeAttribute('aria-current');
  }
  document.querySelector('#breadcrumb').textContent = 'Workspace / ' + byId(page)[1];
  const body = el('div');
  header(body, page);
  main.replaceChildren(body);
  main.setAttribute('aria-busy', 'true');
  const loading = notice(body, 'Loading verified evidence…');
  try { await views[page](body); }
  catch (err) { notice(body, message(err), true); }
  finally {
    loading.remove();
    if (version === generation) main.setAttribute('aria-busy', 'false');
  }
}
function loginView(errorMessage) {
  navigation.replaceChildren();
  main.replaceChildren();
  main.setAttribute('aria-busy', 'false');
  const view = panel(main, 'Unlock local session');
  if (errorMessage) notice(view, errorMessage, true);
  const form = el('form', null, 'controls');
  const label = el('label','One-time launch token');
  const field = el('input');
  field.type = 'password';
  field.autocomplete = 'off';
  field.required = true;
  label.append(field);
  const unlock = el('button','Unlock terminal','primary');
  unlock.type = 'submit';
  form.append(label,unlock);
  form.addEventListener('submit', async event => {
    event.preventDefault();
    try { await api('/session', {token:field.value}); field.value=''; initPages(); }
    catch (err) { loginView(message(err)); }
  });
  view.append(form);
}
function initPages() {
  navigation.replaceChildren();
  for (const [id, label, icon] of pages) {
    const link = el('a');
    link.href = '#' + id;
    link.dataset.page = id;
    const glyph = el('span', icon, 'nav-icon');
    glyph.setAttribute('aria-hidden', 'true');
    link.append(glyph, el('span', label));
    link.addEventListener('click', event => {
      event.preventDefault();
      history.replaceState(null, '', '#' + id);
      go(id);
    });
    navigation.append(link);
  }
  go(byId(location.hash.slice(1)) ? location.hash.slice(1) : current);
}
(async () => {
  const fragment = location.hash.slice(1);
  try {
    if (fragment && !byId(fragment)) {
      history.replaceState(null, '', '/');
      await api('/session', {token:fragment});
    } else await api('/health');
    initPages();
  } catch (err) { loginView(message(err)); }
})();
