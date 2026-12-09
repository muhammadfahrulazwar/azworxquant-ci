"""Export a portable, read-only HTML view of a completed local fixture ledger."""
import argparse
from contextlib import closing
from datetime import datetime
from html import escape
import json
from pathlib import Path
import sqlite3

from azworxquant.market_data.core import checksum, publish
from azworxquant.v6.council import verified_experiments
from azworxquant.v6.ledger import read_completed
from azworxquant.v6.prediction import verified_predictions

BUNDLE_SHA256 = "338a625ece52c5b85fb026e222dad5d0f365f745060afbfae96bda91636142e9"


LICENSE_SHA256 = "70c9d5382506dd184465425c08a99ad9bd6d9ac1313c252968ba0b585e5ef823"


def render(database: Path, run_id: str, bundle: bytes, license_text: bytes,
           *, compare=(), journal=None, registry=None, memory=None,
           provider_status=None, market_specs=None, admission_gates=None, forecast_lab=None, data_engine_lab=None) -> bytes:
    if checksum(bundle) != BUNDLE_SHA256:
        raise ValueError("expected verified Lightweight Charts 5.3.0 bundle")
    if checksum(license_text) != LICENSE_SHA256:
        raise ValueError("expected Apache license from Lightweight Charts 5.3.0 package")
    with closing(sqlite3.connect(database.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        runs = [_read_run(db, value) for value in dict.fromkeys((run_id, *compare))]
    if journal is not None:
        with closing(sqlite3.connect(journal.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            for run in runs:
                run["predictions"] = [
                    {"forecast": forecast, "latency_ms": latency, "outcome": outcome}
                    for forecast, latency, outcome in verified_predictions(db, run["run"])
                ]
    research = []
    if registry is not None:
        with closing(sqlite3.connect(registry.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            research = list(verified_experiments(db))
    learning = None
    if memory is not None:
        from azworxquant.v6.knowledge_graph import build_knowledge_graph, retrieve_evidence
        from azworxquant.v6.learning import (
            museum_of_failures,
            summarize_execution_modes,
            verified_council_runs,
            verified_episodes,
            verified_lessons,
        )
        from azworxquant.v6.runtime import local_ai_readiness

        eps = verified_episodes(memory)
        lessons = verified_lessons(memory)
        council_runs = verified_council_runs(memory)
        graph = build_knowledge_graph(memory)
        evidence_links = retrieve_evidence(graph)
        learning = {
            "integrity_verified": True,
            "ai_readiness": local_ai_readiness(),
            "episodes": eps,
            "lessons_count": len(lessons),
            "museum_of_failures": museum_of_failures(memory),
            "knowledge_graph": {
                "nodes": len(graph.nodes),
                "edges": sum(len(v) for v in graph.edges.values()),
                "evidence": evidence_links,
            },
            "council_runs": [
                {
                    "council_run_id": cr["council_run_id"],
                    "experiment_id": cr["experiment_id"],
                    "provider": cr["provider"],
                    "execution_mode": summarize_execution_modes(cr.get("opinions", []))[0],
                    "execution_mode_counts": summarize_execution_modes(cr.get("opinions", []))[1],
                    "role_execution_modes": summarize_execution_modes(cr.get("opinions", []))[2],
                    "prior_episode_ids": cr["prior_episode_ids"],
                    "opinions": cr.get("opinions", []),
                    "created_utc": cr["created_utc"],
                }
                for cr in council_runs
            ],
        }
    if market_specs is None:
        from azworxquant.v6.markets import list_supported_markets

        market_specs = list_supported_markets()
    lab = None
    if forecast_lab is not None:
        from azworxquant.v6.forecast_lab import read_benchmark

        lab_path, lab_run_id = forecast_lab
        with closing(sqlite3.connect(lab_path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            lab = read_benchmark(db, lab_run_id)
            if lab is None:
                raise ValueError("forecast benchmark not found")
            lab["forecasts"] = [
                {"provider": f["provider"], "model": f["model"], "scenario": f["scenario"],
                 "target": f["target_start_utc"], "point": f["prediction"],
                 "interval": [series[-1] for _, series in f["quantiles"]],
                 "actual": outcome.get("close") if outcome else None}
                for f, _, outcome in verified_predictions(db, lab_run_id)
                if not f["failure"]
            ]
    data = json.dumps(
        {
            "runs": runs,
            "research": research,
            "learning": learning,
            "forecastLab": lab,
            "dataEngineLab": data_engine_lab,
            "operator": {"provider": provider_status, "markets": market_specs,
                         "admission_gates": admission_gates},
        },
        allow_nan=False,
    ).replace("<", "\\u003c")
    return ("""<!doctype html>
<html lang="id"><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline';">
<title>Inspeksi replay XAU/USD</title>
<style>
:root { color-scheme: light; font: 16px system-ui; background: #eef1f5; color: #162238 }
body { margin: auto; padding: 2rem 1rem; max-width: 1100px }
h1 { margin: 0; letter-spacing: -.04em }
small, footer { color: #405168 }
section { margin: 1.2rem 0; padding: 1.2rem; border: 1px solid #d8e0e9;
          background: white; border-radius: 14px }
#chart { height: 380px }
#balance, #drawdown { height: 200px }
pre { white-space: pre-wrap; overflow-wrap: anywhere }
table { width: 100%; border-collapse: collapse; text-align: left }
th, td { padding: .6rem; border-bottom: 1px solid #e5eaf0 }
.scroll { overflow: auto }
a { color: #24568c }
</style>
<h1>Inspeksi replay XAU/USD</h1>
<label for="strategy">Pilih replay</label> <select id="strategy"></select>
<p id="summary"></p>
<section><h2>Perbandingan strategi</h2><div class="scroll"><table><thead>
<tr><th>Strategi</th><th>Skenario</th><th>Partisi</th><th>P&amp;L USD</th><th>Drawdown USD</th></tr>
</thead><tbody id="comparison"></tbody></table></div></section>
<section aria-label="Grafik bid M1 UTC"><small>Bid M1 · UTC · panah menunjukkan fill simulasi</small><div id="chart"></div></section>
<section class="scroll"><h2>Fill simulasi</h2>
<table><thead><tr><th>Waktu UTC</th><th>Sisi</th><th>Harga USD</th><th>Biaya USD</th></tr></thead><tbody id="fills"></tbody></table>
</section>
<section><h2>Ekuitas dan drawdown</h2><div id="balance"></div><div id="drawdown"></div></section>
<section><h2>Penolakan risiko</h2><ul id="rejections"></ul></section>
<section><h2>Provenance</h2><pre id="provenance"></pre></section>
<section id="data-engine-lab" hidden>
<h2>Data Engine Lab</h2>
<p id="data-engine-provenance"></p>
<label for="data-engine-metric">Metrik grafik</label>
<select id="data-engine-metric"><option value="rows_per_second">Throughput (baris/detik)</option>
<option value="peak_rss_bytes">Peak RSS (MiB)</option></select>
<div id="data-engine-chart" style="height: 280px"></div>
<div class="scroll"><table><thead><tr>
<th>Jumlah tick / dataset</th><th>Backend</th><th>Cold (s)</th><th>Agregasi hangat (s)</th>
<th>Query hitung (s)</th><th>Baris/detik</th><th>Peak RSS (MiB)</th>
<th>CPU (s)</th><th>Parquet (MiB / rasio)</th><th>Kualitas</th><th>Paritas</th>
</tr></thead><tbody id="data-engine-results"></tbody></table></div>
</section>
<section id="forecast-lab" hidden>
<h2>Forecasting Lab</h2>
<p id="lab-summary"></p>
<div class="scroll"><table><thead><tr>
<th>Provider / Model</th><th>Mode</th><th>Sampel cocok / terselesaikan</th><th>MAE</th><th>RMSE</th>
<th>Arah</th><th>Perbaikan MAE</th><th>Cakupan interval</th><th>Latensi hangat (ms)</th>
<th>Memori (MiB)</th><th>API / nano-USD</th><th>Status</th>
</tr></thead><tbody id="lab-models"></tbody></table></div>
<label for="lab-series">Model dan skenario</label> <select id="lab-series"></select>
<div id="lab-chart" style="height: 280px"></div>
<div class="scroll"><table><thead><tr><th>Target UTC</th><th>Prediksi</th><th>Aktual</th><th>Kuantil</th>
</tr></thead><tbody id="lab-points"></tbody></table></div>
</section>
<section id="prediction-panel" hidden><h2>Prediksi riset</h2><div class="scroll"><table><thead>
<tr><th>Diterbitkan UTC</th><th>Model</th><th>Horizon</th><th>Prediksi</th><th>Baseline</th><th>Aktual</th></tr>
</thead><tbody id="predictions"></tbody></table></div></section>
<section id="research" hidden><h2>Riwayat riset</h2><p>RC10 terisolasi · kesiapan data mengikuti provenance replay</p><pre id="experiments"></pre></section>
<section id="intelligence" hidden><h2>Kecerdasan, Memori &amp; Pembelajaran Berkelanjutan</h2>
<p id="learning-summary"></p>
<h3>Riwayat Episode</h3><div class="scroll"><table><thead>
<tr><th>Episode</th><th>Strategi</th><th>Status</th><th>Regime</th><th>P&amp;L USD</th><th>Drawdown USD</th></tr>
</thead><tbody id="learning-episodes"></tbody></table></div>
<h3>Museum of Failures</h3><ul id="learning-failures"></ul>
<h3>Relasi Knowledge Graph</h3><div class="scroll"><table><thead>
<tr><th>Episode</th><th>Relasi</th><th>Target</th></tr>
</thead><tbody id="learning-kg"></tbody></table></div>
<h3>Riwayat Council</h3><div class="scroll"><table><thead>
<tr><th>Council Run</th><th>Provider</th><th>Mode Eksekusi</th><th>Prior Episodes</th><th>Waktu UTC</th></tr>
</thead><tbody id="learning-council"></tbody></table></div>
<h3>Hasil AI per Peran</h3><div class="scroll"><table><thead>
<tr><th>Peran</th><th>Provider</th><th>Mode</th><th>Latensi (ms)</th><th>Ringkasan</th></tr>
</thead><tbody id="learning-council-roles"></tbody></table></div>
</section>
<section id="operator" hidden><h2>Konfigurasi Operator &amp; Multi-Pasar</h2>
<p id="operator-summary"></p>
<div id="ai-gateway" hidden>
<h3>AI Gateway</h3>
<p id="gateway-session"></p>
<div class="scroll"><table><thead>
<tr><th>Provider</th><th>Kapabilitas</th><th>Model &amp; ketersediaan</th><th>Kredensial</th><th>Penggunaan</th></tr>
</thead><tbody id="gateway-providers"></tbody></table></div>
<div class="scroll"><table><thead>
<tr><th>Peran</th><th>Provider</th><th>Model diminta</th><th>Model dikembalikan</th><th>Mode</th><th>Hasil</th><th>Latensi (ms)</th></tr>
</thead><tbody id="gateway-events"></tbody></table></div>
</div>
<h3>Model per Peran Riset</h3><div class="scroll"><table><thead>
<tr><th>Peran</th><th>Model Terpilih</th></tr>
</thead><tbody id="operator-roles"></tbody></table></div>
<h3>Gate Admisi Data Historis</h3><div class="scroll"><table><thead>
<tr><th>Gate</th><th>Status</th><th>Detail</th></tr>
</thead><tbody id="operator-gates"></tbody></table></div>
<h3>Kesiapan Pasar &amp; Instrumen</h3>
<label for="market-selector">Instrumen</label> <select id="market-selector"></select>
<div class="scroll"><table><thead>
<tr><th>Simbol</th><th>Kelas</th><th>Instrument ID</th><th>Presisi</th><th>Sesi</th><th>Admisi Data</th></tr>
</thead><tbody id="operator-markets"></tbody></table></div>
</section>
<footer>TradingView Lightweight Charts™ · Copyright © 2025 TradingView, Inc. ·
<a href="https://www.tradingview.com/">TradingView</a> · Apache-2.0</footer>
<details><summary>Lisensi Apache 2.0</summary><pre>""" + escape(license_text.decode()) + """</pre></details>
<script>""" + bundle.decode("utf-8") + "\n</script>\n<script type=\"application/json\" id=\"data\">"
        + data + """</script>
<script>
const {runs, research, learning, operator, forecastLab, dataEngineLab} = JSON.parse(document.querySelector('#data').textContent);
const chart = LightweightCharts.createChart(document.querySelector('#chart'), {
    autoSize: true, attributionLogo: true, timeScale: { timeVisible: true }
});
const series = chart.addSeries(LightweightCharts.CandlestickSeries);
const markers = LightweightCharts.createSeriesMarkers(series, []);
const line = id => {
    const view = LightweightCharts.createChart(document.querySelector(id), {
        autoSize: true, timeScale: { timeVisible: true, secondsVisible: true }
    });
    return [view, view.addSeries(LightweightCharts.LineSeries)];
};
const balance = line('#balance'), drawdown = line('#drawdown');
const selector = document.querySelector('#strategy');
function cellRow(id, values) {
    const row = document.querySelector(id).insertRow();
    for (const value of values) row.insertCell().textContent = value;
}
for (const [index, run] of runs.entries()) {
    const r = run.replay, m = run.manifest;
    selector.add(new Option([r.strategy, m.scenario, m.partition].filter(Boolean).join(' · '), index));
    cellRow('#comparison', [r.strategy, m.scenario || 'baseline', m.partition || 'fixture',
                           r.net_pnl_usd, r.max_drawdown_usd]);
}
function show() {
    const data = runs[Number(selector.value)], replay = data.replay;
    series.setData(data.bars);
    markers.setMarkers(data.markers);
    chart.timeScale().fitContent();
    for (const [field, [view, plot]] of [['equity', balance], ['drawdown', drawdown]]) {
        const points = new Map();
        for (const row of data.equity) {
            const time = Math.floor(Date.parse(row.utc) / 1000);
            points.set(time, {time, value: Number(row[field])});
        }
        plot.setData([...points.values()]);
        view.timeScale().fitContent();
    }
    document.querySelector('#summary').textContent =
        `${replay.synthetic ? 'Data sintetis' : 'Data historis berizin'} · ${replay.strategy} · ${replay.fills.length} fill · Kas USD ${replay.cash_usd}`;
    document.querySelector('#fills').replaceChildren();
    for (const fill of replay.fills) cellRow('#fills', [fill.utc, fill.side, fill.price, fill.fee]);
    const rejections = document.querySelector('#rejections');
    rejections.replaceChildren();
    for (const order of replay.orders.filter(order => order.status === 'denied')) {
        const item = document.createElement('li');
        item.textContent = `${order.signal_utc} · ${order.denial}`;
        rejections.append(item);
    }
    document.querySelector('#provenance').textContent = JSON.stringify(data.manifest, null, 2);
    document.querySelector('#prediction-panel').hidden = !data.predictions.length;
    document.querySelector('#predictions').replaceChildren();
    for (const {forecast, outcome} of data.predictions) {
        cellRow('#predictions', [forecast.origin_utc, forecast.model, forecast.horizon_minutes,
            forecast.prediction.toFixed(4), forecast.baseline.toFixed(4), outcome?.close ?? 'Menunggu']);
    }
}
selector.addEventListener('change', show);
show();
document.querySelector('#research').hidden = !research.length;
document.querySelector('#experiments').textContent = JSON.stringify(research, null, 2);
if (learning) {
    document.querySelector('#intelligence').hidden = false;
    const ai = learning.ai_readiness || {};
    document.querySelector('#learning-summary').textContent =
        `Provider: ${ai.active_provider || 'offline'} · LLM Lokal: ${ai.local_llm_status || 'BLOCKED'} · ` +
        `Integritas Memori: ${learning.integrity_verified ? 'TERVERIFIKASI' : 'GAGAL'} · ` +
        `${learning.episodes.length} episode · ${learning.museum_of_failures.length} entri Museum of Failures · ` +
        `Knowledge Graph: ${learning.knowledge_graph.nodes} simpul, ${learning.knowledge_graph.edges} sisi · ` +
        `${learning.council_runs.length} siklus council · Engine Gate: ${(ai.engine_readiness && ai.engine_readiness.native_rc10_gate) || ai.engine_gate || 'CLOSED'}`;
    for (const ep of learning.episodes) {
        cellRow('#learning-episodes', [ep.episode_id.slice(0, 12), ep.strategy, ep.status, ep.regime_tag, ep.net_pnl_usd, ep.drawdown_usd]);
    }
    const failList = document.querySelector('#learning-failures');
    for (const f of learning.museum_of_failures) {
        const li = document.createElement('li');
        li.textContent = `${f.episode_id.slice(0, 12)} · ${f.strategy} (${f.status}) · ${f.regime_tag} · rollback: ${f.rollback_reference}`;
        failList.append(li);
    }
    for (const ev of learning.knowledge_graph.evidence) {
        for (const rel of ev.relations) {
            cellRow('#learning-kg', [ev.episode_id.slice(0, 12), rel.relation, rel.target]);
        }
    }
    for (const cr of learning.council_runs) {
        cellRow('#learning-council', [cr.council_run_id.slice(0, 12), cr.provider, cr.execution_mode || 'deterministic-fallback', String(cr.prior_episode_ids.length), cr.created_utc]);
    }
    const latestRun = learning.council_runs[learning.council_runs.length - 1];
    if (latestRun && latestRun.opinions) {
        for (const op of latestRun.opinions) {
            cellRow('#learning-council-roles', [op.role, op.provider, op.execution_mode || 'deterministic-fallback', op.latency_ms != null ? String(op.latency_ms) : '-', op.summary]);
        }
    }
}
if (operator) {
    document.querySelector('#operator').hidden = false;
    const p = operator.provider || {};
    document.querySelector('#operator-summary').textContent =
        `Gateway: ${p.provider_name || 'offline-deterministic'} (${p.api_base_url || 'none'}) · ` +
        `Inferensi Eksternal: ${p.external_inference_enabled ? 'AKTIF' : 'NONAKTIF'} · ` +
        `Izin Berbayar: ${p.paid_usage_permitted ? 'YA' : 'TIDAK'} · ` +
        `Fallback: ${p.fallback_policy || 'deterministic'} · ` +
        `API Key: ${p.api_key_configured ? 'TERPASANG_DI_ENV' : 'KOSONG'}`;
    if (p.gateway_providers) {
        document.querySelector('#ai-gateway').hidden = false;
        const usage = p.gateway_usage || {};
        const formatUsage = u => u ? [
            `Percobaan ${u.attempts}, sukses ${u.successful}, gagal ${u.failed}, sisa request ${u.remaining_requests}`,
            `token reservasi ${u.reserved_tokens}, dilaporkan ${u.reported_tokens}, sisa ${u.remaining_tokens}`,
            `estimasi ${u.estimated_nano_usd}, batas ${u.spending_ceiling_nano_usd}, sisa ${u.remaining_nano_usd} nano-USD`,
            `biaya aktual ${u.reported_cost_nano_usd ?? 'tidak diketahui'}, latensi ${u.latency_ms} ms`,
            u.overage ? 'batas terlampaui' : ''
        ].filter(Boolean).join(' · ') : 'Belum ada sesi';
        document.querySelector('#gateway-session').textContent =
            [p.mode, p.last_execution_mode, formatUsage(usage.session)].filter(Boolean).join(' · ');
        for (const profile of p.gateway_providers) {
            const available = usage.availability?.[profile.id];
            const models = Object.entries(profile.models).map(([model, tier]) =>
                `${model} (${tier}${available ? (available.includes(model) ? ', tersedia' : ', tidak terverifikasi') : ''})`);
            const subscription = usage.subscriptions?.[profile.id];
            const meters = subscription?.provider_report?.meters;
            const allowance = subscription ? [
                `sisa request lokal ${subscription.local_remaining_requests}`,
                meters ? Object.entries(meters).map(([name, meter]) =>
                    `${name}: ${meter.remaining_percent}% tersisa`).join(', ') : 'kuota akun belum tersedia'
            ].join(' · ') : '';
            cellRow('#gateway-providers', [`${profile.name} (${profile.id})`, profile.capabilities.join(', '),
                `${profile.enabled ? profile.availability : 'nonaktif'} · ${models.join(', ')}`,
                profile.credential_configured ? 'TERPASANG_DI_ENV' : 'KOSONG',
                [formatUsage(usage.providers?.[profile.id]), allowance].filter(Boolean).join(' · ')]);
        }
        for (const event of usage.events || []) {
            const result = [event.result, event.retry && 'retry', event.fallback && 'fallback'].filter(Boolean).join(' · ');
            cellRow('#gateway-events', [event.role, event.provider || 'offline', event.requested_model || '-',
                event.returned_model || '-', event.transport, result, event.latency_ms ?? '-']);
        }
    }
    for (const [role, model] of Object.entries(p.role_models || {})) {
        cellRow('#operator-roles', [role, model]);
    }
    for (const g of (operator.admission_gates || [])) {
        cellRow('#operator-gates', [g.gate, g.status, g.detail]);
    }
    const mSel = document.querySelector('#market-selector');
    for (const m of (operator.markets || [])) {
        mSel.add(new Option(`${m.symbol} (${m.market_class})`, m.instrument_id));
        cellRow('#operator-markets', [m.symbol, m.market_class, m.instrument_id, String(m.price_precision), m.session, m.data_admission]);
    }
}
if (forecastLab) {
    const lab = forecastLab;
    const format = value => value == null ? '—' : Number(value).toFixed(3);
    document.querySelector('#forecast-lab').hidden = false;
    document.querySelector('#lab-summary').textContent =
        `Sintetis · ${lab.partition} · horizon ${lab.horizon_minutes} menit · ${lab.point_statistic} · ${lab.matched_origins}/${lab.eligible_origins} origin cocok`;
    for (const m of lab.models) {
        cellRow('#lab-models', [`${m.provider} / ${m.model}`, m.unavailable ? 'unavailable' : m.mode,
            `${m.matched}/${m.resolved}`, format(m.metrics?.mae), format(m.metrics?.rmse),
            format(m.metrics?.direction_accuracy), format(m.mae_improvement), format(m.interval_coverage),
            format(m.warm_inference_mean_ms),
            format(m.peak_process_rss_bytes == null ? null : m.peak_process_rss_bytes / 1048576),
            `${m.api_attempts} / ${m.estimated_nano_usd ?? '—'}`,
            m.unavailable || `${m.late} terlambat · ${m.unresolved} belum terselesaikan · ${Object.values(m.failures).reduce((a, b) => a+b, 0)} gagal`]);
    }
    const groups = new Map();
    for (const point of lab.forecasts) {
        const id = `${point.provider} / ${point.model} · ${point.scenario}`;
        if (!groups.has(id)) groups.set(id, []);
        groups.get(id).push(point);
    }
    const labSelector = document.querySelector('#lab-series');
    for (const id of groups.keys()) labSelector.add(new Option(id, id));
    const view = LightweightCharts.createChart(document.querySelector('#lab-chart'), {
        autoSize: true, timeScale: { timeVisible: true }
    });
    const predicted = view.addSeries(LightweightCharts.LineSeries, {color: '#2563eb', title: 'Prediksi'});
    const actual = view.addSeries(LightweightCharts.LineSeries, {color: '#15803d', title: 'Aktual'});
    function showForecastLab() {
        const points = (groups.get(labSelector.value) || []).sort((a,b) => a.target.localeCompare(b.target));
        const series = field => points.filter(p => p[field] != null).map(
            p => ({time: Math.floor(Date.parse(p.target)/1000), value: p[field]})
        );
        predicted.setData(series('point'));
        actual.setData(series('actual'));
        view.timeScale().fitContent();
        document.querySelector('#lab-points').replaceChildren();
        for (const p of points) cellRow('#lab-points', [p.target, format(p.point), format(p.actual),
            p.interval.length ? p.interval.map(format).join(' / ') : '—']);
    }
    labSelector.addEventListener('change', showForecastLab);
    showForecastLab();
}
if (dataEngineLab) {
    const lab = dataEngineLab;
    const measurements = [...lab.measurements].sort((a, b) => a.rows - b.rows);
    const format = value => value == null ? '—' : Number(value).toLocaleString('id-ID', {maximumFractionDigits: 3});
    document.querySelector('#data-engine-lab').hidden = false;
    document.querySelector('#data-engine-provenance').textContent =
        `XAU/USD sintetis · ${lab.generator} · seed ${lab.seed} · ${lab.warm_repeats} ulangan · ${lab.dependency_review} · ` +
        Object.entries(lab.versions).map(([name, ver]) => `${name} ${ver}`).join(', ');
    for (const d of measurements) {
        for (const b of d.backends) {
            cellRow('#data-engine-results', [
                `${format(d.rows)} · ${d.logical_sha256.slice(0, 12)} · ${d.first_utc} → ${d.last_utc}`,
                b.backend, format(b.cold_seconds), format(b.aggregation_seconds.median),
                format(b.query_seconds.median), format(b.rows_per_second),
                format(b.peak_rss_bytes == null ? null : b.peak_rss_bytes / 1048576), format(b.cpu_seconds),
                `${format(d.parquet_bytes / 1048576)} / ${format(d.compression_ratio)}×`,
                `${format(d.quality.equal_timestamps)} waktu sama · ${format(d.quality.exact_duplicates)} duplikat · ` +
                    `${format(d.quality.source_reversals)} inversi · ${format(d.quality.missing_minutes)} menit hilang · ` +
                    `${format(d.quality.rejected)} ditolak`,
                d.parity ? 'Setara' : 'Gagal'
            ]);
        }
    }
    const labels = index => format(measurements[Number(index) - 1]?.rows);
    const view = LightweightCharts.createChart(document.querySelector('#data-engine-chart'), {
        autoSize: true, timeScale: { tickMarkFormatter: labels },
        localization: { timeFormatter: labels }
    });
    const backends = [['reference', '#64748b'], ['polars', '#2563eb'], ['duckdb', '#b45309']];
    const series = backends.map(([backend, color]) =>
        [backend, view.addSeries(LightweightCharts.LineSeries, {color, title: backend})]);
    const metric = document.querySelector('#data-engine-metric');
    function showDataEngine() {
        for (const [backend, lineSeries] of series) {
            const data = measurements.flatMap((d, index) => {
                const value = d.backends.find(b => b.backend === backend)?.[metric.value];
                return value == null ? [] : [{
                    time: index + 1, value: metric.value === 'peak_rss_bytes' ? value / 1048576 : value
                }];
            });
            lineSeries.setData(data);
        }
        view.timeScale().fitContent();
    }
    metric.addEventListener('change', showDataEngine);
    showDataEngine();
}
document.documentElement.dataset.ready = 'true';
</script></html>
""").encode()


def _read_run(db, run_id):
    manifest, evidence = read_completed(db, run_id)
    replay = evidence["replay"]
    if type(replay.get("synthetic")) is not bool:
        raise ValueError("missing dataset classification")

    def seconds(value):
        return int(datetime.fromisoformat(value).timestamp())

    bars = [{"time": seconds(bar["start"]),
             **{key: float(bar[key]) for key in ("open", "high", "low", "close")}}
            for bar in evidence["bars"]]
    markers = []
    available = {bar["time"] for bar in bars}
    for event in evidence["structure"]:
        time = seconds(event["available_at"]) // 60 * 60
        if event["minutes"] == 1 and time in available and event["kind"] != "pivot":
            markers.append({"time": time, "shape": "circle", "position": "aboveBar",
                            "color": "#52618d", "text": event["kind"].upper()})
    for fill in replay["fills"]:
        time = seconds(fill["utc"]) // 60 * 60
        if time in available:
            buy = fill["side"] == "BUY"
            markers.append({
                "time": time, "shape": "arrowUp" if buy else "arrowDown",
                "position": "belowBar" if buy else "aboveBar",
                "color": "#1b8182" if buy else "#bd6155", "text": fill["side"],
            })
    return {"bars": bars, "markers": sorted(markers, key=lambda item: item["time"]),
            "replay": replay, "run": run_id, "manifest": manifest,
            "equity": evidence.get("equity", []), "predictions": []}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("run_id")
    parser.add_argument("bundle", type=Path)
    parser.add_argument("license", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--compare", action="append", default=[])
    parser.add_argument("--predictions", type=Path)
    parser.add_argument("--registry", type=Path)
    parser.add_argument("--memory", type=Path)
    parser.add_argument("--provider-config", type=Path)
    args = parser.parse_args()
    provider_status = None
    if args.provider_config is not None:
        from azworxquant.v6.ai_provider import load_ai_config

        from azworxquant.v6.ai_gateway import parse_registry, strict_json
        with args.provider_config.open("rb") as handle:
            raw = handle.read(262145)
        if len(raw) > 262144:
            parser.error("provider configuration too large")
        data = strict_json(raw)
        provider_status = (
            parse_registry(data) if "schema_version" in data
            else load_ai_config(args.provider_config)
        ).public_summary()
    publish(args.output, render(args.database, args.run_id, args.bundle.read_bytes(), args.license.read_bytes(),
                                    compare=args.compare, journal=args.predictions, registry=args.registry,
                                    memory=args.memory, provider_status=provider_status,
                                    admission_gates=(json.loads(args.admission_gates.read_text(encoding='utf-8'))
                                                     if args.admission_gates else None)))


if __name__ == "__main__":
    main()
