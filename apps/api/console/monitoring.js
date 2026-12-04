import {button, bytes, count, el, get, link, notice, panel, pill, request, table} from './ui.js';

export function parseMetrics(raw) {
  const values = new Map();
  for (const line of raw.split('\n')) {
    const match = /^([a-z_]+)(\{[^}]+\})?\s+([0-9.Ee+-]+)$/.exec(line);
    if (!match) continue;
    const value = Number(match[3]);
    if (!Number.isFinite(value)) continue;
    const key = match[1] === 'webhook_delivery_total' ? match[1] + (match[2] || '') : match[1];
    values.set(key, (values.get(key) ?? 0) + value);
  }
  return values;
}
function value(metrics, name) { return metrics.get(name); }
function sum(metrics, name) { return metrics.get(name) ?? 0; }
const outcome = (metrics, name) => value(metrics, 'webhook_delivery_total{outcome="' + name + '"}');
function duration(seconds) {
  if (!Number.isFinite(seconds)) return '—';
  const whole = Math.floor(seconds);
  return Math.floor(whole / 3600) + 'h ' + Math.floor(whole / 60) % 60 + 'm ' + whole % 60 + 's';
}
function metric(title, result, note) {
  return el('article', {class: 'panel metric'}, el('small', {}, title), el('strong', {}, result), el('small', {}, note));
}
async function snapshot() {
  return parseMetrics((await request('/metrics', 'GET', undefined, 'text')).value);
}
export async function overview() {
  const [health, ready, metrics] = await Promise.allSettled([get('/health'), get('/ready'), snapshot()]);
  const state = ready.status === 'fulfilled' ? pill('Ready', 'good') :
    pill(ready.reason.status === 503 ? 'Not ready' : 'Readiness unavailable', 'warn');
  const broker = health.status === 'fulfilled' ? health.value : {};
  const content = el('div', {class: 'stack'}, panel('Broker', el('div', {class: 'actions'},
    state, pill(broker.status || 'Process status unavailable'), pill(broker.version || 'Version unavailable'), pill('Single node'))));
  if (metrics.status === 'rejected') {
    content.append(notice(metrics.reason.message, true));
    return content;
  }
  const data = metrics.value;
  const pressure = value(data, 'broker_storage_pressure');
  content.append(el('div', {class: 'grid'},
    metric('Topics', count(value(data, 'active_topics')), 'Workspace catalog'),
    metric('Partitions', count(value(data, 'active_partitions')), 'Workspace catalog'),
    metric('Retained events', count(sum(data, 'partition_retained_events')), 'Current disk records'),
    metric('Published events', count(value(data, 'events_published_total')), 'Appends since broker start'),
    metric('Consumer groups', count(value(data, 'active_consumer_groups')), 'Persisted groups'),
    metric('Active memberships', count(value(data, 'active_consumers')), 'Unexpired process-local memberships'),
    metric('Total consumer lag', count(sum(data, 'consumer_lag')), 'Across all groups, includes expired offsets'),
    metric('Process uptime', duration(value(data, 'broker_uptime_seconds')), 'Resets on broker restart')));
  content.append(el('div', {class: 'split'},
    panel('Storage', table(['Measurement', 'Current value'], [
      ['Workspace retained segments', bytes(sum(data, 'broker_disk_bytes'))],
      ['Node filesystem available', bytes(value(data, 'broker_filesystem_available_bytes'))],
      ['Node filesystem capacity', bytes(value(data, 'broker_filesystem_capacity_bytes'))],
      ['Append admission pressure', pressure === undefined ? '—' : pressure === 1 ? pill('Near reserve', 'warn') : pill('Clear', 'good')],
    ])),
    panel('Webhook delivery outcomes', table(['Outcome', 'Recorded attempts'], [
      ['Succeeded', count(outcome(data, 'success'))], ['Failed', count(outcome(data, 'failure'))],
      ['Unknown', count(outcome(data, 'unknown'))],
    ]), el('small', {}, 'Durable workspace totals. A single event can have several attempts.'))),
    link('View monitoring charts →', 'monitoring'));
  return content;
}

const history = [];
let sampling;
let generation = 0;
export function stopSampling(clear = false) {
  generation++;
  clearInterval(sampling);
  if (clear) history.length = 0;
}
export function intervalValue(previous, current) {
  const elapsed = (current.at - previous.at) / 1000;
  const uptime = current.uptime - previous.uptime;
  const published = current.published - previous.published;
  const seconds = current.seconds - previous.seconds;
  if (elapsed <= 0 || uptime < 0 || Math.abs(elapsed - uptime) > 2 || published < 0 || seconds < 0) {
    return {rate: undefined, latency: undefined};
  }
  return {rate: published / elapsed, latency: published > 0 ? 1000 * seconds / published : undefined};
}
function chart(title, samples, from, to, key, format, description) {
  const points = samples.filter((sample) => Number.isFinite(sample[key]));
  const last = samples.at(-1)?.[key];
  const high = Math.max(...points.map((point) => point[key]), 0);
  const canvas = el('canvas', {class: 'chart', width: 460, height: 110, role: 'img',
    'aria-label': title + ', latest ' + format(last) + (points.length ? ', peak ' + format(high) : '')});
  const ctx = canvas.getContext('2d');
  if (ctx && points.length) {
    ctx.strokeStyle = '#2a3746';
    for (const y of [12, 54, 96]) {
      ctx.beginPath(); ctx.moveTo(4, y); ctx.lineTo(456, y); ctx.stroke();
    }
    const ceiling = high || 1;
    ctx.strokeStyle = '#6ee7c3';
    ctx.fillStyle = '#6ee7c3';
    ctx.lineWidth = 2;
    let prior;
    for (const sample of samples) {
      if (!Number.isFinite(sample[key])) { prior = undefined; continue; }
      const x = 4 + 452 * (sample.at - from) / Math.max(1, to - from);
      const y = 96 - 84 * sample[key] / ceiling;
      if (prior) {
        ctx.beginPath(); ctx.moveTo(...prior); ctx.lineTo(x, y); ctx.stroke();
      }
      ctx.fillRect(x - 2, y - 2, 4, 4);
      prior = [x, y];
    }
  }
  return panel(title,
    el('div', {class: 'actions'}, el('strong', {}, format(last)), el('small', {}, points.length ? 'Peak ' + format(high) : 'Waiting for measurements')),
    points.length ? canvas : emptyChart(),
    el('div', {class: 'chart-labels'}, el('span', {}, new Date(from).toLocaleTimeString()), el('span', {}, new Date(to).toLocaleTimeString())),
    el('small', {}, description));
}
function emptyChart() { return el('p', {class: 'empty'}, 'No samples in this range.'); }
const decimal = (v, unit) => Number.isFinite(v) ? v.toFixed(2) + ' ' + unit : '—';
export async function monitoring() {
  const token = generation;
  const results = el('div', {class: 'grid'});
  const status = el('div', {role: 'status'});
  const range = el('select', {'aria-label': 'Time range'},
    [1, 5, 15].map((minutes) => el('option', {value: minutes}, 'Last ' + minutes + ' min')));
  range.value = '5';
  function draw() {
    const end = Date.now();
    const start = end - Number(range.value) * 60_000;
    const visible = history.filter((sample) => sample.at >= start);
    results.replaceChildren(
      chart('Publish throughput', visible, start, end, 'rate', (n) => decimal(n, 'events/s'), 'Interval rate from process-local durable append counters.'),
      chart('Mean publish latency', visible, start, end, 'latency', (n) => decimal(n, 'ms'), 'Successful appends in each interval, including fsync.'),
      chart('Consumer lag', visible, start, end, 'lag', count, 'Total distance to partition high watermarks, including expired offsets.'),
      chart('Retained disk usage', visible, start, end, 'retained', bytes, 'Workspace segment bytes.'),
      chart('Filesystem available', visible, start, end, 'available', bytes, 'Shared node filesystem.'),
      chart('Storage pressure', visible, start, end, 'pressure', (n) => n === 1 ? 'Near reserve' : n === 0 ? 'Clear' : '—', 'Append admission proximity to the filesystem reserve.'),
      chart('Webhook success', visible, start, end, 'success', count, 'Durable recorded attempt outcomes.'),
      chart('Webhook failure', visible, start, end, 'failure', count, 'Durable recorded attempt outcomes.'),
      chart('Webhook unknown', visible, start, end, 'unknown', count, 'Durable recorded attempt outcomes.'),
      chart('Broker uptime', visible, start, end, 'uptime', duration, 'HTTP process uptime.'));
  }
  let pending = false;
  async function sample() {
    if (pending) return;
    pending = true;
    try {
      const metrics = await snapshot();
      if (token !== generation) return;
      const record = {at: Date.now(), uptime: value(metrics, 'broker_uptime_seconds'),
        published: value(metrics, 'events_published_total'), seconds: value(metrics, 'publish_latency_seconds_sum'),
        lag: sum(metrics, 'consumer_lag'), retained: sum(metrics, 'broker_disk_bytes'),
        available: value(metrics, 'broker_filesystem_available_bytes'), pressure: value(metrics, 'broker_storage_pressure'),
        success: outcome(metrics, 'success'), failure: outcome(metrics, 'failure'), unknown: outcome(metrics, 'unknown')};
      const previous = history.at(-1);
      if (previous) Object.assign(record, intervalValue(previous, record));
      history.push(record);
      while (history.length > 180 || history[0].at < record.at - 900_000) history.shift();
      draw();
    } catch (error) {
      if (token === generation) status.replaceChildren(notice(error.message, true));
    } finally { pending = false; }
  }
  range.addEventListener('change', draw);
  draw();
  if (token === generation) {
    void sample();
    sampling = setInterval(() => { status.replaceChildren(); void sample(); }, 5000);
  }
  return el('div', {class: 'stack'},
    panel('Sample window', el('div', {class: 'actions'}, el('label', {}, 'Time range', range),
      button('Sample now', sample, status), el('small', {}, 'Samples every 5s while this screen is open. History is kept in this browser tab.')), status), results);
}

