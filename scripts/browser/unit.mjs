import assert from 'node:assert/strict';
import test from 'node:test';
import {intervalValue, parseMetrics} from '../../apps/api/console/monitoring.js';
import {safeInteger} from '../../apps/api/console/ui.js';

test('Prometheus series aggregate partitions and distinguish delivery outcomes', () => {
  const values = parseMetrics([
    '# TYPE broker_disk_bytes gauge',
    'broker_disk_bytes{workspace="demo",topic="orders",partition="0"} 4',
    'broker_disk_bytes{workspace="demo",topic="orders",partition="1"} 6',
    'webhook_delivery_total{outcome="success"} 0',
    'webhook_delivery_total{outcome="failure"} 2',
  ].join('\n'));
  assert.equal(values.get('broker_disk_bytes'), 10);
  assert.equal(values.get('webhook_delivery_total{outcome="success"}'), 0);
  assert.equal(values.get('webhook_delivery_total{outcome="failure"}'), 2);
  assert.equal(values.get('events_published_total'), undefined);
});

test('capture rates and mean append time only in valid intervals', () => {
  const last = {at: 1000, uptime: 30, published: 6, seconds: 0.25};
  assert.deepEqual(intervalValue(last, {at: 6000, uptime: 35, published: 16, seconds: 0.5}), {rate: 2, latency: 25});
  assert.deepEqual(intervalValue(last, {at: 6000, uptime: 2, published: 16, seconds: 0.5}), {rate: undefined, latency: undefined});
  assert.deepEqual(intervalValue(last, {at: 6000, uptime: 35, published: 6, seconds: 0.25}), {rate: 0, latency: undefined});
});

test('offset validation refuses numbers JavaScript cannot represent exactly', () => {
  assert.equal(safeInteger('0', 'Offset'), 0);
  for (const raw of [' ', '-1', '0.1', '9007199254740993']) assert.throws(() => safeInteger(raw, 'Offset'));
});

