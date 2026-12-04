import {admin, button, code, confirmAction, count, details, el, empty, field, form, get, link, loadInto,
  notice, nowLabel, panel, pill, request, table, toast, topicPath} from './ui.js';
import {chooseTopic, eventDetails, rangeForm, topicSelect} from './streams.js';

function paginated(status, previous, next) {
  return el('div', {class: 'actions pager'}, button('Previous page', previous || (() => {}), status, {disabled: !previous}),
    button('Next page', next || (() => {}), status, {disabled: !next}));
}
function secretBox(label, value) {
  const box = panel(label, el('p', {class: 'muted'}, 'Copy this value now. It is only available here after creation.'),
    el('pre', {tabindex: 0}, value));
  const dismiss = el('button', {type: 'button'}, 'Dismiss secret');
  dismiss.addEventListener('click', () => box.remove());
  box.append(dismiss);
  return box;
}

export async function deadLetters(params) {
  const {available, selected} = await chooseTopic(params, (item) => item.name.endsWith('.DLQ'));
  if (!selected) return panel('Failed deliveries', empty('A DLQ topic appears when a webhook exhausts retries or records a terminal failure.'), admin() ? link('Manage webhooks →', 'webhooks') : undefined);
  const path = topicPath(selected.name) + '/dead-letters';
  const {partitions} = await get(topicPath(selected.name));
  const output = el('div');
  let cursors = [];
  function record(entry, refresh) {
    const failed = entry.event.data || {};
    const id = failed.original_event?.id;
    const attempt = el('div');
    const auditOutput = el('div');
    const coordinates = {partition: entry.event.partition, offset: entry.event.offset};
    async function audit(after = '') {
      const page = await get(path + '/audit?' + new URLSearchParams({...coordinates, after}));
      auditOutput.replaceChildren(table(['Timestamp', 'Action attempted', 'Actor'], page.entries.map((item) => [
        nowLabel(item.created_at), item.action, item.actor,
      ]), 'No resolution attempts recorded.'),
      page.next_cursor ? button('More audit entries', () => audit(page.next_cursor), attempt) : undefined);
    }
    const controls = el('div', {class: 'actions'});
    if (admin() && !entry.error && entry.decision?.status !== 'complete') {
      for (const action of ['retry', 'discard']) {
        if (entry.decision && entry.decision.action !== action) continue;
        controls.append(button(action === 'retry' ? 'Retry delivery' : 'Discard record', async () => {
          if (!await confirmAction(action === 'retry' ?
            'Republish the original event? The new event can be delivered more than once.' :
            'Mark this dead letter discarded? Its retained log record remains inspectable.')) return;
          await request(path + '/' + action, 'POST', {...coordinates, confirm: true});
          toast(action === 'retry' ? 'Retry saved. The event was republished.' : 'Discard saved.');
          await refresh();
        }, attempt, {class: action === 'discard' ? 'danger' : undefined}));
      }
    }
    if (admin()) controls.append(button('Load audit history', () => audit(), attempt));
    if (admin() && id && failed.subscription_id) controls.append(link('View delivery history', 'webhooks',
      {subscription: failed.subscription_id, event_id: id}));
    return details('Inspect failure',
      entry.error ? notice(entry.error, true) : table(['Failure detail', 'Value'], [
        ['Classification', failed.error], ['Attempts', failed.attempts],
        ['Original topic', failed.original_topic], ['Original partition / offset', failed.original_partition + ' / ' + failed.original_offset],
        ['Original event ID', id], ['Subscription', failed.subscription_id], ['Failed at', nowLabel(failed.failed_at)],
      ]),
      failed.original_event?.id ? eventDetails(failed.original_event) : eventDetails(entry.event),
      entry.decision ? details('Saved resolution', code(entry.decision)) : undefined,
      controls, attempt, auditOutput);
  }
  async function page(query) {
    await loadInto(output, async () => {
      const data = await get(path + '?' + new URLSearchParams(query));
      const fixed = {...query, end_offset: data.end_offset};
      const status = el('div');
      return panel('Failures · partition ' + query.partition,
        el('p', {class: 'muted'}, count(data.scanned) + ' scanned · next offset ' + data.next_offset),
        table(['DLQ offset', 'Original type', 'Failure reason', 'Resolution', 'Record'], data.entries.map((entry) => [
          count(entry.event.offset), entry.event.data?.original_event?.type, entry.event.data?.error,
          entry.decision ? pill(entry.decision.action + ' · ' + entry.decision.status) : pill('Open', 'warn'),
          record(entry, () => page(fixed)),
        ]), 'No failed records on this page.'),
        paginated(status,
          cursors.length ? () => page({...fixed, offset: cursors.pop()}) : undefined,
          data.done ? undefined : () => { cursors.push(query.offset); return page({...fixed, offset: data.next_offset}); }), status);
    });
  }
  void page({partition: 0, offset: partitions[0].oldest_offset, limit: 50});
  return el('div', {}, panel('Select a dead-letter stream', topicSelect(available, selected, 'dlq'),
    rangeForm(partitions, (query) => { cursors = []; return page(query); }, false),
    el('p', {class: 'muted'}, 'Webhook delivery is at least once. A destination may have processed an event even when the outcome is unknown.')),
    output);
}

function attempts(entries, historical) {
  return table(['Event ID', 'Attempt', 'Status', 'HTTP', 'Latency', 'Retry at', historical ? 'Recorded' : 'Started', 'Detail'],
    entries.map((entry) => {
      const a = entry.attempt;
      const tone = a.status === 'delivered' ? 'good' : a.status === 'failed' || a.status === 'dlq' ? 'bad' : 'warn';
      return [entry.event_id, String(a.attempts), pill(a.status, tone), a.http_status || '—',
        a.latency_ms ? a.latency_ms + ' ms' : '—', nowLabel(a.next_attempt_at),
        nowLabel(historical ? entry.recorded_at : a.started_at), a.error || '—'];
    }), 'No delivery attempts recorded.');
}
function generatedSecret() {
  return Array.from(crypto.getRandomValues(new Uint8Array(32)), (byte) => byte.toString(16).padStart(2, '0')).join('');
}
export async function webhooks(params) {
  const available = (await get('/v1/topics')).filter((item) => !item.name.endsWith('.DLQ'));
  const root = el('div');
  const issued = el('div');
  const inventory = el('div');
  const history = el('div');
  const base = '/v1/webhooks';
  async function catalog() {
    await loadInto(inventory, async () => {
      const entries = await get(base);
      const status = el('div');
      return panel('Subscriptions', table(['Topic', 'Destination', 'Status', 'Attempts', 'Header names', 'Actions'], entries.map((sub) => [
        sub.topic, sub.url, sub.paused ? pill('Paused', 'warn') : pill('Active', 'good'),
        String(sub.max_attempts) + ' · ' + sub.delay_seconds + 's base delay', (sub.header_names || []).join(', ') || '—',
        el('div', {class: 'actions'}, link('Delivery history', 'webhooks', {subscription: sub.id}),
          button(sub.paused ? 'Resume' : 'Pause', async () => {
            await request(base + '/' + encodeURIComponent(sub.id), 'PATCH', {paused: !sub.paused});
            toast(sub.paused ? 'Subscription resumed.' : 'Subscription paused.');
            await catalog();
          }, status)),
      ]), 'No webhook subscriptions in this workspace.'), status);
    });
  }
  const subscription = params.get('subscription');
  const event = params.get('event_id') || '';
  if (subscription) {
    const target = base + '/' + encodeURIComponent(subscription);
    let cursors = [];
    const data = el('div');
    async function page(after = '') {
      await loadInto(data, async () => {
        const result = await get(target + '/history?' + new URLSearchParams({after, limit: '25', event_id: event}));
        const status = el('div');
        return el('div', {}, attempts(result.entries, true),
          paginated(status, cursors.length ? () => page(cursors.pop()) : undefined,
            result.has_more ? () => { cursors.push(after); return page(result.next_cursor); } : undefined), status);
      });
    }
    const attemptStates = el('div');
    const status = el('div');
    history.append(panel(event ? 'Delivery history · ' + event : 'Delivery history',
      el('p', {class: 'muted'}, 'Subscription ' + subscription),
      el('div', {class: 'actions'}, button('Refresh history', () => { cursors = []; return page(); }, status),
        button('Load current attempt states', async () => {
          attemptStates.replaceChildren(panel('Attempt states', attempts(await get(target + '/attempts'), false)));
        }, status), subscription && event ? link('All events for this subscription', 'webhooks', {subscription}) : undefined),
      status, data), attemptStates);
    void page();
  }
  root.append(panel('Webhook administration', available.length ? details('Create subscription', form([
    field('Topic', 'topic', {options: available.map((item) => item.name), required: true}),
    field('HTTPS destination', 'url', {type: 'url', required: true, placeholder: 'https://receiver.example.com/events'}),
    field('Maximum attempts', 'max_attempts', {type: 'number', min: 1, max: 20, value: 5, required: true}),
    field('Base delay (seconds)', 'delay_seconds', {type: 'number', min: 1, max: 3600, value: 5, required: true}),
    field('Encrypted custom headers (JSON)', 'headers', {multiline: true, placeholder: '{}'}),
    field('Signing secret (optional)', 'secret', {type: 'password', minlength: 32, maxlength: 1024, autocomplete: 'new-password',
      placeholder: 'Generate automatically if blank'}),
  ], 'Create subscription', async (values, node) => {
    const secret = values.secret || generatedSecret();
    const headers = JSON.parse(values.headers || '{}');
    await request(base, 'POST', {...values, headers, secret, max_attempts: Number(values.max_attempts),
      delay_seconds: Number(values.delay_seconds)});
    node.reset();
    issued.replaceChildren(secretBox('Webhook signing secret', secret));
    toast('Subscription created.');
    await catalog();
  })) : empty('Create a source topic first.'),
  details('Verify webhook signatures', el('p', {}, 'Read X-EventCore-Timestamp and X-EventCore-Signature. Verify v1= followed by the hex HMAC-SHA256 of the timestamp, a period, and the exact raw body bytes. Compare in constant time and reject stale timestamps. Deduplicate X-EventCore-ID at the receiver.'))),
  issued, history, inventory);
  void catalog();
  return root;
}

export async function keys() {
  const issued = el('div');
  const inventory = el('div');
  const base = '/v1/keys';
  let cursors = [];
  async function list(after = '') {
    await loadInto(inventory, async () => {
      const response = await get(base + '?' + new URLSearchParams({after}));
      const status = el('div');
      return panel('Workspace credentials', table(['Name / ID', 'Scopes', 'Expires', 'Last used', 'Status', 'Action'], response.keys.map((key) => [
        el('div', {}, el('strong', {}, key.name), el('br'), el('small', {class: 'mono'}, key.id)),
        key.scopes.join(', '), nowLabel(key.expires_at), nowLabel(key.last_used_at),
        key.revoked ? pill('Revoked', 'warn') : new Date(key.expires_at) <= new Date() ? pill('Expired', 'warn') : pill('Active', 'good'),
        key.revoked ? '—' : button('Revoke', async () => {
          if (!await confirmAction('Revoke the API key named ' + key.name + '? Clients using it will lose access.')) return;
          await request(base + '/' + encodeURIComponent(key.id), 'DELETE');
          toast('API key revoked.');
          await list(after);
        }, status, {class: 'danger'}),
      ]), 'No keys on this page.'),
      paginated(status, cursors.length ? () => list(cursors.pop()) : undefined,
        response.next_cursor ? () => { cursors.push(after); return list(response.next_cursor); } : undefined), status);
    });
  }
  const create = form([
    field('Name', 'name', {required: true, maxlength: 128}),
    field('Scopes (comma separated)', 'scopes', {required: true, placeholder: 'topic:orders:produce'}),
    field('Expires in days', 'days', {type: 'number', min: 1, max: 365, value: 30, required: true}),
  ], 'Create key', async (values, node) => {
    const scopes = values.scopes.split(',').map((scope) => scope.trim()).filter(Boolean);
    const expires_at = new Date(Date.now() + Number(values.days) * 86_400_000).toISOString();
    const result = await request(base, 'POST', {name: values.name, scopes, expires_at});
    issued.replaceChildren(secretBox('New API key', result.value.token));
    node.reset();
    toast('API key created.');
    cursors = [];
    await list();
  });
  void list();
  return el('div', {}, panel('Issue a credential', create), issued, inventory);
}

