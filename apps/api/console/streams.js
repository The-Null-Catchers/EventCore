import {admin, canConsume, button, bytes, code, confirmAction, count, details, el, empty, field, form, get, link,
  loadInto, notice, nowLabel, panel, pill, request, safeInteger, table, toast, topicPath} from './ui.js';

const int = (min = 0, max = Number.MAX_SAFE_INTEGER) => ({type: 'number', min, max, step: 1});
const name = {required: true, maxlength: 128, pattern: '[A-Za-z0-9][A-Za-z0-9._\\-]{0,127}'};
export async function chooseTopic(params, accept = () => true) {
  const available = (await get('/v1/topics')).filter(accept);
  return {available, selected: available.find((topic) => topic.name === params.get('topic')) || available[0]};
}
export function topicSelect(available, selected, route) {
  const label = field('Topic', 'topic', {options: available.map((topic) => topic.name), value: selected.name});
  label.lastElementChild.addEventListener('change', (event) => {
    location.hash = link('', route, {topic: event.target.value}).hash;
  });
  return label;
}
function topicTable(values) {
  return table(['Topic', 'Partitions', 'Retention bytes', 'Schema'], values.map((topic) => [
    link(topic.name, 'topics', {topic: topic.name}), count(topic.partitions), bytes(topic.retention_bytes),
    topic.schema ? pill('JSON Schema') : '—',
  ]), 'No topics match this search.');
}
export async function topics(params) {
  const {available, selected} = await chooseTopic(params);
  const list = el('div', {}, topicTable(available));
  const search = field('Search topics', 'topic_search', {type: 'search', placeholder: 'Filter by name'});
  search.lastElementChild.disabled = available.length === 0;
  search.lastElementChild.addEventListener('input', (event) => {
    list.replaceChildren(topicTable(available.filter((topic) => topic.name.toLowerCase().includes(event.target.value.toLowerCase()))));
  });
  const root = el('div');
  if (admin()) {
    root.append(panel('Topic administration', details('Create topic', form([
      field('Name', 'name', name), field('Partitions (immutable)', 'partitions', {...int(1, 256), value: '3', required: true}),
      field('Description', 'description', {maxlength: 1024}),
      field('Max event bytes', 'max_event_bytes', {...int(1, 1048576), placeholder: 'Broker default'}),
      field('Retention bytes', 'retention_bytes', {...int(), placeholder: '0 disables size retention'}),
      field('Retention seconds', 'retention_seconds', {...int(), placeholder: '0 disables age retention'}),
      field('JSON Schema (optional)', 'schema', {multiline: true, class: 'wide'}),
    ], 'Create topic', async (values, element) => {
      const data = {name: values.name, partitions: Number(values.partitions), description: values.description};
      for (const key of ['max_event_bytes', 'retention_bytes', 'retention_seconds']) {
        if (values[key] !== '') data[key] = safeInteger(values[key], key);
      }
      if (values.schema.trim()) data.schema = JSON.parse(values.schema);
      await request('/v1/topics', 'POST', data);
      element.reset();
      toast('Topic created.');
      location.hash = link('', 'topics', {topic: data.name}).hash;
    }))));
  }
  const topicInfo = el('div');
  root.append(el('div', {class: 'split'}, panel('Topic catalog', search, list), topicInfo));
  if (!selected) topicInfo.append(panel('Topic details', empty('Create a topic to see partition bounds and schema.')));
  else void loadInto(topicInfo, async () => {
    const data = await get(topicPath(selected.name));
    return panel(data.topic.name, el('p', {class: 'muted'}, data.topic.description || 'Topic details'),
      table(['Partition', 'Oldest retained', 'High watermark', 'Retained', 'Bytes'], data.partitions.map((part, index) => [
        String(index), count(part.oldest_offset), count(part.next_offset), count(part.events), bytes(part.bytes),
      ])), el('p', {class: 'muted'}, 'Retention ' + bytes(data.topic.retention_bytes) + ' / ' + count(data.topic.retention_seconds) +
        ' seconds · Max event ' + bytes(data.topic.max_event_bytes)),
      data.topic.schema ? details('View schema', code(data.topic.schema)) : el('p', {class: 'muted'}, 'Schema validation is disabled.'),
      link('Open in Event Explorer →', 'explorer', {topic: data.topic.name}));
  });
  return root;
}

export function eventDetails(event) {
  return details('Inspect ' + event.id,
    table(['Field', 'Value'], [['Event ID', event.id], ['Timestamp', event.timestamp], ['Partition', event.partition],
      ['Offset', event.offset], ['Type', event.type], ['Key', event.key ?? '—']]),
    el('h3', {}, 'Payload'), code(event.data), el('h3', {}, 'Headers'), code(event.headers || {}));
}
export function rangeForm(partitions, apply, withFilters = true) {
  const fields = [
    field('Partition', 'partition', {options: partitions.map((_, index) => String(index))}),
    field('Start offset', 'offset', {...int(), required: true, value: String(partitions[0].oldest_offset)}),
  ];
  if (withFilters) fields.push(
    field('Event type', 'type', {maxlength: 128}), field('Event key', 'key'), field('Event ID', 'id'),
    field('From time (local)', 'from_time', {type: 'datetime-local', step: 1}),
    field('Until time (local)', 'until_time', {type: 'datetime-local', step: 1}));
  const node = form(fields, 'Scan page', (values) => {
    const query = {partition: safeInteger(values.partition, 'Partition'), offset: safeInteger(values.offset, 'Offset'), limit: 50};
    for (const key of ['type', 'key', 'id', 'from_time', 'until_time']) {
      if (values[key]) query[key] = key.endsWith('_time') ? new Date(values[key]).toISOString() : values[key];
    }
    return apply(query);
  });
  node.elements.partition.addEventListener('change', () => {
    node.elements.offset.value = partitions[Number(node.elements.partition.value)].oldest_offset;
  });
  return node;
}
function replayForm(source, available, scope) {
  const candidates = available.filter((item) => item.name !== source && !item.name.endsWith('.DLQ'));
  if (!candidates.length) return empty('Create a destination topic to replay this snapshot.');
  const output = el('div');
  const replay = form([
    field('Target topic', 'target', {options: candidates.map((item) => item.name)}),
    field('Replay run ID', 'replay_id', {...name, placeholder: 'archive-run-001'}),
    field('Next source offset', 'offset', {...int(), value: String(scope.offset), required: true}),
  ], 'Replay page', async (values, node) => {
    const offset = safeInteger(values.offset, 'Offset');
    if (!await confirmAction('Copy a bounded page into ' + values.target + '? Source records and committed offsets stay as they are.')) return;
    output.replaceChildren();
    const data = {...scope, offset, target: values.target, replay_id: values.replay_id, confirm: true};
    try {
      const result = (await request(topicPath(source) + '/replay', 'POST', data)).value;
      node.elements.offset.value = result.next_offset;
      output.replaceChildren(notice(count(result.receipts.length) + ' receipts · ' +
        (result.done ? 'Snapshot complete' : 'Next source offset ' + result.next_offset)),
      details('Inspect receipts', code(result.receipts)));
      if (result.done) node.hidden = true;
    } catch (error) {
      if (Number.isSafeInteger(error.details?.next_offset)) {
        node.elements.offset.value = error.details.next_offset;
        output.replaceChildren(details('Partial replay progress', code(error.details)));
      }
      throw error;
    }
  });
  return el('div', {}, el('p', {class: 'muted'}, 'Replay scans up to 50 records per action. Keep the same run ID and target to resume. Receipt deduplication is bounded.'), replay, output);
}
export async function explorer(params) {
  const {available, selected} = await chooseTopic(params);
  if (!selected) return panel('Events', empty('Create a topic and publish an event to inspect its log.'));
  const route = topicPath(selected.name);
  const {partitions} = await get(route);
  const result = el('div');
  const exportStatus = el('div');
  let previous = [];
  let scanRun = 0;
  async function scan(query) {
    const current = ++scanRun;
    result.replaceChildren(notice('Scanning partition…'));
    try {
      const page = await get(route + '/events?' + new URLSearchParams(query));
      if (scanRun !== current) return;
      const fixed = {...query, end_offset: page.end_offset};
      const pagerStatus = el('div');
      const actions = el('div', {class: 'actions pager'},
        button('Previous page', async () => scan({...fixed, offset: previous.pop()}), pagerStatus, {disabled: previous.length === 0}),
        button('Next page', async () => {
          previous.push(query.offset);
          await scan({...fixed, offset: page.next_offset});
        }, pagerStatus, {disabled: page.done}),
        button('Export page (JSONL)', async () => {
          const exported = await request(route + '/export?' + new URLSearchParams(fixed), 'GET', undefined, 'blob');
          const url = URL.createObjectURL(exported.value);
          el('a', {href: url, download: selected.name + '-p' + query.partition + '-' + query.offset + '.jsonl'}).click();
          setTimeout(() => URL.revokeObjectURL(url), 1000);
        }, exportStatus));
      result.replaceChildren(panel('Partition ' + query.partition + ' · snapshot [' + query.offset + ', ' + page.end_offset + ')',
        el('p', {class: 'muted'}, count(page.scanned) + ' scanned · ' + count(page.events.length) +
          ' matched · next offset ' + count(page.next_offset)),
        table(['Offset', 'Type', 'Key', 'Timestamp', 'Event ID / details'], page.events.map((event) => [
          count(event.offset), event.type, event.key, nowLabel(event.timestamp), eventDetails(event),
        ]), 'No matches on this page. Continue scanning if the snapshot has more records.'),
        actions, pagerStatus, exportStatus, canConsume() ? details('Replay snapshot', replayForm(selected.name, available, fixed)) : undefined));
    } catch (error) {
      if (scanRun !== current) return;
      result.replaceChildren(notice(error.message, true),
        error.status === 416 ? empty('Retention or the partition watermark changed. Refresh this screen and choose an available offset.') : undefined);
    }
  }
  const filters = rangeForm(partitions, (query) => { previous = []; return scan(query); });
  void scan({partition: 0, offset: partitions[0].oldest_offset, limit: 50});
  return el('div', {}, panel('Read a partition', topicSelect(available, selected, 'explorer'), filters), result);
}

export async function producer(params) {
  const {available, selected} = await chooseTopic(params, (item) => !item.name.endsWith('.DLQ'));
  if (!selected) return panel('Publish', empty('Create a topic before publishing.'));
  const output = el('div');
  const endpoint = topicPath(selected.name) + '/events';
  const receipts = (response, items) => {
    output.replaceChildren(panel('Broker response · HTTP ' + response.status,
      table(['Item', 'Result', 'Partition', 'Offset', 'Timestamp', 'Event ID'], items.map((item, index) => [
        String(index + 1), item.error ? pill('HTTP ' + item.status + ' · ' + item.error, 'bad') :
          pill(item.event.deduplicated ? 'Deduplicated' : 'Appended', 'good'), item.event?.partition,
        item.event ? count(item.event.offset) : '—', nowLabel(item.event?.timestamp), item.event?.id,
      ]))));
  };
  const single = form([
    field('Event type', 'type', {required: true, maxlength: 128, placeholder: 'order.created'}),
    field('Event key', 'key'),
    field('Idempotency key', 'idempotency_key', {maxlength: 256}),
    field('Headers (JSON object)', 'headers', {multiline: true, value: '{}'}),
    field('Payload (JSON)', 'data', {multiline: true, required: true, value: '{}'}),
  ], 'Publish event', async (value) => {
    output.replaceChildren();
    const headers = JSON.parse(value.headers || '{}');
    if (!headers || Array.isArray(headers) || typeof headers !== 'object' ||
        Object.values(headers).some((item) => typeof item !== 'string')) throw new Error('Headers must map names to strings.');
    const response = await request(endpoint, 'POST', {...value, headers, data: JSON.parse(value.data)});
    receipts(response, [{event: response.value}]);
    toast(response.value.deduplicated ? 'Original publication receipt returned.' : 'Event appended.');
  });
  const batch = form([field('Event envelopes (JSON array)', 'events', {multiline: true, class: 'wide', required: true})],
    'Publish batch', async (value) => {
      output.replaceChildren();
      const events = JSON.parse(value.events);
      if (!Array.isArray(events) || events.length < 1 || events.length > 100) throw new Error('Provide 1 to 100 event envelopes.');
      const response = await request(endpoint + '/batch', 'POST', {events});
      receipts(response, response.value.results);
      toast('Batch finished. Inspect each result.');
    });
  return el('div', {}, panel('Destination', topicSelect(available, selected, 'producer')),
    el('div', {class: 'split'}, panel('Single event', single),
      panel('Batch publish', el('p', {class: 'muted'}, 'A batch is non-atomic. Each successful append survives subsequent validation errors.'),
        batch)), output);
}

export async function groups(params) {
  const {available, selected} = await chooseTopic(params);
  if (!selected) return panel('Groups', empty('Create a topic before adding a group.'));
  const root = el('div');
  const base = topicPath(selected.name) + '/groups';
  const list = el('div');
  const info = el('div');
  const status = el('div');
  let selectedName = params.get('group');
  let groupPage = 0;
  async function show(group) {
    selectedName = group;
    const target = base + '/' + encodeURIComponent(group);
    await loadInto(info, async () => {
      const state = await get(target);
      const reset = admin() ? details('Reset committed next offset', form([
        field('Partition', 'partition', {options: state.partitions.map((entry) => String(entry.partition))}),
        field('Next offset', 'offset', {...int(), required: true}),
      ], 'Reset offset', async (value) => {
        const offset = safeInteger(value.offset, 'Next offset');
        if (!await confirmAction('Reset ' + group + ' partition ' + value.partition + ' to next offset ' + offset + '? Older events may be redelivered, or skipped if the offset moves forward.')) return;
        await request(target + '/reset', 'POST', {partition: Number(value.partition), offset, confirm: true});
        toast('Committed offset reset.');
        await show(group);
      })) : undefined;
      return panel(group + ' · generation ' + state.epoch,
        el('p', {class: 'muted'}, 'Committed offsets are the next events to process. Lag includes offsets removed by retention.'),
        table(['Partition', 'Committed next', 'High watermark', 'Lag', 'Unavailable', 'Lease'], state.partitions.map((entry) => [
          String(entry.partition), count(entry.committed), count(entry.high_watermark), count(entry.lag),
          count(entry.unavailable), entry.in_flight ? pill('In flight until ' + nowLabel(entry.lease_expires_at), 'warn') : 'Idle',
        ])), el('h3', {}, 'Active members and assignments'),
        table(['Member', 'Partitions', 'Membership expires'], state.members.map((member) => [
          member.id, member.partitions.join(', ') || 'Unassigned', nowLabel(member.expires_at),
        ]), 'No active members.'), reset);
    });
  }
  let cursors = [];
  async function catalog(after = '') {
    const current = ++groupPage;
    await loadInto(list, async () => {
      const data = await get(base + '?' + new URLSearchParams({after}));
      if (current !== groupPage) return el('div');
      const chosen = data.groups.includes(selectedName) ? selectedName : data.groups[0];
      if (chosen) void show(chosen);
      else info.replaceChildren(empty('No groups on this page.'));
      return el('div', {},
        data.groups.length ? field('Group', 'group', {options: data.groups, value: chosen}) : empty('No groups found.'),
        el('div', {class: 'actions pager'},
          button('Previous groups', () => catalog(cursors.pop()), status, {disabled: !cursors.length}),
          button('More groups', () => { cursors.push(after); return catalog(data.next_cursor); }, status, {disabled: !data.next_cursor}),
          button('Refresh group', () => show(selectedName), status, {disabled: !chosen})), status);
    });
    list.querySelector('select')?.addEventListener('change', (event) => void show(event.target.value));
  }
  root.append(panel('Select a consumer group', topicSelect(available, selected, 'groups'), list,
    admin() ? details('Create group', form([
      field('Name', 'name', name), field('Start', 'start', {options: ['earliest', 'latest']}),
    ], 'Create group', async (value) => {
      await request(base, 'POST', value);
      toast('Consumer group created.');
      cursors = [];
      selectedName = value.name;
      await catalog();
      await show(value.name);
    })) : undefined), info);
  void catalog();
  return root;
}

