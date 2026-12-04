let principal;

export function session(value) { principal = value; }
export function admin() { return ['admin', 'owner'].includes(principal?.role); }
export function canConsume() { return admin() || principal?.role === 'developer'; }

export class APIError extends Error {
  constructor(status, details) {
    super('HTTP ' + status + ' · ' + (details?.error || 'Request failed'));
    this.status = status;
    this.details = details;
  }
}

export async function request(path, method = 'GET', body, format = 'json') {
  const headers = new Headers();
  if (body !== undefined) headers.set('Content-Type', 'application/json');
  if (method !== 'GET' && principal?.csrf_token) headers.set('X-CSRF-Token', principal.csrf_token);
  let response;
  try {
    response = await fetch(path, {method, headers, credentials: 'same-origin', redirect: 'error',
      cache: 'no-store', body: body === undefined ? undefined : JSON.stringify(body)});
  } catch {
    throw new Error(method === 'GET' ? 'Unable to reach the broker.' :
      'The broker response was lost. The outcome may be unknown. Check broker state before repeating this operation.');
  }
  if (!response.ok) {
    let problem;
    try { problem = await response.json(); } catch {}
    throw new APIError(response.status, problem);
  }
  try {
    return {status: response.status, value: await response[format](), headers: response.headers};
  } catch {
    throw new Error(method === 'GET' ? 'Unable to read the broker response.' :
      'The broker response was incomplete. Check broker state before repeating this operation.');
  }
}
export async function get(path) { return (await request(path)).value; }
export const topicPath = (name) => '/v1/topics/' + encodeURIComponent(name);
export const nowLabel = (date) => date && !date.startsWith('0001-') ? new Date(date).toLocaleString() : '—';
export const count = (value) => Number.isFinite(value) ? new Intl.NumberFormat().format(value) : '—';
export function bytes(value) {
  if (!Number.isFinite(value)) return '—';
  const units = ['B', 'KiB', 'MiB', 'GiB', 'TiB', 'PiB'];
  let index = 0;
  while (value >= 1024 && index < units.length - 1) { value /= 1024; index++; }
  return new Intl.NumberFormat(undefined, {maximumFractionDigits: index ? 1 : 0}).format(value) + ' ' + units[index];
}
export function safeInteger(value, label) {
  const number = Number(value);
  if (String(value).trim() === '' || !Number.isSafeInteger(number) || number < 0) {
    throw new Error(label + ' must be a whole number between 0 and ' + Number.MAX_SAFE_INTEGER + '.');
  }
  return number;
}

export function el(tag, attrs = {}, ...children) {
  const node = document.createElement(tag);
  for (const [name, value] of Object.entries(attrs)) {
    if (value === undefined || value === null || value === false) continue;
    node.setAttribute(name, value === true ? '' : String(value));
  }
  node.append(...children.flat(Infinity).filter((child) => child !== undefined && child !== null));
  return node;
}
export function panel(title, ...children) { return el('section', {class: 'panel'}, el('h2', {}, title), children); }
export function empty(message) { return el('p', {class: 'empty'}, message); }
export function notice(message, error = false) {
  return el('p', {class: 'notice' + (error ? ' error' : ''), role: error ? 'alert' : 'status'}, message);
}
export function code(value) { return el('pre', {tabindex: 0}, JSON.stringify(value, null, 2) ?? '—'); }
export function pill(label, style = '') { return el('span', {class: 'pill ' + style}, label); }
export function link(label, view, options = {}) {
  const query = new URLSearchParams(options).toString();
  return el('a', {href: '#' + view + (query ? '?' + query : '')}, label);
}
export function table(head, rows, message = 'No records found.') {
  if (!rows.length) return empty(message);
  return el('div', {class: 'table-wrap', role: 'region', 'aria-label': head[0] + ' table', tabindex: 0},
    el('table', {}, el('thead', {}, el('tr', {}, head.map((name) => el('th', {scope: 'col'}, name)))),
      el('tbody', {}, rows.map((row) => el('tr', {}, row.map((cell) => el('td', {}, cell ?? '—')))))));
}
export function field(label, name, opts = {}) {
  const {options, value, multiline, class: labelClass, ...attrs} = opts;
  let node;
  if (options) {
    node = el('select', {name, ...attrs}, options.map((option) => {
      const [val, text] = Array.isArray(option) ? option : [option, option];
      return el('option', {value: val}, text);
    }));
  } else {
    node = el(multiline ? 'textarea' : 'input', {name, ...attrs});
  }
  if (value !== undefined) node.value = value;
  return el('label', {class: labelClass}, label, node);
}
export function button(label, action, status, options = {}) {
  const node = el('button', {type: 'button', ...options}, label);
  node.addEventListener('click', async () => {
    node.disabled = true;
    status.replaceChildren();
    try { await action(); } catch (error) { status.replaceChildren(notice(error.message, true)); }
    finally { node.disabled = Boolean(options.disabled); }
  });
  return node;
}
export function form(fields, label, submit) {
  const status = el('div');
  const trigger = el('button', {type: 'submit', class: 'primary'}, label);
  const node = el('form', {}, el('div', {class: 'form-grid'}, fields), el('div', {class: 'actions'}, trigger), status);
  node.addEventListener('submit', async (event) => {
    event.preventDefault();
    if (trigger.disabled) return;
    trigger.disabled = true;
    status.replaceChildren();
    try { await submit(Object.fromEntries(new FormData(node)), node, status); }
    catch (error) { status.replaceChildren(notice(error.message, true)); }
    finally { trigger.disabled = false; }
  });
  return node;
}
export function details(label, ...children) { return el('details', {}, el('summary', {}, label), children); }
let toastTimer;
export function toast(message) {
  const node = /** @type {HTMLOutputElement} */ (document.querySelector('#toast'));
  node.textContent = message;
  node.hidden = false;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => { node.hidden = true; }, 4200);
}
export function confirmAction(message) {
  const dialog = /** @type {HTMLDialogElement} */ (document.querySelector('#confirmation'));
  if (dialog.open) return Promise.resolve(false);
  dialog.querySelector('#confirmation-message').textContent = message;
  dialog.returnValue = 'cancel';
  return new Promise((resolve) => {
    dialog.addEventListener('close', () => resolve(dialog.returnValue === 'confirm'), {once: true});
    dialog.showModal();
  });
}
const pendingLoads = new WeakMap();
export async function loadInto(root, render) {
  const token = {};
  pendingLoads.set(root, token);
  root.replaceChildren(notice('Loading broker data…'));
  try {
    const result = await render();
    if (pendingLoads.get(root) === token) root.replaceChildren(result);
  } catch (error) {
    if (pendingLoads.get(root) === token) root.replaceChildren(notice(error.message, true));
  }
}
