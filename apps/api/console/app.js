import {admin, canConsume, el, field, form, get, link, loadInto, notice, request, session, toast} from './ui.js';
import {overview, monitoring, stopSampling} from './monitoring.js';
import {topics, explorer, producer, groups} from './streams.js';
import {deadLetters, webhooks, keys} from './delivery.js';

const routes = {
  overview: ['Overview', '◈', 'Broker health and workspace activity', overview, admin],
  topics: ['Topics', '▤', 'Configure streams and inspect partition storage', topics],
  explorer: ['Event Explorer', '⌕', 'Inspect retained events, export a page, or replay a fixed range', explorer],
  producer: ['Producer Playground', '↗', 'Publish a single event or a bounded batch', producer, canConsume],
  groups: ['Consumer Groups', '◉', 'Track partition ownership, leases and committed offsets', groups, canConsume],
  dlq: ['Dead Letter Queue', '◇', 'Investigate and resolve failed webhook deliveries', deadLetters],
  webhooks: ['Webhooks', '⇄', 'Manage subscriptions and inspect delivery attempts', webhooks, admin],
  monitoring: ['Monitoring', '▥', 'Observe real-time broker metrics', monitoring, admin],
  keys: ['API Keys', '⚿', 'Issue and revoke credentials in this workspace', keys, admin],
};
const app = document.querySelector('#app');
let user;

function brand() { return el('div', {class: 'brand'}, el('span', {class: 'mark', 'aria-hidden': 'true'}, '∷'), 'EventCore'); }
function login(message) {
  const loginForm = form([
    field('Workspace', 'workspace', {required: true, maxlength: 128}),
    field('Email', 'email', {type: 'email', required: true, autocomplete: 'username'}),
    field('Password', 'password', {type: 'password', required: true, autocomplete: 'current-password'}),
  ], 'Sign in', async (values, element) => {
    await request('/v1/auth/login', 'POST', values);
    element.reset();
    await start();
  });
  app.replaceChildren(el('main', {id: 'content', class: 'login'},
    el('section', {class: 'panel'}, brand(), el('h1', {}, 'Sign in'), el('p', {class: 'muted'}, 'Open your EventCore workspace.'), message, loginForm)));
}
async function start() {
  app.replaceChildren(notice('Checking your session…'));
  try {
    user = await get('/v1/auth/me');
    session(user);
    render();
  } catch (error) {
    user = undefined;
    session(undefined);
    login(error.status === 401 ? undefined : notice(error.message, true));
  }
}
function render() {
  if (!user) return;
  stopSampling();
  const [requested, query = ''] = location.hash.slice(1).split('?');
  const available = Object.keys(routes).filter((name) => !routes[name][4] || routes[name][4]());
  const view = available.includes(requested) ? requested : available[0];
  const [title, , intro, screen] = routes[view];
  const nav = el('nav', {'aria-label': 'Console'});
  for (const name of available) {
    const [label, icon] = routes[name];
    const item = link(label, name);
    item.prepend(el('span', {class: 'nav-icon', 'aria-hidden': 'true'}, icon));
    if (name === view) item.setAttribute('aria-current', 'page');
    nav.append(item);
  }
  const signout = el('button', {type: 'button'}, 'Sign out');
  signout.addEventListener('click', async () => {
    signout.disabled = true;
    try {
      await request('/v1/auth/logout', 'POST');
      stopSampling(true);
      user = undefined;
      session(undefined);
      login();
    } catch (error) {
      if (error.status === 401) await start();
      else toast(error.message);
    } finally { signout.disabled = false; }
  });
  const content = el('div');
  const heading = el('h1', {tabindex: -1}, title);
  app.replaceChildren(el('div', {class: 'shell'},
    el('aside', {}, brand(), el('div', {class: 'workspace'}, el('small', {}, 'Workspace'), el('strong', {}, user.workspace)), nav),
    el('div', {}, el('header', {class: 'topbar'},
      el('div', {class: 'crumb'}, user.workspace + ' / ' + title),
      el('div', {class: 'actions'}, el('small', {}, user.role), signout)),
    el('main', {id: 'content', tabindex: -1}, el('header', {class: 'heading'}, el('div', {}, heading, el('p', {class: 'muted'}, intro))), content))));
  heading.focus({preventScroll: true});
  void loadInto(content, () => screen(new URLSearchParams(query)));
}
window.addEventListener('hashchange', () => {
  if (location.hash !== '#content') render();
});
void start();

