import assert from 'node:assert/strict';
import {mkdir} from 'node:fs/promises';
import {chromium} from 'playwright';

const base = process.env.EVENTCORE_URL || 'http://127.0.0.1:8080';
const images = 'docs/images/portfolio';
const recording = process.env.RECORD_PORTFOLIO === '1';
await mkdir(images, {recursive: true});
const browser = await chromium.launch({channel: process.env.CHROME_CHANNEL || 'chrome'});
try {
  const context = await browser.newContext({viewport: {width: 1440, height: 1000}, reducedMotion: 'reduce'});
  let recordingContext;
  const page = await context.newPage();
  page.setDefaultTimeout(15000);
  const errors = [];
  page.on('pageerror', (error) => errors.push(error.message));
  async function open(title) {
    await page.getByRole('navigation', {name: 'Console'}).getByRole('link', {name: title, exact: true}).click();
    await page.getByRole('heading', {name: title, exact: true, level: 1}).waitFor();
  }
  async function capture(name) {
    await page.screenshot({path: images + '/' + name + '.png', fullPage: true});
    console.log('Captured ' + name);
  }

  await page.goto(base);
  await page.getByLabel('Workspace').fill('portfolio-demo');
  await page.getByLabel('Email').fill(process.env.BOOTSTRAP_EMAIL);
  await page.getByLabel('Password').fill(process.env.BOOTSTRAP_PASSWORD);
  await page.getByRole('button', {name: 'Sign in', exact: true}).click();
  await page.getByRole('heading', {name: 'Broker', exact: true}).waitFor();
  await page.getByText('22', {exact: true}).first().waitFor();
  const cookie = (await context.cookies()).find((item) => item.name === 'eventcore_session');
  assert.equal(cookie?.httpOnly, true);
  assert.equal(await page.evaluate(() => localStorage.length), 0);
  if (recording) {
    recordingContext = await browser.newContext({
      storageState: await context.storageState(),
      viewport: {width: 1440, height: 1000},
      recordVideo: {dir: '.portfolio-demo', size: {width: 1280, height: 888}},
    });
  }
  const videoPage = recordingContext ? await recordingContext.newPage() : undefined;
  // Run the recording alongside assertions on a separate page. Safe read-only console views.
  const walkthrough = videoPage && (async () => {
    for (const [route, ready] of [
      ['overview', 'Broker'], ['topics?topic=orders', 'orders'], ['explorer?topic=orders', 'Event Explorer'],
      ['groups?topic=orders&group=billing', 'Consumer Groups'], ['dlq', 'Dead Letter Queue'],
      ['monitoring', 'Sample window'],
    ]) {
      await videoPage.goto(base + '/console/#' + route);
      await videoPage.getByRole('heading', {name: ready, exact: true}).first().waitFor();
      if (route.startsWith('explorer')) await videoPage.locator('summary').filter({hasText: /^Inspect /}).first().click();
      if (route === 'dlq') await videoPage.getByText('Inspect failure', {exact: true}).click();
      await new Promise((resolve) => setTimeout(resolve, 11_000));
    }
    const video = videoPage.video();
    await recordingContext.close();
    await video.saveAs('.portfolio-demo/walkthrough.webm');
  })();
  if (walkthrough) void walkthrough.catch(() => {});
  await capture('overview');

  await open('Topics');
  await page.getByRole('link', {name: 'orders', exact: true}).click();
  await page.getByRole('heading', {name: 'orders', exact: true}).waitFor();
  await page.getByRole('columnheader', {name: 'High watermark'}).waitFor();
  await capture('topics');

  await page.getByRole('link', {name: 'Open in Event Explorer'}).click();
  const inspect = page.locator('summary').filter({hasText: /^Inspect /}).first();
  await inspect.click();
  await page.getByRole('heading', {name: 'Payload', exact: true}).waitFor();
  await page.getByText(/ORDER-001/).waitFor();
  const download = page.waitForEvent('download');
  await page.getByRole('button', {name: 'Export page (JSONL)', exact: true}).click();
  assert.equal((await download).suggestedFilename(), 'orders-p0-0.jsonl');
  await capture('explorer');

  await page.goto(base + '/console/#groups?topic=orders&group=billing');
  await page.getByRole('columnheader', {name: 'Committed next'}).waitFor();
  assert.match(await page.getByRole('row').filter({has: page.getByRole('cell', {name: '0', exact: true})}).first().innerText(), /2/);
  await capture('groups');

  await open('Dead Letter Queue');
  await page.getByText('Inspect failure', {exact: true}).click();
  await page.getByText('Classification', {exact: true}).waitFor();
  await capture('dlq');
  await page.getByRole('link', {name: 'View delivery history'}).click();
  await page.getByRole('cell', {name: 'retry', exact: true}).waitFor();
  await page.getByRole('cell', {name: '500', exact: true}).first().waitFor();
  await open('Dead Letter Queue');
  await page.getByText('Inspect failure', {exact: true}).click();
  await page.getByRole('button', {name: 'Discard record'}).click();
  await page.getByRole('button', {name: 'Cancel', exact: true}).click();
  await page.getByText('Open', {exact: true}).waitFor();
  await page.getByRole('button', {name: 'Discard record'}).click();
  await page.getByRole('button', {name: 'Confirm', exact: true}).click();
  await page.getByText('discard · complete', {exact: true}).waitFor();
  await page.getByText('Inspect failure', {exact: true}).click();
  await page.getByRole('button', {name: 'Load audit history'}).click();
  await page.getByRole('cell', {name: 'attempt.dlq.discard', exact: true}).waitFor();

  await open('Monitoring');
  await page.getByRole('img', {name: /^Consumer lag/}).waitFor();
  await page.getByRole('img', {name: /^Publish throughput/}).waitFor();
  await capture('monitoring');

  await open('Topics');
  await page.locator('summary').filter({hasText: /^Create topic$/}).click();
  await page.getByLabel('Name', {exact: true}).fill('browser-check');
  await page.getByLabel('Partitions (immutable)').fill('1');
  await page.getByRole('button', {name: 'Create topic', exact: true}).click();
  await page.getByRole('heading', {name: 'browser-check', exact: true}).waitFor();
  await page.goto(base + '/console/#producer?topic=browser-check');
  await page.getByLabel('Event type').fill('order.test');
  await page.getByLabel('Idempotency key').fill('browser-check-001');
  await page.getByLabel('Payload (JSON)', {exact: true}).fill('{"synthetic":true}');
  await page.getByRole('button', {name: 'Publish event', exact: true}).click();
  await page.getByText('Appended', {exact: true}).waitFor();
  await page.getByRole('button', {name: 'Publish event', exact: true}).click();
  await page.getByText('Deduplicated', {exact: true}).waitFor();
  await page.getByLabel('Event envelopes (JSON array)').fill('[{"type":"order.test","data":{}},{"type":"","data":{}}]');
  await page.getByRole('button', {name: 'Publish batch', exact: true}).click();
  await page.getByRole('heading', {name: 'Broker response · HTTP 200', exact: true}).waitFor();
  await page.getByText(/^HTTP 400 · /).waitFor();
  await page.getByText('Appended', {exact: true}).waitFor();

  await open('API Keys');
  await page.getByLabel('Name', {exact: true}).fill('browser-revocation');
  await page.getByLabel('Scopes (comma separated)').fill('topic:browser-check:read');
  await page.getByRole('button', {name: 'Create key', exact: true}).click();
  await page.getByRole('heading', {name: 'New API key', exact: true}).waitFor();
  await page.getByRole('button', {name: 'Dismiss secret', exact: true}).click();
  const keyRow = page.getByRole('row').filter({hasText: 'browser-revocation'});
  await keyRow.getByRole('button', {name: 'Revoke', exact: true}).click();
  await page.getByRole('button', {name: 'Confirm', exact: true}).click();
  await keyRow.getByText('Revoked', {exact: true}).waitFor();

  await page.setViewportSize({width: 390, height: 844});
  await open('Topics');
  await page.getByRole('heading', {name: 'Topic catalog'}).waitFor();
  const size = await page.evaluate(() => {
    const width = window.innerWidth;
    const offenders = Array.from(document.querySelectorAll('body *'))
      .filter((element) => element.getBoundingClientRect().right > width && !element.closest('nav,.table-wrap,pre'))
      .map((element) => element.tagName + ' ' + element.className).slice(0, 12);
    return {width, page: document.documentElement.scrollWidth, offenders};
  });
  assert(size.page <= size.width, 'Page overflow: ' + JSON.stringify(size));
  if (walkthrough) await walkthrough;
  await page.getByRole('button', {name: 'Sign out', exact: true}).click();
  await page.getByRole('heading', {name: 'Sign in', exact: true}).waitFor();
  assert.equal((await context.cookies()).some((item) => item.name === 'eventcore_session'), false);
  assert.deepEqual(errors, []);
  console.log('PASS: genuine browser login, live workspace views, JSONL download, confirmed DLQ resolution and audit, topic creation, single/batch publishing, key revocation, mobile layout and logout');
} finally {
  await browser.close();
}
