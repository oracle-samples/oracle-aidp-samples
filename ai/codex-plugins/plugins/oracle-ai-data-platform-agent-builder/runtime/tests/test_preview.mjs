import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';
import test from 'node:test';
import {runInNewContext} from 'node:vm';

const source = (await readFile(new URL('../web/main.mjs', import.meta.url), 'utf8'))
  .replace(/^import .*;\n/gm, '');

async function preview({confirm = true, post = async () => ({ok: true, json: async () => ({contextId: 'fresh'})})} = {}) {
  const nodes = Object.fromEntries(['app', 'title', 'new-session', 'session-status'].map(id => [id, {
    disabled: id === 'new-session', textContent: '', children: [],
    replaceChildren(...children) {this.children = children;},
  }]));
  const requests = [], rendered = [], messages = [];
  let reloads = 0;
  const globals = {
    AbortController,
    document: {querySelector: selector => nodes[selector.slice(1)],
      createElement: () => ({setAttribute() {}})},
    window: {confirm(message) {messages.push(message); return confirm;},
      location: {reload() {reloads++;}}},
    async fetch(url, options) {
      requests.push({url, options});
      if (url === '/api/config') return {ok: true, json: async () => ({
        agentKey: 'sample', catalogId: 'catalog', contextId: 'original', title: 'Shared app',
      })};
      return post(url, options);
    },
    async a2appClient(...args) {rendered.push(args);}, chart() {},
  };
  await runInNewContext('(async () => {' + source + '\n})()', globals);
  return {nodes, requests, rendered, messages, reloads: () => reloads};
}

test('the shared host confirms before changing sessions and describes prepared-data retention', async () => {
  const page = await preview({confirm: false});
  assert.equal(page.nodes['new-session'].disabled, false);
  await page.nodes['new-session'].onclick();
  assert.equal(page.requests.length, 1);
  assert.equal(page.reloads(), 0);
  assert.match(page.messages[0], /Prepared data will be kept/);
  assert.match(page.messages[0], /running work will continue/);
  assert.equal(page.rendered[0][4].signal.aborted, false);
});

test('new session rotates through the protected local endpoint, disposes the renderer and reloads the same URL', async () => {
  const page = await preview();
  assert.equal(page.rendered[0][4].contextId, 'original');
  await page.nodes['new-session'].onclick();
  const request = page.requests[1];
  assert.equal(request.url, '/api/apps/sample/session');
  assert.equal(request.options.method, 'POST');
  assert.equal(request.options.credentials, 'same-origin');
  assert.equal(request.options.headers['X-A2App-Context'], 'original');
  assert.equal(request.options.body, '{}');
  assert.equal(page.rendered[0][4].signal.aborted, true);
  assert.equal(page.reloads(), 1);
});

test('a failed session switch keeps the current view alive and displays the error', async () => {
  const page = await preview({post: async () => ({ok: false, json: async () => ({error: 'Reload to reconnect'})})});
  await page.nodes['new-session'].onclick();
  assert.equal(page.nodes['session-status'].textContent, 'Reload to reconnect');
  assert.equal(page.nodes['new-session'].disabled, false);
  assert.equal(page.rendered[0][4].signal.aborted, false);
  assert.equal(page.reloads(), 0);
});

test('session switching shows progress and ignores duplicate clicks while waiting', async () => {
  let finish;
  const page = await preview({post: () => new Promise(resolve => {finish = resolve;})});
  const pending = page.nodes['new-session'].onclick();
  assert.equal(page.nodes['new-session'].disabled, true);
  assert.match(page.nodes['session-status'].textContent, /Waiting/);
  await page.nodes['new-session'].onclick();
  assert.equal(page.requests.length, 2);
  finish({ok: true, json: async () => ({contextId: 'fresh'})});
  await pending;
  assert.equal(page.reloads(), 1);
});
