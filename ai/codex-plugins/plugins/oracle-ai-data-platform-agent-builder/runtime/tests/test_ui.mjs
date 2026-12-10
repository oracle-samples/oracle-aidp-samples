import assert from 'node:assert/strict';
import test from 'node:test';
import {webcrypto} from 'node:crypto';
import {a2appClient} from '../web/a2app.mjs';
import {chart} from '../web/charts.mjs';

class Element {
  constructor(tag, text = '') {this.tagName = tag.toUpperCase(); this.children = []; this.text = text; this.disabled = false; this.value = ''; this.attributes = {}; this.style = {};}
  append(...children) {for (const child of children) {child.parentElement = this; this.children.push(child);}}
  replaceChildren(...children) {for (const child of this.children) child.parentElement = null; this.children = []; this.append(...children);}
  set textContent(value) {this.text = value; this.children = [];}
  get textContent() {return this.text + this.children.map(child => child.textContent).join('');}
  setAttribute(key, value) {this.attributes[key] = value;}
  getAttribute(key) {return this.attributes[key] ?? null;}
  contains(other) {return this === other || this.children.some(child => child.contains(other));}
  matches(selector) {return selector.split(',').some(tag => tag.trim().toUpperCase() === this.tagName);}
  closest(selector) {return this.matches(selector) ? this : this.parentElement?.closest(selector) ?? null;}
  focus() {document.activeElement = this;}
  blur() {if (document.activeElement === this) document.activeElement = null;}
  reportValidity() {return this.validityResult !== false;}
  click() {if (!this.disabled) {const event = {preventDefault() {}}; this.onclick?.(event); if (this.tagName === 'BUTTON' && this.type === 'submit') this.closest('form')?.onsubmit?.(event);}}
}
class Input extends Element {constructor() {super('input');}}
const walk = root => [root, ...root.children.flatMap(walk)];
const flush = async () => {for (let i = 0; i < 20; i++) await Promise.resolve();};
const deferred = () => {let resolve; const promise = new Promise(done => {resolve = done;}); return {promise, resolve};};
const catalogId = 'https://example.test/catalog';
const action = label => ({label, effect: 'read', inputSchema: {properties: {}}});
const definition = {catalogId, components: [
  {id: 'overview', label: 'Overview', actions: {display: action('Display'), status: action('Status'), run: action('Run')}},
  {id: 'review', label: 'Review', actions: {display: action('Display')}},
]};
function reply(status = 'accepted', version = 1) {
  return {status, definitionRevision: 'release-one', result: {definition},
    process: {runId: 'run-one', stateVersion: version, completed: 0, total: 2},
    presentation: {a2ui: [
      {surfaceUpdate: {surfaceId: 'overview', components: [
        {id: 'root', component: {Column: {children: {explicitList: ['notes', 'run']}}}},
        {id: 'notes', component: {TextField: {label: {literalString: 'Notes'}, text: {path: '/notes', literalString: ''}}}},
        {id: 'run-label', component: {Text: {text: {literalString: 'Run'}}}},
        {id: 'run', component: {Button: {child: 'run-label', action: {name: 'overview.run', context: []}}}},
      ]}},
      {beginRendering: {surfaceId: 'overview', root: 'root', catalogId}},
    ]}};
}
async function client(t, initial = reply(), initialDisplay, options = {}) {
  const keys = ['document', 'HTMLInputElement', 'HTMLElement', 'fetch', 'setTimeout', 'clearTimeout', 'crypto', 'Date'];
  const descriptors = new Map(keys.map(key => [key, Object.getOwnPropertyDescriptor(globalThis, key)]));
  const target = new Element('main'), requests = [], requestHeaders = [], timers = new Map(), slow = deferred();
  let timerId = 0, now = options.now;
  const timerDelays = new Map(), NativeDate = globalThis.Date;
  const globals = {
    document: {activeElement: null, createElement: tag => tag === 'input' ? new Input() : new Element(tag), createTextNode: text => new Element('#text', text)},
    HTMLInputElement: Input, HTMLElement: Element, crypto: webcrypto,
    Date: now === undefined ? NativeDate : class extends NativeDate {
      constructor(...args) {super(...(args.length ? args : [now]));}
      static now() {return now;}
    },
    setTimeout(callback, delay) {timers.set(++timerId, callback); timerDelays.set(timerId, delay); return timerId;},
    clearTimeout(id) {timers.delete(id); timerDelays.delete(id);},
    async fetch(_url, requestOptions) {
      requestHeaders.push(requestOptions.headers);
      requests.push(JSON.parse(requestOptions.body));
      const value = options.respond ? await options.respond(requests.at(-1), requests.length) : requests.length === 1 ? initial : requests.length === 2 ? await (initialDisplay ?? slow.promise) : reply('ok', 3);
      return {ok: true, json: async () => value};
    },
  };
  for (const [key, value] of Object.entries(globals)) Object.defineProperty(globalThis, key, {configurable: true, writable: true, value});
  t.after(async () => {
    slow.resolve(reply('ok', 2)); await flush();
    for (const key of keys) {const descriptor = descriptors.get(key); if (descriptor) Object.defineProperty(globalThis, key, descriptor); else delete globalThis[key];}
  });
  const dispose = await a2appClient('sample', target, () => new Element('figure'), catalogId, options.lifecycle);
  t.after(() => dispose?.());
  return {target, requests, requestHeaders, slow, dispose,
    advanceTime(ms) {now += ms;},
    timerCount: () => timers.size,
    async tick(delay) {const entry = [...timers.entries()].find(([id]) => timerDelays.get(id) === delay);
      assert.ok(entry, 'expected timer ' + delay);const [id, callback] = entry;timers.delete(id);timerDelays.delete(id);callback();await flush();},
    button: label => walk(target).find(node => node.tagName === 'BUTTON' && node.textContent === label),
    input: label => walk(target).find(node => node.tagName === 'INPUT' && node.getAttribute('aria-label') === label),
    async poll() {const [id, callback] = timers.entries().next().value; timers.delete(id); callback(); await flush();},
  };
}

for (const missing of ['presentation', 'surface', 'root']) {
  test(`initialization loads the selected display when its ${missing} is absent`, async t => {
    const initial = structuredClone(reply('ok'));
    if (missing === 'presentation') delete initial.presentation;
    else initial.presentation.a2ui = initial.presentation.a2ui.filter(message =>
      missing === 'surface' ? !message.surfaceUpdate : !message.beginRendering);
    const page = await client(t, initial, reply('ok', 2));
    assert.deepEqual(page.requests.map(request => [request.componentId, request.actionId]),
      [['@app', 'initialize'], ['overview', 'display']]);
    assert.deepEqual(page.requests[1].arguments, {});
    assert.equal(page.requests[1].process.expectedStateVersion, 1);
    assert.ok(page.input('Notes'), 'the initial display was not rendered');
    assert.equal(page.button('Run').disabled, false);
  });
}

for (const effect of ['process', 'artifact']) {
  test(`initialization never automatically invokes a ${effect} display`, async t => {
    const initial = structuredClone(reply('ok'));
    delete initial.presentation;
    initial.result.definition.components[0].actions.display.effect = effect;
    const page = await client(t, initial, reply('ok', 2));
    assert.equal(page.requests.length, 1, `${effect} display ran without a user action`);
    assert.equal(page.button('Overview').disabled, false, 'manual navigation was disabled');
    page.button('Overview').click();
    await flush();
    assert.equal(page.requests.length, 2);
    assert.equal(page.requests[1].componentId, 'overview');
    assert.equal(page.requests[1].actionId, 'display');
  });
}

test('initialization with a complete selected surface does not request it twice', async t => {
  const page = await client(t, reply('ok'));
  assert.equal(page.requests.length, 1);
  assert.ok(page.input('Notes'));
});

test('accepted initialization polls status instead of eagerly requesting a display', async t => {
  const initial = structuredClone(reply());
  delete initial.presentation;
  const page = await client(t, initial);
  assert.equal(page.requests.length, 1);
  await page.poll();
  assert.equal(page.requests.length, 2);
  assert.equal(page.requests[1].componentId, 'overview');
  assert.equal(page.requests[1].actionId, 'status');
});

for (const terminalStatus of ['ok', 'error']) {
  test(`asynchronous artifact replays its original command and preserves terminal ${terminalStatus}`, async t => {
    const artifactReply = (status, version) => {
      const value = structuredClone(reply(status, version));
      value.result.definition.components[0].actions.run.effect = 'artifact';
      return value;
    };
    const blobs = [], downloads = [];
    const descriptors = new Map(['createObjectURL', 'revokeObjectURL'].map(key => [key, Object.getOwnPropertyDescriptor(URL, key)]));
    URL.createObjectURL = blob => {blobs.push(blob); return 'blob:report';};
    URL.revokeObjectURL = () => {};
    t.after(() => {for (const [key, descriptor] of descriptors) Object.defineProperty(URL, key, descriptor);});
    const page = await client(t, undefined, undefined, {respond(packet, count) {
      if (count === 1) return artifactReply('ok', 1);
      if (count < 4) return artifactReply('accepted', count);
      if (count === 4) {
        const value = artifactReply(terminalStatus, 4);
        if (terminalStatus === 'ok') Object.assign(value.result, {markdown: '# Finished report', filename: 'saved-report.md'});
        else value.error = {code: 'REPORT_FAILED', message: 'Report failed its validation', suggestions: []};
        return value;
      }
      assert.equal(packet.actionId, 'status', 'a completed artifact was submitted again');
      return artifactReply('ok', 5);
    }});
    const createElement = document.createElement;
    document.createElement = tag => {
      const element = createElement(tag);
      if (tag === 'a') element.click = () => downloads.push({href: element.href, filename: element.download});
      return element;
    };
    page.button('Run').click(); await flush();
    const original = structuredClone(page.requests[1]);
    await page.poll();
    assert.deepEqual(page.requests[2], original, 'accepted replay changed the original command identity');
    await page.poll();
    assert.deepEqual(page.requests[3], original, 'terminal replay changed the original command identity');
    if (terminalStatus === 'ok') {
      assert.deepEqual(downloads, [{href: 'blob:report', filename: 'saved-report.md'}]);
      assert.equal(await blobs[0].text(), '# Finished report');
      assert.equal(page.requests[4].actionId, 'status', 'the live view was not refreshed after the saved receipt');
    } else {
      assert.equal(downloads.length, 0);
      assert.match(page.target.textContent, /Report failed its validation/);
      assert.equal(page.requests.length, 4);
    }
  });
}

test('read-only chat during artifact generation preserves the original download continuation', async t => {
  const artifactReply = status => {
    const value = structuredClone(reply(status));
    value.result.definition.components[0].actions.run.effect = 'artifact';
    return value;
  };
  let artifactCalls = 0, downloads = 0;
  const descriptors = new Map(['createObjectURL', 'revokeObjectURL'].map(key => [key, Object.getOwnPropertyDescriptor(URL, key)]));
  URL.createObjectURL = () => {downloads++; return 'blob:report';};
  URL.revokeObjectURL = () => {};
  t.after(() => {for (const [key, descriptor] of descriptors) Object.defineProperty(URL, key, descriptor);});
  const page = await client(t, undefined, undefined, {respond(packet) {
    if (packet.data?.userAction?.name === 'overview.run') {
      if (++artifactCalls === 1) return artifactReply('accepted');
      const value = artifactReply('ok'); value.result.markdown = '# Saved'; return value;
    }
    return artifactReply('ok');
  }});
  page.button('Run').click(); await flush();
  const original = structuredClone(page.requests[1]);
  const input = page.input('Ask question'); input.value = 'Explain the saved evidence.';
  input.parentElement.onsubmit({preventDefault() {}}); await flush();
  assert.equal(page.requests[2].type, 'chat');
  await page.poll();
  assert.deepEqual(page.requests[3], original);
  assert.equal(downloads, 1);
});

test('background status does not disable navigation or actions while the response is slow', async t => {
  const page = await client(t);
  await page.poll();
  assert.equal(page.requests.length, 2);
  for (const label of ['Overview', 'Review', 'Run', 'Send']) {
    assert.equal(page.button(label).disabled, false, `${label} was disabled by a background status request`);
  }
});

test('foreground navigation waits for the outstanding status and uses its latest process version', async t => {
  const page = await client(t);
  await page.poll();
  page.button('Review').click();
  await flush();
  assert.equal(page.requests.length, 2, 'navigation raced the outstanding status request');
  page.slow.resolve(reply('ok', 2));
  await flush();
  assert.equal(page.requests.length, 3, 'navigation was dropped while polling');
  assert.equal(page.requests[2].componentId, 'review');
  assert.equal(page.requests[2].process.expectedStateVersion, 2);
});

test('a focused form is not replaced or polled while the user is typing', async t => {
  const page = await client(t), input = page.input('Notes');
  input.value = 'Unsaved notes'; input.oninput(); input.focus();
  await page.poll();
  assert.equal(page.requests.length, 1, 'a background request started while editing');
  assert.ok(page.target.contains(input), 'polling replaced the focused input');
  assert.equal(input.value, 'Unsaved notes');
});

test('a status response arriving during typing preserves the input and polling resumes after blur', async t => {
  const page = await client(t);
  await page.poll();
  const input = page.input('Notes');
  input.focus(); input.value = 'Notes typed while polling'; input.oninput();
  page.slow.resolve(reply('ok', 2));
  await flush();
  assert.ok(page.target.contains(input), 'the arriving response replaced the focused input');
  assert.equal(page.input('Notes').value, 'Notes typed while polling', 'the arriving response reset the draft');
  input.blur();
  await page.poll();
  assert.equal(page.requests.length, 3, 'status polling did not resume after editing');
  assert.equal(page.requests[2].actionId, 'status');
});

test('chat waits for an outstanding status and sends its latest release and run context', async t => {
  const page = await client(t);
  await page.poll();
  const input = page.input('Ask question');
  input.value = 'Explain the saved result.';
  input.parentElement.onsubmit({preventDefault() {}});
  await flush();
  assert.equal(page.requests.length, 2, 'chat raced the outstanding status request');
  const updated = reply('ok', 2);
  updated.definitionRevision = 'release-two'; updated.process.runId = 'run-two';
  page.slow.resolve(updated);
  await flush();
  assert.equal(page.requests.length, 3, 'the submitted chat was dropped');
  assert.equal(page.requests[2].type, 'chat');
  assert.equal(page.requests[2].text, 'Explain the saved result.');
  assert.equal(page.requests[2].definitionRevision, 'release-two');
  assert.deepEqual(page.requests[2].context, {componentId: 'overview', runId: 'run-two'});
});

for (const [choice, expected] of [['True', true], ['False', false]]) {
  test(`boolean enum choice ${choice} is sent as a boolean`, async t => {
    const initial = structuredClone(reply('ok'));
    initial.result.definition.components[0].actions.run.inputSchema.properties = {approved: {type: 'boolean', enum: [true, false]}};
    initial.presentation.a2ui[0].surfaceUpdate.components = [
      {id: 'root', component: {Column: {children: {explicitList: ['approved', 'run']}}}},
      {id: 'approved', component: {MultipleChoice: {selections: {path: '/approved', literalArray: [choice]},
        options: [{label: {literalString: 'True'}, value: 'True'}, {label: {literalString: 'False'}, value: 'False'}]}}},
      {id: 'run-label', component: {Text: {text: {literalString: 'Run'}}}},
      {id: 'run', component: {Button: {child: 'run-label', action: {name: 'overview.run',
        context: [{key: 'approved', value: {path: '/approved/0'}}]}}}},
    ];
    const page = await client(t, initial);
    page.button('Run').click();
    await flush();
    assert.equal(page.requests[1].data.userAction.context.approved, expected);
  });
}

test('chart renders text safely and keeps signed values in its complete table', async t => {
  await client(t);
  const result = chart({rows: [{label: '<script>example</script>', amount: -12.5}, {label: 'Second', amount: '25'}], label: 'label', value: 'amount'});
  assert.ok(result.textContent.includes('<script>example</script>'));
  assert.ok(result.textContent.includes('-12.5'));
  assert.ok(result.textContent.includes('View 2 values'));
  assert.ok(!result.textContent.includes('USD'), 'numeric charts acquired a business currency');
});

test('chart rejects missing and nonnumeric measures instead of displaying invented zeros', async t => {
  await client(t);
  for (const amount of [null, false, '', 'invalid', Infinity]) {
    assert.throws(() => chart({rows: [{label: 'Item', amount}], label: 'label', value: 'amount'}), /finite numbers/);
  }
});


function actionFixture(trigger, options = {}) {
  const initial = structuredClone(reply('ok'));
  initial.result.definition.components[0].actions.run = {
    label: 'Apply', effect: options.effect ?? 'read',
    inputSchema: {properties: {scope: {type: 'object'}, ...(options.schema ?? {choice: {type: 'integer', enum: [1, 2, 3]}})},
      required: ['scope', ...Object.keys(options.schema ?? {choice: {}})]},
    ...(trigger === undefined ? {} : {trigger}),
  };
  initial.presentation.a2ui[0].surfaceUpdate.components = [
    {id: 'root', component: {Column: {children: {explicitList: ['result', 'action']}}}},
    {id: 'result', component: {Text: {text: {literalString: options.text ?? 'Initial result'}}}},
    {id: 'action', component: {Action: {componentId: 'overview', actionId: 'run', arguments: {scope: {key: 'fixed'}},
      defaults: options.defaults ?? {choice: 1}, ...(options.choices ? {choices: options.choices} : {})}}},
  ];
  return initial;
}
function choose(page, label) {
  const select = walk(page.target).find(node => node.tagName === 'SELECT');
  select.value = select.children.find(option => option.textContent === label).value;
  select.onchange();
}
function control(page, label) {return walk(page.target).find(node => node.tagName === 'INPUT' && node.getAttribute('aria-label') === label);}

test('top question box follows the rendered dashboard selection and active review product', async t => {
  const dashboard = (choice, month) => {
    const fixture = actionFixture({type: 'selection-change', input: 'choice'}, {defaults: {choice}});
    fixture.result.chatContext = {month};
    return fixture;
  };
  const review = productId => {
    const fixture = actionFixture({type: 'form-submit'}, {effect: 'process',
      schema: {reason: {type: 'string'}}, defaults: {reason: ''}, text: 'Product ' + productId});
    const component = fixture.result.definition.components[0];
    const review = fixture.result.definition.components[1];
    review.actions.save = component.actions.run;
    review.actions.save.label = 'Save and next';
    fixture.result.chatContext = {productId};
    const [{surfaceUpdate}, {beginRendering}] = fixture.presentation.a2ui;
    surfaceUpdate.surfaceId = beginRendering.surfaceId = review.id;
    const action = surfaceUpdate.components.at(-1).component.Action;
    Object.assign(action, {componentId: review.id, actionId: 'save', arguments: {scope: {productId}}});
    return fixture;
  };
  const page = await client(t, undefined, undefined, {respond(packet, count) {
    if (count === 1) return dashboard(1, 'all');
    if (packet.type === 'chat') return {status: 'ok', definitionRevision: 'release-one',
      result: {chatContext: {productId: 999}}, presentation: review(999).presentation,
      message: packet.context.view?.month ? 'Monthly gross profit formula' : 'Review evidence for this product'};
    if (packet.componentId === 'review') return review(18);
    if (packet.data?.userAction?.name === 'review.save') return review(23);
    return dashboard(2, '2025-01');
  }});
  const ask = async text => {
    const input = page.input('Ask question');
    assert.ok(page.target.children[0].contains(input));
    assert.equal(page.target.children[0].children[0].textContent, 'Ask question');
    input.value = text;
    page.button('Send').click();
    await flush();
  };
  choose(page, '2'); await flush();
  await ask('How is gross profit calculated?');
  assert.deepEqual(page.requests.at(-1).context, {componentId: 'overview', runId: 'run-one', view: {month: '2025-01'}});
  assert.match(page.target.children[0].textContent, /Monthly gross profit formula/);

  page.button('Review').click(); await flush();
  assert.doesNotMatch(page.target.children[0].textContent, /Monthly gross profit formula/);
  const reason = control(page, 'reason');
  reason.value = 'Keep my decision draft'; reason.oninput();
  await ask('Why was this product flagged?');
  assert.deepEqual(page.requests.at(-1).context, {componentId: 'review', runId: 'run-one', view: {productId: 18}});
  assert.equal(page.requests.at(-1).process, undefined);
  assert.equal(control(page, 'reason').value, 'Keep my decision draft');
  assert.match(page.target.textContent, /Product 18/);
  assert.doesNotMatch(page.target.textContent, /Product 999/);
  page.button('Save and next').click(); await flush();
  assert.doesNotMatch(page.target.children[0].textContent, /Review evidence for this product/);
  await ask('Why was this next product flagged?');
  assert.deepEqual(page.requests.at(-1).context.view, {productId: 23});
});

for (const [type, choices, initialValue, selected, expected] of [
  ['integer', undefined, 1, '2', 2],
  ['boolean', [{label: 'Enabled', value: true}, {label: 'Disabled', value: false}], true, 'Disabled', false],
]) {
  test(`selection-change sends typed ${type} input once and never fires its default`, async t => {
    const trigger = {type: 'selection-change', input: 'choice'};
    const fixture = actionFixture(trigger, {schema: {choice: {type, ...(choices ? {} : {enum: [1, 2, 3]})}},
      defaults: {choice: initialValue}, ...(choices ? {choices: {choice: choices}} : {})});
    const page = await client(t, fixture, undefined, {respond: async () => fixture});
    assert.equal(page.requests.length, 1);
    assert.equal(page.button('Apply'), undefined);
    choose(page, selected); await flush();
    assert.equal(page.requests.length, 2);
    assert.deepEqual(page.requests[1].data.userAction.context, {scope: {key: 'fixed'}, choice: expected});
    assert.equal(page.requests[1].data.userAction.sourceComponentId, 'action');
    assert.equal(page.requests[1].data.userAction.name, 'overview.run');
  });
}

test('updated dynamic options restore a valid choice without dispatching another action', async t => {
  const trigger = {type: 'selection-change', input: 'choice'};
  const fixture = actionFixture(trigger, {choices: {choice: [{label: 'First', value: 1}, {label: 'Second', value: 2}]}});
  const updated = actionFixture(trigger, {defaults: {choice: 3}, choices: {choice: [{label: 'Third', value: 3}]}});
  const page = await client(t, fixture, undefined, {respond: async (_request, count) => count === 1 ? fixture : updated});
  choose(page, 'Second');await flush();
  assert.equal(page.requests.length, 2);
  const select = walk(page.target).find(node => node.tagName === 'SELECT');
  assert.ok(select, 'updated options must remain renderable');
  assert.equal(select.children.find(option => option.value === select.value).textContent, 'Third');
  assert.equal(page.target.textContent.includes('Invalid'), false);
});

test('native selector defaults reconcile stable options on refresh and save-next without overwriting form drafts', async t => {
  const fixture = (choice, status = 'ok') => {
    const value = actionFixture({type: 'selection-change', input: 'choice'}, {defaults: {choice}, text: 'Product ' + choice});
    value.status = status;
    const actions = value.result.definition.components[0].actions;
    actions.edit = {label: 'Save form', effect: 'process', trigger: {type: 'form-submit'},
      inputSchema: {properties: {recommendation: {type: 'string', enum: ['Keep', 'Test']}, reason: {type: 'string'}}, required: ['recommendation', 'reason']}};
    actions.next = {label: 'Save and next', effect: 'process', trigger: {type: 'button-click'}, inputSchema: {properties: {}}};
    const nodes = value.presentation.a2ui[0].surfaceUpdate.components;
    nodes[0].component.Column.children.explicitList.push('edit', 'next');
    nodes.push({id: 'edit', component: {Action: {componentId: 'overview', actionId: 'edit', arguments: {},
      defaults: {recommendation: 'Keep', reason: 'Native initial reason'}}}},
      {id: 'next', component: {Action: {componentId: 'overview', actionId: 'next', arguments: {}}}});
    return value;
  };
  const page = await client(t, undefined, undefined, {respond: async (_request, count) =>
    count === 1 ? fixture(1, 'accepted') : count === 2 ? fixture(3) : fixture(2)});
  const select = name => walk(page.target).find(node => node.tagName === 'SELECT' && node.getAttribute('aria-label') === name);
  const selected = name => {const input = select(name); return input.children.find(option => option.value === input.value).textContent;};
  const recommendation = select('recommendation');
  recommendation.value = recommendation.children.find(option => option.textContent === 'Test').value;
  recommendation.onchange();
  const reason = control(page, 'reason');reason.value = 'My unsaved explanation';reason.oninput();
  await page.poll();
  assert.equal(page.requests.length, 2, 'a native refresh dispatched a selector action');
  assert.equal(page.requests[1].actionId, 'status');
  assert.equal(selected('choice'), '3', 'the native default must win even while the old choice remains available');
  assert.ok(page.target.textContent.includes('Product 3'));
  assert.equal(selected('recommendation'), 'Test', 'a form choice draft was overwritten');
  assert.equal(control(page, 'reason').value, 'My unsaved explanation', 'a form text draft was overwritten');
  page.button('Save and next').click();await flush();
  assert.equal(page.requests.length, 3, 'advancing the native queue dispatched a selector action');
  assert.equal(page.requests[2].data.userAction.name, 'overview.next');
  assert.equal(selected('choice'), '2');
  assert.ok(page.target.textContent.includes('Product 2'));
});

test('a fresh native view can restore the same explicit default after a local choice', async t => {
  const trigger = {type: 'selection-change', input: 'choice'};
  const page = await client(t, undefined, undefined, {respond: async () =>
    actionFixture(trigger, {defaults: {choice: 1}})});
  choose(page, '2');await flush();
  assert.equal(page.requests.length, 2, 'restoring a native default dispatched another action');
  const select = walk(page.target).find(node => node.tagName === 'SELECT');
  assert.equal(select.children.find(option => option.value === select.value).textContent, '1');
});

test('optional selectors retain an explicit empty string choice in their typed context', async t => {
  const fixture = actionFixture({type: 'selection-change', input: 'choice'}, {schema: {choice: {type: 'string'}}, defaults: {choice: 'one'},
    choices: {choice: [{label: 'One', value: 'one'}, {label: 'All', value: ''}]}});
  fixture.result.definition.components[0].actions.run.inputSchema.required = ['scope'];
  const page = await client(t, fixture, undefined, {respond: async () => fixture});
  choose(page, 'All');await flush();
  assert.equal(page.requests.length, 2);
  assert.deepEqual(page.requests[1].data.userAction.context, {scope: {key: 'fixed'}, choice: ''});
});

test('explicit button-click ignores Enter/form submission and keeps the pending draft', async t => {
  const fixture = actionFixture({type: 'button-click'}, {effect: 'process', schema: {note: {type: 'string', minLength: 3}}, defaults: {note: ''}});
  const slow = deferred();
  const page = await client(t, fixture, undefined, {respond: async (_request, count) => count === 1 ? fixture : slow.promise});
  const input = control(page, 'note');input.value = 'Reviewed manually';input.oninput();
  input.closest('form').onsubmit({preventDefault() {}});await flush();
  assert.equal(page.requests.length, 1);
  assert.equal(page.button('Apply').type, 'button');
  page.button('Apply').click();await flush();
  assert.equal(page.requests.length, 2);
  assert.equal(control(page, 'note').value, 'Reviewed manually');
  assert.equal(page.requests[1].data.userAction.context.note, 'Reviewed manually');
  slow.resolve(fixture);await flush();
});

test('zero-input forms can submit when their object schema omits properties', async t => {
  const fixture = actionFixture({type: 'form-submit'}, {effect: 'process'});
  fixture.result.definition.components[0].actions.run.inputSchema = {type: 'object'};
  const view = fixture.presentation.a2ui[0].surfaceUpdate.components.find(node => node.id === 'action').component.Action;
  view.arguments = {};view.defaults = {};
  const page = await client(t, fixture, undefined, {respond: async () => fixture});
  assert.equal(page.button('Apply')?.type, 'submit');
  page.button('Apply').click();await flush();
  assert.equal(page.requests.length, 2);
  assert.deepEqual(page.requests[1].data.userAction.context, {});
});

test('selection-change rejects a crafted empty input name even when that property has choices', async t => {
  const fixture = actionFixture({type: 'selection-change', input: ''}, {schema: {'': {type: 'string', enum: ['North', 'South']}}, defaults: {'': 'North'}});
  const page = await client(t, fixture, undefined, {respond: async () => fixture});
  assert.equal(page.requests.length, 1);assert.match(page.target.textContent, /Invalid/);
  assert.equal(walk(page.target).some(node => node.tagName === 'SELECT'), false);
});

test('form-submit honors browser validity before sending its typed user action', async t => {
  const fixture = actionFixture({type: 'form-submit'}, {effect: 'process', schema: {note: {type: 'string', minLength: 3}}, defaults: {note: ''}});
  const page = await client(t, fixture, undefined, {respond: async () => fixture});
  const input = control(page, 'note'), form = input.closest('form');
  assert.equal(page.button('Apply').type, 'submit');
  assert.equal(input.required, true);assert.equal(input.minLength, 3);
  form.validityResult = false;form.onsubmit({preventDefault() {}});await flush();
  assert.equal(page.requests.length, 1);
  input.value = 'A reviewed decision';input.oninput();form.validityResult = true;
  form.onsubmit({preventDefault() {}});await flush();
  assert.equal(page.requests.length, 2);
  assert.equal(page.requests[1].data.userAction.context.note, 'A reviewed decision');
});

test('rapid selection reads are serialized and obsolete output never overwrites the newest choice', async t => {
  const trigger = {type: 'selection-change', input: 'choice'}, fixture = actionFixture(trigger);
  const first = deferred(), second = deferred();
  const page = await client(t, fixture, undefined, {respond: async (_request, count) => count === 1 ? fixture : count === 2 ? first.promise : second.promise});
  const selectedChoice = () => {const input = walk(page.target).find(node => node.tagName === 'SELECT');
    return input.children.find(option => option.value === input.value).textContent;};
  choose(page, '2');await flush();assert.equal(page.requests.length, 2);
  assert.equal(selectedChoice(), '2', 'a local pending render reset the chosen value');
  choose(page, '3');await flush();assert.equal(page.requests.length, 2);
  assert.equal(selectedChoice(), '3');
  first.resolve(actionFixture(trigger, {text: 'Obsolete result', defaults: {choice: 2}}));await flush();
  assert.equal(selectedChoice(), '3', 'an obsolete response reset the queued choice');
  assert.equal(page.requests.length, 3);assert.equal(page.target.textContent.includes('Obsolete result'), false);
  assert.equal(page.requests[2].data.userAction.context.choice, 3);
  second.resolve(actionFixture(trigger, {text: 'Latest result', defaults: {choice: 3}}));await flush();
  assert.equal(page.target.textContent.includes('Latest result'), true);
});

function dependentFixture(product) {
  const sample = reply('ok');
  return {...sample, result: {definition: {...sample.result.definition, components: [{
    ...sample.result.definition.components[0], actions: {
      display: sample.result.definition.components[0].actions.display,
      selectProduct: {label: 'Product', effect: 'read', trigger: {type: 'selection-change', input: 'productId'},
        inputSchema: {properties: {productId: {type: 'string', enum: ['A', 'B']}}, required: ['productId']}},
      selectMonth: {label: 'Month', effect: 'read', trigger: {type: 'selection-change', input: 'month'},
        inputSchema: {properties: {productId: {type: 'string', enum: ['A', 'B']}, month: {type: 'string', enum: ['Jan', 'Feb']}}, required: ['productId', 'month']}},
    },
  }] }}, presentation: {a2ui: [
    {surfaceUpdate: {surfaceId: 'overview', components: [
      {id: 'root', component: {Column: {children: {explicitList: ['result', 'product-picker', 'month-picker']}}}},
      {id: 'result', component: {Text: {text: {literalString: 'Product ' + product}}}},
      {id: 'product-picker', component: {Action: {componentId: 'overview', actionId: 'selectProduct', arguments: {}, defaults: {productId: product}}}},
      {id: 'month-picker', component: {Action: {componentId: 'overview', actionId: 'selectMonth', arguments: {productId: product}, defaults: {month: 'Jan'}}}},
    ]}},
    {beginRendering: {surfaceId: 'overview', root: 'root', catalogId: catalogId}},
  ]}};
}

test('queued dependent selections are discarded when their control is rebound to another product', async t => {
  const slow = deferred();
  const page = await client(t, dependentFixture('A'), undefined, {respond: async (request, count) =>
    count === 1 ? dependentFixture('A') : count === 2 ? slow.promise : dependentFixture(request.data.userAction.context.productId)});
  const select = (field, label) => {
    const control = walk(page.target).find(node => node.tagName === 'SELECT' && node.getAttribute('aria-label') === field);
    control.value = control.children.find(option => option.textContent === label).value;
    control.onchange();
  };
  select('productId', 'B');await flush();
  assert.equal(page.requests.length, 2);
  select('month', 'Feb');await flush();
  assert.equal(page.requests.length, 2);
  slow.resolve(dependentFixture('B'));await flush();
  assert.equal(page.requests.length, 2, 'the queued month was bound to product A, which is no longer displayed');
  assert.ok(page.target.textContent.includes('Product B'));
});

test('aborting a selection stops queued reads and late DOM updates', async t => {
  const trigger = {type: 'selection-change', input: 'choice'}, fixture = actionFixture(trigger), slow = deferred();
  const controller = new AbortController();
  const page = await client(t, fixture, undefined, {respond: async (_request, count) => count === 1 ? fixture : slow.promise, lifecycle: {signal: controller.signal}});
  choose(page, '2');await flush();choose(page, '3');controller.abort();
  slow.resolve(actionFixture(trigger, {text: 'Late result'}));await flush();
  assert.equal(page.requests.length, 2);assert.equal(page.target.children.length, 0);
});

for (const trigger of [{type: 'automatic'}, {type: ['button-click']}, {type: 'selection-change', input: 'missing'}]) {
  test(`malformed trigger ${JSON.stringify(trigger)} is rejected before action dispatch`, async t => {
    const fixture = actionFixture(trigger), page = await client(t, fixture, undefined, {respond: async () => fixture});
    assert.equal(page.requests.length, 1);assert.match(page.target.textContent, /invalid|Invalid/);
  });
}
test('selection-change cannot execute a process action', async t => {
  const fixture = actionFixture({type: 'selection-change', input: 'choice'}, {effect: 'process'});
  const page = await client(t, fixture, undefined, {respond: async () => fixture});
  assert.equal(page.requests.length, 1);assert.match(page.target.textContent, /invalid|Invalid/);
});

function readinessFixture(dataAsOf, status = 'ok', local = false) {
  const value = structuredClone(reply(status));
  const [readiness, consumer] = value.result.definition.components;
  readiness.actions.display.label = 'Data readiness';
  readiness.actions.prepare = {label: 'Prepare data', effect: 'process', inputSchema: {properties: {}}};
  const owner = local ? readiness : consumer;
  owner.dataPreparation = {version: 1, prepareAction: local ? 'prepare' : 'overview.prepare',
    statusAction: local ? 'status' : 'overview.status', steps: []};
  if (dataAsOf !== undefined) value.result.dataAsOf = dataAsOf;
  return value;
}
function readinessCard(page) {return walk(page.target).find(node => node.getAttribute('aria-label') === 'Data readiness snapshot');}

for (const [prepared, now, zone, age] of [
  ['2026-12-02T03:30:00Z', '2026-12-02T06:00:00Z', 'CST', '2 hours 30 minutes'],
  ['2026-07-01T18:00:00+00:00', '2026-07-01T19:31:00Z', 'CDT', '1 hour 31 minutes'],
]) {
  test(`metadata-derived readiness shows ${zone} and elapsed age without preparing data`, async t => {
    const fixture = readinessFixture(prepared, 'ok', zone === 'CDT');
    const page = await client(t, fixture, undefined, {now: Date.parse(now), lifecycle: {timeZone: 'America/Chicago'}});
    assert.ok(page.button(zone === 'CDT' ? 'Overview' : 'Data readiness'));
    const card = readinessCard(page);assert.ok(card, 'missing prominent readiness card');
    assert.match(card.textContent, /Prepared snapshot available/);
    assert.ok(card.textContent.includes(zone));assert.ok(card.textContent.includes(age));
    assert.ok(card.textContent.includes(zone === 'CST' ? 'Dec 1, 2026, 9:30:00 PM CST' : 'Jul 1, 2026, 1:00:00 PM CDT'));
    assert.equal(page.requests.length, 1, 'readiness display prepared or rechecked data');
    assert.ok(page.input('Notes'), 'the legacy native surface was replaced');
  });
}

for (const [value, expected] of [[undefined, 'not reported'], [null, 'No prepared snapshot reported'],
  ['2026-12-01T12:00:00', 'timestamp unavailable'], ['invalid', 'timestamp unavailable']]) {
  test(`missing or invalid prepared time stays neutral: ${String(value)}`, async t => {
    const page = await client(t, readinessFixture(value), undefined, {lifecycle: {timeZone: 'America/Chicago'}});
    assert.ok(readinessCard(page).textContent.includes(expected));
    assert.equal(readinessCard(page).textContent.includes('Prepared snapshot available'), false);
    assert.equal(page.requests.length, 1);
  });
}

test('readiness age updates without network or replacing drafts and timer stops on dispose', async t => {
  const prepared = '2026-12-02T06:00:00Z', now = Date.parse('2026-12-02T06:00:20Z');
  const page = await client(t, readinessFixture(prepared), undefined, {now, lifecycle: {timeZone: 'America/Chicago'}});
  const input = page.input('Notes');input.value = 'Retain my draft';input.oninput();input.focus();
  assert.match(readinessCard(page).textContent, /less than 1 minute/);
  page.advanceTime(86400000 + 7200000 + 180000);await page.tick(60000);
  assert.match(readinessCard(page).textContent, /1 day 2 hours 3 minutes/);
  assert.match(readinessCard(page).textContent, /Prepared snapshot available/);
  assert.equal(page.input('Notes'), input);assert.equal(input.value, 'Retain my draft');
  assert.equal(page.requests.length, 1);
  page.dispose();assert.equal(page.timerCount(), 0);
});

test('future prepared times are displayed honestly without a freshness judgment', async t => {
  const page = await client(t, readinessFixture('2026-12-02T07:05:00Z'), undefined,
    {now: Date.parse('2026-12-02T06:00:00Z'), lifecycle: {timeZone: 'America/Chicago'}});
  assert.match(readinessCard(page).textContent, /1 hour 5 minutes.*ahead/);
  assert.equal(readinessCard(page).textContent.includes('Ready'), false);
});

test('readiness caches are scoped to their component and errors retain the last confirmed snapshot', async t => {
  const first = '2026-12-02T03:30:00Z', second = '2026-07-01T18:00:00Z';
  const make = (date, status = 'ok') => {
    const value = readinessFixture(date, status, true);
    const review = value.result.definition.components[1];
    review.actions.status = action('Other readiness');
    review.actions.prepare = {label: 'Prepare other', effect: 'process', inputSchema: {properties: {}}};
    review.dataPreparation = {version: 1, prepareAction: 'prepare', statusAction: 'status', steps: []};
    if (status === 'error') value.error = {code: 'READ_FAILED', message: 'Could not check snapshot', suggestions: []};
    return value;
  };
  const page = await client(t, undefined, undefined, {now: Date.parse('2026-12-02T06:00:00Z'),
    lifecycle: {timeZone: 'America/Chicago'}, respond: async (_request, count) =>
      count === 1 ? make(undefined) : count === 2 ? make(first) : count === 3 ? make(second) : make(undefined, 'error')});
  page.button('Overview').click();await flush();
  assert.match(readinessCard(page).textContent, /CST/);
  page.button('Review').click();await flush();
  assert.match(readinessCard(page).textContent, /CDT/);
  page.button('Overview').click();await flush();
  const card = readinessCard(page);
  assert.match(card.textContent, /could not be confirmed/);
  assert.match(card.textContent, /Last confirmed/);assert.match(card.textContent, /CST/);
  assert.equal(card.textContent.includes('CDT'), false);
  assert.equal(page.requests.length, 4);assert.ok(page.requests.every(request => request.actionId !== 'prepare'));
});

test('timestamps from another business component cannot overwrite readiness metadata', async t => {
  const first = '2026-12-02T03:30:00Z', unrelated = '2026-07-01T18:00:00Z';
  const page = await client(t, undefined, undefined, {now: Date.parse('2026-12-02T06:00:00Z'),
    lifecycle: {timeZone: 'America/Chicago'}, respond: async (_request, count) =>
      readinessFixture(count === 1 ? first : count === 2 ? unrelated : undefined)});
  page.button('Review').click();await flush();
  assert.equal(readinessCard(page), undefined);
  page.button('Data readiness').click();await flush();
  const card = readinessCard(page);
  assert.match(card.textContent, /not reported/);assert.match(card.textContent, /Last confirmed/);
  assert.match(card.textContent, /Dec 1, 2026, 9:30:00 PM CST/);
  assert.equal(card.textContent.includes('CDT'), false);
  assert.equal(page.requests.length, 3);
});

test('a business component with local preparation actions keeps its navigation label', async t => {
  const fixture = readinessFixture('2026-12-02T03:30:00Z', 'ok', true);
  fixture.result.definition.components[0].label = 'Revenue dashboard';
  fixture.result.definition.components[0].actions.display.label = 'Show revenue';
  const page = await client(t, fixture, undefined, {lifecycle: {timeZone: 'America/Chicago'}});
  assert.ok(page.button('Revenue dashboard'));
  assert.equal(page.button('Data readiness'), undefined);
  assert.equal(page.button('Show revenue'), undefined);
  assert.ok(readinessCard(page));assert.equal(page.requests.length, 1);
});

function explicitPrepareFixture(asOf, crossProvider = false, failed = false) {
  const value = readinessFixture(asOf, failed ? 'error' : 'ok');
  const [readiness, consumer] = value.result.definition.components;
  if (crossProvider) {
    consumer.actions.prepare = structuredClone(readiness.actions.prepare);
    consumer.dataPreparation.prepareAction = 'prepare';
  }
  const nodes = value.presentation.a2ui[0].surfaceUpdate.components;
  nodes[0].component.Column.children.explicitList.push('prepare-now');
  nodes.push({id: 'prepare-now', component: {Action: {componentId: crossProvider ? 'review' : 'overview', actionId: 'prepare', arguments: {}}}});
  if (failed) value.error = {code: 'PREPARATION_FAILED', message: 'Preparation failed; prior snapshot retained', suggestions: []};
  return value;
}
for (const crossProvider of [false, true]) {
  test(`synchronous explicit preparation updates its declared readiness provider: cross=${crossProvider}`, async t => {
    const page = await client(t, undefined, undefined, {now: Date.parse('2026-12-02T06:00:00Z'),
      lifecycle: {timeZone: 'America/Chicago'}, respond: async (_request, count) =>
        explicitPrepareFixture(count === 1 ? null : '2026-12-02T05:45:00Z', crossProvider)});
    assert.match(readinessCard(page).textContent, /No prepared snapshot reported/);
    page.button('Prepare data').click();await flush();
    assert.equal(page.requests.length, 2, 'synchronous preparation required another request');
    assert.equal(page.requests[1].data.userAction.name, (crossProvider ? 'review' : 'overview') + '.prepare');
    assert.match(readinessCard(page).textContent, /Prepared snapshot available/);
    assert.match(readinessCard(page).textContent, /Dec 1, 2026, 11:45:00 PM CST/);
    assert.match(readinessCard(page).textContent, /15 minutes old/);
  });
}

test('failed explicit preparation retains its readiness provider last-confirmed snapshot', async t => {
  const first = '2026-12-02T03:30:00Z';
  const page = await client(t, undefined, undefined, {lifecycle: {timeZone: 'America/Chicago'}, respond: async (_request, count) =>
    count === 1 ? explicitPrepareFixture(first, true) : explicitPrepareFixture(undefined, true, true)});
  page.button('Prepare data').click();await flush();
  assert.equal(page.requests.length, 2);
  const card = readinessCard(page);assert.match(card.textContent, /could not be confirmed/);
  assert.match(card.textContent, /Last confirmed/);assert.match(card.textContent, /Dec 1, 2026, 9:30:00 PM CST/);
});

for (const effect of ['read', 'process']) {
  test(`unrelated ${effect} actions in a readiness component cannot overwrite its snapshot`, async t => {
    const make = asOf => {const value = readinessFixture(asOf);value.result.definition.components[0].actions.run.effect = effect;return value;};
    const page = await client(t, undefined, undefined, {lifecycle: {timeZone: 'America/Chicago'}, respond: async (_request, count) =>
      make(count === 1 ? '2026-12-02T03:30:00Z' : '2026-07-01T18:00:00Z')});
    page.button('Run').click();await flush();
    assert.equal(page.requests.length, 2);
    const card = readinessCard(page);assert.match(card.textContent, /Prepared snapshot available/);
    assert.match(card.textContent, /Dec 1, 2026, 9:30:00 PM CST/);assert.equal(card.textContent.includes('CDT'), false);
  });
}

test('an accepted save does not leave its old form editable and block automatic advancement', async t => {
  const fixture = text => actionFixture({type: 'form-submit'}, {effect: 'process',
    schema: {reason: {type: 'string', minLength: 3}}, defaults: {reason: ''}, text});
  const initial = fixture('Item one'), terminal = fixture('Item two');
  const accepted = {status: 'accepted', definitionRevision: 'release-one', message: 'Agent action is running. Read status to reconnect.'};
  const page = await client(t, undefined, undefined, {respond: (_packet, count) =>
    structuredClone(count === 1 ? initial : count === 2 ? accepted : terminal)});
  const reason = control(page, 'reason');reason.value = 'My decision';reason.oninput();
  page.button('Apply').click();await flush();
  const staleReason = control(page, 'reason');
  assert.equal(staleReason.disabled, true, 'the accepted save left its old fields editable');
  assert.equal(page.button('Apply').disabled, true, 'the accepted save could be submitted again');
  const status = walk(page.target).find(node => node.getAttribute('role') === 'status');
  assert.match(status.textContent, /Please wait/);
  assert.equal(status.getAttribute('aria-live'), 'polite');
  assert.ok(status.children.some(node => node.className === 'spinner' && node.getAttribute('aria-hidden') === 'true'));
  page.button('Apply').click();
  staleReason.closest('form').onsubmit({preventDefault() {}});
  assert.equal(page.requests.length, 2, 'the old form dispatched another mutation');
  // A user can continue typing in an enabled old form while the save is acknowledged.
  if (!staleReason.disabled) staleReason.focus();
  await page.poll();
  assert.equal(page.requests.length, 3, 'the editable old form stalled the accepted save status poll');
  assert.ok(page.target.textContent.includes('Item two'), 'one save did not advance automatically');
  assert.equal(page.requests.filter(packet => packet.data?.userAction?.name === 'overview.run').length, 1);
  assert.equal(page.button('Apply').disabled, false, 'the next item remained blocked after terminal completion');
});

test('a terminal accepted-save status cannot advance metadata while leaving old form closures', async t => {
  const fixture = (itemId, version) => {
    const value = actionFixture({type: 'form-submit'}, {effect: 'process', schema: {
      itemId: {type: 'string'}, reason: {type: 'string', minLength: 3}}, defaults: {reason: ''}, text: 'Item ' + itemId});
    value.process.stateVersion = version;
    value.presentation.a2ui[0].surfaceUpdate.components.find(node => node.id === 'action').component.Action.arguments.itemId = itemId;
    return value;
  };
  const initial = fixture('A', 1), terminal = fixture('B', 2), response = deferred();
  const accepted = {status: 'accepted', definitionRevision: 'release-one'};
  const page = await client(t, undefined, undefined, {respond: (_packet, count) =>
    count === 1 ? structuredClone(initial) : count === 2 ? structuredClone(accepted) : response.promise});
  const reason = control(page, 'reason');reason.value = 'My decision';reason.oninput();
  page.button('Apply').click();await flush();
  await page.poll();
  assert.equal(page.requests.length, 3);
  const staleReason = control(page, 'reason');
  // Some browsers may retain focus after a control is disabled.
  staleReason.focus();
  response.resolve(terminal);await flush();
  assert.ok(page.target.textContent.includes('Item B'), 'terminal status advanced metadata but discarded the next-item view');
  const nextReason = control(page, 'reason');nextReason.value = 'Next decision';nextReason.oninput();
  page.button('Apply').click();await flush();
  assert.equal(page.requests[3].data.userAction.context.itemId, 'B', 'the next click retained old bound arguments');
  assert.equal(page.requests[3].metadata['aidp.a2app'].process.expectedStateVersion, 2);
});

for (const transportFailure of [false, true]) {
  test(`an accepted process ${transportFailure ? 'transport failure stays locked until a successful retry' : 'terminal application error unlocks for correction'}`, async t => {
    const fixture = actionFixture({type: 'form-submit'}, {effect: 'process', schema: {reason: {type: 'string'}}, defaults: {reason: 'My decision'}});
    const accepted = {status: 'accepted', definitionRevision: 'release-one'};
    const terminal = {...structuredClone(fixture), ...(transportFailure ? {} : {status: 'error',
      error: {code: 'INVALID_DECISION', message: 'Please correct the decision', suggestions: []}})};
    const page = await client(t, undefined, undefined, {respond: (_packet, count) => {
      if (count === 1) return structuredClone(fixture);
      if (count === 2) return accepted;
      if (count === 3 && transportFailure) throw new Error('Connection interrupted');
      return structuredClone(terminal);
    }});
    page.button('Apply').click();await flush();
    await page.poll();
    if (transportFailure) {
      assert.equal(page.button('Apply').disabled, true, 'an ambiguous transport failure unlocked another mutation');
      await page.poll();
    } else assert.ok(page.target.textContent.includes('Please correct the decision'));
    assert.equal(page.button('Apply').disabled, false);
    assert.equal(control(page, 'reason').disabled, false);
    assert.equal(control(page, 'reason').value, 'My decision');
    assert.equal(page.requests.filter(packet => packet.data?.userAction?.name === 'overview.run').length, 1);
  });
}

test('a genuine read-only draft defers an accepted process view without unlocking its stale form', async t => {
  const fixture = text => {
    const value = actionFixture({type: 'form-submit'}, {effect: 'process',
      schema: {reason: {type: 'string'}}, defaults: {reason: 'My decision'}, text});
    value.result.definition.components[0].actions.ask = {label: 'Ask', effect: 'read', trigger: {type: 'form-submit'},
      inputSchema: {properties: {question: {type: 'string'}}}};
    value.presentation.a2ui[0].surfaceUpdate.components[0].component.Column.children.explicitList.push('ask');
    value.presentation.a2ui[0].surfaceUpdate.components.push({id: 'ask', component: {Action: {
      componentId: 'overview', actionId: 'ask', arguments: {}, defaults: {}}}});
    return value;
  };
  const initial = fixture('Item one'), terminal = fixture('Item two'), response = deferred();
  const accepted = {status: 'accepted', definitionRevision: 'release-one'};
  const page = await client(t, undefined, undefined, {respond: (_packet, count) =>
    count === 1 ? structuredClone(initial) : count === 2 ? accepted : count === 3 ? response.promise : structuredClone(terminal)});
  page.button('Apply').click();await flush();
  const question = control(page, 'question');
  assert.equal(question.disabled, false, 'the process lock blocked a read-only form');
  assert.equal(page.button('Review').disabled, false, 'the process lock blocked navigation');
  await page.poll();
  question.value = 'An unsaved question';question.oninput();question.focus();
  response.resolve(terminal);await flush();
  assert.equal(page.button('Apply').disabled, true, 'a deferred terminal view unlocked the stale mutation form');
  assert.equal(question.value, 'An unsaved question');
  assert.ok(page.target.contains(question), 'a status response replaced a genuine focused draft');
  question.blur();await page.poll();
  assert.ok(page.target.textContent.includes('Item two'));
  assert.equal(page.button('Apply').disabled, false);
  assert.equal(control(page, 'question').value, 'An unsaved question');
});

// Context guards apply only to the loopback transport, never the native A2A payload.
test('local preview attaches the session guard without changing the business request', async t => {
  const page = await client(t, reply('ok'), undefined, {lifecycle: {contextId: 'context-one'}});
  assert.equal(page.requestHeaders[0]['X-A2App-Context'], 'context-one');
  assert.equal(page.requestHeaders[0]['content-type'], 'application/json');
  assert.equal(Object.hasOwn(page.requests[0], 'contextId'), false);
});

for (const effect of ['read', 'artifact']) {
  test(`a ${effect} action without a process omits process metadata`, async t => {
    const fixture = structuredClone(reply('ok'));
    delete fixture.process;
    fixture.result.definition.components[0].actions.run.effect = effect;
    const page = await client(t, fixture, undefined, {respond: () => structuredClone(fixture)});
    page.button('Run').click(); await flush();
    assert.equal(page.requests.length, 2);
    const metadata = page.requests[1].metadata['aidp.a2app'];
    assert.equal(Object.hasOwn(metadata, 'process'), false, 'a stateless action sent an empty process object');
    assert.equal(typeof metadata.idempotencyKey, 'string');
  });
}

function reviewedVersion(version, status = 'ok') {
  const fixture = structuredClone(reply(status, version));
  fixture.definitionRevision = 'release-' + version;
  const action = fixture.result.definition.components[0].actions.run;
  action.effect = 'process';
  action.inputSchema = {properties: {item: {type: 'string'}}, required: ['item']};
  const nodes = fixture.presentation.a2ui[0].surfaceUpdate.components;
  nodes[0].component.Column.children.explicitList.unshift('item');
  nodes.push({id: 'item', component: {Text: {text: {literalString: 'Item ' + version}}}});
  nodes.find(node => node.id === 'run').component.Button.action.context = [
    {key: 'item', value: {literalString: 'item-' + version}},
  ];
  return fixture;
}

test('an unseen background response cannot authorize the next human mutation', async t => {
  const latest = deferred();
  const page = await client(t, undefined, undefined, {respond: (_packet, count) =>
    count === 1 ? reviewedVersion(1, 'accepted') : count === 2 ? latest.promise : reviewedVersion(2)});
  await page.poll();
  const notes = page.input('Notes'); notes.value = 'My draft'; notes.oninput(); notes.focus();
  latest.resolve(reviewedVersion(2)); await flush();
  assert.ok(page.target.textContent.includes('Item 1'));
  assert.equal(page.target.textContent.includes('Item 2'), false);
  page.button('Run').click(); await flush();
  const request = page.requests[2];
  assert.equal(request.data.userAction.context.item, 'item-1');
  assert.equal(request.metadata['aidp.a2app'].definitionRevision, 'release-1');
  assert.equal(request.metadata['aidp.a2app'].process.expectedStateVersion, 1);
});

test('a human mutation waiting for background status retains the version the user clicked', async t => {
  const latest = deferred();
  const page = await client(t, undefined, undefined, {respond: (_packet, count) =>
    count === 1 ? reviewedVersion(1, 'accepted') : count === 2 ? latest.promise : reviewedVersion(2)});
  await page.poll();
  page.button('Run').click(); await flush();
  assert.equal(page.requests.length, 2, 'the mutation raced the status read');
  latest.resolve(reviewedVersion(2)); await flush();
  const request = page.requests[2];
  assert.equal(request.data.userAction.context.item, 'item-1');
  assert.equal(request.metadata['aidp.a2app'].definitionRevision, 'release-1');
  assert.equal(request.metadata['aidp.a2app'].process.expectedStateVersion, 1);
});

test('raw A2UI buttons omit blank optional fields and preserve required and explicit scalar values', async t => {
  const fixture = structuredClone(reply('ok'));
  fixture.result.definition.components[0].actions.run.inputSchema = {
    properties: {count: {type: 'integer'}, note: {type: 'string', minLength: 2}, requiredCount: {type: 'integer'},
      zero: {type: 'integer'}, approved: {type: 'boolean'}, choice: {type: 'string', enum: ['', 'keep']}},
    required: ['requiredCount'],
  };
  const nodes = fixture.presentation.a2ui[0].surfaceUpdate.components;
  nodes[0].component.Column.children.explicitList.unshift('count', 'note', 'required-count');
  for (const [id, label, field] of [['count', 'Count', 'count'], ['note', 'Note', 'note'], ['required-count', 'Required count', 'requiredCount']])
    nodes.push({id, component: {TextField: {label: {literalString: label}, text: {path: '/' + field, literalString: ''},
      ...(field === 'note' ? {} : {textFieldType: 'number'})}}});
  nodes.find(node => node.id === 'run').component.Button.action.context = [
    ...['count', 'note', 'requiredCount'].map(key => ({key, value: {path: '/' + key}})),
    {key: 'zero', value: {literalNumber: 0}}, {key: 'approved', value: {literalBoolean: false}},
    {key: 'choice', value: {literalString: ''}},
  ];
  const page = await client(t, fixture, undefined, {respond: () => structuredClone(fixture)});
  page.button('Run').click(); await flush();
  assert.deepEqual(page.requests[1].data.userAction.context,
    {requiredCount: '', zero: 0, approved: false, choice: ''});
});

test('a surface render failure keeps navigation available to refresh the invalid cached view', async t => {
  const invalid = structuredClone(reply('ok'));
  invalid.presentation.a2ui[0].surfaceUpdate.components = invalid.presentation.a2ui[0].surfaceUpdate.components
    .filter(node => node.id !== 'notes');
  const page = await client(t, invalid, undefined, {respond: (_packet, count) =>
    structuredClone(count === 1 ? invalid : reply('ok', 2))});
  const alert = walk(page.target).find(node => node.getAttribute('role') === 'alert');
  assert.ok(alert, 'render failure did not expose an accessible error');
  assert.match(alert.textContent, /Invalid A2UI component graph/);
  assert.ok(page.button('Overview'), 'render failure removed refresh navigation');
  page.button('Overview').click(); await flush();
  assert.equal(page.requests.length, 2);
  assert.equal(page.requests[1].componentId, 'overview');
  assert.equal(page.requests[1].actionId, 'display');
  assert.ok(page.input('Notes'), 'fresh valid surface was not rendered');
  assert.equal(walk(page.target).some(node => node.getAttribute('role') === 'alert'), false);
});
