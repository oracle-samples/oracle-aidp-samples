function el(tag, text, css) {
    const item = document.createElement(tag);
    if (text !== undefined)
        item.textContent = text;
    if (css)
        item.className = css;
    return item;
}
export async function a2appClient(appId, target, chart, initialCatalog = 'https://aidp.local/catalogs/a2app-v1', options = {}) {
    let disposed = false;
    let definition, revision = '', process = {}, selected = '', pending = false;
    let failure = '', warning = '', timer;
    let backgroundRequest, pendingArtifact, pendingProcess;
    let last = {}, chatDraft = '', chatAnswer;
    const surfaces = new Map(), models = new Map(), roots = new Map();
    const chatViews = new Map();
    let lastRequest = {}, lastUserAction = {};
    const actionDrafts = new Map(), selectionDefaults = new Map(), selectionVersions = new Map(), selectionQueue = [];
    let selectionRunning = false;
    const renderedActionKeys = new Set();
    function queueSelection(key, cid, aid, args, event) {
      if (disposed || (pending && !selectionRunning)) return;
      const version = (selectionVersions.get(key) || 0) + 1;
      selectionVersions.set(key, version);
      const next = { key, cid, aid, args, event, version };
      const index = selectionQueue.findIndex(item => item.key === key);
      if (index < 0) selectionQueue.push(next); else selectionQueue[index] = next;
      if (!selectionRunning) void drainSelections();
    }
    async function drainSelections() {
      selectionRunning = true;
      try {
        while (!disposed && selectionQueue.length) {
          const next = selectionQueue.shift();
          if (!renderedActionKeys.has(next.key)) continue;
          await invoke(next.cid, next.aid, next.args, true, next.event,
            () => selectionVersions.get(next.key) === next.version);
        }
      } finally { selectionRunning = false; }
    }
    const readinessSnapshots = new Map();
    let readinessTimer;
    function preparationAction(reference, ownerId) {
        if (typeof reference !== 'string') return;
        const parts = reference.split('.');
        const cid = parts.length === 1 ? ownerId : parts.length === 2 ? parts[0] : '';
        const aid = parts.at(-1), component = definition.components.find(item => item.id === cid);
        if (component?.actions[aid]) return {cid, aid, component, action: component.actions[aid]};
    }
    function readinessPlans() {
        const plans = [];
        for (const owner of definition?.components || []) {
            const status = preparationAction(owner.dataPreparation?.statusAction, owner.id);
            const prepare = preparationAction(owner.dataPreparation?.prepareAction, owner.id);
            if (status?.action.effect === 'read')
                plans.push({status, prepare: prepare?.action.effect === 'process' ? prepare : undefined});
        }
        return plans;
    }
    function readinessComponents() {
        return new Map(readinessPlans().map(plan => [plan.status.cid, plan.status.component]));
    }
    function recordReadiness(request, value) {
        const plans = readinessPlans(), providers = new Set(plans.map(plan => plan.status.cid));
        let cid = request.componentId, aid = request.actionId;
        if (request.data?.userAction) [cid, aid] = request.data.userAction.name.split('.');
        const initialize = cid === '@app' && aid === 'initialize';
        // A legacy initialize timestamp has no component scope when several providers exist.
        const targets = initialize ? providers.size === 1 ? [...providers] : [] : new Set(plans
            .filter(plan => (cid === plan.status.cid && (aid === plan.status.aid
                    || (aid === 'display' && plan.status.component.actions.display?.effect === 'read')))
                || (plan.prepare && cid === plan.prepare.cid && aid === plan.prepare.aid))
            .map(plan => plan.status.cid));
        for (const id of targets) {
            const previous = readinessSnapshots.get(id) || {};
            const valuePresent = Object.hasOwn(value.result || {}, 'dataAsOf');
            const asOf = value.result?.dataAsOf;
            const timestamp = typeof asOf === 'string'
                && /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})$/.test(asOf)
                ? Date.parse(asOf) : NaN;
            const check = value.status === 'error' ? 'error' : value.status !== 'ok' ? 'checking'
                : !valuePresent ? 'unknown' : asOf === null ? 'missing'
                : Number.isFinite(timestamp) ? 'available' : 'invalid';
            readinessSnapshots.set(id, {check, snapshot: check === 'available' ? {asOf, timestamp} : previous.snapshot});
        }
    }
    function elapsedAge(timestamp) {
        const difference = Date.now() - timestamp, minutes = Math.floor(Math.abs(difference) / 60000);
        const days = Math.floor(minutes / 1440), hours = Math.floor(minutes % 1440 / 60), remainder = minutes % 60;
        const parts = [[days, 'day'], [hours, 'hour'], [remainder, 'minute']]
            .filter(([amount]) => amount).map(([amount, unit]) => `${amount} ${unit}${amount === 1 ? '' : 's'}`);
        const duration = parts.join(' ') || 'less than 1 minute';
        return difference < 0 ? `${duration} ahead of this device` : `${duration} old`;
    }
    function readinessCard() {
        const state = readinessSnapshots.get(selected) || {check: 'unknown'};
        const card = el('section', undefined, 'card data-readiness');
        card.setAttribute('aria-label', 'Data readiness snapshot');
        const labels = {available: 'Prepared snapshot available', missing: 'No prepared snapshot reported',
            invalid: 'Prepared snapshot timestamp unavailable', error: 'Snapshot status could not be confirmed',
            checking: 'Checking prepared snapshot', unknown: 'Prepared snapshot information not reported'};
        card.append(el('h2', 'Data readiness'), el('p', labels[state.check], 'readiness-state'));
        if (state.snapshot) {
            const formatter = new Intl.DateTimeFormat('en-US', {
                timeZone: options.timeZone || Intl.DateTimeFormat().resolvedOptions().timeZone,
                year: 'numeric', month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit', second: '2-digit', timeZoneName: 'short',
            });
            const prepared = el('p', undefined, 'readiness-time');
            const time = el('time', formatter.format(new Date(state.snapshot.timestamp)));
            time.dateTime = state.snapshot.asOf;
            prepared.append(document.createTextNode(state.check === 'available' ? 'Prepared as of: ' : 'Last confirmed snapshot prepared: '), time);
            const age = el('p', elapsedAge(state.snapshot.timestamp), 'readiness-age');
            card.append(prepared, age);
            const updateAge = () => {
                if (disposed || !target.contains(age)) return;
                age.textContent = elapsedAge(state.snapshot.timestamp);
                readinessTimer = setTimeout(updateAge, 60000);
            };
            readinessTimer = setTimeout(updateAge, 60000);
        }
        return card;
    }
    function pathKeys(path) {
        const keys = path.split('/').filter(Boolean).map(k => k.replaceAll('~1', '/').replaceAll('~0', '~'));
        if (keys.some(k => ['__proto__', 'constructor', 'prototype'].includes(k)))
            throw new Error('Unsafe data path');
        return keys;
    }
    function read(model, path) { return pathKeys(path).reduce((value, key) => value?.[key], model); }
    function write(model, path, value) {
        const keys = pathKeys(path);
        const last = keys.pop();
        if (last === undefined)
            throw new Error('Expected a data field');
        let parent = model;
        for (const key of keys)
            parent = parent[key] ??= ({});
        parent[last] = value;
    }
    function initializeBindings(value, model) {
        if (!value || typeof value !== 'object')
            return;
        const key = Object.keys(value).find(k => k.startsWith('literal'));
        if (typeof value.path === 'string' && key)
            write(model, value.path, structuredClone(value[key]));
        else
            for (const child of Object.values(value))
                initializeBindings(child, model);
    }
    function entries(contents) {
        const value = {};
        for (const item of contents) {
            pathKeys('/' + item.key);
            const key = Object.keys(item).find(k => k.startsWith('value'));
            if (!key)
                throw new Error('Invalid dataModelUpdate');
            value[item.key] = key === 'valueMap' ? entries(item[key]) : item[key];
        }
        return value;
    }
    function bound(value, model) {
        if (typeof value?.path === 'string')
            return read(model, value.path);
        const key = Object.keys(value || {}).find(k => k.startsWith('literal'));
        return key ? value[key] : undefined;
    }
    const base = '/api/apps/' + encodeURIComponent(appId) + '/a2app';
    const dispose = () => { disposed = true; clearTimeout(timer); clearTimeout(readinessTimer); selectionQueue.length = 0; target.replaceChildren(); };
    options.signal?.addEventListener('abort', dispose, {once: true});
    if (options.signal?.aborted) {dispose(); return dispose;}
    function editing() {
        const active = document.activeElement;
        return !!active && !active.disabled && target.contains(active) && active.matches('input, select, textarea');
    }
    async function send(packet, background = false, current = () => true) {
        const request = packet.kind ? packet : { protocol: 'aidp.a2app', protocolVersion: 1, requestId: crypto.randomUUID(),
            channel: 'ui', ...packet };
        lastRequest = request;
        if (request.kind === 'data' && request.data?.userAction)
            lastUserAction = request;
        let response, value;
        try {
            response = await fetch(base, { method: 'POST', headers: { 'content-type': 'application/json', ...(options.contextId ? {'X-A2App-Context': options.contextId} : {}) }, body: JSON.stringify(request), signal: options.signal });
            value = await response.json();
        } catch (error) {
            if (current()) recordReadiness(request, {status: 'error'});
            throw error;
        }
        if (disposed) throw new DOMException('Aborted', 'AbortError');
        if (!response.ok) {
            if (current()) recordReadiness(request, {status: 'error'});
            throw new Error(value.error || 'A2App transport failed');
        }
        // A response hidden by an active draft must not authorize that draft's action.
        if (!current() || (background && editing())) return value;
        revision = value.definitionRevision;
        if (value.result?.definition)
            definition = value.result.definition;
        if (value.process)
            process = value.process;
        recordReadiness(request, value);
        const messages = request.type === 'chat' ? [] : value.presentation?.a2ui || [];
        const updates = messages.filter(message => message.surfaceUpdate);
        for (const message of messages) {
            if (message.surfaceUpdate) {
                const update = message.surfaceUpdate, previous = surfaces.get(update.surfaceId);
                const nodes = new Map((previous?.components || []).map((n) => [n.id, n]));
                const model = models.get(update.surfaceId) || {};
                for (const n of update.components) {
                    nodes.set(n.id, n);
                    initializeBindings(n.component, model);
                }
                surfaces.set(update.surfaceId, { ...update, components: [...nodes.values()] });
                models.set(update.surfaceId, model);
                const view = value.result?.chatContext;
                if (value.status !== 'error' && updates.length === 1 && view && typeof view === 'object' && !Array.isArray(view))
                    chatViews.set(update.surfaceId, view);
                else
                    chatViews.delete(update.surfaceId);
            }
            else if (message.dataModelUpdate) {
                const update = message.dataModelUpdate, model = models.get(update.surfaceId) || {}, values = entries(update.contents);
                if (!update.path || update.path === '/')
                    models.set(update.surfaceId, values);
                else {
                    write(model, update.path, values);
                    models.set(update.surfaceId, model);
                }
            }
            else if (message.beginRendering) {
                if (message.beginRendering.catalogId !== definition.catalogId)
                    throw new Error('Unexpected A2UI catalog');
                roots.set(message.beginRendering.surfaceId, message.beginRendering.root);
            }
            else if (message.deleteSurface) {
                const id = message.deleteSurface.surfaceId;
                surfaces.delete(id);
                models.delete(id);
                roots.delete(id);
                chatViews.delete(id);
            }
            else
                throw new Error('Unsupported A2UI message');
        }
        if (pendingProcess === request.componentId && background && value.status !== 'accepted')
            pendingProcess = undefined;
        warning = value.telemetry?.taskFinalizationWarning || '';
        last = value;
        if (value.status === 'error')
            throw new Error(value.error.message + (value.error.suggestions.length ? ' · Try: ' + value.error.suggestions.join(', ') : ''));
        return value;
    }
    function poll(componentId = selected) {
        if (disposed) return;
        clearTimeout(timer);
        timer = setTimeout(() => {
            if (pending || backgroundRequest || editing()) {
                poll(componentId);
                return;
            }
            backgroundRequest = (pendingArtifact ? resumeArtifact() : invoke(componentId, 'status', {}, false))
                .finally(() => { backgroundRequest = undefined; });
        }, 2500);
    }
    function download(value) {
        if (!value.result?.markdown) return;
        const url = URL.createObjectURL(new Blob([value.result.markdown], { type: 'text/markdown;charset=utf-8' }));
        const a = el('a');
        a.href = url;
        a.download = value.result.filename || 'report.md';
        a.click();
        setTimeout(() => URL.revokeObjectURL(url), 1000);
    }
    async function resumeArtifact() {
        const artifact = pendingArtifact;
        try {
            // Replay the saved command identity to retrieve its terminal receipt.
            const value = await send(artifact.packet, true);
            if (value.status === 'accepted') {
                poll(artifact.componentId);
                return;
            }
            pendingArtifact = undefined;
            download(value);
            // A saved receipt can predate a more recent action or navigation.
            await invoke(selected || artifact.componentId, 'status', {}, false);
        }
        catch (e) {
            pendingArtifact = undefined;
            failure = e instanceof Error ? e.message : String(e);
        }
        finally {
            if (!pending && !editing()) render();
        }
    }
    async function invoke(componentId, actionId, args = {}, human = true, event, current = () => true) {
        if (disposed || (pending && human) || (human && pendingProcess
            && definition.components.find(c => c.id === componentId)?.actions[actionId]?.effect !== 'read'))
            return;
        const action = definition.components.find(c => c.id === componentId)?.actions[actionId];
        const viewed = human && action && action.effect !== 'read'
            ? {revision, process: {...process}, catalogId: definition.catalogId} : undefined;
        if (human) {
            pending = true;
            failure = '';
            clearTimeout(timer);
            render();
        }
        try {
            // Wait for transport work while keeping mutation arguments tied to the clicked view.
            if (human) {
                await backgroundRequest;
                if (disposed || !current()) return;
                clearTimeout(timer);
            }
            // A component without status can always refresh its display.
            if (!action && !human)
                actionId = 'display';
            const commandState = viewed || {revision, process, catalogId: definition.catalogId};
            const metadata = { protocolVersion: 1, requestId: crypto.randomUUID(), channel: 'ui', definitionRevision: commandState.revision,
                idempotencyKey: crypto.randomUUID(),
                presentation: { a2uiVersion: '0.8', catalogId: commandState.catalogId } };
            if (typeof commandState.process.runId === 'string' && commandState.process.runId
                    && Number.isInteger(commandState.process.stateVersion) && commandState.process.stateVersion >= 0)
                metadata.process = {runId: commandState.process.runId, expectedStateVersion: commandState.process.stateVersion};
            const packet = event ? { kind: 'data', data: { userAction: event },
                metadata: { mimeType: 'application/json+a2ui', 'aidp.a2app': metadata } } :
                { protocol: 'aidp.a2app', type: 'command', ...metadata, componentId, actionId, arguments: args };
            const value = await send(packet, !human, current);
            if (action?.effect === 'process' && value.status === 'accepted')
                pendingProcess = componentId;
            if (action?.effect === 'artifact' && value.status === 'accepted')
                pendingArtifact = {packet, componentId};
            download(value);
            if (current() && (value.status === 'accepted' || (!human && editing())))
                poll(componentId);
        }
        catch (e) {
            if (current()) failure = e instanceof Error ? e.message : String(e);
        }
        finally {
            if (human)
                pending = false;
            if (pendingArtifact) poll(pendingArtifact.componentId);
            else if (pendingProcess) poll(pendingProcess);
            if (human || (!pending && !editing()))
                render();
        }
    }
    function questionBox() {
        const componentId = selected, view = chatViews.get(componentId);
        const scope = JSON.stringify([componentId, view]);
        const section = el('section', undefined, 'ask-question');
        section.append(el('h2', 'Ask question'));
        const form = el('form'), input = el('input');
        input.placeholder = 'Ask about this view';
        input.required = true;
        input.maxLength = 4000;
        input.value = chatDraft;
        input.setAttribute('aria-label', 'Ask question');
        input.oninput = () => { chatDraft = input.value; };
        const ask = el('button', 'Send');
        ask.type = 'submit';
        ask.disabled = pending;
        form.append(input, ask);
        form.onsubmit = async event => {
            event.preventDefault();
            if (pending || disposed || !input.value.trim()) return;
            const text = input.value.trim();
            chatDraft = input.value;
            pending = true;
            failure = '';
            clearTimeout(timer);
            render();
            try {
                await backgroundRequest;
                if (disposed) return;
                clearTimeout(timer);
                const context = {componentId, runId: process.runId};
                if (view) context.view = view;
                const value = await send({type: 'chat', definitionRevision: revision, text, context});
                if (chatDraft.trim() === text) chatDraft = '';
                chatAnswer = {scope, text: value.message};
                if (value.status === 'accepted') poll();
            } catch (error) {
                failure = error instanceof Error ? error.message : String(error);
            } finally {
                pending = false;
                if (pendingArtifact) poll(pendingArtifact.componentId);
                else if (pendingProcess) poll(pendingProcess);
                render();
            }
        };
        section.append(form);
        const answer = el('div', undefined, 'question-answer');
        answer.setAttribute('aria-live', 'polite');
        if (chatAnswer?.scope === scope && chatAnswer.text) answer.append(el('p', chatAnswer.text));
        section.append(answer);
        return section;
    }
    function render() {
        if (disposed || !definition)
            return;
        clearTimeout(readinessTimer);
        renderedActionKeys.clear();
        target.replaceChildren();
        target.append(questionBox());
        const nav = el('nav'), readiness = readinessComponents();
        for (const c of definition.components) {
            const b = el('button', readiness.has(c.id) && !c.dataPreparation ? c.actions.display?.label || 'Data readiness' : c.label, selected === c.id ? '' : 'secondary');
            b.disabled = pending;
            b.onclick = () => { selected = c.id; render(); void invoke(c.id, 'display'); };
            nav.append(b);
        }
        target.append(nav);
        if (readiness.has(selected)) target.append(readinessCard());
        if (failure) {
            const alert = el('p', failure, 'error');
            alert.setAttribute('role', 'alert');
            target.append(alert);
        }
        if (pending || pendingProcess || last.status === 'accepted') {
            const status = el('p', undefined, 'status'), spinner = el('span', undefined, 'spinner');
            spinner.setAttribute('aria-hidden', 'true');
            status.append(spinner, document.createTextNode(`Agent is working${process.completed !== undefined ? ` · ${process.completed} / ${process.total}` : ''}… Please wait.`));
            status.setAttribute('role', 'status');
            status.setAttribute('aria-live', 'polite');
            target.append(status);
        }
        const cdef = definition.components.find(c => c.id === selected);
        const surface = surfaces.get(selected);
        if (surface) {
            try { target.append(renderSurface(surface)); }
            catch (error) {
                renderedActionKeys.clear();
                const alert = el('p', error instanceof Error ? error.message : String(error), 'error');
                alert.setAttribute('role', 'alert');
                target.append(alert);
            }
        }
        function renderSurface(surface) {
            const nodes = new Map(surface.components.map((n) => [n.id, n]));
            const path = new Set(), model = models.get(selected) || {};
            function component(id) {
                if (path.has(id) || path.size > 12 || !nodes.has(id))
                    throw new Error('Invalid A2UI component graph');
                path.add(id);
                const [kind, p] = Object.entries(nodes.get(id).component)[0];
                let box;
                if (kind === 'Column' || kind === 'Row') {
                    box = el('div', undefined, kind.toLowerCase());
                    for (const child of p.children.explicitList)
                        box.append(component(child));
                }
                else if (kind === 'Text' || kind === 'RuleSection')
                    box = el('p', String(bound(p.text, model) ?? ''), kind === 'RuleSection' && p.highlight === true ? 'rule-highlight' : '');
                else if (kind === 'TextField' || kind === 'CheckBox' || kind === 'MultipleChoice') {
                    box = el('label');
                    const binding = kind === 'CheckBox' ? p.value : kind === 'MultipleChoice' ? p.selections : p.text;
                    const label = kind === 'MultipleChoice' ? 'Select one' : String(bound(p.label, model) ?? '');
                    box.append(document.createTextNode(label));
                    if (kind === 'MultipleChoice') {
                        const input = el('select');
                        input.setAttribute('aria-label', label);
                        for (const choice of p.options) {
                            const option = el('option', String(bound(choice.label, model)));
                            option.value = choice.value;
                            input.append(option);
                        }
                        input.disabled = pending || !!pendingProcess;
                        input.value = bound(binding, model)?.[0] ?? '';
                        input.onchange = () => write(model, binding.path, [input.value]);
                        box.append(input);
                    }
                    else {
                        const input = el('input');
                        input.disabled = pending || !!pendingProcess;
                        input.type = kind === 'CheckBox' ? 'checkbox' : p.textFieldType === 'number' ? 'number' : 'text';
                        input.setAttribute('aria-label', label);
                        if (kind === 'CheckBox') {
                            input.checked = bound(binding, model) === true;
                            input.onchange = () => write(model, binding.path, input.checked);
                        }
                        else {
                            input.value = String(bound(binding, model) ?? '');
                            input.oninput = () => write(model, binding.path, p.textFieldType === 'number' && input.value !== '' ? Number(input.value) : input.value);
                        }
                        box.append(input);
                    }
                }
                else if (kind === 'Button') {
                    const name = p.action.name, split = name.lastIndexOf('.'), cid = name.slice(0, split), aid = name.slice(split + 1);
                    if (cid !== selected || !cdef.actions[aid])
                        throw new Error('View references an undeclared action');
                    const button = el('button');
                    button.append(component(p.child));
                    button.disabled = pending || (!!pendingProcess && cdef.actions[aid].effect !== 'read');
                    button.onclick = () => {
                        const args = {};
                        for (const entry of p.action.context || []) {
                            let value = bound(entry.value, model);
                            const schema = cdef.actions[aid].inputSchema, field = schema.properties[entry.key];
                            if (field && !schema.required?.includes(entry.key) && (value === '' || value === undefined)
                                    && !field.enum?.includes(value)) continue;
                            const kind = field?.type;
                            if (kind === 'boolean' && typeof value === 'string' && /^(true|false)$/i.test(value))
                                value = value.toLowerCase() === 'true';
                            else if (['integer', 'number'].includes(kind) && typeof value === 'string' && value.trim() !== '' && Number.isFinite(Number(value)))
                                value = Number(value);
                            args[entry.key] = value;
                        }
                        void invoke(cid, aid, args, true, { name, surfaceId: selected, sourceComponentId: id, timestamp: new Date().toISOString(), context: args });
                    };
                    box = button;
                }
                else if (kind === 'Markdown') {
                    box = el('pre', p.text, 'a2app-markdown');
                }
                else if (kind === 'Metric') {
                    box = el('section', undefined, 'card');
                    box.append(el('p', p.label), el('h2', p.format === 'usd'
                        ? new Intl.NumberFormat('en-US', { style: 'currency', currency: 'USD' }).format(p.value) : String(p.value)));
                }
                else if (kind === 'Action')
                    box = actionControl(p.componentId, p.actionId, p.arguments, p.defaults, p.choices, id);
                else if (kind === 'BarChart') {
                    box = chart(p);
                }
                else if (kind === 'Table') {
                    box = el('section', undefined, 'card batch-table');
                    const table = el('table'), head = el('tr');
                    for (const col of p.columns)
                        head.append(el('th', col.label));
                    if (p.rowAction || p.actionChildren)
                        head.append(el('th', ''));
                    const thead = el('thead');
                    thead.append(head);
                    table.append(thead);
                    const tbody = el('tbody');
                    for (const [index, row] of p.rows.entries()) {
                        const tr = el('tr');
                        for (const col of p.columns)
                            tr.append(el('td', String(row[col.key] ?? '—')));
                        if (p.actionChildren) {
                            const td = el('td');
                            td.append(component(p.actionChildren.explicitList[index]));
                            tr.append(td);
                        }
                        else if (p.rowAction) {
                            const args = {};
                            for (const [key, val] of Object.entries(p.rowAction.arguments))
                                args[key] = typeof val === 'string' && val.startsWith('$row.') ? row[val.slice(5)] : val;
                            const td = el('td');
                            td.append(actionControl(p.rowAction.componentId, p.rowAction.actionId, args, undefined, undefined, id));
                            tr.append(td);
                        }
                        tbody.append(tr);
                    }
                    table.append(tbody);
                    box.append(table);
                }
                else
                    throw new Error('Unsupported A2App visual component: ' + kind);
                path.delete(id);
                return box;
            }
            return component(roots.get(selected) || 'root');
        }
        function actionControl(cid, aid, boundArgs = {}, defaults = {}, choices = {}, sourceId = cid + '.' + aid) {
          const action = definition.components.find(c => c.id === cid)?.actions[aid];
          if (!action) throw new Error('View references an undeclared action');
          const invalid = () => { throw new Error('Invalid app action trigger or input'); };
          const object = value => value && typeof value === 'object' && !Array.isArray(value);
          if (!object(boundArgs) || !object(defaults) || !object(choices)) invalid();
          const properties = action.inputSchema.properties ?? {};
          if (!object(properties)) invalid();
          const legacy = action.trigger === undefined;
          const trigger = legacy ? {type: 'button-click'} : action.trigger;
          if (!object(trigger) || typeof trigger.type !== 'string'
              || !['button-click', 'form-submit', 'selection-change'].includes(trigger.type)
              || Object.keys(trigger).some(key => key !== 'type' && !(trigger.type === 'selection-change' && key === 'input'))) invalid();
          const scalar = (value, schema) => schema.type === 'string' ? typeof value === 'string'
            : schema.type === 'boolean' ? typeof value === 'boolean'
            : ['number', 'integer'].includes(schema.type) && typeof value === 'number' && Number.isFinite(value)
              && (schema.type !== 'integer' || Number.isInteger(value));
          if (trigger.type === 'selection-change' && (action.effect !== 'read' || typeof trigger.input !== 'string' || !trigger.input
              || !Object.hasOwn(properties, trigger.input) || Object.hasOwn(boundArgs, trigger.input)
              || !['string', 'number', 'integer', 'boolean'].includes(properties[trigger.input].type))) invalid();
          if (Object.keys(choices).some(key => !Object.hasOwn(properties, key) || Object.hasOwn(boundArgs, key))) invalid();
          const key = JSON.stringify([selected, sourceId, cid, aid, boundArgs]);
          if (!actionDrafts.has(key)) actionDrafts.set(key, {});
          const draft = actionDrafts.get(key), form = el('form'), inputs = new Map();
          if (trigger.type === 'selection-change' && Object.hasOwn(defaults, trigger.input)
              && selectionDefaults.get(key) !== defaults) {
            // Reconcile a new native view, without resetting a choice on local rerenders.
            draft[trigger.input] = defaults[trigger.input];
            selectionDefaults.set(key, defaults);
          }
          for (const [field, schema] of Object.entries(properties)) {
            if (Object.hasOwn(boundArgs, field)) continue;
            pathKeys('/' + field);
            if (!['string', 'number', 'integer', 'boolean'].includes(schema.type)) invalid();
            const options = Object.hasOwn(choices, field) ? choices[field]
              : schema.enum?.map(value => ({label: String(value), value}));
            if (options !== undefined && (!Array.isArray(options) || !options.length
                || options.some(option => !object(option) || Object.keys(option).some(name => !['label', 'value'].includes(name))
                  || typeof option.label !== 'string' || !scalar(option.value, schema)
                  || (schema.enum && !schema.enum.some(value => Object.is(value, option.value))))
                || new Set(options.map(option => JSON.stringify(option.value))).size !== options.length)) invalid();
            if (!Object.hasOwn(draft, field)) draft[field] = Object.hasOwn(defaults, field) ? defaults[field]
              : options ? options[0].value : schema.type === 'boolean' ? false : '';
            const control = el(options ? 'select' : 'input');
            let value;
            if (options) {
              for (const [index, option] of options.entries()) {
                const node = el('option', option.label); node.value = String(index); control.append(node);
              }
              let selectedIndex = options.findIndex(option => Object.is(option.value, draft[field]));
              if (selectedIndex < 0) {
                // A refreshed option list may remove a saved draft; restoring is not a user action.
                const fallback = Object.hasOwn(defaults, field) ? defaults[field] : options[0].value;
                selectedIndex = options.findIndex(option => Object.is(option.value, fallback));
                if (selectedIndex < 0) invalid();
                draft[field] = fallback;
              }
              control.value = String(selectedIndex);
              value = () => options.find((_option, index) => String(index) === control.value)?.value;
            } else {
              control.type = schema.type === 'boolean' ? 'checkbox' : ['integer', 'number'].includes(schema.type) ? 'number' : 'text';
              if (schema.type === 'boolean') control.checked = draft[field] === true;
              else control.value = String(draft[field]);
              if (schema.minLength !== undefined) control.minLength = schema.minLength;
              if (schema.maxLength !== undefined) control.maxLength = schema.maxLength;
              if (schema.minimum !== undefined) control.min = String(schema.minimum);
              if (schema.maximum !== undefined) control.max = String(schema.maximum);
              if (['integer', 'number'].includes(schema.type)) control.step = schema.type === 'integer' ? '1' : 'any';
              value = () => schema.type === 'boolean' ? control.checked
                : control.value === '' ? '' : ['integer', 'number'].includes(schema.type) ? Number(control.value) : control.value;
            }
            control.required = schema.type !== 'boolean' && !!action.inputSchema.required?.includes(field);
            control.disabled = (pending && !(trigger.type === 'selection-change' && selectionRunning))
              || (!!pendingProcess && action.effect !== 'read');
            control.setAttribute('aria-label', field);
            const label = el('label', schema.description || field.replaceAll(/([A-Z])/g, ' $1'));
            label.append(control); form.append(label); inputs.set(field, {control, value});
            const remember = () => { draft[field] = value(); };
            control.oninput = remember;
            control.onchange = () => {
              remember();
              if (trigger.type === 'selection-change' && trigger.input === field) submit();
            };
          }
          if (trigger.type === 'selection-change' && !inputs.get(trigger.input)?.control.matches('select')) invalid();
          function submit() {
            if (disposed || (pending && !(trigger.type === 'selection-change' && selectionRunning))
                || (pendingProcess && action.effect !== 'read')) return;
            if (form.reportValidity && !form.reportValidity()) return;
            const args = {...boundArgs};
            for (const [field, {control, value}] of inputs) {
              const input = value(), schema = properties[field];
              if (input === '' && !control.required && schema.type !== 'boolean' && !control.matches('select')) continue;
              if (!scalar(input, schema)) invalid();
              args[field] = input; draft[field] = input;
            }
            const event = {name: cid + '.' + aid, surfaceId: cid, sourceComponentId: sourceId,
              timestamp: new Date().toISOString(), context: args};
            if (trigger.type === 'selection-change') queueSelection(key, cid, aid, args, event);
            else void invoke(cid, aid, args, true, event);
          }
          form.onsubmit = event => {
            event.preventDefault();
            if (legacy || trigger.type === 'form-submit') submit();
          };
          if (trigger.type !== 'selection-change') {
            const button = el('button', action.label);
            button.type = legacy || trigger.type === 'form-submit' ? 'submit' : 'button';
            button.disabled = pending || (!!pendingProcess && action.effect !== 'read');
            if (button.type === 'button') button.onclick = submit;
            form.append(button);
          }
          renderedActionKeys.add(key);
          return form;
        }
        const info = el('details');
        info.append(el('summary', 'A2App contract and runtime details'), el('pre', JSON.stringify({ definitionRevision: revision, process, telemetry: last.telemetry, lastRequest, lastUserAction, definition }, null, 2)));
        if (warning)
            info.append(el('p', warning, 'error'));
        target.append(info);
    }
    try {
        await send({ type: 'command', componentId: '@app', actionId: 'initialize', arguments: {}, presentation: { a2uiVersion: '0.8', catalogId: initialCatalog } });
        if (disposed) return dispose;
        selected = definition.components[0].id;
        render();
        if (last.status === 'accepted')
            poll();
        else if (definition.components[0].actions.display?.effect === 'read'
            && (!surfaces.has(selected) || !roots.has(selected)))
            await invoke(selected, 'display');
    }
    catch (e) {
        if (!disposed) target.replaceChildren(el('p', e instanceof Error ? e.message : String(e), 'error'));
    }
    return dispose;
}
