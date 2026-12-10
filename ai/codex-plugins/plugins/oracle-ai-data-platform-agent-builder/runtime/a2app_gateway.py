"""A2A transport receipts only; business-process state remains in the native agent."""
import json
import re
import sqlite3
import threading
import time
import uuid

from a2app_protocol import (APP_MIME, A2UI_MIME, A2UI_EXTENSION, PROTOCOL, ProtocolError,
    encoded, error_response, parse_request, public_definition, request_part, resolve, response)
from config import private_file
from oci_transport import OciTransport


class A2AppApplication:
    def __init__(self, config, call=None):
        self.config, self.definition = config, config.definition
        self.app_id = config.values['agentKey']
        self.call = call or OciTransport(config)
        self.read_call = call or OciTransport(config, read_timeout=20, timeout_retries=1)
        self.lock = threading.Lock()
        self.db = sqlite3.connect(private_file(config.state_directory / 'client.sqlite'), check_same_thread=False)
        self.db.execute('CREATE TABLE IF NOT EXISTS client_binding (id INTEGER PRIMARY KEY, value TEXT NOT NULL)')
        saved = self.db.execute('SELECT value FROM client_binding WHERE id=1').fetchone()
        if saved and saved[0] != encoded(config.binding):
            self.db.close()
            raise ValueError('stateDirectory belongs to another agent, revision, definition or OCI identity; choose its matching configuration')
        self.db.execute('INSERT OR IGNORE INTO client_binding VALUES (1,?)', (encoded(config.binding),))
        self.db.execute('CREATE TABLE IF NOT EXISTS app_commands '
            '(app TEXT, revision TEXT, id TEXT, request TEXT NOT NULL, response TEXT NOT NULL, PRIMARY KEY(app,revision,id))')
        self.db.execute('CREATE TABLE IF NOT EXISTS a2app_contexts '
            '(app TEXT, revision TEXT, value TEXT NOT NULL, PRIMARY KEY(app,revision))')
        self.db.commit()

    def close(self):
        self.db.close()

    def _context(self):
        row = self.db.execute('SELECT value FROM a2app_contexts WHERE app=? AND revision=?',
            (self.app_id, self.config.revision)).fetchone()
        return json.loads(row[0]) if row else {'contextId': str(uuid.uuid4())}

    def _save_context(self, context):
        self.db.execute('INSERT OR REPLACE INTO a2app_contexts VALUES (?,?,?)',
            (self.app_id, self.config.revision, encoded(context)))
        self.db.commit()

    def session_context(self):
        with self.lock:
            context = self._context()
            self._save_context(context)
            return context['contextId']

    def new_session(self, context_id=None):
        """Forget local continuation receipts; retain old native runs and prepared data."""
        with self.lock, self.db:
            if context_id is not None and self._context()['contextId'] != context_id:
                raise ValueError('This local app session has changed. Reload the page to reconnect.')
            context = {'contextId': str(uuid.uuid4())}
            self.db.execute('DELETE FROM app_commands WHERE app=? AND revision=?',
                (self.app_id, self.config.revision))
            self._save_context(context)
            return context['contextId']

    def _save_command(self, request, value, *, reserve=False):
        key = request.get('idempotencyKey')
        if not key:
            return
        semantic = {k: v for k, v in request.items() if k not in {'requestId', 'presentation', 'channel'}}
        statement = 'INSERT INTO app_commands VALUES (?,?,?,?,?)'
        if not reserve:
            statement += (' ON CONFLICT(app,revision,id) DO UPDATE SET response=excluded.response'
                ' WHERE app_commands.request=excluded.request')
        saved = self.db.execute(statement,
            (self.app_id, self.config.revision, key, encoded(semantic), encoded(value)))
        if saved.rowcount != 1:
            raise ValueError('Stored A2App command identity does not match its continuation')

    def _pending_failure(self, context):
        error = ProtocolError('ACTION_OUTCOME_UNKNOWN',
            'The previous action outcome cannot be confirmed. Read native status or start a new app session; '
            'do not repeat the action. Running native work is not canceled.')
        request = context.pop('pendingRequest', None)
        if request:
            self._save_command(request, error_response(request, self.config.revision, error))
        context.pop('taskId', None)
        context.pop('interruptId', None)
        context.update(taskState='failed', outcomeUnknown=True,
            pendingActionError={'code': error.code, 'message': str(error), 'suggestions': []})
        self._save_context(context)

    def _recover_pending(self, context, current_key):
        if context.get('taskState') == 'submitting' and not context.get('taskId'):
            self._pending_failure(context)
            return
        if (not context.get('taskId') or
                not context.get('pendingRequest') and context.get('taskState') not in {'submitted', 'working'}):
            return
        try:
            _, packet = self.read_call('POST', self.config.endpoint, {'jsonrpc': '2.0', 'id': str(uuid.uuid4()),
                'method': 'tasks/get', 'params': {'id': context['taskId']}},
                headers={'x-aidp-a2a-interrupts': 'true'})
            error = packet.get('error')
            task = packet.get('result', {})
            missing = isinstance(error, dict) and error.get('code') in {-32001, 'TaskNotFound', 'TASK_NOT_FOUND'}
            if not missing and (error or task.get('kind') != 'task' or task.get('id') != context['taskId']
                    or task.get('contextId') != context['contextId']):
                raise ValueError('Cannot verify the saved native task')
        except Exception:
            context['pendingActionError'] = {'code': 'TASK_POLL_UNAVAILABLE',
                'message': 'The running action could not be verified; read-only views remain available.',
                'suggestions': []}
            self._save_context(context)
            return
        if missing:
            self._pending_failure(context)
            return
        status = task.get('status')
        if not isinstance(status, dict) or not isinstance(status.get('state'), str):
            self._pending_failure(context)
            return
        state = status['state']
        if state in {'submitted', 'working'}:
            context['taskState'] = state
            self._save_context(context)
            return
        pending = context.get('pendingRequest')
        if pending:
            try:
                finished = self._task_value(task, pending, context)
                if finished is None or (finished['status'] == 'error' and not isinstance(finished.get('error'), dict)):
                    raise ValueError('The native task ended without a usable A2App result')
            except (ValueError, TypeError, KeyError, AttributeError):
                self._pending_failure(context)
                return
            self._save_command(pending, finished)
            if finished['status'] == 'error' and pending.get('idempotencyKey') != current_key:
                context['actionError'] = finished['error']
            elif state == 'failed':
                context['transportWarning'] = finished['telemetry']['taskFinalizationWarning']
            context.pop('pendingRequest', None)
        context['taskState'] = state
        context.pop('pendingActionError', None)
        self._save_context(context)

    def _wait_for_read_task(self, task, context):
        task_id = task.get('id')
        deadline = time.monotonic() + 180
        delay = 0.2
        while True:
            if (task.get('kind') != 'task' or not isinstance(task_id, str) or not task_id
                    or task.get('id') != task_id or task.get('contextId') != context['contextId']):
                raise ValueError('A2A returned an unrelated application read task')
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise ValueError('Native A2App read task timed out after 180 seconds')
            if task.get('status', {}).get('state') not in {'submitted', 'working'}:
                return task
            time.sleep(min(delay, remaining))
            if time.monotonic() >= deadline:
                raise ValueError('Native A2App read task timed out after 180 seconds')
            _, packet = self.read_call('POST', self.config.endpoint, {'jsonrpc': '2.0', 'id': str(uuid.uuid4()),
                'method': 'tasks/get', 'params': {'id': task_id}},
                headers={'x-aidp-a2a-interrupts': 'true'})
            if packet.get('error'):
                raise ValueError('Native A2App read task polling returned an A2A error')
            task = packet.get('result', {})
            delay = min(delay * 2, 1)

    def _task_value(self, task, request, context):
        if task.get('kind') != 'task' or task.get('contextId') != context['contextId']:
            raise ValueError('A2A returned an unrelated application context')
        parts = [part for artifact in task.get('artifacts', []) for part in artifact.get('parts', [])]
        if not parts:
            return None
        business = [p['data'] for p in parts if p.get('kind') == 'data'
                    and (p.get('metadata') or {}).get('mimeType') == APP_MIME]
        if len(business) != 1:
            raise ValueError('Expected one native A2App result DataPart; no text/JSON fallback is supported')
        value = business[0]
        views = [p['data'] for p in parts if p.get('kind') == 'data'
                 and (p.get('metadata') or {}).get('mimeType') == A2UI_MIME]
        if views:
            value = {**value, 'presentation': {'mode': 'snapshot', 'a2ui': views}}
        if (value.get('protocol') != PROTOCOL or value.get('protocolVersion') != 1
                or value.get('requestId') != request['requestId']
                or value.get('definitionRevision') != self.config.revision
                or value.get('status') not in {'ok', 'accepted', 'input_required', 'error'}):
            raise ValueError('Native A2App response does not match this request/release')
        if len(encoded(value).encode()) > 2 * 1024 * 1024:
            raise ValueError('Native A2App result exceeds the client byte limit')
        if ('definition' in value.get('result', {}) and
                value['result']['definition'] != public_definition(self.definition)):
            raise ValueError('Native discovery differs from the configured component definition')
        receipt = value.get('telemetry', {}).get('pendingInterruptId')
        if receipt is not None:
            if (not isinstance(receipt, str) or not re.fullmatch(r'[a-f0-9]{32}', receipt)
                    or value.get('process', {}).get('phase') == 'analyzing'):
                raise ValueError('Invalid native pause receipt')
            context['interruptId'] = receipt
        value.setdefault('telemetry', {}).update(transport='a2a-parts', a2uiDataParts=len(views))
        if task.get('status', {}).get('state') == 'failed':
            value['telemetry']['taskFinalizationWarning'] = (
                'A2A reported task failure after returning this matching result; inspect native diagnostics.')
        return value

    def invoke(self, raw, *, context_id=None):
        started = time.monotonic()
        request = {}
        revision = self.config.revision
        try:
            request = parse_request(raw)
            action = resolve(request, self.definition, revision)
        except ProtocolError as error:
            return error_response(request, revision, error)
        with self.lock:
            context = self._context()
            if context_id is not None and context['contextId'] != context_id:
                raise ValueError('This local app session has changed. Reload the page to reconnect.')
            semantic = {k: v for k, v in request.items() if k not in {'requestId', 'presentation', 'channel'}}
            key = request.get('idempotencyKey')
            previous = None
            if key:
                previous = self.db.execute('SELECT request,response FROM app_commands WHERE app=? AND revision=? AND id=?',
                    (self.app_id, revision, key)).fetchone()
                if previous:
                    if previous[0] != encoded(semantic):
                        return error_response(request, revision, ProtocolError('IDEMPOTENCY_CONFLICT',
                            'Idempotency key was used for different input'))
                    if json.loads(previous[1])['status'] != 'accepted':
                        return json.loads(previous[1]) | {'requestId': request['requestId'], 'replayed': True}
            self._recover_pending(context, key)
            if previous:
                self._save_context(context)
                saved = self.db.execute('SELECT response FROM app_commands WHERE app=? AND revision=? AND id=?',
                    (self.app_id, revision, key)).fetchone()
                return json.loads(saved[0]) | {'requestId': request['requestId'], 'replayed': True}
            mutation = action is not None and action['effect'] != 'read'
            continuation = mutation and (action['effect'] == 'process' or 'process' in request)
            if mutation and context.get('outcomeUnknown'):
                return error_response(request, revision, ProtocolError('ACTION_OUTCOME_UNKNOWN',
                    context['pendingActionError']['message']))
            if mutation and ('pendingRequest' in context or
                    context.get('taskState') in {'submitted', 'working', 'submitting'}):
                self._save_context(context)
                return error_response(request, revision, ProtocolError('PROCESS_BUSY',
                    'An agent action is running; read status before another action'))
            if continuation and not context.get('interruptId'):
                raise ValueError('Native pause receipt is missing; initialize this agent context before changing state')
            event = raw['data'] if isinstance(raw, dict) and (raw.get('metadata') or {}).get('mimeType') == A2UI_MIME else None
            part = request_part(request, event=event,
                interrupt_id=context.get('interruptId') if continuation else None)
            message = {'messageId': str(uuid.uuid4()), 'role': 'user',
                'contextId': context['contextId'], 'parts': [part],
                'metadata': {'a2uiClientCapabilities': {'supportedCatalogIds': [self.definition['catalogId']]}}}
            if mutation:
                context.pop('actionError', None)
                context.pop('taskId', None)
                context.pop('interruptId', None)
                context.update(taskState='submitting', pendingRequest=request)
                # Commit the reservation and context together before a request can reach native code.
                self._save_command(request, response(request, revision, status='accepted',
                    message='Agent submission is in progress; its outcome is not yet confirmed.'), reserve=True)
            self._save_context(context)
            call = self.call if mutation else self.read_call
            try:
                _, packet = call('POST', self.config.endpoint, {'jsonrpc': '2.0', 'id': str(uuid.uuid4()),
                    'method': 'message/send', 'params': {'configuration': {'blocking': False}, 'message': message}},
                    headers={'x-aidp-a2a-interrupts': 'true', 'X-A2A-Extensions': A2UI_EXTENSION})
                if packet.get('error'):
                    raise ValueError('Native agent returned an A2A error')
                task = packet.get('result', {})
                if mutation:
                    if (task.get('kind') != 'task' or not isinstance(task.get('id'), str) or not task['id']
                            or task.get('contextId') != context['contextId']):
                        raise ValueError('A2A returned an unrelated application task')
                    context.update(taskId=task['id'], taskState=task.get('status', {}).get('state'))
                    self._save_context(context)
                else:
                    task = self._wait_for_read_task(task, context)
                task_state = task.get('status', {}).get('state')
                value = self._task_value(task, request, context)
                if value is None and task_state not in {'submitted', 'working'}:
                    raise ValueError('Native agent returned no A2App result (task ' + str(task_state) + ')')
            except Exception:
                if mutation:
                    self._pending_failure(context)
                raise
            if mutation and task_state not in {'submitted', 'working'}:
                context.pop('pendingRequest', None)
            if value is None:
                value = response(request, revision, status='accepted', message='Agent action is running. Read status to reconnect.')
            elif mutation and value['status'] != 'error' and context.get('taskState') in {'submitted', 'working'}:
                value['status'] = 'accepted'
            if not mutation and context.get('actionError') and value['status'] != 'error':
                error = context.pop('actionError')
                value.update(status='error', error=error, message=error['message'])
            if context.get('transportWarning'):
                value.setdefault('telemetry', {})['taskFinalizationWarning'] = context['transportWarning']
            if context.get('pendingActionError'):
                value.setdefault('telemetry', {})['pendingActionError'] = context['pendingActionError']
            value.setdefault('telemetry', {}).update(gatewayElapsedMs=round((time.monotonic() - started) * 1000, 1),
                agentKey=self.app_id, a2aContextId=context['contextId'], taskId=task['id'],
                taskState=context.get('taskState', task_state), stateAuthority='native-checkpointer')
            self._save_command(request, value)
            self._save_context(context)
            return value
