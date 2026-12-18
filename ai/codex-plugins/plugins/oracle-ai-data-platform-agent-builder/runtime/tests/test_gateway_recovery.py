"""Persist submission uncertainty and recover reads without resending actions."""
from copy import deepcopy
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from a2app_gateway import A2AppApplication
from a2app_protocol import APP_MIME, CATALOG, PROTOCOL, response
from config import load_configuration


class GatewayRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        action = lambda effect: {'label': effect, 'handler': 'handle', 'effect': effect,
            'inputSchema': {'type': 'object', 'properties': {}, 'additionalProperties': False}}
        definition = {'protocol': PROTOCOL, 'protocolVersion': 1, 'catalogId': CATALOG,
            'components': [{'id': 'review', 'label': 'Review', 'contract': 'contracts/review.md',
                'actions': {'display': action('read'), 'status': action('read'),
                    'start': action('process'), 'report': action('artifact')}}]}
        (self.root / 'definition.json').write_text(json.dumps(definition))
        path = self.root / 'client.json'
        path.write_text(json.dumps({'endpoint': 'https://gateway.aidp.test.oraclecloud.com/agentendpoint/test/a2a',
            'agentKey': 'test', 'workspaceKey': 'workspace', 'runtimeRevision': 'revision',
            'definitionFile': 'definition.json', 'stateDirectory': 'state',
            'ociProfile': 'DEFAULT', 'region': 'test-region'}))
        self.config = load_configuration(path)
        self.messages, self.polls = [], []
        self.poll = lambda _packet: (_ for _ in ()).throw(AssertionError('unexpected poll'))
        self.submit = None

    def request(self, action='status', **extra):
        return {'protocol': PROTOCOL, 'protocolVersion': 1, 'type': 'command',
            'channel': 'ui', 'requestId': 'request-' + action, 'definitionRevision': 'revision',
            'componentId': 'review', 'actionId': action, 'arguments': {}, **extra}

    def command(self, key='command-1', action='start'):
        return self.request(action, idempotencyKey=key,
            process={'runId': 'run', 'expectedStateVersion': 1})

    def task(self, request, context, *, identifier='read-task', state='completed', parts=True):
        value = response(request, self.config.revision, result={'action': request['actionId']},
            process={'runId': 'run', 'stateVersion': 2, 'phase': 'ready'},
            telemetry={'pendingInterruptId': 'b' * 32})
        return {'kind': 'task', 'id': identifier, 'contextId': context,
            'status': {'state': state}, 'artifacts': [{'parts': [
                {'kind': 'data', 'data': value, 'metadata': {'mimeType': APP_MIME}}]}] if parts else []}

    def transport(self, _method, _url, packet, **_kwargs):
        if packet['method'] == 'tasks/get':
            self.polls.append(deepcopy(packet))
            return self.poll(packet)
        message = packet['params']['message']
        self.messages.append(deepcopy(message))
        request = message['parts'][0]['data']
        if request.get('actionId') in {'start', 'report'}:
            return self.submit(request, message['contextId'])
        return 200, {'result': self.task(request, message['contextId'])}

    def app(self):
        app = A2AppApplication(self.config, call=self.transport)
        self.addCleanup(app.close)
        return app

    def initialize(self, app):
        app.invoke(self.request('initialize', componentId='@app'))

    def start_pending(self, app):
        self.initialize(app)
        self.pending = self.command()
        self.context = app.session_context()
        self.submit = lambda request, context: (200, {'result': self.task(
            request, context, identifier='process-task', state='working', parts=False)})
        self.assertEqual(app.invoke(self.pending)['status'], 'accepted')

    def test_accepted_then_timeout_is_reserved_and_never_resubmitted_after_restart(self):
        app = self.app()
        self.initialize(app)
        def accept_then_timeout(_request, _context):
            raise ValueError('Agent request timed out')
        self.submit = accept_then_timeout
        request = self.command()
        for attempt in range(2):
            try:
                result = app.invoke(request | {'requestId': 'attempt-' + str(attempt)})
            except ValueError:
                result = None
            if attempt == 0:
                app.close()
                app = self.app()
        commands = [message for message in self.messages
                    if message['parts'][0]['data']['actionId'] == 'start']
        self.assertEqual(len(commands), 1, 'an ambiguous accepted action must never be submitted twice')
        self.assertEqual(result['error']['code'], 'ACTION_OUTCOME_UNKNOWN')
        self.assertTrue(result['replayed'])
        self.assertEqual(app.db.execute('SELECT COUNT(*) FROM app_commands').fetchone()[0], 1)
        conflict = app.invoke(request | {'process': {'runId': 'run', 'expectedStateVersion': 2}})
        self.assertEqual(conflict['error']['code'], 'IDEMPOTENCY_CONFLICT')
        self.assertEqual(app.invoke(self.command('another-command'))['error']['code'], 'ACTION_OUTCOME_UNKNOWN')
        self.assertEqual(app.invoke(self.request())['status'], 'ok')

    def test_receipt_and_context_are_committed_before_native_submission_even_on_process_crash(self):
        class Crash(BaseException):
            pass
        app = self.app()
        self.initialize(app)
        def crash(_request, _context):
            with sqlite3.connect(self.config.state_directory / 'client.sqlite') as db:
                row = db.execute('SELECT response FROM app_commands WHERE id=?', ('command-1',)).fetchone()
                self.assertIsNotNone(row, 'reserve the command before handing it to the native transport')
                self.assertEqual(json.loads(row[0])['status'], 'accepted')
                saved = json.loads(db.execute('SELECT value FROM a2app_contexts').fetchone()[0])
                self.assertEqual(saved['taskState'], 'submitting')
                self.assertEqual(saved['pendingRequest']['idempotencyKey'], 'command-1')
            raise Crash()
        self.submit = crash
        with self.assertRaises(Crash):
            app.invoke(self.command())
        app.close()
        reopened = self.app()
        replay = reopened.invoke(self.command())
        self.assertEqual(replay['error']['code'], 'ACTION_OUTCOME_UNKNOWN')
        self.assertTrue(replay['replayed'])
        self.assertEqual(len(self.messages), 2)

    def test_terminal_task_saved_before_receipt_finalization_recovers_after_process_crash(self):
        for terminal in ('completed', 'failed'):
            with self.subTest(terminal=terminal):
                from config import private_directory
                self.config.state_directory = private_directory(self.root / terminal)
                app = self.app()
                self.initialize(app)
                request, context = self.command(), app.session_context()
                self.submit = lambda command, scope: (200, {'result': self.task(
                    command, scope, identifier='process-task', state=terminal)})
                save = app._save_context
                def save_then_crash(value):
                    save(value)
                    if value.get('taskId') == 'process-task' and value.get('taskState') == terminal:
                        raise SystemExit('process ended after saving terminal task but before its receipt')
                with patch.object(app, '_save_context', side_effect=save_then_crash), self.assertRaises(SystemExit):
                    app.invoke(request)
                app.close()
                reopened = self.app()
                saved = reopened._context()
                self.assertEqual(saved['taskState'], terminal)
                self.assertIn('pendingRequest', saved)
                receipt = json.loads(reopened.db.execute(
                    'SELECT response FROM app_commands WHERE id=?', ('command-1',)).fetchone()[0])
                self.assertEqual(receipt['status'], 'accepted')
                self.poll = lambda _packet: (200, {'result': self.task(
                    request, context, identifier='process-task', state=terminal)})
                value = reopened.invoke(request | {'requestId': 'retry-after-crash'})
                self.assertEqual(value['status'], 'ok')
                self.assertTrue(value['replayed'])
                self.assertNotIn('pendingRequest', reopened._context())
                self.assertEqual(len([message for message in self.messages if message['contextId'] == context
                    and message['parts'][0]['data']['actionId'] == 'start']), 1)

    def test_unfinalized_terminal_task_still_fences_new_actions_when_recovery_poll_fails(self):
        from config import private_directory
        for terminal in ('completed', 'failed'):
            for failure in ('timeout', 'mismatch'):
                with self.subTest(terminal=terminal, failure=failure):
                    self.config.state_directory = private_directory(self.root / (terminal + '-' + failure))
                    app = self.app()
                    self.initialize(app)
                    request, context = self.command(), app.session_context()
                    self.submit = lambda command, scope: (200, {'result': self.task(
                        command, scope, identifier='process-task', state=terminal)})
                    save = app._save_context
                    def save_then_crash(value):
                        save(value)
                        if value.get('taskId') == 'process-task' and value.get('taskState') == terminal:
                            raise SystemExit('receipt not finalized')
                    with patch.object(app, '_save_context', side_effect=save_then_crash), self.assertRaises(SystemExit):
                        app.invoke(request)
                    app.close()
                    reopened = self.app()
                    def unavailable(_packet):
                        if failure == 'timeout':
                            raise ValueError('transient poll timeout')
                        return 200, {'result': self.task(request, context, identifier='unrelated-task')}
                    self.poll = unavailable
                    self.assertEqual(reopened.invoke(self.request())['status'], 'ok')
                    self.assertIn('interruptId', reopened._context(), 'a successful read can supply a pause receipt')
                    count = len(self.messages)
                    for next_request in (self.request('report', idempotencyKey='new-report'),
                            self.command('new-process')):
                        value = reopened.invoke(next_request)
                        self.assertEqual(value['status'], 'error', 'pending receipt must fence new actions')
                        self.assertEqual(value['error']['code'], 'PROCESS_BUSY')
                    self.assertEqual(len(self.messages), count)
                    self.assertEqual(reopened._context()['pendingRequest'], request)
                    self.assertEqual(reopened.db.execute('SELECT COUNT(*) FROM app_commands').fetchone()[0], 1)
                    self.poll = lambda _packet: (200, {'result': self.task(
                        request, context, identifier='process-task', state=terminal)})
                    self.assertEqual(reopened.invoke(request)['status'], 'ok')
                    self.assertNotIn('pendingRequest', reopened._context())
                    self.assertEqual(reopened.invoke(self.request('report', idempotencyKey='new-report'))['status'], 'ok')

    def test_missing_and_terminal_unusable_tasks_do_not_wedge_discovery_or_status_after_restart(self):
        for failure in ('missing', 'empty', 'invalid', 'invalid-status'):
            with self.subTest(failure=failure):
                if failure != 'missing':
                    self.config.values['stateDirectory'] = str(self.root / failure)
                    from config import private_directory
                    self.config.state_directory = private_directory(self.root / failure)
                app = self.app()
                self.start_pending(app)
                def poll(_packet):
                    if failure == 'missing':
                        return 200, {'error': {'code': -32001, 'message': 'Authorization: private-test-token'}}
                    task = self.task(self.pending, self.context, identifier='process-task', parts=False)
                    if failure == 'invalid':
                        task['artifacts'] = [{'parts': [{'kind': 'text', 'text': 'not an A2App result'}]}]
                    elif failure == 'invalid-status':
                        task['status'] = None
                    return 200, {'result': task}
                self.poll = poll
                app.close()
                app = self.app()
                value = app.invoke(self.request('describe', componentId='@app'))
                self.assertEqual(value['status'], 'ok')
                self.assertEqual(value['telemetry']['pendingActionError']['code'], 'ACTION_OUTCOME_UNKNOWN')
                self.assertNotIn('private-test-token', json.dumps(value))
                saved = app._context()
                self.assertNotIn('pendingRequest', saved)
                self.assertNotIn('taskId', saved)
                self.assertNotIn(saved.get('taskState'), {'working', 'submitted', 'submitting'})
                app.close()
                app = self.app()
                count = len(self.polls)
                self.assertEqual(app.invoke(self.request())['status'], 'ok')
                self.assertEqual(len(self.polls), count, 'do not poll a definitively missing task forever')
                retry = app.invoke(self.pending)
                self.assertEqual(retry['error']['code'], 'ACTION_OUTCOME_UNKNOWN')
                self.assertTrue(retry['replayed'])

    def test_transient_and_unrelated_polls_keep_mutations_blocked_but_allow_reads_and_later_recovery(self):
        for failure in ('timeout', 'wrong-id', 'wrong-context'):
            with self.subTest(failure=failure):
                from config import private_directory
                self.config.state_directory = private_directory(self.root / failure)
                app = self.app()
                self.start_pending(app)
                def poll(_packet):
                    if failure == 'timeout':
                        raise ValueError('poll timed out')
                    task = self.task(self.pending, self.context, identifier='process-task')
                    task['id' if failure == 'wrong-id' else 'contextId'] = 'unrelated'
                    return 200, {'result': task}
                self.poll = poll
                self.assertEqual(app.invoke(self.request('describe', componentId='@app'))['status'], 'ok')
                self.assertEqual(app._context()['taskId'], 'process-task')
                self.assertEqual(app.invoke(self.command('next-command'))['error']['code'], 'PROCESS_BUSY')
                self.poll = lambda _packet: (200, {'result': self.task(
                    self.pending, self.context, identifier='process-task')})
                self.assertEqual(app.invoke(self.pending)['status'], 'ok')
                self.assertNotIn('pendingRequest', app._context())
                self.assertNotIn('pendingActionError', app._context())
                self.assertEqual(len([message for message in self.messages
                    if message['contextId'] == self.context and message['parts'][0]['data']['actionId'] == 'start']), 1)

    def test_independent_artifacts_need_no_checkpoint_but_keep_durable_submission_and_replay(self):
        from config import private_directory
        for asynchronous in (False, True):
            with self.subTest(asynchronous=asynchronous):
                self.config.state_directory = private_directory(self.root / str(asynchronous))
                app = self.app()
                request = self.request('report', idempotencyKey='report-1')
                def artifact(request, context, *, working=False):
                    task = self.task(request, context, identifier='report-task',
                        state='working' if working else 'completed', parts=not working)
                    if not working:
                        value = task['artifacts'][0]['parts'][0]['data']
                        value['result'] = {'markdown': '# Independent report\n'}
                        value.pop('process', None)
                        value['telemetry'] = {}
                    return task
                self.submit = lambda request, context: (200, {'result': artifact(
                    request, context, working=asynchronous)})
                value = app.invoke(request)
                context = app.session_context()
                part = self.messages[-1]['parts'][0]
                self.assertNotIn('process', part['data'])
                self.assertNotIn('interruptId', part.get('metadata', {}).get(PROTOCOL, {}))
                self.assertEqual(value['status'], 'accepted' if asynchronous else 'ok')
                count = len(self.messages)
                self.poll = lambda _packet: (200, {'result': artifact(request, context)})
                app.close()
                app = self.app()
                value = app.invoke(request | {'requestId': 'report-retry'})
                self.assertEqual(value['status'], 'ok')
                self.assertEqual(value['result']['markdown'], '# Independent report\n')
                self.assertTrue(value['replayed'])
                self.assertEqual(len(self.messages), count, 'replaying an artifact must not regenerate it')


if __name__ == '__main__':
    unittest.main()
