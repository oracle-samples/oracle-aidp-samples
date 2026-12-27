"""Offline boundary and HTTP tests; no OCI credentials or cloud calls."""
from copy import deepcopy
from contextlib import redirect_stdout
from concurrent.futures import ThreadPoolExecutor
from http.cookiejar import CookieJar
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import HTTPCookieProcessor, ProxyHandler, Request, build_opener

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from a2app_gateway import A2AppApplication
from a2app_protocol import APP_MIME, A2UI_MIME, CATALOG, PROTOCOL, public_definition, response
from config import load_configuration
from client import local_sender, main as client_main
from oci_transport import OciTransport
from server import make_server


def definition():
    action = lambda effect: {'label': effect, 'handler': 'handle', 'effect': effect,
        'inputSchema': {'type': 'object', 'properties': {}, 'additionalProperties': False}}
    return {'protocol': PROTOCOL, 'protocolVersion': 1, 'catalogId': CATALOG, 'components': [
        {'id': 'tasks', 'label': 'Tasks', 'contract': 'contracts/tasks.md',
         'actions': {'display': action('read'), 'status': action('read'), 'start': action('process'),
             'report': action('artifact')}}]}


class ClientTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        (self.root / 'definition.json').write_text(json.dumps(definition()))
        self.values = {'endpoint': 'https://gateway.aidp.region.oraclecloud.com/agentendpoint/test-agent/a2a',
            'agentKey': 'test-agent', 'workspaceKey': 'test-workspace', 'runtimeRevision': 'revision-one',
            'definitionFile': 'definition.json', 'stateDirectory': 'state', 'ociProfile': 'DEFAULT', 'region': 'test-region'}

    def config(self, **changes):
        path = self.root / 'config.json'
        path.write_text(json.dumps(self.values | changes))
        return load_configuration(path)

    def request(self, component='@app', action='describe', **extra):
        return {'protocol': PROTOCOL, 'protocolVersion': 1, 'type': 'command',
            'requestId': 'request-1', 'channel': 'cli', 'componentId': component, 'actionId': action,
            'arguments': {}, 'definitionRevision': 'revision-one', **extra}

    def test_display_timezone_preserves_saved_binding_and_rejects_invalid_zones(self):
        original = self.config()
        zoned = self.config(displayTimeZone='America/Chicago')
        self.assertEqual(zoned.values['displayTimeZone'], 'America/Chicago')
        self.assertEqual(original.binding, zoned.binding)
        self.assertEqual(original.fingerprint, zoned.fingerprint)
        for zone in ('', 'Unknown/Timezone', '../UTC', None, 123):
            with self.subTest(zone=zone), self.assertRaisesRegex(ValueError, 'displayTimeZone'):
                self.config(displayTimeZone=zone)

    def test_local_config_exposes_only_the_selected_display_timezone(self):
        config = self.config(displayTimeZone='America/Chicago')
        class App:
            app_id = 'test-agent'
            def session_context(self):
                return 'context-one'
            def invoke(self, _body):
                raise AssertionError('A display preference must not invoke the native agent')
        server = make_server(config, application=App())
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        browser = build_opener(ProxyHandler({}), HTTPCookieProcessor(CookieJar()))
        with browser.open(server.client_url) as result:
            result.read()
        with browser.open(server.client_url + '/api/config') as result:
            value = json.load(result)
        self.assertEqual(value['displayTimeZone'], 'America/Chicago')
        self.assertEqual(set(value), {'agentKey', 'catalogId', 'title', 'contextId', 'displayTimeZone'})

    def test_configuration_is_explicit_and_endpoint_is_constrained(self):
        self.assertEqual(self.config().values['authType'], 'security_token')
        for endpoint in ('http://example.test/a2a', 'https://evil.example/a2a',
                self.values['endpoint'] + '?token=secret', 'https://user:password@gateway.aidp.region.oraclecloud.com/a2a'):
            with self.subTest(endpoint=endpoint), self.assertRaises(ValueError):
                self.config(endpoint=endpoint)
        custom = 'https://gateway.sovereign.example/a2a'
        self.assertEqual(self.config(endpoint=custom, expectedHostname='gateway.sovereign.example').endpoint, custom)

    def test_transport_only_signs_the_configured_endpoint_and_hides_cli_diagnostics(self):
        config = self.config()
        calls = []
        def run(command, **_kwargs):
            calls.append(command)
            return subprocess.CompletedProcess(command, 0, json.dumps({'status': '200 OK', 'data': {'ok': True}}).encode(), b'')
        transport = OciTransport(config, run=run)
        packet = {'jsonrpc': '2.0', 'method': 'tasks/get', 'params': {'id': 'task-1'}}
        self.assertEqual(transport('POST', config.endpoint, packet), (200, {'ok': True}))
        self.assertIn('--request-body', calls[0])
        self.assertIn('--no-retry', calls[0])
        self.assertNotIn('--max-retries', calls[0])
        with self.assertRaises(ValueError):
            transport('POST', 'https://another.oraclecloud.com/a2a', packet)
        with self.assertRaises(ValueError):
            transport('POST', config.endpoint, packet | {'method': 'unknown/mutation'})
        def fail(command, **_kwargs):
            return subprocess.CompletedProcess(command, 1, b'', b'Authorization: private-test-value')
        with self.assertRaisesRegex(ValueError, 'OCI CLI agent request failed') as error:
            OciTransport(config, run=fail)('POST', config.endpoint, packet)
        self.assertNotIn('private-test-value', str(error.exception))

    def test_read_transport_retries_only_timeouts_with_the_identical_packet(self):
        config = self.config()
        packet = {'jsonrpc': '2.0', 'id': 'rpc-1', 'method': 'message/send', 'params': {
            'configuration': {'blocking': False}, 'message': {'messageId': 'message-1', 'parts': []}}}
        for failure in ('subprocess', 'cli'):
            with self.subTest(failure=failure):
                calls = []
                def run(command, **kwargs):
                    request = Path(command[command.index('--request-body') + 1].removeprefix('file://'))
                    calls.append((list(command), request.read_bytes(), kwargs['timeout']))
                    if len(calls) == 1:
                        if failure == 'subprocess':
                            raise subprocess.TimeoutExpired(command, kwargs['timeout'])
                        return subprocess.CompletedProcess(command, 1, b'', b'ReadTimeout: Read timed out.')
                    return subprocess.CompletedProcess(command, 0,
                        json.dumps({'status': '200 OK', 'data': {'ok': True}}).encode(), b'')
                transport = OciTransport(config, run=run, read_timeout=20, timeout_retries=1)
                self.assertEqual(transport('POST', config.endpoint, packet), (200, {'ok': True}))
                self.assertEqual(len(calls), 2)
                self.assertEqual(calls[0], calls[1])
                self.assertEqual(json.loads(calls[0][1]), packet)
                self.assertEqual(calls[0][0][calls[0][0].index('--read-timeout') + 1], '20')
                self.assertEqual(calls[0][2], 40)

    def test_transport_retry_limit_and_no_retry_for_auth_permanent_or_default_calls(self):
        config = self.config()
        packet = {'jsonrpc': '2.0', 'method': 'tasks/get', 'params': {'id': 'task-1'}}
        cases = [('timeout', {'read_timeout': 20, 'timeout_retries': 1}, 2, 'timed out'),
                 ('auth', {'read_timeout': 20, 'timeout_retries': 1}, 1, 'authentication'),
                 ('permanent', {'read_timeout': 20, 'timeout_retries': 1}, 1, 'CLI agent request failed'),
                 ('timeout', {}, 1, 'timed out')]
        for failure, settings, expected_calls, message in cases:
            with self.subTest(failure=failure, settings=settings):
                calls = []
                def run(command, **kwargs):
                    calls.append(kwargs['timeout'])
                    if failure == 'timeout':
                        raise subprocess.TimeoutExpired(command, kwargs['timeout'])
                    diagnostic = (b'NotAuthenticated: security token expired; ReadTimeout' if failure == 'auth'
                                  else b'HTTP 400: invalid request; Authorization: private-test-value')
                    return subprocess.CompletedProcess(command, 1, b'', diagnostic)
                with self.assertRaisesRegex(ValueError, message) as error:
                    OciTransport(config, run=run, **settings)('POST', config.endpoint, packet)
                self.assertEqual(len(calls), expected_calls)
                self.assertTrue(all(bound == (40 if settings else 200) for bound in calls))
                self.assertNotIn('private-test-value', str(error.exception))

    def test_gateway_keeps_process_submission_separate_from_retryable_reads_and_task_polls(self):
        config = self.config()
        process_calls, read_calls = [], []
        context_id = []
        def task(identifier, state, request=None):
            parts = []
            if request is not None:
                value = response(request, config.revision, result={'count': 2},
                    telemetry={'pendingInterruptId': 'a' * 32})
                parts = [{'kind': 'data', 'data': value, 'metadata': {'mimeType': APP_MIME}}]
            return {'kind': 'task', 'id': identifier, 'contextId': context_id[0],
                'status': {'state': state}, 'artifacts': [{'parts': parts}] if parts else []}
        def process_call(_method, _url, packet, **_kwargs):
            process_calls.append(packet)
            return 200, {'result': task('process-task', 'working')}
        def read_call(_method, _url, packet, **_kwargs):
            read_calls.append(packet)
            if packet['method'] == 'tasks/get':
                return 200, {'result': task('process-task', 'working')}
            message = packet['params']['message']
            context_id[:] = [message['contextId']]
            return 200, {'result': task('read-task', 'completed', message['parts'][0]['data'])}
        with patch('a2app_gateway.OciTransport', side_effect=[process_call, read_call]) as factory:
            app = A2AppApplication(config)
        self.addCleanup(app.close)
        self.assertEqual(factory.call_args_list[0].kwargs, {})
        self.assertEqual(factory.call_args_list[1].kwargs, {'read_timeout': 20, 'timeout_retries': 1})
        app.invoke(self.request('tasks', 'display'))
        question = {'protocol': PROTOCOL, 'protocolVersion': 1, 'type': 'chat', 'channel': 'ui',
            'requestId': 'chat-1', 'text': 'Read saved state',
            'context': {'componentId': 'tasks', 'runId': 'run-1', 'view': {'productId': 18, 'month': '2025-01'}}}
        app.invoke(question)
        chat_part = read_calls[1]['params']['message']['parts'][0]
        self.assertEqual(chat_part['data'], question)
        self.assertNotIn('interruptId', chat_part['metadata'].get(PROTOCOL, {}))
        for view in ({'productId': [18]}, {'month': 'x' * 257}, {'price': float('nan')}):
            invalid = app.invoke(question | {'context': question['context'] | {'view': view}})
            self.assertEqual(invalid['error']['code'], 'INVALID_REQUEST')
        self.assertEqual(app.invoke(self.request('tasks', 'start', idempotencyKey='process-001',
            process={'runId': 'run-1', 'expectedStateVersion': 1}))['status'], 'accepted')
        app.invoke(self.request('tasks', 'status'))
        self.assertEqual(len(process_calls), 1)
        self.assertEqual(process_calls[0]['method'], 'message/send')
        self.assertFalse(process_calls[0]['params']['configuration']['blocking'])
        self.assertEqual([packet['method'] for packet in read_calls],
            ['message/send', 'message/send', 'tasks/get', 'message/send'])

    def test_cli_rejects_a_running_gateway_for_another_revision(self):
        config = self.config()
        for name, value in [('api-token', 'private-test-token'), ('server.json', json.dumps({
                'url': 'http://127.0.0.1:1', 'pid': 1, 'bindingFingerprint': config.fingerprint}))]:
            path = config.state_directory / name
            path.write_text(value)
            path.chmod(0o600)
        self.assertTrue(callable(local_sender(config)))
        with self.assertRaisesRegex(ValueError, 'different agent binding or revision'):
            local_sender(self.config(runtimeRevision='revision-two'))

    def test_artifact_uses_native_pause_busy_guards_and_terminal_command_receipts(self):
        for terminal in ('ok', 'error'):
            with self.subTest(terminal=terminal):
                config = self.config(stateDirectory='artifact-' + terminal)
                context_id, commands, reads, pending = [], [], [], {}
                ready = [False]
                def task(identifier, state, request=None, *, report=False):
                    parts = []
                    if request is not None:
                        value = response(request, config.revision,
                            status=terminal if report else 'ok',
                            result={'markdown': '# Native report\n'} if report and terminal == 'ok' else {'count': 2},
                            process={'runId': 'run-1', 'stateVersion': 3 if report else 2, 'phase': 'complete'},
                            telemetry={'pendingInterruptId': 'b' * 32 if report else 'a' * 32})
                        if report and terminal == 'error':
                            value['error'] = {'code': 'REPORT_FAILED', 'message': 'Report failed', 'suggestions': []}
                        parts = [{'kind': 'data', 'data': value, 'metadata': {'mimeType': APP_MIME}}]
                    return {'kind': 'task', 'id': identifier, 'contextId': context_id[0],
                        'status': {'state': state}, 'artifacts': [{'parts': parts}] if parts else []}
                def command_call(_method, _url, packet, **_kwargs):
                    commands.append(deepcopy(packet))
                    part = packet['params']['message']['parts'][0]
                    self.assertEqual(part['data']['actionId'], 'report')
                    self.assertEqual(part['metadata']['aidp.a2app']['interruptId'], 'a' * 32)
                    pending['request'] = part['data']
                    return 200, {'result': task('report-task', 'working')}
                def read_call(_method, _url, packet, **_kwargs):
                    reads.append(deepcopy(packet))
                    if packet['method'] == 'tasks/get':
                        self.assertEqual(packet['params']['id'], 'report-task')
                        return 200, {'result': task('report-task', 'completed', pending['request'], report=True)
                            if ready[0] else task('report-task', 'working')}
                    message = packet['params']['message']
                    context_id[:] = [message['contextId']]
                    request = message['parts'][0]['data']
                    self.assertNotEqual(request['actionId'], 'report', 'Artifacts must not use retryable read transport')
                    return 200, {'result': task('read-task', 'completed', request)}
                with patch('a2app_gateway.OciTransport', side_effect=[command_call, read_call]):
                    app = A2AppApplication(config)
                self.addCleanup(app.close)
                report = self.request('tasks', 'report', idempotencyKey='report-001',
                    process={'runId': 'run-1', 'expectedStateVersion': 2})
                with self.assertRaisesRegex(ValueError, 'pause receipt'):
                    app.invoke(report)
                self.assertEqual(commands, [])
                app.invoke(self.request(action='initialize'))
                self.assertEqual(app.invoke(report)['status'], 'accepted')
                for action in ('report', 'start'):
                    blocked = app.invoke(self.request('tasks', action, idempotencyKey='blocked-' + action,
                        process={'runId': 'run-1', 'expectedStateVersion': 2}))
                    self.assertEqual(blocked['error']['code'], 'PROCESS_BUSY')
                self.assertEqual(len(commands), 1)
                ready[0] = True
                self.assertEqual(app.invoke(report | {'requestId': 'report-poll'})['status'], terminal)
                before_replay = len(commands) + len(reads)
                final = app.invoke(report | {'requestId': 'report-retry'})
                self.assertEqual(final['status'], terminal)
                self.assertTrue(final['replayed'])
                self.assertEqual(len(commands) + len(reads), before_replay)
                if terminal == 'ok':
                    self.assertEqual(final['result']['markdown'], '# Native report\n')
                else:
                    self.assertEqual(final['error']['code'], 'REPORT_FAILED')
                changed = app.invoke(report | {'process': {'runId': 'run-1', 'expectedStateVersion': 3}})
                self.assertEqual(changed['error']['code'], 'IDEMPOTENCY_CONFLICT')
                self.assertEqual(app.invoke(self.request('tasks', 'display'))['status'], 'ok',
                    'An error delivered by its original receipt must not poison the next read')

    def test_cli_read_does_not_require_process_state(self):
        sent = []
        def send(packet):
            sent.append(packet)
            result = {'status': 'ok', 'definitionRevision': 'revision-one'}
            if packet['actionId'] == 'describe':
                result['result'] = {'definition': public_definition(definition())}
            return result
        with patch('client.load_configuration'), patch('client.local_sender', return_value=send), redirect_stdout(io.StringIO()):
            client_main(['--config', 'unused.json', 'invoke', 'tasks', 'display'])
        self.assertEqual(sent[-1]['actionId'], 'display')
        self.assertNotIn('process', sent[-1])
        with patch('client.load_configuration'), patch('client.local_sender', return_value=send):
            with self.assertRaisesRegex(ValueError, 'requires process state'):
                client_main(['--config', 'unused.json', 'invoke', 'tasks', 'start'])
        self.assertEqual(sent[-1]['actionId'], 'initialize')

    def test_cli_wait_replays_original_artifact_identity_and_saves_its_terminal_markdown(self):
        sent = []
        def send(packet):
            sent.append(deepcopy(packet))
            if packet['actionId'] == 'describe':
                return {'status': 'ok', 'definitionRevision': 'revision-one',
                    'result': {'definition': public_definition(definition())}}
            if packet['actionId'] == 'initialize':
                return {'status': 'ok', 'process': {'runId': 'run-one', 'stateVersion': 2}}
            self.assertEqual(packet['actionId'], 'report', 'Status must not replace the artifact result')
            return {'status': 'accepted'} if len(sent) == 3 else {
                'status': 'ok', 'result': {'markdown': '# Terminal artifact\n'}}
        destination = self.root / 'recommendations.md'
        with patch('client.load_configuration'), patch('client.local_sender', return_value=send), \
                patch('client.time.sleep'), redirect_stdout(io.StringIO()):
            client_main(['--config', 'unused.json', 'invoke', 'tasks', 'report',
                '--wait', '--output', str(destination)])
        self.assertEqual(sent[2], sent[3])
        self.assertEqual(destination.read_text(), '# Terminal artifact\n')

    def test_cli_preserves_an_explicit_expected_version(self):
        sent = []
        def send(packet):
            sent.append(packet)
            result = {'status': 'ok', 'definitionRevision': 'revision-one'}
            if packet['actionId'] == 'describe':
                result['result'] = {'definition': public_definition(definition())}
            elif packet['actionId'] == 'initialize':
                result['process'] = {'runId': 'run-one', 'stateVersion': 2}
            return result
        with patch('client.load_configuration'), patch('client.local_sender', return_value=send), redirect_stdout(io.StringIO()):
            client_main(['--config', 'unused.json', 'invoke', 'tasks', 'start', '--expected-version', '0'])
        self.assertEqual(sent[-1]['process'], {'runId': 'run-one', 'expectedStateVersion': 0})

    def test_native_parts_idempotency_recovery_and_no_business_state_in_gateway(self):
        config = self.config()
        calls, pending = [], {}
        def task(request, context_id, state='completed'):
            result = response(request, config.revision,
                result={'definition': public_definition(config.definition)} if request['actionId'] == 'describe' else {'count': 2},
                process={'runId': 'run-1', 'stateVersion': 2, 'phase': 'ready'},
                telemetry={'modelCalls': 0, 'pendingInterruptId': 'a' * 32})
            return {'kind': 'task', 'id': 'task-1', 'contextId': context_id, 'status': {'state': state},
                'artifacts': [] if state == 'working' else [{'parts': [{'kind': 'data', 'data': result,
                    'metadata': {'mimeType': APP_MIME}}]}]}
        def send(_method, _url, packet, **_kwargs):
            calls.append(deepcopy(packet))
            if packet['method'] == 'tasks/get':
                return 200, {'result': task(pending['request'], pending['context'])}
            message = packet['params']['message']
            part = message['parts'][0]
            self.assertEqual(part['kind'], 'data')
            request = part['data']
            self.assertNotIn('state', request)
            if request['actionId'] == 'start':
                self.assertEqual(part['metadata']['aidp.a2app']['interruptId'], 'a' * 32)
                pending.update(request=request, context=message['contextId'])
                return 200, {'result': task(request, message['contextId'], 'working')}
            return 200, {'result': task(request, message['contextId'])}
        app = A2AppApplication(config, call=send)
        self.addCleanup(app.close)
        self.assertEqual(app.invoke(self.request())['status'], 'ok')
        start = self.request('tasks', 'start', idempotencyKey='command-001',
            process={'runId': 'run-1', 'expectedStateVersion': 2})
        self.assertEqual(app.invoke(start)['status'], 'accepted')
        count = len(calls)
        replay = app.invoke(start | {'requestId': 'retry-1'})
        self.assertTrue(replay['replayed'])
        self.assertEqual(replay['status'], 'ok')
        self.assertEqual(len(calls), count + 1)
        self.assertEqual(calls[-1]['method'], 'tasks/get')
        done = app.invoke(self.request('tasks', 'status', requestId='status-1'))
        self.assertEqual(done['status'], 'ok')
        self.assertEqual(calls[-2]['method'], 'tasks/get')
        tables = {row[0] for row in app.db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        self.assertNotIn('app_state', tables)
        other = self.config(runtimeRevision='different-revision')
        with self.assertRaisesRegex(ValueError, 'another agent, revision'):
            A2AppApplication(other, call=send)

    def test_nonblocking_read_polls_failed_matching_output_without_replacing_process_task(self):
        config = self.config()
        process_request = self.request('tasks', 'start', idempotencyKey='command-001',
            process={'runId': 'run-1', 'expectedStateVersion': 2})
        context = {'contextId': 'context-1', 'taskId': 'process-task', 'taskState': 'working',
            'pendingRequest': process_request}
        request = self.request('tasks', 'status', requestId='status-1')
        polls = []
        view = {'surfaceUpdate': {'surfaceId': 'tasks', 'components': []}}
        def task(task_id, state, parts=None):
            return {'kind': 'task', 'id': task_id, 'contextId': context['contextId'],
                'status': {'state': state}, 'artifacts': [{'parts': parts}] if parts else []}
        def send(_method, _url, packet, **kwargs):
            if packet['method'] == 'message/send':
                if packet['params']['configuration']['blocking']:
                    raise AssertionError('Blocking message/send would hang')
                self.assertEqual(packet['params']['message']['parts'][0]['data'], request)
                return 200, {'result': task('read-task', 'submitted')}
            self.assertEqual(kwargs['headers'], {'x-aidp-a2a-interrupts': 'true'})
            polls.append(packet['params']['id'])
            if polls[-1] == 'process-task':
                return 200, {'result': task('process-task', 'working')}
            if polls.count('read-task') == 1:
                return 200, {'result': task('read-task', 'working')}
            value = response(request, config.revision, result={'count': 2})
            return 200, {'result': task('read-task', 'failed', [
                {'kind': 'data', 'data': value, 'metadata': {'mimeType': APP_MIME}},
                {'kind': 'data', 'data': view, 'metadata': {'mimeType': A2UI_MIME}}])}
        app = A2AppApplication(config, call=send)
        self.addCleanup(app.close)
        app._save_context(context)
        with patch('a2app_gateway.time.sleep'):
            value = app.invoke(request)
        self.assertEqual(value['result'], {'count': 2})
        self.assertIn('task failure', value['telemetry']['taskFinalizationWarning'])
        self.assertEqual(value['presentation']['a2ui'], [view])
        self.assertEqual(polls, ['process-task', 'read-task', 'read-task'])
        self.assertEqual(app._context(), context)

    def test_read_poll_rejects_an_unrelated_task_or_context(self):
        config = self.config()
        for changed in ({'id': 'another-task'}, {'contextId': 'another-context'}):
            with self.subTest(changed=changed):
                def send(_method, _url, packet, **_kwargs):
                    if packet['method'] == 'message/send':
                        self.assertFalse(packet['params']['configuration']['blocking'])
                        context_id = packet['params']['message']['contextId']
                        send.task = {'kind': 'task', 'id': 'read-task', 'contextId': context_id,
                            'status': {'state': 'submitted'}}
                        return 200, {'result': send.task}
                    return 200, {'result': send.task | changed | {'status': {'state': 'completed'}}}
                app = A2AppApplication(config, call=send)
                try:
                    with patch('a2app_gateway.time.sleep'), self.assertRaisesRegex(ValueError, 'unrelated.*read task'):
                        app.invoke(self.request())
                finally:
                    app.close()

    def test_read_polling_has_a_monotonic_budget_and_bounded_delays(self):
        config = self.config()
        clock, delays, polls = [0.0], [], []
        task = {'kind': 'task', 'id': 'read-task', 'contextId': 'context-1', 'status': {'state': 'working'}}
        def sleep(delay):
            delays.append(delay)
            clock[0] += delay
        def send(_method, _url, packet, **_kwargs):
            polls.append(packet['params']['id'])
            clock[0] += 50
            return 200, {'result': task}
        app = A2AppApplication(config, call=send)
        self.addCleanup(app.close)
        with patch('a2app_gateway.time.monotonic', side_effect=lambda: clock[0]), \
                patch('a2app_gateway.time.sleep', side_effect=sleep), \
                self.assertRaisesRegex(ValueError, 'read task timed out after 180 seconds'):
            app._wait_for_read_task(task, {'contextId': 'context-1'})
        self.assertEqual(polls, ['read-task'] * 4)
        self.assertEqual(delays[0], 0.2)
        self.assertTrue(all(0 < delay <= 1 for delay in delays))

    def test_text_result_is_not_silently_treated_as_structured_a2app(self):
        config = self.config()
        def send(_method, _url, packet, **_kwargs):
            context = packet['params']['message']['contextId']
            return 200, {'result': {'kind': 'task', 'id': 'task-1', 'contextId': context,
                'status': {'state': 'completed'}, 'artifacts': [{'parts': [{'kind': 'text', 'text': '{}'}]}]}}
        app = A2AppApplication(config, call=send)
        self.addCleanup(app.close)
        with self.assertRaisesRegex(ValueError, 'DataPart'):
            app.invoke(self.request())

    def session_app(self, before_reply=None):
        config, calls = self.config(), []
        def send(_method, _url, packet, **_kwargs):
            calls.append(deepcopy(packet))
            if before_reply:
                before_reply()
            message = packet['params']['message']
            value = response(message['parts'][0]['data'], config.revision,
                result={'context': message['contextId']})
            return 200, {'result': {'kind': 'task', 'id': 'task-1', 'contextId': message['contextId'],
                'status': {'state': 'completed'}, 'artifacts': [{'parts': [
                    {'kind': 'data', 'data': value, 'metadata': {'mimeType': APP_MIME}}]}]}}
        app = A2AppApplication(config, call=send)
        self.addCleanup(app.close)
        return config, app, calls

    def test_new_session_keeps_prepared_data_and_native_history_but_forgets_local_receipts(self):
        config, app, calls = self.session_app()
        prepared = self.root / 'prepared-evidence.json'
        prepared.write_bytes(b'{"sourceEvidence":"unchanged"}')
        old_context = app.session_context()
        request = self.request('tasks', 'display', idempotencyKey='reused-key')
        old = app.invoke(request, context_id=old_context)
        self.assertEqual(len(calls), 1)
        app._save_context({'contextId': old_context, 'taskId': 'old-task',
            'taskState': 'working', 'interruptId': 'a' * 32, 'pendingRequest': request})
        app.db.execute('INSERT INTO app_commands VALUES (?,?,?,?,?)',
            (app.app_id, 'other-revision', 'other-key', '{}', '{}'))
        app.db.commit()
        fresh = app.new_session(old_context)
        self.assertNotEqual(fresh, old_context)
        self.assertEqual(app._context(), {'contextId': fresh})
        self.assertEqual(len(calls), 1, 'session switching must not contact or delete native history')
        self.assertEqual(prepared.read_bytes(), b'{"sourceEvidence":"unchanged"}')
        self.assertEqual(app.db.execute('SELECT revision FROM app_commands').fetchall(), [('other-revision',)])
        with self.assertRaisesRegex(ValueError, 'session has changed'):
            app.invoke(request, context_id=old_context)
        with self.assertRaisesRegex(ValueError, 'session has changed'):
            app.new_session(old_context)
        self.assertEqual(len(calls), 1, 'stale clients must fail before sending a native request')
        new = app.invoke(request, context_id=fresh)
        self.assertEqual(len(calls), 2)
        self.assertNotEqual(old['result'], new['result'])
        self.assertNotIn('replayed', new)
        self.assertEqual(calls[-1]['params']['message']['contextId'], fresh)
        self.assertNotIn('taskId', calls[-1]['params'])
        app.close()
        reopened = A2AppApplication(config, call=lambda *a, **kw: self.fail('unexpected cloud call'))
        self.addCleanup(reopened.close)
        self.assertEqual(reopened.session_context(), fresh)
        self.assertTrue(reopened.invoke(request, context_id=fresh)['replayed'])

    def test_new_session_waits_for_local_request_and_its_late_result_cannot_restore_old_context(self):
        entered, release = threading.Event(), threading.Event()
        def before_reply():
            entered.set()
            if not release.wait(3):
                raise AssertionError('test request did not finish')
        _config, app, _calls = self.session_app(before_reply)
        old_context = app.session_context()
        with ThreadPoolExecutor(max_workers=2) as workers:
            pending = workers.submit(app.invoke, self.request(), context_id=old_context)
            try:
                self.assertTrue(entered.wait(2))
                rotation = workers.submit(app.new_session, old_context)
                with self.assertRaises(TimeoutError):
                    rotation.result(timeout=0.03)
            finally:
                release.set()
            pending.result(timeout=2)
            fresh = rotation.result(timeout=2)
        self.assertEqual(app._context(), {'contextId': fresh})
        self.assertNotEqual(fresh, old_context)

    def test_new_session_http_requires_authorized_same_origin_bounded_json_and_rejects_stale_tabs(self):
        _config, app, calls = self.session_app()
        server = make_server(app.config, application=app)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        browser = build_opener(ProxyHandler({}), HTTPCookieProcessor(CookieJar()))
        direct = build_opener(ProxyHandler({}))
        with browser.open(server.client_url) as result:
            self.assertIn(b'New app session', result.read())
        with browser.open(server.client_url + '/api/config') as result:
            context = json.load(result)['contextId']
        headers = {'Content-Type': 'application/json', 'Origin': server.client_url,
            'X-A2App-Context': context}
        endpoint = server.client_url + '/api/apps/test-agent/session'
        rejected = [(direct, '{}', headers, 403),
            (browser, '{}', headers | {'Origin': 'https://evil.example'}, 403),
            (browser, '{}', {k: v for k, v in headers.items() if k != 'Origin'}, 403),
            (browser, '{"deletePrepared":true}', headers, 400),
            (browser, '[]', headers, 400),
            (browser, 'x' * 65537, headers, 400)]
        for opener, body, supplied, status in rejected:
            with self.subTest(status=status, body=body[:30]), self.assertRaises(HTTPError) as failure:
                opener.open(Request(endpoint, data=body.encode(), headers=supplied))
            self.assertEqual(failure.exception.code, status)
            failure.exception.close()
        self.assertEqual(app.session_context(), context)
        with browser.open(Request(endpoint, data=b'{}', headers=headers)) as result:
            fresh = json.load(result)['contextId']
        self.assertNotEqual(fresh, context)
        with browser.open(server.client_url + '/api/config') as result:
            self.assertEqual(json.load(result)['contextId'], fresh)
        with self.assertRaises(HTTPError) as failure:
            browser.open(Request(server.client_url + '/api/apps/test-agent/a2app',
                data=json.dumps(self.request()).encode(), headers=headers))
        self.assertEqual(failure.exception.code, 400)
        self.assertIn('session has changed', json.load(failure.exception)['error'])
        failure.exception.close()
        self.assertEqual(calls, [])

    def test_same_binding_servers_keep_independent_cookies_in_one_browser(self):
        config = self.config()
        class App:
            app_id = 'test-agent'
            def session_context(self):
                return 'context-one'
            def invoke(self, body):
                return response(body, config.revision, result={'ok': True})
        servers = [make_server(config, application=App()), make_server(config, application=App())]
        for server in servers:
            threading.Thread(target=server.serve_forever, daemon=True).start()
            self.addCleanup(server.server_close)
            self.addCleanup(server.shutdown)
        jar = CookieJar()
        browser = build_opener(ProxyHandler({}), HTTPCookieProcessor(jar))
        cookies = []
        for server in servers:
            with browser.open(server.client_url + '/explain') as result:
                cookies.append(result.headers['Set-Cookie'].split(';')[0])
                result.read()
        for server in servers:
            request = Request(server.client_url + '/api/apps/test-agent/a2app',
                data=json.dumps(self.request()).encode(),
                headers={'Content-Type': 'application/json', 'Origin': server.client_url})
            with browser.open(request) as result:
                self.assertEqual(json.load(result)['status'], 'ok')
        self.assertEqual(len(jar), 2)
        direct = build_opener(ProxyHandler({}))
        for owner, cookie in enumerate(cookies):
            for target, server in enumerate(servers):
                request = Request(server.client_url + '/api/config', headers={'Cookie': cookie})
                if owner == target:
                    with direct.open(request) as result:
                        self.assertEqual(json.load(result)['agentKey'], 'test-agent')
                else:
                    with self.assertRaises(HTTPError) as failure:
                        direct.open(request)
                    self.assertEqual(failure.exception.code, 403)
                    failure.exception.close()

    def test_loopback_http_cookie_origin_and_host_boundaries(self):
        config = self.config()
        class App:
            app_id = 'test-agent'
            def session_context(self):
                return 'context-one'
            def invoke(self, body):
                return response(body, config.revision, result={'ok': True})
        server = make_server(config, application=App())
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        opener = build_opener(ProxyHandler({}))
        with opener.open(server.client_url) as result:
            cookie = result.headers['Set-Cookie']
            self.assertIn('HttpOnly', cookie)
            self.assertIn('SameSite=Strict', cookie)
            self.assertNotIn(server.client_token.encode(), result.read())
        endpoint = server.client_url + '/api/apps/test-agent/a2app'
        data = json.dumps(self.request()).encode()
        headers = {'Cookie': cookie.split(';')[0], 'Content-Type': 'application/json'}
        with self.assertRaises(HTTPError) as failure:
            opener.open(Request(endpoint, data=data, headers=headers | {'Origin': 'https://evil.example'}))
        self.assertEqual(failure.exception.code, 403)
        failure.exception.close()
        with opener.open(Request(endpoint, data=data, headers=headers | {'Origin': server.client_url})) as result:
            self.assertEqual(json.load(result)['status'], 'ok')
        with self.assertRaises(HTTPError) as failure:
            opener.open(Request(server.client_url + '/api/config', headers={'Host': 'evil.example'}))
        failure.exception.close()
        with opener.open(Request(server.client_url + '/api/config', headers={'Cookie': headers['Cookie']})) as result:
            public = json.load(result)
        self.assertEqual(set(public), {'agentKey', 'catalogId', 'title', 'contextId'})


if __name__ == '__main__':
    unittest.main()
