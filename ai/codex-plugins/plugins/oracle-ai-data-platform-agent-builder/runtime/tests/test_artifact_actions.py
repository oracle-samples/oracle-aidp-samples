"""Independent reports share idempotency rules without requiring a workflow."""
from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from a2app_protocol import CATALOG, PROTOCOL, ProtocolError, parse_request, resolve
from client import main as client_main


def definition():
    def action(effect):
        return {'label': effect, 'handler': effect, 'effect': effect,
            'inputSchema': {'type': 'object', 'properties': {}, 'additionalProperties': False}}
    return {'protocol': PROTOCOL, 'protocolVersion': 1, 'catalogId': CATALOG,
        'components': [{'id': 'dashboard', 'label': 'Dashboard', 'contract': 'contracts/dashboard.md',
            'actions': {'display': action('read'), 'report': action('artifact'), 'start': action('process')}}]}


def request(action='report', **fields):
    return {'protocol': PROTOCOL, 'protocolVersion': 1, 'type': 'command', 'channel': 'cli',
        'requestId': 'request-1', 'definitionRevision': 'revision-1', 'componentId': 'dashboard',
        'actionId': action, 'arguments': {}, 'idempotencyKey': 'report-001', **fields}


class ArtifactActionTests(unittest.TestCase):
    def test_independent_artifact_does_not_require_a_process(self):
        self.assertEqual(resolve(parse_request(request()), definition(), 'revision-1')['effect'], 'artifact')

    def test_process_bound_artifact_still_requires_a_version(self):
        for action in ('report', 'start'):
            with self.subTest(action=action):
                with self.assertRaises(ProtocolError) as error:
                    resolve(parse_request(request(action, process={'runId': 'run-1'})), definition(), 'revision-1')
                self.assertEqual(error.exception.code, 'STALE_STATE')
                value = request(action, process={'runId': 'run-1', 'expectedStateVersion': 2})
                self.assertEqual(resolve(parse_request(value), definition(), 'revision-1')['effect'],
                    'artifact' if action == 'report' else 'process')

    def test_process_action_cannot_be_made_independent_by_omitting_its_reference(self):
        with self.assertRaises(ProtocolError) as error:
            resolve(parse_request(request('start')), definition(), 'revision-1')
        self.assertEqual(error.exception.code, 'STALE_STATE')

    def test_independent_artifact_still_requires_an_idempotency_key(self):
        value = request()
        del value['idempotencyKey']
        with self.assertRaises(ProtocolError) as error:
            resolve(parse_request(value), definition(), 'revision-1')
        self.assertEqual(error.exception.code, 'INVALID_REQUEST')

    def test_cli_exports_independent_artifact_without_inventing_process_state(self):
        sent = []
        def send(packet):
            sent.append(packet)
            if packet['actionId'] == 'describe':
                return {'definitionRevision': 'revision-1', 'result': {'definition': definition()}}
            if packet['actionId'] == 'initialize':
                return {'definitionRevision': 'revision-1', 'status': 'ok'}
            resolve(parse_request(request(**{k: v for k, v in packet.items() if k != 'type'})),
                definition(), 'revision-1')
            return {'status': 'ok', 'result': {'markdown': '# Dashboard report\n'}}
        with tempfile.TemporaryDirectory() as directory:
            report = Path(directory) / 'report.md'
            with patch('client.load_configuration'), patch('client.local_sender', return_value=send), redirect_stdout(io.StringIO()):
                client_main(['--config', 'unused.json', 'invoke', 'dashboard', 'report', '--output', str(report)])
            self.assertEqual(report.read_text(), '# Dashboard report\n')
        self.assertNotIn('process', sent[-1])
        self.assertTrue(sent[-1]['idempotencyKey'])

    def test_cli_keeps_process_actions_blocked_when_initialization_has_no_process(self):
        def send(packet):
            if packet['actionId'] == 'describe':
                return {'definitionRevision': 'revision-1', 'result': {'definition': definition()}}
            if packet['actionId'] == 'initialize':
                return {'definitionRevision': 'revision-1', 'status': 'ok'}
            self.fail('A process action ran without initialized process state')
        with patch('client.load_configuration'), patch('client.local_sender', return_value=send):
            with self.assertRaisesRegex(ValueError, 'requires process state'):
                client_main(['--config', 'unused.json', 'invoke', 'dashboard', 'start'])


if __name__ == '__main__':
    unittest.main()
