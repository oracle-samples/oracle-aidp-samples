"""Versioned preparation plans stay inspectable without widening command inputs."""
from copy import deepcopy
import json
from pathlib import Path
import sys
import tempfile
import threading
import unittest
from urllib.request import ProxyHandler, build_opener

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from a2app_protocol import (CATALOG, PROTOCOL, public_definition, validate_definition,
                           validate_prepared_result, validate_value)
from config import load_configuration
from server import make_server


def definition():
    inputs = {'type': 'object', 'additionalProperties': False,
              'properties': {'month': {'type': 'string', 'maxLength': 7}}}
    actions = {name: {'label': name, 'handler': 'handle_' + name,
                     'effect': effect, 'inputSchema': deepcopy(inputs)}
               for name, effect in [('display', 'read'), ('prepare', 'process'), ('status', 'read')]}
    result = {'type': 'array', 'maxItems': 12, 'items': {'type': 'object',
              'additionalProperties': False, 'required': ['month', 'amount'], 'properties': {
                  'month': {'type': 'string', 'maxLength': 7}, 'amount': {'type': 'number'}}}}
    return {'protocol': PROTOCOL, 'protocolVersion': 1, 'definitionVersion': 2,
            'catalogId': CATALOG, 'components': [{'id': 'overview', 'label': 'Overview',
            'contract': 'contracts/overview.md', 'actions': actions, 'dataPreparation': {
                'version': 1, 'prepareAction': 'prepare', 'statusAction': 'status', 'steps': [{
                    'id': 'monthly', 'description': 'Aggregate the selected month.',
                    'handler': 'prepare_monthly', 'inputs': ['month'], 'dependsOn': [],
                    'triggers': ['manual', 'startup', 'action:display', 'scheduled'],
                    'freshnessSeconds': 86400, 'estimatedSeconds': None, 'measuredSeconds': None,
                    'estimateBasis': 'Unknown until a complete source query is measured.',
                    'resultSchema': result, 'storage': {'kind': 'artifact',
                        'reference': 'private/prepared-month.json'}}]}}]}


def prep(value):
    return value['components'][0]['dataPreparation']


class PreparationDefinitionTests(unittest.TestCase):
    def test_legacy_and_versioned_definitions_keep_wire_protocol_one(self):
        value = definition()
        original = deepcopy(value)
        self.assertIs(validate_definition(value), value)
        self.assertEqual(value, original)
        public = public_definition(value)
        self.assertEqual(public['protocolVersion'], 1)
        self.assertEqual(prep(public)['interactiveBudgetSeconds'], 10)
        legacy = deepcopy(value)
        legacy.pop('definitionVersion')
        legacy['components'][0].pop('dataPreparation')
        self.assertIs(validate_definition(legacy), legacy)
        missing_version = deepcopy(value)
        missing_version.pop('definitionVersion')
        with self.assertRaises(ValueError):
            validate_definition(missing_version)

    def test_interactive_budget_is_ten_seconds_or_less_and_versions_are_explicit(self):
        for bad in [0, -1, 10.01, 180, True, None, '10', float('inf'), float('nan')]:
            value = definition()
            prep(value)['interactiveBudgetSeconds'] = bad
            with self.subTest(budget=bad), self.assertRaises(ValueError):
                validate_definition(value)
        for good in [1, 9.5, 10]:
            value = definition()
            prep(value)['interactiveBudgetSeconds'] = good
            validate_definition(value)
        for version in [1, True, '2', 3, None]:
            value = definition()
            value['definitionVersion'] = version
            with self.subTest(version=version), self.assertRaises(ValueError):
                validate_definition(value)

    def test_plan_rejects_unknown_fields_and_invalid_action_or_input_references(self):
        mutations = [
            lambda p: p.update(query='private query'),
            lambda p: p.update(prepareAction='missing'),
            lambda p: p.update(prepareAction='display'),
            lambda p: p.update(statusAction='prepare'),
            lambda p: p['steps'][0].update(inputs=['unknown']),
            lambda p: p['steps'][0].update(triggers=['action:unknown']),
            lambda p: p['steps'][0].update(triggers=[]),
            lambda p: p['steps'][0].update(query='private query'),
            lambda p: p['steps'][0].update(handler='../unsafe'),
            lambda p: p['steps'][0]['storage'].update(password='secret'),
            lambda p: p['steps'][0]['storage'].update(kind=[]),
        ]
        for mutate in mutations:
            value = definition()
            mutate(prep(value))
            with self.subTest(mutation=mutations.index(mutate)), self.assertRaises(ValueError):
                validate_definition(value)

    def test_dependencies_require_existing_unique_steps_and_no_cycles(self):
        for dependency in ['monthly', 'missing']:
            value = definition()
            prep(value)['steps'][0]['dependsOn'] = [dependency]
            with self.subTest(dependency=dependency), self.assertRaises(ValueError):
                validate_definition(value)
        value = definition()
        first = prep(value)['steps'][0]
        second = deepcopy(first)
        second.update(id='summary', dependsOn=['monthly'])
        prep(value)['steps'].append(second)
        validate_definition(value)
        first['dependsOn'] = ['summary']
        with self.assertRaises(ValueError):
            validate_definition(value)
        first['dependsOn'] = []
        second['id'] = 'monthly'
        with self.assertRaises(ValueError):
            validate_definition(value)

    def test_durations_keep_unknown_separate_from_measured_and_reject_invalid_values(self):
        for key in ['estimatedSeconds', 'measuredSeconds']:
            for duration in [None, 0, 10, 180.5]:
                value = definition()
                prep(value)['steps'][0][key] = duration
                validate_definition(value)
            for duration in [-1, True, 'fast', float('nan'), float('inf')]:
                value = definition()
                prep(value)['steps'][0][key] = duration
                with self.subTest(field=key, duration=duration), self.assertRaises(ValueError):
                    validate_definition(value)

    def test_components_can_reference_one_shared_preparation_action_pair(self):
        value = definition()
        component = value['components'][0]
        orchestrator = deepcopy(component)
        orchestrator.update(id='data-preparation', label='Prepare data', contract='contracts/data-preparation.md')
        orchestrator.pop('dataPreparation')
        value['components'].append(orchestrator)
        component['actions'] = {'display': component['actions']['display']}
        prep(value).update(prepareAction='data-preparation.prepare', statusAction='data-preparation.status')
        prep(value)['steps'][0]['triggers'] = ['startup', 'manual', 'action:overview.display']
        validate_definition(value)
        for field, reference in [('prepareAction', 'missing.prepare'), ('statusAction', 'data-preparation.missing'),
                                 ('prepareAction', 'data-preparation.display'), ('statusAction', 'one.two.three')]:
            bad = deepcopy(value)
            prep(bad)[field] = reference
            with self.subTest(field=field, reference=reference), self.assertRaises(ValueError):
                validate_definition(bad)

    def test_rough_estimate_ranges_do_not_require_an_invented_point_estimate(self):
        value = definition()
        step = prep(value)['steps'][0]
        step['durationRangeSeconds'] = {'minimum': 30, 'maximum': 120}
        validate_definition(value)
        self.assertEqual(prep(public_definition(value))['steps'][0]['durationRangeSeconds'],
                         {'minimum': 30, 'maximum': 120})
        for bad in [None, {'minimum': -1, 'maximum': 10}, {'minimum': 10, 'maximum': 1},
                    {'minimum': True, 'maximum': 10}, {'minimum': 0, 'maximum': float('inf')}]:
            altered = deepcopy(value)
            prep(altered)['steps'][0]['durationRangeSeconds'] = bad
            with self.subTest(bounds=bad), self.assertRaises(ValueError):
                validate_definition(altered)
        step['estimatedSeconds'] = 10
        with self.assertRaises(ValueError):
            validate_definition(value)

    def test_public_projection_retains_explanation_without_private_handlers_or_paths(self):
        value = definition()
        original = deepcopy(value)
        result = public_definition(value)
        public_step = prep(result)['steps'][0]
        self.assertEqual(public_step['description'], prep(value)['steps'][0]['description'])
        self.assertEqual(public_step['storage'], {'kind': 'artifact'})
        self.assertEqual(public_step['resultSchema'], prep(value)['steps'][0]['resultSchema'])
        self.assertNotIn('handler', public_step)
        self.assertNotIn('private/prepared-month.json', json.dumps(result))
        self.assertNotIn('handle_prepare', json.dumps(result))
        self.assertEqual(value, original)

    def test_prepared_results_are_typed_complete_shapes_without_input_schema_expansion(self):
        schema = prep(definition())['steps'][0]['resultSchema']
        rows = [{'month': '2025-01', 'amount': 1.25}]
        self.assertIs(validate_prepared_result(rows, schema), rows)
        for bad in [[{'month': '2025-01'}], [{'month': '2025-01', 'amount': True}],
                    [{'month': '2025-01', 'amount': float('nan')}],
                    [{'month': '2025-01', 'amount': 1, 'unexpected': 1}], rows * 13]:
            with self.subTest(value=bad), self.assertRaises(ValueError):
                validate_prepared_result(bad, schema)
        validate_prepared_result(None, {'type': 'null'})
        validate_prepared_result({}, {'type': 'object', 'additionalProperties': False})
        with self.assertRaises(ValueError):
            validate_value([], {'type': 'object', 'properties': {}, 'additionalProperties': False})
        for bad_schema in [{'type': 'array', 'items': {'type': 'string'}},
                           {'type': 'object', 'additionalProperties': True},
                           {'type': 'string', '$ref': 'https://untrusted.example/schema'}]:
            value = definition()
            prep(value)['steps'][0]['resultSchema'] = bad_schema
            with self.subTest(schema=bad_schema), self.assertRaises(ValueError):
                validate_definition(value)

    def test_explain_renders_preparation_and_does_not_publish_private_plan_fields(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            value = definition()
            prep(value)['steps'][0]['description'] = 'Aggregate <selected> month.'
            (root / 'definition.json').write_text(json.dumps(value))
            (root / 'client.json').write_text(json.dumps({
                'endpoint': 'https://example.oraclecloud.com/agentendpoint/example/a2a',
                'agentKey': 'example', 'workspaceKey': 'workspace', 'runtimeRevision': 'revision',
                'definitionFile': 'definition.json', 'stateDirectory': 'state',
                'ociProfile': 'DEFAULT', 'region': 'test-region'}))
            config = load_configuration(root / 'client.json')
            class App:
                app_id = 'example'
            server = make_server(config, application=App())
            worker = threading.Thread(target=server.serve_forever, daemon=True)
            worker.start()
            try:
                opener = build_opener(ProxyHandler({}))
                with opener.open(server.client_url + '/explain') as reply:
                    page = reply.read().decode()
                self.assertIn('Data preparation — Overview', page)
                self.assertIn('Usable-result budget: 10 seconds', page)
                self.assertIn('Estimated: unknown; measured: not measured', page)
                self.assertIn('Scheduled preparation plan:', page)
                self.assertIn('This definition does not verify that a job is provisioned or active', page)
                self.assertIn('Aggregate &lt;selected&gt; month.', page)
                self.assertNotIn('private/prepared-month.json', page)
                self.assertNotIn('prepare_monthly', page)
            finally:
                server.shutdown()
                server.server_close()
                worker.join()


if __name__ == '__main__':
    unittest.main()
