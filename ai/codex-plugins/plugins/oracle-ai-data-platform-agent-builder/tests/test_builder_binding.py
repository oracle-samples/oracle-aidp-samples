"""AIDP UI handoff is portable resource data, never credentials or executable settings."""
from copy import deepcopy
import contextlib
import importlib.util
import io
import json
from pathlib import Path
import stat
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location('builder_binding', ROOT / 'scripts/builder_binding.py')
binding_helper = importlib.util.module_from_spec(spec)
spec.loader.exec_module(binding_helper)


def binding():
    return {'kind': 'aidp.a2app.builder-binding', 'schemaVersion': 1,
        'target': {'aiDataPlatformId': 'ocid1.aidataplatform.test', 'workbenchName': 'Example workbench',
            'workspaceKey': 'workspace-key', 'workspaceName': 'Example workspace', 'region': 'us-phoenix-1',
            'dataPlaneEndpoint': 'https://aidp.example.invalid/'},
        'bindings': {'diAgentKey': 'di-key', 'diAgentName': 'Selected data agent',
            'agentComputeKey': 'compute-key', 'agentComputeName': 'Selected agent compute'},
        'agent': {'displayName': 'Profitability', 'description': 'Dashboard and review\nwith human decisions.'},
        'builder': {'provider': 'codex'}}


class BuilderBindingTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.source = self.root / 'download.json'
        self.source.write_text(json.dumps(binding()))

    def test_same_portable_selection_supports_codex_and_claude_without_local_auth_defaults(self):
        original = binding()
        for provider in ('codex', 'claude'):
            incoming = deepcopy(original)
            incoming['builder']['provider'] = provider
            incoming['bindings']['diAgentName'] = '  Selected data agent  '
            result = binding_helper.normalize_binding(incoming)
            self.assertEqual(result['builder']['provider'], provider)
            self.assertEqual(result['bindings']['diAgentName'], 'Selected data agent')
            self.assertEqual(result['target']['dataPlaneEndpoint'], 'https://aidp.example.invalid')
            self.assertEqual(binding_helper.publish_selection(result), {
                'aiDataPlatformId': original['target']['aiDataPlatformId'],
                'workspaceKey': original['target']['workspaceKey'],
                'agentComputeKey': original['bindings']['agentComputeKey']})
            self.assertNotIn('workspacePath', result)
            self.assertNotIn('ociProfile', result)
        self.assertEqual(original, binding())

    def test_unknown_and_credential_fields_are_rejected_at_every_boundary(self):
        for section in (None, 'target', 'bindings', 'agent', 'builder'):
            incoming = binding()
            owner = incoming if section is None else incoming[section]
            owner['token'] = 'private-value-must-not-be-echoed'
            with self.subTest(section=section), self.assertRaises(ValueError) as error:
                binding_helper.normalize_binding(incoming)
            self.assertNotIn('private-value', str(error.exception))

    def test_missing_invalid_and_unsupported_selections_reject_before_import(self):
        variants = []
        item = binding(); del item['bindings']['diAgentKey']; variants.append(item)
        item = binding(); item['target']['workspaceKey'] = '../other'; variants.append(item)
        item = binding(); item['schemaVersion'] = True; variants.append(item)
        item = binding(); item['schemaVersion'] = 2; variants.append(item)
        item = binding(); item['kind'] = 'some.other.config'; variants.append(item)
        item = binding(); item['builder']['provider'] = {'command': 'run'}; variants.append(item)
        item = binding(); item['builder']['provider'] = 'unrecognized'; variants.append(item)
        item = binding(); item['agent']['displayName'] = 'x' * 121; variants.append(item)
        item = binding(); item['agent']['description'] = '\u0000'; variants.append(item)
        item = binding(); item['agent']['displayName'] = '\ud800'; variants.append(item)
        for value in variants:
            with self.subTest(value=value), self.assertRaises(ValueError):
                binding_helper.normalize_binding(value)

    def test_endpoints_cannot_embed_credentials_or_redirect_query(self):
        for endpoint in ('http://aidp.example.invalid', 'https://user:password@aidp.example.invalid',
                'https://aidp.example.invalid?token=secret', 'https://aidp.example.invalid#token',
                'https://aidp.example.invalid:bad', 'https:///missing-host'):
            incoming = binding(); incoming['target']['dataPlaneEndpoint'] = endpoint
            with self.subTest(endpoint=endpoint), self.assertRaises(ValueError):
                binding_helper.normalize_binding(incoming)

    def test_file_read_rejects_ambiguous_nonfinite_and_oversized_json(self):
        for raw in (b'{"kind":"one","kind":"two"}', b'{"kind":NaN}', b'\xff', b'[' * 1200 + b'0' + b']' * 1200, b' ' * (binding_helper.MAX_BYTES + 1)):
            self.source.write_bytes(raw)
            with self.subTest(raw=raw[:50]), self.assertRaises(ValueError):
                binding_helper.read_binding(self.source)

    def test_import_writes_only_validated_data_privately_without_overwriting(self):
        destination = self.root / '.local/selected-target.json'
        result = binding_helper.import_binding(self.source, destination)
        self.assertEqual(json.loads(destination.read_text()), result)
        self.assertEqual(stat.S_IMODE(destination.stat().st_mode), 0o600)
        with self.assertRaises(FileExistsError):
            binding_helper.import_binding(self.source, destination)
        linked = self.root / 'linked.json'; linked.symlink_to(destination)
        with self.assertRaises(FileExistsError):
            binding_helper.import_binding(self.source, linked)
        self.assertEqual(json.loads(destination.read_text()), result)

    def test_validate_and_import_cli_expose_publish_selection_without_executing_any_request(self):
        for command in ('validate', 'import'):
            args = [command, str(self.source)]
            if command == 'import':
                args += ['--output', str(self.root / 'normalized.json')]
            with contextlib.redirect_stdout(io.StringIO()) as output:
                binding_helper.main(args)
            value = json.loads(output.getvalue())
            self.assertEqual(value['status'], 'valid' if command == 'validate' else 'imported')
            self.assertEqual(value['publishSelection']['agentComputeKey'], 'compute-key')
            self.assertNotIn('workspacePath', value['publishSelection'])


if __name__ == '__main__':
    unittest.main()
