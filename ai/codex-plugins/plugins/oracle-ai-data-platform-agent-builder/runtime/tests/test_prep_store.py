"""Artifact publication/readback exercises storage boundaries without cloud calls."""
import base64
from copy import deepcopy
import json
import hashlib
import io
from pathlib import Path
import sys
import unittest
from types import SimpleNamespace
from unittest.mock import patch
from urllib.parse import unquote

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from prep_store import WorkspacePrepStore, native_request


class MemoryWorkspace:
    def __init__(self):
        self.files = {}; self.calls = []; self.fail_artifact = False

    def __call__(self, method, endpoint, headers, data):
        self.calls.append((method, endpoint, deepcopy(headers)))
        if method in {'GET', 'DELETE'}:
            path = unquote(endpoint.split('/objects/', 1)[1])
            if path not in self.files:
                return 404, {}, b''
            etag = hashlib.sha256(self.files[path]).hexdigest()
            if method == 'DELETE':
                if headers['if-match'] != etag:
                    return 412, {}, b''
                del self.files[path]
                return 204, {}, b''
            return 200, {'ETag': etag}, self.files[path]
        path = headers['path']
        if headers['type'] == 'FOLDER':
            return 201, {}, b''
        if self.fail_artifact and '/artifacts/' in path:
            return 503, {}, b''
        if path in self.files and headers['is-overwrite'] == 'false':
            return 409, {}, b''
        self.files[path] = base64.b64decode(data)
        return 201, {'opc-request-id': 'write-' + str(len(self.calls))}, b''


class PrepStoreTests(unittest.TestCase):
    def setUp(self):
        self.config = {'applicationId': 'new-app', 'applicationRevision': 'revision1',
            'workspaceKey': 'workspace', 'artifactRootPath': '/Workspace/new-app/prepared',
            'workspaceObjectsEndpoint': 'https://dp.oci.oc-test.com/20240831/dataLakes/wb/workspaces/workspace/objects'}
        self.scope = {'accessScope': 'owner-identity', 'month': '2025-03', 'queryRevision': 'query1'}
        self.api = MemoryWorkspace()

    def store(self, config=None):
        return WorkspacePrepStore(config or self.config, self.api)

    def test_cross_instance_read_and_idempotent_immutable_publication(self):
        self.assertIsNone(self.store().load(self.scope))
        manifest = self.store().publish(self.scope, {'rows': [{'profit': 17.25}]}, complete=True)
        loaded = self.store().load(self.scope)
        self.assertEqual(loaded['data'], {'rows': [{'profit': 17.25}]})
        self.assertEqual(loaded['manifest'], manifest)
        self.assertEqual(manifest['format'], 'application/json')
        self.assertEqual(manifest['version'], 2)
        self.assertTrue(manifest['complete'])
        self.assertIn('schema', manifest)
        self.assertIn('provenance', manifest)
        self.store().publish(self.scope, loaded['data'], complete=True)
        self.assertEqual(len([p for p in self.api.files if '/artifacts/' in p]), 1)
        posts = [headers for method, _, headers in self.api.calls if method == 'POST' and headers['type'] == 'FILE']
        self.assertTrue(all(h['path'].startswith('/Workspace/new-app/prepared/') for h in posts))
        self.assertTrue(all(h['is-overwrite'] == 'false' for h in posts if '/artifacts/' in h['path']))

    def test_scope_identity_separates_month_owner_and_application_revision(self):
        self.store().publish(self.scope, {'profit': 17.25}, complete=True)
        for different in ({**self.scope, 'month': '2025-04'}, {**self.scope, 'accessScope': 'other-owner'}):
            self.assertIsNone(self.store().load(different))
        self.assertIsNone(self.store({**self.config, 'applicationRevision': 'revision2'}).load(self.scope))

    def test_failed_refresh_retains_the_previous_manifest(self):
        self.store().publish(self.scope, {'profit': 17.25}, complete=True)
        self.api.fail_artifact = True
        with self.assertRaisesRegex(ValueError, 'artifact write failed'):
            self.store().publish(self.scope, {'profit': 31}, complete=True)
        self.assertEqual(self.store().load(self.scope)['data']['profit'], 17.25)

    def test_corrupt_or_escaping_manifest_never_reads_outside_namespace(self):
        self.store().publish(self.scope, {'profit': 17.25}, complete=True)
        manifest_path = next(p for p in self.api.files if '/manifests/' in p)
        manifest = json.loads(self.api.files[manifest_path])
        artifact_path = self.config['artifactRootPath'] + '/' + manifest['artifact']['path']
        self.api.files[artifact_path] = b'{}'
        with self.assertRaisesRegex(ValueError, 'incomplete or has changed'):
            self.store().load(self.scope)
        manifest['artifact']['path'] = '../other-app/data.json'
        self.api.files[manifest_path] = json.dumps(manifest).encode()
        self.api.calls.clear()
        with self.assertRaisesRegex(ValueError, 'Invalid preparation artifact'):
            self.store().load(self.scope)
        self.assertEqual(len(self.api.calls), 1)

    def test_unsupported_binding_and_missing_scope_fail_before_requests(self):
        for change in ({'workspaceObjectsEndpoint': 'https://attacker.invalid/objects'},
                {'artifactRootPath': '/Workspace/shared'},
                {'artifactRootPath': '/Workspace/old/../new/prepared'},
                {'workspaceKey': 'other-workspace'}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.store({**self.config, **change})
        for scope in ({}, {'month': '2025-03'}):
            with self.assertRaisesRegex(ValueError, 'access scope'):
                self.store().load(scope)
        self.assertEqual(self.api.calls, [])

    def test_incomplete_or_invalid_declared_results_are_not_published(self):
        with self.assertRaisesRegex(ValueError, 'explicitly complete'):
            self.store().publish(self.scope, {'profit': 17.25})
        schema = {'type': 'object', 'additionalProperties': False, 'required': ['profit'],
            'properties': {'profit': {'type': 'number'}}}
        with self.assertRaises(ValueError):
            self.store().publish(self.scope, {'profit': 'not a number'}, complete=True, result_schema=schema)
        self.assertEqual(self.api.calls, [])

    def test_exclusive_owner_claim_blocks_other_or_ambiguous_retries(self):
        store = self.store()
        self.assertTrue(store.acquire(self.scope, 'run_1')['acquired'])
        self.assertFalse(self.store().acquire(self.scope, 'run_2')['acquired'])
        self.assertFalse(self.store().acquire(self.scope, 'run_1')['acquired'])
        with self.assertRaisesRegex(ValueError, 'ownership'):
            self.store().release(self.scope, 'run_2')
        store.publish(self.scope, {'profit': 17.25}, complete=True, owner='run_1')
        with self.assertRaisesRegex(ValueError, 'active producer claim'):
            store.publish(self.scope, {'profit': 25}, complete=True, owner='run_2')
        self.assertEqual(store.load(self.scope)['data'], {'profit': 17.25})
        self.assertTrue(store.release(self.scope, 'run_1'))
        self.assertTrue(self.store().acquire(self.scope, 'run_2')['acquired'])

    def test_incomplete_claim_is_not_stolen_or_released(self):
        store = self.store()
        store.acquire(self.scope, 'run_1')
        lock = next(path for path in self.api.files if '/locks/' in path)
        self.api.files[lock] = b''
        result = self.store().acquire(self.scope, 'run_2')
        self.assertFalse(result['acquired'])
        self.assertEqual(result['state'], 'unreconciled')
        with self.assertRaisesRegex(ValueError, 'ambiguous'):
            store.release(self.scope, 'run_1')
        self.assertEqual(self.api.files[lock], b'')

    def test_native_volume_paths_and_par_transport_do_not_rewrite_sdk_endpoints(self):
        for auto_prefix in (False, True):
            with self.subTest(auto_prefix=auto_prefix):
                calls = []
                response = SimpleNamespace(status=200, headers={}, data=SimpleNamespace(
                    par_info=object(), location='service-owned-object', is_external=False))
                client = SimpleNamespace(
                    create_file=lambda value, **kw: (calls.append(value.location), response)[1],
                    close_file=lambda value, **kw: calls.append(value.file_path),
                    create_directory=lambda value, **kw: (calls.append(value.directory_path), response)[1])
                base = SimpleNamespace(idl_ocid='wb', _volume_client=client,
                    object_storage_endpoint='https://objectstorage.region.oraclecloud.com',
                    _as_volume_path=lambda value: value.replace('/Workspace/', '/Workspace/workspace/', 1)
                        if auto_prefix else value)
                class Reply:
                    status_code = 200
                    headers = {'ETag': 'cloud-etag'}
                    raw = io.BytesIO(b'')
                    def __enter__(self): return self
                    def __exit__(self, *args): pass
                class Session:
                    def __enter__(self): return self
                    def __exit__(self, *args): pass
                    def request(self, method, url, **kwargs):
                        self_outer.assertEqual(method, 'PUT')
                        self_outer.assertFalse(kwargs['allow_redirects'])
                        self_outer.assertTrue(kwargs['stream'])
                        return Reply()
                self_outer = self
                models = SimpleNamespace(**{name: lambda **kwargs: SimpleNamespace(**kwargs) for name in
                    ('CreateFileDetails', 'OpenFileDetails', 'CloseFileDetails', 'DeleteFileDetails', 'CreateDirectoryDetails')})
                modules = {'requests': SimpleNamespace(Session=Session),
                    'oci': SimpleNamespace(retry=SimpleNamespace(NoneRetryStrategy=object)),
                    'aidputils.agents.fs': SimpleNamespace(get_aidpfs=lambda: SimpleNamespace(_base=base)),
                    'aidputils.agents.auth.util': SimpleNamespace(auth_utils=SimpleNamespace(resolve_workspace_key=lambda: 'workspace')),
                    'src.utils.VolumeClientUtils': SimpleNamespace(VolumeClientUtils=SimpleNamespace(
                        get_par_url=lambda *args: 'https://objectstorage.region.oraclecloud.com/p/private-par/n/n/b/b/o/o')),
                    'src.volume_service_python_client.volume_service.models': models}
                with patch.dict(sys.modules, modules):
                    status, _, _ = native_request('POST', self.config['workspaceObjectsEndpoint'],
                        {'path': '/Workspace/new-app/prepared/artifacts/data.json', 'type': 'FILE', 'is-overwrite': 'false'},
                        base64.b64encode(b'{}'))
                self.assertEqual(status, 200)
                self.assertEqual(calls, ['/Workspace/workspace/new-app/prepared/artifacts/data.json'] * 2)

    def test_native_request_exceptions_never_expose_par_urls(self):
        def fail():
            raise RuntimeError('https://objectstorage.example/p/secret-par-credential')
        modules = {'requests': SimpleNamespace(),
            'oci': SimpleNamespace(retry=SimpleNamespace(NoneRetryStrategy=object)),
            'aidputils.agents.fs': SimpleNamespace(get_aidpfs=fail),
            'aidputils.agents.auth.util': SimpleNamespace(auth_utils=SimpleNamespace()),
            'src.utils.VolumeClientUtils': SimpleNamespace(VolumeClientUtils=SimpleNamespace()),
            'src.volume_service_python_client.volume_service.models': SimpleNamespace(**{name: object for name in
                ('CreateFileDetails', 'OpenFileDetails', 'CloseFileDetails', 'DeleteFileDetails', 'CreateDirectoryDetails')})}
        with patch.dict(sys.modules, modules), self.assertRaises(ValueError) as raised:
            native_request('GET', self.config['workspaceObjectsEndpoint'] + '/x', {})
        self.assertEqual(str(raised.exception), 'Native cloud preparation transfer failed')


if __name__ == '__main__':
    unittest.main()
