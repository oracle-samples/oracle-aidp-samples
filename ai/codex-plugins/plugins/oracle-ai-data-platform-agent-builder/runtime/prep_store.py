"""Bounded prepared artifacts in an app-owned AIDP workspace directory.

The caller owns job serialization and supplies a trusted access/parameter scope.
Artifact bytes are immutable and verified before the manifest is published last.
The workspace API has no compare-and-swap: serialize writers for the same scope.
"""
from datetime import datetime, timezone
import base64
import hashlib
import json
from pathlib import PurePosixPath
import re
from urllib.parse import quote, unquote, urlsplit

MAX_BYTES = 1024 * 1024


def encoded(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


def trusted_access_scope():
    """Stable delegated subject identity; never use a rotating principal envelope as a cache key."""
    from aidputils.agents.auth.util import auth_utils
    subject = getattr(auth_utils.get_auth_context(), 'subject_id', None)
    if not isinstance(subject, str) or not 1 <= len(subject) <= 1024:
        raise ValueError('Stable preparation subject identity is unavailable')
    return 'subject-sha256:' + hashlib.sha256(subject.encode()).hexdigest()


def native_request(method, endpoint, headers, data=None):
    """Use delegated Volume APIs and their PAR as a full URL, never an SDK endpoint.

    This avoids an older volume SDK's ObjectStorageClient('/p/<PAR>') endpoint
    construction, which current OCI SDK versions reject. No PAR is returned or
    included in an exception. Authorization and object location come from AIDP.
    """
    import requests
    import oci
    from aidputils.agents.fs import get_aidpfs
    from aidputils.agents.auth.util import auth_utils
    from src.utils.VolumeClientUtils import VolumeClientUtils
    from src.volume_service_python_client.volume_service.models import CreateFileDetails, OpenFileDetails, CloseFileDetails, DeleteFileDetails, CreateDirectoryDetails
    try:
        fs = get_aidpfs()
        base = getattr(fs, '_base', fs)
        workspace = auth_utils.resolve_workspace_key()
        parsed = urlsplit(endpoint)
        marker = '/dataLakes/' + str(base.idl_ocid or '') + '/workspaces/' + str(workspace or '') + '/objects'
        if not workspace or not base.idl_ocid or marker not in parsed.path:
            raise ValueError('Native preparation workbench/workspace differs from its binding')
        path = headers['path'] if method == 'POST' else unquote(parsed.path.split('/objects/', 1)[1])
        # The Volume service requires a workspace-qualified path. aidpfs adds it
        # only for some mount environment variables; avoid adding it twice.
        mapped = base._as_volume_path(path)
        if path.startswith('/Workspace/' + workspace + '/'):
            pass  # Already qualified by the trusted binding.
        elif mapped == path and path.startswith('/Workspace/'):
            path = '/Workspace/' + workspace + path[len('/Workspace'):]
        elif mapped.startswith('/Workspace/' + workspace + '/'):
            path = mapped
        else:
            raise ValueError('Native volume path differs from its workspace')
        client = base._volume_client
        # Expected exclusive-create conflicts must return immediately. A timeout
        # is ambiguous and must never be hidden by a second producer attempt.
        options = {'retry_strategy': oci.retry.NoneRetryStrategy()}
        if base.idl_ocid:
            options['idl_ocid'] = base.idl_ocid
        if method == 'POST' and headers['type'] == 'FOLDER':
            response = client.create_directory(CreateDirectoryDetails(directory_path=path,
                is_recursive=True, should_id_lookup=False), **options)
            return response.status, dict(response.headers), b''
        if method == 'DELETE':
            if not headers.get('if-match'):
                raise ValueError('Conditional preparation deletion requires an ETag')
            response = client.delete_file(DeleteFileDetails(path_to_delete=path, is_recursive=False),
                if_match=headers['if-match'], **options)
            return response.status, dict(response.headers), b''
        if method == 'POST':
            body = base64.b64decode(data, validate=True)
            if len(body) > MAX_BYTES:
                raise ValueError('Preparation write exceeds its storage budget')
            response = client.create_file(CreateFileDetails(location=path, is_recursive=False,
                should_id_lookup=False, should_overwrite=headers['is-overwrite'] == 'true'), **options)
        else:
            response = client.open_file(OpenFileDetails(path=path, should_create=False,
                is_checksum_enabled=False), **options)
        url = VolumeClientUtils.get_par_url(response.data.par_info, response.data.location, base.object_storage_endpoint)
        cloud = urlsplit(url)
        if (cloud.scheme != 'https' or not cloud.hostname or cloud.port not in (None, 443)
                or cloud.username or cloud.password or cloud.query or cloud.fragment
                or not cloud.hostname.startswith('objectstorage.')
                or not cloud.hostname.endswith(('.oraclecloud.com', '.oci.oc-test.com'))
                or not cloud.path.startswith('/p/')):
            raise ValueError('Unsupported cloud preparation destination')
        with requests.Session() as session:
            with session.request('PUT' if method == 'POST' else 'GET', url,
                    data=body if method == 'POST' else None, timeout=(10, 90),
                    allow_redirects=False, stream=True) as result:
                contents = result.raw.read(MAX_BYTES + 1)
                status, returned = result.status_code, dict(result.headers)
        if len(contents) > MAX_BYTES:
            raise ValueError('Preparation read exceeds its storage budget')
        if method == 'POST' and 200 <= status < 300 and not response.data.is_external:
            client.close_file(CloseFileDetails(etag=returned.get('ETag') or returned.get('etag'),
                file_path=path, size=len(body),
                last_modified=returned.get('Last-Modified') or returned.get('last-modified')), **options)
        return status, returned, contents
    except Exception as error:
        status = getattr(error, 'status', None)
        if type(status) is int:
            return status, {'opc-request-id': getattr(error, 'request_id', '')}, b''
        # Request exceptions can include the PAR credential in their URL.
        raise ValueError('Native cloud preparation transfer failed') from None


class WorkspacePrepStore:
    def __init__(self, config, send=None):
        self.endpoint = config.get('workspaceObjectsEndpoint', '').rstrip('/')
        self.root = config.get('artifactRootPath', '')
        parsed = urlsplit(self.endpoint)
        marker = '/workspaces/' + str(config.get('workspaceKey', '')) + '/objects'
        root = PurePosixPath(self.root)
        if (parsed.scheme != 'https' or not parsed.hostname
                or not parsed.hostname.endswith(('.oci.oc-test.com', '.oraclecloud.com'))
                or parsed.port not in (None, 443) or parsed.username or parsed.password or parsed.query or parsed.fragment
                or not parsed.path.endswith(marker) or '/dataLakes/' not in parsed.path
                or not config.get('workspaceKey') or not config.get('applicationId') or not config.get('applicationRevision')
                or not self.root.startswith('/Workspace/') or root.name != 'prepared'
                or '..' in root.parts or str(root) != self.root or len(root.parts) < 4):
            raise ValueError('Preparation storage requires a trusted app-owned workspace binding')
        self.binding = {k: config[k] for k in ('applicationId', 'applicationRevision', 'workspaceKey')}
        self.binding['identityScope'] = trusted_access_scope() if send is None else 'test-transport'
        self.send = send or native_request
        self.requests = []

    def _request(self, method, relative='', data=None, *, folder=False, overwrite=True, if_match=None):
        if relative and not re.fullmatch(r'(?:artifacts|manifests|locks)/[0-9a-f]{64}\.json|artifacts|manifests|locks', relative):
            raise ValueError('Preparation path is outside its declared artifact namespace')
        path = self.root + ('/' + relative if relative else '')
        headers = {'accept': '*/*', 'x-aidp-source': 'compute'}
        endpoint = self.endpoint
        if method == 'POST':
            headers.update({'content-type': 'application/octet-stream', 'path': path,
                'type': 'FOLDER' if folder else 'FILE', 'is-overwrite': str(overwrite).lower(),
                'is-upload-file-base64-encoded': 'true'})
            data = b'' if folder else base64.b64encode(data)
        elif method in {'GET', 'DELETE'}:
            endpoint += '/' + quote(path, safe='')
            if method == 'DELETE':
                if not if_match:
                    raise ValueError('Conditional preparation deletion requires an ETag')
                headers['if-match'] = if_match
        else:
            raise ValueError('Unsupported preparation storage operation')
        status, response_headers, body = self.send(method, endpoint, headers, data)
        self.last_headers = {key.lower(): value for key, value in response_headers.items()}
        receipt = {'method': method, 'status': status,
            'requestId': next((v for k, v in response_headers.items() if k.lower() == 'opc-request-id'), None)}
        if status >= 400:
            try:
                code = json.loads(body).get('code')
                if isinstance(code, str) and re.fullmatch(r'[A-Za-z][A-Za-z0-9_]{0,100}', code):
                    receipt['errorCode'] = code
            except (ValueError, AttributeError):
                pass
        self.requests.append(receipt)
        if len(body) > MAX_BYTES:
            raise ValueError('Preparation response exceeds its storage budget')
        return status, body

    def _scope(self, scope):
        if not isinstance(scope, dict) or not scope or not isinstance(scope.get('accessScope'), str) or not scope['accessScope']:
            raise ValueError('Supply a trusted nonempty preparation access scope')
        value = {'binding': self.binding, 'parameters': scope}
        body = encoded(value)
        if len(body) > 8192:
            raise ValueError('Preparation scope exceeds its budget')
        return value, hashlib.sha256(body).hexdigest()

    def _folders(self):
        for relative in ('', 'artifacts', 'manifests', 'locks'):
            status, _ = self._request('POST', relative, folder=True)
            if not 200 <= status < 300 and status != 409:
                raise ValueError('Preparation workspace folder failed (HTTP ' + str(status) + ')')

    def _claim(self, scope):
        selected, key = self._scope(scope)
        status, body = self._request('GET', 'locks/' + key + '.json')
        if status == 404:
            return None, None, key
        if status != 200:
            raise ValueError('Preparation lock read failed (HTTP ' + str(status) + ')')
        try:
            claim = json.loads(body)
        except ValueError:
            return None, 'unreconciled', key
        if (not isinstance(claim, dict) or set(claim) != {'kind', 'version', 'owner', 'scope'}
                or claim.get('kind') != 'aidp.a2app.preparation-lock' or claim.get('version') != 1
                or claim.get('scope') != selected or not isinstance(claim.get('owner'), str)):
            return None, 'unreconciled', key
        return claim, self.last_headers.get('etag'), key

    def acquire(self, scope, owner):
        """Reserve an exclusive producer; an existing/ambiguous claim is never stolen.

        A matching owner is still held, not reentrant: the earlier remote run may
        be active after its caller timed out. Persist confirmed graph ownership.
        """
        if not isinstance(owner, str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,160}', owner):
            raise ValueError('Preparation owner must be a stable bounded run identifier')
        selected, key = self._scope(scope)
        claim = {'kind': 'aidp.a2app.preparation-lock', 'version': 1, 'owner': owner, 'scope': selected}
        body = encoded(claim)
        self._folders()
        status, _ = self._request('POST', 'locks/' + key + '.json', body, overwrite=False)
        if status == 409:
            previous, etag, _ = self._claim(scope)
            return {'acquired': False, 'owner': previous['owner'] if previous else None,
                'scopeHash': key, 'state': 'held' if previous else 'unreconciled'}
        if not 200 <= status < 300:
            raise ValueError('Preparation lock acquisition failed; reconcile before retrying')
        previous, etag, _ = self._claim(scope)
        if previous != claim or not etag:
            raise ValueError('Preparation lock readback failed; reconcile before retrying')
        return {'acquired': True, 'owner': owner, 'scopeHash': key, 'state': 'acquired'}

    def release(self, scope, owner):
        """Release only after a producer definitively terminates; never on caller timeout."""
        claim, etag, key = self._claim(scope)
        if claim is None or claim['owner'] != owner or not etag or etag == 'unreconciled':
            raise ValueError('Preparation lock ownership is missing or ambiguous; reconcile it')
        status, _ = self._request('DELETE', 'locks/' + key + '.json', if_match=etag)
        if not 200 <= status < 300:
            raise ValueError('Preparation lock changed or could not be released; reconcile it')
        return True

    def publish(self, scope, data, *, complete=False, result_schema=None, provenance=None, owner=None):
        selected, key = self._scope(scope)
        if complete is not True:
            raise ValueError('Only explicitly complete validated preparation results can be published')
        if not isinstance(data, dict):
            raise ValueError('Prepared results must be a JSON object')
        if result_schema is not None:
            from a2app_protocol import validate_prepared_result
            validate_prepared_result(data, result_schema)
        body = encoded(data)
        if len(body) > MAX_BYTES:
            raise ValueError('Prepared result exceeds its storage budget; use a paginated data artifact')
        digest = hashlib.sha256(body).hexdigest()
        relative = 'artifacts/' + digest + '.json'
        self._folders()
        status, _ = self._request('POST', relative, body, overwrite=False)
        if not 200 <= status < 300 and status != 409:
            raise ValueError('Preparation artifact write failed (HTTP ' + str(status) + ')')
        # Verify new and idempotently reused immutable bytes before publishing.
        status, stored = self._request('GET', relative)
        if status != 200 or stored != body:
            raise ValueError('Preparation artifact readback failed; previous manifest retained')
        manifest = {'kind': 'aidp.a2app.prepared', 'version': 2, 'format': 'application/json',
            'schema': result_schema or {'type': 'object'}, 'complete': True,
            'provenance': provenance or {'producerApplication': self.binding['applicationId'],
                'producerRevision': self.binding['applicationRevision']}, 'scope': selected,
            'publishedAt': datetime.now(timezone.utc).isoformat(),
            'artifact': {'path': relative, 'sha256': digest, 'bytes': len(body)}}
        if owner is not None:
            claim, etag, _ = self._claim(scope)
            if claim is None or claim['owner'] != owner or not etag:
                raise ValueError('Prepared result publication requires its active producer claim')
        status, _ = self._request('POST', 'manifests/' + key + '.json', encoded(manifest))
        if not 200 <= status < 300:
            raise ValueError('Preparation manifest write failed (HTTP ' + str(status) + ')')
        return manifest

    def load(self, scope):
        selected, key = self._scope(scope)
        status, body = self._request('GET', 'manifests/' + key + '.json')
        if status == 404:
            return None
        if status != 200:
            raise ValueError('Preparation manifest read failed (HTTP ' + str(status) + ')')
        manifest = json.loads(body)
        if (not isinstance(manifest, dict) or set(manifest) != {'kind', 'version', 'format', 'schema', 'complete',
                'provenance', 'scope', 'publishedAt', 'artifact'}
                or manifest['kind'] != 'aidp.a2app.prepared' or manifest['version'] != 2
                or manifest['format'] != 'application/json' or manifest['complete'] is not True
                or not isinstance(manifest['schema'], dict) or not isinstance(manifest['provenance'], dict)
                or manifest['scope'] != selected):
            raise ValueError('Preparation manifest does not match the selected scope')
        artifact = manifest['artifact']
        if (not isinstance(artifact, dict) or set(artifact) != {'path', 'sha256', 'bytes'}
                or not re.fullmatch(r'[0-9a-f]{64}', str(artifact['sha256']))
                or artifact['path'] != 'artifacts/' + artifact['sha256'] + '.json'
                or type(artifact['bytes']) is not int or not 0 <= artifact['bytes'] <= MAX_BYTES):
            raise ValueError('Invalid preparation artifact reference')
        status, body = self._request('GET', artifact['path'])
        if status != 200 or len(body) != artifact['bytes'] or hashlib.sha256(body).hexdigest() != artifact['sha256']:
            raise ValueError('Prepared result is incomplete or has changed')
        result = json.loads(body)
        if not isinstance(result, dict):
            raise ValueError('Prepared result must be an object')
        return {'data': result, 'manifest': manifest}
