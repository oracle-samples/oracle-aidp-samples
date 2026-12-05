"""Read-only DI queries through the agent's advertised A2A endpoint."""
import base64
from datetime import date, datetime, timezone
from decimal import Decimal
import json
import math
import re
import time
from urllib.parse import urlsplit
import uuid

MAX_BYTES = 4 * 1024 * 1024
MAX_MODEL_RESULT_BYTES = 32768


def endpoint_valid(endpoint, agent_id):
    value = urlsplit(endpoint)
    return (value.scheme == 'https' and value.hostname
            and value.hostname.endswith(('.oci.oc-test.com', '.oraclecloud.com'))
            and value.port in {None, 443} and not value.username and not value.password
            and value.path.endswith('/deepinsights/agents/' + agent_id + '/a2a/chat')
            and not value.query and not value.fragment)


def extract_result(response, row_limit, *, result_budget_bytes=None):
    """Read typed dataframe artifacts, never numbers inferred from answer text."""
    if not isinstance(response, dict) or response.get('error'):
        raise ValueError('DI Agent returned an A2A error')
    result = response.get('result', {})
    if result.get('status', {}).get('state') != 'completed':
        raise ValueError('DI Agent did not complete the data query')
    frames, explanations = [], []
    for artifact in result.get('artifacts', []):
        if artifact.get('name') == 'final-answer':
            explanations.extend(p.get('text', '') for p in artifact.get('parts', []) if p.get('kind') == 'text')
        for part in artifact.get('parts', []):
            block = part.get('data', {}) if part.get('kind') == 'data' else {}
            frame = block.get('result') if isinstance(block, dict) else None
            if (block.get('phase') == 'output' and isinstance(frame, dict)
                    and isinstance(frame.get('rows'), list) and isinstance(frame.get('columns'), list)
                    and isinstance(frame.get('source_dfl'), str)):
                frames.append(frame)
    if not frames:
        raise ValueError('DI Agent returned no typed query result; no snapshot or prose fallback')
    frame = frames[-1]
    rows, count = frame['rows'], frame.get('row_count')
    if (type(count) is not int or count < len(rows) or not all(isinstance(row, dict) for row in rows)
            or not all(isinstance(column, str) for column in frame['columns'])):
        raise ValueError('DI Agent returned an invalid dataframe')
    if len(rows) > row_limit:
        rows = rows[:row_limit]
    result = {'success': True, 'data': rows, 'columns': frame['columns'],
            'row_count': count, 'truncated': count != len(rows) or bool(frame.get('truncated')),
            'executedQuery': frame['source_dfl'], 'answer': '\n'.join(explanations)[:8000]}
    if isinstance(frame.get('cache_key'), str):
        result['cacheKey'] = frame['cache_key']
    if len(json.dumps(result, allow_nan=False).encode()) > (MAX_MODEL_RESULT_BYTES if result_budget_bytes is None else result_budget_bytes):
        raise ValueError('DI result exceeds the model context budget; request an aggregate or fewer columns')
    return result


def _json_value(value):
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError('Full DI result contains a nonfinite decimal')
        return str(value)
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError('Full DI result contains a nonfinite number')
    if isinstance(value, list):
        return [_json_value(item) for item in value]
    if isinstance(value, dict):
        return {key: _json_value(item) for key, item in value.items()}
    return value


def _full_result(send, endpoint, agent_id, result, result_budget_bytes, data_plane_endpoint):
    """The A2A inline table is a preview; its cache reference holds the full Arrow result."""
    key = result.get('cacheKey')
    if not isinstance(key, str) or not re.fullmatch(r'df_[A-Za-z0-9_]{1,240}', key):
        raise ValueError('Incomplete DI artifact has no valid full-result reference')
    try:
        import pyarrow as pa
    except ImportError:
        raise ValueError('Full DI results require pyarrow; include it in the agent dependencies') from None
    suffix = '/agents/' + agent_id + '/a2a/chat'
    # Derive the read-only cache route from the validated binding, never a response-supplied URL.
    cache_endpoint = endpoint[:-len(suffix)] + '/cache/' + key
    if data_plane_endpoint:
        # Agent Cards can advertise a workbench host that routes A2A but not the cache API.
        cache_endpoint = data_plane_endpoint.rstrip('/') + urlsplit(cache_endpoint).path
    code, payload = send('GET', cache_endpoint, None)
    if code != 200:
        detail = '; ' + payload['errorCode'] if isinstance(payload, dict) and re.fullmatch(r'[A-Za-z][A-Za-z0-9._-]{0,80}', str(payload.get('errorCode', ''))) else ''
        raise ValueError('Full DI result retrieval failed (HTTP ' + str(code) + detail + ')')
    if (not isinstance(payload, dict) or payload.get('found') is not True or payload.get('key') != key
            or type(payload.get('row_count')) is not int or payload['row_count'] != result['row_count']):
        raise ValueError('Full DI result is unavailable or differs from the query receipt')
    encoded = payload.get('data_base64')
    if not isinstance(encoded, str) or len(encoded) > ((MAX_BYTES + 2) // 3) * 4:
        raise ValueError('Full DI Arrow result exceeds the data tool limit')
    try:
        raw = base64.b64decode(encoded, validate=True)
        if len(raw) > MAX_BYTES or type(payload.get('size_bytes')) is not int or payload['size_bytes'] != len(raw):
            raise ValueError('Invalid Arrow byte count')
        reader = pa.BufferReader(raw)
        table = (pa.ipc.open_file(reader) if raw.startswith(b'ARROW1') else pa.ipc.open_stream(reader)).read_all()
        if (table.num_rows != result['row_count'] or table.column_names != payload.get('columns')
                or len(set(table.column_names)) != len(table.column_names)):
            raise ValueError('Invalid Arrow row count or schema')
        rows = [{name: _json_value(value) for name, value in row.items()} for row in table.to_pylist()]
        complete = {**result, 'data': rows, 'columns': table.column_names, 'truncated': False,
                    'retrieval': 'full-arrow-cache'}
        size = len(json.dumps(complete, allow_nan=False).encode())
    except Exception:
        # Arrow/parser diagnostics can include source data. Return a bounded structural error.
        raise ValueError('Full DI result has invalid Arrow data, row count, or schema') from None
    if size > result_budget_bytes:
        raise ValueError('Full DI result exceeds the result byte budget; bound preparation data separately from model input')
    return complete


def query(send, endpoint, agent_id, *, dfl=None, question=None, row_limit=1000, result_budget_bytes=None,
          data_plane_endpoint=None):
    if not endpoint_valid(endpoint, agent_id):
        raise ValueError('DI endpoint does not match the trusted agent binding')
    if bool(dfl) == bool(question) or not isinstance(dfl or question, str) or not 0 < len(dfl or question) <= 16000:
        raise ValueError('Send one bounded DFL program or natural-language question')
    if type(row_limit) is not int or not 1 <= row_limit <= 10000:
        raise ValueError('Invalid DI result limit')
    result_budget_bytes = MAX_MODEL_RESULT_BYTES if result_budget_bytes is None else result_budget_bytes
    if type(result_budget_bytes) is not int or not 1 <= result_budget_bytes <= MAX_BYTES:
        raise ValueError('Invalid DI result byte budget')
    if data_plane_endpoint is not None:
        target = urlsplit(data_plane_endpoint) if isinstance(data_plane_endpoint, str) else None
        if (not target or target.scheme != 'https' or not target.hostname
                or not target.hostname.endswith(('.oci.oc-test.com', '.oraclecloud.com'))
                or target.port not in (None, 443) or target.username or target.password
                or target.path not in ('', '/') or target.query or target.fragment):
            raise ValueError('Invalid bound DI data-plane endpoint')
    request_id = str(uuid.uuid4())
    instruction = ('Make a fresh read-only data query within this DI Agent\'s authorized source scope. '
        'Do not update data, definitions, experts, policies or findings. '
        'Execute the query, return its typed dataframe artifact and retain the source DFL. '
        'Do not answer from memory or a previous dataframe. Report any error explicitly. ')
    instruction += ('Run this supplied DFL program, preserving its filters, grouping and aliases:\n' + dfl
                    if dfl else 'Answer this data question:\n' + question)
    packet = {'jsonrpc': '2.0', 'id': request_id, 'method': 'message/send', 'params': {
        'configuration': {'blocking': True}, 'message': {'messageId': request_id, 'role': 'user',
        'metadata': {'di-agent': {'mode': 'instant', 'diAgentOptions': {
            'includeSql': True, 'includeRawResults': True, 'maxResultRows': min(row_limit, 500)}}},
        'parts': [{'kind': 'text', 'text': instruction}]}}}
    started = time.monotonic()
    code, response = send('POST', endpoint, packet)
    if code != 200:
        raise ValueError('DI Agent data request failed (HTTP ' + str(code) + ')')
    result = extract_result(response, row_limit, result_budget_bytes=result_budget_bytes)
    inline_rows = len(result['data'])
    incomplete_schema = any(set(row) != set(result['columns']) for row in result['data'])
    if result['row_count'] <= row_limit and (inline_rows < result['row_count'] or incomplete_schema):
        result = _full_result(send, endpoint, agent_id, result, result_budget_bytes, data_plane_endpoint)
    result['provenance'] = {'requestId': request_id, 'agentId': agent_id,
        'queriedAt': datetime.now(timezone.utc).isoformat(), 'source': 'Live DI Agent A2A / DFL',
        'elapsedMs': round((time.monotonic() - started) * 1000, 1),
        'question': question, 'requestedQuery': dfl, 'executedQuery': result['executedQuery'],
        'complete': not result['truncated'], 'retrieval': result.get('retrieval', 'inline-a2a'),
        'inlineRows': inline_rows, 'returnedRows': len(result['data'])}
    return result


def native_send(method, endpoint, packet):
    """Use the managed compute signer and trusted effective execution principal."""
    import oci
    import requests
    from aidputils.agents.auth.util import auth_utils
    import os
    context = auth_utils.get_auth_context()
    principal = getattr(context, 'dh_user_principal', None)
    if not isinstance(principal, str) or not principal.strip():
        raise ValueError('Delegated user identity is unavailable for the DI tool')
    # DI needs the trusted effective principal on the target request, separately from RP signing.
    headers = {'accept': 'application/json', 'x-aidp-source': 'compute', 'dh-user-principal': principal}
    route = 'compute-resource-principal'
    public = urlsplit(endpoint)
    runtime_lake = os.environ.get('DATALAKE_ID')
    marker = '/dataLakes/'
    if marker in public.path:
        lake_id = public.path.split(marker, 1)[1].split('/', 1)[0]
        if runtime_lake and runtime_lake != lake_id:
            raise ValueError('Runtime data lake does not match the bound DI Agent')
    cache_read = method == 'GET' and '/deepinsights/cache/' in public.path
    query_post = method == 'POST' and '/deepinsights/agents/' in public.path
    if cache_read or query_post:
        # Query and full-result reads must share the verified execution identity.
        # Authorization failures never change the execution identity or signer.
        suffix = (r'cache/df_[A-Za-z0-9_]{1,240}' if cache_read
                  else r'agents/[A-Za-z0-9_-]{1,128}/a2a/chat')
        if (not re.fullmatch(r'/20240831/dataLakes/[^/]+/workspaces/[^/]+/deepinsights/'+suffix, public.path)
                or public.query or public.fragment
                or not runtime_lake or public.path.split('/workspaces/', 1)[1].split('/', 1)[0] != auth_utils.resolve_workspace_key()):
            raise ValueError('Full DI result requires the bound native workspace route')
        # LakeProxy verifies delegation before forwarding to DI or API-handler.
        # Select that route up front; an authorization failure never selects another route.
        managed_base = auth_utils.get_lakeproxy_endpoint(runtime_lake)
        if (not isinstance(managed_base, str) or not managed_base.isascii()
                or re.search(r'[\s\\\x00-\x1f\x7f]', managed_base)):
            raise ValueError('Native full DI result endpoint does not match the trusted lake scope')
        managed = urlsplit(managed_base)
        if (managed.scheme != 'https' or not managed.hostname
                or not re.fullmatch(r'[a-z0-9-]+(?:\.[a-z0-9-]+)*', managed.hostname)
                or not managed.hostname.endswith(('.oci.oc-test.com', '.oraclecloud.com'))
                or managed.port not in (None, 443) or managed.username or managed.password
                or managed.query or managed.fragment
                or managed.path.rstrip('/') != '/dataLakes/' + runtime_lake):
            raise ValueError('Native full DI result endpoint does not match the trusted lake scope')
        endpoint = managed.geturl().rstrip('/') + public.path
        route = 'native-lakeproxy-resource-principal'
    try:
        signer = oci.auth.signers.get_resource_principals_signer()
        if not callable(signer):
            raise ValueError('Missing resource-principal signer')
    except Exception:
        raise ValueError('Compute resource-principal identity is unavailable for the DI tool') from None
    session = requests.Session()
    try:
        with session.request(method, endpoint, json=packet, headers=headers,
                auth=signer,
                timeout=(10, 120), allow_redirects=False, stream=True) as response:
            if response.status_code != 200:
                diagnostic = {'transport': route, 'principalBytes': len(principal.encode())}
                raw = bytearray()
                for chunk in response.iter_content(4096):
                    raw.extend(chunk)
                    if len(raw) > 16384:break
                try:
                    error_code = json.loads(raw).get('code') if len(raw) <= 16384 else None
                    if isinstance(error_code, str) and re.fullmatch(r'[A-Za-z][A-Za-z0-9._-]{0,80}', error_code):
                        diagnostic['errorCode'] = error_code
                except (ValueError, AttributeError):pass
                return response.status_code, diagnostic
            raw = bytearray()
            for chunk in response.iter_content(65536):
                raw.extend(chunk)
                if len(raw) > MAX_BYTES:
                    raise ValueError('DI Agent response exceeds the data tool limit')
            return response.status_code, json.loads(raw)
    except ValueError:
        raise
    except Exception:
        # Transport exceptions can include signed URLs or headers.
        raise ValueError('DI Agent transport failed; no snapshot fallback') from None
    finally:
        session.close()
