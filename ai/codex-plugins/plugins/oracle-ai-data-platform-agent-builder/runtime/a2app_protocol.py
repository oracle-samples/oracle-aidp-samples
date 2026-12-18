"""A2App v1 fixed command boundary, shared by packaging and native agents.

The initial schema profile is deliberately bounded: closed objects and primitive
fields. Unsupported schema keywords are rejected rather than partly enforced.
"""
from copy import deepcopy
from difflib import get_close_matches
import hashlib
import json
import math
import re

PROTOCOL = 'aidp.a2app'
CATALOG = 'https://aidp.local/catalogs/a2app-v2'
CATALOGS = {CATALOG, 'https://aidp.local/catalogs/a2app-v1'}
A2UI_MIME = 'application/json+a2ui'
APP_MIME = 'application/json+aidp-a2app'
A2UI_EXTENSION = 'https://a2ui.org/a2a-extension/a2ui/v0.8'
APP_METADATA = 'aidp.a2app'
ID = re.compile(r'[a-z][a-z0-9-]{0,63}')
APP_ACTIONS = {'describe', 'initialize', 'display_all'}


class ProtocolError(ValueError):
    def __init__(self, code, message, suggestions=None):
        super().__init__(message)
        self.code, self.suggestions = code, suggestions or []


def encoded(value):
    return json.dumps(value, sort_keys=True, allow_nan=False, separators=(',', ':'))


def schema_valid(schema):
    allowed = {'type', 'properties', 'required', 'additionalProperties', 'enum',
               'minimum', 'maximum', 'minLength', 'maxLength', 'description'}
    if (not isinstance(schema, dict) or set(schema) - allowed
            or not isinstance(schema.get('type'), str)
            or schema['type'] not in {'object', 'string', 'integer', 'number', 'boolean'}):
        raise ValueError('Unsupported A2App input schema; use the documented bounded profile')
    if schema['type'] == 'object':
        if schema.get('additionalProperties') is not False:
            raise ValueError('A2App input objects must reject additional properties')
        props = schema.get('properties', {})
        if not isinstance(props, dict) or len(props) > 20 or not set(schema.get('required', [])) <= props.keys():
            raise ValueError('Invalid action properties or required fields')
        for item in props.values():
            schema_valid(item)


def validate_value(value, schema, path='arguments'):
    kind = schema['type']
    valid = {'object': isinstance(value, dict), 'string': isinstance(value, str),
             'integer': type(value) is int, 'number': type(value) in {int, float},
             'boolean': type(value) is bool}[kind]
    if not valid or (kind == 'number' and not math.isfinite(value)):
        raise ProtocolError('INVALID_ARGUMENTS', path + ' must be ' + kind)
    if kind == 'object':
        props = schema.get('properties', {})
        if set(value) - props.keys() or not set(schema.get('required', [])) <= value.keys():
            raise ProtocolError('INVALID_ARGUMENTS', path + ' has missing or unknown fields')
        for key, item in value.items():
            validate_value(item, props[key], path + '.' + key)
    if 'enum' in schema and value not in schema['enum']:
        raise ProtocolError('INVALID_ARGUMENTS', path + ' is not an allowed choice')
    if kind == 'string' and not schema.get('minLength', 0) <= len(value) <= schema.get('maxLength', 4000):
        raise ProtocolError('INVALID_ARGUMENTS', path + ' has invalid length')
    if kind in {'integer', 'number'} and not schema.get('minimum', -math.inf) <= value <= schema.get('maximum', math.inf):
        raise ProtocolError('INVALID_ARGUMENTS', path + ' is outside its bounds')


def _bounded_text(value, maximum):
    return (isinstance(value, str) and 0 < len(value.strip()) <= maximum
            and not any(ord(character) < 32 for character in value))


def _result_schema(schema, depth=0):
    """Prepared outputs allow bounded arrays without widening command inputs."""
    if not isinstance(schema, dict) or depth > 8:
        raise ValueError('Invalid preparation result schema')
    common = {'type', 'description', 'enum'}
    kind = schema.get('type')
    if not isinstance(kind, str):
        raise ValueError('Invalid preparation result schema type')
    if kind == 'object':
        allowed = common | {'properties', 'required', 'additionalProperties'}
        props, required = schema.get('properties', {}), schema.get('required', [])
        if (schema.get('additionalProperties') is not False or not isinstance(props, dict)
                or len(props) > 50 or any(not _bounded_text(key, 120) for key in props)
                or not isinstance(required, list) or any(not isinstance(key, str) for key in required)
                or len(set(required)) != len(required) or not set(required) <= props.keys()):
            raise ValueError('Preparation result objects require declared fields')
        for child in props.values():
            _result_schema(child, depth + 1)
    elif kind == 'array':
        allowed = common | {'items', 'minItems', 'maxItems'}
        if (type(schema.get('maxItems')) is not int or not 0 <= schema['maxItems'] <= 1000000
                or type(schema.get('minItems', 0)) is not int
                or not 0 <= schema.get('minItems', 0) <= schema['maxItems']):
            raise ValueError('Preparation result arrays require a bounded maxItems')
        _result_schema(schema.get('items'), depth + 1)
    elif kind in {'string', 'integer', 'number', 'boolean', 'null'}:
        allowed = common | ({'minLength', 'maxLength'} if kind == 'string' else
                            {'minimum', 'maximum'} if kind in {'integer', 'number'} else set())
    else:
        raise ValueError('Unsupported preparation result schema type')
    if set(schema) - allowed:
        raise ValueError('Unsupported preparation result schema fields')
    if 'description' in schema and not _bounded_text(schema['description'], 2000):
        raise ValueError('Invalid preparation result description')
    if 'enum' in schema and (not isinstance(schema['enum'], list) or not 1 <= len(schema['enum']) <= 100):
        raise ValueError('Invalid preparation result enum')
    for lower, upper in [('minimum', 'maximum'), ('minLength', 'maxLength')]:
        for key in (lower, upper):
            if key in schema and (type(schema[key]) not in {int, float}
                    or not math.isfinite(schema[key]) or key.endswith('Length') and
                    (type(schema[key]) is not int or schema[key] < 0)):
                raise ValueError('Invalid preparation result bound')
        if lower in schema and upper in schema and schema[lower] > schema[upper]:
            raise ValueError('Invalid preparation result bound order')


def validate_prepared_result(value, schema, path='result'):
    """Validate complete output before publishing an artifact; never coerce values."""
    _result_schema(schema)
    _prepared_value(value, schema, path)
    return value


def _prepared_value(value, schema, path):
    kind = schema['type']
    if kind == 'array':
        if (not isinstance(value, list)
                or not schema.get('minItems', 0) <= len(value) <= schema['maxItems']):
            raise ValueError(path + ' must be a bounded array')
        for index, item in enumerate(value):
            _prepared_value(item, schema['items'], path + '[' + str(index) + ']')
    elif kind == 'null':
        if value is not None:
            raise ValueError(path + ' must be null')
    elif kind == 'object':
        properties = schema.get('properties', {})
        if (not isinstance(value, dict) or set(value) - properties.keys()
                or not set(schema.get('required', [])) <= value.keys()):
            raise ValueError(path + ' has missing or unknown fields')
        for key, item in value.items():
            _prepared_value(item, properties[key], path + '.' + key)
    else:
        validate_value(value, schema, path)
    if 'enum' in schema and value not in schema['enum']:
        raise ValueError(path + ' is not an allowed choice')


def _preparation_action(reference, component_id, components):
    if not isinstance(reference, str):
        raise ValueError('Preparation action references must be strings')
    parts = reference.split('.')
    if len(parts) == 1:
        target, name = component_id, parts[0]
    elif len(parts) == 2:
        target, name = parts
    else:
        raise ValueError('Preparation action references use component.action')
    if target not in components or name not in components[target]['actions']:
        raise ValueError('Preparation action reference does not exist')
    return components[target]['actions'][name]


def _preparation_valid(preparation, component_id, components):
    required = {'version', 'prepareAction', 'statusAction', 'steps'}
    if (not isinstance(preparation, dict) or not required <= preparation.keys()
            or set(preparation) - required - {'interactiveBudgetSeconds'}
            or type(preparation['version']) is not int or preparation['version'] != 1
            or type(preparation.get('interactiveBudgetSeconds', 10)) not in {int, float}
            or not 0 < preparation.get('interactiveBudgetSeconds', 10) <= 10):
        raise ValueError('Invalid preparation plan or usable-result budget (maximum 10 seconds)')
    prepare = _preparation_action(preparation['prepareAction'], component_id, components)
    status = _preparation_action(preparation['statusAction'], component_id, components)
    if prepare['effect'] != 'process' or status['effect'] != 'read':
        raise ValueError('Preparation requires declared process and read status actions')
    steps = preparation['steps']
    if not isinstance(steps, list) or not 1 <= len(steps) <= 50:
        raise ValueError('Preparation requires a bounded list of steps')
    step_fields = {'id', 'description', 'handler', 'inputs', 'dependsOn', 'triggers',
                   'freshnessSeconds', 'estimatedSeconds', 'measuredSeconds', 'estimateBasis',
                   'resultSchema', 'storage'}
    by_id = {}
    for step in steps:
        if (not isinstance(step, dict) or not step_fields <= step.keys()
                or set(step) - step_fields - {'durationRangeSeconds'}
                or not isinstance(step['id'], str) or not ID.fullmatch(step['id']) or step['id'] in by_id
                or not _bounded_text(step['description'], 2000)
                or not isinstance(step['handler'], str) or not re.fullmatch(r'[a-z][a-z0-9_]{0,63}', step['handler'])
                or not _bounded_text(step['estimateBasis'], 1000)
                or type(step['freshnessSeconds']) is not int or step['freshnessSeconds'] < 0):
            raise ValueError('Invalid preparation step')
        by_id[step['id']] = step
        for key in ('inputs', 'dependsOn', 'triggers'):
            values = step[key]
            if (not isinstance(values, list) or len(values) > 50
                    or any(not isinstance(item, str) for item in values) or len(set(values)) != len(values)):
                raise ValueError('Preparation step references must be unique strings')
        if not set(step['inputs']) <= prepare['inputSchema'].get('properties', {}).keys():
            raise ValueError('Preparation inputs must be declared by the prepare action')
        if not step['triggers']:
            raise ValueError('Preparation triggers must name supported events or actions')
        for trigger in step['triggers']:
            if trigger in {'startup', 'manual', 'scheduled'}:
                continue
            if not trigger.startswith('action:'):
                raise ValueError('Preparation triggers must name supported events or actions')
            _preparation_action(trigger[7:], component_id, components)
        for key in ('estimatedSeconds', 'measuredSeconds'):
            duration = step[key]
            if duration is not None and (type(duration) not in {int, float}
                    or not math.isfinite(duration) or duration < 0):
                raise ValueError('Preparation durations must be nonnegative finite numbers or null')
        if 'durationRangeSeconds' in step:
            duration_range = step['durationRangeSeconds']
            if (not isinstance(duration_range, dict) or set(duration_range) != {'minimum', 'maximum'}
                    or any(type(duration_range[key]) not in {int, float}
                        or not math.isfinite(duration_range[key]) for key in duration_range)
                    or not 0 <= duration_range['minimum'] <= duration_range['maximum']
                    or step['estimatedSeconds'] is not None and not
                        duration_range['minimum'] <= step['estimatedSeconds'] <= duration_range['maximum']):
                raise ValueError('Preparation duration range must bound any point estimate')
        storage = step['storage']
        if (not isinstance(storage, dict) or set(storage) != {'kind', 'reference'}
                or not isinstance(storage['kind'], str)
                or storage['kind'] not in {'checkpoint', 'artifact'}
                or not _bounded_text(storage['reference'], 1024)):
            raise ValueError('Preparation storage requires a kind and private reference')
        _result_schema(step['resultSchema'])
    visited, pending = set(), set()
    def visit(identifier):
        if identifier not in by_id or identifier in pending:
            raise ValueError('Preparation dependencies must exist and form an acyclic graph')
        if identifier in visited:
            return
        pending.add(identifier)
        for dependency in by_id[identifier]['dependsOn']:
            visit(dependency)
        pending.remove(identifier)
        visited.add(identifier)
    for identifier in by_id:
        visit(identifier)


def validate_action_trigger(action):
    """Selection events may invoke only declared read actions on primitive inputs."""
    if 'trigger' not in action:
        return None
    trigger = action['trigger']
    if not isinstance(trigger, dict) or not isinstance(trigger.get('type'), str):
        raise ValueError('Invalid action trigger')
    kind = trigger['type']
    if kind not in {'button-click', 'form-submit', 'selection-change'}:
        raise ValueError('Unsupported action trigger type')
    expected = {'type', 'input'} if kind == 'selection-change' else {'type'}
    if set(trigger) != expected:
        raise ValueError('Invalid action trigger fields')
    if kind == 'selection-change':
        field = trigger['input']
        properties = action['inputSchema'].get('properties', {})
        if (action['effect'] != 'read' or not isinstance(field, str) or not field
                or field in {'__proto__', 'constructor', 'prototype'} or field not in properties
                or properties[field]['type'] not in {'string', 'integer', 'number', 'boolean'}):
            raise ValueError('Selection changes require a read action and declared primitive input')
    return trigger


def validate_definition(value):
    fields = {'protocol', 'protocolVersion', 'catalogId', 'components'}
    if (not isinstance(value, dict) or not fields <= value.keys()
            or set(value) - fields - {'definitionVersion'}
            or 'definitionVersion' in value and
                (type(value['definitionVersion']) is not int or value['definitionVersion'] != 2)
            or value['protocol'] != PROTOCOL or type(value['protocolVersion']) is not int
            or value['protocolVersion'] != 1 or value['catalogId'] not in CATALOGS
            or not isinstance(value['components'], list) or not 1 <= len(value['components']) <= 20):
        raise ValueError('Invalid A2App definition')
    ids = set()
    for component in value['components']:
        component_fields = {'id', 'label', 'contract', 'actions'}
        if (not isinstance(component, dict) or not component_fields <= component.keys()
                or set(component) - component_fields - ({'dataPreparation'} if value.get('definitionVersion') == 2 else set())
                or not isinstance(component['id'], str) or not ID.fullmatch(component['id'])
                or component['id'] in ids or not isinstance(component['label'], str)
                or not 1 <= len(component['label']) <= 120
                or not re.fullmatch(r'contracts/[a-z0-9-]+\.md', component['contract'])
                or not isinstance(component['actions'], dict) or not 1 <= len(component['actions']) <= 20
                or 'display' not in component['actions']):
            raise ValueError('Invalid or duplicate A2App component')
        ids.add(component['id'])
        for name, action in component['actions'].items():
            if (not ID.fullmatch(name) or set(action) - {'label', 'handler', 'effect', 'inputSchema', 'parentAction', 'trigger'}
                    or not {'label', 'handler', 'effect', 'inputSchema'} <= action.keys()
                    or not isinstance(action['label'], str) or not 1 <= len(action['label']) <= 120
                    or not re.fullmatch(r'[a-z][a-z0-9_]{0,63}', action['handler'])
                    or action['effect'] not in {'read', 'process', 'artifact'}):
                raise ValueError('Invalid action definition')
            schema_valid(action['inputSchema'])
            validate_action_trigger(action)
            seen = {name}; current = action
            while 'parentAction' in current:
                parent = current['parentAction']
                if not isinstance(parent, str) or parent not in component['actions'] or parent in seen:
                    raise ValueError('Action hierarchy requires existing parents and no cycles')
                seen.add(parent); current = component['actions'][parent]
    components = {component['id']: component for component in value['components']}
    for component in value['components']:
        if 'dataPreparation' in component:
            _preparation_valid(component['dataPreparation'], component['id'], components)
    return value


def public_definition(definition):
    result = deepcopy(definition)
    for component in result['components']:
        for action in component['actions'].values():
            action.pop('handler')
        if 'dataPreparation' in component:
            preparation = component['dataPreparation']
            preparation.setdefault('interactiveBudgetSeconds', 10)
            for step in preparation['steps']:
                step.pop('handler')
                step['storage'].pop('reference')
    return result


def parse_request(raw):
    if isinstance(raw, dict) and raw.get('kind') == 'data':
        raw = request_from_part(raw)
    if isinstance(raw, str):
        if len(raw) > 32000:
            raise ProtocolError('INVALID_REQUEST', 'Request exceeds the A2App size limit')
        try:
            value = json.loads(raw)
        except ValueError:
            if raw.lstrip().startswith(('{', 'Component:')):
                raise ProtocolError('INVALID_REQUEST', 'Use an A2App JSON command or ordinary chat text') from None
            value = {'protocol': PROTOCOL, 'protocolVersion': 1, 'type': 'chat',
                     'requestId': 'native-chat', 'channel': 'chat', 'text': raw}
    else:
        value = raw
    required = {'protocol', 'protocolVersion', 'type', 'requestId', 'channel'}
    if not isinstance(value, dict) or not required <= value.keys():
        raise ProtocolError('INVALID_REQUEST', 'Missing A2App envelope fields')
    if value['protocol'] != PROTOCOL or type(value['protocolVersion']) is not int or value['protocolVersion'] != 1:
        raise ProtocolError('UNSUPPORTED_VERSION', 'This agent supports aidp.a2app version 1')
    if (value['channel'] not in {'ui', 'cli', 'chat'} or not isinstance(value['requestId'], str)
            or not 1 <= len(value['requestId']) <= 100):
        raise ProtocolError('INVALID_REQUEST', 'Invalid channel or request ID')
    if value['type'] == 'chat':
        allowed = required | {'text', 'context', 'definitionRevision'}
        if set(value) - allowed or not isinstance(value.get('text'), str) or not 1 <= len(value['text'].strip()) <= 4000:
            raise ProtocolError('INVALID_REQUEST', 'Chat requires bounded text')
        if 'context' in value and (not isinstance(value['context'], dict)
                or set(value['context']) - {'componentId', 'runId', 'view'}):
            raise ProtocolError('INVALID_REQUEST', 'Invalid chat context')
        context = value.get('context', {})
        if 'view' in context:
            view = context['view']
            if (not isinstance(context.get('componentId'), str) or not ID.fullmatch(context['componentId'])
                    or not isinstance(view, dict) or len(view) > 12 or any(
                        not isinstance(key, str) or not re.fullmatch(r'[A-Za-z][A-Za-z0-9_-]{0,63}', key)
                        or not (isinstance(item, str) and len(item) <= 256
                                or type(item) is bool
                                or type(item) is int and abs(item) <= 9007199254740991
                                or type(item) is float and math.isfinite(item))
                        for key, item in view.items())):
                raise ProtocolError('INVALID_REQUEST', 'Invalid chat view context')
        return value
    required |= {'componentId', 'actionId', 'arguments'}
    if (value['type'] != 'command' or not required <= value.keys()
            or set(value) - (required | {'definitionRevision', 'idempotencyKey', 'process', 'presentation'})
            or not isinstance(value['componentId'], str) or not isinstance(value['actionId'], str)
            or not isinstance(value['arguments'], dict)):
        raise ProtocolError('INVALID_REQUEST', 'Use a typed component/action command')
    if 'presentation' in value and value['presentation'] not in [{'a2uiVersion':'0.8','catalogId':c} for c in CATALOGS]:
        raise ProtocolError('UNSUPPORTED_PRESENTATION', 'Use the advertised A2UI 0.8 catalog')
    if 'process' in value and (not isinstance(value['process'], dict)
            or set(value['process']) - {'runId', 'expectedStateVersion'}
            or ('expectedStateVersion' in value['process'] and
                (type(value['process']['expectedStateVersion']) is not int or value['process']['expectedStateVersion'] < 1))):
        raise ProtocolError('INVALID_REQUEST', 'Invalid process reference/version')
    return value


def request_from_part(part):
    """Standard A2UI events carry business arguments; only app policy is extra."""
    metadata = part.get('metadata') or {}
    if not isinstance(metadata, dict):
        raise ProtocolError('INVALID_REQUEST', 'Part metadata must be an object')
    if metadata.get('mimeType') == APP_MIME:
        return part.get('data')
    if metadata.get('mimeType') != A2UI_MIME:
        raise ProtocolError('INVALID_REQUEST', 'Unsupported structured content type')
    value = part.get('data')
    if not isinstance(value, dict) or set(value) != {'userAction'}:
        raise ProtocolError('INVALID_REQUEST', 'Expected an A2UI userAction')
    event = value['userAction']
    if (not isinstance(event, dict) or set(event) != {'name', 'surfaceId', 'sourceComponentId', 'timestamp', 'context'}
            or any(not isinstance(event[k], str) or not 1 <= len(event[k]) <= 200 for k in ('name','surfaceId','sourceComponentId','timestamp'))
            or not isinstance(event['context'], dict)):
        raise ProtocolError('INVALID_REQUEST', 'Invalid A2UI userAction fields')
    from datetime import datetime
    try:
        if datetime.fromisoformat(event['timestamp'].replace('Z', '+00:00')).tzinfo is None:
            raise ValueError()
    except ValueError:
        raise ProtocolError('INVALID_REQUEST', 'A2UI timestamp requires an ISO date and timezone') from None
    component, separator, action = event['name'].rpartition('.')
    if not separator or component != event['surfaceId']:
        raise ProtocolError('INVALID_REQUEST', 'Action name must identify its business surface')
    extra = metadata.get(APP_METADATA)
    allowed = {'protocolVersion','requestId','channel','definitionRevision','idempotencyKey','process','presentation','interruptId'}
    if not isinstance(extra, dict) or set(extra) - allowed:
        raise ProtocolError('INVALID_REQUEST', 'Missing or unknown application action metadata')
    return {'protocol':PROTOCOL, 'type':'command', 'componentId':component,
            'actionId':action, 'arguments':event['context'], **{k:v for k,v in extra.items() if k!='interruptId'}}


def request_part(request, *, event=None, interrupt_id=None):
    """A2A DataPart encoding; no JSON hidden inside a text prompt."""
    if event is not None:
        meta = {k:v for k,v in request.items() if k not in {'protocol','type','componentId','actionId','arguments'}}
        if interrupt_id is not None: meta['interruptId'] = interrupt_id
        return {'kind':'data','data':event,'metadata':{'mimeType':A2UI_MIME,APP_METADATA:meta}}
    metadata = {'mimeType':APP_MIME}
    if interrupt_id is not None: metadata[APP_METADATA] = {'interruptId':interrupt_id}
    return {'kind':'data','data':request,'metadata':metadata}


def native_input(raw, parts):
    """Preserve the native runtime's original Parts and reject ambiguous inputs."""
    values = [p.model_dump() if hasattr(p,'model_dump') else p for p in (parts or [])]
    data = [p for p in values if p.get('kind') == 'data']
    if not data:
        return raw, False
    if len(data) != 1 or any(p.get('kind') != 'data' for p in values):
        raise ProtocolError('INVALID_REQUEST', 'Send one structured command per turn')
    request = parse_request(data[0])
    extra = (data[0].get('metadata') or {}).get(APP_METADATA) or {}
    if not isinstance(extra,dict):
        raise ProtocolError('INVALID_REQUEST', 'Application metadata must be an object')
    receipt = extra.get('interruptId')
    return ({'request':request,'interruptId':receipt} if receipt else request), True


def response_parts(value):
    """Business results and A2UI messages remain separate typed A2A parts."""
    business = {k:v for k,v in value.items() if k!='presentation'}
    return [{'kind':'data','data':business,'metadata':{'mimeType':APP_MIME}},
        *[{'kind':'data','data':message,'metadata':{'mimeType':A2UI_MIME}}
          for message in value.get('presentation',{}).get('a2ui',[])]]


def resolve(request, definition, revision):
    if request.get('presentation',{}).get('catalogId',definition['catalogId']) != definition['catalogId']:
        raise ProtocolError('UNSUPPORTED_PRESENTATION', 'Requested catalog differs from the agent definition')
    if request.get('definitionRevision', revision) != revision:
        raise ProtocolError('REVISION_MISMATCH', 'Reload the agent definition before issuing commands')
    if request['type'] == 'chat':
        context = request.get('context', {})
        if 'view' in context and not any(c['id'] == context['componentId'] for c in definition['components']):
            raise ProtocolError('UNKNOWN_COMPONENT', 'The chat view is outside the current agent definition')
        return None
    component_id, action_id = request['componentId'], request['actionId']
    if component_id == '@app':
        if action_id not in APP_ACTIONS:
            raise ProtocolError('UNKNOWN_ACTION', 'Unknown application action', sorted(APP_ACTIONS))
        validate_value(request['arguments'], {'type': 'object', 'properties': {}, 'additionalProperties': False})
        return None
    if request.get('definitionRevision') != revision:
        raise ProtocolError('REVISION_MISMATCH', 'Component commands require the current definitionRevision')
    components = {c['id']: c for c in definition['components']}
    if component_id not in components:
        raise ProtocolError('UNKNOWN_COMPONENT', 'Unknown component: ' + component_id,
                            get_close_matches(component_id, components, n=3, cutoff=.4))
    actions = components[component_id]['actions']
    if action_id not in actions:
        raise ProtocolError('UNKNOWN_ACTION', 'Unknown action: ' + action_id,
                            get_close_matches(action_id, actions, n=3, cutoff=.4))
    action = actions[action_id]
    validate_value(request['arguments'], action['inputSchema'])
    if action['effect'] != 'read':
        key = request.get('idempotencyKey')
        if not isinstance(key, str) or not re.fullmatch(r'[A-Za-z0-9-]{8,100}', key):
            raise ProtocolError('INVALID_REQUEST', 'State changes require an idempotency key')
    if action['effect'] == 'process' or action['effect'] == 'artifact' and 'process' in request:
        if type(request.get('process', {}).get('expectedStateVersion')) is not int:
            raise ProtocolError('STALE_STATE', 'Refresh and supply the current process version')
    return action


def response(request, revision, *, status='ok', result=None, message='', **fields):
    value = {'protocol': PROTOCOL, 'protocolVersion': 1, 'requestId': request.get('requestId', 'invalid-request'),
             'definitionRevision': revision, 'status': status, 'message': message, **fields}
    if request.get('type') == 'command':
        value.update(componentId=request['componentId'], actionId=request['actionId'])
    if result is not None:
        value['result'] = result
    encoded(value)
    return value


def error_response(request, revision, error):
    return response(request, revision, status='error', message=str(error),
                    error={'code': error.code, 'message': str(error), 'suggestions': error.suggestions})


def command_id(request):
    """Receipts bind semantic content, not the per-attempt transport request ID."""
    return request.get('idempotencyKey') or hashlib.sha256(encoded(request).encode()).hexdigest()[:32]
