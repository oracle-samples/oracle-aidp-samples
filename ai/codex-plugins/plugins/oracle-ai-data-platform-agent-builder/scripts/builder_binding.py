"""Validate the non-secret AIDP UI handoff; never authenticate or send requests."""
import argparse
import json
import os
from pathlib import Path
import re
from urllib.parse import urlsplit

MAX_BYTES = 16 * 1024
KIND = 'aidp.a2app.builder-binding'
IDENTIFIER = re.compile(r'[A-Za-z0-9][A-Za-z0-9_.:-]{0,511}\Z')


def object_fields(value, required, optional=()):
    if not isinstance(value, dict) or not required <= value.keys() or value.keys() - required - set(optional):
        raise ValueError('Binding fields do not match the supported non-secret schema')
    return value


def text(value, label, maximum=200, multiline=False):
    if not isinstance(value, str) or not 1 <= len(value.strip()) <= maximum:
        raise ValueError(label + ' must be bounded nonempty text')
    if any(ord(c) < 32 and not (multiline and c in '\n\r\t') for c in value):
        raise ValueError(label + ' contains unsupported control characters')
    return value.strip()


def identifier(value, label):
    value = text(value, label, 512)
    if not IDENTIFIER.fullmatch(value):
        raise ValueError(label + ' must be a selected resource identifier')
    return value


def normalize_binding(value):
    """Keep resource selection separate from credentials and local runtime settings."""
    value = object_fields(value, {'kind', 'schemaVersion', 'target', 'bindings', 'agent', 'builder'})
    if value['kind'] != KIND or type(value['schemaVersion']) is not int or value['schemaVersion'] != 1:
        raise ValueError('Unsupported builder binding kind or version')
    target = object_fields(value['target'], {'aiDataPlatformId', 'workbenchName', 'workspaceKey',
        'workspaceName', 'region'}, {'dataPlaneEndpoint'})
    selected = object_fields(value['bindings'], {'diAgentKey', 'diAgentName', 'agentComputeKey', 'agentComputeName'})
    agent = object_fields(value['agent'], {'displayName'}, {'description'})
    builder = object_fields(value['builder'], {'provider'})
    if not isinstance(builder['provider'], str) or builder['provider'] not in {'codex', 'claude'}:
        raise ValueError('Select codex or claude as the builder provider')
    normalized_target = {key: identifier(target[key], key) if key in {'aiDataPlatformId', 'workspaceKey', 'region'}
        else text(target[key], key) for key in ('aiDataPlatformId', 'workbenchName', 'workspaceKey', 'workspaceName', 'region')}
    if 'dataPlaneEndpoint' in target:
        endpoint = text(target['dataPlaneEndpoint'], 'dataPlaneEndpoint', 2048)
        parsed = urlsplit(endpoint)
        try:
            parsed.port
        except ValueError:
            raise ValueError('dataPlaneEndpoint has an invalid port') from None
        if (parsed.scheme != 'https' or not parsed.hostname or parsed.username is not None
                or parsed.password is not None or parsed.query or parsed.fragment
                or any(c.isspace() for c in endpoint)):
            raise ValueError('dataPlaneEndpoint must be an HTTPS service endpoint without credentials or query')
        normalized_target['dataPlaneEndpoint'] = endpoint.rstrip('/')
    result = {'kind': KIND, 'schemaVersion': 1, 'target': normalized_target,
        'bindings': {key: identifier(selected[key], key) if key.endswith('Key') else text(selected[key], key)
            for key in ('diAgentKey', 'diAgentName', 'agentComputeKey', 'agentComputeName')},
        'agent': {'displayName': text(agent['displayName'], 'displayName', 120)},
        'builder': {'provider': builder['provider']}}
    if 'description' in agent:
        if not isinstance(agent['description'], str) or len(agent['description']) > 2000:
            raise ValueError('description must be text of at most 2000 characters')
        if agent['description'].strip():
            result['agent']['description'] = text(agent['description'], 'description', 2000, multiline=True)
    try:
        size = len(json.dumps(result, ensure_ascii=False).encode())
    except UnicodeError:
        raise ValueError('Builder binding must contain valid Unicode text') from None
    if size > MAX_BYTES:
        raise ValueError('Builder binding exceeds the 16 KiB limit')
    return result


def _unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('Builder binding contains duplicate fields')
        result[key] = value
    return result


def _invalid_constant(_value):
    raise ValueError('Invalid JSON constant')


def read_binding(path):
    with Path(path).expanduser().open('rb') as source:
        data = source.read(MAX_BYTES + 1)
    if len(data) > MAX_BYTES:
        raise ValueError('Builder binding exceeds the 16 KiB limit')
    try:
        value = json.loads(data.decode('utf-8'), object_pairs_hook=_unique_pairs,
            parse_constant=_invalid_constant)
    except (UnicodeError, json.JSONDecodeError, RecursionError):
        raise ValueError('Builder binding must be UTF-8 JSON') from None
    return normalize_binding(value)


def publish_selection(binding):
    """The remaining publish path/model are discovered locally, not supplied by the browser."""
    return {'aiDataPlatformId': binding['target']['aiDataPlatformId'],
        'workspaceKey': binding['target']['workspaceKey'],
        'agentComputeKey': binding['bindings']['agentComputeKey']}


def import_binding(source, output):
    binding = read_binding(source)
    destination = Path(output).expanduser()
    destination.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    descriptor = os.open(destination, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, 'w', encoding='utf-8') as target:
        target.write(json.dumps(binding, indent=2, ensure_ascii=False) + '\n')
    return binding


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='command', required=True)
    for command in ('validate', 'import'):
        item = commands.add_parser(command)
        item.add_argument('binding', type=Path)
        if command == 'import':
            item.add_argument('--output', type=Path, required=True)
    args = parser.parse_args(argv)
    binding = import_binding(args.binding, args.output) if args.command == 'import' else read_binding(args.binding)
    print(json.dumps({'status': 'imported' if args.command == 'import' else 'valid',
        'binding': binding, 'publishSelection': publish_selection(binding)}, indent=2, ensure_ascii=False))


if __name__ == '__main__':
    try:
        main()
    except (OSError, ValueError) as error:
        raise SystemExit(str(error)) from None
