"""Describe saved LangGraph declarations without executing generated Python."""
import ast
from itertools import islice
import json
from pathlib import Path


def saved_graph(root):
    """Read only bounded saved source and tool metadata; never import the agent."""
    root = Path(root).resolve()
    paths = sorted(root.glob('*.py'))
    if len(paths) > 100:
        return {'graph': None, 'message': 'Saved source exceeds the graph inspection file limit.'}
    texts = {}
    total = 0
    try:
        for path in paths:
            if path.is_symlink() or path.stat().st_size > 2 * 1024 * 1024:
                raise ValueError('Unsafe or oversized source')
            total += path.stat().st_size
            if total > 8 * 1024 * 1024:
                raise ValueError('Source inspection limit')
            texts[path.name] = path.read_text(encoding='utf-8')
        candidates = [name for name, source in texts.items() if any(
            isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
            and node.func.attr == 'add_node' for node in ast.walk(ast.parse(source)))]
        if not candidates:
            return {'graph': None, 'message': 'No static graph declarations in this saved source bundle.'}
        entry = 'main.py' if 'main.py' in candidates else candidates[0]
        package_path = root / 'tool-package.json'
        package = {}
        if package_path.is_file():
            if package_path.is_symlink() or package_path.stat().st_size > 1024 * 1024:
                raise ValueError('Unsafe tool metadata')
            package = json.loads(package_path.read_text(encoding='utf-8'))
        if not isinstance(package, dict) or not isinstance(package.get('toolConfig', {}), dict):
            raise ValueError('Invalid saved tool metadata')
        tools = package.get('toolConfig', {}).get('tools', [])
        if not isinstance(tools, list) or any(not isinstance(tool, dict)
                or not isinstance(tool.get('toolClassName'), str) for tool in tools):
            raise ValueError('Invalid saved tool declarations')
        graph = describe_graph(texts[entry], package,
            {Path(name).stem: text for name, text in texts.items() if name != entry})
        if len(graph['nodes']) > 100 or len(graph['edges']) > 300:
            raise ValueError('Graph inspection limit')
        if len(candidates) > 1:
            graph['complete'] = False
            graph['note'] += ' Multiple graph declarations exist; this view shows ' + entry + '.'
        return {'graph': graph, 'source': entry}
    except (OSError, ValueError, TypeError, KeyError, SyntaxError, UnicodeError):
        return {'graph': None, 'message': 'Saved graph could not be inspected safely; inspect the source in AIDP.'}


def literal_iterations(loop):
    """Resolve simple literal registrations such as for name, handler in [...]."""
    variables = loop.target.elts if isinstance(loop.target, (ast.Tuple, ast.List)) else [loop.target]
    if (not all(isinstance(variable, ast.Name) for variable in variables)
            or not isinstance(loop.iter, (ast.Tuple, ast.List)) or len(loop.iter.elts) > 100):
        return None
    rows = []
    for item in loop.iter.elts:
        values = item.elts if isinstance(loop.target, (ast.Tuple, ast.List)) and isinstance(item, (ast.Tuple, ast.List)) else [item]
        if len(values) != len(variables) or not all(isinstance(value, (ast.Constant, ast.Name)) for value in values):
            return None
        rows.append(dict(zip((variable.id for variable in variables), values)))
    return rows


def graph_declarations(tree):
    attributes = {'add_node', 'add_edge', 'add_conditional_edges'}
    calls = [node for node in ast.walk(tree) if isinstance(node, ast.Call)
             and isinstance(node.func, ast.Attribute) and node.func.attr in attributes]
    declarations = set(calls)
    bindings_by_call = {}
    for loop in (node for node in ast.walk(tree) if isinstance(node, ast.For)):
        body_calls = [statement.value for statement in loop.body
                      if isinstance(statement, ast.Expr) and statement.value in declarations]
        rows = literal_iterations(loop) if len(body_calls) == len(loop.body) else None
        bindings_by_call.update(dict.fromkeys(body_calls, rows))
    for call in calls:
        rows = bindings_by_call.get(call, [{}])
        for bindings in rows if rows is not None else [None]:
            yield call, bindings


def describe_graph(source, package, helpers=None):
    tree = ast.parse(source)
    functions = {node.name: node for node in ast.walk(tree)
                 if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))}
    assigned = {target.id: node.value for node in ast.walk(tree) if isinstance(node, ast.Assign)
                for target in node.targets if isinstance(target, ast.Name)}
    aliases = {item.asname or item.name: item.name for node in ast.walk(tree)
               if isinstance(node, ast.ImportFrom) for item in node.names}
    nodes, edges = [], []
    complete = True
    helper_trees = {module: ast.parse(text) for module, text in (helpers or {}).items()}
    helper_functions = {module + '.' + node.name: node
                        for module, parsed in helper_trees.items()
                        for node in ast.walk(parsed)
                        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))}
    function_modules = {id(node): module for module, parsed in helper_trees.items()
                        for node in ast.walk(parsed)
                        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))}
    methods = {}
    trees = [tree, *helper_trees.values()]
    for cls in (node for parsed in trees for node in ast.walk(parsed) if isinstance(node, ast.ClassDef)):
        for method in cls.body:
            if isinstance(method, (ast.FunctionDef, ast.AsyncFunctionDef)):
                methods.setdefault(method.name, []).append(method)

    def symbol(value):
        if isinstance(value, ast.Name):
            return aliases.get(value.id, value.id)
        return value.attr if isinstance(value, ast.Attribute) else ''

    def uses_model(function, seen=None):
        seen = set() if seen is None else seen
        if id(function) in seen:
            return False
        seen.add(id(function))
        for node in ast.walk(function):
            if not isinstance(node, ast.Call):
                continue
            if symbol(node.func) in {'create_agent', 'init_oci_llm'}:
                return True
            called = (node.func.id if isinstance(node.func, ast.Name) else
                      node.func.value.id + '.' + node.func.attr
                      if isinstance(node.func, ast.Attribute) and isinstance(node.func.value, ast.Name) else '')
            module = function_modules.get(id(function))
            if module and isinstance(node.func, ast.Name):
                child = helper_functions.get(module + '.' + called)
            else:
                child = helper_functions.get(called) or functions.get(called)
            # Generated service objects can wrap model setup; follow unambiguous methods.
            if child is None and isinstance(node.func, ast.Attribute):
                matches = methods.get(node.func.attr, [])
                if len(matches) == 1:
                    child = matches[0]
            if child and uses_model(child, seen):
                return True
        return False

    def kind(handler, bindings=None, seen=None):
        bindings = {} if bindings is None else bindings
        handler = bound(handler, bindings)
        seen = set() if seen is None else seen
        if id(handler) in seen:
            return 'unknown'
        seen = seen | {id(handler)}
        function = functions.get(handler.id) if isinstance(handler, ast.Name) else None
        if function:
            if uses_model(function):
                return 'reasoning'
            return 'python'
        value = assigned.get(handler.id, handler) if isinstance(handler, ast.Name) else handler
        if isinstance(value, ast.Call):
            if symbol(value.func) == 'ToolNode':
                return 'tool'
            if symbol(value.func) in {'create_agent', 'init_oci_llm'}:
                return 'reasoning'
            factory = functions.get(value.func.id) if isinstance(value.func, ast.Name) else None
            if factory:
                if uses_model(factory):
                    return 'reasoning'
                parameters = [argument.arg for argument in factory.args.posonlyargs + factory.args.args]
                callbacks = dict(zip(parameters, value.args))
                callbacks.update({argument.arg: argument.value for argument in value.keywords if argument.arg})
                returned = {statement.value.id for statement in factory.body
                            if isinstance(statement, ast.Return) and isinstance(statement.value, ast.Name)}
                forwarded = {node.func.id for statement in factory.body
                             if isinstance(statement, (ast.FunctionDef, ast.AsyncFunctionDef))
                             and statement.name in returned for node in ast.walk(statement)
                             if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
                             and node.func.id in callbacks}
                kinds = [kind(callbacks[parameter], bindings, seen) for parameter in forwarded]
                if 'reasoning' in kinds:
                    return 'reasoning'
                return kinds[0] if kinds and len(set(kinds)) == 1 else 'unknown'
        return 'unknown'

    def bound(value, bindings):
        return bindings.get(value.id, value) if isinstance(value, ast.Name) else value

    def name(value, bindings):
        value = bound(value, bindings)
        if isinstance(value, ast.Constant) and isinstance(value.value, str):
            return value.value
        if isinstance(value, ast.Name) and value.id in {'START', 'END'}:
            return value.id
        return None

    def targets(value, bindings):
        if isinstance(value, ast.IfExp):
            return targets(value.body, bindings) + targets(value.orelse, bindings)
        if isinstance(value, ast.Dict):
            return [name(v, bindings) for v in value.values]
        if isinstance(value, (ast.Tuple, ast.List)):
            return [name(item, bindings) for item in value.elts]
        if isinstance(value, ast.Lambda):
            return targets(value.body, bindings)
        if isinstance(value, ast.Name) and value.id in functions:
            return [target for node in ast.walk(functions[value.id]) if isinstance(node, ast.Return)
                    for target in targets(node.value, {})]
        return [name(value, bindings)]

    calls = list(islice(graph_declarations(tree), 401))
    if len(calls) > 400:
        raise ValueError('Graph inspection limit')
    for call, bindings in calls:
        if call.func.attr != 'add_node':
            continue
        identifier = name(call.args[0], bindings) if bindings is not None and len(call.args) >= 2 else None
        if not identifier:
            complete = False
            continue
        value = bound(call.args[1], bindings)
        handler = value.id if isinstance(value, ast.Name) else ''
        function = functions.get(handler)
        nodes.append({'id': identifier, 'label': identifier.replace('_', ' ').title(),
                      'function': handler, 'line': function.lineno if function else None,
                      'kind': kind(value, bindings)})
    for call, bindings in calls:
        if call.func.attr not in {'add_edge', 'add_conditional_edges'} or len(call.args) < 2:
            continue
        origin = name(call.args[0], bindings) if bindings is not None else None
        if not origin:
            complete = False
            continue
        if call.func.attr == 'add_edge':
            destinations = [name(call.args[1], bindings)]
        if call.func.attr == 'add_conditional_edges':
            route = bound(call.args[1], bindings)
            path_map = call.args[2] if len(call.args) > 2 else next(
                (argument.value for argument in call.keywords if argument.arg == 'path_map'), route)
            destinations = targets(path_map, bindings)
            decision = 'decision:' + origin + ':' + str(call.lineno)
            while decision in {node['id'] for node in nodes} | {'START', 'END'}:
                decision += ':'
            # GRAPH-06: an Explain-only node represents the existing edge function.
            label = route.id.replace('_', ' ').title() if isinstance(route, ast.Name) else 'Decision'
            nodes.append({'id': decision, 'label': label, 'kind': 'decision',
                          'line': call.lineno, 'routing': ast.unparse(route),
                          'displayOnly': True})
            edges.append({'from': origin, 'to': decision, 'label': ''})
            origin = decision
        if not destinations or any(not destination for destination in destinations):
            complete = False
        for destination in dict.fromkeys(destinations):
            if destination:
                edges.append({'from': origin, 'to': destination, 'label': ''})
    ids = {node['id'] for node in nodes} | {'START', 'END'}
    complete = complete and all(edge['from'] in ids and edge['to'] in ids for edge in edges)
    exits = [{'id': 'END', 'label': 'END', 'kind': 'boundary'}] if any(
        edge['to'] == 'END' or edge['from'] == 'END' for edge in edges) else []
    return {'nodes': [{'id': 'START', 'label': 'START', 'kind': 'boundary'}, *nodes, *exits],
            'edges': edges, 'complete': complete,
            'tools': [{'class': item['toolClassName'], 'label': item.get('displayName', item['toolClassName'])}
                      for item in package.get('toolConfig', {}).get('tools', [])],
            'note': 'Decision nodes visually represent Python conditional-edge routing from saved source; they do not add runtime nodes. Python functions may invoke tools or models indirectly. Registered tool availability depends on the command. This is not an execution trace.'}
