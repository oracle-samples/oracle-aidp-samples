"""Saved-source inspection and the Explain-first HTTP path, without cloud calls."""
import json
from pathlib import Path
import sys
import tempfile
import threading
import unittest
from urllib.error import HTTPError
from urllib.request import ProxyHandler, Request, build_opener

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from agent_graph import describe_graph, saved_graph
from a2app_protocol import CATALOG, PROTOCOL
from config import load_configuration
from server import make_server


SOURCE = '''
from langchain.agents import create_agent
from langgraph.prebuilt import ToolNode
def display(state):
    return state
def reason(state):
    return create_agent(model=model, tools=tools)
builder.add_node('display', display)
builder.add_node('reason', reason)
builder.add_node('lookup', ToolNode([lookup]))
builder.add_conditional_edges(START, lambda state: 'reason' if state else 'display')
builder.add_edge('display', END)
builder.add_edge('reason', 'lookup')
builder.add_edge('lookup', END)
raise RuntimeError('source must not execute')
'''


class ExplainTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        (self.root / 'main.py').write_text(SOURCE)
        (self.root / 'tool-package.json').write_text(json.dumps({'toolConfig': {'tools': [
            {'toolClassName': 'Lookup', 'displayName': 'Bound lookup'}]}}))

    def test_saved_graph_classifies_nodes_and_conditional_decision_without_execution(self):
        result = saved_graph(self.root)
        graph = result['graph']
        self.assertTrue(graph['complete'])
        kinds = {node['id']: node['kind'] for node in graph['nodes']}
        self.assertEqual(kinds['reason'], 'reasoning')
        self.assertEqual(kinds['lookup'], 'tool')
        self.assertEqual(kinds['display'], 'python')
        decision, = [node for node in graph['nodes'] if node['kind'] == 'decision']
        self.assertTrue(decision['displayOnly'])
        self.assertIn({'from': 'START', 'to': decision['id'], 'label': ''}, graph['edges'])
        self.assertEqual(graph['tools'], [{'class': 'Lookup', 'label': 'Bound lookup'}])

    def test_helper_model_methods_and_dynamic_routes_are_reported_honestly(self):
        source = '''
async def reason(state):
    return await services.analyze(state)
builder.add_node('reason', reason)
builder.add_conditional_edges('reason', unresolved_route)
'''
        helper = '''
class Services:
    def model(self):
        return init_oci_llm(config)
    async def analyze(self, state):
        return await self.model().ainvoke(state)
'''
        graph = describe_graph(source, {}, {'services': helper})
        self.assertEqual(next(n['kind'] for n in graph['nodes'] if n['id'] == 'reason'), 'reasoning')
        self.assertFalse(graph['complete'])
        self.assertNotIn('END', [node['id'] for node in graph['nodes']])

    def test_literal_registration_loops_and_list_route_destinations(self):
        source = '''
def guard(function):
    async def execute(state):
        return await function(state)
    return execute
async def prepare(state):
    return state
async def evaluate(state):
    return state
def waiting(state):
    return state
def route(state):
    return state["destination"]
def build():
    for name, handler in [('prepare', prepare), ('evaluate', evaluate)]:
        graph.add_node(name, guard(handler))
    graph.add_node('waiting', waiting)
    graph.add_edge(START, 'waiting')
    graph.add_conditional_edges('waiting', route, ['prepare', 'evaluate'])
    for name in ('prepare', 'evaluate'):
        graph.add_conditional_edges(name, route, path_map=('waiting', 'receipt'))
    graph.add_node('receipt', waiting)
    for name in ['receipt']:
        graph.add_edge(name, 'waiting')
'''
        graph = describe_graph(source, {})
        self.assertTrue(graph['complete'])
        nodes = {node['id']: node for node in graph['nodes']}
        self.assertEqual(set(nodes) - {key for key in nodes if key.startswith('decision:')},
                         {'START', 'prepare', 'evaluate', 'waiting', 'receipt'})
        self.assertEqual(nodes['prepare']['kind'], 'python')
        self.assertEqual(nodes['evaluate']['kind'], 'python')
        destinations = {'waiting': {'prepare', 'evaluate'}, 'prepare': {'waiting', 'receipt'},
                        'evaluate': {'waiting', 'receipt'}}
        for entry, targets in destinations.items():
            decision, = [edge['to'] for edge in graph['edges']
                         if edge['from'] == entry and nodes[edge['to']]['kind'] == 'decision']
            self.assertEqual({edge['to'] for edge in graph['edges'] if edge['from'] == decision}, targets)
        self.assertIn({'from': 'receipt', 'to': 'waiting', 'label': ''}, graph['edges'])

    def test_wrapped_callbacks_keep_their_kind_in_direct_and_literal_loop_registrations(self):
        source = '''
def guard(function):
    async def execute(state):
        return await function(state)
    return execute
async def guide_case(state):
    return create_agent(model=model, tools=[]).invoke(state)
def display(state):
    return state
def unresolved_wrapper(function):
    return choose_handler(function)
graph.add_node('direct', guard(guide_case))
for name, handler in [('reason', guide_case), ('display', display)]:
    graph.add_node(name, guard(handler))
graph.add_node('unknown_callback', guard(external_handler))
graph.add_node('unknown_wrapper', unresolved_wrapper(guide_case))
'''
        kinds = {node['id']: node['kind'] for node in describe_graph(source, {})['nodes']}
        self.assertEqual(kinds['direct'], 'reasoning')
        self.assertEqual(kinds['reason'], 'reasoning')
        self.assertEqual(kinds['display'], 'python')
        self.assertEqual(kinds['unknown_callback'], 'unknown')
        self.assertEqual(kinds['unknown_wrapper'], 'unknown')

    def test_dynamic_registration_loop_stays_incomplete(self):
        graph = describe_graph('for name, handler in registry.items():\n    graph.add_node(name, handler)', {})
        self.assertFalse(graph['complete'])
        self.assertEqual([node['id'] for node in graph['nodes']], ['START'])

    def test_module_helper_follows_its_local_model_factory_without_execution(self):
        source = '''
def model(value):
    return value
async def reason_product(state):
    return await tool_implementation.recommend(state)
builder.add_node('reason_product', reason_product)
'''
        helper = '''
def model(config):
    return init_oci_llm(config)
async def recommend(config):
    return await model(config).ainvoke(config)
raise RuntimeError('helper source must not execute')
'''
        graph = describe_graph(source, {}, {'tool_implementation': helper})
        node, = [node for node in graph['nodes'] if node['id'] == 'reason_product']
        self.assertEqual(node['kind'], 'reasoning')

    def test_module_local_python_helpers_do_not_resolve_to_main_model_factory(self):
        source = '''
def model(config):
    return init_oci_llm(config)
def display(state):
    return helpers.read(state)
builder.add_node('display', display)
'''
        helper = '''
def model(value):
    return value
def read(value):
    return normalize(model(value))
def normalize(value):
    return read(value) if value.get('repeat') else value
raise RuntimeError('helper source must not execute')
'''
        graph = describe_graph(source, {}, {'helpers': helper})
        node, = [node for node in graph['nodes'] if node['id'] == 'display']
        self.assertEqual(node['kind'], 'python')

    def test_unsafe_source_and_missing_graph_are_visible_without_reading_config(self):
        (self.root / 'config.json').write_text('{"password":"private-test-marker"}')
        self.assertNotIn('private-test-marker', json.dumps(saved_graph(self.root)))
        (self.root / 'tool-package.json').write_text('[]')
        self.assertIsNone(saved_graph(self.root)['graph'])
        (self.root / 'main.py').unlink()
        self.assertIsNone(saved_graph(self.root)['graph'])
        (self.root / 'main.py').symlink_to(self.root / 'config.json')
        result = saved_graph(self.root)
        self.assertIsNone(result['graph'])
        self.assertNotIn('private-test-marker', json.dumps(result))

    def test_explain_can_be_first_link_but_graph_api_requires_its_cookie(self):
        definition = {'protocol': PROTOCOL, 'protocolVersion': 1, 'catalogId': CATALOG, 'components': [
            {'id': 'overview', 'label': 'Overview', 'contract': 'contracts/overview.md', 'actions': {
                'display': {'label': 'Display', 'handler': 'display', 'effect': 'read',
                    'inputSchema': {'type': 'object', 'properties': {}, 'additionalProperties': False}}}}]}
        (self.root / 'definition.json').write_text(json.dumps(definition))
        (self.root / 'contracts').mkdir()
        (self.root / 'contracts/overview.md').write_text('Show the saved overview.')
        values = {'endpoint': 'https://example.oraclecloud.com/agentendpoint/example/a2a',
            'agentKey': 'example', 'workspaceKey': 'workspace', 'runtimeRevision': 'revision',
            'definitionFile': 'definition.json', 'stateDirectory': 'state',
            'ociProfile': 'DEFAULT', 'region': 'example-region'}
        (self.root / 'client.json').write_text(json.dumps(values))
        config = load_configuration(self.root / 'client.json')
        class App:
            app_id = 'example'
        server = make_server(config, application=App())
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        opener = build_opener(ProxyHandler({}))
        with self.assertRaises(HTTPError) as failure:
            opener.open(server.client_url + '/api/explain')
        self.assertEqual(failure.exception.code, 403)
        failure.exception.close()
        with opener.open(server.client_url + '/explain') as reply:
            cookie = reply.headers['Set-Cookie'].split(';')[0]
            page = reply.read().decode()
        self.assertIn('/explain.mjs', page)
        self.assertIn('Show the saved overview.', page)
        headers = {'Cookie': cookie}
        with opener.open(Request(server.client_url + '/api/explain', headers=headers)) as reply:
            self.assertTrue(json.load(reply)['graph']['complete'])
        with self.assertRaises(HTTPError) as failure:
            opener.open(Request(server.client_url + '/api/explain', headers=headers | {'Origin': 'https://evil.example'}))
        self.assertEqual(failure.exception.code, 403)
        failure.exception.close()


if __name__ == '__main__':
    unittest.main()
