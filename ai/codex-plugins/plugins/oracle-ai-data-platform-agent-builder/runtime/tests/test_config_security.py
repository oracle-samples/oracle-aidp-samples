"""Endpoint boundary regressions; no OCI credentials or network requests."""
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from a2app_protocol import CATALOG, PROTOCOL
from config import load_configuration


class EndpointSecurityTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        definition = {'protocol': PROTOCOL, 'protocolVersion': 1, 'catalogId': CATALOG,
            'components': [{'id': 'dashboard', 'label': 'Dashboard', 'contract': 'contracts/dashboard.md',
                'actions': {'display': {'label': 'Display', 'handler': 'display', 'effect': 'read',
                    'inputSchema': {'type': 'object', 'properties': {}, 'additionalProperties': False}}}}]}
        (self.root / 'definition.json').write_text(json.dumps(definition))
        self.endpoint = 'https://gateway.aidp.region.oraclecloud.com/agentendpoint/test-agent/a2a'
        self.values = {'endpoint': self.endpoint, 'agentKey': 'test-agent', 'workspaceKey': 'test-workspace',
            'runtimeRevision': 'test-revision', 'definitionFile': 'definition.json', 'stateDirectory': 'state',
            'ociProfile': 'DEFAULT', 'region': 'test-region'}

    def load(self, **changes):
        path = self.root / 'CLIENT.json'
        path.write_text(json.dumps(self.values | changes))
        return load_configuration(path)

    def test_backslash_and_ambiguous_authorities_are_rejected_before_client_state_is_created(self):
        endpoints = [
            'https://attacker.example\\.oraclecloud.com/a2a',
            'https://attacker.example%5c.oraclecloud.com/a2a',
            'https://attacker.example%2e.oraclecloud.com/a2a',
            'https://attacker.example\u3002.oraclecloud.com/a2a',
            'https://gateway..oraclecloud.com/a2a',
            'https://-gateway.oraclecloud.com/a2a',
            'https://gateway-.oraclecloud.com/a2a',
            'https://gateway.oraclecloud.com:0443/a2a',
            'https://gateway.oraclecloud.com\n/a2a',
            '\x00https://gateway.oraclecloud.com/a2a',
            'https://gateway.oraclecloud.com/a2a ',
        ]
        for endpoint in endpoints:
            with self.subTest(endpoint=endpoint), self.assertRaises(ValueError):
                self.load(endpoint=endpoint)
        self.assertFalse((self.root / 'state').exists())

    def test_expected_hostname_must_itself_be_an_exact_dns_hostname(self):
        for hostname in ('gateway..internal', '-gateway.internal', 'gateway-.internal', 'gateway.internal.'):
            with self.subTest(hostname=hostname), self.assertRaises(ValueError):
                self.load(endpoint='https://' + hostname + '/a2a', expectedHostname=hostname)

    def test_legitimate_oci_hosts_and_explicit_private_override_remain_supported(self):
        for endpoint, options in [
                (self.endpoint, {}),
                ('https://Gateway.AIDP.Region.OracleCloud.Com:443/agentendpoint/test-agent/a2a', {}),
                ('https://gateway.private.example/a2a', {'expectedHostname': 'gateway.private.example'}),
                ('https://127.0.0.1:443/a2a', {'expectedHostname': '127.0.0.1'}),
        ]:
            with self.subTest(endpoint=endpoint):
                self.assertEqual(self.load(endpoint=endpoint, **options).endpoint, endpoint)
        with self.assertRaises(ValueError):
            self.load(endpoint='https://other.private.example/a2a', expectedHostname='gateway.private.example')

    def test_agent_card_rejects_backslashes_controls_and_cross_origin_urls(self):
        for card in (self.endpoint + '/\\card.json', self.endpoint + '/\ncard.json',
                self.endpoint + '/card.json ',
                'https://other.oraclecloud.com/agentendpoint/test-agent/a2a/card.json'):
            with self.subTest(card=card), self.assertRaises(ValueError):
                self.load(agentCardUrl=card)
        card = self.endpoint + '/.well-known/agent-card.json'
        self.assertEqual(self.load(agentCardUrl=card).values['agentCardUrl'], card)


if __name__ == '__main__':
    unittest.main()
