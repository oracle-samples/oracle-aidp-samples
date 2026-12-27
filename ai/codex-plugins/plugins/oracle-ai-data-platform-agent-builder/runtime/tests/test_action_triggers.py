"""Action trigger contracts and generated controls; no runtime/network calls."""
from copy import deepcopy
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from a2app_protocol import CATALOG, PROTOCOL, public_definition, validate_definition
from a2ui_components import action_nodes, literal, node, surface_messages


def definition():
    return {'protocol': PROTOCOL, 'protocolVersion': 1, 'catalogId': CATALOG,
            'components': [{'id': 'overview', 'label': 'Overview', 'contract': 'contracts/overview.md',
                'actions': {'display': {'label': 'Choose month', 'handler': 'display', 'effect': 'read',
                    'inputSchema': {'type': 'object', 'additionalProperties': False,
                                    'properties': {'month': {'type': 'string'}}}}}}]}


def component(value):
    return value['components'][0]


def action(value):
    return component(value)['actions']['display']


class ActionTriggerDefinitionTests(unittest.TestCase):
    def test_optional_and_explicit_triggers_preserve_public_contract_without_handlers(self):
        legacy = definition()
        validate_definition(legacy)
        self.assertNotIn('trigger', public_definition(legacy)['components'][0]['actions']['display'])
        for trigger in ({'type': 'button-click'}, {'type': 'form-submit'},
                        {'type': 'selection-change', 'input': 'month'}):
            value = definition()
            action(value)['trigger'] = deepcopy(trigger)
            original = deepcopy(value)
            self.assertIs(validate_definition(value), value)
            exposed = public_definition(value)['components'][0]['actions']['display']
            self.assertEqual(exposed['trigger'], trigger)
            self.assertNotIn('handler', exposed)
            exposed['trigger']['type'] = 'changed-copy'
            self.assertEqual(value, original)

    def test_malformed_or_unknown_trigger_fields_are_rejected(self):
        malformed = [None, False, [], 'button-click', {}, {'type': None}, {'type': []},
            {'type': 'unknown'}, {'type': 'button-click', 'input': 'month'},
            {'type': 'form-submit', 'input': 'month'}, {'type': 'selection-change'},
            {'type': 'selection-change', 'input': None}, {'type': 'selection-change', 'input': []},
            {'type': 'selection-change', 'input': 'month', 'onMount': True}]
        for trigger in malformed:
            value = definition()
            action(value)['trigger'] = trigger
            with self.subTest(trigger=trigger), self.assertRaises(ValueError):
                validate_definition(value)

    def test_selection_change_requires_read_effect_and_a_declared_primitive_input(self):
        for effect in ['process', 'artifact']:
            value = definition()
            action(value).update(effect=effect, trigger={'type': 'selection-change', 'input': 'month'})
            with self.subTest(effect=effect), self.assertRaises(ValueError):
                validate_definition(value)
        for field in ['missing', '']:
            value = definition()
            action(value)['trigger'] = {'type': 'selection-change', 'input': field}
            with self.subTest(field=field), self.assertRaises(ValueError):
                validate_definition(value)
        value = definition()
        action(value)['inputSchema']['properties']['month'] = {
            'type': 'object', 'additionalProperties': False, 'properties': {}}
        action(value)['trigger'] = {'type': 'selection-change', 'input': 'month'}
        with self.assertRaises(ValueError):
            validate_definition(value)
        for field in ['__proto__', 'constructor', 'prototype']:
            value = definition()
            action(value)['inputSchema']['properties'][field] = {'type': 'string'}
            action(value)['trigger'] = {'type': 'selection-change', 'input': field}
            with self.subTest(reserved=field), self.assertRaises(ValueError):
                validate_definition(value)
        for kind in ['string', 'integer', 'number', 'boolean']:
            value = definition()
            action(value)['inputSchema']['properties']['month'] = {'type': kind}
            action(value)['trigger'] = {'type': 'selection-change', 'input': 'month'}
            validate_definition(value)  # Dynamic choices are supplied only by the rendered view.

    def test_malformed_primitive_schema_types_and_unknown_nested_fields_raise_value_error(self):
        for kind in [[], {}, None, 7]:
            value = definition()
            action(value)['trigger'] = {'type': 'selection-change', 'input': 'month'}
            action(value)['inputSchema']['properties']['month']['type'] = kind
            with self.subTest(kind=kind), self.assertRaises(ValueError):
                validate_definition(value)
        value = definition()
        action(value)['inputSchema']['properties']['month']['onChange'] = 'execute'
        with self.assertRaises(ValueError):
            validate_definition(value)

    def test_button_and_form_triggers_allow_explicit_process_or_artifact_actions(self):
        for kind in ['button-click', 'form-submit']:
            for effect in ['read', 'process', 'artifact']:
                value = definition()
                action(value).update(effect=effect, trigger={'type': kind})
                validate_definition(value)


class ActionTriggerControlTests(unittest.TestCase):
    def test_surface_keeps_generated_buttons_and_table_actions_under_their_parents(self):
        value = definition()
        action(value).update(label='Prepare data', effect='process', trigger={'type': 'button-click'},
            inputSchema={'type': 'object', 'additionalProperties': False})
        controls = action_nodes('prepare', component(value), 'display')
        row_controls = action_nodes('row-prepare', component(value), 'display')
        table = node('items', 'Table', rows=[{'item': 'Example'}],
            columns=[{'key': 'item', 'label': 'Item'}],
            actionChildren={'explicitList': ['row-prepare']})
        messages = surface_messages('overview',
            [node('status', 'Text', text=literal('Ready')), *controls, table, *row_controls], CATALOG)
        components = messages[0]['surfaceUpdate']['components']
        self.assertEqual(components[0]['component']['Column']['children']['explicitList'],
                         ['status', 'prepare', 'items'])
        self.assertEqual(components[2:], [*controls, table, *row_controls])
        self.assertEqual(messages[1]['beginRendering']['root'], 'root')

    def test_legacy_and_explicit_button_controls_remain_standard_a2ui(self):
        value = definition()
        action(value)['inputSchema']['properties']['month']['enum'] = ['all', '2025-01']
        original = action_nodes('picker', component(value), 'display', defaults={'month': 'all'})
        action(value)['trigger'] = {'type': 'button-click'}
        self.assertEqual(action_nodes('picker', component(value), 'display', defaults={'month': 'all'}), original)
        kinds = [next(iter(node['component'])) for node in original]
        self.assertIn('Button', kinds)
        self.assertIn('MultipleChoice', kinds)
        self.assertNotIn('Action', kinds)

    def test_zero_input_controls_allow_omitted_properties_for_legacy_button_and_form(self):
        for trigger in [None, {'type': 'button-click'}, {'type': 'form-submit'}]:
            with self.subTest(trigger=trigger):
                value = definition()
                action(value)['inputSchema'] = {'type': 'object', 'additionalProperties': False}
                if trigger is not None:
                    action(value)['trigger'] = trigger
                validate_definition(value)
                controls = action_nodes('run', component(value), 'display')
                if trigger == {'type': 'form-submit'}:
                    self.assertEqual(controls, [{'id': 'run', 'component': {'Action': {
                        'componentId': 'overview', 'actionId': 'display', 'arguments': {}, 'defaults': {}}}}])
                else:
                    self.assertEqual(controls, [
                        {'id': 'run', 'component': {'Column': {'children': {'explicitList': ['run-button']}}}},
                        {'id': 'run-label', 'component': {'Text': {'text': {'literalString': 'Choose month'}}}},
                        {'id': 'run-button', 'component': {'Button': {'child': 'run-label',
                            'action': {'name': 'overview.display', 'context': []}}}},
                    ])

    def test_legacy_enum_output_matches_existing_basic_catalog_shape(self):
        value = definition()
        action(value)['inputSchema']['properties']['month']['enum'] = ['all']
        self.assertEqual(action_nodes('picker', component(value), 'display'), [
            {'id': 'picker', 'component': {'Column': {'children': {
                'explicitList': ['picker-month-label', 'picker-month', 'picker-button']}}}},
            {'id': 'picker-month-label', 'component': {'Text': {'text': {'literalString': 'month'}}}},
            {'id': 'picker-month', 'component': {'MultipleChoice': {
                'selections': {'path': '/inputs/picker/month', 'literalArray': ['all']},
                'maxAllowedSelections': 1, 'options': [{'label': {'literalString': 'all'}, 'value': 'all'}]}}},
            {'id': 'picker-label', 'component': {'Text': {'text': {'literalString': 'Choose month'}}}},
            {'id': 'picker-button', 'component': {'Button': {'child': 'picker-label', 'action': {
                'name': 'overview.display', 'context': [{'key': 'month', 'value': {'path': '/inputs/picker/month/0'}}]}}}},
        ])

    def test_legacy_button_can_use_dynamic_choices_without_changing_its_schema(self):
        value = definition()
        choices = {'month': [{'label': 'All months', 'value': 'all'}, {'label': 'January', 'value': '2025-01'}]}
        generated = action_nodes('picker', component(value), 'display', choices=choices)
        selector = next(item['component']['MultipleChoice'] for item in generated if 'MultipleChoice' in item['component'])
        self.assertEqual(selector['options'], [{'label': {'literalString': 'All months'}, 'value': 'all'},
                                               {'label': {'literalString': 'January'}, 'value': '2025-01'}])
        self.assertTrue(any('Button' in item['component'] for item in generated))
        self.assertNotIn('enum', action(value)['inputSchema']['properties']['month'])

    def test_new_controls_bind_valid_objects_but_do_not_offer_object_editors(self):
        value = definition()
        action(value)['trigger'] = {'type': 'form-submit'}
        action(value)['inputSchema']['properties']['context'] = {'type': 'object',
            'additionalProperties': False, 'required': ['id'], 'properties': {'id': {'type': 'integer'}}}
        action(value)['inputSchema']['required'] = ['month', 'context']
        with self.assertRaises(ValueError):
            action_nodes('picker', component(value), 'display')
        arguments = {'context': {'id': 7}}
        control = action_nodes('picker', component(value), 'display', arguments=arguments)[0]['component']['Action']
        self.assertEqual(control['arguments'], arguments)  # Required editable month is supplied on submit.
        control['arguments']['context']['id'] = 8
        self.assertEqual(arguments, {'context': {'id': 7}})
        with self.assertRaises(ValueError):
            action_nodes('picker', component(value), 'display', arguments={'context': {'id': 'wrong'}})

    def test_form_submit_uses_existing_action_control_and_preserves_bound_arguments(self):
        value = definition()
        action(value)['trigger'] = {'type': 'form-submit'}
        action(value)['inputSchema']['properties']['productId'] = {'type': 'integer', 'minimum': 1}
        expected = {'id': 'picker', 'component': {'Action': {'componentId': 'overview',
            'actionId': 'display', 'arguments': {'productId': 7}, 'defaults': {'month': 'all'}}}}
        self.assertEqual(action_nodes('picker', component(value), 'display',
                                     arguments={'productId': 7}, defaults={'month': 'all'}), [expected])

    def test_selection_change_supports_static_enum_or_typed_dynamic_choices_without_schema_mutation(self):
        for kind, values in [('string', ['all', '2025-01']), ('integer', [1, 2]),
                             ('number', [1.5, 2.0]), ('boolean', [True, False])]:
            value = definition()
            action(value)['inputSchema']['properties']['month'] = {'type': kind}
            action(value)['trigger'] = {'type': 'selection-change', 'input': 'month'}
            choices = {'month': [{'label': str(item), 'value': item} for item in values]}
            original = deepcopy(value)
            generated = action_nodes('picker', component(value), 'display',
                                     defaults={'month': values[0]}, choices=choices)
            control = generated[0]['component']['Action']
            self.assertEqual(len(generated), 1)
            self.assertEqual(control['choices'], choices)
            self.assertIs(type(control['choices']['month'][0]['value']), type(values[0]))
            self.assertEqual(value, original)
            self.assertNotIn('enum', action(value)['inputSchema']['properties']['month'])
            control['choices']['month'][0]['label'] = 'changed-copy'
            self.assertEqual(choices['month'][0]['label'], str(values[0]))
        value = definition()
        action(value)['trigger'] = {'type': 'selection-change', 'input': 'month'}
        action(value)['inputSchema']['properties']['month']['enum'] = ['all', '2025-01']
        generated = action_nodes('picker', component(value), 'display')
        self.assertIn('Action', generated[0]['component'])
        self.assertNotIn('choices', generated[0]['component']['Action'])

    def test_selection_input_must_be_unbound_and_selectable_in_this_view(self):
        value = definition()
        action(value)['trigger'] = {'type': 'selection-change', 'input': 'month'}
        with self.assertRaises(ValueError):
            action_nodes('picker', component(value), 'display')
        action(value)['inputSchema']['properties']['month']['enum'] = ['all']
        with self.assertRaises(ValueError):
            action_nodes('picker', component(value), 'display', arguments={'month': 'all'})
        action(value)['inputSchema']['properties']['month']['enum'] = []
        with self.assertRaises(ValueError):
            action_nodes('picker', component(value), 'display')
        action(value)['effect'] = 'process'
        with self.assertRaises(ValueError):
            action_nodes('picker', component(value), 'display')

    def test_choices_are_closed_unique_and_schema_valid(self):
        malformed = [[], {'missing': [{'label': 'All', 'value': 'all'}]}, {'month': []},
            {'month': [{'value': 'all'}]}, {'month': [{'label': 'All', 'value': 'all', 'extra': 1}]},
            {'month': [{'label': '', 'value': 'all'}]}, {'month': [{'label': 'All', 'value': None}]},
            {'month': [{'label': 'All', 'value': 1}]},
            {'month': [{'label': 'All', 'value': 'all'}, {'label': 'Again', 'value': 'all'}]}]
        for choices in malformed:
            value = definition()
            action(value)['trigger'] = {'type': 'selection-change', 'input': 'month'}
            with self.subTest(choices=choices), self.assertRaises(ValueError):
                action_nodes('picker', component(value), 'display', choices=choices)
        value = definition()
        action(value)['trigger'] = {'type': 'selection-change', 'input': 'month'}
        with self.assertRaises(ValueError):
            action_nodes('picker', component(value), 'display', defaults={'month': 'missing'},
                         choices={'month': [{'label': 'All', 'value': 'all'}]})

    def test_choices_obey_numeric_bounds_enum_membership_and_unbound_field_rules(self):
        for supplied in [-1, float('nan'), float('inf')]:
            value = definition()
            action(value)['trigger'] = {'type': 'form-submit'}
            action(value)['inputSchema']['properties']['month'] = {'type': 'number', 'minimum': 0}
            with self.subTest(value=supplied), self.assertRaises(ValueError):
                action_nodes('picker', component(value), 'display', choices={'month': [{'label': 'Choice', 'value': supplied}]})
        value = definition()
        action(value)['trigger'] = {'type': 'form-submit'}
        action(value)['inputSchema']['properties']['month']['enum'] = ['all']
        with self.assertRaises(ValueError):
            action_nodes('picker', component(value), 'display', choices={'month': [{'label': 'Other', 'value': 'other'}]})
        with self.assertRaises(ValueError):
            action_nodes('picker', component(value), 'display', arguments={'month': 'all'},
                         choices={'month': [{'label': 'All', 'value': 'all'}]})

    def test_bound_values_and_defaults_reject_unknown_or_schema_invalid_fields(self):
        for keyword in ['arguments', 'defaults']:
            for supplied in [[], False, {'unknown': 'all'}, {'month': None}, {'month': 7}]:
                value = definition()
                action(value)['trigger'] = {'type': 'form-submit'}
                with self.subTest(keyword=keyword, supplied=supplied), self.assertRaises(ValueError):
                    action_nodes('picker', component(value), 'display', **{keyword: supplied})


if __name__ == '__main__':
    unittest.main()
