"""Build A2UI 0.8 controls from declared action schemas and triggers."""
from copy import deepcopy

from a2app_protocol import schema_valid, validate_action_trigger, validate_value


def node(identifier, kind, **props):
    return {'id':identifier,'component':{kind:props}}


def surface_messages(component_id, nodes, catalog_id):
    """Build a surface root from top-level components."""
    referenced = set()
    for item in nodes:
        kind, props = next(iter(item['component'].items()))
        if kind in {'Column', 'Row'}:
            referenced.update(props['children']['explicitList'])
        elif kind == 'Button':
            referenced.add(props['child'])
        elif kind == 'Table' and 'actionChildren' in props:
            referenced.update(props['actionChildren']['explicitList'])
    roots = [item['id'] for item in nodes if item['id'] not in referenced]
    root = node('root', 'Column', children={'explicitList': roots})
    return [
        {'surfaceUpdate': {'surfaceId': component_id, 'components': [root, *nodes]}},
        {'beginRendering': {'surfaceId': component_id, 'root': 'root', 'catalogId': catalog_id}},
    ]


def literal(value):
    kind = 'Boolean' if type(value) is bool else 'Number' if type(value) in {int,float} else 'String'
    return {'literal'+kind:value}


def action_nodes(identifier, component, action_id, arguments=None, defaults=None, choices=None):
    """Keep legacy buttons; explicit form/selection triggers use the Action control."""
    arguments={} if arguments is None else arguments
    defaults={} if defaults is None else defaults
    choices={} if choices is None else choices
    action=component['actions'][action_id];schema=action['inputSchema']
    schema_valid(schema)
    if schema['type']!='object':raise ValueError('Action controls require object inputs')
    properties=schema.get('properties',{})
    for label,values in [('arguments',arguments),('defaults',defaults)]:
        validate_value(values,{**schema,'required':[]},label)
    for key,field in properties.items():
        if 'enum' not in field:continue
        options=field['enum']
        if not isinstance(options,list) or not options:raise ValueError('Control choices must be nonempty lists')
        for index,option in enumerate(options):
            validate_value(option,{k:v for k,v in field.items() if k!='enum'},'enum.'+key)
            if option in options[:index]:raise ValueError('Control choices must be unique')
    if not isinstance(choices,dict) or set(choices)-properties.keys():
        raise ValueError('Choices must reference declared action inputs')
    for key,options in choices.items():
        if (key in arguments or properties[key]['type'] not in {'string','integer','number','boolean'}
                or not isinstance(options,list) or not options):
            raise ValueError('Choices require an unbound primitive input and nonempty options')
        seen=[]
        for option in options:
            if (not isinstance(option,dict) or set(option)!={'label','value'}
                    or not isinstance(option['label'],str) or not option['label'].strip()):
                raise ValueError('Choices require exact label and value fields')
            validate_value(option['value'],properties[key],'choices.'+key)
            if option['value'] in seen:raise ValueError('Control choices must be unique')
            seen.append(option['value'])
        if key in defaults and defaults[key] not in seen:
            raise ValueError('Control default must be a rendered choice')
    trigger=validate_action_trigger(action)
    if trigger and trigger['type'] in {'form-submit','selection-change'}:
        if any(field['type']=='object' and key not in arguments for key,field in properties.items()):
            raise ValueError('Action controls cannot edit object inputs; bind them explicitly')
        if trigger['type']=='selection-change':
            field=trigger['input']
            if field in arguments or not (field in choices or properties[field].get('enum')):
                raise ValueError('Selection trigger requires an unbound selectable input in this view')
        props={'componentId':component['id'],'actionId':action_id,
               'arguments':deepcopy(arguments),'defaults':deepcopy(defaults)}
        if choices:props['choices']=deepcopy(choices)
        return [node(identifier,'Action',**props)]
    nodes=[];children=[];context=[{'key':k,'value':literal(v)} for k,v in arguments.items()]
    for key,schema in properties.items():
        if key in arguments:continue
        field=identifier+'-'+key;path='/inputs/'+identifier+'/'+key
        label={'literalString':schema.get('description') or key}
        if 'enum' in schema or key in choices:
            options=choices.get(key) or [{'label':str(v),'value':v} for v in schema['enum']]
            chosen=str(defaults.get(key,options[0]['value']))
            nodes.extend([node(field+'-label','Text',text=label),node(field,'MultipleChoice',
                selections={'path':path,'literalArray':[chosen]},maxAllowedSelections=1,
                options=[{'label':{'literalString':option['label']},'value':str(option['value'])} for option in options])])
            children.append(field+'-label');binding={'path':path+'/0'}
        elif schema['type']=='boolean':
            nodes.append(node(field,'CheckBox',label=label,value={'path':path,'literalBoolean':defaults.get(key,False)}))
            binding={'path':path}
        else:
            nodes.append(node(field,'TextField',label=label,text={'path':path,'literalString':str(defaults.get(key,''))},
                textFieldType='number' if schema['type'] in {'integer','number'} else 'shortText'))
            binding={'path':path}
        children.append(field);context.append({'key':key,'value':binding})
    nodes.append(node(identifier+'-label','Text',text={'literalString':action['label']}))
    nodes.append(node(identifier+'-button','Button',child=identifier+'-label',
        action={'name':component['id']+'.'+action_id,'context':context}))
    children.append(identifier+'-button')
    return [node(identifier,'Column',children={'explicitList':children}),*nodes]
