# Shared client catalog

This is the sample's bounded `https://aidp.local/catalogs/a2app-v2` catalog,
not the complete A2UI Basic Catalog. See `runtime/web/a2app.mjs` and
`runtime/web/charts.mjs` for the implementation. Unknown widgets fail visibly.
Keep business values as text/data; none of these widgets accepts executable HTML.

Use an A2UI 0.8 component graph. Each node has `id` and a single `component`
entry. `Column` and `Row` use `children: {"explicitList": ["child-id"]}`.
`Text` uses `text: {"literalString": "Title"}` or a data-model path. Generate
controls with the bundled `action_nodes` helper; it binds declared action
arguments and honors their trigger definitions. Legacy and button-click actions
use ordinary Button/TextField/CheckBox/MultipleChoice nodes. Form-submit and
selection-change use the catalog's `Action` extension below. A standalone
MultipleChoice remains a single-choice input; do not invent an `onChange`
property on the standard A2UI 0.8 widget.

Assemble flat generated node lists with
`surface_messages(component_id, nodes, catalog_id)` from `a2ui_components.py`.
The surface carries every node in `surfaceUpdate.components`. Its root
references top-level nodes only because groups, button labels, and table row
actions already have a parent reference. This keeps each Prepare data button
on a single render path.

Display extensions take direct JSON properties:

| Widget | Properties |
| --- | --- |
| Metric | `label`, numeric `value`, optional `format: "usd"` |
| BarChart | `rows` (objects), `label` (row key), `value` (numeric row key); optional `title`, `format: "usd"`, `labelLabel`, `valueLabel` |
| Table | `columns: [{"key": "id", "label": "Case"}]`, `rows: [{"id": "sample-a"}]`; optional `actionChildren: {"explicitList": ["row-action-id"]}` with one node reference per row |
| Markdown | `text` (displayed as literal preformatted text, without HTML or Markdown interpretation) |
| RuleSection | `text: {"literalString": "Rule text"}`, optional `highlight: true` |
| Action | `componentId`, `actionId`; optional `arguments`, `defaults`, `choices`; uses the declared action's input schema and trigger |

## Shared snapshot display

The shared host adds the readiness navigation/time card from preparation action
references and `result.dataAsOf`; it is not another A2UI widget. Keep those values
structured instead of asking the client to parse a business Text node. The card
shows a served snapshot and its age, not a freshness guarantee or permission to
start a new run. Use optional client `displayTimeZone` for the user's IANA zone,
or the browser default. See [snapshot semantics](data-preparation.md#prepared-snapshot-display).

Label navigation/read status **Data readiness** and omit a redundant inner
status control when navigation already performs that read. Keep the single
**Prepare data** process action available when valid; it executes preparation
queries, including refreshing the latest snapshot after a review, without
rebinding that review's evidence. Preserve internal action IDs and declared
effects; reading status is not preparation.

## Action controls

The action definition owns its trigger (see [interface](a2app-interface.md)).
`Action` renders the matching controls and sends an ordinary typed A2UI
`userAction` with the component-scoped action name and resolved arguments.
Process/artifact effects cannot use selection-change.

Use `arguments` for inputs already bound by the view, `defaults` for initial
editable values, and `choices` for runtime choices. `choices` maps an input name
to a list of `{"label": "Display text", "value": "typed-value"}` objects; values
must match that input's primitive schema. Do not duplicate a changing source
list in an immutable action-schema enum. For selection-change, keep the trigger
input editable: put its initial value in `defaults`, not the already-bound
`arguments`. For example, a read action with
`trigger: {"type": "selection-change", "input": "period"}` can be presented as:

```json
{"id": "period-control", "component": {"Action": {
  "componentId": "orders",
  "actionId": "select-period",
  "defaults": {"period": "2026-11"},
  "choices": {"period": [
    {"label": "November 2026", "value": "2026-11"},
    {"label": "December 2026", "value": "2026-12"}
  ]}
}}}
```

The helper accepts the same optional `choices` mapping. It emits no request
while rendering defaults or restoring a view. Test an actual user choice,
validated form submission, and pending/error behavior; a static schema check is
not proof of a working interaction. Keep the last complete result's scope
visible while a read is pending and prevent an older response from appearing as
the result of a later selection.

For example, an action result can present a recommendation table:

```json
[
  {
    "surfaceUpdate": {
      "surfaceId": "delivery-review",
      "components": [
        {"id": "root", "component": {"Column": {"children": {"explicitList": ["recommendations"]}}}},
        {"id": "recommendations", "component": {"Table": {
          "columns": [{"key": "id", "label": "Case"}, {"key": "action", "label": "Recommendation"}],
          "rows": [{"id": "sample-a", "action": "Contact carrier"}]
        }}}
      ]
    }
  },
  {"beginRendering": {"surfaceId": "delivery-review", "root": "root", "catalogId": "https://aidp.local/catalogs/a2app-v2"}}
]
```

Include the same underlying recommendations as the response's business `result`
so the CLI does not need to decode a Table. For row actions, prefer explicit
Button nodes from `action_nodes` and Table `actionChildren`, and declare their
typed actions in the component definition. `parentAction` describes the action
hierarchy; it does not authorize an otherwise undeclared action.

Bound response size and row count in the contract. Large tables need a declared
pagination or artifact action; the renderer does not fetch arbitrary data URLs.
