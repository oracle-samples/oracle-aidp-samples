# Third-party notices

This sample uses the A2UI 0.8 message and interaction conventions. Retained
JSON schemas and the bounded interaction-component schema extract are under
[assets/a2ui-v0.8](assets/a2ui-v0.8/), with the upstream Apache License 2.0 text
and its included third-party notice retained in
[LICENSE](assets/a2ui-v0.8/LICENSE).

Source: https://github.com/a2ui-project/a2ui/tree/main/specification/v0_8/json

Upstream project attribution: **Copyright 2024 Google LLC**, as recorded in
[upstream source headers](https://github.com/a2ui-project/a2ui/blob/main/specification/scripts/validate.py).
The upstream repository has no root `NOTICE` file at the December 10, 2026 audit;
the bundled license text is preserved unchanged.

The upstream `client_to_server.json` and `server_to_client.json` schemas were
retrieved November 20, 2026 and are retained unchanged.

**Modified file:** `assets/a2ui-v0.8/supported-components.json` is a derived,
modified extract of upstream `standard_catalog_definition.json`, not the full
or unchanged upstream catalog. It selects the Column, Row, Text, Button,
TextField, CheckBox and MultipleChoice component definitions used by this sample
and omits the other upstream component definitions.

The sample's custom Metric, BarChart, Table, Markdown and RuleSection renderers
are not a claim of complete Basic Catalog, arbitrary-catalog or Agent Hub support.

The remaining plugin sample code is covered by [LICENSE](LICENSE).
