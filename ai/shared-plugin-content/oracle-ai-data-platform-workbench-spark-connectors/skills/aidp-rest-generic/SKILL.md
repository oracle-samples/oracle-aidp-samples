---
name: aidp-rest-generic
description: Pull data from any REST API into a Spark DataFrame using the AIDP `aidataplatform` Generic REST connector. Use when the user has a non-Fusion / non-EPM / non-Essbase REST endpoint described by a manifest (served from `manifest.url`, stored at `manifest.path`, or passed inline as `manifest.content`). Auth is HTTP Basic, OAuth2 or none; derived properties fill path params, query params and headers.
allowed-tools: Read, Write, Edit, Bash
---

# `aidp-rest-generic` — Generic REST via AIDP `aidataplatform` (`type=GENERIC_REST`)

Reads a REST API into a Spark DataFrame. Read-only. The connector needs a **manifest**: a JSON file that lists the API operations, their parameters, and the shape of the response, so no custom code is needed. The manifest can be served by the API, stored in the workspace or a Volume, or passed inline.

## When to use
- Any REST endpoint you have (or can write) a manifest for. Custom enterprise APIs are the usual case.
- Mentioned: "Generic REST", "manifest URL", "manifest.path", "REST connector".

## When NOT to use
- For **Fusion ERP/HCM/SCM** REST → [`aidp-fusion-rest`](../aidp-fusion-rest/SKILL.md). Different shape (no manifest; ≤499/page paging).
- For **Fusion BICC** bulk extracts → [`aidp-fusion-bicc`](../aidp-fusion-bicc/SKILL.md).
- For **EPM Cloud Planning** → [`aidp-epm-cloud`](../aidp-epm-cloud/SKILL.md).
- For **Essbase** → [`aidp-essbase`](../aidp-essbase/SKILL.md).
- For **Salesforce** → [`aidp-salesforce`](../aidp-salesforce/SKILL.md).

## Read (HTTP Basic)

```python
import os
from oracle_ai_data_platform_connectors.aidataplatform import (
    AIDP_FORMAT, aidataplatform_options,
)

opts = aidataplatform_options(
    type="GENERIC_REST",
    user=os.environ["REST_USER"],          # sent as the `user.name` option
    password=os.environ["REST_PASSWORD"],
    schema=os.environ["REST_SCHEMA"],      # path or resource in the manifest
    extra={
        "base.url":     os.environ["REST_BASE_URL"],     # e.g. https://api.example.com/v1
        "manifest.url": os.environ["REST_MANIFEST_URL"], # e.g. https://api.example.com/v1/manifest
        "auth.type":    "basic",
        "api":          os.environ["REST_API"],          # operation name from the manifest
        # Each derived.property.<name> fills a path param, query param or header defined in the manifest:
        "derived.property.orderNo": os.environ.get("REST_ORDER_NO", "12345"),
    },
)
df = spark.read.format(AIDP_FORMAT).options(**opts).load()
df.show(5)
```

## Read (OAuth2)

Use `auth.type=oauth2` and the `oauth.*` options in place of `user.name` / `password`. Keep the client secret in a credential store or environment variable, never in the notebook.

```python
opts = aidataplatform_options(
    type="GENERIC_REST",
    schema=os.environ["REST_SCHEMA"],
    extra={
        "base.url":               os.environ["REST_BASE_URL"],
        "manifest.url":           os.environ["REST_MANIFEST_URL"],
        "auth.type":              "oauth2",
        "oauth.access.token.url": os.environ["REST_OAUTH_TOKEN_URL"],
        "oauth.client":           os.environ["REST_OAUTH_CLIENT_ID"],
        "oauth.client.secret":    os.environ["REST_OAUTH_CLIENT_SECRET"],
        # Optional, and connector-defined: oauth.scope, oauth.grant,
        # oauth.client.auth.type, oauth.header.prefix
        "api":                    os.environ["REST_API"],
    },
)
df = spark.read.format(AIDP_FORMAT).options(**opts).load()
```

For a public API, use `auth.type=no.auth` and leave out the credentials. `auth.header` overrides the auth header. The official sample doesn't list the forms it accepts, so test it against your API before relying on it.

## Where the manifest comes from

Set exactly one of these:

| Option | Source |
|---|---|
| `manifest.url` | A URL that returns the manifest JSON. It must be reachable from the cluster. |
| `manifest.path` | A workspace or Volume path: `/Volumes/<catalog>/<schema>/<volume>/.../manifest.json` (preferred) or `/Workspace/.../manifest.json` |
| `manifest.file.path` | A local file path |
| `manifest.content` | The manifest JSON itself, inline |

`manifest.path` and `manifest.content` let you use the connector when the API publishes no manifest. Write the manifest yourself and version it alongside the notebook.

```python
extra={
    "base.url":      os.environ["REST_BASE_URL"],
    "manifest.path": "/Volumes/default/connectors/rest-manifests/orders_manifest.json",
    "auth.type":     "basic",
    "api":           "searchOrders",
    "derived.property.fromDate": "2025-01-01",
    "derived.property.toDate":   "2025-12-31",
    "derived.property.status":   "OPEN",
}
```

The manifest format belongs to AIDP. The official sample doesn't publish its schema, so start from a manifest that's known to work, or check the AIDP documentation for the format.

## Batching and parallel reads

- `fetch.size`: how many records are read per batch.
- `partition.column`, `partition.num`, `partition.lower`, `partition.upper`: split the read across partitions. Which columns can be used depends on the connector, so test partitioned reads against your API.

## Connector options

| Option | Required | Notes |
|---|---|---|
| `type` | Y | `GENERIC_REST` |
| `base.url` | Y | Base URL of the REST source |
| `manifest.url` / `.path` / `.file.path` / `.content` | One of them | See above |
| `auth.type` | Y | `basic`, `no.auth`, `oauth2` |
| `user.name`, `password` | Y for `basic` | The helper's `user=` sets `user.name` |
| `oauth.access.token.url`, `oauth.client`, `oauth.client.secret` | Y for `oauth2` | Optional: `oauth.scope`, `oauth.grant`, `oauth.client.auth.type`, `oauth.header.prefix` |
| `auth.header` | N | Overrides the auth header |
| `schema` | Y | A path or resource in the manifest. It is not a Spark schema name |
| `api` | Y | An operation name from the manifest |
| `derived.property.<name>` | N | Values for path params, query params or headers |
| `fetch.size` | N | Records per batch |
| `partition.column` / `.num` / `.lower` / `.upper` | N | Partitioned reads |

## Gotchas
- **Read-only.** The connector has no write path back to the API.
- **No manifest means this connector can't be used.** Write one and pass it with `manifest.path` or `manifest.content`. Or use the `requests`-based pattern in [`aidp-fusion-rest`](../aidp-fusion-rest/SKILL.md) and adapt it to your API. Use that pattern too for auth these options can't express, such as mTLS or request signing.
- **Network:** the API, the manifest URL and any OAuth token URL must all be reachable from the AIDP cluster. Egress restrictions apply.
- **`schema` is not a Spark/AIDP schema name.** It names a path or resource inside the manifest.

## References
- Helper: [scripts/oracle_ai_data_platform_connectors/aidataplatform.py](../../scripts/oracle_ai_data_platform_connectors/aidataplatform.py)
- Official sample: [oracle-samples/oracle-aidp-samples → `data-engineering/ingestion/Read_Only_Ingestion_Connectors/REST.ipynb`](https://github.com/oracle-samples/oracle-aidp-samples/blob/main/data-engineering/ingestion/Read_Only_Ingestion_Connectors/REST.ipynb)
