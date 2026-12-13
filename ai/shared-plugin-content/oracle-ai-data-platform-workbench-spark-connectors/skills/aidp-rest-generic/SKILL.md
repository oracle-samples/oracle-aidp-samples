---
name: aidp-rest-generic
description: Pull data from any REST API into a Spark DataFrame using the AIDP `aidataplatform` Generic REST connector. Use when the user has a non-Fusion / non-EPM / non-Essbase REST endpoint described by a manifest (served from `manifest.url`, stored at `manifest.file.path`, or passed inline as `manifest.content`). Auth is HTTP Basic, OAuth2 or none; derived properties fill path params, query params and headers.
allowed-tools: Read, Write, Edit, Bash
---

# `aidp-rest-generic` — Generic REST via AIDP `aidataplatform` (`type=GENERIC_REST`)

Reads a REST API into a Spark DataFrame. Read-only. The connector needs a **manifest**: an OpenAPI document in JSON that lists the API operations, their parameters, and the shape of the response, so no custom code is needed. The manifest can be served by the API, stored in the workspace or a Volume, or passed inline.

## When to use
- Any REST endpoint you have (or can write) a manifest for. Custom enterprise APIs are the usual case.
- Mentioned: "Generic REST", "manifest URL", "manifest.file.path", "manifest.content", "REST connector".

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
        "derived.property.orderNo": os.environ["REST_PROP_orderNo"],
    },
)
df = spark.read.format(AIDP_FORMAT).options(**opts).load()
df.show(5)
```

## Read (OAuth2)

Use `auth.type=oauth2` for the client credentials grant (`CLIENT_CREDENTIALS`). Keep the client secret in a credential store or environment variable, never in the notebook. For the token request, `oauth.client.auth.type` defaults to `HEADER`. Set it to `BODY` if your token endpoint expects the client ID and secret in the form body.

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
        # Set oauth.scope if your token endpoint requires it.
        "api":                    os.environ["REST_API"],
    },
)
df = spark.read.format(AIDP_FORMAT).options(**opts).load()
```

For a public API, use `auth.type=no.auth` and omit credentials. Pass any request header declared by the manifest operation with `derived.property.<header-name>`. The `auth.header` option applies to HTTP Basic authentication.

## Where the manifest comes from

Set exactly one of these:

| Option | Source |
|---|---|
| `manifest.url` | A URL that returns the manifest JSON. It must be reachable from the cluster. |
| `manifest.file.path` | A workspace or Volume path: `/Volumes/<catalog>/<schema>/<volume>/.../manifest.json` (preferred) or `/Workspace/.../manifest.json` |
| `manifest.content` | The manifest JSON itself, inline |

`manifest.file.path` and `manifest.content` let you use the connector when the API publishes no manifest. Write the manifest yourself and version it alongside the notebook.

```python
extra={
    "base.url":           os.environ["REST_BASE_URL"],
    "manifest.file.path": "/Volumes/default/connectors/rest-manifests/orders_manifest.json",
    "auth.type":          "basic",
    "api":                "searchOrders",
    "derived.property.fromDate": "2025-01-01",
    "derived.property.toDate":   "2025-12-31",
    "derived.property.status":   "OPEN",
}
```

Set `schema` to the exact key under the manifest's OpenAPI `paths` object, and set `api` to the operation's `operationId`.

## Batching and parallel reads

`fetch.size` sets how many records are read per batch.

For a parallel read, the manifest operation must declare the REST pagination parameters. Set `partition.num` and an integer `partition.upper` (the exclusive upper bound). The start comes from `derived.property.firstRowNumber` (row-offset pagination) or `derived.property.firstPageNumber` (page-number pagination). Page-number pagination also needs `derived.property.maximumPageSize`.

For a row-offset API whose operation declares these pagination parameters, add the following entries to the `extra` dict of the read example. Use the actual query parameter names and bounds for your API.

```python
pagination_options = {
    "derived.property.firstRowNumber": "0",
    "derived.property.maximumPageSize": "25",
    "derived.property.rowOffsetParameter": "<ROW_OFFSET_QUERY_PARAM>",
    "derived.property.pageSizeParameter": "<PAGE_SIZE_QUERY_PARAM>",
    "partition.num": "4",
    "partition.upper": "<EXCLUSIVE_ROW_UPPER_BOUND>",
}
```

## Connector options

| Option | Required | Notes |
|---|---|---|
| `type` | Y | `GENERIC_REST` |
| `base.url` | Y | Base URL of the REST source |
| `manifest.url` / `manifest.file.path` / `manifest.content` | One of them | See above |
| `auth.type` | Y | `basic`, `no.auth`, `oauth2` |
| `user.name`, `password` | Y for `basic` | The helper's `user=` sets `user.name` |
| `oauth.access.token.url`, `oauth.client`, `oauth.client.secret` | Y for `oauth2` | Uses the `CLIENT_CREDENTIALS` grant. |
| `oauth.scope` | N | Scope requested from the OAuth2 token endpoint. |
| `oauth.client.auth.type` | N | Send client credentials in `HEADER` (default) or `BODY`. |
| `oauth.grant` | N | `CLIENT_CREDENTIALS` (default). |
| `auth.header` | N | Optional authentication header name for HTTP Basic. |
| `schema` | Y | A path or resource in the manifest. It is not a Spark schema name |
| `api` | Y | An operation name from the manifest |
| `derived.property.<name>` | N | Values for path params, query params or headers |
| `fetch.size` | N | Records per batch |
| `partition.num` | N | Number of REST range partitions. |
| `partition.upper` | Y for range partitioning | Exclusive integer row or page upper bound. |

## Gotchas
- **Read-only.** The connector has no write path back to the API.
- **No manifest means this connector can't be used.** Write one and pass it with `manifest.file.path` or `manifest.content`. Or use the `requests`-based pattern in [`aidp-fusion-rest`](../aidp-fusion-rest/SKILL.md) and adapt it to your API. Use that pattern too for auth these options can't express, such as mTLS or request signing.
- **Network:** the API, the manifest URL and any OAuth token URL must all be reachable from the AIDP cluster. Egress restrictions apply.
- **`schema` is not a Spark/AIDP schema name.** It names a path or resource inside the manifest.

## References
- Helper: [scripts/oracle_ai_data_platform_connectors/aidataplatform.py](../../scripts/oracle_ai_data_platform_connectors/aidataplatform.py)
- Official sample: [oracle-samples/oracle-aidp-samples → `data-engineering/ingestion/Read_Only_Ingestion_Connectors/REST.ipynb`](https://github.com/oracle-samples/oracle-aidp-samples/blob/main/data-engineering/ingestion/Read_Only_Ingestion_Connectors/REST.ipynb)
