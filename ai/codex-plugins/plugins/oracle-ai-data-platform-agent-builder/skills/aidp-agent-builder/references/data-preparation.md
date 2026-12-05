# Component-driven data preparation

Use when a component needs reusable aggregates or its source queries cannot
reliably produce usable results within ten seconds. Preparation is generated
from the agreed component contract. No historical dataset, earlier deployment
or particular business domain is a prerequisite.

## Planning and execution are separate

The coding assistant plans after inspecting the selected data and clarifying
the requested measures, joins, grain, filters and actions. Generate named Python
helpers and save the explanation with the component. Replan when a relevant
contract or source schema changes; ordinary preparation executes that generated
logic without another planning LLM call.

An LLM estimate is a hypothesis. Use available query plans/statistics, bounded
probes and prior actual executions to support a rough range. Source count alone
does not establish duration: joins, source processing, transport, concurrency
and available compute matter. Keep unknown estimates explicit. Record complete
execution measurements separately, including the action path's overhead.

The interactive budget is at most **10 seconds to usable results**. Immediate
acknowledgement or a progress spinner does not meet it. Use a matching fresh
prepared result when available; show its as-of time. If preparation is slow or
duration unknown and no usable result exists, show preparation-required status
and run a declared background preparation job. Preserve a prior result only
when the freshness policy permits it, with its scope and age visible. A late
result for one selection must not replace a newer selection.

For agents needing preparation, use **Data readiness** for the component,
navigation and read-status label. Keep internal `status`/`prepare` action IDs
stable when changing labels. When navigation reads status, omit a duplicate
status button inside the view.

Expose one app-wide **Prepare data** process action that actually runs the
source queries, validates and publishes their result. Keep it visible whenever
valid, including preparation again after a completed review. Refreshing the
latest prepared snapshot must not rebind an existing review's saved evidence,
recommendations, decisions or provenance. Its orchestration gathers component
steps, respects dependencies and deduplicates equivalent work, without a button
per step. Startup checks availability/freshness and starts only missing or stale
steps declared by policy. Agents without preparation do not need a readiness
component.

## Prepared snapshot display

Return `result.dataAsOf` as the timezone-aware ISO timestamp of collection for
the validated snapshot actually served, or `null` when no snapshot is available.
Keep it distinct from a source watermark/as-of and artifact publication time.
Readiness reports the latest prepared snapshot; review/report views identify the
snapshot bound to that review, which may be older after a new preparation.
The shared host resolves `dataPreparation.statusAction` to identify the readiness
component; a plan can live on another component and use a local or qualified
action reference. Do not infer readiness from business text or workflow phase.

The host presents **Prepared snapshot available**, preparation-as-of time and a
live elapsed age. Configure optional client `displayTimeZone` with the user's
chosen IANA zone; otherwise use the browser's zone. Central time is a user choice,
not a default for every agent. For requested Central time, use `America/Chicago`
so CST/CDT follows the date. New generated preparation views should let this
shared display format time rather than embed raw ISO text; an existing UTC
summary may remain secondary for compatibility.

Snapshot age alone does not prove source freshness, completeness or eligibility
for a new run, and must not invalidate evidence frozen for a saved review.
Keep native freshness/scope checks in force. Show missing, invalid or future
timestamps honestly without inventing a preparation time. After a failed read,
retain prior snapshot metadata only as **last reported**, not a current-ready
claim. Time/age rendering does not start preparation or refresh source data.

## Definition version 2

The A2A/A2App command envelope remains `protocolVersion: 1`. A definition using
preparation metadata adds top-level `definitionVersion: 2`. Definitions without
that field retain their closed legacy component shape. Keep the optional
`dataPreparation` section on the relevant business component:

```json
{
  "version": 1,
  "interactiveBudgetSeconds": 10,
  "prepareAction": "data-preparation.prepare",
  "statusAction": "data-preparation.status",
  "steps": [
    {
      "id": "monthly-totals",
      "description": "Produce complete monthly aggregates for the requested scope.",
      "handler": "prepare_monthly_totals",
      "inputs": [],
      "dependsOn": [],
      "triggers": ["startup", "manual", "scheduled"],
      "freshnessSeconds": 86400,
      "estimatedSeconds": null,
      "measuredSeconds": null,
      "estimateBasis": "Unmeasured; qualify the selected source and execution path.",
      "resultSchema": {
        "type": "array",
        "maxItems": 120,
        "items": {
          "type": "object",
          "properties": {
            "month": {"type": "string", "maxLength": 7},
            "amount": {"type": "number"}
          },
          "required": ["month", "amount"],
          "additionalProperties": false
        }
      },
      "storage": {"kind": "artifact", "reference": "monthly-totals"}
    }
  ]
}
```

This is a metadata excerpt, not a complete agent definition or execution
implementation. The app must declare a `data-preparation` component with the
normal `display`, `prepare` process and `status` read actions. Qualified action
references use `component.action`; a local action name is also supported. Step
`inputs` name fields in the prepare action's input schema. Triggers are
`startup`, `manual`, `scheduled`, or `action:<local-or-qualified-action>`.
Dependencies refer to step IDs in the same component and must form an acyclic
graph. The combined executor can qualify IDs by component when merging plans.

`interactiveBudgetSeconds` defaults to 10 and cannot exceed it. A rough
`durationRangeSeconds: {"minimum": 30, "maximum": 120}` is optional. Keep
`estimatedSeconds: null` when no point estimate is justified; if present, a
point estimate must fall within the declared range. `measuredSeconds` describes
an observation, not a guarantee or an invented average.

Result schemas support closed objects, explicitly bounded arrays and primitive
types. They are separate from the narrower command-input schema. Use
`validate_prepared_result` before publishing complete outputs; it rejects wrong
types, unexpected fields, nonfinite numbers and oversized arrays. Those checks
do not establish source completeness: also validate row counts, truncation and
the metric's relevant reconciliations/provenance.

`public_definition` removes generated handler names and private storage
references while retaining safe plan summaries, timing, triggers, dependencies
and result schemas. Do not place query text, credentials or private paths in
descriptions. Explain renders this public projection. Generate and release the
plan, helper code, contracts and requirement mapping together.

## Runtime ownership and artifacts

Preparation must run in a qualified native executor. Existing accepted responses,
task polling and CLI `--wait` provide the interaction; they do not create a
durable worker. A request-scoped background task or a local desktop daemon is
not proof that preparation survives request completion or compute restart.

The same versioned preparation entry point serves the app-wide button and the
scheduled job. Persist job/step status and duplicate-command receipts. Key
prepared results by selected binding and access scope, component/query revision,
normalized parameters and the supported source watermark/as-of. Validate before
atomic publication, retain the last valid result after a failed refresh and
never mark a partial/truncated output complete. Keep prepared data separate from
workflow decisions and unrelated clients.

The bundled `runtime/prep_store.py` supplies the qualified AIDP workspace-volume
profile for small results. Package it with the generated agent when using that
profile. `WorkspacePrepStore(config)` needs the trusted app/revision/workspace,
workspace-objects endpoint and app-owned artifact root injected by the publisher;
these are generated bindings, not business-prompt requirements. Runtime access
uses the delegated AIDP identity, without an operator token in the agent.

Call `acquire(scope, owner)` before source work and checkpoint confirmed ownership
before the next step. An existing claim, including the same owner, is not
reentrant permission. Call `publish(scope, data, complete=True,
result_schema=..., provenance=..., owner=owner)` after completeness checks,
checkpoint its confirmed reference, then `release(scope, owner)` after confirmed
publication. Retain ambiguous/failed claims for reconciliation; never steal one
on a timer. The helper uses exclusive creation and ETag-conditional release to
serialize the shared manifest's writers. A Workflow concurrency setting alone
does not fence a remote task that outlives its caller.

`load(scope)` returns verified data and its manifest. The generated helper must
also enforce the component's freshness policy. The current profile stores bounded
UTF-8 JSON with a result schema, immutable SHA-256 artifact, versioned manifest
and source/completeness metadata, rejecting results above 1 MiB. Partitioned
Parquet, paginated large datasets and a user-selected Object Storage bucket need
separate adapters and qualification. In a new conversation, derive readiness
counts/timing from the published artifact; distinguish collection duration from
complete publication/release duration. Do not show zero work merely because a
different conversation or a scheduled job prepared the data.

Push aggregation into the selected source/processing capability where supported.
Return only the required aggregates; do not read an enterprise fact table into
agent memory. For DI A2A, use the shared connector's full Arrow cache retrieval
with `pyarrow` packaged, the verified binding's `data_plane_endpoint`, an
appropriate `row_limit`, and an explicit preparation
`result_budget_bytes` (for example 1 MiB). Inline artifact rows are previews and
may lack pagination metadata; raising `maxResultRows` alone does not recover
the full result. Validate full row counts and query provenance before publishing.
Keep the separate 32 KiB model-input budget when preparing larger datasets. Small bounded results may use native state/artifacts. Larger
outputs need qualified persistent storage with paginated/queryable access and
a lifecycle, rather than giant model messages or checkpoint values.

## Scheduling and qualification

When the target supports it, use one external Workflow/scheduler job to invoke
the combined preparation entry point. The scheduler owns cadence/timezone and
the app uses the resulting readiness state. A separate preparation agent is
optional deployment isolation; routine execution does not need an LLM or a
long-lived agent sleeping until tomorrow. Do not advertise an active schedule
from metadata alone. Qualify its identity, storage access, source readiness,
retries and native execution without the user's computer.

Check the actual executor's whole-invocation limit. A Workflow AgentTask caller
can have a blocking A2A timeout (300 seconds in the qualified demo profile);
that is not a universal A2A limit or a separate allowance for each graph node.
An outer job timeout does not remove the inner caller limit. Longer work needs
qualified chunking or another executor. Notebook/Python task availability alone
does not establish delegated identity, asynchronous completion, overlap handling
or restart recovery for such a wrapper.

For the first proof, use the user's actual component requirements and fresh
data. Do not read a prior application's prepared evidence or implementation.
Verify missing/fresh/stale results, the ten-second usable-result budget,
completeness, one manual preparation job, failed refresh retaining good output,
changed inputs, reconnect and the complete report. Qualify scheduled execution
separately when promised. Preserve measured timings and remaining blockers;
an Active deployment or a saved plan is not execution evidence.
