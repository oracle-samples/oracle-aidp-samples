# Runtime compatibility and capability preflight

The full native A2App profile is experimental. A CODE agent or A2UI-capable client
does not establish all required features. Separate public sample behavior,
target-specific evidence and proposed features in the readiness record.

## Client catalogs and Agent Hub

Generated A2App surfaces use this sample's `aidp.local` catalog and do not render
in the platform's standard Agent Hub renderer. They require the bundled shared
browser client. Support for A2UI itself, a different Agent Hub catalog, or a
separate AIDP A2App UI integration does not establish compatibility with these
custom components, including Metric, BarChart, Table, Markdown and RuleSection.

Before emitting UI, check the client's advertised catalog capabilities and emit
only components from a compatible catalog. For an ordinary text/chat client that
does not advertise the A2App catalog, implement a plain-text result or explanation
instead of sending unsupported A2UI. For a structured A2App client, return a typed
unsupported-capability error when its requested catalog cannot be served. Verify
the selected response mode and fallback in the generated agent. The strict
bundled app client does not automatically reinterpret text as Parts or downgrade
to a different renderer; fallback must not silently change that wire contract.

The demonstrated authoring path is Codex. A minimal Claude Code adapter is
packaged, but native deployment from Claude is unqualified; loading the skill
alone is not evidence of publish/runtime compatibility.

## Existing public building blocks

- [Ask AIDP](https://github.com/oracle-samples/oracle-aidp-samples/tree/main/ai/codex-plugins/plugins/ask-aidp)
  offers CLI/signed REST, workspace upload, agent lifecycle, bundles and compute.
  Prefer available tools over duplicate API logic; it is optional here.
- [Engineer Agent](https://github.com/oracle-samples/oracle-aidp-samples/tree/main/ai/codex-plugins/plugins/oracle-ai-data-platform-workbench-engineer-agent)
  documents generic high-code authoring and workbench operations.
- [A2UI Component Gallery](https://github.com/oracle-samples/oracle-aidp-samples/tree/main/ai/agent-hub/agent-samples/a2ui-component-gallery)
  contains v0.8/v0.9 schemas, deterministic builders and actions for the hosted
  Agent Hub renderer. It does not include a browser renderer implementation.
- [Weekly Business Review](https://github.com/oracle-samples/oracle-aidp-samples/tree/main/ai/agent-hub/agent-samples/weekly-business-review)
  demonstrates predefined read-only SQLTools and validated A2UI dashboards.

The gallery's public Agent Hub adapter serializes Parts through an `A2UI\n`
sentinel. That is not proof of native Parts or of the bundled client's custom
catalog being supported by Agent Hub. Retain relevant licenses/provenance when
copying public helpers.

## Choose entrypoint hooks deliberately

Public high-code examples use an agent class with synchronous `setup()` and
asynchronous `invoke()`, with `pre_invoke_setup(**kwargs)` supplying invocation
configuration. The runtime supplies `aidputils`; do not promise a public local
package-index installation.

Some application runtimes expose module hooks, `flow_setup`, typed A2A Parts
and other adapters. Generate that profile only where its hooks are verified.
Do not combine class/module entrypoints assuming the loader discovers either,
or assert one SDK interface exists in every deployment. A local stub is not
native qualification.

## Required capability evidence

Record the selected instance/workspace/compute and runtime version:

| Capability | Minimum proof |
| --- | --- |
| Agent lifecycle | Verified CLI/reference and accessible read operation |
| CODE hooks | Tiny agent loads with declared entrypoint/dependencies |
| A2A | Advertised Agent Card, matching command delivery and metadata |
| Native Parts | DataPart-only input and distinct typed business/UI output |
| Catalog | Actual client advertises and renders the selected catalog |
| Data tool | Bounded real query with source, scope, completeness and timing |
| Model | Real selected-model invocation in that runtime |
| Persistence, if needed | Native saver and state after reconnect |
| Human input, if needed | Python interrupt, matching resume/context and retained state |

Resolve the model compartment from verified workbench/model configuration. The
operator profile's tenancy can differ from the selected workbench's compartment;
never assume they are interchangeable. Verify model discovery in that compartment
and a real invocation with the native execution identity.

Begin with deterministic probes so model latency cannot hide transport problems.
If a required feature is missing, retain the source/plan and report the exact
blocker. Building a business agent does not authorize changing service images,
platform feature flags, IAM or authentication to make a demo pass.

## Data tools and resources

Use the actual target's SQLTool, RAGTool, selected DI endpoint or other supported
service. Ontology/DI bindings are independent capabilities, neither assumed.
Label an explicitly selected compatibility mode when a requested route is absent.

For compatible DI A2A integrations, copy the bundled plugin
`runtime/di_a2a.py` unchanged to generated `agent/di_a2a.py` and include that
path explicitly in `app.json.files`. Generate business queries, filters and
preparation plans in separate helpers that call its `query` function with the
verified endpoint and bound DI Agent ID. This preserves the maintained transport,
strict typed financial-result parser, limits and provenance instead of
regenerating authentication code. The numerical helper is not a parser for
text-only business definitions or KB answers.

Its native A2A POST and full-cache GET select the SDK's trusted, lake-scoped
LakeProxy routes up front. Both sign with the compute resource principal and
forward trusted `AuthContext.dh_user_principal` unchanged as `dh-user-principal`,
with `x-aidp-source: compute`. The query route must verify the signed execution
identity and workspace USER permission before forwarding its represented user
to DI. The cache route preserves API-handler workspace and DFL ownership checks.
Missing native routes are an unsupported target capability, not permission to
retry the advertised WebSocket gateway or another identity. Missing primary or
signer fails closed. Preserve endpoint binding and disabled redirects. A GenAI
remote signer alone does not forward the effective identity to DI.

The effective primary is not necessarily the chat caller. In the verified AIDP
Gateway profile it comes from `deployment.metadata.userPrincipal`; without a
run-as override, the fallback is the **deployer**, not necessarily the agent's
creator or current user. The original invoking identity is carried separately
as `aidp-caller-principal` and can populate
`AuthContext.caller_dh_user_principal`. Do not substitute one identity for the
other or populate either from app arguments. Record and verify the selected
deployment's run-as behavior before describing its data-access policy. A
successful same-user query does not prove per-caller DI authorization or
multi-user isolation.

Use typed complete aggregates for calculations; do not extract financial values
from prose or treat preview rows as a whole dataset. Retain arguments/query,
timestamp, source, request ID and completeness. Bound model inputs. Large data
needs an explicit paginated/reference contract outside model messages.

A2A inline artifacts can cap rows and column metadata below the requested
`maxResultRows`. That is a transport preview, not evidence that the query returned
only those rows. The shared `query` helper follows a valid `cache_key` to the
bound workspace's read-only `deepinsights/cache/{cacheKey}` endpoint and decodes
the complete Arrow result. Include `pyarrow` in generated agent dependencies.
For operator-side reads, pass the verified binding's `target.dataPlaneEndpoint`
as `data_plane_endpoint`: an advertised workbench A2A host may not route the cache
REST API for that caller. The helper keeps the bound workspace path and accepts
only a trusted HTTPS OCI data-plane origin. Native cache GET selects the SDK's
trusted, lake-scoped LakeProxy endpoint before sending the request. It preserves
the compute RP signer and the original signed effective-principal assertion,
checks the runtime lake/workspace and disables redirects. The target must
register the exact native DI A2A POST and cache GET operations and verify the
signed execution identity before forwarding. The POST requires explicit current
workspace USER access; the GET retains API-handler workspace RBAC and DFL cache
ownership. Do not unwrap the assertion in generated clients.

Qualify a result larger than the inline preview through this native path using
the actual execution identity. A successful A2A query or operator cache read
does not establish native full-result access. A 404 can mean an unregistered
operation or an authorization denial: correlate the returned request ID and
server operation before choosing a scoped platform resolution. Retain failures;
do not switch signers, identities or routes after denial, or inject operator
results. Platform changes need their own authorization. Qualify full native
preparation before claiming the agent ready.

A successful POST followed by a matching-key `found:false` is not proof of
pagination or lost data. Compare that key's writer and reader partitions on the
same backend using the exact deployed hashing version. Client headers alone do
not prove the identity DI receives: a gateway can replace a supplied assertion
with its authenticated compute principal. A large serialized compute principal
can also exceed a downstream identity-header limit after DI signs it, leaving an
anonymous cache writer. Use sizes, fixed validation markers and identity-equality
booleans; never expose principals or credentials. Correct the verified identity
handoff instead of increasing limits or reading another owner's partition.
The helper verifies the cache key, declared and decoded row counts, schema and
byte limits; missing, evicted or inconsistent full results fail visibly. Both
requests use the same trusted native identity. No preview or prose fallback.

`row_limit` bounds complete retrieval (at most 10,000 rows). The default
`result_budget_bytes` remains 32 KiB for model-bound output; preparation can
explicitly choose a larger bounded budget, such as 1 MiB, without passing the
full dataset to a model. A result exceeding the row limit remains visibly
truncated; callers must not publish it as complete. Use documented pagination
or references when a required result exceeds the configured bounds. Preserve
the requested grain: a daily requirement still needs actual daily source data.
Qualify the largest expected result through full retrieval and reconciliation,
not by changing the business query to fit an inline artifact.

Native packaging snapshots source for deployment. Running processes do not
automatically execute later workspace edits. A tool ZIP is a matching build
artifact, not evidence of a live fetch on each invocation. Keep ZIP contents,
registrations and generated helpers consistent. Resolve resources according
to the target's loader: an entrypoint may be relocated, making a packaged helper
or resource location safer than the entry file's `__file__`. Never substitute
a developer-specific filesystem path or private service hostname.

## Recorded qualification example

See the [native-runtime verification record](../../../docs/native-runtime-verification.md)
for a generated agent deployment, typed actions, real checkpoint progression and
a read-only reconnect. Historical and fresh checks are identified separately;
their documented limits do not replace qualification on the selected target.
