# Recorded A2App native-runtime qualification

This record separates historical native-run receipts from the fresh read-only verification. It covers one generated high-code agent on native Agent Flow Compute in a development AIDP environment. It is not universal runtime qualification. Published evidence excludes resource identifiers, service URLs, credentials, interrupt tokens, product identities and human-review text. Original receipts remain private.

## Historical deployment and native execution

A generated high-code `CODE` agent was registered on December 4, 2026. Its native Agent Flow Compute deployment progressed from `CREATING` to `ACTIVE`. The API deployment type was `PROD` in a development AIDP environment; this is not a claim of production-environment qualification.

| Observation | Private receipt | Safe result |
| --- | --- | --- |
| High-code agent created | `created-agent.json` | `type=CODE`; the created-agent key matches the active deployment's agent key |
| Native deployment submitted | `deployment-submission.json` | `CREATING`, December 4, 2026 23:17:33 UTC |
| Native deployment became ready | `deployment-status.json` | `ACTIVE`; same deployment and selected compute as the submission |
| Native initialization | `native-initialize.json` | Application status `ok`, process version 1, native task completed, interrupt receipt present |
| Explicit preparation process | `native-prepare.json` | Application status `ok`, process version 2, interrupt receipt present; recorded wall duration 29.15 s |
| Typed dashboard display | `native-dashboard.json` | Application status `ok`; 116 monthly rows and 10 ranked products; 2 A2UI messages; approximately 3.02 s |
| Continuing automatic review | `native-automatic.json` | Application status `ok`, process version 3; 9 eligible and analyzed items, 3 flagged, 3 pending human review |
| Saved-table report response | `native-report.json` | Application status `ok`; an idempotent replay is recorded; saved table includes all 9 items |

The initialize, preparation, dashboard and automatic-review receipts share the same native context and generated definition revision `0e0123db96e0066d`. Process versions progress 1 → 2 → 3, and the interrupt receipt changes across process transitions. The strict local client reports `transport=a2a-parts` and `stateAuthority=native-checkpointer`; dashboard and review contain separate A2UI `surfaceUpdate` and `beginRendering` messages. These saved files are normalized client results, not raw A2A request/response envelopes.

A later saved native redeployment receipt on December 7 reports `ACTIVE`. Its normalized automatic-review and human-review views report generated revision `4d3711875e7aa215`, native context groups and process versions 2 → 3 and 3 → 4. These later context groups must not be merged into the December 4 sequence.

## Source and runtime provenance

| Build | Validated/planned source revision | Planned/generated runtime revision |
| --- | --- | --- |
| December 4 historical plan | `23bc7ec495fd4544` | `0e0123db96e0066d` |
| December 7 pinned plan | `74f8e11a37631848` | `4d3711875e7aa215` |
| Current authoring validation and fresh native read | `74f8e11a37631848` | `4d3711875e7aa215` |

The current authoring source matches the same-named source-revision field in the latest pinned plan. The client and native response match that plan's runtime revision. The latest plan records tool-package SHA-256 `348f97a94f1dbc0740073e570680f7b061f93382cfcb5e9c918804c4c8038d3b`; its original temporary archive paths no longer exist. This establishes matching recorded provenance fields without claiming a new archive-byte or control-plane deployment verification today.

## Evidence integrity hashes

| Receipt | SHA-256 |
| --- | --- |
| `created-agent.json` | `ebe6768d1ebb953aa44a80eafa6368c9374ced6936930d2f4eee8d30ba7f278b` |
| `deployment-submission.json` | `9ef965af5caa6ad59af718cd036f791ffe8977e6cc85aba153335c3e0bf4d5a9` |
| `deployment-status.json` | `5d80487d97e5796f96bc4793e8a2ae4ed0e23d5f3c91bc384880926f8b2a84cb` |
| `native-initialize.json` | `cc64b8f3026443ff1a4b8d9067b658a9b5908675505e225eb86da53f0a77a835` |
| `native-prepare.json` | `65478e96c8a3e24b37329f13111b6d0c7a7b0000fe0327fbd6bc07fb09988bef` |
| `native-dashboard.json` | `a6ea00f2b1fd04f06875958a73d5bf1e38a5d18ba6eabb1c4d9f62c9d31bb275` |
| `native-automatic.json` | `cda78bbcb1d2a2be0d08c3c515885e222301fc99745fa22ecd20eb4ab1b03fcd` |
| `native-report.json` | `87dc7dae902affd93658a90e3aa287ec7234fa9b05c881cf606a23efeaffd851` |
| Later active redeployment receipt | `49f77731306ec3fbf7d57f43ce4987136025a18b68bdbf74e0c1b34234707dd6` |

## Limits of the saved evidence

- This demonstrates a successful native deployment and continuing-process run on those dates and target, not universal compatibility across AIDP environments.
- Historical files do not independently establish behavior of the newly repaired gateway on the current PR head. The new blocking-bug regression tests supply that separate evidence.
- The current authoring source validates to source revision `74f8e11a37631848`, exactly matching the December 7 pinned plan. That plan separately records runtime revision `4d3711875e7aa215`, which matches the current client configuration and fresh native response. Source revision and runtime revision are intentionally different fields and must not be compared as if equivalent. The original temporary archive files are no longer available, so their original bytes cannot now be rehashed independently.
- The December 4/7/10 receipts do not establish a native restart. The December 18 isolated restart qualification below separately verifies native pod/process replacement, retained checkpoint state and a successful continuation; it does not establish recovery from a database outage or qualify every application.
- Browser verification records 3 guided decisions and 1 optional change, but `browserDownloadEventConfirmed=false`. Do not claim a verified browser download from that file.
- A successful report response demonstrates artifact generation and replay, not a confirmed file download event.

## Fresh read-only verification

Configured OCI session validation completed successfully without login or refresh. A single read-only status call was made from an isolated copy of the saved local SQLite context using the repaired gateway code. The original SQLite database was opened read-only. This verifies the existing deployed agent only; it does not prepare data, run a business process, deploy code, approve recommendations or send notifications.

At December 10, 2026 22:27 UTC, the current deployed agent returned application status `ok`, generated revision `4d3711875e7aa215`, process phase `ready` and state version 8. The restored table had 9 eligible/analyzed items, 3 flagged, 3 human-reviewed and zero pending. The native context matched the saved client context and the historical December 7 preparation/automatic-review receipts. The separate human-review test-view receipts use another context and are not part of this progression chain. This is a new network read of saved native process state, not a replay of a local command response.

The captured wire metadata shows exactly one A2A `message/send` with a DataPart of MIME type `application/json+aidp-a2app`; HTTP 200 returned a submitted task. One `tasks/get` then returned a completed task with three DataParts: one `application/json+aidp-a2app` and two `application/json+a2ui`. The result included a continuation interrupt receipt and reported native-checkpointer state authority. End-to-end gateway time was approximately 3.06 seconds, with no native task-finalization warning.

This establishes a fresh read-only reconnect to preserved native review state and current typed request/response forwarding. It does not establish recovery after a memory-service or native-worker restart, and it does not claim a new deployment or business-process mutation on today's PR fixes.

Sanitized fresh-read receipt SHA-256: `0375761c63f437e67516822e0a631c83d656a6d9b78980e96c9bac52909032fb`. The [sanitized wire metadata](native-runtime-verification.json) is included for review; no original context or task identifiers are included.


## Repeating the qualification on another target

1. Generate and validate an agent with a read action and a continuing process. Retain the private source revision, generated runtime revision and deployment receipts. Confirm its native deployment becomes `ACTIVE` on the selected Agent Flow Compute before invoking it.
2. Configure the shared client from that deployment's advertised A2A endpoint and pinned component definition. Keep credentials and the completed configuration outside the public source package.
3. Initialize an isolated app session, then invoke a declared read action. Record structured business results and the negotiated A2UI catalog. Capture only request/response method, Part MIME types and task state when collecting public wire evidence.
4. Invoke a process action with an explicit idempotency key and the displayed expected state version. Record the real returned interrupt receipt privately, the progress/version transition, and the resulting native state. A spinner, accepted submission or client-generated continuation is not sufficient evidence.
5. Reopen the client against the same native context and issue a new read without replaying a cached command. Confirm that the saved process state is returned through a new A2A request. Record native-worker or memory-service restart tests separately if those guarantees are claimed.
6. Verify plain chat and the shared browser/CLI paths needed by the generated app. Checkpoint continuity does not imply Agent Hub catalog compatibility or a confirmed browser download.

The blocking-review regressions in `runtime/tests/test_config_security.py`,
`test_gateway_recovery.py`, `test_artifact_actions.py` and `test_ui.mjs` exercise
the repaired client failure paths with controlled transports. The fresh network
read here confirms typed forwarding and native-state reconnect with the repaired
client; no destructive live timeout/crash injection was performed.


## December 18: checkpoint recovery after a native compute restart

A separate deterministic high-code `CODE` fixture was registered and deployed on
a temporary one-core, 16-GB Agent Flow Compute in the same development workbench.
It used `flow_setup`, the native thread/context and `create_checkpoint_saver`
(`AsyncProxyCheckpointClient`). Its three work items were synthetic arithmetic
results; no business source query or runtime model call was needed. This tests
the native persistence/continuation mechanism independently of the Contoso
business implementation and Claude authoring. The public plugin baseline for
offline checks was `1a2969ab58cebb4be91912f89e8fd3d8d567b987`.

1. Initialize an empty native context with a randomly chosen sentinel and pause
   at a Python interrupt. Resume it to produce `[1, 4, 9]`, index `3` and one
   confirmation, then retain its genuine interrupt receipt.
2. Invoke the AIDP `RestartCluster` operation **only on the dedicated test
   compute**. Control-plane receipts record `RESTARTING` through runtime software
   installation and back to `ACTIVE`. The existing demo compute was unchanged.
3. Send a new `inspect` request in the original context. The request contains no
   previous business state. It returns the same sentinel, index, results,
   confirmation count and waiting node. Both the pod identity and Python process
   identity changed; the PID changed from `477` to `476`, with different process
   start ticks and boot identifiers. This was a native runtime replacement, not
   a local-client restart.
4. Resume with the genuine interrupt receipt obtained **before** restart. The
   confirmation count becomes `2`, results remain `[1, 4, 9]`, and a new genuine
   pause receipt is returned. The completed work is not repeated.

Source bytes, agent and context remained unchanged. The post-restart request
was a new A2A call, not a local cached response. The fixture used A2A TextParts;
this run does not replace the separately recorded A2App DataPart qualification
or establish a Claude-driven deployment. Snapshot interrupt lists were empty
on this proxy profile, so continuation used the actual invoke-returned receipt
rather than manufacturing one from snapshot metadata.

The [sanitized restart receipt](native-restart-qualification-20261218.json)
contains state digests, hashed pod/boot/context/sentinel identities, process
start information and the observed control-plane states. Raw resource IDs,
service URLs, interrupt receipts and credentials remain private. Its SHA-256
is `6b49714015f135d08129260ed941a6dc960161e4fbe9d135857754d809ecabb2`. The runtime database itself was not restarted; database-outage recovery and
other targets remain separate qualification work.
