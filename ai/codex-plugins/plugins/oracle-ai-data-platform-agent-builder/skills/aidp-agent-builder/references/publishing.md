# Package and publish

Use the bundled `scripts/build_agent.py` without another source checkout:

```text
python <plugin>/scripts/build_agent.py validate SOURCE
python <plugin>/scripts/build_agent.py package SOURCE --output DEST
python <plugin>/scripts/build_agent.py plan SOURCE --config CONFIG --output DEST
```

Consult its `--help` for current configuration/options. Keep editable source and
tests in the user's selected directory, not the installed plugin cache.

## Explicit source manifest

`app.json` is the source manifest. Its fields are:

```json
{
  "schemaVersion": 1,
  "id": "service-review-agent",
  "title": "Service Review Agent",
  "entrypoint": "agent/main.py",
  "requirements": "agent/requirements.txt",
  "definition": "agent/component-definitions.json",
  "contracts": ["contracts/service-review.md"],
  "files": [
    "agent/main.py",
    "agent/requirements.txt",
    "agent/component-definitions.json",
    "contracts/service-review.md"
  ]
}
```

This illustrates the manifest shape, not a business implementation starter.
List every generated helper, catalog, configuration, mapping and contract that
belongs in the package, including entrypoint/requirements/definition/contracts.
The helper uses this explicit relative-file allowlist rather than walking a
developer's private working directory. Keep credentials, completed target config,
private execution receipts and unbounded datasets outside it.

Validation checks artifact contracts, not business truth or runtime availability.
Packaging builds source/tools from the same listed files. Planning prepares
reviewable upload/create/deploy inputs; it sends no requests. The publisher
flattens the `agent/` prefix at the workspace agent home while retaining helper
subdirectories; `contracts/` stays readable beside the current code.

## Public operations

When installed, prefer Ask AIDP's `aidp_upload_workspace_code`,
`aidp_create_agent` and `aidp_deploy_agent`. Otherwise inspect installed public
`aidp-cli` help and SDK/reference for the target. Use argument arrays/body files.
Do not invent commands, deployment enums, endpoint paths or auth flags from an
old demo. API/service versions require explicit verification.

Reuse the existing authorized OCI profile/mode. Session commands use
`oci session refresh --profile NAME` and
`oci session authenticate --profile-name NAME`. Browser login may need a human;
report that separately from code failure. Never put operator credentials into
generated tools or browser data.

Honor existing authorization to build/deploy the identified agent. Prepare a
concrete plan; ask only when an operation expands scope or lacks permission.
A publish plan does not authorize unrelated agents, source writes, IAM changes
or platform-service patches.

## Current source, history and readiness

AIDP recursively collects the directory selected by `codePathInfo`; upload
include filters do not exclude old descendants already in that directory.
Keep only the current explicit runtime files in the code home: entrypoint,
helpers, JSON definitions, requirements, contracts and tool artifact. The
`agent-source.zip` deployment bundle contains those current files, not history.

The publisher separates runtime and archive uploads. For a selected code home
`/Workspace/my-agent`, archives live in the sibling workspace-volume directory
`/Workspace/my-agent_history/versions/build-001/`. Both upload plans use the
local `workspace/` directory, with disjoint allowlists: `runtimeUploadFiles`
contains current files and `archiveUploadFiles` contains `versions/...` paths.
`uploadFiles` remains the full local inventory, not the runtime upload list.
`archive-upload-request.json` records the separate `upload-archives` operation;
agent creation waits for both uploads. Local `archivePath` remains
`versions/build-001`; remote `workspaceArchivePath` records the history path.
Keep full source/runtime revisions in saved metadata.

For new agents, keep prepared datasets/manifests/claims in a separate app-owned
volume root outside the code prefix as well. Source definitions and prepared
result schemas remain runtime files; actual prepared data is not source code.
When refining an existing agent, preserve its prepared paths and saved-review
bindings. Do not move or delete evidence merely to reorganize deployment files.
Move existing archives outside the code prefix only through an authorized
workspace-volume operation, preserve their bytes and verify the resulting
paths/hashes. Do not delete history or rewrite old snapshots. Legacy archive
manifests may retain their original `packagePath` strings; preserve those bytes.
Verify the remote code prefix, not only the new upload list, before deploying.
To restore history, stage only the selected build's explicit runtime with verified
paths; never deploy the history root.

Check the real deployment and Agent Card/endpoint, not an old Active field.
Verify model-free initialization where designed, real bounded data, supported
typed UI/CLI actions and any promised native continuation. Keep failures/warnings
visible even when partial output exists.

Start the bundled shared runtime using its documented entrypoint. It hosts
transport/discovery/rendering for compatible agents; generated business Python
runs in AIDP. Return actual Preview/Explain URLs after the host starts. Separate
offline validation, a prepared plan, a native deployment and an exercised process.

Its concrete commands are:

```text
python <plugin>/runtime/client.py --config CLIENT_CONFIG serve
python <plugin>/runtime/client.py --config CLIENT_CONFIG describe
python <plugin>/runtime/client.py --config CLIENT_CONFIG invoke COMPONENT ACTION --arguments JSON
python <plugin>/runtime/client.py --config CLIENT_CONFIG chat TEXT
```

`serve` selects a free loopback port by default and prints the actual Preview
and Explain URLs. Keep it running for UI/CLI use. Add `--wait` to an invocation
to follow its declared status action; `--output FILE` saves an action-provided
Markdown report without overwriting an existing file. Do not assume that every
component exposes a start, status, edit or report action: discover its catalog.

For component changes, revise contract/definition, Python and mapping together,
validate, then republish. The shared client build stays unchanged when the new
agent remains within its supported catalog/action capabilities.
