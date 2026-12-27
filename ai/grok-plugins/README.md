# Oracle AI Data Platform - Grok Build plugins

Grok Build plugins for Oracle AI Data Platform (AIDP).

This directory does not contain plugin code. The repository-root Grok
marketplace index points at each plugin in the repository that maintains it,
pinned to a full commit SHA, so Grok installs the maintained plugin and nothing
is copied here.

## Marketplace

- **Name:** `oracle-aidp-grok`
- **Manifest:** [`.grok-plugin/marketplace.json`](../../.grok-plugin/marketplace.json) at the repository root

Grok lists the source under the repository name, `oracle-aidp-samples`.

## Plugins

| Plugin | Version | Source | Purpose |
|---|---|---|---|
| `oracle-aidp` | 1.0.0 | [`oracle/aidataplatform-sdk`](https://github.com/oracle/aidataplatform-sdk) `plugins/aidp/claude`, pinned commit | Set up the AIDP CLI, sign in to OCI, and list, inspect, create, update, and delete AIDP resources such as workspaces, clusters, notebooks, workflows, catalogs, credentials, and volumes. Asks for confirmation before chargeable, destructive, or credential changes. |

`oracle-aidp` is the Oracle AI Data Platform plugin for Codex and Claude Code,
maintained by the AIDP SDK team. Grok Build loads it from its Claude Code
package. Its 1.0.0 release is in progress in
[oracle/aidataplatform-sdk#36](https://github.com/oracle/aidataplatform-sdk/pull/36).

## Install

Requires [Grok Build](https://x.ai/cli), an xAI account with available usage,
and git access to GitHub.

```bash
grok plugin marketplace add oracle-samples/oracle-aidp-samples
grok plugin install oracle-aidp --trust
```

You can also open `/marketplace` in Grok, select `oracle-aidp` under the
`oracle-aidp-samples` source, and press `i`.

Adding the marketplace checks out this samples repository to read the index;
installing the plugin then fetches `oracle/aidataplatform-sdk` at the pinned
commit.

Start a new Grok session after installing, then ask, for example,
"Set up the AIDP CLI on my machine", or run `/oracle-aidp:setup`. Use the full
`/oracle-aidp:doctor` name for the diagnostic, because `/doctor` runs Grok's
own diagnostic.

## Data and privacy

The plugin stores a few connection preferences locally in
`~/.config/aidp/context.json` and does not transmit that file. Grok Build is an
xAI service, though: the files Grok reads and the output of the commands it
runs, including resource names and OCIDs, become part of the conversation that
xAI processes. Review your organization's policy before using it with
production tenancies.

## Update

```bash
grok plugin marketplace update oracle-aidp-samples
grok plugin update oracle-aidp
```

## Maintaining the pin

Issues with the plugin itself belong in
[oracle/aidataplatform-sdk](https://github.com/oracle/aidataplatform-sdk/issues).
To move to a newer plugin release, change `sha` (and `version`) for the entry
in `.grok-plugin/marketplace.json` to the release commit, then check it:

```bash
python3 -m unittest discover -s ai/grok-plugins/tests
grok plugin marketplace add ./
grok plugin install oracle-aidp --trust
grok plugin details oracle-aidp
```

## Adding another Grok plugin

Add an entry to the repository-root `.grok-plugin/marketplace.json`. Prefer a
`url` source pinned to a full commit `sha` (with `path` for a plugin in a
subdirectory) over copying plugin code into this repository. See Grok Build's
plugin guide (`/docs plugins` in Grok).
