# Oracle AI Data Platform - Grok Build plugins

Grok Build plugins for Oracle AI Data Platform (AIDP).

## Marketplace

- **Name:** `oracle-aidp-grok`
- **Manifest:** [`.grok-plugin/marketplace.json`](../../.grok-plugin/marketplace.json) at the repository root

Grok lists the source under the repository name, `oracle-aidp-samples`.

## Plugins

| Plugin | Version | Purpose |
|---|---|---|
| [`oracle-aidp`](./oracle-aidp/) | 1.0.0 | Set up the AIDP CLI, sign in to OCI, and list, inspect, create, update, and delete AIDP resources such as workspaces, clusters, notebooks, workflows, catalogs, credentials, and volumes. Asks for confirmation before chargeable, destructive, or credential changes. Same skills as the Codex and Claude Code plugins in [oracle/aidataplatform-sdk](https://github.com/oracle/aidataplatform-sdk). |

## Install

Requires [Grok Build](https://x.ai/cli) and an xAI account with available usage.

```bash
grok plugin marketplace add oracle-samples/oracle-aidp-samples
grok plugin install oracle-aidp --trust
```

You can also open `/marketplace` in Grok, select `oracle-aidp` under the
`oracle-aidp-samples` source, and press `i`.

Start a new Grok session after installing, then ask, for example,
"Set up the AIDP CLI on my machine", or run `/oracle-aidp:setup`.

If the Claude Code version of the plugin is also installed, Grok loads its own
`oracle-aidp` plugin and ignores the Claude Code copy, because both plugins
use the same name.

## Update

```bash
grok plugin marketplace update oracle-aidp-samples
grok plugin update oracle-aidp
```

## Test

The plugin's own checks run with the Python standard library:

```bash
python3 -m unittest discover -s ai/grok-plugins/oracle-aidp/tests
grok plugin validate ai/grok-plugins/oracle-aidp
```

## Authoring a new Grok plugin

Follow Grok Build's plugin guide (`/docs plugins` in Grok). Each plugin needs:

- `.grok-plugin/plugin.json` at the plugin root
- `README.md`, `LICENSE`, `NOTICE`, and `CHANGELOG.md`
- An entry in the repository-root `.grok-plugin/marketplace.json`
