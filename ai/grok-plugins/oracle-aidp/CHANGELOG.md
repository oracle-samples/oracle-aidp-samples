# Changelog

All notable changes to this plugin are documented here.

## [1.0.0] - 2026-12-15

### Added

- Initial Grok Build release of the Oracle AI Data Platform plugin. It brings
  the same skills as the Codex and Claude Code plugins in
  [oracle/aidataplatform-sdk](https://github.com/oracle/aidataplatform-sdk)
  (plugin version 1.0.0, commit d5f91e43) to Grok Build:
  - `aidp-setup-local`: check prerequisites, install the AIDP CLI and Python
    client, configure OCI authentication, and validate access to an AIDP
    instance.
  - `aidp-cli`: list, inspect, create, update, and delete AIDP resources, with
    confirmation before chargeable, destructive, or credential changes, and
    protected handling of sensitive inputs.
  - `/oracle-aidp:setup` and `/oracle-aidp:doctor` commands. Use the full
    `/oracle-aidp:doctor` name, because `/doctor` runs Grok's own diagnostic.
- Grok marketplace index at the repository root (`.grok-plugin/marketplace.json`,
  marketplace `oracle-aidp-grok`).
