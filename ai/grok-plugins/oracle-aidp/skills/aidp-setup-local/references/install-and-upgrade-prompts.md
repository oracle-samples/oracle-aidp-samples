# Install and upgrade prompts

Read this from setup's prerequisite step whenever the prerequisite script returns an install or upgrade action, or reports anything missing or invalid. It holds the exact questions and the installation steps.

## Upgrade prompt: stop and wait

When an `upgrade_aidp_packages` or `install_aidp_packages` action has `command: null`, there is nothing safe to run yet. Never build an install or upgrade command yourself in that case. If `actions` also contains `restore_pip`, offer to run its command first, because no matching release can be verified without pip; after the user agrees and it succeeds, rerun the script. If the index could not be read, first apply the network-permission rerun described in setup's prerequisite step; a rerun that verifies a version returns a command. Otherwise report its `reasons` and `blocked` text in a user-visible reply and do not ask the upgrade question or stop. Continue with the pending request using the installed CLI when it works; when a package is missing or `aidp_cli` is below its required version, setup cannot complete until a matching release can be verified.

When `actions` contains `upgrade_aidp_packages` with a command, this is a stopping point. Do not run the pending AIDP request, including a read-only one, until the user has answered.

1. In a user-visible reply, report its `reasons`, show its `command`, and ask:

   ```text
   Would you like me to upgrade aidp-cli and aidp-python-client to <target_version>?
   ```

   For `install_method` `virtualenv`, explain briefly that the packages go into a dedicated environment to keep installations separate. Offer `alternative_command` only when present.
2. End the turn and wait for the answer. A progress or status update that mentions the problem and then continues does not count as asking, because those updates may be collapsed or skimmed. Use the host's question tool when one is available.
3. Keep this prompt about the upgrade; defer instance, endpoint, and authentication questions until all planned installations and final prerequisite checks finish.
4. If the user declines, keep the reported status and continue with the pending request without asking again this session. If the user agrees, run that exact command, rerun the script, report the updated versions, and then continue with the pending request. For `install_method` `virtualenv`, rerun the script with `--aidp <verify_aidp>` to verify the new CLI, then save its changed selection and apply its session command environment. This explicit verification overrides a still-working old context path.

The mismatch or update itself does not make the AIDP CLI unusable; it only requires this question before continuing.

## Missing prerequisites

If anything is missing or invalid, list exactly what is required and ask:

```text
Would you like to install the missing prerequisites yourself, or would you like me to install them for you?
```

- If the user chooses self-installation, provide relevant guidance from [references/installation.md](installation.md), wait for confirmation that installation is complete, then validate every missing item again. Do not proceed while a required prerequisite still fails.
- If the user asks the agent to install them, treat that response as approval for all missing prerequisites already listed and begin installation without another conversational confirmation. Briefly state what is being installed, but do not ask `May I run these commands?` or pause between packages. Then follow [references/installation.md](installation.md):
  - Install Python 3.9 or later and/or pip only when the bootstrap checks found them missing and the user explicitly confirmed installation of those listed components. Reuse any working assistant or machine runtime instead of installing another Python. Follow the established installer guidance for the detected operating system.
  - Follow the [Windows installation sequence](installation.md#windows-oci-cli-installation) on Windows; it owns the separate package destinations, OCI-first ordering and MSI recovery. Other platforms retain their existing flow.
  - Install the AIDP Python client and CLI together in a dedicated virtual environment when no working Python CLI exists; keep any TypeScript installation intact. Use the configured Python package index. When the prerequisite script returned `install_aidp_packages`, run its `command`; this install question replaces the upgrade prompt for that action. Otherwise follow [references/installation.md](installation.md).
- Follow [installation process handling](installation.md#installation-process): retain and poll the original installer session to completion before the next package or verification step; avoid repeated CPU/process checks. For failed downloads, stalled installers, or Windows path/script errors, use [setup troubleshooting](troubleshooting.md), also used by `/oracle-aidp:doctor`. Normal setup may recover directly without asking the user to run doctor.
- Complete [final installation verification](installation.md#final-verification), then present the updated summary. If a required check fails, apply the relevant troubleshooting procedure; its specific stopping rules take priority over generic retry guidance.

Ask again only if installation requires a materially different action that was not covered by the summary, such as installing a package manager, using elevated privileges, replacing existing configuration, or modifying files outside the active environment. System- or tool-generated permission prompts may still appear and are separate from the skill's conversational approval.

Do not query GitHub releases or download release archives during setup except to obtain and verify the official Windows OCI MSI after the user explicitly chooses the documented fallback. This exception does not apply to AIDP packages. Use the configured Python package index for latest-version checks and upgrades as described in [references/installation.md](installation.md). Describe an older installed version as having an update available, never as unsupported; only report an explicit minimum-version requirement from an authoritative AIDP source.
