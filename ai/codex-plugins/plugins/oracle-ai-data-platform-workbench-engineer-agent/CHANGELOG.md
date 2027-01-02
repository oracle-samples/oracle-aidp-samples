# Changelog

All notable changes to this plugin are documented here. Format loosely follows [Keep a Changelog](https://keepachangelog.com/).

## [Unreleased]

- **`aidp-spark-optimization`: lessons from long Delta MERGE pipelines on OCI Data Flow** (Spark 3.5.0, load tests with synthetic data):
  - New reference `10-oci-data-flow.md`: where settings go, which log holds what, exit code 137, keeping the event log, A/B runs.
  - `08-delta-lake.md`: a MERGE with many null-safe comparisons can hang in planning once its target has deletion vectors
    (optimizer rule `PruneFilters`), with a reproduction and the setting that avoids it; deletion vectors for several MERGEs
    in a row; why a first OPTIMIZE is slow on an idle cluster.
  - `05-codegen.md`: full JVM code cache as a likely reason for executors that stay slow. `04-memory-and-spill.md`: exit code 137.
  - `01-partitioning.md`: a higher `shuffle.partitions` can mean more files in MERGE pipelines. `02-joins.md`: check for a broadcast
    threshold of `-1`. `06-caching-materialization.md`: register only the missing partitions.
  - `diagnosis.md`: idle executors with a busy driver, stragglers on one executor, run-to-run spread, non-deterministic results.
  - **Corrected:** `minFileSize` equal to `maxFileSize` doesn't make OPTIMIZE re-pack everything (checked on Delta 3.2.0);
    `merge.repartitionBeforeWrite.enabled` is on by default in Delta 3.1 and 3.2.
- `aidp-spark-debugging`: triage hints for both cases.
- Security: live-run notes in the CHANGELOG, `references/` and skills no longer carry the
  test tenancy's name, Object Storage namespace, DataLake OCIDs or workspace and cluster ids.

## [0.1.0+codex.20260623113518] — 2026-06-23 (initial release)

First public release of the **Codex CLI** plugin for the Oracle AI Data Platform (AIDP) Workbench Engineer Agent. Mirrors the Claude Code plugin (`ai/claude-code-plugins/oracle-ai-data-platform-workbench-engineer-agent`). Codex has no separate "commands" or "agents" abstraction at the plugin layer — everything is folded into the `skills/` directory.

### Skills (37)

The full AIDP data-engineering surface: catalog discovery and grounding, plain-English Spark SQL, AI-in-SQL (`ai_generate`), the Delta lifecycle (CREATE/INSERT/UPDATE/DELETE/MERGE/OPTIMIZE/VACUUM/DESCRIBE HISTORY/time-travel), file ingestion, data profiling and quality, pipelines/jobs, cluster provisioning, governance (roles, credentials, Delta Sharing, audit), agent flows, MLOps, migration, and workspace administration. SKILL.md content is kept identical to the Claude Code plugin so guidance stays in sync.

### Codex-specific packaging

- **Helper layout.** The Spark-SQL helper and readiness check live in `aidp/` (`aidp_sql.py`, `check_env.py`) instead of the Claude `scripts/` dir. Every skill references `$HOME/.aidp/aidp_sql.py`.
- **SessionStart hook.** `hooks/session_start.py` stages `aidp/` → `~/.aidp/` and runs the staged `check_env.py` (installs Python deps if missing, reports OCI readiness) on each session.
- **MCP is optional.** `.mcp.json.template` documents how to wire the optional AIDP MCP accelerator; the plugin is fully self-contained without it (`oci raw-request` + the bundled helper). The filled `.mcp.json` is git-ignored.
