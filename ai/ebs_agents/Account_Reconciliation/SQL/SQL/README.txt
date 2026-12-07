ACCOUNT RECONCILIATION SQL

Use the Account_Reconciliation VPD Implementation Guide.docx for the SQL
execution sequence. Complete the common EBS setup once per environment.
Use the existing shared schemas and mapping table for Account Reconciliation.

Install in a dedicated session per account in the approved EBS edition.
Complete the target-specific EBS registration and online patching review first.

1. DBA: complete Schema_setup/01_enable_editions_dba.sql as applicable.
   Complete schema registration and shared map setup per the guide.
   Grant SELECT on AIDP_EBS_MAP.AIDP_EBS_USER_MAP to APPS only for ARC.
   Do not grant map access or FND_USER access to READ_APP_SECURE.
   Keep security administration privileges with the authorized installer.
2. APPS: run SQL/00_preflight_readonly.sql, 00c_setup_prerequisites_readonly.sql,
   and 00b_dependency_preflight_readonly.sql. The first two need dictionary access.
3. APPS: run 01c_apps_ebs_aidp_gl_access.sql, then
   02_apps_package_helpers_views.sql on a fresh install. If these objects
   already exist, compare their source and validation status before reuse.
   Both are create-only. In 02, check USER_ERRORS if compilation fails.
   If dependencies are correct and only the package body is invalid, APPS
   can compile the body and check its status again. For incomplete ARC
   objects from a failed 02, use the reviewed recovery procedure below.
4. APPS: run 03_apps_reader_grants.sql. This grants READ on the 45 filtered
   views and EXECUTE on the current-session mapping check. Use the ARC
   views for SQL examples. With no identity, AIDP_ARC_V01 returns no rows.
   Oracle requires READ or SELECT WITH GRANT OPTION for underlying objects
   that APPS does not own. Review any missing grant authority with the DBA.
5. APPS: run 04_reader_synonyms_guard_policies.sql using an approved account
   that already has dictionary access, CREATE ANY SYNONYM, CREATE ANY PROCEDURE,
   and EXECUTE on SYS.DBMS_RLS. Recompilation also needs ALTER ANY PROCEDURE.
   An authorized DBA installer can run this script if APPS lacks these privileges. It resumes by checking and reusing matching
   objects and adding missing objects. It can replace a guard that matches
   the supported legacy definition. If source, synonyms or policy options differ,
   investigate the mismatch. Keep traffic paused through verification.
   Schema_setup/02_recompile_arc_synonyms_dba.sql is conditional recovery
   for invalid synonyms. Script 06 is the policy verification gate.
6. APPS: run 05_fa_activation_after_access_review.sql only after native
   FA entitlement review. If this agent does not use Fixed Assets, skip 05 and
   go to 06. Use 08_fa_deactivation_recovery.sql to return
   the approved mode to PENDING if needed.
7. READ_APP_SECURE: run 06_verify_reader_readonly.sql with no identity.
   APPS with dictionary access: run 06b_verify_runtime_grants_dba_readonly.sql.
   READ_APP_SECURE: run 07_identity_test_template.sql with preapproved
   fixture values in a dedicated test session. If you need candidate test
   values, run the read-only 07a finder as APPS. Run these SQL scripts in
   database sessions. For the platform identity check use a supported
   agent query with independently known EBS access for both users.

EXISTING INSTALLATIONS

Pause ARC traffic. Run 03 before 04 so the revised guard can compile.
Existing SELECT grants are separate from the READ grants from script 03.
After the guard changes, run 06a_remove_legacy_arc_select_grants.sql as APPS
to remove the old ARC SELECT grants while keeping READ. Review the separate
legacy grants on FND_USER and the map, and the reader's setup privileges. Account for other workloads sharing the reader
before revoking shared grants or roles. If another workload still needs
a privilege that fails 06b, resolve the shared-account dependency before
releasing this bundle. Repeat 06, 06b, and 07 after the privilege changes.

RECOVERY

Script 09 removes the ARC objects from 02 through 04, including an incomplete
02 installation. Use it only for the reviewed ARC objects after capturing
definitions, grants and FA settings. It leaves schema registration, editioning,
accounts, the shared mapping, the GL package from 01c, and other workloads'
grants in place. Review legacy grants separately. Oracle commits DDL and
policy changes independently. A later error does not undo earlier changes.

IDENTITY AND RELEASE

AIDP must set CLIENT_IDENTIFIER from the authenticated sign-in identity for
each request, including after connection pool reuse. Oracle limits this
identifier to 64 bytes. The mapping comparison ignores case and preserves
whitespace. Use the actual sign-in format with no leading or trailing spaces.

The reader schema still owns its private synonyms and guard.
A direct reader session can set CLIENT_IDENTIFIER. Keep the reader credential
and arbitrary SQL access outside end-user reach. Script 07 simulates a session
identity for testing. It cannot certify the platform identity boundary.
Complete a live AIDP test with different entitled users, an unmapped user,
and connection reuse before releasing to production.

The ZIP includes database SQL only. Validate native EBS entitlement results,
financial reconciliations, catalog synonym discovery, online patching, SQLTool
argument handling, and representative query plans on the target. The guide
and agent runtime remain separate artifacts.
