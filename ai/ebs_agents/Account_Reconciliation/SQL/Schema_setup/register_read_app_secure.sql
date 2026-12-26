-- Connection: APPS.
-- READ_APP_SECURE: EBS registration only.
-- Run as APPS in a NEW, dedicated SQL*Plus/SQL Developer script session.
-- Do not run in a session with pending application changes.
-- DBA should schedule this under the target EBS customization/change procedure.
-- Source: Oracle EBS 12.2 Developer Guide, custom schema registration:
-- https://docs.oracle.com/cd/E26401_01/doc.122/e22961/T302934T584446.htm
-- This uses the documented CUSTOM / INVALID / NULL / N / B registration values.
-- No CREATE, ALTER, DROP, GRANT, REVOKE or policy changes are performed.
-- Registration changes EBS metadata only; existing registration is never updated.
-- Prerequisite: READ_APP_SECURE already exists and has editions enabled.
-- Prepared 25 November 2026. Not executed against the database.

SET DEFINE OFF
SET SERVEROUTPUT ON
SET SQLBLANKLINES ON
SET FEEDBACK ON
WHENEVER SQLERROR EXIT FAILURE ROLLBACK

DECLARE
  l_count PLS_INTEGER;
  l_editions VARCHAR2(1);
BEGIN
  IF SYS_CONTEXT('USERENV', 'SESSION_USER') <> 'APPS' THEN
    RAISE_APPLICATION_ERROR(-20001, 'Connect as APPS in a dedicated session.');
  END IF;

  BEGIN
    SELECT editions_enabled INTO l_editions
      FROM dba_users WHERE username = 'READ_APP_SECURE';
  EXCEPTION
    WHEN NO_DATA_FOUND THEN
      RAISE_APPLICATION_ERROR(-20002, 'READ_APP_SECURE does not exist. No changes made.');
  END;

  IF NVL(l_editions, 'N') <> 'Y' THEN
    RAISE_APPLICATION_ERROR(-20003,
      'Editioning is not enabled. Stop for DBA review; this script will not enable it.');
  END IF;

  SELECT COUNT(*) INTO l_count
    FROM apps.fnd_oracle_userid
   WHERE UPPER(TRIM(oracle_username)) = 'READ_APP_SECURE';

  IF l_count > 0 THEN
    DBMS_OUTPUT.PUT_LINE('SKIPPED: existing EBS registration retained without modification.');
  ELSE
    apps.fnd_oracle_user_pkg.load_row(
      'READ_APP_SECURE', 'CUSTOM', 'INVALID', NULL, 'N', 'B');

    SELECT COUNT(*) INTO l_count
      FROM apps.fnd_oracle_userid
     WHERE oracle_username = 'READ_APP_SECURE';
    IF l_count <> 1 THEN
      RAISE_APPLICATION_ERROR(-20004, 'Expected one registration row; verification failed.');
    END IF;
    COMMIT;
    DBMS_OUTPUT.PUT_LINE('SUCCESS: READ_APP_SECURE registered with EBS.');
  END IF;
END;
/

SELECT oracle_username, oracle_id, read_only_flag
  FROM apps.fnd_oracle_userid
 WHERE UPPER(TRIM(oracle_username)) = 'READ_APP_SECURE';

SELECT username, editions_enabled
  FROM dba_users
 WHERE username = 'READ_APP_SECURE';

PROMPT Registration check completed. This does not certify full online-patching compliance.
