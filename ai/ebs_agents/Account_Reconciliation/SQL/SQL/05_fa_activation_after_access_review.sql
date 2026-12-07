-- Connection: APPS.
-- Run only after target native FA access has been approved.
-- Connect as APPS in a fresh dedicated session with no pending changes.
-- Run this file OR paste its complete contents; no DEFINE or editing is needed.
-- Changes only FA_SECURITY_MODE. Existing approved state is retained.
-- Do not include this in an unattended installation before approval.
SET DEFINE OFF
SET SERVEROUTPUT ON
WHENEVER SQLERROR EXIT FAILURE ROLLBACK

DECLARE
  l_mode VARCHAR2(40);
BEGIN
  IF SYS_CONTEXT('USERENV', 'SESSION_USER') <> 'APPS' THEN
    RAISE_APPLICATION_ERROR(-20720, 'Connect as APPS.');
  END IF;

  SELECT setting_value INTO l_mode
    FROM apps.aidp_arc_sec_cfg
   WHERE setting_name = 'FA_SECURITY_MODE'
   FOR UPDATE;

  IF l_mode = 'PENDING' THEN
    UPDATE apps.aidp_arc_sec_cfg
       SET setting_value = 'NATIVE_PROFILE_APPROVED',
           updated_by = USER,
           updated_at = SYSTIMESTAMP
     WHERE setting_name = 'FA_SECURITY_MODE';
    COMMIT;
    DBMS_OUTPUT.PUT_LINE('SUCCESS: Native FA security mode activated.');
  ELSIF l_mode = 'NATIVE_PROFILE_APPROVED' THEN
    ROLLBACK;
    DBMS_OUTPUT.PUT_LINE('Already activated. No change made.');
  ELSE
    RAISE_APPLICATION_ERROR(-20721, 'Unexpected FA security mode: ' || l_mode);
  END IF;
EXCEPTION
  WHEN NO_DATA_FOUND THEN
    ROLLBACK;
    RAISE_APPLICATION_ERROR(-20722, 'FA_SECURITY_MODE setting is missing.');
  WHEN OTHERS THEN
    ROLLBACK;
    RAISE;
END;
/
SELECT setting_name, setting_value, updated_by, updated_at
FROM apps.aidp_arc_sec_cfg
WHERE setting_name = 'FA_SECURITY_MODE';
PROMPT Expected: NATIVE_PROFILE_APPROVED.
PROMPT Next: connect as READ_APP_SECURE and run 06_verify_reader_readonly.sql.
PROMPT Complete DBA script 06b, then use 07_identity_test_template.sql with approved values.
