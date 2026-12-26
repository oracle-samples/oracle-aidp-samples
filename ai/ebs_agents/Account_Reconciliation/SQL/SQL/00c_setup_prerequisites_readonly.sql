-- Connection: APPS with dictionary access or an authorized DBA.
-- Read-only gate. Run as APPS with dictionary access or as an authorized DBA. Complete the one-time common setup first.
SET SERVEROUTPUT ON
SET DEFINE OFF
WHENEVER SQLERROR EXIT FAILURE ROLLBACK
DECLARE
  n NUMBER;
BEGIN
  SELECT COUNT(*) INTO n FROM dba_users
   WHERE username='READ_APP_SECURE' AND editions_enabled='Y';
  IF n<>1 THEN RAISE_APPLICATION_ERROR(-20740,'Complete reader editioning in guide Step 1'); END IF;
  SELECT COUNT(*) INTO n FROM apps.fnd_oracle_userid
   WHERE UPPER(TRIM(oracle_username))='READ_APP_SECURE';
  IF n<>1 THEN RAISE_APPLICATION_ERROR(-20741,'Complete EBS reader registration in guide Step 1'); END IF;
  SELECT COUNT(*) INTO n FROM dba_objects
   WHERE owner='AIDP_EBS_MAP' AND object_name='AIDP_EBS_USER_MAP'
     AND object_type='TABLE' AND status='VALID';
  IF n<>1 THEN RAISE_APPLICATION_ERROR(-20742,'Complete mapping table setup in guide Step 2'); END IF;
  SELECT COUNT(*) INTO n FROM dba_triggers t JOIN dba_objects o
    ON o.owner=t.owner AND o.object_name=t.trigger_name AND o.object_type='TRIGGER'
   WHERE t.owner='AIDP_EBS_MAP' AND t.trigger_name='AIDP_EBS_USER_MAP_AUDIT'
     AND t.status='ENABLED' AND o.status='VALID';
  IF n<>1 THEN RAISE_APPLICATION_ERROR(-20743,'Verify mapping audit trigger in guide Step 3'); END IF;
  SELECT COUNT(DISTINCT grantee) INTO n FROM dba_tab_privs
   WHERE owner='AIDP_EBS_MAP' AND table_name='AIDP_EBS_USER_MAP'
     AND privilege='SELECT' AND grantee='APPS';
  IF n<>1 THEN RAISE_APPLICATION_ERROR(-20744,'Grant direct SELECT on the identity map to APPS only'); END IF;
  DBMS_OUTPUT.PUT_LINE('PASS: schema, registration, mapping object and grant prerequisites.');
END;
/
-- DBA review: resolve role inheritance and direct bypass access before release.
SELECT grantee,privilege FROM dba_sys_privs
 WHERE grantee='READ_APP_SECURE' AND privilege='EXEMPT ACCESS POLICY';
SELECT grantee,granted_role FROM dba_role_privs WHERE grantee='READ_APP_SECURE';
-- This is a metadata gate, not proof of user-level access or role safety.
