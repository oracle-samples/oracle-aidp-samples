-- Connection: Authorized DBA.
PROMPT === ARC SYNONYM REVALIDATION 20261126 ===
-- Run as authorized DBA in a fresh target EBS database/PDB session.
-- Uses only ALTER SYNONYM ... COMPILE on the 45 existing reader ARC synonyms.
-- No DROP, CREATE, replacement, grants, policy changes or FORCE.
-- DBA privileges for altering another schema's synonyms must already exist.
-- Use the approved EBS edition; this script does not switch editions.
SET DEFINE OFF
SET SERVEROUTPUT ON
SET FEEDBACK ON
SET LINESIZE 240
WHENEVER SQLERROR EXIT FAILURE ROLLBACK
SELECT SYS_CONTEXT('USERENV','DB_NAME') db_name,
       SYS_CONTEXT('USERENV','CON_NAME') container_name,
       SYS_CONTEXT('USERENV','CURRENT_EDITION_NAME') edition_name,
       SYS_CONTEXT('USERENV','SESSION_USER') session_user FROM dual;

-- Show actual target objects and grants before any attempted compilation.
SELECT s.synonym_name, s.table_owner, s.table_name, s.db_link,
       v.object_type target_type, v.status target_status,
       CASE WHEN EXISTS (
         SELECT 1 FROM dba_tab_privs p WHERE p.owner=s.table_owner
          AND p.table_name=s.table_name AND p.grantee='READ_APP_SECURE'
          AND p.privilege='READ') THEN 'YES' ELSE 'NO' END direct_read
FROM dba_synonyms s LEFT JOIN dba_objects v
 ON v.owner=s.table_owner AND v.object_name=s.table_name AND v.object_type='VIEW'
WHERE s.owner='READ_APP_SECURE'
 AND REGEXP_LIKE(s.synonym_name,'^AIDP_ARC_V(0[1-9]|[1-3][0-9]|4[0-6])$')
 AND s.synonym_name<>'AIDP_ARC_V26'
ORDER BY s.synonym_name;

DECLARE
  n NUMBER;
  obj VARCHAR2(30);
BEGIN
  SELECT COUNT(*) INTO n FROM dba_users
   WHERE username='READ_APP_SECURE' AND editions_enabled='Y';
  IF n<>1 THEN RAISE_APPLICATION_ERROR(-20101,'Reader editioning is not enabled'); END IF;
  SELECT COUNT(*) INTO n FROM dba_objects
   WHERE owner='READ_APP_SECURE' AND object_name='AIDP_ARC_SYNONYM_GUARD'
     AND object_type='FUNCTION' AND status='VALID' AND editionable='Y';
  IF n<>1 THEN RAISE_APPLICATION_ERROR(-20102,'Expected valid editionable reader guard'); END IF;

  -- Verify ALL targets before any ALTER, so wrong/missing targets stop the run.
  FOR i IN 1..46 LOOP
    IF i<>26 THEN
      obj:='AIDP_ARC_V'||TO_CHAR(i,'FM00');
      SELECT COUNT(*) INTO n FROM dba_synonyms
       WHERE owner='READ_APP_SECURE' AND synonym_name=obj
         AND table_owner='APPS' AND table_name=obj AND db_link IS NULL;
      IF n<>1 THEN RAISE_APPLICATION_ERROR(-20103,'Missing or unexpected synonym target: '||obj); END IF;
      SELECT COUNT(*) INTO n FROM dba_objects
       WHERE owner='APPS' AND object_name=obj AND object_type='VIEW' AND status='VALID';
      IF n<>1 THEN RAISE_APPLICATION_ERROR(-20104,'APPS target view missing or invalid: '||obj); END IF;
      SELECT COUNT(*) INTO n FROM dba_tab_privs
       WHERE owner='APPS' AND table_name=obj AND grantee='READ_APP_SECURE' AND privilege='READ';
      IF n=0 THEN RAISE_APPLICATION_ERROR(-20105,'Required direct READ missing: APPS.'||obj); END IF;
    END IF;
  END LOOP;

  FOR i IN 1..46 LOOP
    IF i<>26 THEN
      obj:='AIDP_ARC_V'||TO_CHAR(i,'FM00');
      SELECT COUNT(*) INTO n FROM dba_objects
       WHERE owner='READ_APP_SECURE' AND object_name=obj AND object_type='SYNONYM'
         AND status<>'VALID';
      IF n=1 THEN
        EXECUTE IMMEDIATE 'ALTER SYNONYM READ_APP_SECURE.'||obj||' COMPILE';
        DBMS_OUTPUT.PUT_LINE('Recompiled READ_APP_SECURE.'||obj);
      END IF;
      SELECT COUNT(*) INTO n FROM dba_objects
       WHERE owner='READ_APP_SECURE' AND object_name=obj AND object_type='SYNONYM'
         AND status='VALID' AND editionable='Y';
      IF n<>1 THEN RAISE_APPLICATION_ERROR(-20106,'Synonym still invalid or not editionable: '||obj); END IF;
    END IF;
  END LOOP;
  DBMS_OUTPUT.PUT_LINE('PASS: all 45 ARC reader synonyms are VALID and editionable.');
END;
/
SELECT object_type,status,COUNT(*) object_count FROM dba_objects
WHERE owner='READ_APP_SECURE'
 AND ((object_type='SYNONYM'
       AND REGEXP_LIKE(object_name,'^AIDP_ARC_V(0[1-9]|[1-3][0-9]|4[0-6])$')
       AND object_name<>'AIDP_ARC_V26')
      OR (object_type='FUNCTION' AND object_name='AIDP_ARC_SYNONYM_GUARD'))
GROUP BY object_type,status ORDER BY object_type,status;
PROMPT Expected: FUNCTION VALID 1 and SYNONYM VALID 45.
PROMPT This is compilation verification, not an authenticated access test.
PROMPT Continue registration and reviewed remaining setup only after successful verification.
PROMPT Run SQL/06_verify_reader_readonly.sql to assert the policy attachments.
