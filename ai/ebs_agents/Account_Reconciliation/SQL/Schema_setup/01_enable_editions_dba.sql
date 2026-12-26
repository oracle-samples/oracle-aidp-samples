-- Connection: Authorized DBA.
-- STEP 1: Dedicated DBA session on the intended target EBS database/PDB.
-- Revision 2026-11-26: recover an existing editionable ARC guard invalid ONLY
-- because of ORA-38818. Other invalid objects/errors still block this script.
-- Requires ALTER USER, ALTER ANY PROCEDURE and dictionary read access.
-- No FORCE, DROP, replacement, password changes, grants or policy activation.
-- ENABLE EDITIONS is irreversible and commits implicitly. Review dependencies
-- and schedule under the approved EBS customization procedure before running.
SET DEFINE OFF
SET SERVEROUTPUT ON
SET FEEDBACK ON
WHENEVER SQLERROR EXIT FAILURE ROLLBACK
SELECT SYS_CONTEXT('USERENV','DB_NAME') database_name,
       SYS_CONTEXT('USERENV','CON_NAME') container_name,
       SYS_CONTEXT('USERENV','SESSION_USER') session_user FROM dual;
SELECT username,editions_enabled FROM dba_users WHERE username='READ_APP_SECURE';
SELECT object_name,object_type,status,editionable,edition_name
FROM dba_objects WHERE owner='READ_APP_SECURE' ORDER BY object_type,object_name;
SELECT owner,name,type,referenced_name,referenced_type FROM dba_dependencies
WHERE referenced_owner='READ_APP_SECURE' ORDER BY owner,name,referenced_name;
SELECT name,type,line,position,text FROM dba_errors
WHERE owner='READ_APP_SECURE' AND attribute='ERROR' ORDER BY name,sequence;

DECLARE
  l_editions VARCHAR2(1);
  l_other_invalid NUMBER;
  l_guard_invalid NUMBER;
  l_guard_editionable NUMBER;
  l_38818 NUMBER;
  l_other_errors NUMBER;
BEGIN
  BEGIN
    SELECT editions_enabled INTO l_editions FROM dba_users
    WHERE username='READ_APP_SECURE';
  EXCEPTION WHEN NO_DATA_FOUND THEN
    RAISE_APPLICATION_ERROR(-20001,'READ_APP_SECURE is absent; no user is created.');
  END;
  SELECT COUNT(*) INTO l_other_invalid FROM dba_objects
   WHERE owner='READ_APP_SECURE' AND status<>'VALID'
     AND NOT (object_name='AIDP_ARC_SYNONYM_GUARD' AND object_type='FUNCTION');
  IF l_other_invalid<>0 THEN
    RAISE_APPLICATION_ERROR(-20002,'Other invalid reader objects exist; review before proceeding.');
  END IF;
  SELECT COUNT(*),COUNT(CASE WHEN editionable='Y' THEN 1 END)
    INTO l_guard_invalid,l_guard_editionable FROM dba_objects
   WHERE owner='READ_APP_SECURE' AND object_name='AIDP_ARC_SYNONYM_GUARD'
     AND object_type='FUNCTION' AND status<>'VALID';
  IF l_guard_invalid<>0 THEN
    SELECT COUNT(CASE WHEN INSTR(text,'ORA-38818')>0 THEN 1 END),
           COUNT(CASE WHEN INSTR(text,'ORA-38818')=0
                 AND TRIM(text)<>'PL/SQL: SQL Statement ignored' THEN 1 END)
      INTO l_38818,l_other_errors FROM dba_errors
     WHERE owner='READ_APP_SECURE' AND name='AIDP_ARC_SYNONYM_GUARD'
       AND type='FUNCTION' AND attribute='ERROR';
    IF l_guard_invalid<>1 OR l_guard_editionable<>1
       OR l_38818=0 OR l_other_errors<>0 THEN
      RAISE_APPLICATION_ERROR(-20005,
        'Guard is not the known editionable ORA-38818-only case; review errors first.');
    END IF;
    DBMS_OUTPUT.PUT_LINE('Known ORA-38818 guard accepted for editioning recovery.');
  END IF;
  IF l_editions='Y' THEN
    DBMS_OUTPUT.PUT_LINE('Editioning already enabled; no ALTER USER needed.');
  ELSE
    -- Oracle checks dependency legality. Never retry this with FORCE.
    EXECUTE IMMEDIATE 'ALTER USER READ_APP_SECURE ENABLE EDITIONS';
    DBMS_OUTPUT.PUT_LINE('Editioning enabled without FORCE.');
  END IF;
  IF l_guard_invalid=1 THEN
    -- Recompile its existing source only; do not replace its definition.
    EXECUTE IMMEDIATE 'ALTER FUNCTION READ_APP_SECURE.AIDP_ARC_SYNONYM_GUARD COMPILE';
  END IF;
END;
/

-- Print actual compilation errors before asserting the result.
SELECT name,type,line,position,text FROM dba_errors
WHERE owner='READ_APP_SECURE' AND attribute='ERROR' ORDER BY name,sequence;
SELECT username,editions_enabled FROM dba_users WHERE username='READ_APP_SECURE';
SELECT object_name,object_type,status,editionable,edition_name FROM dba_objects
WHERE owner='READ_APP_SECURE' AND object_name='AIDP_ARC_SYNONYM_GUARD';
DECLARE
  n NUMBER;
BEGIN
  SELECT COUNT(*) INTO n FROM dba_users
   WHERE username='READ_APP_SECURE' AND editions_enabled='Y';
  IF n<>1 THEN RAISE_APPLICATION_ERROR(-20003,'Editioning verification failed.'); END IF;
  SELECT COUNT(*) INTO n FROM dba_objects
   WHERE status<>'VALID' AND (owner='READ_APP_SECURE' OR
     (owner,object_name,object_type) IN
      (SELECT owner,name,type FROM dba_dependencies WHERE referenced_owner='READ_APP_SECURE'));
  IF n<>0 THEN
    RAISE_APPLICATION_ERROR(-20004,
      'Reader/dependent invalid objects remain; stop. Successful DDL cannot be rolled back.');
  END IF;
  DBMS_OUTPUT.PUT_LINE('PASS: editioning enabled; reader and recorded direct dependents valid.');
END;
/
PROMPT Continue with APPS registration after reviewing the output.
PROMPT Existing guard must be compared with approved source before policy installation.
PROMPT Use the revised script 04 to resume after any source review.
