-- Connection: Authorized DBA.
-- Destructive recovery. Run as an authorized DBA in the approved EBS edition.
-- Pause ARC traffic and capture the ARC definitions, grants and FA configuration first.
-- Removes the ARC objects from scripts 02-04, including partially applied installs.
-- Shared EBS_AIDP_GL_ACCESS, reader registration, mapping and accounts stay in place.
-- DDL and policy changes commit independently. Review any errors before retrying.
SET DEFINE OFF
SET SERVEROUTPUT ON
SET SQLBLANKLINES ON
WHENEVER OSERROR EXIT FAILURE ROLLBACK
WHENEVER SQLERROR EXIT FAILURE ROLLBACK

DECLARE
  l_count PLS_INTEGER;
  l_obj VARCHAR2(30);

  PROCEDURE drop_object(p_owner VARCHAR2, p_name VARCHAR2, p_type VARCHAR2) IS
    l_exists PLS_INTEGER;
  BEGIN
    SELECT COUNT(*) INTO l_exists FROM dba_objects
     WHERE owner = p_owner AND object_name = p_name AND object_type = p_type;
    IF l_exists = 1 THEN
      EXECUTE IMMEDIATE 'DROP ' || p_type || ' ' || p_owner || '.' || p_name;
      DBMS_OUTPUT.PUT_LINE('Removed ' || p_owner || '.' || p_name);
    END IF;
  END;
BEGIN
  IF SYS_CONTEXT('USERENV','SESSION_USER') IN ('READ_APP_SECURE','APPS','AIDP_EBS_MAP') THEN
    RAISE_APPLICATION_ERROR(-20701, 'Use an authorized DBA installer connection.');
  END IF;

  -- Stop if another object uses an ARC object, or another policy uses its guard.
  SELECT COUNT(*) INTO l_count FROM dba_dependencies
   WHERE (
     (referenced_owner = 'APPS' AND (
        referenced_name IN ('AIDP_ARC_SEC_CFG','AIDP_ARC_SEC_PKG','AIDP_ARC_SESSION_MAPPED',
           'AIDP_ARC_ACCOUNT_KEYS','AIDP_ARC_ACCOUNT_ALLOWED','AIDP_ARC_LEDGER_KEYS','AIDP_ARC_LEDGER_VISIBLE')
        OR (REGEXP_LIKE(referenced_name,'^AIDP_ARC_V(0[1-9]|[1-3][0-9]|4[0-6])$')
            AND referenced_name <> 'AIDP_ARC_V26')))
     OR (referenced_owner = 'READ_APP_SECURE' AND (
        referenced_name = 'AIDP_ARC_SYNONYM_GUARD'
        OR (REGEXP_LIKE(referenced_name,'^AIDP_ARC_V(0[1-9]|[1-3][0-9]|4[0-6])$')
            AND referenced_name <> 'AIDP_ARC_V26')))
   ) AND NOT (
     (owner = 'APPS' AND name IN ('AIDP_ARC_SEC_CFG','AIDP_ARC_SEC_PKG','AIDP_ARC_SESSION_MAPPED',
           'AIDP_ARC_ACCOUNT_KEYS','AIDP_ARC_ACCOUNT_ALLOWED','AIDP_ARC_LEDGER_KEYS','AIDP_ARC_LEDGER_VISIBLE'))
     OR (owner = 'READ_APP_SECURE' AND name = 'AIDP_ARC_SYNONYM_GUARD' AND type = 'FUNCTION')
     OR (name <> 'AIDP_ARC_V26' AND REGEXP_LIKE(name,'^AIDP_ARC_V(0[1-9]|[1-3][0-9]|4[0-6])$')
         AND ((owner = 'APPS' AND type = 'VIEW') OR (owner = 'READ_APP_SECURE' AND type = 'SYNONYM')))
   );
  IF l_count <> 0 THEN
    RAISE_APPLICATION_ERROR(-20770, 'Other database objects depend on ARC. Review DBA_DEPENDENCIES first.');
  END IF;
  SELECT COUNT(*) INTO l_count FROM dba_synonyms
   WHERE table_owner IN ('APPS','READ_APP_SECURE')
     AND table_name <> 'AIDP_ARC_V26' AND REGEXP_LIKE(table_name,'^AIDP_ARC_V(0[1-9]|[1-3][0-9]|4[0-6])$')
     AND NOT (owner = 'READ_APP_SECURE' AND synonym_name = table_name
              AND table_owner = 'APPS' AND db_link IS NULL);
  IF l_count <> 0 THEN
    RAISE_APPLICATION_ERROR(-20770, 'Other synonyms target ARC. Review DBA_SYNONYMS first.');
  END IF;

  SELECT COUNT(*) INTO l_count FROM dba_policies
   WHERE (pf_owner = 'READ_APP_SECURE' AND package IS NULL AND function = 'AIDP_ARC_SYNONYM_GUARD')
      OR (object_owner IN ('APPS','READ_APP_SECURE') AND object_name <> 'AIDP_ARC_V26'
          AND REGEXP_LIKE(object_name,'^AIDP_ARC_V(0[1-9]|[1-3][0-9]|4[0-6])$'));
  DECLARE
    l_owned PLS_INTEGER;
  BEGIN
    SELECT COUNT(*) INTO l_owned FROM dba_policies
     WHERE object_owner = 'READ_APP_SECURE' AND object_name <> 'AIDP_ARC_V26'
       AND REGEXP_LIKE(object_name,'^AIDP_ARC_V(0[1-9]|[1-3][0-9]|4[0-6])$')
       AND policy_group = 'SYS_DEFAULT' AND policy_name = 'AIDP_ARC_IDENTITY'
       AND pf_owner = 'READ_APP_SECURE' AND package IS NULL AND function = 'AIDP_ARC_SYNONYM_GUARD';
    IF l_owned <> l_count THEN
      RAISE_APPLICATION_ERROR(-20771, 'Unrecognized ARC policy dependency. Review DBA_POLICIES first.');
    END IF;
  END;

  FOR i IN 1..46 LOOP
    IF i = 26 THEN CONTINUE; END IF;
    l_obj := 'AIDP_ARC_V' || TO_CHAR(i,'FM00');
    SELECT COUNT(*) INTO l_count FROM dba_synonyms
     WHERE owner = 'READ_APP_SECURE' AND synonym_name = l_obj
       AND (table_owner <> 'APPS' OR table_name <> l_obj OR db_link IS NOT NULL);
    IF l_count <> 0 THEN
      RAISE_APPLICATION_ERROR(-20772, 'Unexpected reader synonym target for ' || l_obj);
    END IF;
  END LOOP;

  FOR p IN (SELECT object_name FROM dba_policies
             WHERE object_owner = 'READ_APP_SECURE' AND object_name <> 'AIDP_ARC_V26'
               AND REGEXP_LIKE(object_name,'^AIDP_ARC_V(0[1-9]|[1-3][0-9]|4[0-6])$')
               AND policy_group = 'SYS_DEFAULT' AND policy_name = 'AIDP_ARC_IDENTITY'
               AND pf_owner = 'READ_APP_SECURE' AND package IS NULL AND function = 'AIDP_ARC_SYNONYM_GUARD') LOOP
    SYS.DBMS_RLS.DROP_POLICY('READ_APP_SECURE', p.object_name, 'AIDP_ARC_IDENTITY');
  END LOOP;
  FOR i IN 1..46 LOOP
    IF i = 26 THEN CONTINUE; END IF;
    l_obj := 'AIDP_ARC_V' || TO_CHAR(i,'FM00');
    drop_object('READ_APP_SECURE', l_obj, 'SYNONYM');
  END LOOP;
  drop_object('READ_APP_SECURE', 'AIDP_ARC_SYNONYM_GUARD', 'FUNCTION');

  -- Drop views in reverse creation order so child views go first.
  FOR v IN (SELECT column_value AS n FROM TABLE(SYS.ODCINUMBERLIST(
    44,43,42,23,37,45,29,22,35,46,30,28,25,24,34,15,13,38,5,41,40,36,39,
    33,31,27,32,21,20,19,18,17,14,16,12,11,10,9,8,7,6,4,3,2,1))) LOOP
    drop_object('APPS', 'AIDP_ARC_V' || TO_CHAR(v.n,'FM00'), 'VIEW');
  END LOOP;
  drop_object('APPS', 'AIDP_ARC_SESSION_MAPPED', 'FUNCTION');
  drop_object('APPS', 'AIDP_ARC_ACCOUNT_ALLOWED', 'FUNCTION');
  drop_object('APPS', 'AIDP_ARC_ACCOUNT_KEYS', 'FUNCTION');
  drop_object('APPS', 'AIDP_ARC_LEDGER_VISIBLE', 'FUNCTION');
  drop_object('APPS', 'AIDP_ARC_LEDGER_KEYS', 'FUNCTION');
  drop_object('APPS', 'AIDP_ARC_SEC_PKG', 'PACKAGE');
  drop_object('APPS', 'AIDP_ARC_SEC_CFG', 'TABLE');
END;
/
