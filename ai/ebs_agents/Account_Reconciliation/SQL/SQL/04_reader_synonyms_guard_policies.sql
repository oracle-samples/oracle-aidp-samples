-- Connection: APPS with existing installer privileges, or an authorized DBA installer. Use the approved EBS edition.
-- Use a dedicated session. Pause ARC traffic before initial setup or migration.
SET DEFINE OFF
SET SERVEROUTPUT ON
SET SQLBLANKLINES ON
WHENEVER OSERROR EXIT FAILURE ROLLBACK
WHENEVER SQLERROR EXIT FAILURE ROLLBACK

DECLARE
  l_expected CONSTANT VARCHAR2(4000) := q'~FUNCTION AIDP_ARC_SYNONYM_GUARD (
    p_schema IN VARCHAR2,
    p_object IN VARCHAR2
) RETURN VARCHAR2
AUTHID DEFINER
IS
BEGIN
  IF NVL(p_schema, ' ') = 'READ_APP_SECURE'
     AND REGEXP_LIKE(p_object, '^AIDP_ARC_V(0[1-9]|[1-3][0-9]|4[0-6])$', 'c')
     AND p_object <> 'AIDP_ARC_V26'
     AND SYS_CONTEXT('USERENV','SESSION_USER') = 'READ_APP_SECURE'
     AND APPS.AIDP_ARC_SESSION_MAPPED() = 1 THEN
    RETURN '1=1';
  END IF;
  RETURN '1=2';
END;~';
  l_legacy CONSTANT VARCHAR2(4000) := q'~FUNCTION AIDP_ARC_SYNONYM_GUARD (
    p_schema IN VARCHAR2,
    p_object IN VARCHAR2
) RETURN VARCHAR2
AUTHID DEFINER
IS
    l_identity VARCHAR2(4000) := SYS_CONTEXT('USERENV', 'CLIENT_IDENTIFIER', 4000);
    l_matches  NUMBER;
    l_user_id  NUMBER;
BEGIN
    IF NVL(p_schema, ' ') <> 'READ_APP_SECURE'
       OR p_object IS NULL
       OR NOT REGEXP_LIKE(p_object, '^AIDP_ARC_V(0[1-9]|[1-3][0-9]|4[0-6])$', 'c')
       OR p_object = 'AIDP_ARC_V26'
       OR SYS_CONTEXT('USERENV', 'SESSION_USER') <> 'READ_APP_SECURE'
       OR TRIM(l_identity) IS NULL
    THEN
        RETURN '1=2';
    END IF;

    SELECT COUNT(*), MIN(u.user_id)
    INTO   l_matches, l_user_id
    FROM   aidp_ebs_map.aidp_ebs_user_map m
    LEFT JOIN apps.fnd_user u
           ON UPPER(u.user_name) = UPPER(m.ebs_user_name)
          AND (u.start_date IS NULL OR u.start_date <= SYSDATE)
          AND (u.end_date IS NULL OR u.end_date >= SYSDATE)
    WHERE  UPPER(m.client_identifier) = UPPER(l_identity)
    AND    m.active_flag = 'Y';

    IF l_matches = 1 AND l_user_id IS NOT NULL THEN
        RETURN '1=1';
    END IF;

    RETURN '1=2';
END;~';
  l_source VARCHAR2(4000);
  l_count PLS_INTEGER;
  l_matching PLS_INTEGER;
  l_obj VARCHAR2(30);
  l_ddl VARCHAR2(100);

  FUNCTION normalized(p_text VARCHAR2) RETURN VARCHAR2 IS
  BEGIN
    RETURN TRIM(REGEXP_REPLACE(
      REGEXP_REPLACE(p_text, '^FUNCTION[[:space:]]+READ_APP_SECURE\.', 'FUNCTION '),
      '[[:space:]]+', ' '));
  END;
BEGIN
  IF SYS_CONTEXT('USERENV','SESSION_USER') IN ('READ_APP_SECURE','AIDP_EBS_MAP') THEN
    RAISE_APPLICATION_ERROR(-20701, 'Use APPS or an authorized DBA installer connection.');
  END IF;
  SELECT COUNT(*) INTO l_count FROM dba_users
   WHERE username = 'READ_APP_SECURE' AND editions_enabled = 'Y';
  IF l_count <> 1 THEN
    RAISE_APPLICATION_ERROR(-20730, 'Complete reader editioning before script 04.');
  END IF;
  SELECT COUNT(*) INTO l_count FROM dba_objects
   WHERE owner = 'APPS' AND object_name = 'AIDP_ARC_SESSION_MAPPED'
     AND object_type = 'FUNCTION' AND status = 'VALID';
  IF l_count <> 1 THEN
    RAISE_APPLICATION_ERROR(-20746, 'Run script 03 to install the APPS identity helper.');
  END IF;

  -- Check existing objects before any changes.
  SELECT COUNT(*) INTO l_count FROM dba_policies
   WHERE object_owner = 'READ_APP_SECURE' AND policy_name = 'AIDP_ARC_IDENTITY'
     AND NOT (REGEXP_LIKE(object_name, '^AIDP_ARC_V(0[1-9]|[1-3][0-9]|4[0-6])$', 'c')
       AND object_name <> 'AIDP_ARC_V26');
  IF l_count <> 0 THEN
    RAISE_APPLICATION_ERROR(-20012, 'ARC policy exists on an unexpected reader object.');
  END IF;
  FOR i IN 1..46 LOOP
    IF i = 26 THEN CONTINUE; END IF;
    l_obj := 'AIDP_ARC_V' || TO_CHAR(i,'FM00');
    SELECT COUNT(*) INTO l_count FROM dba_objects
     WHERE owner = 'APPS' AND object_name = l_obj AND object_type = 'VIEW' AND status = 'VALID';
    IF l_count <> 1 THEN
      RAISE_APPLICATION_ERROR(-20001, 'Missing or invalid APPS view ' || l_obj);
    END IF;
    SELECT COUNT(*) INTO l_count FROM dba_objects
     WHERE owner = 'READ_APP_SECURE' AND object_name = l_obj
       AND object_type IN ('TABLE','VIEW','SEQUENCE','PROCEDURE','FUNCTION','PACKAGE','TYPE');
    IF l_count <> 0 THEN
      RAISE_APPLICATION_ERROR(-20002, 'Unexpected reader object ' || l_obj);
    END IF;
    SELECT COUNT(*), COUNT(CASE WHEN table_owner = 'APPS' AND table_name = l_obj
                               AND db_link IS NULL THEN 1 END)
      INTO l_count, l_matching FROM dba_synonyms
     WHERE owner = 'READ_APP_SECURE' AND synonym_name = l_obj;
    IF l_count <> l_matching THEN
      RAISE_APPLICATION_ERROR(-20002, 'Unexpected synonym target for ' || l_obj);
    END IF;
    SELECT COUNT(*), COUNT(CASE WHEN policy_group = 'SYS_DEFAULT'
           AND pf_owner = 'READ_APP_SECURE' AND package IS NULL
           AND function = 'AIDP_ARC_SYNONYM_GUARD'
           AND policy_type = 'DYNAMIC' AND long_predicate = 'NO'
           AND enable = 'YES' AND sel = 'YES'
           AND ins = 'NO' AND upd = 'NO' AND del = 'NO'
           AND idx = 'NO' AND chk_option = 'NO' THEN 1 END)
      INTO l_count, l_matching FROM dba_policies
     WHERE object_owner = 'READ_APP_SECURE' AND object_name = l_obj
       AND policy_name = 'AIDP_ARC_IDENTITY';
    IF l_count <> l_matching THEN
      RAISE_APPLICATION_ERROR(-20012, 'Unexpected ARC policy on ' || l_obj);
    END IF;
  END LOOP;

  SELECT COUNT(*) INTO l_count FROM dba_objects
   WHERE owner = 'READ_APP_SECURE' AND object_name = 'AIDP_ARC_SYNONYM_GUARD'
     AND object_type IN ('TABLE','VIEW','SEQUENCE','SYNONYM','PROCEDURE','FUNCTION','PACKAGE','TYPE');
  IF l_count = 0 THEN
    l_ddl := 'CREATE EDITIONABLE ';
  ELSE
    FOR src IN (SELECT text FROM dba_source WHERE owner = 'READ_APP_SECURE'
                AND name = 'AIDP_ARC_SYNONYM_GUARD' AND type = 'FUNCTION'
                ORDER BY line) LOOP
      IF NVL(LENGTH(l_source), 0) + LENGTH(src.text) > 4000 THEN
        RAISE_APPLICATION_ERROR(-20731, 'Unexpected reader guard source.');
      END IF;
      l_source := l_source || src.text;
    END LOOP;
    IF normalized(l_source) = normalized(l_legacy) THEN
      l_ddl := 'CREATE OR REPLACE EDITIONABLE ';
    ELSIF NVL(normalized(l_source), ' ') <> normalized(l_expected) THEN
      RAISE_APPLICATION_ERROR(-20731, 'Unexpected reader guard source. Review before changing.');
    END IF;
  END IF;
  IF l_ddl IS NOT NULL THEN
    EXECUTE IMMEDIATE l_ddl || REPLACE(l_expected, 'FUNCTION AIDP_ARC_SYNONYM_GUARD',
      'FUNCTION READ_APP_SECURE.AIDP_ARC_SYNONYM_GUARD');
  END IF;
  SELECT COUNT(*) INTO l_count FROM dba_objects
   WHERE owner = 'READ_APP_SECURE' AND object_name = 'AIDP_ARC_SYNONYM_GUARD'
     AND object_type = 'FUNCTION' AND status = 'VALID' AND editionable = 'Y';
  IF l_count <> 1 THEN
    EXECUTE IMMEDIATE 'ALTER FUNCTION READ_APP_SECURE.AIDP_ARC_SYNONYM_GUARD COMPILE';
    SELECT COUNT(*) INTO l_count FROM dba_objects
     WHERE owner = 'READ_APP_SECURE' AND object_name = 'AIDP_ARC_SYNONYM_GUARD'
       AND object_type = 'FUNCTION' AND status = 'VALID' AND editionable = 'Y';
    IF l_count <> 1 THEN
      RAISE_APPLICATION_ERROR(-20010, 'Reader guard is invalid. Inspect DBA_ERRORS.');
    END IF;
  END IF;

  FOR i IN 1..46 LOOP
    IF i = 26 THEN CONTINUE; END IF;
    l_obj := 'AIDP_ARC_V' || TO_CHAR(i,'FM00');
    SELECT COUNT(*) INTO l_count FROM dba_synonyms
     WHERE owner = 'READ_APP_SECURE' AND synonym_name = l_obj;
    IF l_count = 0 THEN
      EXECUTE IMMEDIATE 'CREATE EDITIONABLE SYNONYM READ_APP_SECURE.' || l_obj || ' FOR APPS.' || l_obj;
    END IF;
    SELECT COUNT(*) INTO l_count FROM dba_policies
     WHERE object_owner = 'READ_APP_SECURE' AND object_name = l_obj AND policy_name = 'AIDP_ARC_IDENTITY';
    IF l_count = 0 THEN
      SYS.DBMS_RLS.ADD_POLICY(
        object_schema   => 'READ_APP_SECURE',
        object_name     => l_obj,
        policy_name     => 'AIDP_ARC_IDENTITY',
        function_schema => 'READ_APP_SECURE',
        policy_function => 'AIDP_ARC_SYNONYM_GUARD',
        statement_types => 'SELECT',
        policy_type     => SYS.DBMS_RLS.DYNAMIC,
        enable          => TRUE,
        long_predicate  => FALSE);
    END IF;
  END LOOP;
  DBMS_OUTPUT.PUT_LINE('ARC policies staged. Complete scripts 06, 06b, and 07 before release.');
END;
/
