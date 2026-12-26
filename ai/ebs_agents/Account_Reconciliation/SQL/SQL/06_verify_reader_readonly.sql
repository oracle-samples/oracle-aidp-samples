-- Connection: READ_APP_SECURE, in the approved EBS edition.
-- Run in a fresh dedicated session with no client identifier.
SET DEFINE OFF
SET SERVEROUTPUT ON
SET SQLBLANKLINES ON
WHENEVER OSERROR EXIT FAILURE ROLLBACK
WHENEVER SQLERROR EXIT FAILURE ROLLBACK

DECLARE
  l_count PLS_INTEGER;
  l_obj VARCHAR2(30);
BEGIN
  IF SYS_CONTEXT('USERENV','SESSION_USER') <> 'READ_APP_SECURE'
     OR SYS_CONTEXT('USERENV','CLIENT_IDENTIFIER') IS NOT NULL THEN
    RAISE_APPLICATION_ERROR(-20701, 'Use a fresh reader connection with no identity.');
  END IF;
  SELECT COUNT(*) INTO l_count FROM user_objects
   WHERE object_name = 'AIDP_ARC_SYNONYM_GUARD'
     AND object_type = 'FUNCTION' AND status = 'VALID' AND editionable = 'Y';
  IF l_count <> 1 THEN
    RAISE_APPLICATION_ERROR(-20010, 'Expected one valid editionable reader guard.');
  END IF;
  SELECT COUNT(*) INTO l_count FROM user_policies WHERE policy_name = 'AIDP_ARC_IDENTITY';
  IF l_count <> 45 THEN
    RAISE_APPLICATION_ERROR(-20011, 'Expected exactly 45 ARC policies. Found ' || l_count);
  END IF;

  FOR i IN 1..46 LOOP
    IF i = 26 THEN CONTINUE; END IF;
    l_obj := 'AIDP_ARC_V' || TO_CHAR(i,'FM00');
    SELECT COUNT(*) INTO l_count
      FROM user_synonyms s
      JOIN user_objects o ON o.object_name = s.synonym_name
      JOIN all_objects a ON a.owner = s.table_owner AND a.object_name = s.table_name
     WHERE s.synonym_name = l_obj AND s.table_owner = 'APPS' AND s.table_name = l_obj
       AND s.db_link IS NULL
       AND o.object_type = 'SYNONYM' AND o.status = 'VALID' AND o.editionable = 'Y'
       AND a.object_type = 'VIEW' AND a.status = 'VALID';
    IF l_count <> 1 THEN
      RAISE_APPLICATION_ERROR(-20002, 'Missing, invalid, or unexpected reader synonym ' || l_obj);
    END IF;
    SELECT COUNT(*) INTO l_count FROM user_policies
     WHERE object_name = l_obj AND policy_name = 'AIDP_ARC_IDENTITY'
       AND policy_group = 'SYS_DEFAULT'
           AND pf_owner = 'READ_APP_SECURE' AND package IS NULL
           AND function = 'AIDP_ARC_SYNONYM_GUARD'
           AND policy_type = 'DYNAMIC' AND long_predicate = 'NO'
           AND enable = 'YES' AND sel = 'YES'
           AND ins = 'NO' AND upd = 'NO' AND del = 'NO'
           AND idx = 'NO' AND chk_option = 'NO';
    IF l_count <> 1 THEN
      RAISE_APPLICATION_ERROR(-20012, 'Missing, disabled, or unexpected policy on ' || l_obj);
    END IF;
    EXECUTE IMMEDIATE 'SELECT COUNT(*) FROM READ_APP_SECURE.' || l_obj ||
      ' WHERE ROWNUM = 1' INTO l_count;
    IF l_count <> 0 THEN
      RAISE_APPLICATION_ERROR(-20013, 'Rows visible without identity on ' || l_obj);
    END IF;
  END LOOP;
  DBMS_OUTPUT.PUT_LINE('PASS: valid guard, 45 enabled policies, and all reader views deny rows without identity.');
END;
/
