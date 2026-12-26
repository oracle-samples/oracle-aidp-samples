-- Connection: APPS with dictionary access or an authorized DBA. Use the approved EBS edition.
-- Include every role the reader could enable, as well as PUBLIC.
SET DEFINE OFF
SET SERVEROUTPUT ON
SET SQLBLANKLINES ON
WHENEVER OSERROR EXIT FAILURE ROLLBACK
WHENEVER SQLERROR EXIT FAILURE ROLLBACK

DECLARE
  l_count PLS_INTEGER;
  l_fnd_owner dba_synonyms.table_owner%TYPE;
  l_fnd_object dba_synonyms.table_name%TYPE;
  l_obj VARCHAR2(30);
BEGIN
  -- APPS.FND_USER is a local EBS synonym or an APPS-owned object.
  BEGIN
    SELECT table_owner, table_name INTO l_fnd_owner, l_fnd_object
      FROM dba_synonyms WHERE owner = 'APPS' AND synonym_name = 'FND_USER'
        AND db_link IS NULL;
  EXCEPTION WHEN NO_DATA_FOUND THEN
    l_fnd_owner := 'APPS';
    l_fnd_object := 'FND_USER';
  END;
  SELECT COUNT(*) INTO l_count FROM dba_objects
   WHERE owner = l_fnd_owner AND object_name = l_fnd_object
     AND object_type IN ('TABLE','VIEW') AND status = 'VALID';
  IF l_count <> 1 THEN
    RAISE_APPLICATION_ERROR(-20760, 'Resolve the local APPS.FND_USER target before release.');
  END IF;

  FOR i IN 1..46 LOOP
    IF i = 26 THEN CONTINUE; END IF;
    l_obj := 'AIDP_ARC_V' || TO_CHAR(i,'FM00');
    SELECT COUNT(*) INTO l_count FROM dba_tab_privs
     WHERE owner = 'APPS' AND table_name = l_obj AND grantee = 'READ_APP_SECURE'
       AND privilege = 'READ' AND grantable = 'NO';
    IF l_count = 0 THEN
      RAISE_APPLICATION_ERROR(-20761, 'Required direct READ missing on APPS.' || l_obj);
    END IF;
  END LOOP;

  l_count := 0;
  FOR g IN (
    WITH reachable AS (
      SELECT 'READ_APP_SECURE' principal FROM dual
      UNION SELECT 'PUBLIC' FROM dual
      UNION
      SELECT granted_role FROM dba_role_privs
       START WITH grantee IN ('READ_APP_SECURE','PUBLIC')
       CONNECT BY NOCYCLE PRIOR granted_role = grantee
    )
    SELECT p.grantee, p.privilege, p.owner || '.' || p.table_name AS target
      FROM dba_tab_privs p JOIN reachable r ON r.principal = p.grantee
     WHERE (
       ((p.owner = 'AIDP_EBS_MAP' AND p.table_name = 'AIDP_EBS_USER_MAP')
        OR (p.owner = l_fnd_owner AND p.table_name = l_fnd_object)
        OR (p.owner IN ('APPLSYS','APPS') AND p.table_name IN ('FND_USER','FND_USER#')))
       AND p.privilege IN ('SELECT','READ','INSERT','UPDATE','DELETE','ALTER')
     ) OR (p.owner = 'SYS' AND p.table_name = 'DBMS_RLS' AND p.privilege = 'EXECUTE')
       OR (p.owner = 'APPS' AND p.table_name = 'AIDP_ARC_SEC_PKG' AND p.privilege = 'EXECUTE')
       OR (p.owner = 'APPS' AND REGEXP_LIKE(p.table_name, '^AIDP_ARC_V(0[1-9]|[1-3][0-9]|4[0-6])$')
           AND p.table_name <> 'AIDP_ARC_V26' AND p.privilege NOT IN ('READ','REFERENCES'))
    UNION
    SELECT p.grantee, p.privilege, 'SYSTEM'
      FROM dba_sys_privs p JOIN reachable r ON r.principal = p.grantee
     WHERE p.privilege IN (
       'EXEMPT ACCESS POLICY','SELECT ANY TABLE','READ ANY TABLE','LOCK ANY TABLE',
       'EXECUTE ANY PROCEDURE','ALTER ANY PROCEDURE','DROP ANY PROCEDURE',
       'CREATE ANY PROCEDURE','CREATE PROCEDURE','CREATE ANY SYNONYM','CREATE SYNONYM',
       'DROP ANY SYNONYM','GRANT ANY OBJECT PRIVILEGE','GRANT ANY ROLE',
       'GRANT ANY PRIVILEGE','ALTER USER','INSERT ANY TABLE','UPDATE ANY TABLE','DELETE ANY TABLE')
  ) LOOP
    l_count := l_count + 1;
    DBMS_OUTPUT.PUT_LINE(g.grantee || ' ' || g.privilege || ' ' || g.target);
  END LOOP;
  IF l_count <> 0 THEN
    RAISE_APPLICATION_ERROR(-20762, 'Unsafe effective reader grants. Review the listed grants before release.');
  END IF;
  DBMS_OUTPUT.PUT_LINE('PASS: ARC READ grants and checked reader privilege paths.');
END;
/
