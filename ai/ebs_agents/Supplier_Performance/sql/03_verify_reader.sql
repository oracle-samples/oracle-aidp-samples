-- Supplier Performance agent: step 3 of 3. Connection: the reader account, in a fresh session.
-- Checks that the reader is read-only, can read every object this agent uses, and cannot read
-- an EBS object outside the grants. Changes nothing.
SET SERVEROUTPUT ON
WHENEVER SQLERROR EXIT FAILURE ROLLBACK

DECLARE
  TYPE t_names IS TABLE OF VARCHAR2(128);
  l_objects CONSTANT t_names := t_names(
    'AP_SUPPLIERS', 'AP_SUPPLIER_SITES_ALL', 'BOM_COMPONENTS_B', 'BOM_STRUCTURES_B',
    'FND_ID_FLEX_SEGMENTS', 'FND_TERRITORIES_VL', 'HR_OPERATING_UNITS', 'MTL_CATEGORIES_B',
    'MTL_CATEGORY_SETS_VL', 'MTL_ITEM_CATEGORIES', 'MTL_SYSTEM_ITEMS_B', 'ORG_ORGANIZATION_DEFINITIONS',
    'PO_APPROVED_SUPPLIER_LIST', 'PO_ASL_STATUSES', 'PO_ASL_STATUS_RULES', 'PO_HEADERS_ALL',
    'PO_LINES_ALL', 'PO_LINE_LOCATIONS_ALL', 'PO_RELEASES_ALL', 'RCV_SHIPMENT_HEADERS',
    'RCV_SHIPMENT_LINES', 'RCV_TRANSACTIONS');
  l_count PLS_INTEGER;
  l_fail  PLS_INTEGER := 0;
  PROCEDURE fail(p_msg VARCHAR2) IS
  BEGIN
    DBMS_OUTPUT.PUT_LINE('FAIL: ' || p_msg);
    l_fail := l_fail + 1;
  END;
BEGIN
  IF SYS_CONTEXT('USERENV', 'SESSION_USER') IN ('APPS', 'APPLSYS', 'SYS', 'SYSTEM') THEN
    RAISE_APPLICATION_ERROR(-20201, 'Connect as the reader account, not ' || SYS_CONTEXT('USERENV', 'SESSION_USER'));
  END IF;

  FOR r IN (SELECT privilege FROM session_privs WHERE privilege <> 'CREATE SESSION') LOOP
    fail('system privilege ' || r.privilege);
  END LOOP;
  FOR r IN (SELECT role FROM session_roles) LOOP
    fail('role ' || r.role);
  END LOOP;
  FOR r IN (SELECT owner, table_name, privilege FROM user_tab_privs
             WHERE grantee = USER AND privilege NOT IN ('READ', 'SELECT')) LOOP
    fail(r.privilege || ' on ' || r.owner || '.' || r.table_name);
  END LOOP;
  FOR r IN (SELECT owner, table_name FROM user_tab_privs
             WHERE grantee = USER AND privilege = 'SELECT') LOOP
    DBMS_OUTPUT.PUT_LINE('NOTE: SELECT rather than READ on ' || r.owner || '.' || r.table_name);
  END LOOP;

  FOR i IN 1 .. l_objects.COUNT LOOP
    BEGIN
      EXECUTE IMMEDIATE 'SELECT COUNT(*) FROM ' || l_objects(i) || ' WHERE 1 = 0' INTO l_count;
    EXCEPTION WHEN OTHERS THEN
      fail('cannot read ' || l_objects(i) || ' (' || SQLCODE || ')');
    END;
  END LOOP;

  BEGIN
    EXECUTE IMMEDIATE 'SELECT COUNT(*) FROM APPS.FND_USER WHERE 1 = 0' INTO l_count;
    fail('APPS.FND_USER is readable; this account has more access than the agent needs');
  EXCEPTION WHEN OTHERS THEN
    IF SQLCODE NOT IN (-942, -1031) THEN RAISE; END IF;
  END;

  SELECT COUNT(*) INTO l_count FROM user_tab_privs WHERE grantee = USER;
  DBMS_OUTPUT.PUT_LINE('Object grants on this account: ' || l_count
    || ' (this agent needs ' || l_objects.COUNT || '; more is expected only if other agents share it).');
  IF l_fail > 0 THEN
    RAISE_APPLICATION_ERROR(-20202, l_fail || ' check(s) failed; see the FAIL lines above.');
  END IF;
  DBMS_OUTPUT.PUT_LINE('PASS: read-only, all ' || l_objects.COUNT || ' objects readable, FND_USER not readable.');
END;
/
