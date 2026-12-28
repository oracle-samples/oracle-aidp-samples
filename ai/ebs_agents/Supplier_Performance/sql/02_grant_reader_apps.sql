-- Supplier Performance agent: step 2 of 3. Connection: APPS, in a dedicated session.
-- Grants READ (not SELECT, so the reader cannot lock rows) on exactly the objects this agent uses.
-- Nothing else is granted. Rerunning is harmless.
-- APPS needs grant authority on the underlying objects of its synonyms; an ORA-01720 or ORA-01031
-- here means that authority is missing for one object. Review it with your DBA, do not widen access.
-- Review with your EBS DBA before use. Not executed against a database by the authors.
SET DEFINE ON
SET VERIFY OFF
SET SERVEROUTPUT ON
WHENEVER SQLERROR EXIT FAILURE ROLLBACK
ACCEPT reader_schema CHAR DEFAULT 'EBS_AGENT_READER' PROMPT 'Reader account [EBS_AGENT_READER]: '

DECLARE
  TYPE t_names IS TABLE OF VARCHAR2(128);
  l_objects CONSTANT t_names := t_names(
    'AP_SUPPLIERS', 'AP_SUPPLIER_SITES_ALL', 'BOM_COMPONENTS_B', 'BOM_STRUCTURES_B',
    'FND_ID_FLEX_SEGMENTS', 'FND_TERRITORIES_VL', 'HR_OPERATING_UNITS', 'MTL_CATEGORIES_B',
    'MTL_CATEGORY_SETS_VL', 'MTL_ITEM_CATEGORIES', 'MTL_SYSTEM_ITEMS_B', 'ORG_ORGANIZATION_DEFINITIONS',
    'PO_APPROVED_SUPPLIER_LIST', 'PO_ASL_STATUSES', 'PO_ASL_STATUS_RULES', 'PO_HEADERS_ALL',
    'PO_LINES_ALL', 'PO_LINE_LOCATIONS_ALL', 'PO_RELEASES_ALL', 'RCV_SHIPMENT_HEADERS',
    'RCV_SHIPMENT_LINES', 'RCV_TRANSACTIONS');
  l_reader  VARCHAR2(128) := UPPER(TRIM('&&reader_schema'));
  l_count   PLS_INTEGER;
  l_select  PLS_INTEGER := 0;
  e_no_read EXCEPTION;
  PRAGMA EXCEPTION_INIT(e_no_read, -990);
BEGIN
  IF SYS_CONTEXT('USERENV', 'SESSION_USER') <> 'APPS' THEN
    RAISE_APPLICATION_ERROR(-20101, 'Connect as APPS.');
  END IF;
  l_reader := DBMS_ASSERT.SIMPLE_SQL_NAME(l_reader);
  SELECT COUNT(*) INTO l_count FROM all_users WHERE username = l_reader;
  IF l_count = 0 OR l_reader IN ('APPS', 'APPLSYS', 'APPLSYSPUB', 'SYS', 'SYSTEM') THEN
    RAISE_APPLICATION_ERROR(-20102, 'Run step 1 first; the reader account was not found.');
  END IF;
  FOR i IN 1 .. l_objects.COUNT LOOP
    BEGIN
      EXECUTE IMMEDIATE 'GRANT READ ON APPS.' || l_objects(i) || ' TO ' || l_reader;
    EXCEPTION
      WHEN e_no_read THEN  -- databases before 12.1.0.2 have no READ object privilege
        EXECUTE IMMEDIATE 'GRANT SELECT ON APPS.' || l_objects(i) || ' TO ' || l_reader;
        l_select := l_select + 1;
    END;
  END LOOP;
  DBMS_OUTPUT.PUT_LINE('Granted ' || l_objects.COUNT || ' objects to ' || l_reader
    || CASE WHEN l_select > 0 THEN ' (SELECT used for ' || l_select || ': READ is not available)' END || '.');
END;
/
PROMPT Next: connect as the reader and run step 3.
