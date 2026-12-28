-- Customer Inquiry agent: step 2 of 3. Connection: APPS, in a dedicated session.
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
    'HR_OPERATING_UNITS', 'HZ_CUST_ACCOUNTS', 'HZ_CUST_ACCT_SITES_ALL', 'HZ_CUST_SITE_USES_ALL',
    'HZ_PARTIES', 'HZ_PARTY_SITES', 'MTL_SYSTEM_ITEMS_KFV', 'OE_ORDER_HEADERS_ALL',
    'OE_ORDER_HOLDS_ALL', 'OE_ORDER_LINES_ALL', 'OE_SYSTEM_PARAMETERS_ALL', 'ORG_ORGANIZATION_DEFINITIONS',
    'WSH_DELIVERABLES_V', 'WSH_DELIVERY_ASSIGNMENTS', 'WSH_DELIVERY_DETAILS', 'WSH_DELIVERY_LEGS',
    'WSH_LOCATIONS_V', 'WSH_LOOKUPS', 'WSH_NEW_DELIVERIES', 'WSH_TRIPS',
    'WSH_TRIP_STOPS');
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
