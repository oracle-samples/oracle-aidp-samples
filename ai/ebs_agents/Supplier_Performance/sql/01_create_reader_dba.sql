-- Supplier Performance agent: step 1 of 3. Connection: a DBA account.
-- Needs ALTER USER, GRANT ANY PRIVILEGE (or CREATE SESSION with admin option), CREATE ANY SYNONYM
-- and dictionary read access.
-- First create the reader yourself, as a plain statement so Oracle redacts the password, for example:
--   CREATE USER EBS_AGENT_READER IDENTIFIED BY <password>;
-- This script handles no passwords. It grants CREATE SESSION only, then adds the private synonyms
-- this agent needs, so the agent's unqualified SQL resolves to the APPS objects. Grants come in step 2.
-- The same reader can serve other EBS agents: run each agent's copy against the same account.
-- Only missing synonyms are added; the account's password and settings are left unchanged.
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
  l_reader   VARCHAR2(128) := UPPER(TRIM('&&reader_schema'));
  l_apps_ed  VARCHAR2(1);
  l_rdr_ed   VARCHAR2(1);
  l_count    PLS_INTEGER;
  l_added    PLS_INTEGER := 0;
BEGIN
  l_reader := DBMS_ASSERT.SIMPLE_SQL_NAME(l_reader);
  -- Safety check for this script: it must never create synonyms in an EBS or system schema.
  IF l_reader IN ('APPS', 'APPLSYS', 'APPLSYSPUB', 'SYS', 'SYSTEM') THEN
    RAISE_APPLICATION_ERROR(-20001, 'Use a new, dedicated reader account.');
  END IF;

  SELECT COUNT(*) INTO l_count FROM dba_users WHERE username = l_reader;
  IF l_count = 0 THEN
    RAISE_APPLICATION_ERROR(-20002, 'Create ' || l_reader || ' first (see the header), then rerun.');
  END IF;
  EXECUTE IMMEDIATE 'GRANT CREATE SESSION TO ' || l_reader;

  -- EBS 12.2 (editioned APPS): the reader must be editions-enabled before its synonyms can
  -- refer to editioned APPS objects. Enabled here only while the reader owns no objects.
  SELECT editions_enabled INTO l_apps_ed FROM dba_users WHERE username = 'APPS';
  SELECT editions_enabled INTO l_rdr_ed FROM dba_users WHERE username = l_reader;
  IF l_apps_ed = 'Y' AND l_rdr_ed <> 'Y' THEN
    SELECT COUNT(*) INTO l_count FROM dba_objects WHERE owner = l_reader;
    IF l_count = 0 THEN
      EXECUTE IMMEDIATE 'ALTER USER ' || l_reader || ' ENABLE EDITIONS';
      DBMS_OUTPUT.PUT_LINE('Editions enabled for ' || l_reader || ' (APPS is editioned).');
    ELSE
      RAISE_APPLICATION_ERROR(-20003, 'APPS is editioned but ' || l_reader
        || ' is not. Review and enable editions for it under your EBS change procedure, then rerun.');
    END IF;
  END IF;

  FOR i IN 1 .. l_objects.COUNT LOOP
    SELECT COUNT(*) INTO l_count FROM dba_objects
     WHERE owner = 'APPS' AND object_name = l_objects(i) AND object_type IN ('TABLE', 'VIEW', 'SYNONYM');
    IF l_count = 0 THEN
      RAISE_APPLICATION_ERROR(-20004, 'APPS.' || l_objects(i) || ' not found. Check the list against your release.');
    END IF;
    SELECT COUNT(*) INTO l_count FROM dba_synonyms
     WHERE owner = l_reader AND synonym_name = l_objects(i);
    IF l_count = 0 THEN
      SELECT COUNT(*) INTO l_count FROM dba_objects WHERE owner = l_reader AND object_name = l_objects(i);
      IF l_count > 0 THEN
        RAISE_APPLICATION_ERROR(-20005, l_reader || '.' || l_objects(i) || ' exists and is not a synonym.');
      END IF;
      EXECUTE IMMEDIATE 'CREATE SYNONYM ' || l_reader || '.' || l_objects(i) || ' FOR APPS.' || l_objects(i);
      l_added := l_added + 1;
    ELSE
      SELECT COUNT(*) INTO l_count FROM dba_synonyms
       WHERE owner = l_reader AND synonym_name = l_objects(i)
         AND table_owner = 'APPS' AND table_name = l_objects(i) AND db_link IS NULL;
      IF l_count = 0 THEN
        RAISE_APPLICATION_ERROR(-20006, l_reader || '.' || l_objects(i) || ' points somewhere other than APPS.');
      END IF;
    END IF;
  END LOOP;
  DBMS_OUTPUT.PUT_LINE('Synonyms: ' || l_added || ' added, ' || (l_objects.COUNT - l_added) || ' already present.');
END;
/

-- Optional, recommended: cap runaway queries for the reader (values are examples; agree them
-- with your DBA). CPU_PER_CALL is in hundredths of a second; 6000 matches the agent's 60 s wait.
-- Profile limits apply when the RESOURCE_LIMIT parameter is TRUE.
-- CREATE PROFILE EBS_AGENT_READER_PROFILE LIMIT SESSIONS_PER_USER 10 CPU_PER_CALL 6000 LOGICAL_READS_PER_CALL 5000000;
-- ALTER USER &&reader_schema PROFILE EBS_AGENT_READER_PROFILE;

PROMPT Next: on EBS 12.2, register the reader as a custom schema (see README), then run step 2 as APPS.
