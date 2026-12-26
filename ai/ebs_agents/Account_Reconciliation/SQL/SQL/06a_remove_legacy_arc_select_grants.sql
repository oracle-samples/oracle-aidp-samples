-- Connection: APPS, in a dedicated session on the approved EBS target.
-- Cleanup for an existing Account Reconciliation installation, after script 03.
-- Revokes the legacy direct SELECT grants only. Oracle commits each REVOKE.
SET DEFINE OFF
SET SERVEROUTPUT ON
SET SQLBLANKLINES ON
WHENEVER OSERROR EXIT FAILURE ROLLBACK
WHENEVER SQLERROR EXIT FAILURE ROLLBACK

DECLARE
  l_views SYS.ODCIVARCHAR2LIST := SYS.ODCIVARCHAR2LIST();
  l_legacy SYS.ODCIVARCHAR2LIST := SYS.ODCIVARCHAR2LIST();
  l_view VARCHAR2(30);
  l_read_count PLS_INTEGER;
  l_select_count PLS_INTEGER;
  l_supported_select_count PLS_INTEGER;

  PROCEDURE get_grant_counts(p_view VARCHAR2) IS
  BEGIN
    SELECT COUNT(CASE WHEN privilege = 'READ' AND grantable = 'NO' THEN 1 END),
           COUNT(CASE WHEN privilege = 'SELECT' THEN 1 END),
           COUNT(CASE WHEN privilege = 'SELECT' AND grantor = 'APPS'
                       AND grantable = 'NO' AND common = 'NO' AND inherited = 'NO' THEN 1 END)
      INTO l_read_count, l_select_count, l_supported_select_count
      FROM dba_tab_privs
     WHERE owner = 'APPS' AND table_name = p_view
       AND grantee = 'READ_APP_SECURE' AND type = 'VIEW'
       AND privilege IN ('READ', 'SELECT');
  END;
BEGIN
  IF SYS_CONTEXT('USERENV', 'SESSION_USER') <> 'APPS' THEN
    RAISE_APPLICATION_ERROR(-20701, 'Use the APPS connection.');
  END IF;

  -- Verify the complete set before the first REVOKE.
  FOR i IN 1..46 LOOP
    IF i = 26 THEN CONTINUE; END IF;
    l_view := 'AIDP_ARC_V' || TO_CHAR(i, 'FM00');
    l_views.EXTEND;
    l_views(l_views.COUNT) := l_view;
    get_grant_counts(l_view);
    IF l_read_count = 0 THEN
      RAISE_APPLICATION_ERROR(-20780, 'Missing direct READ on APPS.' || l_view || '. Run script 03 first.');
    END IF;
    IF l_select_count <> l_supported_select_count THEN
      RAISE_APPLICATION_ERROR(-20781, 'Review the SELECT grantor or grant option for APPS.' || l_view || '.');
    END IF;
    IF l_select_count > 0 THEN
      l_legacy.EXTEND;
      l_legacy(l_legacy.COUNT) := l_view;
    END IF;
  END LOOP;

  FOR i IN 1..l_legacy.COUNT LOOP
    l_view := l_legacy(i);
    EXECUTE IMMEDIATE 'REVOKE SELECT ON APPS.' || l_view || ' FROM READ_APP_SECURE';
    DBMS_OUTPUT.PUT_LINE('Removed legacy SELECT on APPS.' || l_view);
  END LOOP;

  FOR i IN 1..l_views.COUNT LOOP
    get_grant_counts(l_views(i));
    IF l_read_count = 0 OR l_select_count <> 0 THEN
      RAISE_APPLICATION_ERROR(-20782, 'Unexpected final grants on APPS.' || l_views(i) || '.');
    END IF;
  END LOOP;

  DBMS_OUTPUT.PUT_LINE('PASS: removed ' || l_legacy.COUNT || ' legacy SELECT grants. Direct READ remains on all 45 ARC views.');
END;
/
