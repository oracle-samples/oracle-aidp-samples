-- Connection: APPS. Optional recovery. Pause ARC traffic before use.
-- Returns FA to pending review and denies the gated FA scope.
SET DEFINE OFF
SET SERVEROUTPUT ON
WHENEVER OSERROR EXIT FAILURE ROLLBACK
WHENEVER SQLERROR EXIT FAILURE ROLLBACK
BEGIN
  IF SYS_CONTEXT('USERENV','SESSION_USER') <> 'APPS' THEN
    RAISE_APPLICATION_ERROR(-20701, 'Use APPS connection.');
  END IF;
  UPDATE APPS.AIDP_ARC_SEC_CFG
     SET setting_value = 'PENDING', updated_by = USER, updated_at = SYSTIMESTAMP
   WHERE setting_name = 'FA_SECURITY_MODE' AND setting_value = 'NATIVE_PROFILE_APPROVED';
  IF SQL%ROWCOUNT = 0 THEN
    DECLARE
      l_status VARCHAR2(40);
    BEGIN
      SELECT setting_value INTO l_status FROM APPS.AIDP_ARC_SEC_CFG
       WHERE setting_name = 'FA_SECURITY_MODE';
      IF l_status <> 'PENDING' THEN
        RAISE_APPLICATION_ERROR(-20721, 'Unexpected FA security mode.');
      END IF;
    END;
  END IF;
  COMMIT;
  DBMS_OUTPUT.PUT_LINE('PASS: FA security mode is PENDING.');
END;
/
