-- Connection: READ_APP_SECURE, in a dedicated test session.
-- Edit the literals below using approved identities and a payment fixture.
-- Use the actual sign-in format. Oracle CLIENT_IDENTIFIER accepts at most 64 bytes.
-- Use a payment known to be visible to the allowed user and outside the denied user's scope.
SET DEFINE OFF
SET SERVEROUTPUT ON
SET SQLBLANKLINES ON
WHENEVER OSERROR EXIT FAILURE ROLLBACK
WHENEVER SQLERROR EXIT FAILURE ROLLBACK

DECLARE
  l_allowed CONSTANT VARCHAR2(4000) := 'REPLACE_WITH_ALLOWED_MAPPED_IDENTITY';
  l_denied CONSTANT VARCHAR2(4000) := 'REPLACE_WITH_DENIED_MAPPED_IDENTITY';
  l_unmapped CONSTANT VARCHAR2(4000) := 'REPLACE_WITH_UNMAPPED_IDENTITY';
  l_check_id CONSTANT NUMBER := 0;
  l_original_id VARCHAR2(64);

  PROCEDURE assert_fixture(p_label VARCHAR2, p_mapped NUMBER, p_rows NUMBER) IS
    l_count NUMBER;
  BEGIN
    IF APPS.AIDP_ARC_SESSION_MAPPED() <> p_mapped THEN
      RAISE_APPLICATION_ERROR(-20711, p_label || ': unexpected mapping state.');
    END IF;
    EXECUTE IMMEDIATE
      'SELECT COUNT(*) FROM READ_APP_SECURE.AIDP_ARC_V01 WHERE CHECK_ID = :check_id'
      INTO l_count USING l_check_id;
    IF l_count <> p_rows THEN
      RAISE_APPLICATION_ERROR(-20712, p_label || ': unexpected payment row count.');
    END IF;
    DBMS_OUTPUT.PUT_LINE('PASS: ' || p_label);
  END;
BEGIN
  IF SYS_CONTEXT('USERENV','SESSION_USER') <> 'READ_APP_SECURE' THEN
    RAISE_APPLICATION_ERROR(-20701, 'Use a dedicated reader test connection.');
  END IF;
  l_original_id := SYS_CONTEXT('USERENV','CLIENT_IDENTIFIER');
  IF l_original_id IS NOT NULL THEN
    RAISE_APPLICATION_ERROR(-20701, 'Start with a reader test session without an identity.');
  END IF;
  IF l_check_id <= 0 OR TRIM(l_allowed) IS NULL OR TRIM(l_denied) IS NULL
     OR TRIM(l_unmapped) IS NULL
     OR GREATEST(LENGTHB(l_allowed), LENGTHB(l_denied), LENGTHB(l_unmapped)) > 64
     OR l_allowed LIKE 'REPLACE_WITH_%' OR l_denied LIKE 'REPLACE_WITH_%'
     OR l_unmapped LIKE 'REPLACE_WITH_%'
     OR UPPER(l_allowed) = UPPER(l_denied) OR UPPER(l_allowed) = UPPER(l_unmapped)
     OR UPPER(l_denied) = UPPER(l_unmapped) THEN
    RAISE_APPLICATION_ERROR(-20710, 'Set distinct approved test identities and a known payment ID.');
  END IF;

  SYS.DBMS_SESSION.SET_IDENTIFIER(l_allowed);
  assert_fixture('Allowed mapped identity', 1, 1);
  SYS.DBMS_SESSION.SET_IDENTIFIER(l_denied);
  assert_fixture('Denied mapped identity', 1, 0);
  SYS.DBMS_SESSION.SET_IDENTIFIER(l_unmapped);
  assert_fixture('Unmapped identity', 0, 0);
  SYS.DBMS_SESSION.CLEAR_IDENTIFIER;
  assert_fixture('No identity', 0, 0);
EXCEPTION WHEN OTHERS THEN
  IF SYS_CONTEXT('USERENV','SESSION_USER') = 'READ_APP_SECURE'
     AND l_original_id IS NULL THEN
    SYS.DBMS_SESSION.CLEAR_IDENTIFIER;
  END IF;
  RAISE;
END;
/
