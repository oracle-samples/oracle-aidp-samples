-- Connection: APPS, in the approved EBS test edition.
-- Finds one candidate for script 07. It reads the mapping and Payables access.
-- Confirm the users and payment are approved for testing before running 07.
SET DEFINE OFF
SET SERVEROUTPUT ON
SET SQLBLANKLINES ON
WHENEVER OSERROR EXIT FAILURE ROLLBACK
WHENEVER SQLERROR EXIT FAILURE ROLLBACK

DECLARE
  l_allowed VARCHAR2(4000);
  l_denied VARCHAR2(4000);
  l_unmapped VARCHAR2(64) := 'ARC_07_UNMAPPED_' || RAWTOHEX(SYS_GUID());
  l_check_id NUMBER;
  l_matches PLS_INTEGER;
  l_mapped_users PLS_INTEGER;
  l_supported_users PLS_INTEGER;
  l_users_with_payables_scope PLS_INTEGER;
  l_scoped_units_with_payments PLS_INTEGER;

  FUNCTION quoted(p_value VARCHAR2) RETURN VARCHAR2 IS
  BEGIN
    RETURN '''' || REPLACE(p_value, '''', '''''') || '''';
  END;
BEGIN
  IF SYS_CONTEXT('USERENV','SESSION_USER') <> 'APPS' THEN
    RAISE_APPLICATION_ERROR(-20701, 'Use the APPS connection.');
  END IF;

  SELECT COUNT(*) INTO l_matches
  FROM apps.xla_subledgers
  WHERE application_id = 200
    AND UPPER(TRIM(security_function_name)) IN (
      'XLA_SECURITY_POLICY_PKG.MO_POLICY', 'CST_XLA_PVT.MO_POLICY'
    );
  IF l_matches <> 1 THEN
    RAISE_APPLICATION_ERROR(-20783, 'Cannot find a supported Payables operating unit policy.');
  END IF;

  WITH unique_map AS (
    SELECT MIN(m.client_identifier) AS client_identifier, MIN(u.user_id) AS user_id
    FROM aidp_ebs_map.aidp_ebs_user_map m
    LEFT JOIN apps.fnd_user u
      ON UPPER(u.user_name) = UPPER(m.ebs_user_name)
     AND (u.start_date IS NULL OR u.start_date <= SYSDATE)
     AND (u.end_date IS NULL OR u.end_date >= SYSDATE)
    WHERE m.active_flag = 'Y'
    GROUP BY UPPER(m.client_identifier)
    HAVING COUNT(*) = 1 AND COUNT(u.user_id) = 1
  ), test_users AS (
    SELECT client_identifier, user_id
    FROM unique_map
    WHERE TRIM(client_identifier) IS NOT NULL
      AND LENGTHB(client_identifier) <= 64
      AND client_identifier NOT LIKE 'REPLACE_WITH_%'
  ), assignments AS (
    SELECT user_id, responsibility_id, responsibility_application_id,
           security_group_id, start_date, end_date
    FROM apps.fnd_user_resp_groups_direct
    WHERE responsibility_application_id = 200
    UNION ALL
    SELECT user_id, responsibility_id, responsibility_application_id,
           security_group_id, start_date, end_date
    FROM apps.fnd_user_resp_groups_indirect
    WHERE responsibility_application_id = 200
  ), active_resp AS (
    SELECT DISTINCT a.user_id, a.responsibility_id, a.responsibility_application_id,
                    NVL(a.security_group_id, 0) AS security_group_id
    FROM assignments a
    JOIN (SELECT DISTINCT user_id FROM test_users) u ON u.user_id = a.user_id
    JOIN apps.fnd_responsibility r
      ON r.responsibility_id = a.responsibility_id
     AND r.application_id = a.responsibility_application_id
    WHERE (a.start_date IS NULL OR a.start_date <= SYSDATE)
      AND (a.end_date IS NULL OR a.end_date >= SYSDATE)
      AND (r.start_date IS NULL OR r.start_date <= SYSDATE)
      AND (r.end_date IS NULL OR r.end_date >= SYSDATE)
  ), profile_values AS (
    SELECT r.*,
           CASE WHEN r.security_group_id = 0 THEN
             apps.fnd_profile.value_specific('XLA_MO_SECURITY_PROFILE_LEVEL',
               r.user_id, r.responsibility_id, r.responsibility_application_id)
           END AS profile_value
    FROM active_resp r
  ), org_values AS (
    SELECT r.*,
           CASE WHEN r.security_group_id = 0 AND r.profile_value IS NULL THEN
             apps.fnd_profile.value_specific('ORG_ID',
               r.user_id, r.responsibility_id, r.responsibility_application_id)
           END AS org_value
    FROM profile_values r
  ), numeric_values AS (
    SELECT r.*,
           CASE WHEN REGEXP_LIKE(r.profile_value, '^[0-9]{1,38}$')
                THEN TO_NUMBER(r.profile_value) END AS security_profile_id,
           CASE WHEN REGEXP_LIKE(r.org_value, '^[0-9]{1,38}$')
                THEN TO_NUMBER(r.org_value) END AS org_id
    FROM org_values r
  ), supported_users AS (
    SELECT u.*
    FROM test_users u
    WHERE NOT EXISTS (
      SELECT 1 FROM numeric_values r
      WHERE r.user_id = u.user_id
        AND (r.security_group_id <> 0
          OR (r.profile_value IS NOT NULL AND NOT EXISTS (
            SELECT 1 FROM apps.per_security_profiles p
            WHERE p.security_profile_id = r.security_profile_id
          ))
          OR (r.org_value IS NOT NULL AND r.org_id IS NULL))
    )
  ), operating_units AS (
    SELECT DISTINCT o.organization_id, o.business_group_id
    FROM apps.hr_all_organization_units o
    JOIN apps.hr_organization_information c
      ON c.organization_id = o.organization_id
     AND c.org_information_context = 'CLASS'
     AND c.org_information1 = 'OPERATING_UNIT'
     AND c.org_information2 = 'Y'
    JOIN apps.hr_organization_information i
      ON i.organization_id = o.organization_id
     AND i.org_information_context = 'Operating Unit Information'
    WHERE i.org_information6 IS NULL
  ), allowed_orgs AS (
    SELECT DISTINCT r.user_id, ou.organization_id
    FROM numeric_values r
    JOIN apps.per_security_profiles p ON p.security_profile_id = r.security_profile_id
    JOIN operating_units ou
      ON (p.view_all_organizations_flag = 'Y'
          AND (p.business_group_id IS NULL OR ou.business_group_id = p.business_group_id))
      OR (NVL(p.view_all_organizations_flag, 'N') <> 'Y' AND EXISTS (
          SELECT 1 FROM apps.per_organization_list pol
          WHERE pol.security_profile_id = p.security_profile_id
            AND pol.organization_id = ou.organization_id
      ))
    UNION
    SELECT r.user_id, ou.organization_id
    FROM numeric_values r
    JOIN operating_units ou ON ou.organization_id = r.org_id
    WHERE r.profile_value IS NULL
  ), supported_scope AS (
    SELECT DISTINCT o.user_id, o.organization_id
    FROM allowed_orgs o
    WHERE EXISTS (SELECT 1 FROM supported_users u WHERE u.user_id = o.user_id)
  ), scoped_units_with_payments AS (
    SELECT DISTINCT s.organization_id
    FROM supported_scope s
    WHERE EXISTS (
      SELECT 1 FROM ap.ap_checks_all# p
      WHERE p.org_id = s.organization_id AND p.check_id > 0
    )
  ), candidate AS (
    SELECT a.client_identifier AS allowed_identity,
           d.client_identifier AS denied_identity,
           p.check_id
    FROM supported_users a
    JOIN supported_scope ao ON ao.user_id = a.user_id
    JOIN ap.ap_checks_all# p ON p.org_id = ao.organization_id
    JOIN supported_users d ON d.user_id <> a.user_id
    WHERE p.check_id > 0
      AND NOT EXISTS (
        SELECT 1 FROM supported_scope denied
        WHERE denied.user_id = d.user_id AND denied.organization_id = p.org_id
      )
      AND ROWNUM = 1
  )
  SELECT c.allowed_identity, c.denied_identity, c.check_id,
         (SELECT COUNT(DISTINCT user_id) FROM test_users),
         (SELECT COUNT(DISTINCT user_id) FROM supported_users),
         (SELECT COUNT(DISTINCT user_id) FROM supported_scope),
         (SELECT COUNT(*) FROM scoped_units_with_payments)
  INTO l_allowed, l_denied, l_check_id, l_mapped_users, l_supported_users,
       l_users_with_payables_scope, l_scoped_units_with_payments
  FROM dual LEFT JOIN candidate c ON 1 = 1;

  IF l_check_id IS NULL THEN
    DBMS_OUTPUT.PUT_LINE('Active mapped EBS users with usable sign-ins: ' || l_mapped_users);
    DBMS_OUTPUT.PUT_LINE('Mapped users with supported Payables settings: ' || l_supported_users);
    DBMS_OUTPUT.PUT_LINE('Supported users with access to a Payables operating unit: ' || l_users_with_payables_scope);
    DBMS_OUTPUT.PUT_LINE('Operating units with payments in those users'' scope: ' || l_scoped_units_with_payments);
    IF l_mapped_users < 2 THEN
      DBMS_OUTPUT.PUT_LINE('Reason: fewer than two different active EBS users have usable mappings.');
    ELSIF l_supported_users < 2 THEN
      DBMS_OUTPUT.PUT_LINE('Reason: fewer than two mapped users meet the Payables profile checks.');
    ELSIF l_users_with_payables_scope = 0 THEN
      DBMS_OUTPUT.PUT_LINE('Reason: no eligible mapped user can reach a Payables operating unit.');
    ELSIF l_scoped_units_with_payments = 0 THEN
      DBMS_OUTPUT.PUT_LINE('Reason: no payment was found in the units these users can access.');
    ELSE
      DBMS_OUTPUT.PUT_LINE('Reason: no payment was found that one eligible user can see and another cannot.');
    END IF;
    RAISE_APPLICATION_ERROR(-20785, 'No suitable test payment and mapped users. See the counts and reason above.');
  END IF;

  SELECT COUNT(*) INTO l_matches
  FROM aidp_ebs_map.aidp_ebs_user_map
  WHERE UPPER(client_identifier) = UPPER(l_unmapped);
  IF l_matches <> 0 THEN
    RAISE_APPLICATION_ERROR(-20784, 'Generated test identifier already exists. Rerun the finder.');
  END IF;

  DBMS_OUTPUT.PUT_LINE('Candidate values for lines 12-15 of script 07:');
  DBMS_OUTPUT.PUT_LINE('l_allowed CONSTANT VARCHAR2(4000) := ' || quoted(l_allowed) || ';');
  DBMS_OUTPUT.PUT_LINE('l_denied CONSTANT VARCHAR2(4000) := ' || quoted(l_denied) || ';');
  DBMS_OUTPUT.PUT_LINE('l_unmapped CONSTANT VARCHAR2(4000) := ' || quoted(l_unmapped) || ';');
  DBMS_OUTPUT.PUT_LINE('l_check_id CONSTANT NUMBER := ' || TO_CHAR(l_check_id,'TM9') || ';');
END;
/
