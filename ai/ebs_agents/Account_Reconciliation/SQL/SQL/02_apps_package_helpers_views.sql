-- Connection: APPS. No passwords are included.
-- Account Reconciliation secure-read release, 25 November 2026.
SET DEFINE OFF
SET SQLBLANKLINES ON
WHENEVER SQLERROR EXIT FAILURE ROLLBACK
BEGIN
 IF USER <> 'APPS' THEN RAISE_APPLICATION_ERROR(-20701,'Use APPS connection'); END IF;
END;
/

-- Fresh target only. Existing objects require comparison, not replacement.
-- A partially applied installation needs reviewed cleanup; see README.txt.
DECLARE n NUMBER;
BEGIN
 SELECT COUNT(*) INTO n FROM user_objects
 WHERE object_name IN ('AIDP_ARC_SEC_CFG','AIDP_ARC_SEC_PKG',
 'AIDP_ARC_LEDGER_KEYS','AIDP_ARC_LEDGER_VISIBLE','AIDP_ARC_ACCOUNT_KEYS','AIDP_ARC_ACCOUNT_ALLOWED')
 OR REGEXP_LIKE(object_name,'^AIDP_ARC_V(0[1-9]|[1-3][0-9]|4[0-6])$');
 IF n<>0 THEN RAISE_APPLICATION_ERROR(-20702,'ARC objects already exist: compare definitions; do not replace'); END IF;
END;
/
CREATE TABLE APPS.AIDP_ARC_SEC_CFG (
 SETTING_NAME VARCHAR2(40) PRIMARY KEY, SETTING_VALUE VARCHAR2(40) NOT NULL,
 UPDATED_BY VARCHAR2(128) NOT NULL, UPDATED_AT TIMESTAMP WITH TIME ZONE NOT NULL,
 CHECK (SETTING_NAME='FA_SECURITY_MODE' AND SETTING_VALUE IN ('PENDING','NATIVE_PROFILE_APPROVED')));
INSERT INTO APPS.AIDP_ARC_SEC_CFG VALUES ('FA_SECURITY_MODE','PENDING',USER,SYSTIMESTAMP);
COMMIT;

CREATE PACKAGE APPS.AIDP_ARC_SEC_PKG AUTHID DEFINER AS
 FUNCTION mapped_user RETURN NUMBER;
 FUNCTION allowed_orgs(p_application_id NUMBER) RETURN SYS.ODCINUMBERLIST PIPELINED;
 FUNCTION allowed_books RETURN SYS.ODCIVARCHAR2LIST PIPELINED;
FUNCTION ledger_row_allowed(p_ledger NUMBER,p_coa NUMBER) RETURN NUMBER;
FUNCTION account_row_allowed(p_coa NUMBER,p_s1 VARCHAR2,p_s2 VARCHAR2,p_s3 VARCHAR2,p_s4 VARCHAR2,p_s5 VARCHAR2,p_s6 VARCHAR2,p_s7 VARCHAR2,p_s8 VARCHAR2,p_s9 VARCHAR2,p_s10 VARCHAR2,p_s11 VARCHAR2,p_s12 VARCHAR2,p_s13 VARCHAR2,p_s14 VARCHAR2,p_s15 VARCHAR2,p_s16 VARCHAR2,p_s17 VARCHAR2,p_s18 VARCHAR2,p_s19 VARCHAR2,p_s20 VARCHAR2,p_s21 VARCHAR2,p_s22 VARCHAR2,p_s23 VARCHAR2,p_s24 VARCHAR2,p_s25 VARCHAR2,p_s26 VARCHAR2,p_s27 VARCHAR2,p_s28 VARCHAR2,p_s29 VARCHAR2,p_s30 VARCHAR2) RETURN NUMBER;
FUNCTION book_row_allowed(p_org NUMBER,p_ledger NUMBER) RETURN NUMBER;
FUNCTION ou_row_allowed(p_org NUMBER,p_bg NUMBER,p_application NUMBER) RETURN NUMBER;
 FUNCTION inventory_org_allowed(p_org NUMBER) RETURN NUMBER;
 FUNCTION shared_ou_row_allowed(p_org NUMBER,p_bg NUMBER) RETURN NUMBER;
 FUNCTION shared_entity_allowed(p_application NUMBER,p_security1 NUMBER,p_security2 NUMBER) RETURN NUMBER;
 FUNCTION view_guard(p_schema VARCHAR2,p_object VARCHAR2) RETURN VARCHAR2;
END AIDP_ARC_SEC_PKG;
/

CREATE PACKAGE BODY APPS.AIDP_ARC_SEC_PKG AS
  -- Application IDs below are Oracle module identifiers, never OU/user/ledger IDs.
  -- No identity/entitlement state is stored in package globals.
  FUNCTION mapped_user RETURN NUMBER IS
    n NUMBER; u NUMBER;
  BEGIN
    IF TRIM(SYS_CONTEXT('USERENV','CLIENT_IDENTIFIER',4000)) IS NULL THEN RETURN NULL; END IF;
    SELECT COUNT(*),MIN(f.user_id) INTO n,u
    FROM aidp_ebs_map.aidp_ebs_user_map m
    LEFT JOIN apps.fnd_user f ON UPPER(f.user_name)=UPPER(m.ebs_user_name)
      AND (f.start_date IS NULL OR f.start_date<=SYSDATE)
      AND (f.end_date IS NULL OR f.end_date>=SYSDATE)
    WHERE UPPER(m.client_identifier)=UPPER(SYS_CONTEXT('USERENV','CLIENT_IDENTIFIER',4000))
      AND m.active_flag='Y';
    IF n=1 THEN RETURN u; END IF;
    RETURN NULL;
  END;

  FUNCTION numeric_profile(p_value VARCHAR2) RETURN NUMBER IS
  BEGIN
    IF p_value IS NULL THEN RETURN NULL; END IF;
    IF NOT REGEXP_LIKE(p_value,'^[0-9]+$') THEN
      RAISE_APPLICATION_ERROR(-20041,'Invalid numeric EBS security profile; access denied.');
    END IF;
    RETURN TO_NUMBER(p_value);
  END;


  -- Classify only inspected native policies; never execute a metadata function.
  FUNCTION module_ou_field(p_application NUMBER) RETURN NUMBER IS
    policy_name VARCHAR2(4000);
  BEGIN
    IF p_application IS NULL THEN RETURN 0; END IF;
    SELECT UPPER(TRIM(security_function_name)) INTO policy_name
      FROM apps.xla_subledgers WHERE application_id=p_application;
    IF policy_name='XLA_SECURITY_POLICY_PKG.MO_POLICY' THEN RETURN 1; END IF;
    IF policy_name='CST_XLA_PVT.MO_POLICY' THEN RETURN 2; END IF;
    RETURN 0;
  EXCEPTION WHEN NO_DATA_FOUND THEN RETURN 0;
  END;
  FUNCTION ou_module_supported(p_application NUMBER) RETURN BOOLEAN IS
    n NUMBER;
  BEGIN
    IF module_ou_field(p_application)<>0 THEN RETURN TRUE; END IF;
    -- 201 is the Oracle Purchasing application, not a user/OU entitlement.
    -- Its OU support is independent of XLA entity security-field routing.
    IF p_application=201 THEN
      SELECT COUNT(*) INTO n FROM apps.fnd_mo_product_init
       WHERE application_short_name='PO' AND status='Y';
      RETURN n>0;
    END IF;
    RETURN FALSE;
  END;
  FUNCTION allowed_orgs(p_application_id NUMBER) RETURN SYS.ODCINUMBERLIST PIPELINED IS
    u NUMBER:=mapped_user; sp NUMBER; org NUMBER;
    bg NUMBER; view_all VARCHAR2(1);
  BEGIN
    IF u IS NULL OR NOT ou_module_supported(p_application_id) THEN RETURN; END IF;
    FOR r IN (WITH user_resp AS (SELECT /*+ MATERIALIZE */ ur.* FROM (
      SELECT user_id,responsibility_id,responsibility_application_id,
             security_group_id,start_date,end_date
      FROM apps.fnd_user_resp_groups_direct
      UNION ALL
      SELECT user_id,responsibility_id,responsibility_application_id,
             security_group_id,start_date,end_date
      FROM apps.fnd_user_resp_groups_indirect
    ) ur WHERE ur.user_id=u)
SELECT DISTINCT d.responsibility_id,d.responsibility_application_id,
           NVL(d.security_group_id,0) security_group_id
    FROM user_resp d JOIN apps.fnd_responsibility r
      ON r.responsibility_id=d.responsibility_id
     AND r.application_id=d.responsibility_application_id
    WHERE d.responsibility_application_id=p_application_id
      AND (d.start_date IS NULL OR d.start_date<=SYSDATE)
      AND (d.end_date IS NULL OR d.end_date>=SYSDATE)
      AND (r.start_date IS NULL OR r.start_date<=SYSDATE)
      AND (r.end_date IS NULL OR r.end_date>=SYSDATE)) LOOP
      IF r.security_group_id<>0 THEN
        RAISE_APPLICATION_ERROR(-20042,'Nonstandard EBS security group requires verified profile resolution.');
      END IF;
      sp:=numeric_profile(apps.fnd_profile.value_specific('XLA_MO_SECURITY_PROFILE_LEVEL',u,r.responsibility_id,r.responsibility_application_id));
      IF sp IS NOT NULL THEN
        SELECT business_group_id,view_all_organizations_flag INTO bg,view_all
        FROM apps.per_security_profiles WHERE security_profile_id=sp;
        FOR o IN (
          SELECT h.organization_id FROM (SELECT o.organization_id,o.business_group_id,i.org_information6 usable_flag
          FROM apps.hr_all_organization_units o
          JOIN apps.hr_organization_information c ON c.organization_id=o.organization_id
           AND c.org_information_context='CLASS' AND c.org_information1='OPERATING_UNIT'
           AND c.org_information2='Y'
          JOIN apps.hr_organization_information i ON i.organization_id=o.organization_id
           AND i.org_information_context='Operating Unit Information') h
          WHERE h.usable_flag IS NULL AND (
            (view_all='Y' AND (bg IS NULL OR h.business_group_id=bg)) OR
            (NVL(view_all,'N')<>'Y' AND EXISTS (
              SELECT 1 FROM apps.per_organization_list pol
              WHERE pol.security_profile_id=sp AND pol.organization_id=h.organization_id))
          )
        ) LOOP PIPE ROW(o.organization_id); END LOOP;
      ELSE
        org:=numeric_profile(apps.fnd_profile.value_specific('ORG_ID',u,r.responsibility_id,r.responsibility_application_id));
        FOR o IN (SELECT organization_id FROM (SELECT o.organization_id,o.business_group_id,i.org_information6 usable_flag
          FROM apps.hr_all_organization_units o
          JOIN apps.hr_organization_information c ON c.organization_id=o.organization_id
           AND c.org_information_context='CLASS' AND c.org_information1='OPERATING_UNIT'
           AND c.org_information2='Y'
          JOIN apps.hr_organization_information i ON i.organization_id=o.organization_id
           AND i.org_information_context='Operating Unit Information')
                  WHERE organization_id=org AND usable_flag IS NULL)
        LOOP PIPE ROW(o.organization_id); END LOOP;
      END IF;
    END LOOP;
    RETURN;
  END;

  FUNCTION fa_security_supported(u NUMBER) RETURN BOOLEAN IS
    initialization VARCHAR2(4000); mode_value VARCHAR2(40);
  BEGIN
    FOR r IN (SELECT DISTINCT d.responsibility_id,d.responsibility_application_id,
           NVL(d.security_group_id,0) security_group_id
    FROM (
      SELECT user_id,responsibility_id,responsibility_application_id,
             security_group_id,start_date,end_date
      FROM apps.fnd_user_resp_groups_direct
      UNION ALL
      SELECT user_id,responsibility_id,responsibility_application_id,
             security_group_id,start_date,end_date
      FROM apps.fnd_user_resp_groups_indirect
    ) d JOIN apps.fnd_responsibility r
      ON r.responsibility_id=d.responsibility_id
     AND r.application_id=d.responsibility_application_id
    WHERE d.user_id=u AND d.responsibility_application_id=140
      AND (d.start_date IS NULL OR d.start_date<=SYSDATE)
      AND (d.end_date IS NULL OR d.end_date>=SYSDATE)
      AND (r.start_date IS NULL OR r.start_date<=SYSDATE)
      AND (r.end_date IS NULL OR r.end_date>=SYSDATE)) LOOP
      IF r.security_group_id<>0 THEN RETURN FALSE; END IF;
      initialization:=apps.fnd_profile.value_specific('FND_APPS_INIT_SQL',u,r.responsibility_id,r.responsibility_application_id);
      IF TRIM(initialization) IS NOT NULL THEN
        -- Only the exact inspected obsolete hook can be replaced after approval.
        -- Unknown custom initialization is never executed or silently ignored.
        IF REGEXP_REPLACE(UPPER(initialization),'[[:space:]]','') <> 'BEGINFA_SECURITY.SET_FA_CONTEXT(140);END;' THEN
          RETURN FALSE;
        END IF;
        SELECT setting_value INTO mode_value FROM APPS.AIDP_ARC_SEC_CFG
        WHERE setting_name='FA_SECURITY_MODE';
        IF mode_value<>'NATIVE_PROFILE_APPROVED' THEN RETURN FALSE; END IF;
      END IF;
    END LOOP;
    RETURN TRUE;
  END;

  PROCEDURE require_fa_security IS
  BEGIN
    IF NOT fa_security_supported(mapped_user) THEN
      RAISE_APPLICATION_ERROR(-20043,'FA custom book-security initialization must be validated before secure reconciliation.');
    END IF;
  END;

  FUNCTION allowed_books RETURN SYS.ODCIVARCHAR2LIST PIPELINED IS
    u NUMBER:=mapped_user; sp NUMBER;
    ledgers SYS.ODCINUMBERLIST;
    TYPE seen_type IS TABLE OF BOOLEAN INDEX BY VARCHAR2(240);
    seen seen_type;
  BEGIN
    IF u IS NULL OR NOT fa_security_supported(u) THEN RETURN; END IF;
    SELECT DISTINCT grant_row.ledger_id BULK COLLECT INTO ledgers
FROM aidp_ebs_map.aidp_ebs_user_map map
JOIN apps.fnd_user usr ON UPPER(usr.user_name) = UPPER(map.ebs_user_name)
JOIN (
    SELECT user_id, responsibility_id, responsibility_application_id,
           security_group_id, start_date, end_date
    FROM apps.fnd_user_resp_groups_direct
    UNION ALL
    SELECT user_id, responsibility_id, responsibility_application_id,
           security_group_id, start_date, end_date
    FROM apps.fnd_user_resp_groups_indirect
) ar ON ar.user_id = usr.user_id
JOIN apps.fnd_responsibility resp
  ON resp.responsibility_id = ar.responsibility_id
 AND resp.application_id = ar.responsibility_application_id
JOIN apps.gl_access_sets aset
  ON aset.access_set_id = CASE
       WHEN REGEXP_LIKE(apps.fnd_profile.value_specific('GL_ACCESS_SET_ID', usr.user_id, ar.responsibility_id, ar.responsibility_application_id), '^[0-9]+$')
       THEN TO_NUMBER(apps.fnd_profile.value_specific('GL_ACCESS_SET_ID', usr.user_id, ar.responsibility_id, ar.responsibility_application_id)) END
JOIN apps.gl_access_set_assignments grant_row
  ON grant_row.access_set_id = aset.access_set_id
JOIN apps.gl_ledgers gl ON gl.ledger_id = grant_row.ledger_id
WHERE UPPER(map.client_identifier) =
      UPPER(SYS_CONTEXT('USERENV', 'CLIENT_IDENTIFIER'))
  AND map.active_flag = 'Y'
  AND 1 = (
      SELECT COUNT(*) FROM aidp_ebs_map.aidp_ebs_user_map map_check
      WHERE UPPER(map_check.client_identifier) =
            UPPER(SYS_CONTEXT('USERENV', 'CLIENT_IDENTIFIER'))
        AND map_check.active_flag = 'Y'
  )
  AND ar.responsibility_application_id = 101
  AND NVL(ar.security_group_id, 0) = 0
  AND (usr.start_date IS NULL OR usr.start_date <= SYSDATE)
  AND (usr.end_date IS NULL OR usr.end_date >= SYSDATE)
  AND (ar.start_date IS NULL OR ar.start_date <= SYSDATE)
  AND (ar.end_date IS NULL OR ar.end_date >= SYSDATE)
  AND (resp.start_date IS NULL OR resp.start_date <= SYSDATE)
  AND (resp.end_date IS NULL OR resp.end_date >= SYSDATE)
  AND aset.enabled_flag = 'Y'
  AND aset.chart_of_accounts_id = gl.chart_of_accounts_id
  AND grant_row.access_privilege_code IN ('R', 'B')
  AND (grant_row.start_date IS NULL OR grant_row.start_date <= SYSDATE)
  AND (grant_row.end_date IS NULL OR grant_row.end_date >= SYSDATE)
  AND EXISTS (SELECT /*+ NO_UNNEST */ 1 FROM apps.gl_code_combinations gcc
    WHERE gcc.chart_of_accounts_id=gl.chart_of_accounts_id
  AND (
      aset.security_segment_code = 'F'
      OR (aset.security_segment_code = 'B' AND grant_row.segment_value =
          CASE gl.bal_seg_column_name
                  WHEN 'SEGMENT1' THEN gcc.segment1
                  WHEN 'SEGMENT2' THEN gcc.segment2
                  WHEN 'SEGMENT3' THEN gcc.segment3
                  WHEN 'SEGMENT4' THEN gcc.segment4
                  WHEN 'SEGMENT5' THEN gcc.segment5
                  WHEN 'SEGMENT6' THEN gcc.segment6
                  WHEN 'SEGMENT7' THEN gcc.segment7
                  WHEN 'SEGMENT8' THEN gcc.segment8
                  WHEN 'SEGMENT9' THEN gcc.segment9
                  WHEN 'SEGMENT10' THEN gcc.segment10
                  WHEN 'SEGMENT11' THEN gcc.segment11
                  WHEN 'SEGMENT12' THEN gcc.segment12
                  WHEN 'SEGMENT13' THEN gcc.segment13
                  WHEN 'SEGMENT14' THEN gcc.segment14
                  WHEN 'SEGMENT15' THEN gcc.segment15
                  WHEN 'SEGMENT16' THEN gcc.segment16
                  WHEN 'SEGMENT17' THEN gcc.segment17
                  WHEN 'SEGMENT18' THEN gcc.segment18
                  WHEN 'SEGMENT19' THEN gcc.segment19
                  WHEN 'SEGMENT20' THEN gcc.segment20
                  WHEN 'SEGMENT21' THEN gcc.segment21
                  WHEN 'SEGMENT22' THEN gcc.segment22
                  WHEN 'SEGMENT23' THEN gcc.segment23
                  WHEN 'SEGMENT24' THEN gcc.segment24
                  WHEN 'SEGMENT25' THEN gcc.segment25
                  WHEN 'SEGMENT26' THEN gcc.segment26
                  WHEN 'SEGMENT27' THEN gcc.segment27
                  WHEN 'SEGMENT28' THEN gcc.segment28
                  WHEN 'SEGMENT29' THEN gcc.segment29
                  WHEN 'SEGMENT30' THEN gcc.segment30
                  ELSE NULL END)
      OR (aset.security_segment_code = 'M' AND grant_row.segment_value =
          CASE gl.mgt_seg_column_name
                  WHEN 'SEGMENT1' THEN gcc.segment1
                  WHEN 'SEGMENT2' THEN gcc.segment2
                  WHEN 'SEGMENT3' THEN gcc.segment3
                  WHEN 'SEGMENT4' THEN gcc.segment4
                  WHEN 'SEGMENT5' THEN gcc.segment5
                  WHEN 'SEGMENT6' THEN gcc.segment6
                  WHEN 'SEGMENT7' THEN gcc.segment7
                  WHEN 'SEGMENT8' THEN gcc.segment8
                  WHEN 'SEGMENT9' THEN gcc.segment9
                  WHEN 'SEGMENT10' THEN gcc.segment10
                  WHEN 'SEGMENT11' THEN gcc.segment11
                  WHEN 'SEGMENT12' THEN gcc.segment12
                  WHEN 'SEGMENT13' THEN gcc.segment13
                  WHEN 'SEGMENT14' THEN gcc.segment14
                  WHEN 'SEGMENT15' THEN gcc.segment15
                  WHEN 'SEGMENT16' THEN gcc.segment16
                  WHEN 'SEGMENT17' THEN gcc.segment17
                  WHEN 'SEGMENT18' THEN gcc.segment18
                  WHEN 'SEGMENT19' THEN gcc.segment19
                  WHEN 'SEGMENT20' THEN gcc.segment20
                  WHEN 'SEGMENT21' THEN gcc.segment21
                  WHEN 'SEGMENT22' THEN gcc.segment22
                  WHEN 'SEGMENT23' THEN gcc.segment23
                  WHEN 'SEGMENT24' THEN gcc.segment24
                  WHEN 'SEGMENT25' THEN gcc.segment25
                  WHEN 'SEGMENT26' THEN gcc.segment26
                  WHEN 'SEGMENT27' THEN gcc.segment27
                  WHEN 'SEGMENT28' THEN gcc.segment28
                  WHEN 'SEGMENT29' THEN gcc.segment29
                  WHEN 'SEGMENT30' THEN gcc.segment30
                  ELSE NULL END)
  )
  AND NOT EXISTS (
      SELECT 1
      FROM apps.fnd_id_flex_segments fs
      LEFT JOIN apps.fnd_flex_value_sets vs
        ON vs.flex_value_set_id = fs.flex_value_set_id
      WHERE fs.application_id = 101 AND fs.id_flex_code = 'GL#'
        AND fs.id_flex_num = gl.chart_of_accounts_id
        AND fs.enabled_flag = 'Y'
        AND NVL(fs.security_enabled_flag, '?') <> 'N'
        AND NVL(vs.security_enabled_flag, '?') <> 'N'
        AND (
            NVL(fs.security_enabled_flag, '?') <> 'Y'
            OR NVL(vs.security_enabled_flag, '?') <> 'Y'
            OR NVL(vs.validation_type, '?') <> 'I'
            OR NVL(vs.format_type, '?') <> 'C'
            OR CASE fs.application_column_name
                  WHEN 'SEGMENT1' THEN gcc.segment1
                  WHEN 'SEGMENT2' THEN gcc.segment2
                  WHEN 'SEGMENT3' THEN gcc.segment3
                  WHEN 'SEGMENT4' THEN gcc.segment4
                  WHEN 'SEGMENT5' THEN gcc.segment5
                  WHEN 'SEGMENT6' THEN gcc.segment6
                  WHEN 'SEGMENT7' THEN gcc.segment7
                  WHEN 'SEGMENT8' THEN gcc.segment8
                  WHEN 'SEGMENT9' THEN gcc.segment9
                  WHEN 'SEGMENT10' THEN gcc.segment10
                  WHEN 'SEGMENT11' THEN gcc.segment11
                  WHEN 'SEGMENT12' THEN gcc.segment12
                  WHEN 'SEGMENT13' THEN gcc.segment13
                  WHEN 'SEGMENT14' THEN gcc.segment14
                  WHEN 'SEGMENT15' THEN gcc.segment15
                  WHEN 'SEGMENT16' THEN gcc.segment16
                  WHEN 'SEGMENT17' THEN gcc.segment17
                  WHEN 'SEGMENT18' THEN gcc.segment18
                  WHEN 'SEGMENT19' THEN gcc.segment19
                  WHEN 'SEGMENT20' THEN gcc.segment20
                  WHEN 'SEGMENT21' THEN gcc.segment21
                  WHEN 'SEGMENT22' THEN gcc.segment22
                  WHEN 'SEGMENT23' THEN gcc.segment23
                  WHEN 'SEGMENT24' THEN gcc.segment24
                  WHEN 'SEGMENT25' THEN gcc.segment25
                  WHEN 'SEGMENT26' THEN gcc.segment26
                  WHEN 'SEGMENT27' THEN gcc.segment27
                  WHEN 'SEGMENT28' THEN gcc.segment28
                  WHEN 'SEGMENT29' THEN gcc.segment29
                  WHEN 'SEGMENT30' THEN gcc.segment30
                  ELSE NULL END IS NULL
            OR EXISTS (
                SELECT 1 FROM apps.fnd_flex_value_rule_usages ru
                WHERE ru.application_id = ar.responsibility_application_id
                  AND ru.responsibility_id = ar.responsibility_id
                  AND NVL(ru.security_group_id, 0) = NVL(ar.security_group_id, 0)
                  AND ru.flex_value_set_id = fs.flex_value_set_id
                  AND (
                      ru.parent_flex_value_low IS NOT NULL
                      OR ru.parent_flex_value_high IS NOT NULL
                      OR NOT EXISTS (
                          SELECT 1 FROM apps.fnd_flex_value_rules rh
                          WHERE rh.flex_value_rule_id = ru.flex_value_rule_id
                            AND rh.flex_value_set_id = ru.flex_value_set_id
                            AND rh.parent_flex_value_low IS NULL
                            AND rh.parent_flex_value_high IS NULL
                      )
                      OR EXISTS (
                          SELECT 1 FROM apps.fnd_flex_value_rule_lines bad
                          WHERE bad.flex_value_rule_id = ru.flex_value_rule_id
                            AND bad.flex_value_set_id = ru.flex_value_set_id
                            AND (NVL(bad.include_exclude_indicator, '?') NOT IN ('I', 'E')
                              OR bad.flex_value_low IS NULL OR bad.flex_value_high IS NULL
                              OR bad.parent_flex_value_low IS NOT NULL
                              OR bad.parent_flex_value_high IS NOT NULL)
                      )
                      OR NOT EXISTS (
                          SELECT 1 FROM apps.fnd_flex_value_rule_lines inc
                          WHERE inc.flex_value_rule_id = ru.flex_value_rule_id
                            AND inc.flex_value_set_id = ru.flex_value_set_id
                            AND inc.include_exclude_indicator = 'I'
                            AND NLSSORT(CASE fs.application_column_name
                  WHEN 'SEGMENT1' THEN gcc.segment1
                  WHEN 'SEGMENT2' THEN gcc.segment2
                  WHEN 'SEGMENT3' THEN gcc.segment3
                  WHEN 'SEGMENT4' THEN gcc.segment4
                  WHEN 'SEGMENT5' THEN gcc.segment5
                  WHEN 'SEGMENT6' THEN gcc.segment6
                  WHEN 'SEGMENT7' THEN gcc.segment7
                  WHEN 'SEGMENT8' THEN gcc.segment8
                  WHEN 'SEGMENT9' THEN gcc.segment9
                  WHEN 'SEGMENT10' THEN gcc.segment10
                  WHEN 'SEGMENT11' THEN gcc.segment11
                  WHEN 'SEGMENT12' THEN gcc.segment12
                  WHEN 'SEGMENT13' THEN gcc.segment13
                  WHEN 'SEGMENT14' THEN gcc.segment14
                  WHEN 'SEGMENT15' THEN gcc.segment15
                  WHEN 'SEGMENT16' THEN gcc.segment16
                  WHEN 'SEGMENT17' THEN gcc.segment17
                  WHEN 'SEGMENT18' THEN gcc.segment18
                  WHEN 'SEGMENT19' THEN gcc.segment19
                  WHEN 'SEGMENT20' THEN gcc.segment20
                  WHEN 'SEGMENT21' THEN gcc.segment21
                  WHEN 'SEGMENT22' THEN gcc.segment22
                  WHEN 'SEGMENT23' THEN gcc.segment23
                  WHEN 'SEGMENT24' THEN gcc.segment24
                  WHEN 'SEGMENT25' THEN gcc.segment25
                  WHEN 'SEGMENT26' THEN gcc.segment26
                  WHEN 'SEGMENT27' THEN gcc.segment27
                  WHEN 'SEGMENT28' THEN gcc.segment28
                  WHEN 'SEGMENT29' THEN gcc.segment29
                  WHEN 'SEGMENT30' THEN gcc.segment30
                  ELSE NULL END, 'NLS_SORT=BINARY')
                                BETWEEN NLSSORT(inc.flex_value_low, 'NLS_SORT=BINARY')
                                    AND NLSSORT(inc.flex_value_high, 'NLS_SORT=BINARY')
                      )
                      OR EXISTS (
                          SELECT 1 FROM apps.fnd_flex_value_rule_lines exc
                          WHERE exc.flex_value_rule_id = ru.flex_value_rule_id
                            AND exc.flex_value_set_id = ru.flex_value_set_id
                            AND exc.include_exclude_indicator = 'E'
                            AND NLSSORT(CASE fs.application_column_name
                  WHEN 'SEGMENT1' THEN gcc.segment1
                  WHEN 'SEGMENT2' THEN gcc.segment2
                  WHEN 'SEGMENT3' THEN gcc.segment3
                  WHEN 'SEGMENT4' THEN gcc.segment4
                  WHEN 'SEGMENT5' THEN gcc.segment5
                  WHEN 'SEGMENT6' THEN gcc.segment6
                  WHEN 'SEGMENT7' THEN gcc.segment7
                  WHEN 'SEGMENT8' THEN gcc.segment8
                  WHEN 'SEGMENT9' THEN gcc.segment9
                  WHEN 'SEGMENT10' THEN gcc.segment10
                  WHEN 'SEGMENT11' THEN gcc.segment11
                  WHEN 'SEGMENT12' THEN gcc.segment12
                  WHEN 'SEGMENT13' THEN gcc.segment13
                  WHEN 'SEGMENT14' THEN gcc.segment14
                  WHEN 'SEGMENT15' THEN gcc.segment15
                  WHEN 'SEGMENT16' THEN gcc.segment16
                  WHEN 'SEGMENT17' THEN gcc.segment17
                  WHEN 'SEGMENT18' THEN gcc.segment18
                  WHEN 'SEGMENT19' THEN gcc.segment19
                  WHEN 'SEGMENT20' THEN gcc.segment20
                  WHEN 'SEGMENT21' THEN gcc.segment21
                  WHEN 'SEGMENT22' THEN gcc.segment22
                  WHEN 'SEGMENT23' THEN gcc.segment23
                  WHEN 'SEGMENT24' THEN gcc.segment24
                  WHEN 'SEGMENT25' THEN gcc.segment25
                  WHEN 'SEGMENT26' THEN gcc.segment26
                  WHEN 'SEGMENT27' THEN gcc.segment27
                  WHEN 'SEGMENT28' THEN gcc.segment28
                  WHEN 'SEGMENT29' THEN gcc.segment29
                  WHEN 'SEGMENT30' THEN gcc.segment30
                  ELSE NULL END, 'NLS_SORT=BINARY')
                                BETWEEN NLSSORT(exc.flex_value_low, 'NLS_SORT=BINARY')
                                    AND NLSSORT(exc.flex_value_high, 'NLS_SORT=BINARY')
                      )
                  )
            )
        )
  )
  );
    FOR r IN (SELECT DISTINCT d.responsibility_id,d.responsibility_application_id,
           NVL(d.security_group_id,0) security_group_id
    FROM (
      SELECT user_id,responsibility_id,responsibility_application_id,
             security_group_id,start_date,end_date
      FROM apps.fnd_user_resp_groups_direct
      UNION ALL
      SELECT user_id,responsibility_id,responsibility_application_id,
             security_group_id,start_date,end_date
      FROM apps.fnd_user_resp_groups_indirect
    ) d JOIN apps.fnd_responsibility r
      ON r.responsibility_id=d.responsibility_id
     AND r.application_id=d.responsibility_application_id
    WHERE d.user_id=u AND d.responsibility_application_id=140
      AND (d.start_date IS NULL OR d.start_date<=SYSDATE)
      AND (d.end_date IS NULL OR d.end_date>=SYSDATE)
      AND (r.start_date IS NULL OR r.start_date<=SYSDATE)
      AND (r.end_date IS NULL OR r.end_date>=SYSDATE)) LOOP
      sp:=numeric_profile(apps.fnd_profile.value_specific('FA_SECURITY_PROFILE_ID',u,r.responsibility_id,r.responsibility_application_id));
      FOR b IN (
        SELECT b.book_type_code FROM apps.fa_book_controls b
        WHERE (sp IS NULL OR b.org_id IS NULL OR EXISTS (
          SELECT 1 FROM apps.per_organization_list pol
          WHERE pol.security_profile_id=sp AND pol.organization_id=b.org_id))
          AND b.set_of_books_id IN (SELECT COLUMN_VALUE FROM TABLE(ledgers))
      ) LOOP
        IF NOT seen.EXISTS(b.book_type_code) THEN
          seen(b.book_type_code):=TRUE; PIPE ROW(b.book_type_code);
        END IF;
      END LOOP;
    END LOOP;
    RETURN;
  END;



 FUNCTION ledger_row_allowed(p_ledger NUMBER,p_coa NUMBER) RETURN NUMBER IS n NUMBER;
 BEGIN
  IF mapped_user IS NULL THEN RETURN 0; END IF;
  SELECT x INTO n FROM (SELECT 1 x
FROM aidp_ebs_map.aidp_ebs_user_map map
JOIN apps.fnd_user usr ON UPPER(usr.user_name) = UPPER(map.ebs_user_name)
JOIN (
    SELECT user_id, responsibility_id, responsibility_application_id,
           security_group_id, start_date, end_date
    FROM apps.fnd_user_resp_groups_direct
    UNION ALL
    SELECT user_id, responsibility_id, responsibility_application_id,
           security_group_id, start_date, end_date
    FROM apps.fnd_user_resp_groups_indirect
) ar ON ar.user_id = usr.user_id
JOIN apps.fnd_responsibility resp
  ON resp.responsibility_id = ar.responsibility_id
 AND resp.application_id = ar.responsibility_application_id
JOIN apps.gl_access_sets aset
  ON aset.access_set_id = CASE
       WHEN REGEXP_LIKE(apps.fnd_profile.value_specific('GL_ACCESS_SET_ID', usr.user_id, ar.responsibility_id, ar.responsibility_application_id), '^[0-9]+$')
       THEN TO_NUMBER(apps.fnd_profile.value_specific('GL_ACCESS_SET_ID', usr.user_id, ar.responsibility_id, ar.responsibility_application_id)) END
JOIN apps.gl_access_set_assignments grant_row
  ON grant_row.access_set_id = aset.access_set_id
WHERE UPPER(map.client_identifier) =
      UPPER(SYS_CONTEXT('USERENV', 'CLIENT_IDENTIFIER'))
  AND map.active_flag = 'Y'
  AND 1 = (
      SELECT COUNT(*) FROM aidp_ebs_map.aidp_ebs_user_map map_check
      WHERE UPPER(map_check.client_identifier) =
            UPPER(SYS_CONTEXT('USERENV', 'CLIENT_IDENTIFIER'))
        AND map_check.active_flag = 'Y'
  )
  AND ar.responsibility_application_id = 101
  AND NVL(ar.security_group_id, 0) = 0
  AND (usr.start_date IS NULL OR usr.start_date <= SYSDATE)
  AND (usr.end_date IS NULL OR usr.end_date >= SYSDATE)
  AND (ar.start_date IS NULL OR ar.start_date <= SYSDATE)
  AND (ar.end_date IS NULL OR ar.end_date >= SYSDATE)
  AND (resp.start_date IS NULL OR resp.start_date <= SYSDATE)
  AND (resp.end_date IS NULL OR resp.end_date >= SYSDATE)
  AND aset.enabled_flag = 'Y'
  AND aset.chart_of_accounts_id = p_coa
  AND grant_row.access_privilege_code IN ('R', 'B')
  AND (grant_row.start_date IS NULL OR grant_row.start_date <= SYSDATE)
  AND (grant_row.end_date IS NULL OR grant_row.end_date >= SYSDATE)

 AND grant_row.ledger_id=p_ledger AND aset.security_segment_code IN ('F','B','M') AND ROWNUM=1);
  RETURN 1;
 EXCEPTION WHEN NO_DATA_FOUND THEN RETURN 0;
 END;
 FUNCTION account_row_allowed(p_coa NUMBER,p_s1 VARCHAR2,p_s2 VARCHAR2,p_s3 VARCHAR2,p_s4 VARCHAR2,p_s5 VARCHAR2,p_s6 VARCHAR2,p_s7 VARCHAR2,p_s8 VARCHAR2,p_s9 VARCHAR2,p_s10 VARCHAR2,p_s11 VARCHAR2,p_s12 VARCHAR2,p_s13 VARCHAR2,p_s14 VARCHAR2,p_s15 VARCHAR2,p_s16 VARCHAR2,p_s17 VARCHAR2,p_s18 VARCHAR2,p_s19 VARCHAR2,p_s20 VARCHAR2,p_s21 VARCHAR2,p_s22 VARCHAR2,p_s23 VARCHAR2,p_s24 VARCHAR2,p_s25 VARCHAR2,p_s26 VARCHAR2,p_s27 VARCHAR2,p_s28 VARCHAR2,p_s29 VARCHAR2,p_s30 VARCHAR2) RETURN NUMBER IS n NUMBER;
 BEGIN
  IF mapped_user IS NULL THEN RETURN 0; END IF;
  SELECT x INTO n FROM (SELECT 1 x
FROM aidp_ebs_map.aidp_ebs_user_map map
JOIN apps.fnd_user usr ON UPPER(usr.user_name) = UPPER(map.ebs_user_name)
JOIN (
    SELECT user_id, responsibility_id, responsibility_application_id,
           security_group_id, start_date, end_date
    FROM apps.fnd_user_resp_groups_direct
    UNION ALL
    SELECT user_id, responsibility_id, responsibility_application_id,
           security_group_id, start_date, end_date
    FROM apps.fnd_user_resp_groups_indirect
) ar ON ar.user_id = usr.user_id
JOIN apps.fnd_responsibility resp
  ON resp.responsibility_id = ar.responsibility_id
 AND resp.application_id = ar.responsibility_application_id
JOIN apps.gl_access_sets aset
  ON aset.access_set_id = CASE
       WHEN REGEXP_LIKE(apps.fnd_profile.value_specific('GL_ACCESS_SET_ID', usr.user_id, ar.responsibility_id, ar.responsibility_application_id), '^[0-9]+$')
       THEN TO_NUMBER(apps.fnd_profile.value_specific('GL_ACCESS_SET_ID', usr.user_id, ar.responsibility_id, ar.responsibility_application_id)) END
JOIN apps.gl_access_set_assignments grant_row
  ON grant_row.access_set_id = aset.access_set_id
JOIN apps.gl_ledgers gl ON gl.ledger_id = grant_row.ledger_id
JOIN (SELECT p_coa chart_of_accounts_id,p_s1 segment1,p_s2 segment2,p_s3 segment3,p_s4 segment4,p_s5 segment5,p_s6 segment6,p_s7 segment7,p_s8 segment8,p_s9 segment9,p_s10 segment10,p_s11 segment11,p_s12 segment12,p_s13 segment13,p_s14 segment14,p_s15 segment15,p_s16 segment16,p_s17 segment17,p_s18 segment18,p_s19 segment19,p_s20 segment20,p_s21 segment21,p_s22 segment22,p_s23 segment23,p_s24 segment24,p_s25 segment25,p_s26 segment26,p_s27 segment27,p_s28 segment28,p_s29 segment29,p_s30 segment30 FROM dual) gcc
  ON gcc.chart_of_accounts_id = gl.chart_of_accounts_id
WHERE UPPER(map.client_identifier) =
      UPPER(SYS_CONTEXT('USERENV', 'CLIENT_IDENTIFIER'))
  AND map.active_flag = 'Y'
  AND 1 = (
      SELECT COUNT(*) FROM aidp_ebs_map.aidp_ebs_user_map map_check
      WHERE UPPER(map_check.client_identifier) =
            UPPER(SYS_CONTEXT('USERENV', 'CLIENT_IDENTIFIER'))
        AND map_check.active_flag = 'Y'
  )
  AND ar.responsibility_application_id = 101
  AND NVL(ar.security_group_id, 0) = 0
  AND (usr.start_date IS NULL OR usr.start_date <= SYSDATE)
  AND (usr.end_date IS NULL OR usr.end_date >= SYSDATE)
  AND (ar.start_date IS NULL OR ar.start_date <= SYSDATE)
  AND (ar.end_date IS NULL OR ar.end_date >= SYSDATE)
  AND (resp.start_date IS NULL OR resp.start_date <= SYSDATE)
  AND (resp.end_date IS NULL OR resp.end_date >= SYSDATE)
  AND aset.enabled_flag = 'Y'
  AND aset.chart_of_accounts_id = gl.chart_of_accounts_id
  AND grant_row.access_privilege_code IN ('R', 'B')
  AND (grant_row.start_date IS NULL OR grant_row.start_date <= SYSDATE)
  AND (grant_row.end_date IS NULL OR grant_row.end_date >= SYSDATE)
  AND (
      aset.security_segment_code = 'F'
      OR (aset.security_segment_code = 'B' AND grant_row.segment_value =
          CASE gl.bal_seg_column_name
                  WHEN 'SEGMENT1' THEN gcc.segment1
                  WHEN 'SEGMENT2' THEN gcc.segment2
                  WHEN 'SEGMENT3' THEN gcc.segment3
                  WHEN 'SEGMENT4' THEN gcc.segment4
                  WHEN 'SEGMENT5' THEN gcc.segment5
                  WHEN 'SEGMENT6' THEN gcc.segment6
                  WHEN 'SEGMENT7' THEN gcc.segment7
                  WHEN 'SEGMENT8' THEN gcc.segment8
                  WHEN 'SEGMENT9' THEN gcc.segment9
                  WHEN 'SEGMENT10' THEN gcc.segment10
                  WHEN 'SEGMENT11' THEN gcc.segment11
                  WHEN 'SEGMENT12' THEN gcc.segment12
                  WHEN 'SEGMENT13' THEN gcc.segment13
                  WHEN 'SEGMENT14' THEN gcc.segment14
                  WHEN 'SEGMENT15' THEN gcc.segment15
                  WHEN 'SEGMENT16' THEN gcc.segment16
                  WHEN 'SEGMENT17' THEN gcc.segment17
                  WHEN 'SEGMENT18' THEN gcc.segment18
                  WHEN 'SEGMENT19' THEN gcc.segment19
                  WHEN 'SEGMENT20' THEN gcc.segment20
                  WHEN 'SEGMENT21' THEN gcc.segment21
                  WHEN 'SEGMENT22' THEN gcc.segment22
                  WHEN 'SEGMENT23' THEN gcc.segment23
                  WHEN 'SEGMENT24' THEN gcc.segment24
                  WHEN 'SEGMENT25' THEN gcc.segment25
                  WHEN 'SEGMENT26' THEN gcc.segment26
                  WHEN 'SEGMENT27' THEN gcc.segment27
                  WHEN 'SEGMENT28' THEN gcc.segment28
                  WHEN 'SEGMENT29' THEN gcc.segment29
                  WHEN 'SEGMENT30' THEN gcc.segment30
                  ELSE NULL END)
      OR (aset.security_segment_code = 'M' AND grant_row.segment_value =
          CASE gl.mgt_seg_column_name
                  WHEN 'SEGMENT1' THEN gcc.segment1
                  WHEN 'SEGMENT2' THEN gcc.segment2
                  WHEN 'SEGMENT3' THEN gcc.segment3
                  WHEN 'SEGMENT4' THEN gcc.segment4
                  WHEN 'SEGMENT5' THEN gcc.segment5
                  WHEN 'SEGMENT6' THEN gcc.segment6
                  WHEN 'SEGMENT7' THEN gcc.segment7
                  WHEN 'SEGMENT8' THEN gcc.segment8
                  WHEN 'SEGMENT9' THEN gcc.segment9
                  WHEN 'SEGMENT10' THEN gcc.segment10
                  WHEN 'SEGMENT11' THEN gcc.segment11
                  WHEN 'SEGMENT12' THEN gcc.segment12
                  WHEN 'SEGMENT13' THEN gcc.segment13
                  WHEN 'SEGMENT14' THEN gcc.segment14
                  WHEN 'SEGMENT15' THEN gcc.segment15
                  WHEN 'SEGMENT16' THEN gcc.segment16
                  WHEN 'SEGMENT17' THEN gcc.segment17
                  WHEN 'SEGMENT18' THEN gcc.segment18
                  WHEN 'SEGMENT19' THEN gcc.segment19
                  WHEN 'SEGMENT20' THEN gcc.segment20
                  WHEN 'SEGMENT21' THEN gcc.segment21
                  WHEN 'SEGMENT22' THEN gcc.segment22
                  WHEN 'SEGMENT23' THEN gcc.segment23
                  WHEN 'SEGMENT24' THEN gcc.segment24
                  WHEN 'SEGMENT25' THEN gcc.segment25
                  WHEN 'SEGMENT26' THEN gcc.segment26
                  WHEN 'SEGMENT27' THEN gcc.segment27
                  WHEN 'SEGMENT28' THEN gcc.segment28
                  WHEN 'SEGMENT29' THEN gcc.segment29
                  WHEN 'SEGMENT30' THEN gcc.segment30
                  ELSE NULL END)
  )
  AND NOT EXISTS (
      SELECT 1
      FROM apps.fnd_id_flex_segments fs
      LEFT JOIN apps.fnd_flex_value_sets vs
        ON vs.flex_value_set_id = fs.flex_value_set_id
      WHERE fs.application_id = 101 AND fs.id_flex_code = 'GL#'
        AND fs.id_flex_num = gl.chart_of_accounts_id
        AND fs.enabled_flag = 'Y'
        AND NVL(fs.security_enabled_flag, '?') <> 'N'
        AND NVL(vs.security_enabled_flag, '?') <> 'N'
        AND (
            NVL(fs.security_enabled_flag, '?') <> 'Y'
            OR NVL(vs.security_enabled_flag, '?') <> 'Y'
            OR NVL(vs.validation_type, '?') <> 'I'
            OR NVL(vs.format_type, '?') <> 'C'
            OR CASE fs.application_column_name
                  WHEN 'SEGMENT1' THEN gcc.segment1
                  WHEN 'SEGMENT2' THEN gcc.segment2
                  WHEN 'SEGMENT3' THEN gcc.segment3
                  WHEN 'SEGMENT4' THEN gcc.segment4
                  WHEN 'SEGMENT5' THEN gcc.segment5
                  WHEN 'SEGMENT6' THEN gcc.segment6
                  WHEN 'SEGMENT7' THEN gcc.segment7
                  WHEN 'SEGMENT8' THEN gcc.segment8
                  WHEN 'SEGMENT9' THEN gcc.segment9
                  WHEN 'SEGMENT10' THEN gcc.segment10
                  WHEN 'SEGMENT11' THEN gcc.segment11
                  WHEN 'SEGMENT12' THEN gcc.segment12
                  WHEN 'SEGMENT13' THEN gcc.segment13
                  WHEN 'SEGMENT14' THEN gcc.segment14
                  WHEN 'SEGMENT15' THEN gcc.segment15
                  WHEN 'SEGMENT16' THEN gcc.segment16
                  WHEN 'SEGMENT17' THEN gcc.segment17
                  WHEN 'SEGMENT18' THEN gcc.segment18
                  WHEN 'SEGMENT19' THEN gcc.segment19
                  WHEN 'SEGMENT20' THEN gcc.segment20
                  WHEN 'SEGMENT21' THEN gcc.segment21
                  WHEN 'SEGMENT22' THEN gcc.segment22
                  WHEN 'SEGMENT23' THEN gcc.segment23
                  WHEN 'SEGMENT24' THEN gcc.segment24
                  WHEN 'SEGMENT25' THEN gcc.segment25
                  WHEN 'SEGMENT26' THEN gcc.segment26
                  WHEN 'SEGMENT27' THEN gcc.segment27
                  WHEN 'SEGMENT28' THEN gcc.segment28
                  WHEN 'SEGMENT29' THEN gcc.segment29
                  WHEN 'SEGMENT30' THEN gcc.segment30
                  ELSE NULL END IS NULL
            OR EXISTS (
                SELECT 1 FROM apps.fnd_flex_value_rule_usages ru
                WHERE ru.application_id = ar.responsibility_application_id
                  AND ru.responsibility_id = ar.responsibility_id
                  AND NVL(ru.security_group_id, 0) = NVL(ar.security_group_id, 0)
                  AND ru.flex_value_set_id = fs.flex_value_set_id
                  AND (
                      ru.parent_flex_value_low IS NOT NULL
                      OR ru.parent_flex_value_high IS NOT NULL
                      OR NOT EXISTS (
                          SELECT 1 FROM apps.fnd_flex_value_rules rh
                          WHERE rh.flex_value_rule_id = ru.flex_value_rule_id
                            AND rh.flex_value_set_id = ru.flex_value_set_id
                            AND rh.parent_flex_value_low IS NULL
                            AND rh.parent_flex_value_high IS NULL
                      )
                      OR EXISTS (
                          SELECT 1 FROM apps.fnd_flex_value_rule_lines bad
                          WHERE bad.flex_value_rule_id = ru.flex_value_rule_id
                            AND bad.flex_value_set_id = ru.flex_value_set_id
                            AND (NVL(bad.include_exclude_indicator, '?') NOT IN ('I', 'E')
                              OR bad.flex_value_low IS NULL OR bad.flex_value_high IS NULL
                              OR bad.parent_flex_value_low IS NOT NULL
                              OR bad.parent_flex_value_high IS NOT NULL)
                      )
                      OR NOT EXISTS (
                          SELECT 1 FROM apps.fnd_flex_value_rule_lines inc
                          WHERE inc.flex_value_rule_id = ru.flex_value_rule_id
                            AND inc.flex_value_set_id = ru.flex_value_set_id
                            AND inc.include_exclude_indicator = 'I'
                            AND NLSSORT(CASE fs.application_column_name
                  WHEN 'SEGMENT1' THEN gcc.segment1
                  WHEN 'SEGMENT2' THEN gcc.segment2
                  WHEN 'SEGMENT3' THEN gcc.segment3
                  WHEN 'SEGMENT4' THEN gcc.segment4
                  WHEN 'SEGMENT5' THEN gcc.segment5
                  WHEN 'SEGMENT6' THEN gcc.segment6
                  WHEN 'SEGMENT7' THEN gcc.segment7
                  WHEN 'SEGMENT8' THEN gcc.segment8
                  WHEN 'SEGMENT9' THEN gcc.segment9
                  WHEN 'SEGMENT10' THEN gcc.segment10
                  WHEN 'SEGMENT11' THEN gcc.segment11
                  WHEN 'SEGMENT12' THEN gcc.segment12
                  WHEN 'SEGMENT13' THEN gcc.segment13
                  WHEN 'SEGMENT14' THEN gcc.segment14
                  WHEN 'SEGMENT15' THEN gcc.segment15
                  WHEN 'SEGMENT16' THEN gcc.segment16
                  WHEN 'SEGMENT17' THEN gcc.segment17
                  WHEN 'SEGMENT18' THEN gcc.segment18
                  WHEN 'SEGMENT19' THEN gcc.segment19
                  WHEN 'SEGMENT20' THEN gcc.segment20
                  WHEN 'SEGMENT21' THEN gcc.segment21
                  WHEN 'SEGMENT22' THEN gcc.segment22
                  WHEN 'SEGMENT23' THEN gcc.segment23
                  WHEN 'SEGMENT24' THEN gcc.segment24
                  WHEN 'SEGMENT25' THEN gcc.segment25
                  WHEN 'SEGMENT26' THEN gcc.segment26
                  WHEN 'SEGMENT27' THEN gcc.segment27
                  WHEN 'SEGMENT28' THEN gcc.segment28
                  WHEN 'SEGMENT29' THEN gcc.segment29
                  WHEN 'SEGMENT30' THEN gcc.segment30
                  ELSE NULL END, 'NLS_SORT=BINARY')
                                BETWEEN NLSSORT(inc.flex_value_low, 'NLS_SORT=BINARY')
                                    AND NLSSORT(inc.flex_value_high, 'NLS_SORT=BINARY')
                      )
                      OR EXISTS (
                          SELECT 1 FROM apps.fnd_flex_value_rule_lines exc
                          WHERE exc.flex_value_rule_id = ru.flex_value_rule_id
                            AND exc.flex_value_set_id = ru.flex_value_set_id
                            AND exc.include_exclude_indicator = 'E'
                            AND NLSSORT(CASE fs.application_column_name
                  WHEN 'SEGMENT1' THEN gcc.segment1
                  WHEN 'SEGMENT2' THEN gcc.segment2
                  WHEN 'SEGMENT3' THEN gcc.segment3
                  WHEN 'SEGMENT4' THEN gcc.segment4
                  WHEN 'SEGMENT5' THEN gcc.segment5
                  WHEN 'SEGMENT6' THEN gcc.segment6
                  WHEN 'SEGMENT7' THEN gcc.segment7
                  WHEN 'SEGMENT8' THEN gcc.segment8
                  WHEN 'SEGMENT9' THEN gcc.segment9
                  WHEN 'SEGMENT10' THEN gcc.segment10
                  WHEN 'SEGMENT11' THEN gcc.segment11
                  WHEN 'SEGMENT12' THEN gcc.segment12
                  WHEN 'SEGMENT13' THEN gcc.segment13
                  WHEN 'SEGMENT14' THEN gcc.segment14
                  WHEN 'SEGMENT15' THEN gcc.segment15
                  WHEN 'SEGMENT16' THEN gcc.segment16
                  WHEN 'SEGMENT17' THEN gcc.segment17
                  WHEN 'SEGMENT18' THEN gcc.segment18
                  WHEN 'SEGMENT19' THEN gcc.segment19
                  WHEN 'SEGMENT20' THEN gcc.segment20
                  WHEN 'SEGMENT21' THEN gcc.segment21
                  WHEN 'SEGMENT22' THEN gcc.segment22
                  WHEN 'SEGMENT23' THEN gcc.segment23
                  WHEN 'SEGMENT24' THEN gcc.segment24
                  WHEN 'SEGMENT25' THEN gcc.segment25
                  WHEN 'SEGMENT26' THEN gcc.segment26
                  WHEN 'SEGMENT27' THEN gcc.segment27
                  WHEN 'SEGMENT28' THEN gcc.segment28
                  WHEN 'SEGMENT29' THEN gcc.segment29
                  WHEN 'SEGMENT30' THEN gcc.segment30
                  ELSE NULL END, 'NLS_SORT=BINARY')
                                BETWEEN NLSSORT(exc.flex_value_low, 'NLS_SORT=BINARY')
                                    AND NLSSORT(exc.flex_value_high, 'NLS_SORT=BINARY')
                      )
                  )
            )
        )
  )
 AND ROWNUM=1);
  RETURN 1;
 EXCEPTION WHEN NO_DATA_FOUND THEN RETURN 0;
 END;
 FUNCTION book_row_allowed(p_org NUMBER,p_ledger NUMBER) RETURN NUMBER IS
  u NUMBER:=mapped_user; sp NUMBER; n NUMBER;
 BEGIN
  IF u IS NULL OR NOT fa_security_supported(u) THEN RETURN 0; END IF;
  SELECT COUNT(*) INTO n FROM TABLE(apps.ebs_aidp_gl_access.allowed_accounts())
   WHERE ledger_id=p_ledger AND ROWNUM=1;
  IF n=0 THEN RETURN 0; END IF;
  FOR r IN (SELECT DISTINCT d.responsibility_id,d.responsibility_application_id,
           NVL(d.security_group_id,0) security_group_id
    FROM (
      SELECT user_id,responsibility_id,responsibility_application_id,
             security_group_id,start_date,end_date
      FROM apps.fnd_user_resp_groups_direct
      UNION ALL
      SELECT user_id,responsibility_id,responsibility_application_id,
             security_group_id,start_date,end_date
      FROM apps.fnd_user_resp_groups_indirect
    ) d JOIN apps.fnd_responsibility r
      ON r.responsibility_id=d.responsibility_id
     AND r.application_id=d.responsibility_application_id
    WHERE d.user_id=u AND d.responsibility_application_id=140
      AND (d.start_date IS NULL OR d.start_date<=SYSDATE)
      AND (d.end_date IS NULL OR d.end_date>=SYSDATE)
      AND (r.start_date IS NULL OR r.start_date<=SYSDATE)
      AND (r.end_date IS NULL OR r.end_date>=SYSDATE)) LOOP
   sp:=numeric_profile(apps.fnd_profile.value_specific('FA_SECURITY_PROFILE_ID',u,r.responsibility_id,r.responsibility_application_id));
   IF sp IS NULL OR p_org IS NULL THEN RETURN 1; END IF;
   SELECT COUNT(*) INTO n FROM apps.per_organization_list
    WHERE security_profile_id=sp AND organization_id=p_org;
   IF n>0 THEN RETURN 1; END IF;
  END LOOP;
  RETURN 0;
 END;
 FUNCTION ou_row_allowed(p_org NUMBER,p_bg NUMBER,p_application NUMBER) RETURN NUMBER IS
  u NUMBER:=mapped_user; sp NUMBER; org NUMBER; bg NUMBER; view_all VARCHAR2(1); n NUMBER;
 BEGIN
  IF u IS NULL OR NOT ou_module_supported(p_application) THEN RETURN 0; END IF;
  SELECT COUNT(*) INTO n FROM apps.hr_organization_information c
   JOIN apps.hr_organization_information i ON i.organization_id=c.organization_id
   WHERE c.organization_id=p_org AND c.org_information_context='CLASS'
   AND c.org_information1='OPERATING_UNIT' AND c.org_information2='Y'
   AND i.org_information_context='Operating Unit Information' AND i.org_information6 IS NULL;
  IF n=0 THEN RETURN 0; END IF;
  FOR r IN (SELECT DISTINCT d.responsibility_id,d.responsibility_application_id,
           NVL(d.security_group_id,0) security_group_id
    FROM (
      SELECT user_id,responsibility_id,responsibility_application_id,
             security_group_id,start_date,end_date
      FROM apps.fnd_user_resp_groups_direct
      UNION ALL
      SELECT user_id,responsibility_id,responsibility_application_id,
             security_group_id,start_date,end_date
      FROM apps.fnd_user_resp_groups_indirect
    ) d JOIN apps.fnd_responsibility r
      ON r.responsibility_id=d.responsibility_id
     AND r.application_id=d.responsibility_application_id
    WHERE d.user_id=u AND d.responsibility_application_id=p_application
      AND (d.start_date IS NULL OR d.start_date<=SYSDATE)
      AND (d.end_date IS NULL OR d.end_date>=SYSDATE)
      AND (r.start_date IS NULL OR r.start_date<=SYSDATE)
      AND (r.end_date IS NULL OR r.end_date>=SYSDATE)) LOOP
   IF r.security_group_id<>0 THEN RAISE_APPLICATION_ERROR(-20042,'Unverified security group; access denied.'); END IF;
   sp:=numeric_profile(apps.fnd_profile.value_specific('XLA_MO_SECURITY_PROFILE_LEVEL',u,r.responsibility_id,r.responsibility_application_id));
   IF sp IS NOT NULL THEN
    SELECT business_group_id,view_all_organizations_flag INTO bg,view_all
     FROM apps.per_security_profiles WHERE security_profile_id=sp;
    IF view_all='Y' AND (bg IS NULL OR bg=p_bg) THEN RETURN 1; END IF;
    IF NVL(view_all,'N')<>'Y' THEN
     SELECT COUNT(*) INTO n FROM apps.per_organization_list WHERE security_profile_id=sp AND organization_id=p_org;
     IF n>0 THEN RETURN 1; END IF;
    END IF;
   ELSE
    org:=numeric_profile(apps.fnd_profile.value_specific('ORG_ID',u,r.responsibility_id,r.responsibility_application_id));
    IF org=p_org THEN RETURN 1; END IF;
   END IF;
  END LOOP;
  RETURN 0;
 END;


 FUNCTION inventory_org_allowed(p_org NUMBER) RETURN NUMBER IS
  u NUMBER:=mapped_user; n NUMBER;
 BEGIN
  IF u IS NULL OR p_org IS NULL THEN RETURN 0; END IF;
  -- Preserve the inspected CCV3 direct-responsibility ORG_ACCESS contract.
  -- No pooled-session identity or permission cache is used.
  SELECT COUNT(*) INTO n
  FROM apps.fnd_user_resp_groups_direct d
  JOIN apps.fnd_responsibility r
    ON r.responsibility_id=d.responsibility_id
   AND r.application_id=d.responsibility_application_id
  JOIN apps.org_access oa
    ON oa.responsibility_id=d.responsibility_id
   AND oa.resp_application_id=d.responsibility_application_id
  WHERE d.user_id=u AND oa.organization_id=p_org
    AND (d.start_date IS NULL OR d.start_date<=SYSDATE)
    AND (d.end_date IS NULL OR d.end_date>=SYSDATE)
    AND (r.start_date IS NULL OR r.start_date<=SYSDATE)
    AND (r.end_date IS NULL OR r.end_date>=SYSDATE)
    AND (oa.disable_date IS NULL OR oa.disable_date>SYSDATE)
    AND ROWNUM=1;
  IF n=1 THEN RETURN 1; END IF;
  RETURN 0;
 END;

 FUNCTION shared_ou_row_allowed(p_org NUMBER,p_bg NUMBER) RETURN NUMBER IS
 BEGIN
  IF mapped_user IS NULL OR p_org IS NULL THEN RETURN 0; END IF;
  IF ou_row_allowed(p_org,p_bg,201)=1 THEN RETURN 1; END IF;
  FOR a IN (SELECT application_id FROM apps.xla_subledgers
             WHERE UPPER(TRIM(security_function_name)) IN
              ('XLA_SECURITY_POLICY_PKG.MO_POLICY','CST_XLA_PVT.MO_POLICY')) LOOP
   IF ou_row_allowed(p_org,p_bg,a.application_id)=1 THEN RETURN 1; END IF;
  END LOOP;
  RETURN 0;
 END;
 FUNCTION shared_entity_allowed(p_application NUMBER,p_security1 NUMBER,p_security2 NUMBER)
 RETURN NUMBER IS field_number NUMBER; org NUMBER; bg NUMBER;
 BEGIN
  -- Finance-specific source/book checks remain authoritative for these modules.
  IF p_application IN (140,200,222) THEN RETURN 0; END IF;
  IF mapped_user IS NULL THEN RETURN 0; END IF;
  field_number:=module_ou_field(p_application);
  IF field_number=1 THEN org:=p_security1;
  ELSIF field_number=2 THEN org:=p_security2;
  ELSE RETURN 0; END IF;
  -- Missing scope is not proof of access. Never copy the native null bypass.
  IF org IS NULL THEN RETURN 0; END IF;
  SELECT business_group_id INTO bg FROM apps.hr_all_organization_units
   WHERE organization_id=org;
  RETURN ou_row_allowed(org,bg,p_application);
 EXCEPTION WHEN NO_DATA_FOUND THEN RETURN 0;
 END;
 FUNCTION view_guard(p_schema VARCHAR2,p_object VARCHAR2) RETURN VARCHAR2 IS
 BEGIN
  IF p_schema<>'APPS' OR p_object NOT IN ('AIDP_ARC_V01','AIDP_ARC_V02','AIDP_ARC_V03','AIDP_ARC_V04','AIDP_ARC_V05','AIDP_ARC_V06','AIDP_ARC_V07','AIDP_ARC_V08','AIDP_ARC_V09','AIDP_ARC_V10','AIDP_ARC_V11','AIDP_ARC_V12','AIDP_ARC_V13','AIDP_ARC_V14','AIDP_ARC_V15','AIDP_ARC_V16','AIDP_ARC_V17','AIDP_ARC_V18','AIDP_ARC_V19','AIDP_ARC_V20','AIDP_ARC_V21','AIDP_ARC_V22','AIDP_ARC_V23','AIDP_ARC_V24','AIDP_ARC_V25','AIDP_ARC_V26','AIDP_ARC_V27','AIDP_ARC_V28','AIDP_ARC_V29','AIDP_ARC_V30','AIDP_ARC_V31','AIDP_ARC_V32','AIDP_ARC_V33','AIDP_ARC_V34','AIDP_ARC_V35','AIDP_ARC_V36','AIDP_ARC_V37','AIDP_ARC_V38','AIDP_ARC_V39','AIDP_ARC_V40','AIDP_ARC_V41','AIDP_ARC_V42','AIDP_ARC_V43','AIDP_ARC_V44','AIDP_ARC_V45','AIDP_ARC_V46') THEN RETURN '1=2'; END IF;
  IF SYS_CONTEXT('USERENV','SESSION_USER')<>'READ_APP_SECURE' OR mapped_user IS NULL THEN RETURN '1=2'; END IF;
  RETURN '1=1';
 END;
END AIDP_ARC_SEC_PKG;
/

CREATE FUNCTION APPS.AIDP_ARC_LEDGER_KEYS RETURN SYS.ODCIVARCHAR2LIST AUTHID DEFINER PIPELINED IS
BEGIN
 IF APPS.AIDP_ARC_SEC_PKG.MAPPED_USER IS NULL THEN RETURN; END IF;
 FOR r IN (SELECT DISTINCT grant_row.ledger_id, aset.chart_of_accounts_id
FROM aidp_ebs_map.aidp_ebs_user_map map
JOIN apps.fnd_user usr ON UPPER(usr.user_name) = UPPER(map.ebs_user_name)
JOIN (
    SELECT user_id, responsibility_id, responsibility_application_id,
           security_group_id, start_date, end_date
    FROM apps.fnd_user_resp_groups_direct
    UNION ALL
    SELECT user_id, responsibility_id, responsibility_application_id,
           security_group_id, start_date, end_date
    FROM apps.fnd_user_resp_groups_indirect
) ar ON ar.user_id = usr.user_id
JOIN apps.fnd_responsibility resp
  ON resp.responsibility_id = ar.responsibility_id
 AND resp.application_id = ar.responsibility_application_id
JOIN apps.gl_access_sets aset
  ON aset.access_set_id = CASE
       WHEN REGEXP_LIKE(apps.fnd_profile.value_specific('GL_ACCESS_SET_ID', usr.user_id, ar.responsibility_id, ar.responsibility_application_id), '^[0-9]+$')
       THEN TO_NUMBER(apps.fnd_profile.value_specific('GL_ACCESS_SET_ID', usr.user_id, ar.responsibility_id, ar.responsibility_application_id)) END
JOIN apps.gl_access_set_assignments grant_row
  ON grant_row.access_set_id = aset.access_set_id
WHERE UPPER(map.client_identifier) =
      UPPER(SYS_CONTEXT('USERENV', 'CLIENT_IDENTIFIER'))
  AND map.active_flag = 'Y'
  AND 1 = (
      SELECT COUNT(*) FROM aidp_ebs_map.aidp_ebs_user_map map_check
      WHERE UPPER(map_check.client_identifier) =
            UPPER(SYS_CONTEXT('USERENV', 'CLIENT_IDENTIFIER'))
        AND map_check.active_flag = 'Y'
  )
  AND ar.responsibility_application_id = 101
  AND NVL(ar.security_group_id, 0) = 0
  AND (usr.start_date IS NULL OR usr.start_date <= SYSDATE)
  AND (usr.end_date IS NULL OR usr.end_date >= SYSDATE)
  AND (ar.start_date IS NULL OR ar.start_date <= SYSDATE)
  AND (ar.end_date IS NULL OR ar.end_date >= SYSDATE)
  AND (resp.start_date IS NULL OR resp.start_date <= SYSDATE)
  AND (resp.end_date IS NULL OR resp.end_date >= SYSDATE)
  AND aset.enabled_flag = 'Y'

  AND grant_row.access_privilege_code IN ('R', 'B')
  AND (grant_row.start_date IS NULL OR grant_row.start_date <= SYSDATE)
  AND (grant_row.end_date IS NULL OR grant_row.end_date >= SYSDATE)

 AND aset.security_segment_code IN ('F','B','M')) LOOP
  PIPE ROW(TO_CHAR(r.ledger_id,'TM9')||':'||TO_CHAR(r.chart_of_accounts_id,'TM9'));
 END LOOP;
 RETURN;
END;
/

CREATE FUNCTION APPS.AIDP_ARC_LEDGER_VISIBLE(p_ledger NUMBER) RETURN NUMBER AUTHID DEFINER IS n NUMBER; BEGIN
IF SYS_CONTEXT('USERENV','SESSION_USER')<>'READ_APP_SECURE' OR APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() IS NULL OR p_ledger IS NULL THEN RETURN 0; END IF;
SELECT COUNT(*) INTO n FROM (SELECT grant_row.ledger_id, gcc.code_combination_id
FROM aidp_ebs_map.aidp_ebs_user_map map
JOIN apps.fnd_user usr ON UPPER(usr.user_name) = UPPER(map.ebs_user_name)
JOIN (
    SELECT user_id, responsibility_id, responsibility_application_id,
           security_group_id, start_date, end_date
    FROM apps.fnd_user_resp_groups_direct
    UNION ALL
    SELECT user_id, responsibility_id, responsibility_application_id,
           security_group_id, start_date, end_date
    FROM apps.fnd_user_resp_groups_indirect
) ar ON ar.user_id = usr.user_id
JOIN apps.fnd_responsibility resp
  ON resp.responsibility_id = ar.responsibility_id
 AND resp.application_id = ar.responsibility_application_id
JOIN apps.gl_access_sets aset
  ON aset.access_set_id = CASE
       WHEN REGEXP_LIKE(apps.fnd_profile.value_specific('GL_ACCESS_SET_ID', usr.user_id, ar.responsibility_id, ar.responsibility_application_id), '^[0-9]+$')
       THEN TO_NUMBER(apps.fnd_profile.value_specific('GL_ACCESS_SET_ID', usr.user_id, ar.responsibility_id, ar.responsibility_application_id)) END
JOIN apps.gl_access_set_assignments grant_row
  ON grant_row.access_set_id = aset.access_set_id
JOIN apps.gl_ledgers gl ON gl.ledger_id = grant_row.ledger_id
JOIN apps.gl_code_combinations gcc
  ON gcc.chart_of_accounts_id = gl.chart_of_accounts_id
WHERE UPPER(map.client_identifier) =
      UPPER(SYS_CONTEXT('USERENV', 'CLIENT_IDENTIFIER'))
  AND map.active_flag = 'Y'
  AND 1 = (
      SELECT COUNT(*) FROM aidp_ebs_map.aidp_ebs_user_map map_check
      WHERE UPPER(map_check.client_identifier) =
            UPPER(SYS_CONTEXT('USERENV', 'CLIENT_IDENTIFIER'))
        AND map_check.active_flag = 'Y'
  )
  AND ar.responsibility_application_id = 101
  AND NVL(ar.security_group_id, 0) = 0
  AND (usr.start_date IS NULL OR usr.start_date <= SYSDATE)
  AND (usr.end_date IS NULL OR usr.end_date >= SYSDATE)
  AND (ar.start_date IS NULL OR ar.start_date <= SYSDATE)
  AND (ar.end_date IS NULL OR ar.end_date >= SYSDATE)
  AND (resp.start_date IS NULL OR resp.start_date <= SYSDATE)
  AND (resp.end_date IS NULL OR resp.end_date >= SYSDATE)
  AND aset.enabled_flag = 'Y'
  AND aset.chart_of_accounts_id = gl.chart_of_accounts_id
  AND grant_row.access_privilege_code IN ('R', 'B')
  AND (grant_row.start_date IS NULL OR grant_row.start_date <= SYSDATE)
  AND (grant_row.end_date IS NULL OR grant_row.end_date >= SYSDATE)
  AND (
      aset.security_segment_code = 'F'
      OR (aset.security_segment_code = 'B' AND grant_row.segment_value =
          CASE gl.bal_seg_column_name
                  WHEN 'SEGMENT1' THEN gcc.segment1
                  WHEN 'SEGMENT2' THEN gcc.segment2
                  WHEN 'SEGMENT3' THEN gcc.segment3
                  WHEN 'SEGMENT4' THEN gcc.segment4
                  WHEN 'SEGMENT5' THEN gcc.segment5
                  WHEN 'SEGMENT6' THEN gcc.segment6
                  WHEN 'SEGMENT7' THEN gcc.segment7
                  WHEN 'SEGMENT8' THEN gcc.segment8
                  WHEN 'SEGMENT9' THEN gcc.segment9
                  WHEN 'SEGMENT10' THEN gcc.segment10
                  WHEN 'SEGMENT11' THEN gcc.segment11
                  WHEN 'SEGMENT12' THEN gcc.segment12
                  WHEN 'SEGMENT13' THEN gcc.segment13
                  WHEN 'SEGMENT14' THEN gcc.segment14
                  WHEN 'SEGMENT15' THEN gcc.segment15
                  WHEN 'SEGMENT16' THEN gcc.segment16
                  WHEN 'SEGMENT17' THEN gcc.segment17
                  WHEN 'SEGMENT18' THEN gcc.segment18
                  WHEN 'SEGMENT19' THEN gcc.segment19
                  WHEN 'SEGMENT20' THEN gcc.segment20
                  WHEN 'SEGMENT21' THEN gcc.segment21
                  WHEN 'SEGMENT22' THEN gcc.segment22
                  WHEN 'SEGMENT23' THEN gcc.segment23
                  WHEN 'SEGMENT24' THEN gcc.segment24
                  WHEN 'SEGMENT25' THEN gcc.segment25
                  WHEN 'SEGMENT26' THEN gcc.segment26
                  WHEN 'SEGMENT27' THEN gcc.segment27
                  WHEN 'SEGMENT28' THEN gcc.segment28
                  WHEN 'SEGMENT29' THEN gcc.segment29
                  WHEN 'SEGMENT30' THEN gcc.segment30
                  ELSE NULL END)
      OR (aset.security_segment_code = 'M' AND grant_row.segment_value =
          CASE gl.mgt_seg_column_name
                  WHEN 'SEGMENT1' THEN gcc.segment1
                  WHEN 'SEGMENT2' THEN gcc.segment2
                  WHEN 'SEGMENT3' THEN gcc.segment3
                  WHEN 'SEGMENT4' THEN gcc.segment4
                  WHEN 'SEGMENT5' THEN gcc.segment5
                  WHEN 'SEGMENT6' THEN gcc.segment6
                  WHEN 'SEGMENT7' THEN gcc.segment7
                  WHEN 'SEGMENT8' THEN gcc.segment8
                  WHEN 'SEGMENT9' THEN gcc.segment9
                  WHEN 'SEGMENT10' THEN gcc.segment10
                  WHEN 'SEGMENT11' THEN gcc.segment11
                  WHEN 'SEGMENT12' THEN gcc.segment12
                  WHEN 'SEGMENT13' THEN gcc.segment13
                  WHEN 'SEGMENT14' THEN gcc.segment14
                  WHEN 'SEGMENT15' THEN gcc.segment15
                  WHEN 'SEGMENT16' THEN gcc.segment16
                  WHEN 'SEGMENT17' THEN gcc.segment17
                  WHEN 'SEGMENT18' THEN gcc.segment18
                  WHEN 'SEGMENT19' THEN gcc.segment19
                  WHEN 'SEGMENT20' THEN gcc.segment20
                  WHEN 'SEGMENT21' THEN gcc.segment21
                  WHEN 'SEGMENT22' THEN gcc.segment22
                  WHEN 'SEGMENT23' THEN gcc.segment23
                  WHEN 'SEGMENT24' THEN gcc.segment24
                  WHEN 'SEGMENT25' THEN gcc.segment25
                  WHEN 'SEGMENT26' THEN gcc.segment26
                  WHEN 'SEGMENT27' THEN gcc.segment27
                  WHEN 'SEGMENT28' THEN gcc.segment28
                  WHEN 'SEGMENT29' THEN gcc.segment29
                  WHEN 'SEGMENT30' THEN gcc.segment30
                  ELSE NULL END)
  )
  AND NOT EXISTS (
      SELECT 1
      FROM apps.fnd_id_flex_segments fs
      LEFT JOIN apps.fnd_flex_value_sets vs
        ON vs.flex_value_set_id = fs.flex_value_set_id
      WHERE fs.application_id = 101 AND fs.id_flex_code = 'GL#'
        AND fs.id_flex_num = gl.chart_of_accounts_id
        AND fs.enabled_flag = 'Y'
        AND NVL(fs.security_enabled_flag, '?') <> 'N'
        AND NVL(vs.security_enabled_flag, '?') <> 'N'
        AND (
            NVL(fs.security_enabled_flag, '?') <> 'Y'
            OR NVL(vs.security_enabled_flag, '?') <> 'Y'
            OR NVL(vs.validation_type, '?') <> 'I'
            OR NVL(vs.format_type, '?') <> 'C'
            OR CASE fs.application_column_name
                  WHEN 'SEGMENT1' THEN gcc.segment1
                  WHEN 'SEGMENT2' THEN gcc.segment2
                  WHEN 'SEGMENT3' THEN gcc.segment3
                  WHEN 'SEGMENT4' THEN gcc.segment4
                  WHEN 'SEGMENT5' THEN gcc.segment5
                  WHEN 'SEGMENT6' THEN gcc.segment6
                  WHEN 'SEGMENT7' THEN gcc.segment7
                  WHEN 'SEGMENT8' THEN gcc.segment8
                  WHEN 'SEGMENT9' THEN gcc.segment9
                  WHEN 'SEGMENT10' THEN gcc.segment10
                  WHEN 'SEGMENT11' THEN gcc.segment11
                  WHEN 'SEGMENT12' THEN gcc.segment12
                  WHEN 'SEGMENT13' THEN gcc.segment13
                  WHEN 'SEGMENT14' THEN gcc.segment14
                  WHEN 'SEGMENT15' THEN gcc.segment15
                  WHEN 'SEGMENT16' THEN gcc.segment16
                  WHEN 'SEGMENT17' THEN gcc.segment17
                  WHEN 'SEGMENT18' THEN gcc.segment18
                  WHEN 'SEGMENT19' THEN gcc.segment19
                  WHEN 'SEGMENT20' THEN gcc.segment20
                  WHEN 'SEGMENT21' THEN gcc.segment21
                  WHEN 'SEGMENT22' THEN gcc.segment22
                  WHEN 'SEGMENT23' THEN gcc.segment23
                  WHEN 'SEGMENT24' THEN gcc.segment24
                  WHEN 'SEGMENT25' THEN gcc.segment25
                  WHEN 'SEGMENT26' THEN gcc.segment26
                  WHEN 'SEGMENT27' THEN gcc.segment27
                  WHEN 'SEGMENT28' THEN gcc.segment28
                  WHEN 'SEGMENT29' THEN gcc.segment29
                  WHEN 'SEGMENT30' THEN gcc.segment30
                  ELSE NULL END IS NULL
            OR EXISTS (
                SELECT 1 FROM apps.fnd_flex_value_rule_usages ru
                WHERE ru.application_id = ar.responsibility_application_id
                  AND ru.responsibility_id = ar.responsibility_id
                  AND NVL(ru.security_group_id, 0) = NVL(ar.security_group_id, 0)
                  AND ru.flex_value_set_id = fs.flex_value_set_id
                  AND (
                      ru.parent_flex_value_low IS NOT NULL
                      OR ru.parent_flex_value_high IS NOT NULL
                      OR NOT EXISTS (
                          SELECT 1 FROM apps.fnd_flex_value_rules rh
                          WHERE rh.flex_value_rule_id = ru.flex_value_rule_id
                            AND rh.flex_value_set_id = ru.flex_value_set_id
                            AND rh.parent_flex_value_low IS NULL
                            AND rh.parent_flex_value_high IS NULL
                      )
                      OR EXISTS (
                          SELECT 1 FROM apps.fnd_flex_value_rule_lines bad
                          WHERE bad.flex_value_rule_id = ru.flex_value_rule_id
                            AND bad.flex_value_set_id = ru.flex_value_set_id
                            AND (NVL(bad.include_exclude_indicator, '?') NOT IN ('I', 'E')
                              OR bad.flex_value_low IS NULL OR bad.flex_value_high IS NULL
                              OR bad.parent_flex_value_low IS NOT NULL
                              OR bad.parent_flex_value_high IS NOT NULL)
                      )
                      OR NOT EXISTS (
                          SELECT 1 FROM apps.fnd_flex_value_rule_lines inc
                          WHERE inc.flex_value_rule_id = ru.flex_value_rule_id
                            AND inc.flex_value_set_id = ru.flex_value_set_id
                            AND inc.include_exclude_indicator = 'I'
                            AND NLSSORT(CASE fs.application_column_name
                  WHEN 'SEGMENT1' THEN gcc.segment1
                  WHEN 'SEGMENT2' THEN gcc.segment2
                  WHEN 'SEGMENT3' THEN gcc.segment3
                  WHEN 'SEGMENT4' THEN gcc.segment4
                  WHEN 'SEGMENT5' THEN gcc.segment5
                  WHEN 'SEGMENT6' THEN gcc.segment6
                  WHEN 'SEGMENT7' THEN gcc.segment7
                  WHEN 'SEGMENT8' THEN gcc.segment8
                  WHEN 'SEGMENT9' THEN gcc.segment9
                  WHEN 'SEGMENT10' THEN gcc.segment10
                  WHEN 'SEGMENT11' THEN gcc.segment11
                  WHEN 'SEGMENT12' THEN gcc.segment12
                  WHEN 'SEGMENT13' THEN gcc.segment13
                  WHEN 'SEGMENT14' THEN gcc.segment14
                  WHEN 'SEGMENT15' THEN gcc.segment15
                  WHEN 'SEGMENT16' THEN gcc.segment16
                  WHEN 'SEGMENT17' THEN gcc.segment17
                  WHEN 'SEGMENT18' THEN gcc.segment18
                  WHEN 'SEGMENT19' THEN gcc.segment19
                  WHEN 'SEGMENT20' THEN gcc.segment20
                  WHEN 'SEGMENT21' THEN gcc.segment21
                  WHEN 'SEGMENT22' THEN gcc.segment22
                  WHEN 'SEGMENT23' THEN gcc.segment23
                  WHEN 'SEGMENT24' THEN gcc.segment24
                  WHEN 'SEGMENT25' THEN gcc.segment25
                  WHEN 'SEGMENT26' THEN gcc.segment26
                  WHEN 'SEGMENT27' THEN gcc.segment27
                  WHEN 'SEGMENT28' THEN gcc.segment28
                  WHEN 'SEGMENT29' THEN gcc.segment29
                  WHEN 'SEGMENT30' THEN gcc.segment30
                  ELSE NULL END, 'NLS_SORT=BINARY')
                                BETWEEN NLSSORT(inc.flex_value_low, 'NLS_SORT=BINARY')
                                    AND NLSSORT(inc.flex_value_high, 'NLS_SORT=BINARY')
                      )
                      OR EXISTS (
                          SELECT 1 FROM apps.fnd_flex_value_rule_lines exc
                          WHERE exc.flex_value_rule_id = ru.flex_value_rule_id
                            AND exc.flex_value_set_id = ru.flex_value_set_id
                            AND exc.include_exclude_indicator = 'E'
                            AND NLSSORT(CASE fs.application_column_name
                  WHEN 'SEGMENT1' THEN gcc.segment1
                  WHEN 'SEGMENT2' THEN gcc.segment2
                  WHEN 'SEGMENT3' THEN gcc.segment3
                  WHEN 'SEGMENT4' THEN gcc.segment4
                  WHEN 'SEGMENT5' THEN gcc.segment5
                  WHEN 'SEGMENT6' THEN gcc.segment6
                  WHEN 'SEGMENT7' THEN gcc.segment7
                  WHEN 'SEGMENT8' THEN gcc.segment8
                  WHEN 'SEGMENT9' THEN gcc.segment9
                  WHEN 'SEGMENT10' THEN gcc.segment10
                  WHEN 'SEGMENT11' THEN gcc.segment11
                  WHEN 'SEGMENT12' THEN gcc.segment12
                  WHEN 'SEGMENT13' THEN gcc.segment13
                  WHEN 'SEGMENT14' THEN gcc.segment14
                  WHEN 'SEGMENT15' THEN gcc.segment15
                  WHEN 'SEGMENT16' THEN gcc.segment16
                  WHEN 'SEGMENT17' THEN gcc.segment17
                  WHEN 'SEGMENT18' THEN gcc.segment18
                  WHEN 'SEGMENT19' THEN gcc.segment19
                  WHEN 'SEGMENT20' THEN gcc.segment20
                  WHEN 'SEGMENT21' THEN gcc.segment21
                  WHEN 'SEGMENT22' THEN gcc.segment22
                  WHEN 'SEGMENT23' THEN gcc.segment23
                  WHEN 'SEGMENT24' THEN gcc.segment24
                  WHEN 'SEGMENT25' THEN gcc.segment25
                  WHEN 'SEGMENT26' THEN gcc.segment26
                  WHEN 'SEGMENT27' THEN gcc.segment27
                  WHEN 'SEGMENT28' THEN gcc.segment28
                  WHEN 'SEGMENT29' THEN gcc.segment29
                  WHEN 'SEGMENT30' THEN gcc.segment30
                  ELSE NULL END, 'NLS_SORT=BINARY')
                                BETWEEN NLSSORT(exc.flex_value_low, 'NLS_SORT=BINARY')
                                    AND NLSSORT(exc.flex_value_high, 'NLS_SORT=BINARY')
                      )
                  )
            )
        )
  ) AND grant_row.ledger_id=p_ledger AND ROWNUM=1); RETURN n; END;
/

CREATE FUNCTION APPS.AIDP_ARC_ACCOUNT_KEYS RETURN SYS.ODCINUMBERLIST AUTHID DEFINER PIPELINED IS BEGIN IF SYS_CONTEXT('USERENV','SESSION_USER')<>'READ_APP_SECURE' OR APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() IS NULL THEN RETURN;END IF; FOR r IN (WITH ARC_VALID_RESP AS (
SELECT /*+ MATERIALIZE NO_MERGE */ ar.user_id,ar.responsibility_id,ar.responsibility_application_id,ar.security_group_id,CASE
       WHEN REGEXP_LIKE(apps.fnd_profile.value_specific('GL_ACCESS_SET_ID', usr.user_id, ar.responsibility_id, ar.responsibility_application_id), '^[0-9]+$')
       THEN TO_NUMBER(apps.fnd_profile.value_specific('GL_ACCESS_SET_ID', usr.user_id, ar.responsibility_id, ar.responsibility_application_id)) END AS access_set_id
FROM aidp_ebs_map.aidp_ebs_user_map map
JOIN apps.fnd_user usr ON UPPER(usr.user_name) = UPPER(map.ebs_user_name)
JOIN (
    SELECT user_id, responsibility_id, responsibility_application_id,
           security_group_id, start_date, end_date
    FROM apps.fnd_user_resp_groups_direct
    UNION ALL
    SELECT user_id, responsibility_id, responsibility_application_id,
           security_group_id, start_date, end_date
    FROM apps.fnd_user_resp_groups_indirect
) ar ON ar.user_id = usr.user_id
JOIN apps.fnd_responsibility resp
  ON resp.responsibility_id = ar.responsibility_id
 AND resp.application_id = ar.responsibility_application_id
WHERE UPPER(map.client_identifier) =
      UPPER(SYS_CONTEXT('USERENV', 'CLIENT_IDENTIFIER'))
  AND map.active_flag = 'Y'
  AND 1 = (
      SELECT COUNT(*) FROM aidp_ebs_map.aidp_ebs_user_map map_check
      WHERE UPPER(map_check.client_identifier) =
            UPPER(SYS_CONTEXT('USERENV', 'CLIENT_IDENTIFIER'))
        AND map_check.active_flag = 'Y'
  )
  AND ar.responsibility_application_id = 101
  AND NVL(ar.security_group_id, 0) = 0
  AND (usr.start_date IS NULL OR usr.start_date <= SYSDATE)
  AND (usr.end_date IS NULL OR usr.end_date >= SYSDATE)
  AND (ar.start_date IS NULL OR ar.start_date <= SYSDATE)
  AND (ar.end_date IS NULL OR ar.end_date >= SYSDATE)
  AND (resp.start_date IS NULL OR resp.start_date <= SYSDATE)
  AND (resp.end_date IS NULL OR resp.end_date >= SYSDATE)

)
SELECT grant_row.ledger_id,gcc.code_combination_id
FROM ARC_VALID_RESP ar
JOIN apps.gl_access_sets aset
  ON aset.access_set_id = ar.access_set_id
JOIN apps.gl_access_set_assignments grant_row
  ON grant_row.access_set_id = aset.access_set_id
JOIN apps.gl_ledgers gl ON gl.ledger_id = grant_row.ledger_id
JOIN apps.gl_code_combinations gcc
  ON gcc.chart_of_accounts_id = gl.chart_of_accounts_id
WHERE 1=1
  AND aset.enabled_flag = 'Y'
  AND aset.chart_of_accounts_id = gl.chart_of_accounts_id
  AND grant_row.access_privilege_code IN ('R', 'B')
  AND (grant_row.start_date IS NULL OR grant_row.start_date <= SYSDATE)
  AND (grant_row.end_date IS NULL OR grant_row.end_date >= SYSDATE)
  AND (
      aset.security_segment_code = 'F'
      OR (aset.security_segment_code = 'B' AND grant_row.segment_value =
          CASE gl.bal_seg_column_name
                  WHEN 'SEGMENT1' THEN gcc.segment1
                  WHEN 'SEGMENT2' THEN gcc.segment2
                  WHEN 'SEGMENT3' THEN gcc.segment3
                  WHEN 'SEGMENT4' THEN gcc.segment4
                  WHEN 'SEGMENT5' THEN gcc.segment5
                  WHEN 'SEGMENT6' THEN gcc.segment6
                  WHEN 'SEGMENT7' THEN gcc.segment7
                  WHEN 'SEGMENT8' THEN gcc.segment8
                  WHEN 'SEGMENT9' THEN gcc.segment9
                  WHEN 'SEGMENT10' THEN gcc.segment10
                  WHEN 'SEGMENT11' THEN gcc.segment11
                  WHEN 'SEGMENT12' THEN gcc.segment12
                  WHEN 'SEGMENT13' THEN gcc.segment13
                  WHEN 'SEGMENT14' THEN gcc.segment14
                  WHEN 'SEGMENT15' THEN gcc.segment15
                  WHEN 'SEGMENT16' THEN gcc.segment16
                  WHEN 'SEGMENT17' THEN gcc.segment17
                  WHEN 'SEGMENT18' THEN gcc.segment18
                  WHEN 'SEGMENT19' THEN gcc.segment19
                  WHEN 'SEGMENT20' THEN gcc.segment20
                  WHEN 'SEGMENT21' THEN gcc.segment21
                  WHEN 'SEGMENT22' THEN gcc.segment22
                  WHEN 'SEGMENT23' THEN gcc.segment23
                  WHEN 'SEGMENT24' THEN gcc.segment24
                  WHEN 'SEGMENT25' THEN gcc.segment25
                  WHEN 'SEGMENT26' THEN gcc.segment26
                  WHEN 'SEGMENT27' THEN gcc.segment27
                  WHEN 'SEGMENT28' THEN gcc.segment28
                  WHEN 'SEGMENT29' THEN gcc.segment29
                  WHEN 'SEGMENT30' THEN gcc.segment30
                  ELSE NULL END)
      OR (aset.security_segment_code = 'M' AND grant_row.segment_value =
          CASE gl.mgt_seg_column_name
                  WHEN 'SEGMENT1' THEN gcc.segment1
                  WHEN 'SEGMENT2' THEN gcc.segment2
                  WHEN 'SEGMENT3' THEN gcc.segment3
                  WHEN 'SEGMENT4' THEN gcc.segment4
                  WHEN 'SEGMENT5' THEN gcc.segment5
                  WHEN 'SEGMENT6' THEN gcc.segment6
                  WHEN 'SEGMENT7' THEN gcc.segment7
                  WHEN 'SEGMENT8' THEN gcc.segment8
                  WHEN 'SEGMENT9' THEN gcc.segment9
                  WHEN 'SEGMENT10' THEN gcc.segment10
                  WHEN 'SEGMENT11' THEN gcc.segment11
                  WHEN 'SEGMENT12' THEN gcc.segment12
                  WHEN 'SEGMENT13' THEN gcc.segment13
                  WHEN 'SEGMENT14' THEN gcc.segment14
                  WHEN 'SEGMENT15' THEN gcc.segment15
                  WHEN 'SEGMENT16' THEN gcc.segment16
                  WHEN 'SEGMENT17' THEN gcc.segment17
                  WHEN 'SEGMENT18' THEN gcc.segment18
                  WHEN 'SEGMENT19' THEN gcc.segment19
                  WHEN 'SEGMENT20' THEN gcc.segment20
                  WHEN 'SEGMENT21' THEN gcc.segment21
                  WHEN 'SEGMENT22' THEN gcc.segment22
                  WHEN 'SEGMENT23' THEN gcc.segment23
                  WHEN 'SEGMENT24' THEN gcc.segment24
                  WHEN 'SEGMENT25' THEN gcc.segment25
                  WHEN 'SEGMENT26' THEN gcc.segment26
                  WHEN 'SEGMENT27' THEN gcc.segment27
                  WHEN 'SEGMENT28' THEN gcc.segment28
                  WHEN 'SEGMENT29' THEN gcc.segment29
                  WHEN 'SEGMENT30' THEN gcc.segment30
                  ELSE NULL END)
  )
  AND NOT EXISTS (
      SELECT 1
      FROM apps.fnd_id_flex_segments fs
      LEFT JOIN apps.fnd_flex_value_sets vs
        ON vs.flex_value_set_id = fs.flex_value_set_id
      WHERE fs.application_id = 101 AND fs.id_flex_code = 'GL#'
        AND fs.id_flex_num = gl.chart_of_accounts_id
        AND fs.enabled_flag = 'Y'
        AND NVL(fs.security_enabled_flag, '?') <> 'N'
        AND NVL(vs.security_enabled_flag, '?') <> 'N'
        AND (
            NVL(fs.security_enabled_flag, '?') <> 'Y'
            OR NVL(vs.security_enabled_flag, '?') <> 'Y'
            OR NVL(vs.validation_type, '?') <> 'I'
            OR NVL(vs.format_type, '?') <> 'C'
            OR CASE fs.application_column_name
                  WHEN 'SEGMENT1' THEN gcc.segment1
                  WHEN 'SEGMENT2' THEN gcc.segment2
                  WHEN 'SEGMENT3' THEN gcc.segment3
                  WHEN 'SEGMENT4' THEN gcc.segment4
                  WHEN 'SEGMENT5' THEN gcc.segment5
                  WHEN 'SEGMENT6' THEN gcc.segment6
                  WHEN 'SEGMENT7' THEN gcc.segment7
                  WHEN 'SEGMENT8' THEN gcc.segment8
                  WHEN 'SEGMENT9' THEN gcc.segment9
                  WHEN 'SEGMENT10' THEN gcc.segment10
                  WHEN 'SEGMENT11' THEN gcc.segment11
                  WHEN 'SEGMENT12' THEN gcc.segment12
                  WHEN 'SEGMENT13' THEN gcc.segment13
                  WHEN 'SEGMENT14' THEN gcc.segment14
                  WHEN 'SEGMENT15' THEN gcc.segment15
                  WHEN 'SEGMENT16' THEN gcc.segment16
                  WHEN 'SEGMENT17' THEN gcc.segment17
                  WHEN 'SEGMENT18' THEN gcc.segment18
                  WHEN 'SEGMENT19' THEN gcc.segment19
                  WHEN 'SEGMENT20' THEN gcc.segment20
                  WHEN 'SEGMENT21' THEN gcc.segment21
                  WHEN 'SEGMENT22' THEN gcc.segment22
                  WHEN 'SEGMENT23' THEN gcc.segment23
                  WHEN 'SEGMENT24' THEN gcc.segment24
                  WHEN 'SEGMENT25' THEN gcc.segment25
                  WHEN 'SEGMENT26' THEN gcc.segment26
                  WHEN 'SEGMENT27' THEN gcc.segment27
                  WHEN 'SEGMENT28' THEN gcc.segment28
                  WHEN 'SEGMENT29' THEN gcc.segment29
                  WHEN 'SEGMENT30' THEN gcc.segment30
                  ELSE NULL END IS NULL
            OR EXISTS (
                SELECT 1 FROM apps.fnd_flex_value_rule_usages ru
                WHERE ru.application_id = ar.responsibility_application_id
                  AND ru.responsibility_id = ar.responsibility_id
                  AND NVL(ru.security_group_id, 0) = NVL(ar.security_group_id, 0)
                  AND ru.flex_value_set_id = fs.flex_value_set_id
                  AND (
                      ru.parent_flex_value_low IS NOT NULL
                      OR ru.parent_flex_value_high IS NOT NULL
                      OR NOT EXISTS (
                          SELECT 1 FROM apps.fnd_flex_value_rules rh
                          WHERE rh.flex_value_rule_id = ru.flex_value_rule_id
                            AND rh.flex_value_set_id = ru.flex_value_set_id
                            AND rh.parent_flex_value_low IS NULL
                            AND rh.parent_flex_value_high IS NULL
                      )
                      OR EXISTS (
                          SELECT 1 FROM apps.fnd_flex_value_rule_lines bad
                          WHERE bad.flex_value_rule_id = ru.flex_value_rule_id
                            AND bad.flex_value_set_id = ru.flex_value_set_id
                            AND (NVL(bad.include_exclude_indicator, '?') NOT IN ('I', 'E')
                              OR bad.flex_value_low IS NULL OR bad.flex_value_high IS NULL
                              OR bad.parent_flex_value_low IS NOT NULL
                              OR bad.parent_flex_value_high IS NOT NULL)
                      )
                      OR NOT EXISTS (
                          SELECT 1 FROM apps.fnd_flex_value_rule_lines inc
                          WHERE inc.flex_value_rule_id = ru.flex_value_rule_id
                            AND inc.flex_value_set_id = ru.flex_value_set_id
                            AND inc.include_exclude_indicator = 'I'
                            AND NLSSORT(CASE fs.application_column_name
                  WHEN 'SEGMENT1' THEN gcc.segment1
                  WHEN 'SEGMENT2' THEN gcc.segment2
                  WHEN 'SEGMENT3' THEN gcc.segment3
                  WHEN 'SEGMENT4' THEN gcc.segment4
                  WHEN 'SEGMENT5' THEN gcc.segment5
                  WHEN 'SEGMENT6' THEN gcc.segment6
                  WHEN 'SEGMENT7' THEN gcc.segment7
                  WHEN 'SEGMENT8' THEN gcc.segment8
                  WHEN 'SEGMENT9' THEN gcc.segment9
                  WHEN 'SEGMENT10' THEN gcc.segment10
                  WHEN 'SEGMENT11' THEN gcc.segment11
                  WHEN 'SEGMENT12' THEN gcc.segment12
                  WHEN 'SEGMENT13' THEN gcc.segment13
                  WHEN 'SEGMENT14' THEN gcc.segment14
                  WHEN 'SEGMENT15' THEN gcc.segment15
                  WHEN 'SEGMENT16' THEN gcc.segment16
                  WHEN 'SEGMENT17' THEN gcc.segment17
                  WHEN 'SEGMENT18' THEN gcc.segment18
                  WHEN 'SEGMENT19' THEN gcc.segment19
                  WHEN 'SEGMENT20' THEN gcc.segment20
                  WHEN 'SEGMENT21' THEN gcc.segment21
                  WHEN 'SEGMENT22' THEN gcc.segment22
                  WHEN 'SEGMENT23' THEN gcc.segment23
                  WHEN 'SEGMENT24' THEN gcc.segment24
                  WHEN 'SEGMENT25' THEN gcc.segment25
                  WHEN 'SEGMENT26' THEN gcc.segment26
                  WHEN 'SEGMENT27' THEN gcc.segment27
                  WHEN 'SEGMENT28' THEN gcc.segment28
                  WHEN 'SEGMENT29' THEN gcc.segment29
                  WHEN 'SEGMENT30' THEN gcc.segment30
                  ELSE NULL END, 'NLS_SORT=BINARY')
                                BETWEEN NLSSORT(inc.flex_value_low, 'NLS_SORT=BINARY')
                                    AND NLSSORT(inc.flex_value_high, 'NLS_SORT=BINARY')
                      )
                      OR EXISTS (
                          SELECT 1 FROM apps.fnd_flex_value_rule_lines exc
                          WHERE exc.flex_value_rule_id = ru.flex_value_rule_id
                            AND exc.flex_value_set_id = ru.flex_value_set_id
                            AND exc.include_exclude_indicator = 'E'
                            AND NLSSORT(CASE fs.application_column_name
                  WHEN 'SEGMENT1' THEN gcc.segment1
                  WHEN 'SEGMENT2' THEN gcc.segment2
                  WHEN 'SEGMENT3' THEN gcc.segment3
                  WHEN 'SEGMENT4' THEN gcc.segment4
                  WHEN 'SEGMENT5' THEN gcc.segment5
                  WHEN 'SEGMENT6' THEN gcc.segment6
                  WHEN 'SEGMENT7' THEN gcc.segment7
                  WHEN 'SEGMENT8' THEN gcc.segment8
                  WHEN 'SEGMENT9' THEN gcc.segment9
                  WHEN 'SEGMENT10' THEN gcc.segment10
                  WHEN 'SEGMENT11' THEN gcc.segment11
                  WHEN 'SEGMENT12' THEN gcc.segment12
                  WHEN 'SEGMENT13' THEN gcc.segment13
                  WHEN 'SEGMENT14' THEN gcc.segment14
                  WHEN 'SEGMENT15' THEN gcc.segment15
                  WHEN 'SEGMENT16' THEN gcc.segment16
                  WHEN 'SEGMENT17' THEN gcc.segment17
                  WHEN 'SEGMENT18' THEN gcc.segment18
                  WHEN 'SEGMENT19' THEN gcc.segment19
                  WHEN 'SEGMENT20' THEN gcc.segment20
                  WHEN 'SEGMENT21' THEN gcc.segment21
                  WHEN 'SEGMENT22' THEN gcc.segment22
                  WHEN 'SEGMENT23' THEN gcc.segment23
                  WHEN 'SEGMENT24' THEN gcc.segment24
                  WHEN 'SEGMENT25' THEN gcc.segment25
                  WHEN 'SEGMENT26' THEN gcc.segment26
                  WHEN 'SEGMENT27' THEN gcc.segment27
                  WHEN 'SEGMENT28' THEN gcc.segment28
                  WHEN 'SEGMENT29' THEN gcc.segment29
                  WHEN 'SEGMENT30' THEN gcc.segment30
                  ELSE NULL END, 'NLS_SORT=BINARY')
                                BETWEEN NLSSORT(exc.flex_value_low, 'NLS_SORT=BINARY')
                                    AND NLSSORT(exc.flex_value_high, 'NLS_SORT=BINARY')
                      )
                  )
            )
        )
  )) LOOP PIPE ROW(r.code_combination_id);END LOOP;RETURN;END;
/

CREATE FUNCTION APPS.AIDP_ARC_ACCOUNT_ALLOWED(p_ledger NUMBER,p_account NUMBER) RETURN NUMBER AUTHID DEFINER IS n NUMBER; BEGIN
IF SYS_CONTEXT('USERENV','SESSION_USER')<>'READ_APP_SECURE' OR APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() IS NULL OR p_ledger IS NULL OR p_account IS NULL THEN RETURN 0; END IF;
SELECT COUNT(*) INTO n FROM (SELECT /*+ LEADING(map usr ar resp aset grant_row gl gcc) USE_NL(ar resp aset grant_row gl gcc) */ grant_row.ledger_id, gcc.code_combination_id
FROM aidp_ebs_map.aidp_ebs_user_map map
JOIN apps.fnd_user usr ON UPPER(usr.user_name) = UPPER(map.ebs_user_name)
JOIN (
    SELECT user_id, responsibility_id, responsibility_application_id,
           security_group_id, start_date, end_date
    FROM apps.fnd_user_resp_groups_direct
    UNION ALL
    SELECT user_id, responsibility_id, responsibility_application_id,
           security_group_id, start_date, end_date
    FROM apps.fnd_user_resp_groups_indirect
) ar ON ar.user_id = usr.user_id
JOIN apps.fnd_responsibility resp
  ON resp.responsibility_id = ar.responsibility_id
 AND resp.application_id = ar.responsibility_application_id
JOIN apps.gl_access_sets aset
  ON aset.access_set_id = CASE
       WHEN REGEXP_LIKE(apps.fnd_profile.value_specific('GL_ACCESS_SET_ID', usr.user_id, ar.responsibility_id, ar.responsibility_application_id), '^[0-9]+$')
       THEN TO_NUMBER(apps.fnd_profile.value_specific('GL_ACCESS_SET_ID', usr.user_id, ar.responsibility_id, ar.responsibility_application_id)) END
JOIN apps.gl_access_set_assignments grant_row
  ON grant_row.access_set_id = aset.access_set_id
JOIN apps.gl_ledgers gl ON gl.ledger_id = grant_row.ledger_id
JOIN apps.gl_code_combinations gcc
  ON gcc.chart_of_accounts_id = gl.chart_of_accounts_id
WHERE UPPER(map.client_identifier) =
      UPPER(SYS_CONTEXT('USERENV', 'CLIENT_IDENTIFIER'))
  AND map.active_flag = 'Y'
  AND 1 = (
      SELECT COUNT(*) FROM aidp_ebs_map.aidp_ebs_user_map map_check
      WHERE UPPER(map_check.client_identifier) =
            UPPER(SYS_CONTEXT('USERENV', 'CLIENT_IDENTIFIER'))
        AND map_check.active_flag = 'Y'
  )
  AND ar.responsibility_application_id = 101
  AND NVL(ar.security_group_id, 0) = 0
  AND (usr.start_date IS NULL OR usr.start_date <= SYSDATE)
  AND (usr.end_date IS NULL OR usr.end_date >= SYSDATE)
  AND (ar.start_date IS NULL OR ar.start_date <= SYSDATE)
  AND (ar.end_date IS NULL OR ar.end_date >= SYSDATE)
  AND (resp.start_date IS NULL OR resp.start_date <= SYSDATE)
  AND (resp.end_date IS NULL OR resp.end_date >= SYSDATE)
  AND aset.enabled_flag = 'Y'
  AND aset.chart_of_accounts_id = gl.chart_of_accounts_id
  AND grant_row.access_privilege_code IN ('R', 'B')
  AND (grant_row.start_date IS NULL OR grant_row.start_date <= SYSDATE)
  AND (grant_row.end_date IS NULL OR grant_row.end_date >= SYSDATE)
  AND (
      aset.security_segment_code = 'F'
      OR (aset.security_segment_code = 'B' AND grant_row.segment_value =
          CASE gl.bal_seg_column_name
                  WHEN 'SEGMENT1' THEN gcc.segment1
                  WHEN 'SEGMENT2' THEN gcc.segment2
                  WHEN 'SEGMENT3' THEN gcc.segment3
                  WHEN 'SEGMENT4' THEN gcc.segment4
                  WHEN 'SEGMENT5' THEN gcc.segment5
                  WHEN 'SEGMENT6' THEN gcc.segment6
                  WHEN 'SEGMENT7' THEN gcc.segment7
                  WHEN 'SEGMENT8' THEN gcc.segment8
                  WHEN 'SEGMENT9' THEN gcc.segment9
                  WHEN 'SEGMENT10' THEN gcc.segment10
                  WHEN 'SEGMENT11' THEN gcc.segment11
                  WHEN 'SEGMENT12' THEN gcc.segment12
                  WHEN 'SEGMENT13' THEN gcc.segment13
                  WHEN 'SEGMENT14' THEN gcc.segment14
                  WHEN 'SEGMENT15' THEN gcc.segment15
                  WHEN 'SEGMENT16' THEN gcc.segment16
                  WHEN 'SEGMENT17' THEN gcc.segment17
                  WHEN 'SEGMENT18' THEN gcc.segment18
                  WHEN 'SEGMENT19' THEN gcc.segment19
                  WHEN 'SEGMENT20' THEN gcc.segment20
                  WHEN 'SEGMENT21' THEN gcc.segment21
                  WHEN 'SEGMENT22' THEN gcc.segment22
                  WHEN 'SEGMENT23' THEN gcc.segment23
                  WHEN 'SEGMENT24' THEN gcc.segment24
                  WHEN 'SEGMENT25' THEN gcc.segment25
                  WHEN 'SEGMENT26' THEN gcc.segment26
                  WHEN 'SEGMENT27' THEN gcc.segment27
                  WHEN 'SEGMENT28' THEN gcc.segment28
                  WHEN 'SEGMENT29' THEN gcc.segment29
                  WHEN 'SEGMENT30' THEN gcc.segment30
                  ELSE NULL END)
      OR (aset.security_segment_code = 'M' AND grant_row.segment_value =
          CASE gl.mgt_seg_column_name
                  WHEN 'SEGMENT1' THEN gcc.segment1
                  WHEN 'SEGMENT2' THEN gcc.segment2
                  WHEN 'SEGMENT3' THEN gcc.segment3
                  WHEN 'SEGMENT4' THEN gcc.segment4
                  WHEN 'SEGMENT5' THEN gcc.segment5
                  WHEN 'SEGMENT6' THEN gcc.segment6
                  WHEN 'SEGMENT7' THEN gcc.segment7
                  WHEN 'SEGMENT8' THEN gcc.segment8
                  WHEN 'SEGMENT9' THEN gcc.segment9
                  WHEN 'SEGMENT10' THEN gcc.segment10
                  WHEN 'SEGMENT11' THEN gcc.segment11
                  WHEN 'SEGMENT12' THEN gcc.segment12
                  WHEN 'SEGMENT13' THEN gcc.segment13
                  WHEN 'SEGMENT14' THEN gcc.segment14
                  WHEN 'SEGMENT15' THEN gcc.segment15
                  WHEN 'SEGMENT16' THEN gcc.segment16
                  WHEN 'SEGMENT17' THEN gcc.segment17
                  WHEN 'SEGMENT18' THEN gcc.segment18
                  WHEN 'SEGMENT19' THEN gcc.segment19
                  WHEN 'SEGMENT20' THEN gcc.segment20
                  WHEN 'SEGMENT21' THEN gcc.segment21
                  WHEN 'SEGMENT22' THEN gcc.segment22
                  WHEN 'SEGMENT23' THEN gcc.segment23
                  WHEN 'SEGMENT24' THEN gcc.segment24
                  WHEN 'SEGMENT25' THEN gcc.segment25
                  WHEN 'SEGMENT26' THEN gcc.segment26
                  WHEN 'SEGMENT27' THEN gcc.segment27
                  WHEN 'SEGMENT28' THEN gcc.segment28
                  WHEN 'SEGMENT29' THEN gcc.segment29
                  WHEN 'SEGMENT30' THEN gcc.segment30
                  ELSE NULL END)
  )
  AND NOT EXISTS (
      SELECT 1
      FROM apps.fnd_id_flex_segments fs
      LEFT JOIN apps.fnd_flex_value_sets vs
        ON vs.flex_value_set_id = fs.flex_value_set_id
      WHERE fs.application_id = 101 AND fs.id_flex_code = 'GL#'
        AND fs.id_flex_num = gl.chart_of_accounts_id
        AND fs.enabled_flag = 'Y'
        AND NVL(fs.security_enabled_flag, '?') <> 'N'
        AND NVL(vs.security_enabled_flag, '?') <> 'N'
        AND (
            NVL(fs.security_enabled_flag, '?') <> 'Y'
            OR NVL(vs.security_enabled_flag, '?') <> 'Y'
            OR NVL(vs.validation_type, '?') <> 'I'
            OR NVL(vs.format_type, '?') <> 'C'
            OR CASE fs.application_column_name
                  WHEN 'SEGMENT1' THEN gcc.segment1
                  WHEN 'SEGMENT2' THEN gcc.segment2
                  WHEN 'SEGMENT3' THEN gcc.segment3
                  WHEN 'SEGMENT4' THEN gcc.segment4
                  WHEN 'SEGMENT5' THEN gcc.segment5
                  WHEN 'SEGMENT6' THEN gcc.segment6
                  WHEN 'SEGMENT7' THEN gcc.segment7
                  WHEN 'SEGMENT8' THEN gcc.segment8
                  WHEN 'SEGMENT9' THEN gcc.segment9
                  WHEN 'SEGMENT10' THEN gcc.segment10
                  WHEN 'SEGMENT11' THEN gcc.segment11
                  WHEN 'SEGMENT12' THEN gcc.segment12
                  WHEN 'SEGMENT13' THEN gcc.segment13
                  WHEN 'SEGMENT14' THEN gcc.segment14
                  WHEN 'SEGMENT15' THEN gcc.segment15
                  WHEN 'SEGMENT16' THEN gcc.segment16
                  WHEN 'SEGMENT17' THEN gcc.segment17
                  WHEN 'SEGMENT18' THEN gcc.segment18
                  WHEN 'SEGMENT19' THEN gcc.segment19
                  WHEN 'SEGMENT20' THEN gcc.segment20
                  WHEN 'SEGMENT21' THEN gcc.segment21
                  WHEN 'SEGMENT22' THEN gcc.segment22
                  WHEN 'SEGMENT23' THEN gcc.segment23
                  WHEN 'SEGMENT24' THEN gcc.segment24
                  WHEN 'SEGMENT25' THEN gcc.segment25
                  WHEN 'SEGMENT26' THEN gcc.segment26
                  WHEN 'SEGMENT27' THEN gcc.segment27
                  WHEN 'SEGMENT28' THEN gcc.segment28
                  WHEN 'SEGMENT29' THEN gcc.segment29
                  WHEN 'SEGMENT30' THEN gcc.segment30
                  ELSE NULL END IS NULL
            OR EXISTS (
                SELECT 1 FROM apps.fnd_flex_value_rule_usages ru
                WHERE ru.application_id = ar.responsibility_application_id
                  AND ru.responsibility_id = ar.responsibility_id
                  AND NVL(ru.security_group_id, 0) = NVL(ar.security_group_id, 0)
                  AND ru.flex_value_set_id = fs.flex_value_set_id
                  AND (
                      ru.parent_flex_value_low IS NOT NULL
                      OR ru.parent_flex_value_high IS NOT NULL
                      OR NOT EXISTS (
                          SELECT 1 FROM apps.fnd_flex_value_rules rh
                          WHERE rh.flex_value_rule_id = ru.flex_value_rule_id
                            AND rh.flex_value_set_id = ru.flex_value_set_id
                            AND rh.parent_flex_value_low IS NULL
                            AND rh.parent_flex_value_high IS NULL
                      )
                      OR EXISTS (
                          SELECT 1 FROM apps.fnd_flex_value_rule_lines bad
                          WHERE bad.flex_value_rule_id = ru.flex_value_rule_id
                            AND bad.flex_value_set_id = ru.flex_value_set_id
                            AND (NVL(bad.include_exclude_indicator, '?') NOT IN ('I', 'E')
                              OR bad.flex_value_low IS NULL OR bad.flex_value_high IS NULL
                              OR bad.parent_flex_value_low IS NOT NULL
                              OR bad.parent_flex_value_high IS NOT NULL)
                      )
                      OR NOT EXISTS (
                          SELECT 1 FROM apps.fnd_flex_value_rule_lines inc
                          WHERE inc.flex_value_rule_id = ru.flex_value_rule_id
                            AND inc.flex_value_set_id = ru.flex_value_set_id
                            AND inc.include_exclude_indicator = 'I'
                            AND NLSSORT(CASE fs.application_column_name
                  WHEN 'SEGMENT1' THEN gcc.segment1
                  WHEN 'SEGMENT2' THEN gcc.segment2
                  WHEN 'SEGMENT3' THEN gcc.segment3
                  WHEN 'SEGMENT4' THEN gcc.segment4
                  WHEN 'SEGMENT5' THEN gcc.segment5
                  WHEN 'SEGMENT6' THEN gcc.segment6
                  WHEN 'SEGMENT7' THEN gcc.segment7
                  WHEN 'SEGMENT8' THEN gcc.segment8
                  WHEN 'SEGMENT9' THEN gcc.segment9
                  WHEN 'SEGMENT10' THEN gcc.segment10
                  WHEN 'SEGMENT11' THEN gcc.segment11
                  WHEN 'SEGMENT12' THEN gcc.segment12
                  WHEN 'SEGMENT13' THEN gcc.segment13
                  WHEN 'SEGMENT14' THEN gcc.segment14
                  WHEN 'SEGMENT15' THEN gcc.segment15
                  WHEN 'SEGMENT16' THEN gcc.segment16
                  WHEN 'SEGMENT17' THEN gcc.segment17
                  WHEN 'SEGMENT18' THEN gcc.segment18
                  WHEN 'SEGMENT19' THEN gcc.segment19
                  WHEN 'SEGMENT20' THEN gcc.segment20
                  WHEN 'SEGMENT21' THEN gcc.segment21
                  WHEN 'SEGMENT22' THEN gcc.segment22
                  WHEN 'SEGMENT23' THEN gcc.segment23
                  WHEN 'SEGMENT24' THEN gcc.segment24
                  WHEN 'SEGMENT25' THEN gcc.segment25
                  WHEN 'SEGMENT26' THEN gcc.segment26
                  WHEN 'SEGMENT27' THEN gcc.segment27
                  WHEN 'SEGMENT28' THEN gcc.segment28
                  WHEN 'SEGMENT29' THEN gcc.segment29
                  WHEN 'SEGMENT30' THEN gcc.segment30
                  ELSE NULL END, 'NLS_SORT=BINARY')
                                BETWEEN NLSSORT(inc.flex_value_low, 'NLS_SORT=BINARY')
                                    AND NLSSORT(inc.flex_value_high, 'NLS_SORT=BINARY')
                      )
                      OR EXISTS (
                          SELECT 1 FROM apps.fnd_flex_value_rule_lines exc
                          WHERE exc.flex_value_rule_id = ru.flex_value_rule_id
                            AND exc.flex_value_set_id = ru.flex_value_set_id
                            AND exc.include_exclude_indicator = 'E'
                            AND NLSSORT(CASE fs.application_column_name
                  WHEN 'SEGMENT1' THEN gcc.segment1
                  WHEN 'SEGMENT2' THEN gcc.segment2
                  WHEN 'SEGMENT3' THEN gcc.segment3
                  WHEN 'SEGMENT4' THEN gcc.segment4
                  WHEN 'SEGMENT5' THEN gcc.segment5
                  WHEN 'SEGMENT6' THEN gcc.segment6
                  WHEN 'SEGMENT7' THEN gcc.segment7
                  WHEN 'SEGMENT8' THEN gcc.segment8
                  WHEN 'SEGMENT9' THEN gcc.segment9
                  WHEN 'SEGMENT10' THEN gcc.segment10
                  WHEN 'SEGMENT11' THEN gcc.segment11
                  WHEN 'SEGMENT12' THEN gcc.segment12
                  WHEN 'SEGMENT13' THEN gcc.segment13
                  WHEN 'SEGMENT14' THEN gcc.segment14
                  WHEN 'SEGMENT15' THEN gcc.segment15
                  WHEN 'SEGMENT16' THEN gcc.segment16
                  WHEN 'SEGMENT17' THEN gcc.segment17
                  WHEN 'SEGMENT18' THEN gcc.segment18
                  WHEN 'SEGMENT19' THEN gcc.segment19
                  WHEN 'SEGMENT20' THEN gcc.segment20
                  WHEN 'SEGMENT21' THEN gcc.segment21
                  WHEN 'SEGMENT22' THEN gcc.segment22
                  WHEN 'SEGMENT23' THEN gcc.segment23
                  WHEN 'SEGMENT24' THEN gcc.segment24
                  WHEN 'SEGMENT25' THEN gcc.segment25
                  WHEN 'SEGMENT26' THEN gcc.segment26
                  WHEN 'SEGMENT27' THEN gcc.segment27
                  WHEN 'SEGMENT28' THEN gcc.segment28
                  WHEN 'SEGMENT29' THEN gcc.segment29
                  WHEN 'SEGMENT30' THEN gcc.segment30
                  ELSE NULL END, 'NLS_SORT=BINARY')
                                BETWEEN NLSSORT(exc.flex_value_low, 'NLS_SORT=BINARY')
                                    AND NLSSORT(exc.flex_value_high, 'NLS_SORT=BINARY')
                      )
                  )
            )
        )
  ) AND grant_row.ledger_id=p_ledger AND gcc.code_combination_id=p_account AND ROWNUM=1); RETURN n; END;
/

CREATE VIEW APPS.AIDP_ARC_V01 BEQUEATH DEFINER AS
SELECT R.CHECK_DATE, R.CHECK_ID, R.CHECK_NUMBER, R.CURRENCY_CODE, R.ORG_ID, R.VENDOR_ID, R.VENDOR_NAME, R.VENDOR_SITE_ID FROM AP.AP_CHECKS_ALL# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND (ORG_ID IN (SELECT COLUMN_VALUE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_ORGS(200))))
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V02 BEQUEATH DEFINER AS
SELECT R.ACCTS_PAY_CODE_COMBINATION_ID, R.INVOICE_CURRENCY_CODE, R.INVOICE_DATE, R.INVOICE_ID, R.INVOICE_NUM, R.ORG_ID, R.SET_OF_BOOKS_ID, R.VENDOR_ID, R.VENDOR_SITE_ID FROM AP.AP_INVOICES_ALL# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND (ORG_ID IN (SELECT COLUMN_VALUE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_ORGS(200))))
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V03 BEQUEATH DEFINER AS
SELECT R.ACCOUNTING_DATE, R.ACCOUNTING_EVENT_ID, R.AMOUNT, R.INVOICE_ID, R.ORG_ID, R.PERIOD_NAME FROM AP.AP_INVOICE_DISTRIBUTIONS_ALL# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND (ORG_ID IN (SELECT COLUMN_VALUE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_ORGS(200))))
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V04 BEQUEATH DEFINER AS
SELECT R.ACCOUNTING_DATE, R.ACCOUNTING_EVENT_ID, R.ACCTS_PAY_CODE_COMBINATION_ID, R.AMOUNT, R.CHECK_ID, R.ORG_ID, R.PERIOD_NAME, R.SET_OF_BOOKS_ID FROM AP.AP_INVOICE_PAYMENTS_ALL# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND (ORG_ID IN (SELECT COLUMN_VALUE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_ORGS(200))))
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V06 BEQUEATH DEFINER AS
SELECT R.ORG_ID, R.VENDOR_ID FROM AP.AP_SUPPLIER_SITES_ALL# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND (ORG_ID IN (SELECT COLUMN_VALUE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_ORGS(200)) UNION SELECT COLUMN_VALUE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_ORGS(201))))
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V07 BEQUEATH DEFINER AS
SELECT R.ACCTS_PAY_CODE_COMBINATION_ID, R.ORG_ID, R.SET_OF_BOOKS_ID FROM AP.AP_SYSTEM_PARAMETERS_ALL# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND (ORG_ID IN (SELECT COLUMN_VALUE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_ORGS(200))))
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V08 BEQUEATH DEFINER AS
SELECT R.ADJUSTMENT_ID, R.ADJUSTMENT_NUMBER, R.CUSTOMER_TRX_ID, R.EVENT_ID, R.GL_DATE, R.ORG_ID, R.SET_OF_BOOKS_ID, R.STATUS FROM AR.AR_ADJUSTMENTS_ALL# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND (ORG_ID IN (SELECT COLUMN_VALUE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_ORGS(222))))
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V09 BEQUEATH DEFINER AS
SELECT R.CASH_RECEIPT_ID, R.ORG_ID, R.PAY_FROM_CUSTOMER, R.RECEIPT_NUMBER FROM AR.AR_CASH_RECEIPTS_ALL# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND (ORG_ID IN (SELECT COLUMN_VALUE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_ORGS(222))))
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V10 BEQUEATH DEFINER AS
SELECT R.ACCTD_AMOUNT_CR, R.ACCTD_AMOUNT_DR, R.CODE_COMBINATION_ID, R.LINE_ID, R.ORG_ID, R.SOURCE_ID, R.SOURCE_TABLE, R.SOURCE_TYPE FROM AR.AR_DISTRIBUTIONS_ALL# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND (ORG_ID IN (SELECT COLUMN_VALUE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_ORGS(222))))
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V11 BEQUEATH DEFINER AS
SELECT R.APPLIED_CUSTOMER_TRX_ID, R.CASH_RECEIPT_ID, R.CUSTOMER_TRX_ID, R.EVENT_ID, R.GL_DATE, R.ORG_ID, R.RECEIVABLE_APPLICATION_ID, R.SET_OF_BOOKS_ID FROM AR.AR_RECEIVABLE_APPLICATIONS_AL# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND (ORG_ID IN (SELECT COLUMN_VALUE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_ORGS(222))))
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V12 BEQUEATH DEFINER AS
SELECT R.ORG_ID, R.SET_OF_BOOKS_ID FROM AR.AR_SYSTEM_PARAMETERS_ALL# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND (ORG_ID IN (SELECT COLUMN_VALUE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_ORGS(222))))
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V16 BEQUEATH DEFINER AS
WITH ARC_ALLOWED_BOOKS AS (SELECT /*+ MATERIALIZE NO_MERGE */ COLUMN_VALUE BOOK_CODE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_BOOKS()))
SELECT R.ASSET_ID, R.BOOK_TYPE_CODE FROM FA.FA_BOOKS# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND (BOOK_TYPE_CODE IN (SELECT BOOK_CODE FROM ARC_ALLOWED_BOOKS))
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V14 BEQUEATH DEFINER AS
WITH ARC_ALLOWED_BOOKS AS (SELECT /*+ MATERIALIZE NO_MERGE */ COLUMN_VALUE BOOK_CODE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_BOOKS()))
SELECT R.ADJUSTMENT_AMOUNT, R.ADJUSTMENT_LINE_ID, R.ADJUSTMENT_TYPE, R.ASSET_ID, R.BOOK_TYPE_CODE, R.CODE_COMBINATION_ID, R.DEBIT_CREDIT_FLAG, R.DISTRIBUTION_ID, R.JE_HEADER_ID, R.JE_LINE_NUM, R.PERIOD_COUNTER_CREATED, R.SOURCE_TYPE_CODE, R.TRANSACTION_HEADER_ID FROM FA.FA_ADJUSTMENTS# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND (BOOK_TYPE_CODE IN (SELECT BOOK_CODE FROM ARC_ALLOWED_BOOKS))
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V17 BEQUEATH DEFINER AS
WITH ARC_ALLOWED_BOOKS AS (SELECT /*+ MATERIALIZE NO_MERGE */ COLUMN_VALUE BOOK_CODE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_BOOKS()))
SELECT R.BOOK_CLASS, R.BOOK_TYPE_CODE, R.INITIAL_DATE, R.LAST_PURGE_PERIOD_COUNTER, R.ORG_ID, R.SET_OF_BOOKS_ID FROM FA.FA_BOOK_CONTROLS# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND (R.BOOK_TYPE_CODE IN (SELECT BOOK_CODE FROM ARC_ALLOWED_BOOKS))
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V18 BEQUEATH DEFINER AS
WITH ARC_ALLOWED_BOOKS AS (SELECT /*+ MATERIALIZE NO_MERGE */ COLUMN_VALUE BOOK_CODE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_BOOKS()))
SELECT R.ASSET_COST_ACCT, R.BOOK_TYPE_CODE, R.CATEGORY_ID, R.DEPRN_RESERVE_ACCT FROM FA.FA_CATEGORY_BOOKS# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND (BOOK_TYPE_CODE IN (SELECT BOOK_CODE FROM ARC_ALLOWED_BOOKS))
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V19 BEQUEATH DEFINER AS
WITH ARC_ALLOWED_BOOKS AS (SELECT /*+ MATERIALIZE NO_MERGE */ COLUMN_VALUE BOOK_CODE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_BOOKS()))
SELECT R.ASSET_ID, R.BONUS_DEPRN_ADJUSTMENT_AMOUNT, R.BONUS_DEPRN_AMOUNT, R.BOOK_TYPE_CODE, R.DEPRN_ADJUSTMENT_AMOUNT, R.DEPRN_AMOUNT, R.DEPRN_RESERVE_CCID, R.DEPRN_RESERVE_JE_LINE_NUM, R.DEPRN_RUN_DATE, R.DEPRN_RUN_ID, R.DEPRN_SOURCE_CODE, R.DISTRIBUTION_ID, R.EVENT_ID, R.JE_HEADER_ID, R.PERIOD_COUNTER FROM FA.FA_DEPRN_DETAIL# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND (BOOK_TYPE_CODE IN (SELECT BOOK_CODE FROM ARC_ALLOWED_BOOKS))
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V20 BEQUEATH DEFINER AS
WITH ARC_ALLOWED_BOOKS AS (SELECT /*+ MATERIALIZE NO_MERGE */ COLUMN_VALUE BOOK_CODE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_BOOKS()))
SELECT R.BOOK_TYPE_CODE, R.CALENDAR_PERIOD_CLOSE_DATE, R.CALENDAR_PERIOD_OPEN_DATE, R.PERIOD_COUNTER, R.PERIOD_NAME FROM FA.FA_DEPRN_PERIODS# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND (BOOK_TYPE_CODE IN (SELECT BOOK_CODE FROM ARC_ALLOWED_BOOKS))
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V21 BEQUEATH DEFINER AS
WITH ARC_ALLOWED_BOOKS AS (SELECT /*+ MATERIALIZE NO_MERGE */ COLUMN_VALUE BOOK_CODE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_BOOKS()))
SELECT R.ASSET_ID, R.BOOK_TYPE_CODE, R.DATE_EFFECTIVE, R.EVENT_ID, R.TRANSACTION_HEADER_ID FROM FA.FA_TRANSACTION_HEADERS# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND (BOOK_TYPE_CODE IN (SELECT BOOK_CODE FROM ARC_ALLOWED_BOOKS))
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V32 BEQUEATH DEFINER AS
WITH ARC_ALLOWED_LEDGERS AS (SELECT /*+ MATERIALIZE NO_MERGE */ COLUMN_VALUE FROM TABLE(APPS.AIDP_ARC_LEDGER_KEYS()))
SELECT R.ACCOUNTED_PERIOD_TYPE, R.CHART_OF_ACCOUNTS_ID, R.CURRENCY_CODE, R.LEDGER_CATEGORY_CODE, R.LEDGER_ID, R.NAME FROM GL.GL_LEDGERS# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND ((TO_CHAR(R.LEDGER_ID,'TM9')||':'||TO_CHAR(R.CHART_OF_ACCOUNTS_ID,'TM9')) IN (SELECT COLUMN_VALUE FROM ARC_ALLOWED_LEDGERS))
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V27 BEQUEATH DEFINER AS
WITH ARC_ALLOWED_ACCOUNTS AS (SELECT /*+ MATERIALIZE NO_MERGE */ COLUMN_VALUE CODE_COMBINATION_ID FROM TABLE(APPS.AIDP_ARC_ACCOUNT_KEYS()))
SELECT R.CHART_OF_ACCOUNTS_ID, R.CODE_COMBINATION_ID, R.DESCRIPTION, R.SEGMENT1, R.SEGMENT10, R.SEGMENT11, R.SEGMENT12, R.SEGMENT13, R.SEGMENT14, R.SEGMENT15, R.SEGMENT16, R.SEGMENT17, R.SEGMENT18, R.SEGMENT19, R.SEGMENT2, R.SEGMENT20, R.SEGMENT21, R.SEGMENT22, R.SEGMENT23, R.SEGMENT24, R.SEGMENT25, R.SEGMENT26, R.SEGMENT27, R.SEGMENT28, R.SEGMENT29, R.SEGMENT3, R.SEGMENT30, R.SEGMENT4, R.SEGMENT5, R.SEGMENT6, R.SEGMENT7, R.SEGMENT8, R.SEGMENT9 FROM GL.GL_CODE_COMBINATIONS# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND (R.CODE_COMBINATION_ID IN (SELECT CODE_COMBINATION_ID FROM ARC_ALLOWED_ACCOUNTS)) WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V31 BEQUEATH DEFINER AS
SELECT R.ACCOUNTED_CR, R.ACCOUNTED_DR, R.CODE_COMBINATION_ID, R.DESCRIPTION, R.EFFECTIVE_DATE, R.ENTERED_CR, R.ENTERED_DR, R.JE_HEADER_ID, R.JE_LINE_NUM, R.LEDGER_ID FROM GL.GL_JE_LINES# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND (SELECT /*+ NO_UNNEST */ APPS.AIDP_ARC_ACCOUNT_ALLOWED(R.LEDGER_ID,R.CODE_COMBINATION_ID) FROM DUAL)=1
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V33 BEQUEATH DEFINER AS
SELECT R.APPLICATION_ID, R.CLOSING_STATUS, R.END_DATE, R.LEDGER_ID, R.PERIOD_NAME, R.PERIOD_TYPE, R.START_DATE FROM GL.GL_PERIOD_STATUSES# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND (SELECT APPS.AIDP_ARC_LEDGER_VISIBLE(R.LEDGER_ID) FROM DUAL)=1 WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V39 BEQUEATH DEFINER AS
SELECT R.BILL_TO_CUSTOMER_ID, R.CUSTOMER_TRX_ID, R.CUST_TRX_TYPE_ID, R.ORG_ID, R.SET_OF_BOOKS_ID, R.TRX_DATE, R.TRX_NUMBER FROM AR.RA_CUSTOMER_TRX_ALL# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND (ORG_ID IN (SELECT COLUMN_VALUE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_ORGS(222))))
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V36 BEQUEATH DEFINER AS
SELECT R.CUST_ACCOUNT_ID, R.ORG_ID FROM AR.HZ_CUST_ACCT_SITES_ALL# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND (ORG_ID IN (SELECT COLUMN_VALUE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_ORGS(222))))
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V40 BEQUEATH DEFINER AS
SELECT R.ACCOUNT_CLASS, R.ACCOUNT_SET_FLAG, R.ACCTD_AMOUNT, R.CODE_COMBINATION_ID, R.CUSTOMER_TRX_ID, R.CUST_TRX_LINE_GL_DIST_ID, R.EVENT_ID, R.GL_DATE, R.ORG_ID FROM AR.RA_CUST_TRX_LINE_GL_DIST_ALL# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND (ORG_ID IN (SELECT COLUMN_VALUE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_ORGS(222))))
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V41 BEQUEATH DEFINER AS
SELECT R.CUST_TRX_TYPE_ID, R.GL_ID_REC, R.ORG_ID, R.SET_OF_BOOKS_ID, R.TYPE FROM AR.RA_CUST_TRX_TYPES_ALL# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND (ORG_ID IN (SELECT COLUMN_VALUE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_ORGS(222))))
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V05 BEQUEATH DEFINER AS
SELECT R.PARTY_ID, R.VENDOR_ID, R.VENDOR_NAME FROM AP.AP_SUPPLIERS# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND (VENDOR_ID IN (SELECT VENDOR_ID FROM APPS.AIDP_ARC_V02 WHERE ORG_ID IN (SELECT COLUMN_VALUE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_ORGS(200))) UNION SELECT VENDOR_ID FROM APPS.AIDP_ARC_V01 WHERE ORG_ID IN (SELECT COLUMN_VALUE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_ORGS(200))) UNION SELECT VENDOR_ID FROM APPS.AIDP_ARC_V06 WHERE ORG_ID IN (SELECT COLUMN_VALUE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_ORGS(200)) UNION SELECT COLUMN_VALUE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_ORGS(201)))))
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V38 BEQUEATH DEFINER AS
SELECT R.VENDOR_ID, R.VENDOR_NAME FROM APPS.PO_VENDORS R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND CASE WHEN EXISTS (SELECT 1 FROM APPS.AIDP_ARC_V02 I WHERE I.VENDOR_ID=R.VENDOR_ID AND I.ORG_ID IN (SELECT COLUMN_VALUE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_ORGS(200)))) THEN 1 WHEN EXISTS (SELECT 1 FROM APPS.AIDP_ARC_V01 C WHERE C.VENDOR_ID=R.VENDOR_ID AND C.ORG_ID IN (SELECT COLUMN_VALUE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_ORGS(200)))) THEN 1 WHEN EXISTS (SELECT 1 FROM APPS.AIDP_ARC_V06 P WHERE P.VENDOR_ID=R.VENDOR_ID AND P.ORG_ID IN (SELECT COLUMN_VALUE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_ORGS(200)) UNION SELECT COLUMN_VALUE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_ORGS(201)))) THEN 1 ELSE 0 END=1 WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V13 BEQUEATH DEFINER AS
WITH ARC_ALLOWED_BOOKS AS (SELECT /*+ MATERIALIZE NO_MERGE */ COLUMN_VALUE BOOK_CODE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_BOOKS()))
SELECT R.ASSET_CATEGORY_ID, R.ASSET_ID, R.ASSET_NUMBER FROM FA.FA_ADDITIONS_B# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND (ASSET_ID IN (SELECT ASSET_ID FROM APPS.AIDP_ARC_V16 WHERE BOOK_TYPE_CODE IN (SELECT BOOK_CODE FROM ARC_ALLOWED_BOOKS)))
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V15 BEQUEATH DEFINER AS
WITH ARC_ALLOWED_BOOKS AS (SELECT /*+ MATERIALIZE NO_MERGE */ COLUMN_VALUE BOOK_CODE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_BOOKS()))
SELECT R.ASSET_ID, R.CATEGORY_ID, R.DATE_EFFECTIVE, R.DATE_INEFFECTIVE FROM FA.FA_ASSET_HISTORY# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND (ASSET_ID IN (SELECT ASSET_ID FROM APPS.AIDP_ARC_V16 WHERE BOOK_TYPE_CODE IN (SELECT BOOK_CODE FROM ARC_ALLOWED_BOOKS)))
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V34 BEQUEATH DEFINER AS
SELECT R.BUSINESS_GROUP_ID, R.NAME, R.ORGANIZATION_ID FROM HR.HR_ALL_ORGANIZATION_UNITS# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND ((APPS.AIDP_ARC_SEC_PKG.INVENTORY_ORG_ALLOWED(ORGANIZATION_ID)=1 OR APPS.AIDP_ARC_SEC_PKG.SHARED_OU_ROW_ALLOWED(ORGANIZATION_ID,BUSINESS_GROUP_ID)=1 OR ORGANIZATION_ID IN (SELECT ORG_ID FROM APPS.AIDP_ARC_V17)))
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V24 BEQUEATH DEFINER AS
SELECT R.APPLICATION_COLUMN_NAME, R.APPLICATION_ID, R.FLEX_VALUE_SET_ID, R.ID_FLEX_CODE, R.ID_FLEX_NUM FROM APPLSYS.FND_ID_FLEX_SEGMENTS# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND (APPLICATION_ID=101 AND ID_FLEX_CODE='GL#' AND ID_FLEX_NUM IN (SELECT CHART_OF_ACCOUNTS_ID FROM APPS.AIDP_ARC_V32))
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V25 BEQUEATH DEFINER AS
SELECT R.APPLICATION_COLUMN_NAME, R.APPLICATION_ID, R.ATTRIBUTE_VALUE, R.ID_FLEX_CODE, R.ID_FLEX_NUM, R.SEGMENT_ATTRIBUTE_TYPE FROM APPLSYS.FND_SEGMENT_ATTRIBUTE_VALUES# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND (APPLICATION_ID=101 AND ID_FLEX_CODE='GL#' AND ID_FLEX_NUM IN (SELECT CHART_OF_ACCOUNTS_ID FROM APPS.AIDP_ARC_V32))
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V28 BEQUEATH DEFINER AS
SELECT R.GL_SL_LINK_ID, R.GL_SL_LINK_TABLE, R.JE_HEADER_ID, R.JE_LINE_NUM FROM GL.GL_IMPORT_REFERENCES# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND EXISTS (SELECT /*+ NO_UNNEST */ 1 FROM APPS.AIDP_ARC_V31 S WHERE S.JE_HEADER_ID=R.JE_HEADER_ID AND S.JE_LINE_NUM=R.JE_LINE_NUM)
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V30 BEQUEATH DEFINER AS
SELECT R.ACTUAL_FLAG, R.CURRENCY_CODE, R.JE_BATCH_ID, R.JE_CATEGORY, R.JE_HEADER_ID, R.JE_SOURCE, R.LEDGER_ID, R.NAME, R.PERIOD_NAME, R.STATUS FROM GL.GL_JE_HEADERS# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND EXISTS (SELECT /*+ NO_UNNEST */ 1 FROM APPS.AIDP_ARC_V31 S WHERE S.JE_HEADER_ID=R.JE_HEADER_ID)
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V46 BEQUEATH DEFINER AS
SELECT R.APPLICATION_ID, R.ENTITY_CODE, R.ENTITY_ID, R.LEDGER_ID, R.SECURITY_ID_INT_1, R.SECURITY_ID_INT_2, R.SOURCE_ID_CHAR_1, R.SOURCE_ID_CHAR_2, R.SOURCE_ID_INT_1 FROM XLA.XLA_TRANSACTION_ENTITIES# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND ((SELECT /*+ NO_UNNEST */ COUNT(*) FROM APPS.AIDP_ARC_V32 LG WHERE LG.LEDGER_ID=R.LEDGER_ID)>0 AND CASE WHEN APPLICATION_ID=140 THEN CASE WHEN (APPLICATION_ID=140 AND (SELECT /*+ NO_UNNEST */ COUNT(*) FROM APPS.AIDP_ARC_V17 BK WHERE BK.BOOK_TYPE_CODE=R.SOURCE_ID_CHAR_1)>0 AND (ENTITY_CODE IN ('TRANSACTIONS','DEPRECIATION','INTER_ASSET_TRANSACTIONS') OR (ENTITY_CODE='DEFERRED_DEPRECIATION' AND (SELECT /*+ NO_UNNEST */ COUNT(*) FROM APPS.AIDP_ARC_V17 BK WHERE BK.BOOK_TYPE_CODE=R.SOURCE_ID_CHAR_2)>0))) THEN 1 ELSE 0 END WHEN APPLICATION_ID IN (200,222) THEN CASE WHEN R.APPLICATION_ID=200 AND R.ENTITY_CODE='AP_INVOICES' THEN CASE WHEN EXISTS (SELECT /*+ NO_UNNEST */ 1 FROM APPS.AIDP_ARC_V02 S WHERE S.INVOICE_ID=R.SOURCE_ID_INT_1 AND S.ORG_ID IN (SELECT COLUMN_VALUE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_ORGS(200)))) THEN 1 ELSE 0 END WHEN R.APPLICATION_ID=200 AND R.ENTITY_CODE='AP_PAYMENTS' THEN CASE WHEN EXISTS (SELECT /*+ NO_UNNEST */ 1 FROM APPS.AIDP_ARC_V01 S WHERE S.CHECK_ID=R.SOURCE_ID_INT_1 AND S.ORG_ID IN (SELECT COLUMN_VALUE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_ORGS(200)))) THEN 1 ELSE 0 END WHEN R.APPLICATION_ID=222 AND R.ENTITY_CODE='TRANSACTIONS' THEN CASE WHEN EXISTS (SELECT /*+ NO_UNNEST */ 1 FROM APPS.AIDP_ARC_V39 S WHERE S.CUSTOMER_TRX_ID=R.SOURCE_ID_INT_1 AND S.ORG_ID IN (SELECT COLUMN_VALUE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_ORGS(222)))) THEN 1 ELSE 0 END WHEN R.APPLICATION_ID=222 AND R.ENTITY_CODE='RECEIPTS' THEN CASE WHEN EXISTS (SELECT /*+ NO_UNNEST */ 1 FROM APPS.AIDP_ARC_V09 S WHERE S.CASH_RECEIPT_ID=R.SOURCE_ID_INT_1 AND S.ORG_ID IN (SELECT COLUMN_VALUE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_ORGS(222)))) THEN 1 ELSE 0 END WHEN R.APPLICATION_ID=222 AND R.ENTITY_CODE='ADJUSTMENTS' THEN CASE WHEN EXISTS (SELECT /*+ NO_UNNEST */ 1 FROM APPS.AIDP_ARC_V08 S WHERE S.ADJUSTMENT_ID=R.SOURCE_ID_INT_1 AND S.ORG_ID IN (SELECT COLUMN_VALUE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_ORGS(222)))) THEN 1 ELSE 0 END ELSE 0 END ELSE APPS.AIDP_ARC_SEC_PKG.SHARED_ENTITY_ALLOWED(APPLICATION_ID,SECURITY_ID_INT_1,SECURITY_ID_INT_2) END=1) WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V35 BEQUEATH DEFINER AS
SELECT R.ACCOUNT_NUMBER, R.CUST_ACCOUNT_ID, R.PARTY_ID FROM AR.HZ_CUST_ACCOUNTS# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND (CUST_ACCOUNT_ID IN (SELECT BILL_TO_CUSTOMER_ID FROM APPS.AIDP_ARC_V39 WHERE ORG_ID IN (SELECT COLUMN_VALUE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_ORGS(222))) UNION SELECT PAY_FROM_CUSTOMER FROM APPS.AIDP_ARC_V09 WHERE ORG_ID IN (SELECT COLUMN_VALUE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_ORGS(222))) UNION SELECT CUST_ACCOUNT_ID FROM APPS.AIDP_ARC_V36 WHERE ORG_ID IN (SELECT COLUMN_VALUE FROM TABLE(APPS.AIDP_ARC_SEC_PKG.ALLOWED_ORGS(222)))))
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V22 BEQUEATH DEFINER AS
SELECT R.FLEX_VALUE, R.FLEX_VALUE_ID, R.FLEX_VALUE_SET_ID FROM APPLSYS.FND_FLEX_VALUES# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND (FLEX_VALUE_SET_ID IN (SELECT FLEX_VALUE_SET_ID FROM APPS.AIDP_ARC_V24 WHERE APPLICATION_ID=101 AND ID_FLEX_CODE='GL#' AND ID_FLEX_NUM IN (SELECT CHART_OF_ACCOUNTS_ID FROM APPS.AIDP_ARC_V32)))
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V29 BEQUEATH DEFINER AS
SELECT R.JE_BATCH_ID, R.NAME FROM GL.GL_JE_BATCHES# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND EXISTS (SELECT /*+ NO_UNNEST */ 1 FROM APPS.AIDP_ARC_V30 S WHERE S.JE_BATCH_ID=R.JE_BATCH_ID)
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V45 BEQUEATH DEFINER AS
WITH ARC_EVENT_BOOKS AS (SELECT /*+ MATERIALIZE NO_MERGE */ BOOK_TYPE_CODE FROM APPS.AIDP_ARC_V17), ARC_FA_EVENT_ROWS AS (SELECT EVENT_ID FROM FA.FA_TRANSACTION_HEADERS# WHERE BOOK_TYPE_CODE IN (SELECT BOOK_TYPE_CODE FROM ARC_EVENT_BOOKS) UNION SELECT EVENT_ID FROM FA.FA_DEPRN_DETAIL# WHERE BOOK_TYPE_CODE IN (SELECT BOOK_TYPE_CODE FROM ARC_EVENT_BOOKS)), ARC_ALLOWED_FA_EVENTS AS (SELECT /*+ MATERIALIZE NO_MERGE */ EVENT_ID FROM ARC_FA_EVENT_ROWS)
SELECT R.APPLICATION_ID, R.ENTITY_ID, R.EVENT_ID FROM XLA.XLA_EVENTS# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND ((ENTITY_ID,APPLICATION_ID) IN (SELECT ENTITY_ID,APPLICATION_ID FROM APPS.AIDP_ARC_V46) AND (APPLICATION_ID<>140 OR EVENT_ID IN (SELECT EVENT_ID FROM ARC_ALLOWED_FA_EVENTS)))
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V37 BEQUEATH DEFINER AS
SELECT R.PARTY_ID, R.PARTY_NAME FROM AR.HZ_PARTIES# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND CASE WHEN EXISTS (SELECT 1 FROM APPS.AIDP_ARC_V35 K WHERE K.PARTY_ID=R.PARTY_ID) THEN 1 WHEN EXISTS (SELECT 1 FROM APPS.AIDP_ARC_V05 K WHERE K.PARTY_ID=R.PARTY_ID) THEN 1 ELSE 0 END=1
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V23 BEQUEATH DEFINER AS
SELECT R.DESCRIPTION, R.FLEX_VALUE_ID, R.LANGUAGE FROM APPLSYS.FND_FLEX_VALUES_TL# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND (FLEX_VALUE_ID IN (SELECT FLEX_VALUE_ID FROM APPS.AIDP_ARC_V22 WHERE FLEX_VALUE_SET_ID IN (SELECT FLEX_VALUE_SET_ID FROM APPS.AIDP_ARC_V24 WHERE APPLICATION_ID=101 AND ID_FLEX_CODE='GL#' AND ID_FLEX_NUM IN (SELECT CHART_OF_ACCOUNTS_ID FROM APPS.AIDP_ARC_V32))))
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V42 BEQUEATH DEFINER AS
SELECT R.ACCOUNTING_DATE, R.ACCOUNTING_ENTRY_STATUS_CODE, R.AE_HEADER_ID, R.APPLICATION_ID, R.BALANCE_TYPE_CODE, R.ENTITY_ID, R.EVENT_ID, R.GL_TRANSFER_STATUS_CODE, R.LEDGER_ID, R.PERIOD_NAME FROM XLA.XLA_AE_HEADERS# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND ((SELECT /*+ NO_UNNEST */ COUNT(*) FROM APPS.AIDP_ARC_V32 LG WHERE LG.LEDGER_ID=R.LEDGER_ID)>0 AND (SELECT /*+ NO_UNNEST */ COUNT(*) FROM APPS.AIDP_ARC_V46 E WHERE E.ENTITY_ID=R.ENTITY_ID AND E.APPLICATION_ID=R.APPLICATION_ID)>0 AND (APPLICATION_ID<>140 OR (EVENT_ID,APPLICATION_ID) IN (SELECT EVENT_ID,APPLICATION_ID FROM APPS.AIDP_ARC_V45 WHERE APPLICATION_ID=140))) WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V43 BEQUEATH DEFINER AS
SELECT R.ACCOUNTED_CR, R.ACCOUNTED_DR, R.ACCOUNTING_CLASS_CODE, R.AE_HEADER_ID, R.AE_LINE_NUM, R.APPLICATION_ID, R.CODE_COMBINATION_ID, R.CURRENCY_CODE, R.ENTERED_CR, R.ENTERED_DR, R.GL_SL_LINK_ID, R.GL_SL_LINK_TABLE FROM XLA.XLA_AE_LINES# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND ((SELECT /*+ NO_UNNEST */ COUNT(*) FROM APPS.AIDP_ARC_V42 H
 WHERE H.AE_HEADER_ID=R.AE_HEADER_ID AND H.APPLICATION_ID=R.APPLICATION_ID
 AND (SELECT /*+ NO_UNNEST */ APPS.AIDP_ARC_ACCOUNT_ALLOWED(H.LEDGER_ID,R.CODE_COMBINATION_ID) FROM DUAL)=1)>0)
WITH READ ONLY;

CREATE VIEW APPS.AIDP_ARC_V44 BEQUEATH DEFINER AS
SELECT R.ACCOUNTING_LINE_CODE, R.AE_HEADER_ID, R.AE_LINE_NUM, R.APPLICATION_ID, R.EVENT_ID, R.SOURCE_DISTRIBUTION_ID_CHAR_4, R.SOURCE_DISTRIBUTION_ID_NUM_1, R.SOURCE_DISTRIBUTION_ID_NUM_2, R.SOURCE_DISTRIBUTION_ID_NUM_3, R.SOURCE_DISTRIBUTION_ID_NUM_5, R.SOURCE_DISTRIBUTION_TYPE, R.UNROUNDED_ACCOUNTED_CR, R.UNROUNDED_ACCOUNTED_DR FROM XLA.XLA_DISTRIBUTION_LINKS# R WHERE SYS_CONTEXT('USERENV','SESSION_USER')='READ_APP_SECURE' AND (SELECT APPS.AIDP_ARC_SEC_PKG.MAPPED_USER() FROM DUAL) IS NOT NULL AND ((AE_HEADER_ID,APPLICATION_ID,AE_LINE_NUM) IN (SELECT AE_HEADER_ID,APPLICATION_ID,AE_LINE_NUM FROM APPS.AIDP_ARC_V43))
WITH READ ONLY;

ALTER PACKAGE APPS.AIDP_ARC_SEC_PKG COMPILE BODY;
WITH arc_names AS (
  SELECT 'AIDP_ARC_V' || TO_CHAR(LEVEL,'FM00') AS object_name
  FROM dual CONNECT BY LEVEL <= 46
)
SELECT object_type, status, COUNT(*) AS object_count
FROM user_objects
WHERE (
     (object_type = 'VIEW' AND object_name IN (
        SELECT object_name FROM arc_names
        WHERE object_name <> 'AIDP_ARC_V26'))
  OR (object_type IN ('PACKAGE','PACKAGE BODY')
      AND object_name = 'AIDP_ARC_SEC_PKG')
  OR (object_type = 'FUNCTION' AND object_name IN (
      'AIDP_ARC_ACCOUNT_KEYS','AIDP_ARC_ACCOUNT_ALLOWED',
      'AIDP_ARC_LEDGER_KEYS','AIDP_ARC_LEDGER_VISIBLE'))
)
GROUP BY object_type, status
ORDER BY object_type, status;
SELECT name,type,line,position,text FROM user_errors
WHERE name LIKE 'AIDP_ARC_%' ORDER BY name,type,sequence;
DECLARE n NUMBER; BEGIN
 SELECT COUNT(*) INTO n FROM user_objects WHERE object_name LIKE 'AIDP_ARC_%' AND status <> 'VALID';
 IF n>0 THEN RAISE_APPLICATION_ERROR(-20703,'ARC compilation errors: inspect USER_ERRORS'); END IF;
END;
/
