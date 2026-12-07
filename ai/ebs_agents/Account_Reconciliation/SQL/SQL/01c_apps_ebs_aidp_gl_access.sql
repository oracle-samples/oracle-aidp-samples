-- Connection: APPS.
-- Current EBSDB package export, 25 November 2026. Connection: APPS.
-- Shared helper: create only if absent; never replace an existing team's implementation.
SET DEFINE OFF
SET SQLBLANKLINES ON
WHENEVER SQLERROR EXIT FAILURE ROLLBACK
BEGIN
 IF USER<>'APPS' THEN RAISE_APPLICATION_ERROR(-20701,'Use APPS connection'); END IF;
END;
/
DECLARE n NUMBER; BEGIN
 SELECT COUNT(*) INTO n FROM user_objects WHERE object_name='EBS_AIDP_GL_ACCESS';
 IF n>0 THEN RAISE_APPLICATION_ERROR(-20730,'EBS_AIDP_GL_ACCESS already exists: compare and reuse approved definition; do not replace'); END IF;
END;
/
CREATE PACKAGE APPS.EBS_AIDP_GL_ACCESS AUTHID DEFINER AS
  TYPE account_row IS RECORD (
    ledger_id NUMBER,
    code_combination_id NUMBER
  );
  TYPE account_table IS TABLE OF account_row;
  FUNCTION allowed_accounts RETURN account_table PIPELINED;
  TYPE qualifier_row IS RECORD (
    id_flex_num NUMBER,
    segment_num NUMBER,
    application_column_name VARCHAR2(30),
    required_flag VARCHAR2(1),
    enabled_flag VARCHAR2(1),
    segment_attribute_type VARCHAR2(30),
    attribute_value VARCHAR2(240)
  );
  TYPE qualifier_table IS TABLE OF qualifier_row;
  FUNCTION segment_qualifiers(p_chart_of_accounts_id NUMBER)
    RETURN qualifier_table PIPELINED;
END ebs_aidp_gl_access;
/

CREATE PACKAGE BODY APPS.EBS_AIDP_GL_ACCESS AS
  FUNCTION allowed_accounts RETURN account_table PIPELINED IS
    l_row account_row;
  BEGIN
    IF SYS_CONTEXT('USERENV', 'CLIENT_IDENTIFIER') IS NULL THEN
      RETURN;
    END IF;
    FOR access_row IN (
-- BEGIN ACCESS QUERY
SELECT grant_row.ledger_id, gcc.code_combination_id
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
  )
-- END ACCESS QUERY
    ) LOOP
      l_row.ledger_id := access_row.ledger_id;
      l_row.code_combination_id := access_row.code_combination_id;
      PIPE ROW(l_row);
    END LOOP;
    RETURN;
  END allowed_accounts;

  FUNCTION segment_qualifiers(p_chart_of_accounts_id NUMBER)
    RETURN qualifier_table PIPELINED IS
    l_row qualifier_row;
    l_has_access PLS_INTEGER;
  BEGIN
    IF p_chart_of_accounts_id IS NULL
       OR SYS_CONTEXT('USERENV', 'CLIENT_IDENTIFIER') IS NULL THEN
      RETURN;
    END IF;
    -- Check scope once per invocation; stop at the first permitted account.
    SELECT COUNT(*) INTO l_has_access
    FROM TABLE(apps.ebs_aidp_gl_access.allowed_accounts()) acc
    JOIN apps.gl_ledgers ledger ON ledger.ledger_id = acc.ledger_id
    WHERE ledger.chart_of_accounts_id = p_chart_of_accounts_id
      AND ROWNUM <= 1;
    IF l_has_access = 0 THEN RETURN; END IF;
    FOR qualifier IN (
-- BEGIN QUALIFIER QUERY
SELECT SAV.ID_FLEX_NUM, FFS.SEGMENT_NUM, SAV.APPLICATION_COLUMN_NAME,
       FFS.REQUIRED_FLAG, FFS.ENABLED_FLAG, SAV.SEGMENT_ATTRIBUTE_TYPE,
       SAV.ATTRIBUTE_VALUE
FROM apps.FND_SEGMENT_ATTRIBUTE_VALUES SAV
JOIN apps.FND_ID_FLEX_SEGMENTS FFS
  ON FFS.APPLICATION_ID = SAV.APPLICATION_ID
 AND FFS.ID_FLEX_CODE = SAV.ID_FLEX_CODE
 AND FFS.ID_FLEX_NUM = SAV.ID_FLEX_NUM
 AND FFS.APPLICATION_COLUMN_NAME = SAV.APPLICATION_COLUMN_NAME
WHERE SAV.APPLICATION_ID = 101
  AND SAV.ID_FLEX_CODE = 'GL#'
  AND SAV.ID_FLEX_NUM = p_chart_of_accounts_id
  AND SAV.ATTRIBUTE_VALUE = 'Y'
  AND FFS.ENABLED_FLAG = 'Y'
ORDER BY SAV.APPLICATION_COLUMN_NAME, SAV.SEGMENT_ATTRIBUTE_TYPE
-- END QUALIFIER QUERY
    ) LOOP
      l_row.id_flex_num := qualifier.id_flex_num;
      l_row.segment_num := qualifier.segment_num;
      l_row.application_column_name := qualifier.application_column_name;
      l_row.required_flag := qualifier.required_flag;
      l_row.enabled_flag := qualifier.enabled_flag;
      l_row.segment_attribute_type := qualifier.segment_attribute_type;
      l_row.attribute_value := qualifier.attribute_value;
      PIPE ROW(l_row);
    END LOOP;
    RETURN;
  END segment_qualifiers;
END ebs_aidp_gl_access;
/

SELECT name,type,line,position,text FROM user_errors WHERE name='EBS_AIDP_GL_ACCESS' ORDER BY type,sequence;
DECLARE n NUMBER; BEGIN
 SELECT COUNT(*) INTO n FROM user_objects WHERE object_name='EBS_AIDP_GL_ACCESS'
 AND object_type IN ('PACKAGE','PACKAGE BODY') AND status='VALID';
 IF n<>2 THEN RAISE_APPLICATION_ERROR(-20731,'GL access package did not compile; inspect USER_ERRORS'); END IF;
END;
/
