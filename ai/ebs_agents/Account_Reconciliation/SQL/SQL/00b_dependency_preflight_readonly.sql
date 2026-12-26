-- Connection: APPS. Read-only checks of installation prerequisites.
-- Compiler-internal dependencies in the baseline export are not install gates.
-- Seeded EBS/Oracle objects must already exist; this release does not recreate EBS.
SET DEFINE OFF
SET SERVEROUTPUT ON
WHENEVER SQLERROR EXIT FAILURE ROLLBACK
DECLARE
 n NUMBER; missing_count NUMBER:=0;
 PROCEDURE check_object(o VARCHAR2,nm VARCHAR2,t VARCHAR2) IS
 BEGIN
  SELECT COUNT(*) INTO n FROM all_objects WHERE owner=o AND object_name=nm
   AND (t='ANY' OR object_type=t) AND status='VALID';
  IF n=0 THEN DBMS_OUTPUT.PUT_LINE('Missing/invalid prerequisite: '||o||'.'||nm||' ['||t||']'); missing_count:=missing_count+1; END IF;
 END;
 PROCEDURE check_synonym(o VARCHAR2,nm VARCHAR2) IS
 BEGIN
  SELECT COUNT(*) INTO n FROM all_synonyms a JOIN all_objects b ON b.owner=a.table_owner AND b.object_name=a.table_name
   WHERE a.owner=o AND a.synonym_name=nm AND a.db_link IS NULL AND b.status='VALID';
  IF n=0 THEN DBMS_OUTPUT.PUT_LINE('Missing/unresolved local synonym: '||o||'.'||nm); missing_count:=missing_count+1; END IF;
 END;
BEGIN
 IF USER<>'APPS' THEN RAISE_APPLICATION_ERROR(-20701,'Use APPS connection'); END IF;
 check_object('AP','AP_CHECKS_ALL#','VIEW');
 check_object('AP','AP_INVOICES_ALL#','VIEW');
 check_object('AP','AP_INVOICE_DISTRIBUTIONS_ALL#','VIEW');
 check_object('AP','AP_INVOICE_PAYMENTS_ALL#','VIEW');
 check_object('AP','AP_SUPPLIERS#','VIEW');
 check_object('AP','AP_SUPPLIER_SITES_ALL#','VIEW');
 check_object('AP','AP_SYSTEM_PARAMETERS_ALL#','VIEW');
 check_object('APPLSYS','FND_FLEX_VALUES#','VIEW');
 check_object('APPLSYS','FND_FLEX_VALUES_TL#','VIEW');
 check_object('APPLSYS','FND_FLEX_VALUE_RULES#','ANY');
 check_object('APPLSYS','FND_FLEX_VALUE_RULE_LINES#','ANY');
 check_object('APPLSYS','FND_FLEX_VALUE_RULE_USAGES#','ANY');
 check_object('APPLSYS','FND_FLEX_VALUE_SETS#','ANY');
 check_object('APPLSYS','FND_ID_FLEX_SEGMENTS#','ANY');
 check_object('APPLSYS','FND_ID_FLEX_SEGMENTS#','VIEW');
 check_object('APPLSYS','FND_MO_PRODUCT_INIT#','ANY');
 check_object('APPLSYS','FND_RESPONSIBILITY#','ANY');
 check_object('APPLSYS','FND_SEGMENT_ATTRIBUTE_VALUES#','ANY');
 check_object('APPLSYS','FND_SEGMENT_ATTRIBUTE_VALUES#','VIEW');
 check_object('APPLSYS','FND_USER#','ANY');
 check_object('APPS','FND_PROFILE','PACKAGE');
 check_object('APPS','FND_USER_RESP_GROUPS_DIRECT','VIEW');
 check_object('APPS','FND_USER_RESP_GROUPS_INDIRECT','VIEW');
 check_object('APPS','PO_VENDORS','VIEW');
 check_object('AR','AR_ADJUSTMENTS_ALL#','VIEW');
 check_object('AR','AR_CASH_RECEIPTS_ALL#','VIEW');
 check_object('AR','AR_DISTRIBUTIONS_ALL#','VIEW');
 check_object('AR','AR_RECEIVABLE_APPLICATIONS_AL#','VIEW');
 check_object('AR','AR_SYSTEM_PARAMETERS_ALL#','VIEW');
 check_object('AR','HZ_CUST_ACCOUNTS#','VIEW');
 check_object('AR','HZ_CUST_ACCT_SITES_ALL#','VIEW');
 check_object('AR','HZ_PARTIES#','VIEW');
 check_object('AR','RA_CUSTOMER_TRX_ALL#','VIEW');
 check_object('AR','RA_CUST_TRX_LINE_GL_DIST_ALL#','VIEW');
 check_object('AR','RA_CUST_TRX_TYPES_ALL#','VIEW');
 check_object('FA','FA_ADDITIONS_B#','VIEW');
 check_object('FA','FA_ADJUSTMENTS#','VIEW');
 check_object('FA','FA_ASSET_HISTORY#','VIEW');
 check_object('FA','FA_BOOKS#','VIEW');
 check_object('FA','FA_BOOK_CONTROLS#','ANY');
 check_object('FA','FA_BOOK_CONTROLS#','VIEW');
 check_object('FA','FA_CATEGORY_BOOKS#','VIEW');
 check_object('FA','FA_DEPRN_DETAIL#','VIEW');
 check_object('FA','FA_DEPRN_PERIODS#','VIEW');
 check_object('FA','FA_TRANSACTION_HEADERS#','VIEW');
 check_object('GL','GL_ACCESS_SETS#','ANY');
 check_object('GL','GL_ACCESS_SET_ASSIGNMENTS#','ANY');
 check_object('GL','GL_CODE_COMBINATIONS#','ANY');
 check_object('GL','GL_CODE_COMBINATIONS#','VIEW');
 check_object('GL','GL_IMPORT_REFERENCES#','VIEW');
 check_object('GL','GL_JE_BATCHES#','VIEW');
 check_object('GL','GL_JE_HEADERS#','VIEW');
 check_object('GL','GL_JE_LINES#','VIEW');
 check_object('GL','GL_LEDGERS#','ANY');
 check_object('GL','GL_LEDGERS#','VIEW');
 check_object('GL','GL_PERIOD_STATUSES#','VIEW');
 check_object('HR','HR_ALL_ORGANIZATION_UNITS#','ANY');
 check_object('HR','HR_ALL_ORGANIZATION_UNITS#','VIEW');
 check_object('HR','HR_ORGANIZATION_INFORMATION#','ANY');
 check_object('HR','PER_ORGANIZATION_LIST#','ANY');
 check_object('HR','PER_SECURITY_PROFILES#','ANY');
 check_object('INV','ORG_ACCESS#','ANY');
 check_object('SYS','DUAL','ANY');
 check_object('SYS','ODCINUMBERLIST','TYPE');
 check_object('SYS','ODCIVARCHAR2LIST','TYPE');
 check_object('XLA','XLA_AE_HEADERS#','VIEW');
 check_object('XLA','XLA_AE_LINES#','VIEW');
 check_object('XLA','XLA_DISTRIBUTION_LINKS#','VIEW');
 check_object('XLA','XLA_EVENTS#','VIEW');
 check_object('XLA','XLA_SUBLEDGERS#','ANY');
 check_object('XLA','XLA_TRANSACTION_ENTITIES#','VIEW');
 check_synonym('APPS','FA_BOOK_CONTROLS');
 check_synonym('APPS','FND_FLEX_VALUE_RULES');
 check_synonym('APPS','FND_FLEX_VALUE_RULE_LINES');
 check_synonym('APPS','FND_FLEX_VALUE_RULE_USAGES');
 check_synonym('APPS','FND_FLEX_VALUE_SETS');
 check_synonym('APPS','FND_ID_FLEX_SEGMENTS');
 check_synonym('APPS','FND_MO_PRODUCT_INIT');
 check_synonym('APPS','FND_RESPONSIBILITY');
 check_synonym('APPS','FND_SEGMENT_ATTRIBUTE_VALUES');
 check_synonym('APPS','FND_USER');
 check_synonym('APPS','GL_ACCESS_SETS');
 check_synonym('APPS','GL_ACCESS_SET_ASSIGNMENTS');
 check_synonym('APPS','GL_CODE_COMBINATIONS');
 check_synonym('APPS','GL_LEDGERS');
 check_synonym('APPS','HR_ALL_ORGANIZATION_UNITS');
 check_synonym('APPS','HR_ORGANIZATION_INFORMATION');
 check_synonym('APPS','ORG_ACCESS');
 check_synonym('APPS','PER_ORGANIZATION_LIST');
 check_synonym('APPS','PER_SECURITY_PROFILES');
 check_synonym('APPS','XLA_SUBLEDGERS');
 check_synonym('PUBLIC','DUAL');
 IF missing_count>0 THEN RAISE_APPLICATION_ERROR(-20732,'Required EBS/Oracle prerequisites missing or invalid; see DBMS_OUTPUT'); END IF;
END;
/
-- Parse this EBS-version-sensitive reference before applying DDL.
SELECT security_group_id FROM APPS.FND_FLEX_VALUE_RULE_USAGES WHERE 1 = 0;
-- Metadata report: target DBA must verify direct privileges and grant authority.
-- APPS owner-qualified filtered views require grant authority over their dependencies.
SELECT table_schema,table_name,privilege,grantable FROM all_tab_privs
WHERE grantee='APPS' AND table_schema IN ('AIDP_EBS_MAP','AP','AR','FA','GL','XLA','HR','APPLSYS','INV')
ORDER BY table_schema,table_name,privilege;
-- APPS needs the direct mapping grant. The reader needs neither sensitive object.
-- No broad source-table grants or existing grant revocations are performed here.
