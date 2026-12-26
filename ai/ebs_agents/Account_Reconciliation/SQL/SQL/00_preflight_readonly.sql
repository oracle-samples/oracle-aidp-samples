-- Connection: APPS with dictionary access or an authorized DBA.
-- READ ONLY. Run as APPS with dictionary access or as an authorized DBA.
SET DEFINE OFF
SET LINESIZE 240
WHENEVER OSERROR EXIT FAILURE ROLLBACK
WHENEVER SQLERROR EXIT FAILURE ROLLBACK
SELECT owner,object_name,object_type,status FROM dba_objects
WHERE owner IN ('APPS','READ_APP_SECURE') AND object_name IN ('AIDP_ARC_SEC_CFG','AIDP_ARC_SEC_PKG','AIDP_ARC_LEDGER_KEYS','AIDP_ARC_LEDGER_VISIBLE','AIDP_ARC_ACCOUNT_KEYS','AIDP_ARC_ACCOUNT_ALLOWED','AIDP_ARC_V01','AIDP_ARC_V02','AIDP_ARC_V03','AIDP_ARC_V04','AIDP_ARC_V06','AIDP_ARC_V07','AIDP_ARC_V08','AIDP_ARC_V09','AIDP_ARC_V10','AIDP_ARC_V11','AIDP_ARC_V12','AIDP_ARC_V14','AIDP_ARC_V16','AIDP_ARC_V17','AIDP_ARC_V18','AIDP_ARC_V19','AIDP_ARC_V20','AIDP_ARC_V21','AIDP_ARC_V27','AIDP_ARC_V31','AIDP_ARC_V32','AIDP_ARC_V33','AIDP_ARC_V36','AIDP_ARC_V39','AIDP_ARC_V40','AIDP_ARC_V41','AIDP_ARC_V05','AIDP_ARC_V13','AIDP_ARC_V15','AIDP_ARC_V24','AIDP_ARC_V25','AIDP_ARC_V28','AIDP_ARC_V30','AIDP_ARC_V34','AIDP_ARC_V35','AIDP_ARC_V38','AIDP_ARC_V46','AIDP_ARC_V22','AIDP_ARC_V29','AIDP_ARC_V37','AIDP_ARC_V45','AIDP_ARC_V23','AIDP_ARC_V42','AIDP_ARC_V43','AIDP_ARC_V44') ORDER BY owner,object_name;
-- Any existing names require a separate reviewed migration. Do not replace them.
SELECT owner,object_name,object_type,status FROM dba_objects WHERE
(owner='AIDP_EBS_MAP' AND object_name='AIDP_EBS_USER_MAP') OR
(owner='APPS' AND object_name IN ('EBS_AIDP_GL_ACCESS','FND_PROFILE','FND_USER','AIDP_ARC_SESSION_MAPPED'));
SELECT username FROM all_users WHERE username IN ('APPS','READ_APP_SECURE','AIDP_EBS_MAP');

SELECT owner,object_name,object_type,status FROM dba_objects WHERE object_name='AIDP_ARC_SYNONYM_GUARD';
SELECT object_owner,object_name,policy_name,pf_owner,function FROM dba_policies WHERE policy_name='AIDP_ARC_IDENTITY' ORDER BY object_owner,object_name;
