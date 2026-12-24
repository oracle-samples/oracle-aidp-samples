# Supplier Performance

Import `Supplier_Performance.aidp` into Oracle AI Data Platform (AIDP). The implementation guide
covers configuration and testing. Set up the database access below before the first run.

## What it does

A code-first Agent Hub agent for buyers and supplier managers. It answers questions about supplier
scorecards, on-time delivery and quality by item, exposure to outstanding orders and the assemblies that use
them, and candidate approved sources, from EBS Purchasing, Receiving, approved supplier lists and bills of
material. It plans each question against a fixed supplier ontology and validates the SQL before it runs.

## Prerequisites

- Oracle E-Business Suite with Purchasing, Receiving and Bills of Material. EBS release tested: 12.2.14.
- An AIDP workspace where you can create a code-based agent, AI compute, and Agent Hub for the end-user check.
- A read-only reader account and an Oracle Database external catalog over it (below).
- Two Credential Store entries:
  - `EBS_Catalog_Connection`, keys `Catalog` and `Schema` (below)
  - `EBS_AgentModel_Detail`, keys `OCI_MODEL_PROVIDER`, `MODEL_ID`, `OCI_COMPARTMENT_ID` and `OCI_ENDPOINT`,
    for an OCI Generative AI chat model your tenancy can call
- Dependency: `sqlglot==27.29.0` (`requirements.txt`). AIDP provides the agent toolkit, LangGraph and
  langchain-core.

## Reviewed agent export

- File: `Supplier_Performance.aidp`
- SHA-256: `e6b29d0135cd16eb491c2695de2161997a9672b4b1ddf3eb30b2ac2e395087b2`

Any change to the export requires a new review.

## Database access: use a read-only reader, not APPS

The agent writes SQL from a user's question. Its validator limits that SQL to the objects in the ontology,
but the database account behind the catalog is what actually limits what can be read. Use a dedicated
read-only account that can read only the 22 objects this agent uses.

Ask your EBS DBA to run the scripts in `sql/`, in order:

| Step | Script | Connect as | What it does |
|---|---|---|---|
| 1 | `01_create_reader_dba.sql` | a DBA | Create the reader first with a plain `CREATE USER` (the script handles no passwords). The script grants `CREATE SESSION` only and adds private synonyms so the agent's unqualified SQL resolves. On EBS 12.2, it enables editions for a reader that owns no objects yet; this can't be undone. |
| 2 | `02_grant_reader_apps.sql` | APPS | Grants `READ` on the 22 objects and nothing else. |
| 3 | `03_verify_reader.sql` | the reader | Fails unless the account is read-only, can read all 22 objects and cannot read `FND_USER`. |

- **EBS 12.2:** run the scripts in the run edition. After step 1 (which enables editions) and before
  step 2, register the reader as a custom schema. Use
  `../Account_Reconciliation/SQL/Schema_setup/register_read_app_secure.sql` as the example: replace
  `READ_APP_SECURE` with your reader account name throughout and run it as APPS in a dedicated session,
  under your online-patching procedure (Oracle E-Business Suite Developer's Guide, Release 12.2, custom
  schema registration).
  Some sites grant through `AD_ZD.GRANT_PRIVS`; your DBA can use it instead of the plain `GRANT` in step 2.
- **One reader for several EBS agents:** run each agent's step 1 and step 2 against the same account.
  Each agent's lists are self-contained; objects shared between agents are granted once.
- **Never grant** the EBS user table (`FND_USER`), HR people tables (`PER_*`), or bank and payment tables
  (`AP_BANK_ACCOUNTS*`, `IBY_*`) to this account for any agent.
- **Optional:** `AP_SUPPLIERS` also holds tax registration columns the agent doesn't use. To keep them out
  of reach, grant a view over only the columns the agent reads and point the synonym at that view.
- **Recommended:** a resource limit for the reader. Step 1 has a commented profile example.

Objects (all from `source_mappings.json`):

```
AP_SUPPLIERS                 AP_SUPPLIER_SITES_ALL        BOM_COMPONENTS_B
BOM_STRUCTURES_B             FND_ID_FLEX_SEGMENTS         FND_TERRITORIES_VL
HR_OPERATING_UNITS           MTL_CATEGORIES_B             MTL_CATEGORY_SETS_VL
MTL_ITEM_CATEGORIES          MTL_SYSTEM_ITEMS_B           ORG_ORGANIZATION_DEFINITIONS
PO_APPROVED_SUPPLIER_LIST    PO_ASL_STATUSES              PO_ASL_STATUS_RULES
PO_HEADERS_ALL               PO_LINES_ALL                 PO_LINE_LOCATIONS_ALL
PO_RELEASES_ALL              RCV_SHIPMENT_HEADERS         RCV_SHIPMENT_LINES
RCV_TRANSACTIONS
```

If you change `source_mappings.json`, update the list in all three scripts.

## Connect the agent

1. In AIDP, create an Oracle Database external catalog that connects as the reader account.
2. Create the Credential Store entry `EBS_Catalog_Connection` with two keys:
   - `Catalog`: the name of that external catalog
   - `Schema`: the reader account name (for example `EBS_AGENT_READER`)
3. Create the model entry `EBS_AgentModel_Detail` as the guide describes.

The agent reads both entries once per process: after changing either, redeploy the agent.

If the catalog entry it is missing or a key is empty, questions return a source
error instead of data.

## Trust boundary

Every user of a deployment sees every record the reader account can read, across all operating units
it can read. There is no per-user filtering. `ALLOWED_OU_IDS` (in `settings.py`, a tuple of operating unit IDs such as
`(204,)`; empty means every operating unit the reader can read) narrows the whole deployment, not individual
users. If the reader is shared with other agents, the account can also read the objects granted for them.
Per-user access needs secured views over the same objects (see the Account Reconciliation sample) and
entitlement tests with differently scoped users.

Share and rank answers for a named supplier depend on the model writing the cross-supplier SQL the prompt
asks for. The validator catches the wrong form only when the supplier column keeps its name, so check those
answers against EBS.

## Uninstall

1. In AIDP, delete the agent and its deployment.
2. Delete the external catalog and the Credential Store entries `EBS_Catalog_Connection` and
   `EBS_AgentModel_Detail`, unless another EBS agent uses them.
3. If no other agent uses the reader account, your DBA removes it: on EBS 12.2, first remove its custom
   schema registration under your online-patching procedure, then `DROP USER <reader> CASCADE`.
