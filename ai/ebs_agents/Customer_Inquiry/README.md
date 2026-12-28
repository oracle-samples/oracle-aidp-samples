# Customer Inquiry

Import `Customer_Inquiry.aidp` into Oracle AI Data Platform (AIDP). The implementation guide
covers configuration and testing. Set up the database access below before the first run.

## What it does

A code-first Agent Hub agent for customer service representatives. It follows an EBS sales order from its
lines to warehouse work, outbound deliveries and the last recorded stop, and answers questions across
orders, such as how many units a warehouse shipped to a customer in a month. For analytical questions it
writes SQL over a fixed fulfillment model, which the agent's validator checks before the query runs.

## Prerequisites

- Oracle E-Business Suite with Order Management and Shipping Execution. EBS release tested: 12.2.14.
- An AIDP workspace where you can create a code-based agent, AI compute running Python 3.10 or later, and
  Agent Hub for the end-user check.
- A read-only reader account and an Oracle Database external catalog over it (below).
- Two Credential Store entries:
  - `EBS_Catalog_Connection`, keys `Catalog` and `Schema` (below)
  - `EBS_AgentModel_Detail`, keys `OCI_MODEL_PROVIDER`, `MODEL_ID`, `OCI_COMPARTMENT_ID` and `OCI_ENDPOINT`,
    for an OCI Generative AI chat model your tenancy can call
- Dependency: `sqlglot==27.29.0` (`requirements.txt`). AIDP provides the agent toolkit and LangChain runtime.

## Reviewed agent export

- File: `Customer_Inquiry.aidp`
- SHA-256: `e90fabc2d38cb225eab6d9c4f6bdec644e6e9d9bddf663bea8ddc9c186e44a33`

Any change to the export requires a new review.

## Database access: use a read-only reader, not APPS

The agent writes SQL from a user's question. Its validator limits that SQL to the agent's model, but the
database account behind the catalog is what actually limits what can be read. Use a dedicated read-only
account that can read only the 21 objects this agent uses.

Ask your EBS DBA to run the scripts in `sql/`, in order:

| Step | Script | Connect as | What it does |
|---|---|---|---|
| 1 | `01_create_reader_dba.sql` | a DBA | Create the reader first with a plain `CREATE USER` (the script handles no passwords). The script grants `CREATE SESSION` only and adds private synonyms so the agent's unqualified SQL resolves. On EBS 12.2, it enables editions for a reader that owns no objects yet; this can't be undone. |
| 2 | `02_grant_reader_apps.sql` | APPS | Grants `READ` on the 21 objects and nothing else. |
| 3 | `03_verify_reader.sql` | the reader | Fails unless the account is read-only, can read all 21 objects and cannot read `FND_USER`. |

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
- **Recommended:** a resource limit for the reader. Step 1 has a commented profile example.

Objects (from `tracking_sources.json`, `source_mappings.json` and `catalog.py`):

```
HR_OPERATING_UNITS           HZ_CUST_ACCOUNTS             HZ_CUST_ACCT_SITES_ALL
HZ_CUST_SITE_USES_ALL        HZ_PARTIES                   HZ_PARTY_SITES
MTL_SYSTEM_ITEMS_KFV         OE_ORDER_HEADERS_ALL         OE_ORDER_HOLDS_ALL
OE_ORDER_LINES_ALL           OE_SYSTEM_PARAMETERS_ALL     ORG_ORGANIZATION_DEFINITIONS
WSH_DELIVERABLES_V           WSH_DELIVERY_ASSIGNMENTS     WSH_DELIVERY_DETAILS
WSH_DELIVERY_LEGS            WSH_LOCATIONS_V              WSH_LOOKUPS
WSH_NEW_DELIVERIES           WSH_TRIPS                    WSH_TRIP_STOPS
```

The receivables objects (`RA_CUSTOMER_TRX_ALL`, `RA_CUSTOMER_TRX_LINES_ALL`, `RA_CUST_TRX_TYPES_ALL`) are
not granted: in its default setup the agent does not answer invoice questions. If you set
`INVOICE_ACCESS_VIEW` (in `config.py`), the agent reads these three tables, so grant them as well. If you set `ORDER_ACCESS_VIEW` to your own view,
grant that view as well. If you change the source maps, update the list in all three scripts.

## Connect the agent

1. In AIDP, create an Oracle Database external catalog that connects as the reader account.
2. Create the Credential Store entry `EBS_Catalog_Connection` with two keys:
   - `Catalog`: the name of that external catalog
   - `Schema`: the reader account name (for example `EBS_AGENT_READER`)
3. Create the model entry `EBS_AgentModel_Detail` as the guide describes.

The agent reads both entries once per process: after changing either, redeploy the agent.

If the catalog entry it is missing or a key is empty, questions return
"The EBS catalog connection is not configured" instead of data.

## What's new in 1.0.0

- "Is order N on hold?" gets a direct yes or no from the order's current holds.
- "That customer" after an order question means the order's sold-to customer.
- An order number found in more than one operating unit gets a question back instead of a combined answer.
- Dates in a GROUP BY are grouped by day.

## Trust boundary

Every user of a deployment sees every order, delivery and customer the reader account can read, across
all operating units it can read. There is no per-user filtering. `ORDER_ACCESS_VIEW` applies only to reads
that start from the order header; stops and the customer, item, warehouse and operating-unit lookups are
not filtered by it. If the reader is shared with other agents, the account can also read the objects
granted for them. Per-user access needs secured views over every object above (see the Account
Reconciliation sample) and entitlement tests with differently scoped users.

## Uninstall

1. In AIDP, delete the agent and its deployment.
2. Delete the external catalog and the Credential Store entries `EBS_Catalog_Connection` and
   `EBS_AgentModel_Detail`, unless another EBS agent uses them.
3. If no other agent uses the reader account, your DBA removes it: on EBS 12.2, first remove its custom
   schema registration under your online-patching procedure, then `DROP USER <reader> CASCADE`.
