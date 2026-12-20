---
Title: Deploy the FMD Framework
Description: Learn how to deploy the Fabric Metadata-Driven Framework (FMD) in Microsoft Fabric, including prerequisites, setup, and configuration.
Topic: how-to
Date: 07/2025
Author: edkreuk
---

# Deploy the FMD Framework

![FMD Overview](/Images/FMD_Overview.png)

This article describes how to deploy the Fabric Metadata-Driven Framework (FMD) in Microsoft Fabric. Follow these steps to configure your environment, set up required connections, and apply deployment settings.

## 📦 Installation

### Prerequisites

Before you begin, ensure the following prerequisites are met in the Admin Portal:
- Contributor role is assigned on the target capacity or capacities.

### Prerequisite: Enable access in the Fabric Admin portal

Sign in to the Fabric admin portal. You need to be a Fabric admin to see the tenant settings page.
Make sure the following settings are enabled:
**Microsoft Fabric settings:**
- Users can create Fabric items.
**Workspace settings:**
- Create Workspaces

Select the switch for the type of admin APIs you want to enable:
**Developer settings:**
- Service principals can create workspaces, connections, and deployment pipelines
- Service principals can call Fabric public APIs
**Admin API settings:**
- Service principals can access read-only admin APIs
- Service principals can access admin APIs used for update

> [!NOTE]
> In case you need to use a **security group**, add the security group to the settings above.
> Add Workspace identity (after deployment) or Service Principal to the security groups.


### Workspace identity or Service Principal used for execution must have the following role assigned:
- Workspace Contributor role on the workspace (Workspace Identity is automatically assigned during deployment, Service principal must be assigned manually)
- Workspace identity or Service Principal must be added to the correct security groups which have been assigned in the Prerequisite step

## Deployment steps

### 1. Download deployment assets

Download the deployment notebook from the setup folder to your local machine:

- `NB_SETUP_FMD.ipynb` – Automates artifact creation for FMD_FRAMEWORK in Fabric, based on your configuration.

### 2. Create required connections

Set up the following connections and note their Connection IDs for later configuration:

| Connection name              | Connection type            | Authentication                                    |Remarks |
|------------------------------|----------------------------|---------------------------------------------------|--------|
| CON_FMD_FABRIC_PIPELINES     | Fabric Data Pipelines      | OAuth2/Service Principal/Workspace Identity       |  Connection is automatically created during deployment      |
| CON_FMD_FABRIC_SQL           | Fabric SQL database        | OAuth2                        |  See below: cannot be created before the first deployment run      |
| CON_FMD_FABRIC_NOTEBOOKS     | Fabric Notebooks           | OAuth2/Service Principal/Workspace Identity       |  For future use     |

> [!IMPORTANT]
> **`CON_FMD_FABRIC_SQL` cannot be created at this point.** A Fabric SQL database connection has to name an existing database, and `SQL_FMD_FRAMEWORK` is created by the deployment in step 5. So the order is:
>
> 1. Run the deployment (step 5). It creates the database. Every activity that needs this connection is left without one.
> 2. Create `CON_FMD_FABRIC_SQL` against the now existing `SQL_FMD_FRAMEWORK`, in the workspace `<domain_name> CONFIGURATION`.
> 3. **Run the deployment a second time**, so the pipelines are redeployed with the connection bound.
>
> The second run is not optional. Until it happens, Fabric writes the lookup error into the pipelines' `externalReferences.connection` field, marks all five audit activities `"state": "Inactive"` with `"onInactiveMarkAs": "Succeeded"`, and every pipeline then reports success while `logging` never receives a row. Nothing fails and nothing warns.

If you use Azure Data Factory Pipelines, create this additional connection:

| Connection name              | Connection type            | Authentication                                    |Remarks |
|------------------------------|----------------------------|---------------------------------------------------|--------|
| CON_FMD_ADF_PIPELINES        | Azure Data Factory         | OAuth2  or Service Principal                      |You must add the Service Principal to the workspace_roles_code.        |         |

### 3. Create a configuration workspace

- Create a new workspace (for example, `FMD_FRAMEWORK_CONFIGURATION`).
- Import the deployment notebook into the workspace (ensure you are in the Fabric Experience):
  - `NB_SETUP_FMD.ipynb`
  > [!NOTE]
> Make sure you set Set Spark session timeout to at least 1 hour in the workspace settings/Data Engineering/Jobs .

![Fabric Experience](/Images/FMD_Fabric_Experience.png)

### 4. Configure deployment settings

Open `NB_SETUP_FMD.ipynb` and navigate to the configuration cell. Update the following parameters as needed.

#### Key configuration parameters

**Framework settings**

> [!NOTE]
> Fabric Administrator Role is required to create a domain. Otherwise, disable domain creation in the next step.


**Framework settings**  

```python
assign_icons = True                       # Set to True to assign default icons to workspaces; set to False if you have already assigned custom icons
load_demo_data = True                     # Set to True if you want to load the demo data, otherwise set to False
lakehouse_schema_enabled = True           # Set to True if you want to use the lakehouse schema, otherwise set to False

driver = '{ODBC Driver 18 for SQL Server}'# Change this if you use a different driver
overwrite_variable_library = True         # By default the Library is overwritten, change this to "False" if you have custom changes
deploy_data_pipelines = True              # Nothing will be updated, only the process is faster. For new deployments always set to True
deploy_notebooks = True                   # Nothing will be updated, only the process is faster. For new deployments always set to True
```

Workspace icon assignment requires workspace Admin permissions. `NB_UTILITIES_SETUP_FMD` contains the metadata, icon preview, and image-conversion helpers used by both setup notebooks. Icon updates poll asynchronous operations for up to 20 minutes and raise failures instead of silently continuing.

With `load_demo_data = True`, setup registers and creates the `in.customer` and WideWorldImporters `demo_Purchasing.PurchaseOrders` demo tables. The purchase-order sample includes intentional bad records; run `demodata/SilverDataQualityRules_demo_PurchaseOrders.sql` against `SQL_FMD_FRAMEWORK` to register rules that demonstrate quarantine and warning results. See `demodata/demo_Purchasing_PurchaseOrders.csv` for the sample rows.

It also creates `demo_Sales.Orders`, a 12-row synthetic sample matching WideWorldImporters `Sales.Orders` (sales order headers). Setup registers its Bronze/Silver cleansing rules from `demodata/CleansingRules_demo_Sales_Orders.sql`. See **Sales order cleansing demo** below for generating report observations.

**Keyvault settings**  
For future use.
```python
key_vault_uri_name='val_key_vault_uri_name'
key_vault_tenant_id='val_key_vault_tenant_id'
key_vault_client_id='val_key_vault_client_id'
key_vault_client_secret='val_key_vault_client_secret'
```

**Capacity settings**  
  Specify the unique name for the capacity:

  ```python
  capacity_name_dvlm = 'Name of your capacity'
  reassign_capacity= True                 # Set to False if you don't want to reassign the capacity to an existing workspace in case you set the capacity manually
               
  ```

**Domain settings**

Define the name for the Main Domain, and you can add 1 or more business domains.


```python
framework_post_fix= ''                              # post fix to be added at the end of workspace for example INTEGRATION CODE(D) FMD
if framework_post_fix != '':
   framework_post_fix= ' '+ framework_post_fix      #If empty leave as is else add a space before for better visibility

##Domains
create_domains=  True                               # If you do not have a Fabric Admin role, you need to set this option to False. For domain creation the Fabric Admin role is needed
domain_name='INTEGRATION'                           # Main Domain for Integration for example INTEGRATION CODE(D) 

domain_contributor_role = {"type": "Contributors","principals": [{"id": "00000000-0000-0000-0000-000000000000","type": "Group"}  ]}  # Which group(Object ID) can add or remove workspaces to this domain

##Connections
connection_fabric_datapipelines_name='CON_FMD_FABRIC_PIPELINES'
connection_fabric_notebooks_name='CON_FMD_FABRIC_NOTEBOOKS'
connection_fabric_database_name='CON_FMD_FABRIC_SQL'
connection_fabric_adf_name='CON_FMD_ADF_PIPELINES'
connection_role =  {"role": "owner","principals": [{"id": "00000000-0000-0000-0000-000000000000","type": "Group"}  ]}  # Which group(Object ID) can add or remove workspaces to this domain
```
You need to create workspace roles for the different workspaces:

> [!NOTE]
> The id of the User, Group or Service Principal is the Object ID in Microsoft Entra ID. For a Service Principal, you can find the Object ID in the Azure Portal under 'Enterprise applications'. Don't use the Object ID of the App Registration.'

> [!NOTE]
> If you are deploying on your own and have no groups or service principals to add, set them to an empty list, as the comment in the cell already suggests. The deployer already owns the workspaces it creates, so nothing is lost:
> ```python
> workspace_roles_code = []
> workspace_roles_data = []
> ```
> Leaving an id in place that does not resolve in your tenant makes workspace creation fail.

> [!IMPORTANT]
> **`workspace_roles_configuration` does not exist.** `NB_SETUP_FMD.ipynb` defines only `workspace_roles_code` and `workspace_roles_data`, and the cell that creates the configuration workspace assigns `workspace_roles_data` to it. Setting `workspace_roles_configuration`, as the example below still shows, has no effect on anything.

workspace_roles_code
workspace_roles_data
workspace_roles_configuration

Check the examples below
```python

# Replace placeholder IDs with real Object IDs from Microsoft Entra ID.
# Use "Group", "User" or "ServicePrincipal" for "type" as appropriate.

workspace_roles_code = [
    {
        "principal": {"id": "00000000-0000-0000-0000-000000000000", "type": "Group"},
        "role": "Member"
    },
    {
        "principal": {"id": "00000000-0000-0000-0000-000000000000", "type": "ServicePrincipal"},
        "role": "Contributor"
    }
]

workspace_roles_data = [
    {
        "principal": {"id": "00000000-0000-0000-0000-000000000000", "type": "Group"},
        "role": "Member"
    },
    {
        "principal": {"id": "00000000-0000-0000-0000-000000000000", "type": "Group"},
        "role": "Admin"
    }
]

workspace_roles_configuration = [
    {
        "principal": {"id": "00000000-0000-0000-0000-000000000000", "type": "Group"},
        "role": "Contributor"
    }
]
```

**Workspace configuration**  
```python
##### DO NOT CHANGE UNLESS SPECIFIED OTHERWISE, FE ADDING NEW ENVIRONMENTS ####
# Define settings for each environment (add more environments as needed)
environments = [
    {
        'environment_name': 'development',                                     # Name of target environment
        'workspaces': {
            'data': {
                'name': domain_name + ' DATA (D)' + framework_post_fix,       # Name of target data workspace for development
                'roles': workspace_roles_data,                                # Roles to assign to the workspace
                'capacity_name': capacity_name_dvlm                           # Name of target data workspace capacity for development
            },
            'code': {
                'name': domain_name + ' CODE (D)' + framework_post_fix,       # Name of target code workspace for development
                'roles': workspace_roles_code,                                # Roles to assign to the workspace
                'capacity_name': capacity_name_dvlm                           # Name of target code workspace capacity for development
            },
        }
    },
    {
        'environment_name': 'production',                                      # Name of target environment
        'workspaces': {
            'data': {
                'name': domain_name + ' DATA (P)' + framework_post_fix,       # Name of target data workspace for production
                'roles': workspace_roles_data,                                # Roles to assign to the workspace
                'capacity_name': capacity_name_prod                           # Name of target data workspace capacity for production
            },
            'code': {
                'name': domain_name + ' CODE (P)' + framework_post_fix,       # Name of target code workspace for production
                'roles': workspace_roles_code,                                # Roles to assign to the workspace
                'capacity_name': capacity_name_prod                           # Name of target code workspace capacity for production
            },
        }
    }
]
```
**Repo Configuration**

Location of the FMD Framework repository. Unless you have a forked version, do not change these settings. If you want to use another branch, you can change the branch name to your own branch.
  ```python
#FMD Framework code
##### DO NOT CHANGE UNLESS SPECIFIED OTHERWISE ####
repo_owner = "edkreuk"              # Owner of the repository
repo_name = "FMD_FRAMEWORK"         # Name of the repository
branch = "main"                     #"main" is default                    
folder_prefix = ""
###################################################
```

### 5. Run the deployment

Execute the **notebook** to apply your configuration and deploy the framework.

### Silver data quality reporting

The setup notebook also deploys the **SM_FMD_DATA_QUALITY** semantic model and **FMD Data Quality** Power BI report into the configuration workspace, after deploying the database. The report has three pages: estate overview, quality trends, and entity/rule detail. It covers Silver entities registered in this framework, not all data in the tenant.

Every report page uses the FMD cover as wallpaper behind a teal (`#0F766E`) canvas at 30% transparency, with an enlarged upper-left logo. Labels use at least 14 pt and secondary text/status accents use mid navy (`#0B2A4A`).

Configure these settings in `NB_SETUP_FMD.ipynb`:

```python
deploy_data_quality_reporting = True
```

The model uses DirectQuery against five `reporting.vw_DataQuality*` views in `SQL_FMD_FRAMEWORK`; setup substitutes the actual provisioned SQL server and database, not their display-name aliases. No passwords, tokens, or environment-specific source IDs are stored in the model or report.

**Connection prerequisites and first deployment**

Reporting deployment needs only the provisioned SQL server and database name: it does not require a connection ID, discover or create cloud connections, or explicitly bind the model to a connection. Fabric manages the model's source connection.

The deploying identity needs workspace Contributor access. After deployment, check the semantic model's **Settings > Gateway and cloud connections** and configure credentials if Fabric requires them. The identity used to query SQL needs `SELECT` on the reporting views. Service principals and managed identities also require the applicable tenant settings and supported authentication. Setup neither creates reporting credentials nor grants SQL access.

**Deployment and upgrades**

Setup creates or updates the model first with the actual SQL server and database, then creates or updates the report with the actual model ID and verifies the report's model reference. Reruns preserve the existing item IDs. Duplicate item names/types, permission errors, and failed asynchronous operations stop deployment instead of silently omitting reporting. Deployment does not verify SQL credentials or successful query execution: open the report and confirm live results after setup.

The local Power BI project is `src\RPT_FMD_DATA_QUALITY.pbip`, bound to the colocated `SM_FMD_DATA_QUALITY.SemanticModel` folder. Its SQL parameters contain deliberate deployment placeholders; replace them with a development database when opening the model locally. Setup replaces them only in its deployment payload.

**Reading and sharing the report**

Estate overview separates current rule coverage from latest recorded observations. A rule with no results is shown as **Never Evaluated**, not healthy. Latest results are per entity/rule across all history, not proof that a complete pipeline run succeeded; conflicting observations at the latest timestamp are **Ambiguous**.

Date filters affect historical evaluations, not the current configuration/latest-observation snapshot. Timestamps use **database time**. Row-rule checks and violations count a record once per evaluated rule, not distinct records. Table-level `row_count` breaches are shown separately and excluded from row-rate calculations. Invalid counters and unknown statuses are exposed as audit-data issues, and corrupt audit rows cannot contribute to the pass-rate numerator. Historical detail preserves the logged status even when an audit-data issue makes the observation unreliable. Repeated identical audit rows retain their recorded evaluation count.

The model does not add row-level security or inherit each viewer's source-system permissions. Restrict its audience appropriately: entity names, rule configuration, and audit details can be sensitive. Grant report/model access through the configuration workspace or a Power BI app, and grant Build permission only to users who need to create their own reports.

### Data cleansing logging and reporting

**DCR-000: Standardized Data Cleansing Observability.** Cleansing reporting is a capability of the FMD control plane, not a separate implementation in each notebook or pipeline. Reusable cleansing components generate consistent telemetry for centralized reporting used by technical operations and business data stewardship.

Bronze and Silver loaders record each attempted cleansing rule through `logging.sp_AuditCleansing` into `logging.CleansingExecution`. Each row includes the configured function, columns and parameters, immutable rule snapshot/hash, ordinal, layer/entity, run context, status, invocation duration and immediate error details. Retries remain separate attempts. Default auditing remains execution-only and adds no Spark actions solely for logging. Opt-in exact record measurement adds Spark work and stores aggregate counts and validation configuration, never source records or before/after record values.

Cleansing in Bronze and Silver is separate from Silver Data Quality. Bronze never loads the Silver DQ notebook. Cleansing uses only its explicitly associated validation definitions for before/after measurements and never applies DQ severity, quarantines records or writes DQ audit rows. Silver loads and executes its DQ process after cleansing, with independently retrieved rules and `logging.sp_AuditDataQuality` logging. Both processes reuse pure row predicates from `NB_FMD_UTILITY_FUNCTIONS`; sharing predicate semantics does not execute either process.

**Applied** means the function returned a DataFrame, not that deferred Spark evaluation or the eventual table write succeeded. **Error** means an immediate configuration or invocation failure; subsequent Spark failures remain in the existing notebook/pipeline logs. Duration excludes audit serialization/SQL logging and downstream Spark work. Invalid configuration now fails explicitly instead of skipping an invalid rule; an unparseable top-level configuration is recorded with ordinal `0`. If audit persistence fails, a successful invocation fails explicitly; an already-failing rule keeps its original exception and adds the audit failure as diagnostic context.

Deploy the updated SQL database, utility notebook, both loaders, cleansing notebook and Silver DQ notebook together. Existing callers of `handle_cleansing_functions` can omit the optional audit callback and retain its DataFrame return contract. Empty cleansing configurations produce no audit attempts.

Setup can also create or update **SM_FMD_DATA_CLEANSING** and **FMD Data Cleansing** in the configuration workspace:

```python
deploy_data_cleansing_reporting = True
```

This setting controls reporting deployment only; it does not disable loader auditing. The DirectQuery model reads four `reporting.vw_Cleansing*` views with Entity, Rule and Date dimensions. The report provides **Cleansing Overview**, **Cleansing Rule Analysis**, **Data Quality and Stewardship**, and **Cleansing Execution Details** pages with synchronized date/layer slicers and function/status/run/domain/measurement-status filters in the filter pane. Application rate is Applied attempts divided by all attempts, not a data-quality score or overall pipeline-success rate. No attempts produces a blank rate; an all-error selection produces zero. Timestamps follow database time; totals include repeated attempts. Missing/deleted entities and changed rule snapshots remain visible.

| Page | Audience | Available cleansing telemetry |
|---|---|---|
| Cleansing Overview | Platform operations and data governance | Evaluated/modified observations, cleansing rate, paired quality scores, observed failed runs, trends, domain operations, functions and datasets ranked by cleansing rate |
| Cleansing Rule Analysis | Data engineers | Application statistics, modifications, correction rate, errors and invocation duration by dataset, layer, function and rule ordinal |
| Data Quality and Stewardship | Data stewards and domain owners | Unresolved observations, correction outcomes, paired quality trends, measurement coverage and domain/dataset breakdowns; Silver DQ remains a separate process |
| Cleansing Execution Details | Data engineers and operations | Attempt history, pipeline/notebook run IDs, configuration snapshots, rule results, error/measurement details and aggregate outcomes |

**Cleansing Rate (%)** divides modified observations by evaluated observations across measured attempts; it is not a distinct-record rate. **Failed Cleansing Runs** counts distinct nonblank notebook runs with a recorded invocation or measurement error, not unlogged downstream Spark or pipeline failures. The execution page exposes run IDs for tracing to Fabric; it does not import pipeline activity history.

The report explicitly marks unsupported metrics rather than inventing values: rejected records/references (cleansing is row-preserving), record-level repeated corrections, open-issue lifecycle, severity, SLA compliance, data-product ownership and recurring upstream issues. Unresolved observations are neither rejected records nor distinct open issues. The existing aggregate audit does not identify individual records across runs.

All pages share the Data Quality report's FMD cover wallpaper, teal (`#0F766E`) canvas at 30% transparency, upper-left logo, typography, white KPI panels and mint/teal navigation. Page headings, explanatory text and footers are white and left-aligned; labels inside white panels retain their dark colors for contrast. Status colors remain consistent: Applied uses green, Error uses red and Unknown uses navy.

**Record outcomes and stewardship.** Exact measurement requires stable, unique, non-null record keys and a row-preserving transformation. **Affected Records** counts records whose configured columns changed. **Corrected Records** counts changed records passing every explicitly associated DQ validation after cleansing. **Unresolved Records** counts all records still failing any associated validation afterwards; it is not restricted to changed records. Without explicit DQ associations, affected counts can be measured but correction and unresolved outcomes remain unknown.

Paired validation evaluates exactly the same associated DQ rules against the same record population before and after the cleansing rule. **Quality Before (%)** and **Quality After (%)** are pass rates for that validation set, not estate-wide quality scores. **Quality Improvement (pp)** is their percentage-point difference; negative values mean deterioration. Aggregated rates use only attempts with both paired results, weighted by their evaluated populations. Correction rate uses only affected populations with known correction outcomes.

Report totals are **record observations per rule attempt**, not distinct source records across rules, retries or executions. A record can contribute multiple times. Measurement coverage shows how many attempts have exact comparison; disabled, unsupported and failed measurements must not be interpreted as zero corrections. Blank outcomes mean unknown or unmeasured, while measured zero is a real observation. Domain and measurement/validation configuration are captured with the execution for historical traceability. These measurements materialize the comparison, but do not certify a subsequent Delta table write or overall pipeline success.

**Enable exact measurement per entity.** Configure `integration.CleansingObservability` through `integration.sp_UpsertCleansingObservability`. No configuration row, or `Enabled = 0`, leaves Spark measurement disabled. Choose the registered Bronze or Silver entity ID and explicitly assign a business domain. `ValidationRules` is a JSON array associating a 1-based cleansing rule ordinal with its DQ validations; repeated ordinals are invalid. After defining `@YourSilverEntityId`, for example:

```sql
EXEC integration.sp_UpsertCleansingObservability
    @EntityLayer = 'Silver',
    @EntityId = @YourSilverEntityId,
    @Enabled = 1,
    @DomainName = N'Sales',
    @ValidationRules = N'[
      {"ordinal":2,"rules":[
        {"RuleName":"Backorder flag present","RuleType":"not_null",
         "Columns":"IsUndersupplyBackordered","Parameters":null}
      ]}
    ]';
```

Inline validation definitions work for either layer. Silver associations can instead reference an active configured DQ rule using `{"DataQualityRuleId":17}` inside `rules`; replace the example ID with the actual rule ID. This references a definition, not a DQ execution or result. Supported record-level validation types are `not_null`, `unique`, `range`, `regex`, `accepted_values`, `length`, and `custom_expression`. The shared utility predicate evaluator supplies consistent validation semantics without DQ processing. Table-level `row_count` validation is unsupported for record outcomes.

Primary keys come from the linked `BronzeLayerEntity.PrimaryKeys`, including for Silver measurements. Missing/duplicate/null keys, changed key values or types, added/dropped records, missing configured columns and unsupported validations produce **Unsupported** measurement with null counts. Configuration, Spark or validation execution errors produce **Error**, are audited explicitly and are raised. Column values use null-safe comparison; changing a configured column's data type counts that population as affected. Baselines are materialized before comparison, and temporary persisted DataFrames are released after measurement.

Both artifacts are listed in `config\item_deployment.json`. Setup deploys them once through the dedicated cleansing reporting path after SQL deployment; the generic semantic-model/report loops skip these entries to preserve their verified source parameters, report binding and reporting toggle.

Setup substitutes the provisioned SQL server/database in the deployment payload, creates or updates the model before the report, preserves existing item IDs and verifies the report's model reference. Duplicate matching items, permission errors, failed asynchronous operations and binding mismatches stop reporting deployment. It does not configure SQL credentials or verify live queries.

The deploying identity needs workspace Contributor access. The loader's SQL identity needs `EXECUTE` on `logging.sp_AuditCleansing`; the reporting source identity needs `SELECT` on the four reporting views. Configure credentials under the semantic model's **Settings > Gateway and cloud connections** if required by Fabric. Setup does not grant these permissions. No row-level security is added, and source-system permissions are not inherited: limit model/report access appropriately, because configuration parameters and error text can be sensitive. Grant Build permission only when required.

For local development, open `src\RPT_FMD_DATA_CLEANSING.pbip`, bound to the colocated semantic model. Replace its deliberate SQL source placeholders with a development database before querying locally. Keep production credentials and environment-specific values out of source control. After deployment, open all four pages and verify live data and filters in the development workspace before sharing the report.

`tests\cleansing_outcomes_validation.dax` provides development-model checks for domain/status breakdowns, unmeasured outcomes and empty selections. Compare its measured totals with the reporting view under the same filters before sharing the report.

### Sales order cleansing demo

The companion `demodata\demo_Sales_Orders.csv` uses the 16 columns of WideWorldImporters `Sales.Orders`, not AdventureWorks `Sales.SalesOrderHeader`. Values are invented demo data, with mixed case, surrounding/repeated spaces, blank text, missing flags and raw ISO date/timestamp strings. Order IDs are unique so the sample can pass Bronze's primary-key checks.

1. Deploy this revision with `load_demo_data = True` and `deploy_data_cleansing_reporting = True`. Set the setup notebook's repository `branch` to the branch containing these demo assets when testing before merge. Setup creates the source Delta table and registers its entities, five Bronze rules and two Silver rules. It does not run the ingestion pipelines automatically.
2. Run `PL_FMD_LOAD_ALL` in the development CODE workspace with `ScheduleGroupName = Demo Sales Cleansing` and the matching `Data_WorkspaceGuid`. The script adds only this sales entity to that group so the demo does not ingest other registered entities. Both order demo files have unique primary keys, as required by Bronze. Other work already queued in the workspace can still be processed; use an isolated development environment.
3. Open **FMD Data Cleansing**, select the `demo_Sales.Orders` entity and the current application date, then inspect both layers. The first successful pass records seven **Applied** rule invocations, not seven observations per input row. Bronze uppercases purchase-order references, trims/collapses spaces, converts blank text to null, fills text defaults and parses dates/timestamps. Silver title-cases comments/delivery instructions and defaults a missing backorder flag to `0`. Compare Landing Zone, Bronze and Silver data to show the actual value changes; record values are not copied into the report.

Once setup has registered the sales entity, `demodata\CleansingRules_demo_Sales_Orders.sql` can also be rerun manually in `SQL_FMD_FRAMEWORK`. The script replaces only this demo's rule lists and preserves schedule-group membership on reruns. If multiple demo environments share the database, set its `@DataWorkspaceGuid` to select one; ambiguous matches fail before any rules are changed.

For a genuine **Error** observation, change `@IncludeErrorDemo` to `1` in the SQL script, execute it and rerun the isolated demo pipeline. Silver's final, intentionally unregistered function fails immediately and is audited; this is an expected failed demo run, not a successful load. Restore the flag to `0`, execute the script and retry to restore normal processing. Do not enable this scenario in shared/production workloads.

SQL configuration by itself does not populate the report. Observations come from actual loader invocations, timestamped when the demo runs, not from the sample's order dates. Reruns add observations rather than rewriting history; unchanged data can be skipped by normal queue/change processing. No audit rows are fabricated or backdated.

### Schedule group upgrades

Redeploy the framework database and pipelines together using `NB_SETUP_FMD.ipynb`. The updated DACPAC creates `integration.ScheduleGroup` and `integration.ScheduleGroupEntity`, updates `execution.vw_LoadSourceToLandingzone`, and runs this initialization automatically after schema deployment:

```sql
EXECUTE [integration].[sp_InitializeDefaultScheduleGroup];
```

The procedure is safe to rerun: it creates the `Default` group if needed and adds missing memberships for **all** landing-zone entities, including inactive entities, without deleting custom groups or memberships. The insert trigger `integration.tr_LandingzoneEntity_DefaultScheduleGroup` automatically assigns every new entity to `Default`, including direct SQL inserts and multi-row inserts. It creates the default group if needed and writes memberships in the entity's transaction, so rolling back the insert also rolls back its memberships. The two landing-zone entity upsert procedures also maintain default membership.

With the trigger enabled, SQL inserts that return generated IDs must use `OUTPUT ... INTO` rather than a bare `OUTPUT` clause. Bulk-copy tools that bypass triggers must enable their fire-triggers option; otherwise, run initialization afterward.

All landing-zone lookups now require `ScheduleGroupName`. Pipeline parameters default to `Default`, so callers that omit the parameter continue loading the same active entities after initialization. For previously saved runs or schedules that explicitly pass an empty string, change the value to `Default`. Bronze and Silver are unchanged.

To load a subset, create the group, add its entities, and pass the group name as `ScheduleGroupName`:

```sql
EXECUTE [integration].[sp_UpsertScheduleGroup] @ScheduleGroupName = N'Hourly';
EXECUTE [integration].[sp_UpsertScheduleGroupEntity] @LandingzoneEntityId = 42, @ScheduleGroupName = N'Hourly';
```

Both procedures are idempotent and return the affected row. `sp_UpsertScheduleGroup` creates a group by name, or renames it when `@ScheduleGroupId` is supplied. It cannot rename `Default`, because new entities are always assigned to that group. `sp_UpsertScheduleGroupEntity` adds the membership once per `(LandingzoneEntityId, ScheduleGroup)` pair and fails if the entity or group does not exist. An unknown group or a group with no active entities returns no entities; it does not fall back to loading everything. Names containing apostrophes are escaped in lookup queries.

After changing SQL sources, rebuild and copy the deployment artifact:

```powershell
dotnet build src\Config_Database\SQL_FMD_FRAMEWORK.sqlproj -c Release
Copy-Item src\Config_Database\bin\Release\SQL_FMD_FRAMEWORK.dacpac src\SQL_FMD_FRAMEWORK.SQLDatabase\SQL_FMD_FRAMEWORK.dacpac
```

Lookup filtering can be checked locally with `python -m unittest discover -s tests -p "test_schedule_group_lookups.py"`. After deployment, run `tests\schedule_groups.sql` against a development configuration database to check initialization, repeat execution, registration, direct and multi-row inserts, transactional rollback, and view membership. The SQL checks roll back their changes.

---

Check out the [FMD Framework](https://fmd-framework-documentation.vercel.app/) documentation for more information and detailed guidance on using the FMD Framework and how to load demo data.




