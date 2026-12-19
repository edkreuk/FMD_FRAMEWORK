# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# MARKDOWN ********************

# # FMD Load Bronze to Silver Notebook
# 
# ## Overview
# This notebook handles the data transformation and loading process from the Bronze layer to the Silver layer in the FMD framework. It implements Slowly Changing Dimension (SCD) Type 2 logic to track historical changes while applying data quality checks and cleansing rules.
# 
# ## Key Features
# - **SCD Type 2 Implementation**: Maintains complete history of records with versioning and temporal tracking
# - **Change Detection**: Uses hashed columns to identify inserts, updates, and deletes
# - **Data Quality & Cleansing**: Applies configurable cleansing rules from the framework database
# - **Soft Deletes**: Marks deleted records with IsDeleted flag while preserving history
# - **Temporal Tracking**: Maintains RecordStartDate, RecordEndDate, RecordModifiedDate, and IsCurrent flags
# - **V-Order Optimization**: Enables V-Order for improved query performance on Silver tables
# - **Change Data Feed**: Enables CDC capabilities for downstream consumers
# - **Audit Logging**: Tracks execution details in the framework database
# 
# ## SCD Type 2 Operations
# - **Inserts**: New records marked as IsCurrent=True with RecordEndDate='9999-12-31'
# - **Updates**: Old version marked as IsCurrent=False, new version inserted with IsCurrent=True
# - **Deletes**: Records marked as IsDeleted=True and IsCurrent=False
# 
# ## Process Flow
# 1. Load configuration and Bronze source data
# 2. Apply cleansing rules from framework configuration
# 3. Calculate hash columns for change detection
# 4. Add SCD Type 2 tracking columns
# 5. Identify changes (inserts, updates, deletes) by comparing with existing Silver data
# 6. Execute Delta merge operation applying SCD Type 2 logic
# 7. Optimize and vacuum Delta table
# 8. Update processing status and complete audit logging


# CELL ********************

config_settings=notebookutils.variableLibrary.getLibrary("VAR_CONFIG_FMD")
default_settings=notebookutils.variableLibrary.getLibrary("VAR_FMD")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# PARAMETERS CELL ********************

# Set arguments
PrimaryKeys = "HashedPKColumn"
IsIncremental = False

SourceWorkspace= ""
SourceLakehouse =""
SourceLakehouseName =''
SourceSchema = ""
SourceName = ""
DataSourceNamespace =""
BronzeLayerEntityId =""
SilverLayerEntityId=""
TargetWorkspace= ""
TargetLakehouse =""
TargetLakehouseName =''
TargetSchema = ""
TargetName = ""
cleansing_rules = []
key_vault =default_settings.key_vault_uri_name
###############################Logging Parameters###############################
driver = '{ODBC Driver 18 for SQL Server}'
connstring=config_settings.fmd_fabric_db_connection
database=config_settings.fmd_fabric_db_name
schema_enabled =default_settings.lakehouse_schema_enabled
EntityLayer='Silver'
result_data=''

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Load Libraries

# CELL ********************

import re
from datetime import datetime, timezone
import json
from delta.tables import *
from pyspark.sql.functions import sha2, md5, concat_ws, current_timestamp, expr
from pyspark.sql.types import StringType


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Define Starttime

# CELL ********************

start_audit_time = datetime.now()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

token =  notebookutils.credentials.getToken('https://analysis.windows.net/powerbi/api')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Execution Logic

# CELL ********************

%run NB_FMD_UTILITY_FUNCTIONS

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Define Stored Procedures for Logging

# CELL ********************

# Ensure TriggerTime is formatted correctly
TriggerTime = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
notebook_name=  notebookutils.runtime.context['currentNotebookName']


# Stored procedure names
SP_UPSERT_BRONZE_ENTITY = "[execution].[sp_UpsertPipelineBronzeLayerEntity]"
SP_AUDIT_NOTEBOOK = "[logging].[sp_AuditNotebook]"
SP_GET_CLEANSING_RULE = "[execution].[sp_GetSilverCleansingRule]"

# Common audit parameters
audit_params = {
    "NotebookGuid": NotebookExecutionId,
    "NotebookName": notebook_name,
    "PipelineRunGuid": PipelineRunGuid,
    "PipelineParentRunGuid": PipelineParentRunGuid,
    "NotebookParameters": TargetName,
    "TriggerType": TriggerType,
    "TriggerGuid": TriggerGuid,
    "TriggerTime": TriggerTime,
    "WorkspaceGuid": SourceWorkspace,
    "EntityId": BronzeLayerEntityId,
    "EntityLayer": EntityLayer,
}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

execute_with_outputs(SP_AUDIT_NOTEBOOK, driver, connstring, database, **audit_params, LogData='{"Action":"Start"}', LogType="StartNotebookActivity")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Set Configuration

# CELL ********************

#Make sure you have enabled V-Order

spark.conf.set("spark.sql.parquet.int96RebaseModeInRead", "CORRECTED")
spark.conf.set("spark.sql.parquet.int96RebaseModeInWrite", "CORRECTED")
spark.conf.set("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED")
spark.conf.set("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED")

spark.conf.set('spark.microsoft.delta.optimize.fast.enabled', True)
spark.conf.set('spark.microsoft.delta.optimize.fileLevelTarget.enabled', True)
spark.conf.set('spark.databricks.delta.autoCompact.enabled', True)

spark.conf.set('spark.microsoft.delta.properties.defaults.enableChangeDataFeed',True)

#readHeavyForSpark	
spark.conf.set("spark.fabric.resourceProfile", "readHeavyForSpark")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Set your loading paths

# CELL ********************

#Set source and target data paths
if str(schema_enabled).lower() == "true":
    source_changes_data_path = f"abfss://{SourceWorkspace}@onelake.dfs.fabric.microsoft.com/{SourceLakehouse}/Tables/{DataSourceNamespace}/{SourceSchema}_{SourceName}"
    target_data_path = f"abfss://{TargetWorkspace}@onelake.dfs.fabric.microsoft.com/{TargetLakehouse}/Tables/{DataSourceNamespace}/{TargetSchema}_{TargetName}"
else:
    source_changes_data_path = f"abfss://{SourceWorkspace}@onelake.dfs.fabric.microsoft.com/{SourceLakehouse}/Tables/{DataSourceNamespace}_{SourceSchema}_{SourceName}"
    target_data_path = f"abfss://{TargetWorkspace}@onelake.dfs.fabric.microsoft.com/{TargetLakehouse}/Tables/{DataSourceNamespace}_{TargetSchema}_{TargetName}"
print(source_changes_data_path)
print(target_data_path)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#Read all incoming changes in Delta format
dfDataChanged= spark.read\
                .format("delta") \
                .load(f"{source_changes_data_path}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#display(dfDataChanged)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Perform Cleansing

# CELL ********************

if cleansing_rules == "":
    cleansing_rules = []

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

CleansingRules=execute_with_outputs(SP_GET_CLEANSING_RULE, driver, connstring, database, SilverLayerEntityId=SilverLayerEntityId)
cleansing_config = CleansingRules["result_sets"][0][0]
rules_str = cleansing_config["CleansingRules"]

SP_GET_DQ_RULE = "[execution].[sp_GetSilverDataQualityRule]"
SP_AUDIT_DQ = "[logging].[sp_AuditDataQuality]"
cleansing_observability_enabled = str(
    cleansing_config.get("ObservabilityEnabled", False)).strip().lower() in (
        "1", "true", "yes")
dq_rules = []
if cleansing_observability_enabled:
    dq_response = execute_with_outputs(
        SP_GET_DQ_RULE, driver, connstring, database,
        SilverLayerEntityId=SilverLayerEntityId)
    dq_rules = dq_response["result_sets"][0] if dq_response["result_sets"] else []

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run NB_FMD_DQ_CLEANSING

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Load the shared row-predicate evaluator without adding any Spark measurement
# actions for disabled entities.
%run NB_FMD_DQ_SILVER

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

dfDataChanged = handle_cleansing_functions(
    dfDataChanged, rules_str,
    audit_fn=lambda **params: execute_with_outputs(
        "[logging].[sp_AuditCleansing]", driver, connstring, database, **params),
    WorkspaceGuid=SourceWorkspace,
    PipelineRunGuid=PipelineRunGuid,
    NotebookGuid=NotebookExecutionId,
    EntityLayer=EntityLayer,
    EntityId=SilverLayerEntityId,
    observability={
        "ObservabilityEnabled": cleansing_config.get("ObservabilityEnabled", False),
        "DomainName": cleansing_config.get("DomainName"),
        "ValidationRules": cleansing_config.get("ValidationRules", "[]"),
        "PrimaryKeys": cleansing_config.get("PrimaryKeys"),
    },
    validation_rule_library=dq_rules,
    validation_evaluator=_dq_row_violation,
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Perform Data Quality checks
# Rules are configured in `integration.SilverLayerDataQualityRule` (Severity: Warn / Quarantine / Fail).

# CELL ********************

if not cleansing_observability_enabled:
    dq_response = execute_with_outputs(
        SP_GET_DQ_RULE, driver, connstring, database,
        SilverLayerEntityId=SilverLayerEntityId)
    dq_rules = dq_response["result_sets"][0] if dq_response["result_sets"] else []

dfDataChanged, dfQuarantine, dq_results = run_data_quality_rules(dfDataChanged, dq_rules)

log_data_quality_results(
    dq_results, execute_with_outputs, SP_AUDIT_DQ, driver, connstring, database,
    WorkspaceGuid=SourceWorkspace,
    PipelineRunGuid=PipelineRunGuid,
    NotebookGuid=NotebookExecutionId,
    SilverLayerEntityId=SilverLayerEntityId,
)

failed_dq = [r for r in dq_results if r["status"] == "Failed"]
if failed_dq:
    error_message = "; ".join(f"{r['rule']['RuleName']} ({r['failed_rows']} rows)" for r in failed_dq)
    execute_with_outputs(SP_AUDIT_NOTEBOOK, driver, connstring, database, **audit_params,
                         LogData=json.dumps({"Action": "Error", "ErrorMessage": f"Data quality failed: {error_message}"[:500]}),
                         LogType="EndNotebookActivity")
    raise Exception(f"Data quality check failed: {error_message}")

if dfQuarantine is not None and dfQuarantine.limit(1).count() > 0:
    dfQuarantine.write.format("delta").mode("append").option("mergeSchema", "true").save(f"{target_data_path}_DQ_Quarantine")
    print(f"Quarantined rows written to {target_data_path}_DQ_Quarantine")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

non_key_columns = [column for column in dfDataChanged.columns if column not in ('HashedPKColumn','HashedNonKeyColumns')]

#add a hashed cloumn to detect changes
dfDataChanged = dfDataChanged.withColumn("HashedNonKeyColumns", md5(concat_ws("||", *non_key_columns).cast(StringType())))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

dfDataChanged = dfDataChanged.withColumn('IsCurrent', lit(True).cast('boolean'))
dfDataChanged = dfDataChanged.withColumn('RecordStartDate', current_timestamp())
dfDataChanged = dfDataChanged.withColumn('RecordModifiedDate', current_timestamp())
dfDataChanged = dfDataChanged.withColumn('RecordEndDate', lit('9999-12-31').cast('timestamp'))
dfDataChanged = dfDataChanged.withColumn('IsDeleted', lit(False).cast('boolean'))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Read Original if exists

# CELL ********************

#Check if Target exist, if exists read the original data if not create table and exit
if DeltaTable.isDeltaTable(spark, target_data_path):
    # Read original/current data
    dfDataOriginal = (spark
                        .read.format("delta")
                        .load(target_data_path)
                        )

else:
    # Use first load when no data exists yet and then exit 
    dfDataChanged.write.format("delta").mode("overwrite").save(target_data_path)
    end_audit_time = datetime.now()
    TotalRuntime = str((end_audit_time - start_audit_time)) 

    # Your data
    result_data = {
        "Action" : "End", "CopyOutput":{
            "Total Runtime": TotalRuntime,
            "TargetSchema": TargetSchema,
            "TargetName" : TargetName,
            "EntityId" : SilverLayerEntityId,
            "StartTime" : start_audit_time,
            "EndTime" : end_audit_time

        }
        }

    execute_with_outputs(SP_UPSERT_BRONZE_ENTITY, driver, connstring, database, SchemaName=TargetSchema, TableName=TargetName, IsProcessed="True", BronzeLayerEntityId=BronzeLayerEntityId)
    execute_with_outputs(SP_AUDIT_NOTEBOOK, driver, connstring, database, **audit_params, LogData=json.dumps(result_data), LogType="EndNotebookActivity")

    notebookutils.notebook.exit(result_data)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Add columns for Merge SCD 2
# - ********************
# - Add Action column for merge processing
# - DataChanged = dfDataChanged.withColumn('HashedPKColumn', dfDataChanged['HashedPKColumn'])
# - DataChanged = dfDataChanged.withColumn('Action', lit('U'))


# CELL ********************

columns_to_insert_deletes = {f"changes.{column}" for column in dfDataOriginal.columns if column not in ('HashedPKColumn', 'Action')}
columns_original = {f"original.{column}" for column in dfDataOriginal.columns if column not in ('HashedPKColumn', 'Action')}


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Check for changes

# CELL ********************

# Define columns to insert and delete
columns_to_insert_deletes = {f"changes.{column}" for column in dfDataOriginal.columns if column not in ('HashedPKColumn', 'Action')}

#### Join DataFrames for deletes
#
# Here, we identify all of the records that are:
#   1. NOT in the incoming changes, but IN the original
#   2. IN the incoming changes, but DELETED in the original
# 
# Both require updates.
#
# For 1:
#   This requires the original row to be set to IsDeleted=True
#
# For 2:
#   This requires the original row to be set to IsCurrent=False
#   These rows are accompanied by inserts, which will be identified seperately (in df_inserts) 
####
df_deletes = (
    dfDataOriginal.alias('original')
    .join(
        dfDataChanged.alias('changes'),
        (dfDataChanged.HashedPKColumn == dfDataOriginal.HashedPKColumn) &
        (dfDataOriginal.IsDeleted.cast('boolean') == lit(False).cast('boolean')),
        how='left'
    )
    .where("changes.HashedPKColumn is null")
    .where("original.IsCurrent == true")
    .select(
        "original.HashedPKColumn",
        "original.RecordStartDate",
        "original.HashedNonKeyColumns",
        lit('D').alias('Action'),
        *columns_to_insert_deletes
    )
    .withColumn('RecordEndDate', current_timestamp())
    .drop(col("changes.RecordStartDate"))
    .drop(col("changes.HashedNonKeyColumns"))
    .withColumn('IsCurrent', lit(False))
    .withColumn('IsDeleted', lit(True))
)

#### Process updated records (new rows)
#
# Here, we identify all of the records that are:
#   - IN the incoming changes, AND IN the original, but
#     with different content, i.e. different HashedNonKeyColumns
#
# Here, we isolate the rows from the incoming changes (new) because we 
# need to INSERT the new rows.
#
####
df_updates_new = (
    dfDataOriginal.alias('original')
    .join(
        dfDataChanged.alias('changes'),
        (dfDataChanged.HashedPKColumn == dfDataOriginal.HashedPKColumn) &
        (dfDataOriginal.IsDeleted.cast('boolean') == lit(False).cast('boolean')) &
        (dfDataOriginal.IsCurrent.cast('boolean') == lit(True).cast('boolean')),
        how='inner'
    )
    .where("changes.HashedNonKeyColumns <> original.HashedNonKeyColumns")
    .select(
        "changes.HashedPKColumn",
        lit('I').alias('Action'),
        *columns_to_insert_deletes
    )
    .withColumn('RecordEndDate', lit('9999-12-31').cast('timestamp'))
    .withColumn('IsCurrent', lit(True))
    .withColumn('IsDeleted', lit(False))
)

#### Process updated records (old rows)
#
# Here, we identify all of the records that are:
#   - IN the incoming changes, AND IN the original, but
#     with different content, i.e. different HashedNonKeyColumns
#
# Here, we isolate the rows from the original (old) because we 
# need to UPDATE the old rows.
#
####
df_updates_old = (
    dfDataOriginal.alias('original')
    .join(
        dfDataChanged.alias('changes'),
        (dfDataChanged.HashedPKColumn == dfDataOriginal.HashedPKColumn) &
        (dfDataOriginal.IsDeleted.cast('boolean') == lit(False).cast('boolean')) &
        (dfDataOriginal.IsCurrent.cast('boolean') == lit(True).cast('boolean')),
        how='inner'
    )
    .where("changes.HashedNonKeyColumns <> original.HashedNonKeyColumns")
    .select(
        "changes.HashedPKColumn",
        "changes.RecordStartDate",
        lit('U').alias('Action'),
        *columns_original
    )
    .withColumn('RecordEndDate', expr("changes.RecordStartDate - interval 0.001 seconds"))
    .drop(col("changes.RecordStartDate"))
    .withColumn('IsCurrent', lit(False))
    .withColumn('IsDeleted', lit(False))
)

#### Process inserted records
#
# Here, we identify all of the records that are:
#   - IN the incoming changes, and NOT IN the original
#
# We need to INSERT these rows.
#
####
df_inserts = (
    dfDataChanged.alias("changes")
    .join(
        dfDataOriginal.alias("original"),
        (col("changes.HashedPKColumn") == col("original.HashedPKColumn")) &
        (col("original.IsCurrent") == True) &
        (col("original.IsDeleted") == False),
        how="left"
    )
    .where(col("original.HashedPKColumn").isNull())
    .select(
        col("changes.HashedPKColumn"),
        lit("I").alias("Action"),
        *columns_to_insert_deletes
    )
    .withColumn("RecordEndDate", lit("9999-12-31").cast("timestamp"))
    .withColumn("IsCurrent", lit(True))
    .withColumn("IsDeleted", lit(False))
)

### Final merged DataFrame
#
# Here, we merge all of the changed we plan to do: inserts, updates, and deletes.
# The operation that is listed under 'Action' identifies what happens:
#
# For rows marked as D:
#     If the current row IS NOT marked as IsDeleted: we set IsDeleted to True.
#     If the current row IS marked as IsDeleted: we set IsCurrent to False
#
# For rows marked as U:
#     The current row is set to IsCurrent=False
#
# For rows marked as I:
#     The row is inserted with IsCurrent=True
#
dfDataChanged = (
    df_deletes
    .unionByName(df_updates_new)
    .unionByName(df_updates_old)
    .unionByName(df_inserts)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Merge table

# CELL ********************

columns_to_insert = {column: f"updates.{column}" for column in dfDataOriginal.columns if column not in ('IsCurrent', 'HashedNonKeyColumns', 'RecordStartDate', 'HashedPKColumn', 'RecordModifiedDate', 'RecordEndDate', 'IsDeleted', 'Action')}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

try:
    deltaTable = DeltaTable.forPath(spark, f'{target_data_path}')

    merge = deltaTable.alias('original') \
        .merge(dfDataChanged.alias('updates'), 'original.HashedPKColumn = updates.HashedPKColumn and original.RecordStartDate = updates.RecordStartDate') \
        .whenMatchedUpdate(
                #
                # Handle rows to be (soft-) deleted:
                # These rows have action 'D' and are NOT deleted in the original
                #
                condition="original.IsCurrent == True AND original.IsDeleted == False AND updates.Action = 'D'",
                set={
                    "IsDeleted": lit(True),
                    "RecordEndDate": col('updates.RecordEndDate')
                }) \
        .whenMatchedUpdate(
                #
                # Handle rows to be updated.
                # These rows have either action 'D' and ARE deleted in the original (so IsCurrent needs to be set to False)
                # Or these have action 'U' and, are accompanied by inserts, but IsCurrent must be set to False.
                #
            condition="updates.HashedNonKeyColumns == original.HashedNonKeyColumns and original.IsCurrent = 1  ",
            set={
                "IsCurrent": lit(0),
                "RecordEndDate": col('updates.RecordEndDate')
            }) \
        .whenNotMatchedInsert(
                #
                # Handle inserts.
                # These rows have action 'I' and must be inserted.
                #
            values={**columns_to_insert,
                    "HashedPKColumn": col("updates.HashedPKColumn"),
                    "HashedNonKeyColumns": col("updates.HashedNonKeyColumns"),
                    "IsCurrent": lit(1),
                    "RecordStartDate": current_timestamp(),
                    "RecordModifiedDate": current_timestamp(),
                    "RecordEndDate": lit('9999-12-31').cast('timestamp'),
                    "IsDeleted": lit(0)})

    # Execute the merge operation
    merge.execute()
except Exception as e:
    # Ensure audit log is written even on failure
    error_data = {"Action": "Error", "ErrorMessage": str(e)[:500]}
    try:
        execute_with_outputs(SP_AUDIT_NOTEBOOK, driver, connstring, database, **audit_params, LogData=json.dumps(error_data), LogType="EndNotebookActivity")

    except Exception as audit_error:
        print(f"Audit logging failed: {audit_error}")  # best-effort audit logging


    raise

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Define Results

# CELL ********************

TotalRuntime = str((datetime.now() - start_audit_time)) 
end_audit_time =  str(datetime.now())
start_audit_time =str(start_audit_time)
# Your data
result_data = {
    "Action" : "End", "CopyOutput":{
        "Total Runtime": TotalRuntime,
        "TargetSchema": TargetSchema,
        "TargetName" : TargetName,
        "EntityId" : SilverLayerEntityId,
        "StartTime" : start_audit_time,
        "EndTime" : end_audit_time

    }
    }

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

execute_with_outputs(SP_UPSERT_BRONZE_ENTITY, driver, connstring, database, SchemaName=TargetSchema, TableName=TargetName, IsProcessed="True", BronzeLayerEntityId=BronzeLayerEntityId)
execute_with_outputs(SP_AUDIT_NOTEBOOK, driver, connstring, database, **audit_params, LogData=json.dumps(result_data), LogType="EndNotebookActivity")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Notebook exit

# CELL ********************

notebookutils.notebook.exit(result_data)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
