# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# ## NB_FMD_LOAD_DEMO_DATA
# 
# Creates the table the demo entity points at.
# 
# `load_demo_data = True` registers demo entities in the integration tables. This notebook
# downloads their CSV files and writes them as Delta tables to the Landing Zone.

# PARAMETERS CELL ********************

data_workspace_guid = ''
landingzone_lakehouse_guid = ''
lakehouse_schema_enabled = True
repo_owner = 'edkreuk'
repo_name = 'FMD_FRAMEWORK'
branch = 'main'

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import pandas as pd
import requests
from io import StringIO
from pyspark.sql import functions as F

demo_tables = [
    ('customer.csv', 'in', 'customer'),
    ('demo_Purchasing_PurchaseOrders.csv', 'demo_Purchasing', 'PurchaseOrders'),
    ('demo_Sales_Orders.csv', 'demo_Sales', 'Orders'),
]

onelake_endpoint = notebookutils.conf.get('trident.onelake.endpoint')

for file_name, schema_name, table_name in demo_tables:
    url = (f'https://raw.githubusercontent.com/{repo_owner}/{repo_name}/'
           f'{branch}/demodata/{file_name}')
    response = requests.get(url, timeout=120)
    response.raise_for_status()

    # Keep raw values as strings; Bronze owns type conversion.
    pdf = pd.read_csv(StringIO(response.text), dtype=str).fillna('')
    print(f'demodata/{file_name}: {len(pdf)} rows, {len(pdf.columns)} columns')
    df = spark.createDataFrame(pdf)

    if table_name == 'PurchaseOrders':
        for column in ('PurchaseOrderID', 'SupplierID', 'DeliveryMethodID',
                       'ContactPersonID', 'IsOrderFinalized', 'LastEditedBy'):
            value = F.when(F.trim(F.col(column)) == '', None).otherwise(F.col(column))
            df = df.withColumn(column, value.cast('int'))
        for column in ('OrderDate', 'ExpectedDeliveryDate'):
            value = F.when(F.trim(F.col(column)) == '', None).otherwise(F.col(column))
            df = df.withColumn(column, value.cast('date'))
        df = df.withColumn(
            'LastEditedWhen',
            F.when(F.trim(F.col('LastEditedWhen')) == '', None)
             .otherwise(F.col('LastEditedWhen')).cast('timestamp'))

    if table_name == 'Orders':
        for column in ('OrderID', 'CustomerID', 'SalespersonPersonID', 'PickedByPersonID',
                       'ContactPersonID', 'BackorderOrderID', 'IsUndersupplyBackordered', 'LastEditedBy'):
            value = F.when(F.trim(F.col(column)) == '', None).otherwise(F.col(column))
            df = df.withColumn(column, value.cast('int'))
        # Leave dates and text dirty so the real Bronze/Silver cleansing rules demonstrate changes.

    table_path = (f'{schema_name}/{table_name}' if lakehouse_schema_enabled
                  else f'{schema_name}_{table_name}')
    target = (f'abfss://{data_workspace_guid}@{onelake_endpoint}/'
              f'{landingzone_lakehouse_guid}/Tables/{table_path}')
    df.write.format('delta').mode('overwrite').save(target)
    print(f'Demo table written to {target}')

# The SQL analytics endpoint syncs asynchronously, so INFORMATION_SCHEMA can still be
# empty for a while after this. OneLake is the source of truth, not SQL.

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
