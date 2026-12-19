/*
  Example Silver data quality rules for WideWorldImporters demo_Purchasing.PurchaseOrders.

  Run against SQL_FMD_FRAMEWORK after registering the demo entity in NB_SETUP_FMD.
  Adjust @Schema / @Name to match the [integration].[SilverLayerEntity] row.
  The companion demo_Purchasing_PurchaseOrders.csv includes intentional issues to demonstrate
  Quarantine and Warn results.
*/
DECLARE @Schema NVARCHAR(100) = 'demo_Purchasing';
DECLARE @Name   NVARCHAR(200) = 'PurchaseOrders';

DECLARE @SilverLayerEntityId INT = (
    SELECT [SilverLayerEntityId]
    FROM [integration].[SilverLayerEntity]
    WHERE [Schema] = @Schema AND [Name] = @Name
);

IF @SilverLayerEntityId IS NULL
    THROW 50000, 'SilverLayerEntity not found. Run the FMD demo setup or adjust @Schema/@Name.', 1;

-- Required fields. Blank numeric values in the demo CSV are converted to NULL.
EXEC [integration].[sp_UpsertSilverDataQualityRule]
     @SilverLayerEntityId = @SilverLayerEntityId,
     @RuleName = 'Required purchase order fields',
     @RuleType = 'custom_expression',
     @Parameters = '{"expression": "PurchaseOrderID IS NOT NULL AND SupplierID IS NOT NULL AND OrderDate IS NOT NULL AND DeliveryMethodID IS NOT NULL AND ContactPersonID IS NOT NULL"}',
     @Severity = 'Quarantine',
     @Description = 'Required purchase order fields must be populated';

-- Demo keys must be unique to pass Bronze; retain the Silver uniqueness guard as well.
EXEC [integration].[sp_UpsertSilverDataQualityRule]
     @SilverLayerEntityId = @SilverLayerEntityId,
     @RuleName = 'PurchaseOrderID unique',
     @RuleType = 'unique',
     @Columns = 'PurchaseOrderID',
     @Severity = 'Quarantine',
     @Description = 'Purchase order identifiers must be unique';

-- The negative SupplierID and zero DeliveryMethodID intentionally breach these rules.
EXEC [integration].[sp_UpsertSilverDataQualityRule]
     @SilverLayerEntityId = @SilverLayerEntityId,
     @RuleName = 'SupplierID positive',
     @RuleType = 'range',
     @Columns = 'SupplierID',
     @Parameters = '{"min": 1}',
     @Severity = 'Quarantine';

EXEC [integration].[sp_UpsertSilverDataQualityRule]
     @SilverLayerEntityId = @SilverLayerEntityId,
     @RuleName = 'DeliveryMethodID positive',
     @RuleType = 'range',
     @Columns = 'DeliveryMethodID',
     @Parameters = '{"min": 1}',
     @Severity = 'Quarantine';

-- SupplierReference is NVARCHAR(20) in WideWorldImporters; this sample includes an overlong value.
EXEC [integration].[sp_UpsertSilverDataQualityRule]
     @SilverLayerEntityId = @SilverLayerEntityId,
     @RuleName = 'SupplierReference length',
     @RuleType = 'length',
     @Columns = 'SupplierReference',
     @Parameters = '{"max": 20}',
     @Severity = 'Warn';

EXEC [integration].[sp_UpsertSilverDataQualityRule]
     @SilverLayerEntityId = @SilverLayerEntityId,
     @RuleName = 'Expected delivery not before order',
     @RuleType = 'custom_expression',
     @Parameters = '{"expression": "ExpectedDeliveryDate IS NULL OR ExpectedDeliveryDate >= OrderDate"}',
     @Severity = 'Warn';

-- The sample has LastEditedBy = 99 to demonstrate an accepted-values failure.
EXEC [integration].[sp_UpsertSilverDataQualityRule]
     @SilverLayerEntityId = @SilverLayerEntityId,
     @RuleName = 'LastEditedBy is a known user',
     @RuleType = 'accepted_values',
     @Columns = 'LastEditedBy',
     @Parameters = '{"values": [1, 2, 3]}',
     @Severity = 'Warn';

EXEC [integration].[sp_UpsertSilverDataQualityRule]
     @SilverLayerEntityId = @SilverLayerEntityId,
     @RuleName = 'Table not empty',
     @RuleType = 'row_count',
     @Parameters = '{"min": 1}',
     @Severity = 'Fail';
