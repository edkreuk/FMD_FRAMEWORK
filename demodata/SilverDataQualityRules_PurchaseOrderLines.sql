/*
  Example Silver data quality rules for [wwi].[Purchasing_PurchaseOrderLines]
  (WideWorldImporters Purchasing.PurchaseOrderLines).

  Run against SQL_FMD_FRAMEWORK. Adjust @Schema / @Name so they match the
  [integration].[SilverLayerEntity] row of this table.
  Severity: Warn = log only, Quarantine = move failing rows to <table>_DQ_Quarantine, Fail = stop the load.
*/
DECLARE @Schema NVARCHAR(100) = 'Purchasing';
DECLARE @Name   NVARCHAR(200) = 'PurchaseOrderLines';

DECLARE @SilverLayerEntityId INT = (
    SELECT [SilverLayerEntityId]
    FROM [integration].[SilverLayerEntity]
    WHERE [Schema] = @Schema AND [Name] = @Name
);

IF @SilverLayerEntityId IS NULL
    THROW 50000, 'SilverLayerEntity not found. Adjust @Schema/@Name.', 1;

-- Primary key must be present and unique
EXEC [integration].[sp_UpsertSilverDataQualityRule]
     @SilverLayerEntityId = @SilverLayerEntityId, @RuleName = 'Keys not null', @RuleType = 'not_null',
     @Columns = 'PurchaseOrderLineID;PurchaseOrderID;StockItemID', @Severity = 'Quarantine',
     @Description = 'Key columns must be filled';

EXEC [integration].[sp_UpsertSilverDataQualityRule]
     @SilverLayerEntityId = @SilverLayerEntityId, @RuleName = 'PurchaseOrderLineID unique', @RuleType = 'unique',
     @Columns = 'PurchaseOrderLineID', @Severity = 'Quarantine',
     @Description = 'Duplicate order lines are quarantined';

-- Quantities and prices
EXEC [integration].[sp_UpsertSilverDataQualityRule]
     @SilverLayerEntityId = @SilverLayerEntityId, @RuleName = 'OrderedOuters positive', @RuleType = 'range',
     @Columns = 'OrderedOuters', @Parameters = '{"min": 1}', @Severity = 'Quarantine';

EXEC [integration].[sp_UpsertSilverDataQualityRule]
     @SilverLayerEntityId = @SilverLayerEntityId, @RuleName = 'ReceivedOuters not negative', @RuleType = 'range',
     @Columns = 'ReceivedOuters', @Parameters = '{"min": 0}', @Severity = 'Warn';

EXEC [integration].[sp_UpsertSilverDataQualityRule]
     @SilverLayerEntityId = @SilverLayerEntityId, @RuleName = 'ExpectedUnitPricePerOuter not negative', @RuleType = 'range',
     @Columns = 'ExpectedUnitPricePerOuter', @Parameters = '{"min": 0}', @Severity = 'Warn';

-- Text
EXEC [integration].[sp_UpsertSilverDataQualityRule]
     @SilverLayerEntityId = @SilverLayerEntityId, @RuleName = 'Description length', @RuleType = 'length',
     @Columns = 'Description', @Parameters = '{"min": 1, "max": 100}', @Severity = 'Warn';

-- Finalized lines must have been received
EXEC [integration].[sp_UpsertSilverDataQualityRule]
     @SilverLayerEntityId = @SilverLayerEntityId, @RuleName = 'Finalized lines have receipt date', @RuleType = 'custom_expression',
     @Parameters = '{"expression": "IsOrderLineFinalized = false OR LastReceiptDate IS NOT NULL"}', @Severity = 'Warn';

-- Received quantity cannot exceed ordered quantity by more than 10%
EXEC [integration].[sp_UpsertSilverDataQualityRule]
     @SilverLayerEntityId = @SilverLayerEntityId, @RuleName = 'ReceivedOuters within tolerance', @RuleType = 'custom_expression',
     @Parameters = '{"expression": "ReceivedOuters <= OrderedOuters * 1.1"}', @Severity = 'Warn';

-- Table level: stop the load when the table is empty
EXEC [integration].[sp_UpsertSilverDataQualityRule]
     @SilverLayerEntityId = @SilverLayerEntityId, @RuleName = 'Table not empty', @RuleType = 'row_count',
     @Parameters = '{"min": 1}', @Severity = 'Fail';
